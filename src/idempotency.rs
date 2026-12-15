//! Idempotency: a client-side response cache and the server-side
//! claim-before-execute runtime with an optional distributed store.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::watch;

use crate::codec::Codec;
use crate::error::{Error, ErrorCode, Result};
use crate::lru::TtlLru;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct IdempotencyConfig {
    pub enabled: bool,
    pub max_entries: usize,
    /// Budget for retained response bytes, fingerprints and indexed keys.
    pub max_bytes: usize,
    pub max_entry_bytes: usize,
    pub cleanup_interval: Duration,
    /// Maximum wait for a pending owner or a single storage operation.
    pub await_timeout: Duration,
    /// Overrides the payload limit for a versioned method.
    pub method_limits: HashMap<String, usize>,
    pub ttl: Duration,
}

impl Default for IdempotencyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_entries: 10_000,
            max_bytes: 64 * 1024 * 1024,
            max_entry_bytes: crate::wire::DEFAULT_MAX_PAYLOAD_BYTES,
            cleanup_interval: Duration::from_secs(30),
            await_timeout: Duration::from_secs(5),
            method_limits: HashMap::new(),
            ttl: Duration::from_secs(5 * 60),
        }
    }
}

impl IdempotencyConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    pub fn max_entries(mut self, max: usize) -> Self {
        self.max_entries = max;
        self
    }

    pub fn max_bytes(mut self, bytes: usize) -> Self {
        self.max_bytes = bytes;
        self
    }

    pub fn max_entry_bytes(mut self, bytes: usize) -> Self {
        self.max_entry_bytes = bytes;
        self
    }

    pub fn method_limit(mut self, method: impl Into<String>, bytes: usize) -> Self {
        self.method_limits.insert(method.into(), bytes);
        self
    }

    /// Zero disables periodic pruning. Expiry on access remains active.
    pub fn cleanup_interval(mut self, interval: Duration) -> Self {
        self.cleanup_interval = interval;
        self
    }

    pub fn await_timeout(mut self, timeout: Duration) -> Self {
        self.await_timeout = timeout;
        self
    }

    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }
}

/// Scoped like [`server_key`] from the caller's side: target service, tenant,
/// the versioned method (so a version change never replays another version's
/// response) and the idempotency key.
pub fn client_key(
    service: &str,
    tenant: Option<&str>,
    method: &str,
    idempotency_key: &str,
) -> String {
    let tenant = tenant.unwrap_or("");
    format!(
        "{}:{service}|{}:{tenant}|{}:{method}|{idempotency_key}",
        service.len(),
        tenant.len(),
        method.len()
    )
}

/// TypeScript 2.8 server key for a caller-supplied operation key.
/// JavaScript string lengths count UTF-16 code units, including in tenant IDs.
pub fn server_key_for_service(
    caller: Option<&str>,
    target: &str,
    tenant: Option<&str>,
    method: &str,
    supplied_key: Option<&str>,
) -> Option<String> {
    let key = supplied_key.filter(|k| !k.is_empty())?;
    let caller = caller.unwrap_or("");
    let tenant = tenant.unwrap_or("");
    Some(format!(
        "v2|{}:{caller}|{}:{target}|{}:{tenant}|{}:{method}|{key}",
        caller.encode_utf16().count(),
        target.encode_utf16().count(),
        tenant.encode_utf16().count(),
        method.encode_utf16().count(),
    ))
}

/// Legacy unscoped key for existing store integrations. New routers use
/// [`server_key_for_service`] and never fall back to the envelope UUID.
pub fn server_key(
    caller: Option<&str>,
    tenant: Option<&str>,
    method: &str,
    supplied_key: Option<&str>,
    envelope_uuid: &str,
) -> Option<String> {
    let base = supplied_key
        .filter(|k| !k.is_empty())
        .or(Some(envelope_uuid).filter(|u| !u.is_empty()))?;
    let caller = caller.unwrap_or("");
    let tenant = tenant.unwrap_or("");
    Some(format!(
        "{}:{caller}|{}:{tenant}|{}:{method}|{base}",
        caller.len(),
        tenant.len(),
        method.len()
    ))
}

/// A cached response envelope plus the fingerprint of the payload it answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdempotencyEntry {
    pub codec: Codec,
    pub payload: Bytes,
    pub fingerprint: Option<String>,
}

#[derive(Debug, Clone)]
enum Cached {
    Reply(IdempotencyEntry),
    Completed(Option<String>),
}

impl Cached {
    fn resolve(self, fingerprint: Option<&str>) -> Result<Begin<'static>> {
        match self {
            Self::Reply(entry) => Ok(settle(entry, fingerprint)),
            Self::Completed(fp) if conflicts(fp.as_deref(), fingerprint) => Ok(Begin::Conflict),
            Self::Completed(_) => Err(Error::new(
                ErrorCode::IdempotentReplay,
                "Operation completed but its response exceeded the local cache limit",
            )
            .with_retryable(false)),
        }
    }
}

/// In-process cache of response envelopes keyed by [`client_key`].
#[derive(Debug)]
pub struct ResponseCache {
    config: IdempotencyConfig,
    inner: Arc<Mutex<TtlLru<Cached>>>,
    cleaner: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Drop for ResponseCache {
    fn drop(&mut self) {
        if let Some(task) = self.cleaner.get_mut().unwrap().take() {
            task.abort();
        }
    }
}

impl ResponseCache {
    pub fn new(config: &IdempotencyConfig) -> Self {
        Self {
            config: config.clone(),
            inner: Arc::new(Mutex::new(
                TtlLru::new(config.max_entries, config.ttl).with_byte_limit(config.max_bytes),
            )),
            cleaner: Mutex::new(None),
        }
    }

    // Routers may be constructed before entering a runtime.
    fn start_cleanup(&self) {
        let interval = self.config.cleanup_interval;
        if interval.is_zero() {
            return;
        }
        let mut task = self.cleaner.lock().unwrap();
        if task.as_ref().is_some_and(|handle| !handle.is_finished()) {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let cache = Arc::downgrade(&self.inner);
            *task = Some(runtime.spawn(async move {
                loop {
                    tokio::time::sleep(interval).await;
                    let Some(cache) = cache.upgrade() else { break };
                    cache.lock().unwrap().prune();
                }
            }));
        }
    }

    pub fn bytes(&self) -> usize {
        self.inner.lock().unwrap().bytes()
    }

    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    pub fn get(&self, key: &str) -> Option<IdempotencyEntry> {
        match self.inner.lock().unwrap().get(key)? {
            Cached::Reply(entry) => Some(entry.clone()),
            Cached::Completed(_) => None,
        }
    }

    pub fn insert(&self, key: &str, entry: IdempotencyEntry) {
        self.insert_for(key, entry, "", false);
    }

    pub(crate) fn insert_for(
        &self,
        key: &str,
        entry: IdempotencyEntry,
        method: &str,
        mark_completed: bool,
    ) {
        if !self.is_enabled() {
            return;
        }
        let limit = self
            .config
            .method_limits
            .get(method)
            .copied()
            .unwrap_or(self.config.max_entry_bytes);
        let overhead = key
            .len()
            .saturating_mul(2)
            .saturating_add(entry.fingerprint.as_ref().map_or(0, String::len));
        let bytes = entry.payload.len().saturating_add(overhead);
        let (value, weight) = if entry.payload.len() <= limit && bytes <= self.config.max_bytes {
            (Cached::Reply(entry), bytes)
        } else if mark_completed {
            (Cached::Completed(entry.fingerprint), overhead)
        } else {
            self.remove(key);
            return;
        };
        self.start_cleanup();
        self.inner
            .lock()
            .unwrap()
            .insert_weighted(key.to_owned(), value, weight);
    }

    pub fn remove(&self, key: &str) -> bool {
        self.inner.lock().unwrap().remove(key).is_some()
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&self) {
        self.inner.lock().unwrap().clear();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// This caller reserved the key and must execute the handler.
    Acquired,
    /// Another caller holds the key; `existing` is set once its result landed.
    Lost { existing: Option<IdempotencyEntry> },
}

/// A shared backend (Redis, etcd, a database) for cross-replica deduplication.
pub trait IdempotencyStore: Send + Sync + 'static {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<IdempotencyEntry>>>;

    /// Atomically reserve the key for this owner until the lease expires.
    fn claim<'a>(
        &'a self,
        key: &'a str,
        owner: uuid::Uuid,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<Claim>>;

    /// Replace a live reservation with its result only if its owner matches.
    fn set<'a>(
        &'a self,
        key: &'a str,
        owner: uuid::Uuid,
        entry: IdempotencyEntry,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<bool>>;

    /// Polls for a finished result until `timeout` elapses.
    fn await_result<'a>(
        &'a self,
        key: &'a str,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<Option<IdempotencyEntry>>> {
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                if let Some(entry) = self.get(key).await? {
                    return Ok(Some(entry));
                }
                if tokio::time::Instant::now() >= deadline {
                    return Ok(None);
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
    }

    /// Remove a live reservation only if its owner matches.
    fn delete<'a>(&'a self, key: &'a str, owner: uuid::Uuid) -> BoxFuture<'a, Result<bool>>;
}

#[derive(Debug)]
pub enum Begin<'a> {
    Hit(IdempotencyEntry),
    Conflict,
    Execute(Option<ExecutionLease<'a>>),
}

#[derive(Debug, Clone)]
enum Settled {
    Done(Cached),
    Failed(CommitFailure),
    Released,
}

type Lease = (uuid::Uuid, watch::Sender<Option<Settled>>);

/// L1 cache + in-process single-flight + optional distributed claim.
pub struct TwoTierIdempotency {
    l1: Option<ResponseCache>,
    distributed: Option<Arc<dyn IdempotencyStore>>,
    ttl: Duration,
    await_timeout: Duration,
    leases: Mutex<HashMap<String, Lease>>,
}

impl std::fmt::Debug for TwoTierIdempotency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TwoTierIdempotency")
            .field("l1", &self.l1.is_some())
            .field("distributed", &self.distributed.is_some())
            .field("ttl", &self.ttl)
            .finish()
    }
}

fn conflicts(stored: Option<&str>, incoming: Option<&str>) -> bool {
    matches!((stored, incoming), (Some(a), Some(b)) if a != b)
}

fn settle(entry: IdempotencyEntry, fingerprint: Option<&str>) -> Begin<'static> {
    if conflicts(entry.fingerprint.as_deref(), fingerprint) {
        Begin::Conflict
    } else {
        Begin::Hit(entry)
    }
}

impl TwoTierIdempotency {
    pub fn new(config: &IdempotencyConfig, distributed: Option<Arc<dyn IdempotencyStore>>) -> Self {
        Self {
            l1: config.enabled.then(|| ResponseCache::new(config)),
            distributed,
            ttl: config.ttl,
            await_timeout: config.await_timeout,
            leases: Mutex::new(HashMap::new()),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.l1.is_some() || self.distributed.is_some()
    }

    fn l1_get(&self, key: &str) -> Option<Cached> {
        self.l1.as_ref()?.inner.lock().unwrap().get(key).cloned()
    }

    fn l1_set(&self, key: &str, entry: &IdempotencyEntry, method: &str) {
        if let Some(l1) = &self.l1 {
            l1.insert_for(key, entry.clone(), method, self.distributed.is_none());
        }
    }

    fn try_lead(&self, key: &str, owner: uuid::Uuid) -> Option<watch::Receiver<Option<Settled>>> {
        let mut leases = self.leases.lock().unwrap();
        if let Some((_, lease)) = leases.get(key) {
            return Some(lease.subscribe());
        }
        let (tx, _rx) = watch::channel(None);
        leases.insert(key.to_owned(), (owner, tx));
        None
    }

    fn settle_lease(&self, key: &str, owner: uuid::Uuid, outcome: Settled) {
        let mut leases = self.leases.lock().unwrap();
        if let std::collections::hash_map::Entry::Occupied(slot) = leases.entry(key.to_owned())
            && slot.get().0 == owner
        {
            slot.remove().1.send_replace(Some(outcome));
        }
    }

    /// Reserve execution. Dropping the returned lease wakes local waiters.
    pub async fn begin<'a>(&'a self, key: &'a str, fingerprint: Option<&str>) -> Result<Begin<'a>> {
        self.begin_for(key, fingerprint, "").await
    }

    pub(crate) async fn begin_for<'a>(
        &'a self,
        key: &'a str,
        fingerprint: Option<&str>,
        method: &'a str,
    ) -> Result<Begin<'a>> {
        if key.is_empty() || !self.is_enabled() {
            return Ok(Begin::Execute(None));
        }
        // Ensure that even an oversized result can leave a completion marker.
        if self.distributed.is_none()
            && let Some(l1) = &self.l1
        {
            let required = key
                .len()
                .saturating_mul(2)
                .saturating_add(fingerprint.map_or(0, str::len));
            if required > l1.config.max_bytes {
                return Err(Error::payload_too_large(required, l1.config.max_bytes));
            }
        }
        if let Some(entry) = self.l1_get(key) {
            return entry.resolve(fingerprint);
        }
        let deadline = tokio::time::Instant::now() + self.await_timeout;
        let pending = || {
            Error::new(ErrorCode::Timeout, "Idempotency owner is still pending")
                .with_retryable(true)
        };
        let owner = uuid::Uuid::now_v7();
        loop {
            let Some(mut rx) = self.try_lead(key, owner) else {
                break;
            };
            let outcome = loop {
                let current = rx.borrow().clone();
                if let Some(outcome) = current {
                    break Some(outcome);
                }
                if tokio::time::timeout_at(deadline, rx.changed())
                    .await
                    .map_err(|_| pending())?
                    .is_err()
                {
                    break None;
                }
            };
            match outcome {
                Some(Settled::Done(entry)) => return entry.resolve(fingerprint),
                Some(Settled::Failed(failure)) => return Err(failure.into_error()),
                Some(Settled::Released) | None => continue,
            }
        }

        let lease = ExecutionLease {
            runtime: self,
            key,
            owner,
            method,
            settled: false,
        };
        if let Some(entry) = self.l1_get(key) {
            lease.settle(Settled::Done(entry.clone()));
            return entry.resolve(fingerprint);
        }
        if let Some(store) = &self.distributed {
            let claimed = tokio::time::timeout_at(deadline, async {
                match store.claim(key, owner, self.ttl).await? {
                    Claim::Acquired => Ok(None),
                    Claim::Lost {
                        existing: Some(existing),
                    } => Ok(Some(existing)),
                    Claim::Lost { existing: None } => {
                        let remaining =
                            deadline.saturating_duration_since(tokio::time::Instant::now());
                        let entry = store.await_result(key, remaining).await?;
                        entry.map(Some).ok_or_else(pending)
                    }
                }
            })
            .await
            .map_err(|_| pending())?;
            match claimed {
                Ok(Some(existing)) => {
                    self.l1_set(key, &existing, method);
                    lease.settle(Settled::Done(Cached::Reply(existing.clone())));
                    return Ok(settle(existing, fingerprint));
                }
                Ok(None) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(Begin::Execute(Some(lease)))
    }
}

/// The handler finished, but this owner could not confirm the stored result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CommitFailure {
    #[error("Reservation ownership was lost")]
    OwnershipLost,
    #[error("Result storage is unavailable")]
    Unavailable,
    #[error("Result persistence is uncertain")]
    Unknown,
}

impl CommitFailure {
    pub(crate) fn into_error(self) -> Error {
        let reason = match self {
            Self::OwnershipLost => "ownershipLost",
            Self::Unavailable => "unavailable",
            Self::Unknown => "unknown",
        };
        Error::internal("Handler completed but result persistence was not confirmed")
            .with_detail("idempotencyCommit", reason)
            .with_retryable(false)
    }
}

/// Ownership of an in-flight operation. The distributed claim expires if an
/// aborted task cannot release it through the asynchronous store API.
#[derive(Debug)]
pub struct ExecutionLease<'a> {
    runtime: &'a TwoTierIdempotency,
    key: &'a str,
    method: &'a str,
    owner: uuid::Uuid,
    settled: bool,
}

impl ExecutionLease<'_> {
    fn settle(mut self, result: Settled) {
        self.runtime.settle_lease(self.key, self.owner, result);
        self.settled = true;
    }

    pub async fn commit(self, entry: IdempotencyEntry) -> std::result::Result<(), CommitFailure> {
        if let Some(store) = &self.runtime.distributed {
            match tokio::time::timeout(
                self.runtime.await_timeout,
                store.set(self.key, self.owner, entry.clone(), self.runtime.ttl),
            )
            .await
            {
                Ok(Ok(true)) => {}
                outcome => {
                    let failure = match outcome {
                        Ok(Ok(false)) => CommitFailure::OwnershipLost,
                        Ok(Err(err)) if err.is_code(ErrorCode::ServiceUnavailable) => {
                            CommitFailure::Unavailable
                        }
                        _ => CommitFailure::Unknown,
                    };
                    tracing::warn!(event = "idem.commit.write.failed", %failure);
                    self.settle(Settled::Failed(failure));
                    return Err(failure);
                }
            }
        }
        self.runtime.l1_set(self.key, &entry, self.method);
        self.settle(Settled::Done(Cached::Reply(entry)));
        Ok(())
    }

    pub async fn release(self) {
        if let Some(store) = &self.runtime.distributed
            && !matches!(
                tokio::time::timeout(
                    self.runtime.await_timeout,
                    store.delete(self.key, self.owner)
                )
                .await,
                Ok(Ok(true))
            )
        {
            tracing::debug!(event = "idem.release.failed");
        }
        self.settle(Settled::Released);
    }
}

impl Drop for ExecutionLease<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.runtime
                .settle_lease(self.key, self.owner, Settled::Released);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(tag: &str) -> IdempotencyEntry {
        IdempotencyEntry {
            codec: Codec::Json,
            payload: Bytes::from(tag.to_owned()),
            fingerprint: Some("fp".into()),
        }
    }

    #[test]
    fn cache_accounts_for_eviction_replacement_and_clear() {
        let cache = ResponseCache::new(&IdempotencyConfig::new().max_bytes(12));
        cache.insert("a", entry("aa"));
        cache.insert("b", entry("bb"));
        assert_eq!(cache.bytes(), 12);
        assert!(cache.get("a").is_some());
        cache.insert("c", entry("cc"));
        assert!(cache.get("b").is_none());
        cache.insert("c", entry("x"));
        assert_eq!(cache.bytes(), 11);
        cache.insert("c", entry("oversized"));
        assert_eq!(cache.bytes(), 6);
        assert!(cache.remove("a"));
        assert_eq!(cache.bytes(), 0);
        cache.insert("d", entry("yy"));
        cache.clear();
        assert_eq!(cache.bytes(), 0);
    }

    #[tokio::test]
    async fn cleanup_reclaims_idle_entries_without_lookup() {
        let cache = ResponseCache::new(
            &IdempotencyConfig::new()
                .ttl(Duration::from_millis(5))
                .cleanup_interval(Duration::from_millis(5)),
        );
        cache.insert("a", entry("body"));
        assert!(cache.bytes() > 0);
        tokio::time::timeout(Duration::from_secs(1), async {
            while cache.bytes() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(cache.is_empty());
    }

    #[tokio::test]
    async fn oversized_results_leave_a_bounded_marker_only_for_local_execution() {
        let config = IdempotencyConfig::new()
            .max_bytes(20)
            .method_limit("save@v1", 1);
        let cache = ResponseCache::new(&config);
        cache.insert_for("a", entry("body"), "save@v1", false);
        assert!(cache.is_empty());
        cache.insert_for("a", entry("body"), "save@v2", false);
        assert_eq!(cache.get("a"), Some(entry("body")));
        let runtime = TwoTierIdempotency::new(&config, None);
        let Begin::Execute(Some(lease)) =
            runtime.begin_for("a", Some("fp"), "save@v1").await.unwrap()
        else {
            panic!()
        };
        lease.commit(entry("body")).await.unwrap();
        assert_eq!(
            runtime.begin("a", Some("fp")).await.unwrap_err().code(),
            ErrorCode::IdempotentReplay
        );
        assert!(matches!(
            runtime.begin("a", Some("other")).await.unwrap(),
            Begin::Conflict
        ));
        assert_eq!(
            runtime
                .begin("longer-than-the-limit", None)
                .await
                .unwrap_err()
                .code(),
            ErrorCode::PayloadTooLarge
        );
    }

    struct PendingStore;

    impl IdempotencyStore for PendingStore {
        fn get<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<IdempotencyEntry>>> {
            Box::pin(async { Ok(None) })
        }

        fn set<'a>(
            &'a self,
            _key: &'a str,
            _owner: uuid::Uuid,
            _entry: IdempotencyEntry,
            _ttl: Duration,
        ) -> BoxFuture<'a, Result<bool>> {
            Box::pin(async { panic!("a losing claimant must never commit") })
        }

        fn claim<'a>(
            &'a self,
            _key: &'a str,
            _owner: uuid::Uuid,
            _ttl: Duration,
        ) -> BoxFuture<'a, Result<Claim>> {
            Box::pin(async { Ok(Claim::Lost { existing: None }) })
        }

        fn delete<'a>(&'a self, _key: &'a str, _owner: uuid::Uuid) -> BoxFuture<'a, Result<bool>> {
            Box::pin(async { panic!("a losing claimant must never delete") })
        }

        fn await_result<'a>(
            &'a self,
            _key: &'a str,
            _timeout: Duration,
        ) -> BoxFuture<'a, Result<Option<IdempotencyEntry>>> {
            Box::pin(async { Ok(None) })
        }
    }

    #[tokio::test]
    async fn pending_distributed_owner_never_grants_execution() {
        let idem =
            TwoTierIdempotency::new(&IdempotencyConfig::default(), Some(Arc::new(PendingStore)));
        for _ in 0..2 {
            let error = idem.begin("pending", None).await.unwrap_err();
            assert_eq!(error.code(), ErrorCode::Timeout);
        }
    }

    #[tokio::test]
    async fn single_flight_collapses_concurrent_callers() {
        let idem = Arc::new(TwoTierIdempotency::new(&IdempotencyConfig::new(), None));
        let Begin::Execute(Some(leader)) = idem.begin("k", Some("fp")).await.unwrap() else {
            panic!("first call must own the key");
        };
        let follower = {
            let idem = Arc::clone(&idem);
            tokio::spawn(async move {
                assert!(
                    matches!(idem.begin("k", Some("fp")).await.unwrap(), Begin::Hit(hit) if hit == entry("v1"))
                );
            })
        };
        leader.commit(entry("v1")).await.unwrap();
        follower.await.unwrap();
        assert!(matches!(
            idem.begin("k", Some("other")).await.unwrap(),
            Begin::Conflict
        ));
    }

    #[tokio::test]
    async fn dropping_the_leader_wakes_a_waiting_follower() {
        let idem = TwoTierIdempotency::new(&IdempotencyConfig::new(), None);
        let leader = idem.begin("k", None).await.unwrap();
        assert!(matches!(leader, Begin::Execute(Some(_))));
        let mut follower = std::pin::pin!(idem.begin("k", None));
        assert!(futures::poll!(follower.as_mut()).is_pending());
        drop(leader);
        let result = tokio::time::timeout(Duration::from_secs(1), follower)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Begin::Execute(Some(_))));
    }

    #[test]
    fn keys() {
        assert_eq!(
            client_key("svc", Some("t1"), "m@v1", "k"),
            "3:svc|2:t1|4:m@v1|k"
        );
        assert_eq!(client_key("svc", None, "m@v1", "k"), "3:svc|0:|4:m@v1|k");
        // Tenant and version changes must never surface another entry's response.
        assert_ne!(
            client_key("svc", Some("t1"), "m@v1", "k"),
            client_key("svc", Some("t2"), "m@v1", "k")
        );
        assert_ne!(
            client_key("svc", Some("t1"), "m@v1", "k"),
            client_key("svc", Some("t1"), "m@v2", "k")
        );
        assert_eq!(
            server_key(None, Some("t"), "m", None, "u").unwrap(),
            "0:|1:t|1:m|u"
        );
        assert_eq!(server_key(None, None, "m", Some(""), "").as_deref(), None);
    }
}
