//! The transport-agnostic client: envelope construction, retry, circuit
//! breaking, idempotent replay, hedging and pub/sub decoding.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use futures::stream::BoxStream;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::time::Instant;
use tracing::Instrument;

use crate::codec::Codec;
use crate::compression::{Compression, Encoding, compress, decompress};
use crate::context;
use crate::discovery::{Announcement, DiscoveryConfig, DiscoveryEntry, DiscoveryRegistry};
use crate::error::{Error, ErrorCode, Result};
use crate::filter::SubscriptionFilter;
use crate::idempotency::{IdempotencyConfig, IdempotencyEntry, ResponseCache, client_key};
use crate::metrics;
use crate::resilience::{CircuitBreaker, CircuitBreakerConfig, HedgePolicy, RetryPolicy, hedge};
use crate::server::fingerprint;
use crate::shutdown::Inflight;
use crate::time::unix_millis;
use crate::transport::{Inbound, Outbound, Transport};
use crate::wire::{
    Auth, BROADCAST_TOPIC, DEFAULT_MAX_PAYLOAD_BYTES, DEFAULT_VERSION, DISCOVERY_TOPIC,
    HEADER_ATTEMPT, HEADER_ROOM, MessageType, Meta, Method, Request, Response, ResponseProbe,
    TraceContext, method,
};

/// Whether the operation can safely be sent more than once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallSafety {
    /// Suppress all retries and hedges regardless of client settings.
    SingleAttempt,
    /// A read may use the configured retry and hedge policies.
    ReadOnly,
    /// Sequential retries require a stable application key and shared deduplication.
    IdempotentWrite,
}

/// TypeScript 2.8 key generation policy for queries and one-way sends.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IdempotencyMode {
    /// Generate a stable operation key when none is supplied.
    #[default]
    Auto,
    /// Use only nonempty application keys.
    Explicit,
    /// Drop even caller-supplied keys and bypass the response cache.
    Off,
}

/// Per-call overrides.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct CallOptions {
    pub safety: Option<CallSafety>,
    pub version: Option<String>,
    pub idempotency_key: Option<String>,
    pub idempotency_mode: Option<IdempotencyMode>,
    pub headers: HashMap<String, String>,
    pub tenant_id: Option<String>,
    /// Total time allowed for the operation, including retries and waiting.
    pub timeout: Option<Duration>,
    /// Time allowed for one attempt. Defaults to the operation's remaining time.
    pub attempt_timeout: Option<Duration>,
    /// Maximum physical sends across retries and hedges.
    pub max_physical_calls: Option<u32>,
    pub chain_id: Option<String>,
    pub hedge: Option<HedgePolicy>,
    pub retry: Option<RetryPolicy>,
}

impl CallOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn safety(mut self, safety: CallSafety) -> Self {
        self.safety = Some(safety);
        self
    }

    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    pub fn idempotency_mode(mut self, mode: IdempotencyMode) -> Self {
        self.idempotency_mode = Some(mode);
        self
    }

    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    pub fn tenant_id(mut self, tenant: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant.into());
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn attempt_timeout(mut self, timeout: Duration) -> Self {
        self.attempt_timeout = Some(timeout);
        self
    }

    pub fn max_physical_calls(mut self, max: u32) -> Self {
        self.max_physical_calls = Some(max.max(1));
        self
    }

    pub fn chain_id(mut self, chain_id: impl Into<String>) -> Self {
        self.chain_id = Some(chain_id.into());
        self
    }

    pub fn hedge(mut self, policy: HedgePolicy) -> Self {
        self.hedge = Some(policy);
        self
    }

    pub fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = Some(policy);
        self
    }
}

/// Transport-independent client settings.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ClientConfig {
    pub service_name: Option<String>,
    pub instance_id: String,
    pub auth_token: Option<String>,
    /// Default total time allowed for an operation.
    pub timeout: Duration,
    /// Default maximum duration for a single attempt, when configured.
    pub attempt_timeout: Option<Duration>,
    /// Default total limit on physical sends across retries and hedges.
    pub max_physical_calls: u32,
    pub codec: Codec,
    pub compression: Compression,
    pub max_payload_bytes: usize,
    pub retry: RetryPolicy,
    pub method_safety: HashMap<(String, String), CallSafety>,
    pub circuit_breaker: CircuitBreakerConfig,
    pub idempotency: IdempotencyConfig,
    pub idempotency_mode: IdempotencyMode,
    pub default_version: String,
    pub trace_context: bool,
    pub hedge: Option<HedgePolicy>,
    pub services: Vec<String>,
    pub discovery: Option<DiscoveryConfig>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            service_name: None,
            instance_id: uuid::Uuid::new_v4().to_string(),
            auth_token: None,
            timeout: Duration::from_secs(20),
            attempt_timeout: None,
            max_physical_calls: 3,
            codec: Codec::default(),
            compression: Compression::default(),
            max_payload_bytes: DEFAULT_MAX_PAYLOAD_BYTES,
            retry: RetryPolicy::disabled(),
            method_safety: HashMap::new(),
            circuit_breaker: CircuitBreakerConfig::default(),
            idempotency: IdempotencyConfig::default(),
            idempotency_mode: IdempotencyMode::Auto,
            default_version: DEFAULT_VERSION.to_owned(),
            trace_context: false,
            hedge: None,
            services: Vec::new(),
            discovery: None,
        }
    }
}

impl ClientConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Identity stamped into `meta.service`; peers use it for ACL decisions.
    pub fn service_name(mut self, name: impl Into<String>) -> Self {
        self.service_name = Some(name.into());
        self
    }

    pub fn instance_id(mut self, id: impl Into<String>) -> Self {
        self.instance_id = id.into();
        self
    }

    pub fn auth_token(mut self, token: impl Into<String>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn attempt_timeout(mut self, timeout: Duration) -> Self {
        self.attempt_timeout = Some(timeout);
        self
    }

    pub fn max_physical_calls(mut self, max: u32) -> Self {
        self.max_physical_calls = max.max(1);
        self
    }

    pub fn codec(mut self, codec: Codec) -> Self {
        self.codec = codec;
        self
    }

    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    pub fn max_payload_bytes(mut self, bytes: usize) -> Self {
        self.max_payload_bytes = bytes;
        self
    }

    /// Register a policy for a service and method. Exact versions take precedence.
    pub fn method_safety(mut self, service: &str, method: &str, safety: CallSafety) -> Self {
        self.method_safety
            .insert((service.to_ascii_lowercase(), method.to_owned()), safety);
        self
    }

    pub fn idempotency_mode(mut self, mode: IdempotencyMode) -> Self {
        self.idempotency_mode = mode;
        self
    }

    fn supplied_key<'a>(&self, opts: &'a CallOptions) -> Option<&'a str> {
        opts.idempotency_key.as_deref().filter(|key| {
            !key.is_empty()
                && opts.idempotency_mode.unwrap_or(self.idempotency_mode) != IdempotencyMode::Off
        })
    }

    fn operation_key(&self, opts: &CallOptions) -> Option<String> {
        self.supplied_key(opts).map(str::to_owned).or_else(|| {
            (opts.idempotency_mode.unwrap_or(self.idempotency_mode) == IdempotencyMode::Auto)
                .then(|| uuid::Uuid::now_v7().to_string())
        })
    }

    fn policies(
        &self,
        service: &str,
        method: &str,
        opts: &CallOptions,
    ) -> Result<(RetryPolicy, Option<HedgePolicy>)> {
        let configured = if self.method_safety.is_empty() {
            None
        } else {
            let versioned = method::with_version(
                method,
                opts.version.as_deref().unwrap_or(&self.default_version),
            );
            let base = Method::parse(&versioned).name.to_owned();
            self.method_safety
                .get(&(service.to_owned(), versioned))
                .or_else(|| self.method_safety.get(&(service.to_owned(), base)))
                .copied()
        };
        let safety = opts.safety.or(configured);
        let keyed = self.supplied_key(opts).is_some();
        if !keyed && safety == Some(CallSafety::IdempotentWrite) {
            return Err(Error::bad_request(
                "An idempotent write requires a stable idempotency key",
            ));
        }
        if !keyed && opts.idempotency_mode.unwrap_or(self.idempotency_mode) != IdempotencyMode::Auto
        {
            return Ok((RetryPolicy::disabled(), None));
        }
        let retry = opts.retry.clone().unwrap_or_else(|| self.retry.clone());
        match safety {
            Some(CallSafety::SingleAttempt) => Ok((RetryPolicy::disabled(), None)),
            Some(CallSafety::IdempotentWrite) => Ok((retry, None)),
            Some(CallSafety::ReadOnly) | None => Ok((retry, opts.hedge.or(self.hedge))),
        }
    }

    pub fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = policy;
        self
    }

    pub fn circuit_breaker(mut self, config: CircuitBreakerConfig) -> Self {
        self.circuit_breaker = config;
        self
    }

    pub fn idempotency(mut self, config: IdempotencyConfig) -> Self {
        self.idempotency = config;
        self
    }

    pub fn default_version(mut self, version: impl Into<String>) -> Self {
        self.default_version = version.into();
        self
    }

    /// Stamps a W3C `traceparent` on every envelope, continuing the inbound trace inside handlers.
    pub fn trace_context(mut self, enabled: bool) -> Self {
        self.trace_context = enabled;
        self
    }

    pub fn hedge(mut self, policy: HedgePolicy) -> Self {
        self.hedge = Some(policy);
        self
    }

    /// Restricts calls to the listed services; an empty list allows any target.
    pub fn services(mut self, names: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.services = names
            .into_iter()
            .map(|n| n.as_ref().to_ascii_lowercase())
            .collect();
        self
    }

    pub fn discovery(mut self, config: DiscoveryConfig) -> Self {
        self.discovery = Some(config);
        self
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CallDeadline {
    started: Instant,
    timeout: Duration,
}

impl CallDeadline {
    pub(crate) fn new(timeout: Duration) -> Self {
        Self {
            started: Instant::now(),
            timeout,
        }
    }

    pub(crate) fn remaining(self, service: &str, method: &str) -> Result<Duration> {
        let remaining = self.timeout.saturating_sub(self.started.elapsed());
        if remaining.is_zero() {
            return Err(self.error(service, method));
        }
        Ok(remaining)
    }

    pub(crate) fn attempt(
        self,
        timeout: Option<Duration>,
        service: &str,
        method: &str,
    ) -> Result<Self> {
        let Some(timeout) = timeout else {
            return Ok(self);
        };
        let attempt = Self::new(timeout);
        if timeout < self.remaining(service, method)? {
            Ok(attempt)
        } else {
            Ok(self)
        }
    }

    fn error(self, service: &str, method: &str) -> Error {
        Error::timeout(service, method, self.timeout)
    }

    pub(crate) async fn run<T>(
        self,
        service: &str,
        method: &str,
        future: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.remaining(service, method)?;
        let result = match self.started.checked_add(self.timeout) {
            Some(deadline) => tokio::time::timeout_at(deadline, future)
                .await
                .map_err(|_| self.error(service, method))?,
            None => future.await,
        };
        // Synchronous encoding and decoding can run past a Tokio timer's wakeup.
        self.remaining(service, method)?;
        result
    }
}

struct CallBudget {
    deadline: CallDeadline,
    attempt_timeout: Option<Duration>,
    remaining_calls: AtomicU32,
}

impl CallBudget {
    fn new(config: &ClientConfig, opts: &CallOptions) -> Self {
        Self {
            deadline: CallDeadline::new(opts.timeout.unwrap_or(config.timeout)),
            attempt_timeout: opts.attempt_timeout.or(config.attempt_timeout),
            remaining_calls: AtomicU32::new(
                opts.max_physical_calls
                    .unwrap_or(config.max_physical_calls)
                    .max(1),
            ),
        }
    }

    async fn execute<T, F, Fut>(
        &self,
        service: &str,
        method: &str,
        retry: &RetryPolicy,
        hedge_policy: Option<HedgePolicy>,
        attempt: F,
    ) -> Result<T>
    where
        F: Fn(u32, CallDeadline) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let attempt = &attempt;
        let remaining = || self.remaining_calls.load(Ordering::Relaxed);
        self.deadline
            .run(
                service,
                method,
                retry.run_while(
                    || remaining() > 0,
                    |round| async move {
                        let send = |_| async {
                            let deadline =
                                self.deadline
                                    .attempt(self.attempt_timeout, service, method)?;
                            // Each wave starts at most the remaining number of sends.
                            self.remaining_calls.fetch_sub(1, Ordering::Relaxed);
                            deadline
                                .run(service, method, attempt(round, deadline))
                                .await
                        };
                        match hedge_policy {
                            Some(mut policy) => {
                                policy.copies = policy.copies.min(remaining());
                                hedge(policy, send).await
                            }
                            None => send(1).await,
                        }
                    },
                ),
            )
            .await
    }
}

/// An envelope ready to leave the process.
#[derive(Debug, Clone)]
pub struct Encoded {
    pub uuid: String,
    pub method: String,
    pub meta: Meta,
    pub payload: Bytes,
    /// Uncompressed envelope bytes, as encoded by the client's codec.
    pub raw: Bytes,
    pub encoding: Encoding,
}

impl Encoded {
    pub fn outbound(&self) -> Outbound {
        let headers = self.meta.headers.clone().unwrap_or_default();
        Outbound::new(self.payload.clone())
            .with_headers(headers)
            .encoded(self.encoding)
    }
}

pub(crate) struct Core {
    pub config: ClientConfig,
    pub breaker: CircuitBreaker,
    pub cache: ResponseCache,
    pub inflight: Inflight,
}

impl Core {
    pub fn new(config: ClientConfig) -> Self {
        Self {
            breaker: CircuitBreaker::new(config.circuit_breaker.clone()),
            cache: ResponseCache::new(&config.idempotency),
            inflight: Inflight::new(),
            config,
        }
    }

    pub fn build_meta(&self, kind: MessageType, opts: &CallOptions) -> Meta {
        let mut meta = Meta::new();
        meta.kind = Some(kind);
        meta.service = self.config.service_name.clone();
        meta.instance_id = Some(self.config.instance_id.clone());
        meta.ts = Some(unix_millis());
        meta.version = Some(
            opts.version
                .clone()
                .unwrap_or_else(|| self.config.default_version.clone()),
        );
        meta.auth = self.config.auth_token.clone().map(Auth::token);
        meta.codec = Some(self.config.codec.name().to_owned());
        meta.idempotency_key = self.config.supplied_key(opts).map(str::to_owned);
        meta.tenant_id = opts.tenant_id.clone();
        meta.headers = (!opts.headers.is_empty()).then(|| opts.headers.clone());
        meta.nevo_chain_id = Some(context::resolve_outbound(opts.chain_id.as_deref()));
        let current = context::current();
        meta.nevo_parent_uuid = current.as_ref().and_then(|c| c.parent_uuid.clone());
        if self.config.trace_context {
            let inherited = current
                .as_ref()
                .and_then(|c| c.trace.as_ref())
                .and_then(|t| t.traceparent.as_deref())
                .and_then(context::child_traceparent);
            let mut trace = TraceContext::new(inherited.unwrap_or_else(context::new_traceparent));
            trace.tracestate = current
                .as_ref()
                .and_then(|c| c.trace.as_ref())
                .and_then(|t| t.tracestate.clone());
            meta.trace = Some(trace);
        }
        meta
    }

    pub fn encode_request<P: Serialize + ?Sized>(
        &self,
        method_name: &str,
        params: &P,
        kind: MessageType,
        opts: &CallOptions,
    ) -> Result<Encoded> {
        let uuid = uuid::Uuid::now_v7().to_string();
        let meta = self.build_meta(kind, opts);
        let versioned = method::with_version(
            method_name,
            opts.version
                .as_deref()
                .unwrap_or(&self.config.default_version),
        );
        let envelope =
            Request::new(uuid.clone(), versioned.clone(), params).with_meta(meta.clone());
        let raw = self.config.codec.encode(&envelope)?;
        if raw.len() > self.config.max_payload_bytes {
            return Err(Error::payload_too_large(
                raw.len(),
                self.config.max_payload_bytes,
            ));
        }
        let (payload, encoding) = compress(raw.clone(), &self.config.compression)?;
        metrics::observe(
            metrics::PAYLOAD_BYTES,
            vec![
                ("direction", "out".into()),
                (
                    "service",
                    self.config.service_name.clone().unwrap_or_default(),
                ),
            ],
            payload.len() as f64,
        );
        let mut meta = meta;
        meta.content_encoding = Some(encoding);
        Ok(Encoded {
            uuid,
            method: versioned,
            meta,
            payload,
            raw,
            encoding,
        })
    }

    /// Decompresses and sniffs an inbound envelope, returning the codec and raw bytes.
    pub fn unpack(&self, inbound: &Inbound) -> Result<(Codec, Bytes)> {
        let encoding = inbound
            .content_encoding()
            .ok_or_else(|| Error::bad_request("Unsupported content-encoding on inbound message"))?;
        let raw = decompress(
            inbound.payload.clone(),
            encoding,
            self.config.max_payload_bytes,
        )?;
        if raw.len() > self.config.max_payload_bytes {
            return Err(Error::payload_too_large(
                raw.len(),
                self.config.max_payload_bytes,
            ));
        }
        metrics::observe(
            metrics::PAYLOAD_BYTES,
            vec![
                ("direction", "in".into()),
                (
                    "service",
                    self.config.service_name.clone().unwrap_or_default(),
                ),
            ],
            raw.len() as f64,
        );
        Ok((Codec::detect(&raw).unwrap_or(self.config.codec), raw))
    }

    pub fn unwrap_response<R: DeserializeOwned>(
        codec: Codec,
        raw: &[u8],
        service: &str,
    ) -> Result<R> {
        let probe: ResponseProbe = codec.decode(raw)?;
        if let Some(wire) = probe.params.error {
            return Err(Error::from_wire(wire, Some(service)));
        }
        let response: Response<R> = codec.decode(raw)?;
        Ok(response.params.result)
    }
}

impl fmt::Debug for Core {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Core")
            .field("config", &self.config)
            .finish()
    }
}

struct DiscoveryState {
    registry: Arc<DiscoveryRegistry>,
    config: DiscoveryConfig,
}

struct Inner<T> {
    core: Core,
    transport: T,
    discovery: Option<DiscoveryState>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

/// A messaging client over any [`Transport`]. Cheap to clone.
pub struct Client<T: Transport> {
    inner: Arc<Inner<T>>,
}

impl<T: Transport> Clone for Client<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Transport> fmt::Debug for Client<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("transport", &self.inner.transport.name())
            .field("service", &self.inner.core.config.service_name)
            .finish()
    }
}

/// Options for [`Client::subscribe`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct SubscribeOptions {
    pub queue_group: Option<String>,
    pub filter: Option<SubscriptionFilter>,
    pub room: Option<String>,
}

impl SubscribeOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Load-balances deliveries across subscribers sharing the group.
    pub fn queue_group(mut self, group: impl Into<String>) -> Self {
        self.queue_group = Some(group.into());
        self
    }

    pub fn filter(mut self, filter: SubscriptionFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    pub fn room(mut self, room: impl Into<String>) -> Self {
        self.room = Some(room.into());
        self
    }
}

/// A decoded pub/sub or broadcast delivery.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Message<P> {
    pub params: P,
    pub meta: Meta,
    pub uuid: String,
    pub method: String,
    pub subject: String,
}

/// Decoded messages from a subscription; dropping it unsubscribes.
pub struct Subscription<P> {
    stream: BoxStream<'static, Inbound>,
    core: Arc<dyn Unpacker>,
    method: Option<String>,
    filter: Option<SubscriptionFilter>,
    room: Option<String>,
    _params: PhantomData<fn() -> P>,
}

pub(crate) trait Unpacker: Send + Sync {
    fn unpack(&self, inbound: &Inbound) -> Result<(Codec, Bytes)>;
}

impl<T: Transport> Unpacker for Inner<T> {
    fn unpack(&self, inbound: &Inbound) -> Result<(Codec, Bytes)> {
        self.core.unpack(inbound)
    }
}

impl<P> fmt::Debug for Subscription<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("method", &self.method)
            .finish()
    }
}

impl<P> Subscription<P> {
    #[cfg_attr(not(feature = "nats"), allow(dead_code))]
    pub(crate) fn raw(stream: BoxStream<'static, Inbound>, unpacker: Arc<dyn Unpacker>) -> Self {
        Self {
            stream,
            core: unpacker,
            method: None,
            filter: None,
            room: None,
            _params: PhantomData,
        }
    }
}

impl<P: DeserializeOwned> Subscription<P> {
    fn decode(&self, inbound: Inbound) -> Result<Option<Message<P>>> {
        let (codec, raw) = self.core.unpack(&inbound)?;
        let head: crate::wire::RequestHead = codec.decode(&raw)?;
        if let Some(wanted) = &self.method {
            let base = Method::parse(&head.method).name;
            if head.method != *wanted && base != wanted {
                return Ok(None);
            }
        }
        let meta = head.meta.unwrap_or_default();
        if let Some(filter) = &self.filter
            && !filter.matches(Some(&meta))
        {
            return Ok(None);
        }
        if let Some(room) = &self.room
            && meta.header(HEADER_ROOM) != Some(room.as_str())
        {
            return Ok(None);
        }
        let request: Request<P> = codec.decode(&raw)?;
        Ok(Some(Message {
            params: request.params,
            meta,
            uuid: head.uuid,
            method: head.method,
            subject: inbound.subject,
        }))
    }
}

impl<P: DeserializeOwned> Stream for Subscription<P> {
    type Item = Result<Message<P>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match self.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(inbound)) => match self.decode(inbound) {
                    Ok(Some(message)) => return Poll::Ready(Some(Ok(message))),
                    Ok(None) => continue,
                    Err(err) => return Poll::Ready(Some(Err(err))),
                },
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<T: Transport> Client<T> {
    /// Wraps a connected transport. Must be called inside a Tokio runtime.
    pub fn new(transport: T, config: ClientConfig) -> Self {
        let discovery = config.discovery.clone().map(|config| DiscoveryState {
            registry: Arc::new(DiscoveryRegistry::with_capacity(
                config.ttl,
                config.max_entries,
            )),
            config,
        });
        let client = Self {
            inner: Arc::new(Inner {
                core: Core::new(config),
                transport,
                discovery,
                tasks: Mutex::new(Vec::new()),
            }),
        };
        client.start_discovery();
        client
    }

    pub fn transport(&self) -> &T {
        &self.inner.transport
    }

    pub fn config(&self) -> &ClientConfig {
        &self.inner.core.config
    }

    pub fn instance_id(&self) -> &str {
        &self.inner.core.config.instance_id
    }

    pub fn circuit_breaker(&self) -> &CircuitBreaker {
        &self.inner.core.breaker
    }

    pub fn response_cache(&self) -> &ResponseCache {
        &self.inner.core.cache
    }

    #[cfg_attr(not(feature = "nats"), allow(dead_code))]
    pub(crate) fn core(&self) -> &Core {
        &self.inner.core
    }

    #[cfg_attr(not(feature = "nats"), allow(dead_code))]
    pub(crate) fn unpacker(&self) -> Arc<dyn Unpacker> {
        self.inner.clone()
    }

    /// Validates and normalises a target service name.
    pub fn target(&self, service: &str) -> Result<String> {
        let normalized = service.to_ascii_lowercase();
        let services = &self.inner.core.config.services;
        if normalized != BROADCAST_TOPIC && !services.is_empty() && !services.contains(&normalized)
        {
            return Err(Error::new(
                ErrorCode::ServiceNotFound,
                format!("Service {service:?} is not registered in this client"),
            )
            .with_detail("availableServices", services.clone()));
        }
        Ok(normalized)
    }

    pub async fn query<P, R>(&self, service: &str, method: &str, params: &P) -> Result<R>
    where
        P: Serialize + ?Sized,
        R: DeserializeOwned,
    {
        self.query_with(service, method, params, CallOptions::default())
            .await
    }

    pub async fn query_with<P, R>(
        &self,
        service: &str,
        method: &str,
        params: &P,
        opts: CallOptions,
    ) -> Result<R>
    where
        P: Serialize + ?Sized,
        R: DeserializeOwned,
    {
        let core = &self.inner.core;
        let budget = CallBudget::new(&core.config, &opts);
        let service = self.target(service)?;
        let transport = &self.inner.transport;
        let (retry, hedge_policy) = core.config.policies(&service, method, &opts)?;
        budget.deadline.remaining(&service, method)?;
        // The cache key matches the server key's scope: target service, tenant,
        // versioned method and the idempotency key, so a tenant or version
        // change is always a miss instead of a replay.
        let versioned_method = method::with_version(
            method,
            opts.version
                .as_deref()
                .unwrap_or(&core.config.default_version),
        );
        let cache_key = core
            .config
            .supplied_key(&opts)
            .filter(|_| core.cache.is_enabled())
            .map(|k| client_key(&service, opts.tenant_id.as_deref(), &versioned_method, k));
        // Fingerprint the params exactly as the server does; uuid and meta never
        // enter the hash, so this can be computed from a local encode of the call.
        let fingerprint = match &cache_key {
            Some(_) => {
                let probe = core.encode_request(method, params, MessageType::Query, &opts)?;
                fingerprint::of_params(core.config.codec, &probe.raw)
            }
            None => None,
        };
        budget.deadline.remaining(&service, method)?;
        if let Some(key) = &cache_key
            && let Some(entry) = core.cache.get(key)
        {
            if entry.fingerprint.as_deref() != fingerprint.as_deref() {
                return Err(Error::new(
                    ErrorCode::IdempotencyKeyConflict,
                    format!(
                        "Idempotency key was already used for a different request payload on {method}"
                    ),
                ));
            }
            let value = Core::unwrap_response(entry.codec, &entry.payload, &service);
            budget.deadline.remaining(&service, method)?;
            return value;
        }

        let mut opts = opts;
        opts.idempotency_key = core.config.operation_key(&opts);
        let breaker_key = format!("{service}:{method}");
        core.breaker.before(&breaker_key)?;

        let attempt = |attempt: u32, deadline: CallDeadline| {
            let mut call = opts.clone();
            call.headers
                .insert(HEADER_ATTEMPT.to_owned(), attempt.to_string());
            let service = service.clone();
            let cache_key = cache_key.clone();
            let fingerprint = fingerprint.clone();
            async move {
                let encoded = core.encode_request(method, params, MessageType::Query, &call)?;
                let outbound = encoded.outbound();
                let span = tracing::debug_span!(
                    "nevo.client.query",
                    service = %service,
                    method = %method,
                    uuid = %encoded.uuid,
                    attempt,
                );
                let timeout = deadline.remaining(&service, method)?;
                let inbound = transport
                    .request(&service, outbound, timeout)
                    .instrument(span)
                    .await
                    .map_err(|err| remap_transport_error(err, &service, method, timeout))?;
                let (codec, raw) = core.unpack(&inbound)?;
                let value = Core::unwrap_response::<R>(codec, &raw, &service)?;
                deadline.remaining(&service, method)?;
                if let Some(key) = &cache_key {
                    core.cache.insert_for(
                        key,
                        IdempotencyEntry {
                            codec,
                            payload: raw,
                            fingerprint,
                        },
                        &encoded.method,
                        false,
                    );
                }
                metrics::increment(
                    metrics::REQUESTS_TOTAL,
                    vec![
                        ("transport", transport.name().to_owned()),
                        ("service", service.clone()),
                        ("method", Method::parse(method).name.to_owned()),
                        ("role", "client".into()),
                    ],
                );
                if attempt > 1 {
                    metrics::increment(
                        metrics::RETRIES_TOTAL,
                        vec![
                            ("transport", transport.name().to_owned()),
                            ("service", service.clone()),
                            ("method", Method::parse(method).name.to_owned()),
                        ],
                    );
                }
                Ok(value)
            }
        };

        let result = core
            .inflight
            .track(budget.execute(&service, method, &retry, hedge_policy, attempt))
            .await;
        match &result {
            Ok(_) => core.breaker.on_success(&breaker_key),
            Err(err) => core.breaker.on_failure(&breaker_key, err),
        }
        result
    }

    pub async fn emit<P: Serialize + ?Sized>(
        &self,
        service: &str,
        method: &str,
        params: &P,
    ) -> Result<()> {
        self.emit_with(service, method, params, CallOptions::default())
            .await
    }

    pub async fn emit_with<P: Serialize + ?Sized>(
        &self,
        service: &str,
        method: &str,
        params: &P,
        opts: CallOptions,
    ) -> Result<()> {
        let service = self.target(service)?;
        self.dispatch(
            &service,
            method,
            params,
            MessageType::Emit,
            opts,
            |outbound| self.inner.transport.send(&service, outbound),
        )
        .await
    }

    pub async fn publish<P: Serialize + ?Sized>(
        &self,
        service: &str,
        method: &str,
        params: &P,
    ) -> Result<()> {
        self.publish_with(service, method, params, CallOptions::default())
            .await
    }

    pub async fn publish_with<P: Serialize + ?Sized>(
        &self,
        service: &str,
        method: &str,
        params: &P,
        opts: CallOptions,
    ) -> Result<()> {
        let service = self.target(service)?;
        self.dispatch(
            &service,
            method,
            params,
            MessageType::Sub,
            opts,
            |outbound| self.inner.transport.publish(&service, method, outbound),
        )
        .await
    }

    async fn dispatch<'a, P, F, Fut>(
        &'a self,
        service: &'a str,
        method: &'a str,
        params: &'a P,
        kind: MessageType,
        opts: CallOptions,
        send: F,
    ) -> Result<()>
    where
        P: Serialize + ?Sized,
        F: Fn(Outbound) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let core = &self.inner.core;
        let budget = CallBudget::new(&core.config, &opts);
        let (retry, _) = core.config.policies(service, method, &opts)?;
        // A one-way operation can be retried only with an application key.
        let retry = if core.config.supplied_key(&opts).is_some() {
            retry
        } else {
            RetryPolicy::disabled()
        };
        let mut opts = opts;
        opts.idempotency_key = core.config.operation_key(&opts);
        let breaker_key = format!("{service}:{method}");
        core.breaker.before(&breaker_key)?;
        let send = &send;
        let opts = &opts;
        let result = core
            .inflight
            .track(
                budget.execute(service, method, &retry, None, |_, deadline| async move {
                    let encoded = core.encode_request(method, params, kind, opts)?;
                    let outbound = encoded.outbound();
                    deadline.remaining(service, method)?;
                    send(outbound).await
                }),
            )
            .await;
        match &result {
            Ok(_) => core.breaker.on_success(&breaker_key),
            Err(err) => core.breaker.on_failure(&breaker_key, err),
        }
        result
    }

    pub async fn broadcast<P: Serialize + ?Sized>(&self, method: &str, params: &P) -> Result<()> {
        self.broadcast_with(method, params, CallOptions::default())
            .await
    }

    pub async fn broadcast_with<P: Serialize + ?Sized>(
        &self,
        method: &str,
        params: &P,
        opts: CallOptions,
    ) -> Result<()> {
        let core = &self.inner.core;
        let deadline = CallDeadline::new(opts.timeout.unwrap_or(core.config.timeout));
        let deadline = deadline.attempt(
            opts.attempt_timeout.or(core.config.attempt_timeout),
            BROADCAST_TOPIC,
            method,
        )?;
        deadline
            .run(BROADCAST_TOPIC, method, async {
                let encoded = core.encode_request(method, params, MessageType::Broadcast, &opts)?;
                let outbound = encoded.outbound();
                deadline.remaining(BROADCAST_TOPIC, method)?;
                self.inner.transport.broadcast(method, outbound).await
            })
            .await
    }

    /// Subscribes to `service`'s published `method`; use `"__broadcast"` for broadcasts.
    pub async fn subscribe<P: DeserializeOwned>(
        &self,
        service: &str,
        method: &str,
        opts: SubscribeOptions,
    ) -> Result<Subscription<P>> {
        let service = self.target(service)?;
        let stream = self
            .inner
            .transport
            .subscribe(&service, method, opts.queue_group.as_deref())
            .await?;
        let is_pattern = method.contains(['*', '>']);
        Ok(Subscription {
            stream,
            core: self.inner.clone(),
            method: (!method.is_empty() && !is_pattern).then(|| method.to_owned()),
            filter: opts.filter.filter(|f| !f.is_empty()),
            room: opts.room,
            _params: PhantomData,
        })
    }

    pub fn discovered(&self) -> Vec<DiscoveryEntry> {
        self.inner
            .discovery
            .as_ref()
            .map(|d| {
                d.registry.prune();
                d.registry.list()
            })
            .unwrap_or_default()
    }

    pub fn is_service_available(&self, service: &str) -> bool {
        self.inner
            .discovery
            .as_ref()
            .is_some_and(|d| d.registry.is_available(&service.to_ascii_lowercase()))
    }

    pub fn discovery_registry(&self) -> Option<&Arc<DiscoveryRegistry>> {
        self.inner.discovery.as_ref().map(|d| &d.registry)
    }

    pub async fn flush(&self) -> Result<()> {
        self.inner.transport.flush().await
    }

    /// Drains in-flight calls (bounded by `timeout`), stops background tasks and closes the transport.
    pub async fn close(&self, timeout: Duration) -> Result<()> {
        let core = &self.inner.core;
        core.inflight.begin_shutdown();
        if !core.inflight.drain(timeout).await {
            tracing::warn!(
                event = "client.drain_timeout",
                remaining = core.inflight.count(),
                "closing with calls still in flight"
            );
        }
        for task in self.inner.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
        self.inner.transport.close().await
    }

    fn start_discovery(&self) {
        let Some(state) = &self.inner.discovery else {
            return;
        };
        let inner = Arc::clone(&self.inner);
        let registry = Arc::clone(&state.registry);
        let listener = tokio::spawn(async move {
            let mut stream = match inner.transport.subscribe_raw(DISCOVERY_TOPIC).await {
                Ok(stream) => stream,
                Err(err) => {
                    tracing::error!(event = "discovery.subscribe_failed", error = %err);
                    return;
                }
            };
            use futures::StreamExt;
            while let Some(inbound) = stream.next().await {
                let outcome = inner
                    .core
                    .unpack(&inbound)
                    .and_then(|(codec, raw)| codec.decode::<Announcement>(&raw));
                match outcome {
                    Ok(announcement) => registry.update(announcement),
                    Err(err) => tracing::debug!(event = "discovery.parse_error", error = %err),
                }
            }
        });
        let inner = Arc::clone(&self.inner);
        let heartbeat = tokio::spawn(async move {
            let Some(state) = &inner.discovery else {
                return;
            };
            let mut ticker = tokio::time::interval(state.config.heartbeat);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                state.registry.prune();
                let config = &inner.core.config;
                let mut announcement = Announcement::new(
                    config
                        .service_name
                        .clone()
                        .unwrap_or_else(|| "unknown".into()),
                    config.instance_id.clone(),
                    inner.transport.name(),
                );
                announcement.client_id = config.service_name.clone();
                announcement.host = state.config.host.clone();
                announcement.port = state.config.port;
                announcement.version = state.config.version.clone();
                announcement.capabilities = (!state.config.capabilities.is_empty())
                    .then(|| state.config.capabilities.clone());
                let payload = match config.codec.encode(&announcement) {
                    Ok(payload) => payload,
                    Err(err) => {
                        tracing::error!(event = "discovery.encode_failed", error = %err);
                        continue;
                    }
                };
                if let Err(err) = inner
                    .transport
                    .publish_raw(DISCOVERY_TOPIC, Outbound::new(payload))
                    .await
                {
                    tracing::warn!(event = "discovery.publish_failed", error = %err);
                }
            }
        });
        self.inner
            .tasks
            .lock()
            .unwrap()
            .extend([listener, heartbeat]);
    }
}

fn remap_transport_error(err: Error, service: &str, method: &str, timeout: Duration) -> Error {
    match err.code() {
        ErrorCode::Timeout if err.service().is_none() => Error::timeout(service, method, timeout),
        _ if err.service().is_none() => err.with_service(service),
        _ => err,
    }
}

impl<T> Drop for Inner<T> {
    fn drop(&mut self) {
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_carries_identity_and_chain() {
        let core = Core::new(
            ClientConfig::new()
                .service_name("caller")
                .auth_token("t")
                .trace_context(true),
        );
        let opts = CallOptions::new()
            .idempotency_key("k")
            .tenant_id("t1")
            .header("x", "y");
        let meta = core.build_meta(MessageType::Query, &opts);
        assert_eq!(meta.kind, Some(MessageType::Query));
        assert_eq!(meta.service.as_deref(), Some("caller"));
        assert_eq!(meta.auth_token(), Some("t"));
        assert_eq!(meta.idempotency_key.as_deref(), Some("k"));
        assert_eq!(meta.tenant_id.as_deref(), Some("t1"));
        assert_eq!(meta.header("x"), Some("y"));
        assert_eq!(meta.nevo_chain_id.as_ref().unwrap().len(), 36);
        assert_eq!(meta.traceparent().unwrap().len(), 55);
    }

    #[test]
    fn encode_request_versions_method_and_respects_payload_limit() {
        let core = Core::new(ClientConfig::new().codec(Codec::Json));
        let encoded = core
            .encode_request(
                "user.get",
                &serde_json::json!({"id": 1}),
                MessageType::Query,
                &CallOptions::new(),
            )
            .unwrap();
        assert_eq!(encoded.method, "user.get@v1");
        let envelope: Request<serde_json::Value> = Codec::Json.decode(&encoded.payload).unwrap();
        assert_eq!(envelope.method, "user.get@v1");
        assert_eq!(envelope.meta.unwrap().kind, Some(MessageType::Query));
        let tiny = Core::new(ClientConfig::new().max_payload_bytes(8));
        let err = tiny
            .encode_request(
                "m",
                &"x".repeat(100),
                MessageType::Emit,
                &CallOptions::new(),
            )
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::PayloadTooLarge);
    }

    #[test]
    fn unwrap_response_surfaces_remote_errors() {
        let err = Error::new(ErrorCode::ValidationFailed, "bad").with_service("remote");
        let raw = Codec::Json
            .encode(&Response::from_error("u", "m", &err))
            .unwrap();
        let out = Core::unwrap_response::<u8>(Codec::Json, &raw, "svc").unwrap_err();
        assert_eq!(out.code(), ErrorCode::ValidationFailed);
        assert_eq!(out.service(), Some("remote"));
        let ok = Codec::Json
            .encode(&Response::success("u", "m", 7u8))
            .unwrap();
        assert_eq!(
            Core::unwrap_response::<u8>(Codec::Json, &ok, "svc").unwrap(),
            7
        );
    }
}
