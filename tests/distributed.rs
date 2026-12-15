use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use nevo_messaging::idempotency::{Claim, IdempotencyConfig, IdempotencyEntry, IdempotencyStore};
use nevo_messaging::transport::Inbound;
use nevo_messaging::{
    BigInt, Codec, Context, Error, ErrorCode, Meta, Request, Response, Result, Router,
};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Clone, Copy, Default)]
enum Mode {
    #[default]
    Commit,
    Lost,
    Unavailable,
    Uncertain,
}

#[derive(Default)]
struct Shared {
    entries: Mutex<HashMap<String, (Uuid, Option<IdempotencyEntry>)>>,
    mode: Mode,
    pending: tokio::sync::Notify,
    finish: tokio::sync::Notify,
}

impl IdempotencyStore for Shared {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<IdempotencyEntry>>> {
        Box::pin(async move {
            Ok(self
                .entries
                .lock()
                .unwrap()
                .get(key)
                .and_then(|(_, entry)| entry.clone()))
        })
    }

    fn claim<'a>(&'a self, key: &'a str, owner: Uuid, _: Duration) -> BoxFuture<'a, Result<Claim>> {
        Box::pin(async move {
            let mut entries = self.entries.lock().unwrap();
            if let Some((_, existing)) = entries.get(key) {
                if existing.is_none() {
                    self.pending.notify_one();
                }
                return Ok(Claim::Lost {
                    existing: existing.clone(),
                });
            }
            entries.insert(key.to_owned(), (owner, None));
            Ok(Claim::Acquired)
        })
    }

    fn set<'a>(
        &'a self,
        key: &'a str,
        owner: Uuid,
        result: IdempotencyEntry,
        _: Duration,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            match self.mode {
                Mode::Lost => return Ok(false),
                Mode::Unavailable => return Err(Error::from_code(ErrorCode::ServiceUnavailable)),
                Mode::Uncertain => return Err(Error::from_code(ErrorCode::Timeout)),
                Mode::Commit => {}
            }
            let mut entries = self.entries.lock().unwrap();
            let Some((current, entry)) = entries.get_mut(key) else {
                return Ok(false);
            };
            if owner != *current {
                return Ok(false);
            }
            *entry = Some(result);
            Ok(true)
        })
    }

    fn delete<'a>(&'a self, key: &'a str, owner: Uuid) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let mut entries = self.entries.lock().unwrap();
            if entries.get(key).is_some_and(|(id, _)| *id == owner) {
                entries.remove(key);
                return Ok(true);
            }
            Ok(false)
        })
    }
}

async fn call(router: &Router, codec: Codec, uuid: &str, amount: u32) -> Response<Value> {
    let mut meta = Meta::new();
    meta.idempotency_key = Some("operation".into());
    meta.nevo_chain_id = Some(format!("chain-{uuid}"));
    meta.set_header("correlation", uuid);
    let request = Request::new(uuid, "save@v1", amount).with_meta(meta);
    let out = router
        .handle(Inbound::new(
            "orders-events",
            codec.encode(&request).unwrap(),
        ))
        .await;
    assert_eq!(Codec::detect(&out.payload), Some(codec));
    codec.decode(&out.payload).unwrap()
}

#[tokio::test]
async fn overlapping_replicas_rebind_the_result_to_each_request() {
    let store = Arc::new(Shared::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let make = || {
        let hits = calls.clone();
        let gate = store.clone();
        Router::new("orders")
            .idempotency(IdempotencyConfig::new().max_entry_bytes(1))
            .idempotency_store(store.clone())
            .route("save", move |_: Context, amount: u32| {
                let gate = gate.clone();
                hits.fetch_add(1, Ordering::SeqCst);
                async move {
                    gate.finish.notified().await;
                    Ok((amount, BigInt::from(5u8), "@@nevo:bigint:5"))
                }
            })
    };
    let a = make();
    let b = make();
    let (first, second, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(
            biased;
            call(&a, Codec::default(), "first", 7),
            call(&b, Codec::Json, "second", 7),
            async {
                store.pending.notified().await;
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                store.finish.notify_one();
            }
        )
    })
    .await
    .unwrap();
    assert_eq!(first.params.result, second.params.result);
    assert_eq!(
        second.params.result,
        json!([7, "@@nevo:bigint:5", "@@nevo:bigint:5"])
    );
    assert_eq!(second.uuid, "second");
    let meta = second.meta.unwrap();
    assert_eq!(meta.nevo_chain_id.as_deref(), Some("chain-second"));
    assert_eq!(meta.header("correlation"), Some("second"));
    let again = call(&a, Codec::Json, "third", 7).await;
    assert_eq!(again.uuid, "third");
    assert_eq!(again.params.result, first.params.result);
    let conflict = call(&b, Codec::default(), "fourth", 9).await;
    assert_eq!(
        conflict.params.error.unwrap().code,
        ErrorCode::IdempotencyKeyConflict
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unconfirmed_commits_cannot_be_reported_as_success_or_retryable() {
    for (mode, reason) in [
        (Mode::Lost, "ownershipLost"),
        (Mode::Unavailable, "unavailable"),
        (Mode::Uncertain, "unknown"),
    ] {
        let store = Arc::new(Shared {
            mode,
            ..Shared::default()
        });
        let router = Router::new("orders")
            .expose_errors(false)
            .idempotency_store(store.clone())
            .route("save", |_: Context, _: u32| async { Ok(42) });
        let response = call(&router, Codec::Json, "first", 7).await;
        let err = Error::from_wire(response.params.error.unwrap(), None);
        assert_eq!(err.code(), ErrorCode::Internal);
        assert_eq!(err.details()["idempotencyCommit"], reason);
        assert_eq!(err.retryable_hint(), Some(false));
        assert_eq!(store.entries.lock().unwrap().len(), 1);
    }
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn scatter_and_rpc_use_separate_claims_on_two_live_replicas() {
    use nevo_messaging::transport::nats::RequestManyOptions;
    use nevo_messaging::{CallOptions, NatsClient, NatsServer};
    let Ok(url) = std::env::var("NEVO_TEST_NATS_URL") else {
        return;
    };
    let service = format!("scatter-{}", Uuid::new_v4());
    let store = Arc::new(Shared::default());
    let make = |id: &'static str| {
        Router::new(&service)
            .instance_id(id)
            .idempotency_store(store.clone())
            .require_shared_idempotency("save")
            .route("save", |_: Context, _: ()| async { Ok("unexpected") })
            .route("identify", move |_: Context, _: ()| async move { Ok(id) })
    };
    let a = NatsServer::bind(make("east"), [&url]).await.unwrap();
    let b = NatsServer::bind(make("west"), [&url]).await.unwrap();
    a.nats().client().flush().await.unwrap();
    b.nats().client().flush().await.unwrap();
    let client = NatsClient::builder().server(url).connect().await.unwrap();
    let opts = CallOptions::new().idempotency_key("same-key");
    let _: String = client
        .query_with(&service, "identify", &(), opts.clone())
        .await
        .unwrap();
    let mut replies: Vec<String> = client
        .request_many(
            &service,
            "identify",
            &(),
            RequestManyOptions::new()
                .max_messages(2)
                .max_wait(Duration::from_secs(2))
                .call(opts),
        )
        .await
        .unwrap();
    replies.sort();
    assert_eq!(replies, ["east", "west"]);
    for legacy in [false, true] {
        let replies: Vec<String> = client
            .request_many(
                &service,
                "save",
                &(),
                RequestManyOptions::new()
                    .max_messages(1)
                    .max_wait(Duration::from_millis(250))
                    .legacy_subject(legacy)
                    .call(CallOptions::new().idempotency_key("write")),
            )
            .await
            .unwrap();
        assert!(replies.is_empty());
    }
    assert_eq!(store.entries.lock().unwrap().len(), 3);
    client.close(Duration::from_secs(1)).await.unwrap();
    a.shutdown().await.unwrap();
    b.shutdown().await.unwrap();
}

#[tokio::test]
async fn required_shared_writes_fail_before_dispatch_when_misconfigured() {
    let router = Router::new("orders")
        .require_shared_idempotency("save")
        .route("save", |_: Context, _: u32| async { Ok(42) });
    let response = call(&router, Codec::Json, "single", 7).await;
    let err = Error::from_wire(response.params.error.unwrap(), None);
    assert_eq!(err.code(), ErrorCode::ServiceUnavailable);
    assert!(!err.is_retryable());
    let raw = Codec::Json
        .encode(&Request::new("two", "save@v1", 7))
        .unwrap();
    let out = router.handle(Inbound::new("orders-events", raw)).await;
    let response: Response<Value> = Codec::Json.decode(&out.payload).unwrap();
    assert_eq!(response.params.error.unwrap().code, ErrorCode::BadRequest);
}

#[tokio::test]
async fn local_follower_times_out_without_claiming_the_owners_work() {
    use nevo_messaging::idempotency::{Begin, TwoTierIdempotency};
    let config = IdempotencyConfig::new().await_timeout(Duration::from_millis(20));
    let runtime = TwoTierIdempotency::new(&config, None);
    let Begin::Execute(Some(owner)) = runtime.begin("key", None).await.unwrap() else {
        panic!()
    };
    let pending = tokio::time::timeout(Duration::from_secs(1), runtime.begin("key", None))
        .await
        .unwrap();
    assert_eq!(pending.unwrap_err().code(), ErrorCode::Timeout);
    owner
        .commit(IdempotencyEntry {
            codec: Codec::Json,
            payload: bytes::Bytes::from_static(b"done"),
            fingerprint: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        runtime.begin("key", None).await.unwrap(),
        Begin::Hit(_)
    ));
}

#[tokio::test]
async fn commit_failure_wakes_followers_without_starting_a_new_claim() {
    use nevo_messaging::idempotency::{Begin, CommitFailure, TwoTierIdempotency};
    let store = Arc::new(Shared {
        mode: Mode::Uncertain,
        ..Shared::default()
    });
    let runtime = TwoTierIdempotency::new(&IdempotencyConfig::new(), Some(store));
    let Begin::Execute(Some(owner)) = runtime.begin("key", None).await.unwrap() else {
        panic!()
    };
    let mut follower = std::pin::pin!(runtime.begin("key", None));
    assert!(futures::poll!(follower.as_mut()).is_pending());
    let result = owner
        .commit(IdempotencyEntry {
            codec: Codec::Json,
            payload: bytes::Bytes::from_static(b"done"),
            fingerprint: None,
        })
        .await;
    assert_eq!(result, Err(CommitFailure::Unknown));
    let error = follower.await.unwrap_err();
    assert!(
        !nevo_messaging::resilience::RetryPolicy::new()
            .retry_on([ErrorCode::Internal])
            .should_retry(&error)
    );
    assert_eq!(error.details()["idempotencyCommit"], "unknown");
}

#[tokio::test]
async fn shared_keys_isolate_target_services_and_skip_unkeyed_requests() {
    let store = Arc::new(Shared::default());
    let make = |service: &str| {
        Router::new(service).idempotency_store(store.clone()).route(
            "save",
            |ctx: Context, _: u32| async move { Ok(ctx.service) },
        )
    };
    let orders = make("orders");
    let billing = make("billing");
    let first = call(&orders, Codec::Json, "one", 7).await;
    let second = call(&billing, Codec::Json, "two", 7).await;
    assert_eq!(first.params.result, "orders");
    assert_eq!(second.params.result, "billing");
    for key in [None, Some(String::new())] {
        let mut meta = Meta::new();
        meta.idempotency_key = key;
        let request = Request::new("operation", "save@v1", 8).with_meta(meta);
        let response = orders
            .handle(Inbound::new(
                "orders-events",
                Codec::Json.encode(&request).unwrap(),
            ))
            .await;
        let reply: Response<Value> = Codec::Json.decode(&response.payload).unwrap();
        assert_eq!(reply.params.result, "orders");
    }
    let entries = store.entries.lock().unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries.contains_key("v2|0:|6:orders|0:|7:save@v1|operation"));
    assert!(entries.contains_key("v2|0:|7:billing|0:|7:save@v1|operation"));
}

#[tokio::test]
async fn shared_writes_take_precedence_over_per_signal_opt_out() {
    let store = Arc::new(Shared::default());
    let router = Router::new("orders")
        .idempotency_store(store.clone())
        .require_shared_idempotency("save")
        .route_with(
            "save",
            nevo_messaging::RouteOptions::new().idempotency(false),
            |ctx: Context, _: u32| async move { Ok(ctx.uuid) },
        );
    let first = call(&router, Codec::Json, "first", 7).await;
    let replay = call(&router, Codec::Json, "second", 7).await;
    assert_eq!(first.params.result, "first");
    assert_eq!(replay.params.result, "first");
    assert_eq!(store.entries.lock().unwrap().len(), 1);
}
