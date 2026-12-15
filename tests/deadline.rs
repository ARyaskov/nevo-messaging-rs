use std::future::pending;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::BoxStream;
use nevo_messaging::resilience::{HedgePolicy, RetryPolicy};
use nevo_messaging::transport::{Inbound, Outbound, Transport};
use nevo_messaging::wire::{HEADER_ATTEMPT, Request, Response};
use nevo_messaging::{CallOptions, Client, ClientConfig, Codec, Error, ErrorCode, Result};
use serde::{Serialize, Serializer};

#[derive(Clone, Copy)]
enum Reply {
    PendingThenSuccess,
    Unavailable,
    RetryAfter,
}

struct Attempt {
    request: Request<()>,
    timeout: Duration,
}

struct TestTransport {
    reply: Reply,
    attempts: Mutex<Vec<Attempt>>,
    sends: AtomicUsize,
}

impl TestTransport {
    fn client(reply: Reply) -> Client<Self> {
        Client::new(
            Self {
                reply,
                attempts: Mutex::new(Vec::new()),
                sends: AtomicUsize::new(0),
            },
            ClientConfig::new().codec(Codec::Json),
        )
    }

    fn send_pending(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async {
            self.sends.fetch_add(1, Ordering::Relaxed);
            pending().await
        })
    }
}

impl Transport for TestTransport {
    fn name(&self) -> &'static str {
        "test"
    }

    fn request<'a>(
        &'a self,
        service: &'a str,
        message: Outbound,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<Inbound>> {
        Box::pin(async move {
            let request: Request<()> = Codec::Json.decode(&message.payload)?;
            let response = Response::success(&request.uuid, &request.method, 7);
            let number = {
                let mut attempts = self.attempts.lock().unwrap();
                attempts.push(Attempt { request, timeout });
                attempts.len()
            };
            match self.reply {
                Reply::PendingThenSuccess if number == 1 => pending().await,
                Reply::PendingThenSuccess => {
                    Ok(Inbound::new(service, Codec::Json.encode(&response)?))
                }
                Reply::Unavailable => Err(Error::from_code(ErrorCode::ServiceUnavailable)),
                Reply::RetryAfter => Err(Error::from_code(ErrorCode::RateLimited)
                    .with_retryable(true)
                    .with_detail("retryAfterMs", 30_000)),
            }
        })
    }

    fn send<'a>(&'a self, _: &'a str, _: Outbound) -> BoxFuture<'a, Result<()>> {
        if matches!(self.reply, Reply::Unavailable) {
            return Box::pin(async {
                self.sends.fetch_add(1, Ordering::Relaxed);
                Err(Error::from_code(ErrorCode::ServiceUnavailable))
            });
        }
        self.send_pending()
    }

    fn publish<'a>(&'a self, _: &'a str, _: &'a str, _: Outbound) -> BoxFuture<'a, Result<()>> {
        self.send_pending()
    }

    fn broadcast<'a>(&'a self, _: &'a str, _: Outbound) -> BoxFuture<'a, Result<()>> {
        self.send_pending()
    }

    fn subscribe<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, Result<BoxStream<'static, Inbound>>> {
        unimplemented!()
    }

    fn publish_raw<'a>(&'a self, _: &'a str, _: Outbound) -> BoxFuture<'a, Result<()>> {
        unimplemented!()
    }

    fn subscribe_raw<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<BoxStream<'static, Inbound>>> {
        unimplemented!()
    }

    fn flush(&self) -> BoxFuture<'_, Result<()>> {
        unimplemented!()
    }

    fn close(&self) -> BoxFuture<'_, Result<()>> {
        unimplemented!()
    }
}

fn immediate_retry() -> RetryPolicy {
    RetryPolicy::new().base(Duration::ZERO)
}

#[tokio::test]
async fn query_caps_an_attempt_even_when_transport_ignores_its_timeout() {
    let client = TestTransport::client(Reply::PendingThenSuccess);
    let limit = Duration::from_millis(50);
    let options = CallOptions::new()
        .retry(immediate_retry())
        .timeout(Duration::from_secs(2))
        .attempt_timeout(limit);
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        client.query_with::<_, u32>("service", "read", &(), options),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result, 7);
    let attempts = client.transport().attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert!(attempts.iter().all(|attempt| attempt.timeout <= limit));
}

#[tokio::test]
async fn waiting_for_a_reply_uses_the_whole_operation_budget_at_most_once() {
    let client = TestTransport::client(Reply::PendingThenSuccess);
    let options = CallOptions::new()
        .retry(immediate_retry())
        .timeout(Duration::from_millis(100));
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        client.query_with::<_, u32>("service", "read", &(), options),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().code(), ErrorCode::Timeout);
    assert_eq!(client.transport().attempts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn retry_after_cannot_outlive_the_operation() {
    let client = TestTransport::client(Reply::RetryAfter);
    let options = CallOptions::new()
        .retry(immediate_retry())
        .timeout(Duration::from_millis(100));
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        client.query_with::<_, u32>("service", "read", &(), options),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().code(), ErrorCode::Timeout);
    assert_eq!(client.transport().attempts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn hedges_and_retry_rounds_share_one_physical_call_limit() {
    let client = TestTransport::client(Reply::Unavailable);
    let options = CallOptions::new()
        .timeout(Duration::from_secs(2))
        .retry(immediate_retry().max_attempts(8))
        .hedge(HedgePolicy::new(2, Duration::ZERO))
        .max_physical_calls(3)
        .idempotency_key("one-operation");
    let result = client
        .query_with::<_, u32>("service", "read", &(), options)
        .await;
    assert_eq!(result.unwrap_err().code(), ErrorCode::ServiceUnavailable);
    let attempts = client.transport().attempts.lock().unwrap();
    assert_eq!(attempts.len(), 3);
    let mut uuids = std::collections::HashSet::new();
    for (attempt, round) in attempts.iter().zip(["1", "1", "2"]) {
        let meta = attempt.request.meta.as_ref().unwrap();
        assert_eq!(meta.idempotency_key.as_deref(), Some("one-operation"));
        assert_eq!(meta.header(HEADER_ATTEMPT), Some(round));
        assert!(uuids.insert(&attempt.request.uuid));
    }
}

#[tokio::test]
async fn emit_publish_and_broadcast_bound_transport_waits() {
    let client = TestTransport::client(Reply::PendingThenSuccess);
    let options = CallOptions::new()
        .retry(RetryPolicy::disabled())
        .timeout(Duration::from_millis(100));
    let result = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            client.emit_with("service", "event", &(), options.clone()),
            client.publish_with("service", "event", &(), options.clone()),
            client.broadcast_with("event", &(), options.clone()),
        )
    })
    .await
    .unwrap();
    for outcome in [result.0, result.1, result.2] {
        assert_eq!(outcome.unwrap_err().code(), ErrorCode::Timeout);
    }
    assert_eq!(client.transport().sends.load(Ordering::Relaxed), 3);
}

struct SlowParams;

impl Serialize for SlowParams {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        std::thread::sleep(Duration::from_millis(50));
        serializer.serialize_unit()
    }
}

#[tokio::test]
async fn expired_encoding_cannot_start_a_transport_send() {
    let client = TestTransport::client(Reply::Unavailable);
    let options = CallOptions::new().timeout(Duration::from_millis(10));
    let error = client
        .query_with::<_, u32>("service", "read", &SlowParams, options)
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Timeout);
    assert!(client.transport().attempts.lock().unwrap().is_empty());
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn scatter_and_stream_bound_setup() {
    use nevo_messaging::NatsClient;
    use nevo_messaging::transport::nats::RequestManyOptions;

    let Ok(url) = std::env::var("NEVO_TEST_NATS_URL") else {
        eprintln!("NEVO_TEST_NATS_URL is unset; skipping NATS setup checks");
        return;
    };
    let client = NatsClient::builder().server(url).connect().await.unwrap();
    let service = format!("deadline-{}", uuid::Uuid::new_v4());
    let options = CallOptions::new()
        .timeout(Duration::from_secs(2))
        .attempt_timeout(Duration::from_millis(10));
    let scatter = client
        .request_many::<_, u32>(
            &service,
            "read",
            &SlowParams,
            RequestManyOptions::new().call(options.clone()),
        )
        .await;
    assert_eq!(scatter.unwrap_err().code(), ErrorCode::Timeout);
    let stream = client
        .query_stream::<_, u32>(&service, "read", &SlowParams, options)
        .await;
    assert_eq!(stream.unwrap_err().code(), ErrorCode::Timeout);
    client.close(Duration::from_secs(1)).await.unwrap();
}

#[tokio::test]
async fn mutations_do_not_inherit_unsafe_retries_or_hedges() {
    use nevo_messaging::CallSafety;
    let mut client = TestTransport::client(Reply::Unavailable);
    let _ = client
        .query::<_, u32>("service", "save", &())
        .await
        .unwrap_err();
    assert_eq!(client.transport().attempts.lock().unwrap().len(), 1);
    client = Client::new(
        TestTransport {
            reply: Reply::Unavailable,
            attempts: Mutex::new(Vec::new()),
            sends: AtomicUsize::new(0),
        },
        ClientConfig::new()
            .codec(Codec::Json)
            .retry(immediate_retry().max_attempts(2))
            .hedge(HedgePolicy::new(3, Duration::ZERO))
            .method_safety("service", "save", CallSafety::SingleAttempt)
            .method_safety("service", "save@v2", CallSafety::IdempotentWrite),
    );
    let _ = client
        .query::<_, u32>("service", "save", &())
        .await
        .unwrap_err();
    assert_eq!(client.transport().attempts.lock().unwrap().len(), 1);
    let options = CallOptions::new().version("v2");
    let error = client
        .query_with::<_, u32>("service", "save", &(), options.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::BadRequest);
    assert_eq!(client.transport().attempts.lock().unwrap().len(), 1);
    let _ = client
        .query_with::<_, u32>("service", "save", &(), options.idempotency_key("key"))
        .await
        .unwrap_err();
    let attempts = client.transport().attempts.lock().unwrap();
    assert_eq!(attempts.len(), 3);
    for attempt in &attempts[1..] {
        assert_eq!(
            attempt
                .request
                .meta
                .as_ref()
                .unwrap()
                .idempotency_key
                .as_deref(),
            Some("key")
        );
    }
}

#[tokio::test]
async fn keyless_modes_disable_retries_and_never_satisfy_a_keyed_write() {
    use nevo_messaging::{CallSafety, IdempotencyMode};
    for mode in [IdempotencyMode::Off, IdempotencyMode::Explicit] {
        let client = TestTransport::client(Reply::Unavailable);
        let mut options = CallOptions::new()
            .idempotency_mode(mode)
            .retry(immediate_retry().max_attempts(3))
            .hedge(HedgePolicy::new(2, Duration::ZERO));
        if mode == IdempotencyMode::Off {
            options = options.idempotency_key("ignored");
        }
        let err = client
            .query_with::<_, u32>("service", "read", &(), options.clone())
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::ServiceUnavailable);
        let err = client
            .query_with::<_, u32>(
                "service",
                "write",
                &(),
                options.safety(CallSafety::IdempotentWrite),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::BadRequest);
        let attempts = client.transport().attempts.lock().unwrap();
        assert_eq!(attempts.len(), 1);
        assert!(
            attempts[0]
                .request
                .meta
                .as_ref()
                .unwrap()
                .idempotency_key
                .is_none()
        );
    }
}

#[tokio::test]
async fn one_way_retries_require_an_application_key() {
    use nevo_messaging::IdempotencyMode;
    let options = CallOptions::new().retry(immediate_retry().max_attempts(2));
    let keyed = options.clone().idempotency_key("write");
    for (call, sends) in [
        (options, 1),
        (keyed.clone().idempotency_mode(IdempotencyMode::Off), 1),
        (keyed.idempotency_mode(IdempotencyMode::Explicit), 2),
    ] {
        let client = TestTransport::client(Reply::Unavailable);
        let error = client
            .emit_with("service", "event", &(), call)
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::ServiceUnavailable);
        assert_eq!(client.transport().sends.load(Ordering::Relaxed), sends);
    }
}
