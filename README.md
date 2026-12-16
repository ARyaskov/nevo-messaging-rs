# nevo-messaging

A Rust 2024 implementation of the [Nevo Messaging](https://github.com/ARyaskov/nevo-messaging)
protocol. Services written with this crate exchange messages with services built on the
original TypeScript/NestJS framework, byte for byte: same envelopes, same NATS subjects,
same MessagePack/JSON encoding, same bigint sentinels, compression headers, error codes and
built-in signals.

The first transport is NATS. The client, router and resilience layers are written against a
small [`Transport`](docs/transports.md) contract so other brokers can be added without
touching them.

## Highlights

- Request/reply (`query`), fire-and-forget (`emit`), pub/sub (`publish` / `subscribe`),
  `broadcast`, scatter/gather (`request_many`), streaming replies, wildcard subscriptions.
- `Router`: typed async handlers, method versioning (`user.getById@v2`), interceptors,
  replay guard, ACL with optional token verification, rate limiting, claim-before-execute
  idempotency with pluggable distributed stores, dead-letter routing, `nevo.contract` and
  health built-ins.
- Client: retry with full jitter and `retryAfterMs` hints, consecutive or sliding-window
  circuit breaker, hedging, idempotent response cache, graceful drain.
- MessagePack (default) and JSON codecs, per-message codec sniffing, gzip/deflate/zstd with
  decompression bombs rejected, 4 MiB payload cap.
- Chain-id propagation through Tokio task-locals, optional W3C `traceparent`, heartbeat
  discovery, JetStream helpers with real acks, `tracing` events and optional `metrics`.
- Verified against TypeScript 2.8.0: `tests/interop.rs` drives the real
  `@riaskov/nevo-messaging` client and router through Node.js in both directions.

## Requirements

- Rust 1.100.1 or newer (edition 2024).
- A NATS 2.x server; enable JetStream (`nats-server -js`) for the JetStream helpers.

```toml
[dependencies]
nevo-messaging = "2.8.1"
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
```

### Upgrading from 2.8.0

If you pass a client to `Nats::from_client` or `with_connection`, or use the
client returned by `nats()`, update your direct `async-nats` dependency to
`0.53`. Clients from 0.52 and 0.53 are different Rust types. Review the
[upstream TLS and discovery changes](https://github.com/nats-io/nats.rs/blob/async-nats/v0.53.0/async-nats/CHANGELOG.md)
before upgrading clusters that mix TLS and plaintext endpoints.

With the optional `metrics` feature, use a recorder compatible with
`metrics` 0.25 so the application and this crate share the same facade.

## A service

```rust,no_run
use nevo_messaging::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct GetById { id: BigInt }

#[derive(Serialize)]
struct User { id: BigInt, name: String, email: String }

#[tokio::main]
async fn main() -> Result<()> {
    let router = Router::new("user")
        .service_version("1.0.0")
        .route("user.getById", |_ctx: Context, p: GetById| async move {
            Ok(User { id: p.id, name: "John Doe".into(), email: "john@example.com".into() })
        })
        .route("user.getById@v2", |_ctx: Context, p: GetById| async move {
            Ok(serde_json::json!({ "id": p.id, "version": 2 }))
        });

    let server = NatsServer::builder()
        .router(router)
        .servers(["nats://127.0.0.1:4222"])
        .serve()
        .await?;
    server.run_until(async { let _ = tokio::signal::ctrl_c().await; }).await
}
```

Handlers are `async fn(Context, P) -> Result<R>` for any `P: Deserialize`, `R: Serialize`.
`Context` carries the envelope uuid, method, caller identity, tenant, headers and chain id.

## A caller

```rust,no_run
use futures::StreamExt;
use nevo_messaging::prelude::*;
use std::time::Duration;
# use serde::{Deserialize, Serialize};
# #[derive(Serialize)] struct GetById { id: BigInt }
# #[derive(Serialize, Deserialize)] struct User { id: BigInt, name: String }
# async fn run() -> Result<()> {

let client = NatsClient::builder()
    .servers(["nats://127.0.0.1:4222"])
    .service_name("coordinator")
    .timeout(Duration::from_secs(5))
    .retry(RetryPolicy::new().max_attempts(3))
    .circuit_breaker(CircuitBreakerConfig::consecutive(5))
    .compression(Compression::gzip().threshold(1024))
    .connect()
    .await?;

let user: User = client.query("user", "user.getById", &GetById { id: BigInt::from(42u8) }).await?;
let v2: serde_json::Value = client
    .query_with("user", "user.getById", &GetById { id: BigInt::from(42u8) }, CallOptions::new().version("v2"))
    .await?;

client.emit("notifications", "user.created", &user).await?;
client.publish("user", "user.updated", &user).await?;
client.broadcast("system.status", &serde_json::json!({ "ok": true })).await?;

let mut updates = client.subscribe::<User>("user", "user.updated", SubscribeOptions::new()).await?;
while let Some(Ok(msg)) = updates.next().await {
    println!("{} from {:?}", msg.params.name, msg.meta.service);
}
# Ok(()) }
```

Errors come back as `Error` with the peer's `ErrorCode`, message, details and service; use
`err.code()` to branch. Both examples live in [`examples/`](examples/).

## Interoperability

The [wire protocol](docs/wire-protocol.md) is documented in full. In short:

| Concern | Behaviour |
|---|---|
| Subjects | `<service>-events`, `<service>-events.sub.<method>`, `__broadcast.<method>`, `__nevo.discovery` |
| Codec | MessagePack maps with string keys; JSON alternatively; inbound codec sniffed, reply in kind |
| bigint | `BigInt` type or `#[serde(with = "nevo_messaging::wire::bigint::as_i64")]` ↔ `@@nevo:bigint:<digits>` |
| Strings starting with `@@nevo:` | escaped/unescaped exactly like the TypeScript codecs |
| Compression | `content-encoding` header; gzip, deflate (zlib), zstd (`zstd` feature) |
| Errors | numeric codes 0–20, `details.retryable`, `details.retryAfterMs` |
| Built-ins | `nevo.contract`, `nevo.health`, `nevo.live`, `nevo.ready` |
| Identity | `meta.service`, or a verified token when a verifier is configured |

[`docs/interop.md`](docs/interop.md) maps the TypeScript API onto this crate and lists the
behavioural differences and the features that are not ported yet (Kafka/HTTP/WebSocket
transports, outbox/inbox/saga/workflow, Postgres and Redis stores, DevTools).

## Feature flags

| Feature | Default | Effect |
|---|---|---|
| `nats` | yes | The NATS transport (`async-nats`) |
| `msgpack` | yes | MessagePack codec; without it JSON is the default |
| `compression` | yes | gzip and deflate via `flate2` |
| `zstd` | no | zstd compression |
| `metrics` | no | Emit `nevo_messaging_*` counters and histograms through the `metrics` facade |

## Configuration at a glance

```rust,ignore
Router::new("payments")
    .replay_window(Duration::from_secs(300))
    .rate_limit(RateLimitConfig::new(100.0, 50.0).key_by([KeyDimension::CallerService]))
    .access_control(AccessControl::new()
        .rule(AccessRule::new().topic("payments-events").method("pay.refund").allow(["coordinator"]))
        .allow_all_by_default(true))
    .idempotency(IdempotencyConfig::new().ttl(Duration::from_secs(600)))
    .idempotency_store(redis_store)            // any `IdempotencyStore`
    .dlq(DlqRouter::new().sink(InMemoryDlqStore::shared(1000)))
    .health(health_registry)
    .interceptor(AuditInterceptor)
    .compression(Compression::gzip());
```

Clients accept `RetryPolicy`, `CircuitBreakerConfig`, `HedgePolicy`, `IdempotencyConfig`,
`Compression`, `DiscoveryConfig` and per-call `CallOptions` (version, idempotency key,
headers, tenant, timeout, hedge, retry override).

## Testing

```bash
cargo test                                                   # unit tests, no broker needed
NEVO_TEST_NATS_URL=nats://127.0.0.1:4222 cargo test          # plus end-to-end tests
(cd tests/interop && npm ci)                                 # Node.js 24+, TypeScript peer 2.8.0
NEVO_TEST_NATS_URL=nats://127.0.0.1:4222 cargo test --test interop
```

A local broker: `docker run --rm -p 4222:4222 nats:2 -js`.

## License

MIT, see [LICENSE](./LICENSE).

### Response cache limits

Configure the client and each router independently with `IdempotencyConfig`.
The defaults are 10,000 entries, 64 MiB per cache, 4 MiB per response, a
five-minute TTL and a 30-second cleanup interval. The byte budget counts
encoded response length, fingerprint length and both copies of the key.
It excludes allocator overhead, in-flight operations and external storage.
Use `max_bytes`, `max_entry_bytes`, `method_limit("items.list@v1", bytes)`
and `cleanup_interval` to adjust these limits. Periodic cleanup runs on
Tokio after insertion. A zero interval keeps lazy expiration only.

An oversized response skips the client cache. A local-only router retains
a small completion marker and returns non-retryable `IdempotentReplay` on a
duplicate. A key too large for its marker is rejected before execution.
With a shared store the full result remains available there. Local entries
and markers can be evicted under pressure or expire, and do not survive a
restart.

### Call budgets

`timeout` is the total local operation budget, including preparation,
transport waits, retry backoff and hedges. Use `attempt_timeout` to leave
time for another attempt. The default `max_physical_calls` is three across
all attempts and hedge copies. Configure these on the client or override
them with `CallOptions`. Expiration cannot roll back remote work.

Scatter collection returns replies received within the smaller of
`max_wait` and the operation budget. Stream setup is deadline-bound,
then `timeout` applies to each idle interval between replies.

### Retrying across replicas

Clients send once by default. Explicit retry and hedge settings apply to
unclassified calls. Use `ClientConfig::method_safety` for a service and
method (an exact version takes precedence) or `CallOptions::safety` for
one call. `SingleAttempt` suppresses both policies. `ReadOnly` allows the
configured policies. `IdempotentWrite` requires a nonempty application key
and allows only sequential retries.

For replicated writes, configure every router with the same atomic
`IdempotencyStore` scoped to the target service, and mark the method with
`Router::require_shared_idempotency("orders.save")`. This rejects scatter
delivery, missing keys and missing storage before execution. Use a unique
instance ID on every replica for scatter queries. Cache hits preserve the
stored result and use the new request's UUID, codec and sanitized metadata.
Existing stored response envelopes remain readable.

`IdempotencyConfig::await_timeout` bounds owner waits and store operations
(default five seconds). A failed result commit returns a non-retryable
internal error with `details.idempotencyCommit` set to `ownershipLost`,
`unavailable` or `unknown`. Reconcile the business outcome before retrying.
Keep the application key and the business result in the same transaction
as the mutation in the owning service. A separate store cannot make a
business write atomic with a cache write or fence an expired worker.

Legacy scatter uses the ordinary RPC subject. Updated Rust clients mark
these requests with the transport header `nevo-legacy-scatter: 1`. Older
senders without that marker cannot be distinguished from unary callers.
Use the dedicated scatter subject when all responders support it.
