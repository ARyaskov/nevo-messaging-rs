# Talking to TypeScript services

The test in `tests/interop.rs` runs the original `@riaskov/nevo-messaging`
package (through Node.js) against this crate in both directions: a TypeScript
`NevoNatsClient` calls a Rust `Router`, and a Rust `NatsClient` calls a
TypeScript signal router. It covers request/reply in both codecs, versioned
methods, error propagation, compression in both directions, `emit`, `publish`
→ `subscribe`, `broadcast`, `requestMany`, `nevo.contract`, bigint, `Date`,
`undefined` and escaped strings.

The NATS interoperability target is `@riaskov/nevo-messaging` **2.8.0**.
Use Node.js 24 or newer and run `npm ci` in `tests/interop` to install the
published fixture pinned in `package-lock.json`. The source interop job
separately installs a tarball built from the selected TypeScript revision.

## Mapping the TypeScript API

| TypeScript | Rust |
|---|---|
| `createNevoNatsClient(["user"], { clientIdPrefix, servers, … })` | `NatsClient::builder().servers(…).service_name(…).services(["user"]).connect().await` |
| `this.query(service, method, params, opts)` | `client.query_with(service, method, &params, CallOptions::new()…).await` |
| `deadlineMs`, `attemptTimeoutMs` | `CallOptions::timeout`, `CallOptions::attempt_timeout` with `Duration` |
| `idempotencyMode` | `IdempotencyMode::{Auto, Explicit, Off}` on the client or individual call |
| `@Signal` with `schema`, `resultSchema`, `idempotency` | `Router::route_with` and `RouteOptions` |
| `this.emit` / `this.publish` / `this.broadcast` | `client.emit` / `client.publish` / `client.broadcast` |
| `this.subscribe(service, method, { groupId, filter }, handler)` | `client.subscribe::<T>(service, method, SubscribeOptions::new()…)` returns a `Stream` |
| `client.requestMany` | `client.request_many` |
| `client.subscribeWildcard(pattern)` | `client.subscribe_wildcard::<T>(pattern)` |
| `client.subscribeQuery` | `client.query_stream` |
| `@NatsSignalRouter([UserService])` + `@Signal("user.getById", "getById", (d) => [d.id])` | `Router::new("user").route("user.getById", \|ctx, p: GetById\| async move { … })` |
| `@Signal("user.getById", …, { version: "v2" })` | `.route("user.getById@v2", …)` |
| `before` / `after` hooks | `Router::interceptor(...)` |
| `accessControl` | `Router::access_control(AccessControl::new().rule(…))` |
| `security.replayWindowMs` | `Router::replay_window(Duration)` |
| `rateLimit` / `@RateLimit` | `Router::rate_limit(RateLimitConfig)` |
| `idempotency`, `idempotencyStore` | `Router::idempotency(...)`, `Router::idempotency_store(Arc<dyn IdempotencyStore>)` |
| `HealthRegistry` | `health::HealthRegistry` |
| `DlqRouter` | `dlq::DlqRouter` |
| `getJetStreamHelper(nc)` | `client.jetstream()` |
| `discovery: { enabled: true }` | `.discovery(DiscoveryConfig::new())` |
| `runInChain` / `getCurrentChainId` | `context::scope` / `context::current_chain_id` |

## Behavioural notes

- **Caller identity.** Without a token verifier, `meta.service` is trusted, as
  in the TypeScript "trusted network" mode. With
  `AccessControl::verifier(...)`, identity comes from the verified token only.
- **Key modes.** Queries, emits and publishes default to `Auto`, which
  generates a key per operation. `Explicit` only forwards a supplied key.
  `Off` suppresses that key and bypasses the client cache. Keyless calls do
  not retry or hedge. One-way retries and `CallSafety::IdempotentWrite` require
  an application key. Retries remain opt-in on Rust clients.
- **Signal settings.** `RouteOptions::idempotency(false)` disables server
  deduplication for one version. Required shared writes still use the store.
  `params_schema` and `result_schema` accept JSON Schema values for reflection
  in `nevo.contract`. The descriptors do not perform runtime validation.
- **Idempotency.** The server scopes each nonempty `meta.idempotencyKey`
  by caller, target service, tenant and versioned method. Requests without a
  key bypass the store. The envelope UUID is still used by the replay guard.
  A cached result is returned in the current request's codec with its current
  UUID and metadata. A reused key with
  a different payload answers `IDEMPOTENCY_KEY_CONFLICT`. The client also keeps
  a response cache keyed by service, tenant, versioned method and idempotency
  key, so a tenant or version change is always a miss; its payload fingerprint
  hashes the raw wire params, so a typed `BigInt` and a string carrying the
  same `@@nevo:bigint:` literal never collide.
- **Upgrading shared stores.** The TypeScript 2.8 `v2|` prefix and UTF-16
  length fields replace the old unscoped Rust keys. Drain pending writes and
  let the previous deduplication window expire before switching replicas.
  Old entries are not read because their target service is unknown. Matching
  key formats do not imply compatible backing-store records or lease formats.
- **Queue groups.** Both routers load-balance ordinary requests using the
  request subject as the default queue group. Use the same custom queue group
  on all replicas if you override it. Scatter/gather uses a separate subject.
- **Concurrency.** The TypeScript router defaults to one active handler per
  subscription and accepts a `concurrency` option. The Rust server defaults
  to 1024 active handlers per router, shared across its subscriptions.
- **Bad envelopes.** An undecodable request is answered with `PARSE_ERROR`
  rather than left to time out.
- **Params validation.** A `params` value that does not deserialise into the
  handler's type answers `VALIDATION_FAILED`, the code the TypeScript side uses
  for schema failures.
- **Error details in production.** When `NODE_ENV`, `NEVO_ENV` or `MODE` is
  `production`, error details are reduced to the public keys and did-you-mean
  hints are suppressed, matching the TypeScript behaviour. Override with
  `Router::expose_errors`.
- **Strings that look like bigints.** Both sides escape any string that starts
  with `@@nevo:` when serializing, so `"@@nevo:bigint:5"` travels as
  `"@@nevo:str:@@nevo:bigint:5"` and arrives as the same string. Only the typed
  `BigInt` path emits the unescaped `@@nevo:bigint:<digits>` sentinel, so the
  TypeScript peer receives a `bigint`. A `BigInt` wrapped inside a
  `serde_json::Value` (e.g. `json!({"id": BigInt::from(1)})`) does **not** use
  the typed path: serde_json erases the newtype, the value degrades to a
  `"@@nevo:str:@@nevo:bigint:7"` string, and the peer receives that string. This
  is an intentional breaking wire change: old-Rust senders relying on a literal
  sentinel string now get it back escaped (new-Rust to old-TS is safe, since
  `@@nevo:str:` is unescaped on the TS side too); a plain string can no longer
  be mistaken for an encoded bigint.

## Not ported (yet)

Kafka, HTTP/SSE, HTTP/2, WebSocket and Socket.IO transports; outbox, inbox,
saga, workflow, scheduler and event store; the Postgres/Redis/etcd stores;
audit log; adaptive concurrency and backpressure decorators; tenant policy
registry; DevTools bus and dashboard; OpenAPI/contract code generation. The
`Transport` trait and `Router::handle` are the seams for adding transports.
