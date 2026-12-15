use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until, timeout_at};

use super::{Nats, NatsConfig, from_message, subject::scatter_subject, to_header_map};
use crate::error::Result;
use crate::server::Router;

/// How a router is pumped from its NATS subscription.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServeConfig {
    /// Queue group for ordinary requests. Defaults to the request subject.
    pub queue_group: Option<String>,
    pub concurrency: usize,
    pub drain_timeout: Duration,
}

impl Default for ServeConfig {
    fn default() -> Self {
        Self {
            queue_group: None,
            concurrency: 1024,
            drain_timeout: Duration::from_secs(30),
        }
    }
}

/// Hosts one or more [`Router`]s on a NATS connection.
pub struct NatsServer {
    nats: Nats,
    owned: bool,
    routers: Vec<Arc<Router>>,
    pumps: Vec<JoinHandle<()>>,
    stop: watch::Sender<Option<Instant>>,
    config: ServeConfig,
    /// Accepted handler tasks spawned by the pumps but not yet reaped.
    retained: Arc<AtomicUsize>,
}

impl fmt::Debug for NatsServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsServer")
            .field(
                "services",
                &self
                    .routers
                    .iter()
                    .map(|r| r.service_name())
                    .collect::<Vec<_>>(),
            )
            .field("owned_connection", &self.owned)
            .finish()
    }
}

#[derive(Debug, Default)]
pub struct NatsServerBuilder {
    routers: Vec<Router>,
    config: ServeConfig,
    nats: NatsConfig,
}

impl NatsServerBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn router(mut self, router: Router) -> Self {
        self.routers.push(router);
        self
    }

    pub fn queue_group(mut self, group: impl Into<String>) -> Self {
        self.config.queue_group = Some(group.into());
        self
    }

    pub fn concurrency(mut self, max_inflight: usize) -> Self {
        self.config.concurrency = max_inflight.max(1);
        self
    }

    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.config.drain_timeout = timeout;
        self
    }

    pub fn nats_config(mut self, config: NatsConfig) -> Self {
        self.nats = config;
        self
    }

    pub fn servers(mut self, servers: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.nats = self.nats.servers(servers);
        self
    }

    /// Opens a dedicated connection and starts serving.
    pub async fn serve(self) -> Result<NatsServer> {
        let nats = Nats::connect(&self.nats).await?;
        NatsServer::start(nats, true, self.routers, self.config).await
    }

    /// Serves over an existing connection, typically the one a [`super::NatsClient`] uses.
    pub async fn serve_with(self, nats: Nats) -> Result<NatsServer> {
        NatsServer::start(nats, false, self.routers, self.config).await
    }
}

impl NatsServer {
    pub fn builder() -> NatsServerBuilder {
        NatsServerBuilder::new()
    }

    /// Serves a single router on a dedicated connection with default settings.
    pub async fn bind(
        router: Router,
        servers: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        NatsServerBuilder::new()
            .router(router)
            .servers(servers)
            .serve()
            .await
    }

    async fn start(
        nats: Nats,
        owned: bool,
        routers: Vec<Router>,
        config: ServeConfig,
    ) -> Result<Self> {
        let (stop, _) = watch::channel(None);
        let retained = Arc::new(AtomicUsize::new(0));
        let routers: Vec<Arc<Router>> = routers.into_iter().map(Arc::new).collect();
        let mut pumps = Vec::with_capacity(routers.len() * 2);
        for router in &routers {
            let subject = router.request_topic().to_owned();
            let queue = config
                .queue_group
                .clone()
                .unwrap_or_else(|| subject.clone());
            let scatter = scatter_subject(&subject);
            let requests = nats
                .client()
                .queue_subscribe(subject.clone(), queue.clone())
                .await
                .map_err(super::subscribe_error)?;
            let scatter_requests = nats
                .client()
                .subscribe(scatter.clone())
                .await
                .map_err(super::subscribe_error)?;
            tracing::info!(
                event = "nats.router.listening",
                service = router.service_name(),
                subject = %subject,
                scatter = %scatter,
                queue_group = %queue,
            );
            let semaphore = Arc::new(Semaphore::new(config.concurrency));
            for subscriber in [requests, scatter_requests] {
                pumps.push(tokio::spawn(pump(
                    nats.client().clone(),
                    Arc::clone(router),
                    subscriber,
                    stop.subscribe(),
                    Arc::clone(&semaphore),
                    config.drain_timeout,
                    Arc::clone(&retained),
                )));
            }
        }
        Ok(Self {
            nats,
            owned,
            routers,
            pumps,
            stop,
            config,
            retained,
        })
    }

    pub fn routers(&self) -> &[Arc<Router>] {
        &self.routers
    }

    pub fn nats(&self) -> &Nats {
        &self.nats
    }

    /// Diagnostic count of accepted handler tasks the pumps have spawned but not
    /// yet reaped. Completed tasks are reaped while the pump keeps serving, so
    /// this stays near zero under steady traffic and is zero after a graceful
    /// shutdown.
    pub fn retained_tasks(&self) -> usize {
        self.retained.load(Ordering::Relaxed)
    }

    /// Withdraws subscriptions, drains locally buffered requests and handlers,
    /// then closes an owned connection. The request drain is bounded.
    pub async fn shutdown(self) -> Result<()> {
        let deadline = Instant::now() + self.config.drain_timeout;
        let _ = self.stop.send(Some(deadline));
        for pump in self.pumps {
            let _ = pump.await;
        }
        for router in &self.routers {
            router.inflight().begin_shutdown();
            if !router
                .inflight()
                .drain(deadline.saturating_duration_since(Instant::now()))
                .await
            {
                tracing::warn!(
                    event = "nats.router.drain_timeout",
                    service = router.service_name(),
                    remaining = router.inflight().count(),
                );
            }
        }
        if self.owned {
            self.nats.client().drain().await.map_err(super::other_error)
        } else {
            self.nats.client().flush().await.map_err(super::other_error)
        }
    }

    /// Serves until `signal` resolves, then shuts down gracefully.
    pub async fn run_until<F: Future>(self, signal: F) -> Result<()> {
        signal.await;
        self.shutdown().await
    }
}

async fn pump(
    client: async_nats::Client,
    router: Arc<Router>,
    mut subscriber: async_nats::Subscriber,
    mut stop: watch::Receiver<Option<Instant>>,
    semaphore: Arc<Semaphore>,
    drain_timeout: Duration,
    retained: Arc<AtomicUsize>,
) {
    let mut accepted = tokio::task::JoinSet::new();
    let mut deadline = None;
    let mut pending = None;
    let mut open = true;
    while open || pending.is_some() || !accepted.is_empty() {
        let (message, permit) = tokio::select! {
            biased;
            _ = stop.changed(), if deadline.is_none() => {
                let drain_until = (*stop.borrow()).unwrap_or_else(|| Instant::now() + drain_timeout);
                deadline = Some(drain_until);
                if open {
                    // Withdraw before releasing handler capacity. Unsubscribe
                    // alone would discard the messages already in this receiver.
                    if !matches!(timeout_at(drain_until, subscriber.drain()).await, Ok(Ok(()))) {
                        tracing::warn!(event = "nats.subscription.drain_failed");
                        // The pending message and already accepted handlers can
                        // still complete when the client is available.
                        open = false;
                    }
                }
                continue;
            }
            _ = wait_for_deadline(deadline) => {
                tracing::warn!(
                    event = "nats.router.drain_timeout",
                    service = router.service_name(),
                    remaining = accepted.len() + usize::from(pending.is_some()),
                );
                break;
            }
            Some(result) = accepted.join_next() => {
                retained.fetch_sub(1, Ordering::Relaxed);
                if let Err(error) = result {
                    tracing::warn!(event = "nats.handler_join_failed", %error);
                }
                continue;
            }
            message = subscriber.next(), if open && pending.is_none() => {
                open = message.is_some();
                pending = message;
                if !open && deadline.is_none() {
                    deadline = Some(Instant::now() + drain_timeout);
                }
                continue;
            }
            permit = Arc::clone(&semaphore).acquire_owned(), if pending.is_some() => {
                let Ok(permit) = permit else { break };
                (pending.take().expect("pending request"), permit)
            }
        };
        let router = Arc::clone(&router);
        let client = client.clone();
        retained.fetch_add(1, Ordering::Relaxed);
        accepted.spawn(async move {
            let _permit = permit;
            // Registered at spawn time, before any handler work, so a shutdown
            // racing this task still waits for the reply to be published.
            let _guard = router.inflight().enter();
            let reply = message.reply.clone();
            let inbound = from_message(message);
            let scatter = inbound.subject.strip_suffix(".scatter") == Some(router.request_topic())
                || inbound.header(super::subject::LEGACY_SCATTER_HEADER) == Some("1");
            let outbound = if scatter {
                router.handle_scatter(inbound).await
            } else {
                router.handle(inbound).await
            };
            let Some(reply) = reply else {
                return;
            };
            let sent = match to_header_map(&outbound.headers) {
                Some(headers) => {
                    client
                        .publish_with_headers(reply, headers, outbound.payload)
                        .await
                }
                None => client.publish(reply, outbound.payload).await,
            };
            if let Err(err) = sent {
                tracing::warn!(event = "nats.reply_failed", error = %err, "could not publish reply");
            }
        });
    }
    accepted.abort_all();
    // This pump owns only its spawned but unreaped tasks.
    retained.fetch_sub(accepted.len(), Ordering::Relaxed);
}

async fn wait_for_deadline(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(deadline).await;
    } else {
        std::future::pending().await
    }
}
