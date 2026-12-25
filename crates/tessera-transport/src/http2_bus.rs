//! Micro-batched Direct Rust HTTP/2 live push bus (`h2c` for internal `http://`
//! links, ALPN `h2` for `https://`), paired with DynamoDB subscriber routes.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::post;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::sync::{Notify, broadcast, mpsc};
use tokio_util::sync::CancellationToken;

use crate::live_bus::{
    AllowedPushHosts, BoxFuture, LiveBus, PushUrl, ReplicaId, RouteStore, SubscriberRoute,
};
use crate::{LiveSignal, LiveSubscription, TransportError};

pub const DEFAULT_BATCH_WINDOW: Duration = Duration::from_millis(10);
pub const DEFAULT_BATCH_MAX_EVENTS: usize = 64;
pub const DEFAULT_ROUTE_CACHE_TTL: Duration = Duration::from_secs(2);
pub const DEFAULT_DELTA_TIMEOUT: Duration = Duration::from_millis(300);
pub const DEFAULT_WAKE_TIMEOUT: Duration = Duration::from_millis(500);
pub const DEFAULT_ROUTE_REFRESH_INTERVAL: Duration = Duration::from_secs(6 * 3600);
pub const DEFAULT_ROUTE_TTL_SECS: u64 = 24 * 3600;
pub const DEFAULT_PUSH_QUEUE_CAPACITY: usize = 4096;

const BROADCAST_CAPACITY: usize = 256;
const WAKE_RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(50), Duration::from_millis(150)];

/// Wire payload accepted by `POST /internal/live/push`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushBatchRequest {
    pub replica_id: String,
    pub events: Vec<PushBatchEvent>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushBatchEvent {
    pub outlet_id: String,
    pub signal: LiveSignal,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushPartialGoneResponse {
    pub gone_outlets: Vec<String>,
}

/// Configuration for one [`Http2LiveBus`] instance (worker pusher and/or receiver).
#[derive(Clone, Debug)]
pub struct Http2BusConfig {
    pub replica_id: ReplicaId,
    pub secret: String,
    /// Optional URL where this process serves `POST /internal/live/push`.
    /// Required for processes that call `subscribe()` (`tessera sse`, `tessera mcp`).
    pub self_push_url: Option<PushUrl>,
    pub allowed_hosts: AllowedPushHosts,
    pub batch_window: Duration,
    pub batch_max_events: usize,
    pub route_cache_ttl: Duration,
    pub route_refresh_interval: Duration,
    pub route_ttl_secs: u64,
    pub delta_timeout: Duration,
    pub wake_timeout: Duration,
    pub push_queue_capacity: usize,
}

impl Http2BusConfig {
    pub fn new(secret: impl Into<String>, allowed_hosts: AllowedPushHosts) -> anyhow::Result<Self> {
        let secret = secret.into();
        if secret.trim().is_empty() {
            return Err(TransportError::InvalidInput {
                message: "LIVE_PUSH_SECRET must not be empty".into(),
            }
            .into());
        }
        Ok(Self {
            replica_id: ReplicaId::generate(),
            secret,
            self_push_url: None,
            allowed_hosts,
            batch_window: DEFAULT_BATCH_WINDOW,
            batch_max_events: DEFAULT_BATCH_MAX_EVENTS,
            route_cache_ttl: DEFAULT_ROUTE_CACHE_TTL,
            route_refresh_interval: DEFAULT_ROUTE_REFRESH_INTERVAL,
            route_ttl_secs: DEFAULT_ROUTE_TTL_SECS,
            delta_timeout: DEFAULT_DELTA_TIMEOUT,
            wake_timeout: DEFAULT_WAKE_TIMEOUT,
            push_queue_capacity: DEFAULT_PUSH_QUEUE_CAPACITY,
        })
    }

    pub fn with_self_push_url(mut self, push_url: PushUrl) -> Self {
        self.self_push_url = Some(push_url);
        self
    }

    pub fn with_replica_id(mut self, replica_id: ReplicaId) -> Self {
        self.replica_id = replica_id;
        self
    }
}

enum RouteOp {
    Put {
        outlet_id: String,
        expires_at_s: u64,
        done: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    },
    Delete {
        outlet_id: String,
    },
}

struct ChannelEntry {
    id: u64,
    refs: usize,
    tx: broadcast::Sender<LiveSignal>,
    ready: Arc<Notify>,
    is_ready: bool,
    last_refreshed_at: Instant,
}

struct SubscriberState {
    next_id: u64,
    entries: HashMap<String, ChannelEntry>,
}

/// Drop guard that releases a local ref-counted subscription and enqueues
/// `DELETE NODE#{replicaId}` strictly after the final local listener exits.
pub(crate) struct Http2SubGuard {
    state: Arc<Mutex<SubscriberState>>,
    route_tx: mpsc::UnboundedSender<RouteOp>,
    outlet_id: String,
    entry_id: u64,
}

impl Drop for Http2SubGuard {
    fn drop(&mut self) {
        let should_delete = {
            let mut guard = self.state.lock().expect("http2 subscriber lock poisoned");
            let Some(entry) = guard.entries.get_mut(&self.outlet_id) else {
                return;
            };
            if entry.id != self.entry_id {
                return;
            }
            entry.refs -= 1;
            if entry.refs == 0 {
                guard.entries.remove(&self.outlet_id);
                true
            } else {
                false
            }
        };
        if should_delete {
            let _ = self.route_tx.send(RouteOp::Delete {
                outlet_id: self.outlet_id.clone(),
            });
        }
    }
}

#[derive(Clone)]
struct CachedRoutes {
    routes: Vec<SubscriberRoute>,
    refresh_after: Instant,
    hard_expire_at: Instant,
    refreshing: Arc<AtomicBool>,
}

fn jittered_cache_ttl(base: Duration) -> Duration {
    let base_ms = base.as_millis() as u64;
    if base_ms <= 4 {
        return base;
    }
    let min_ms = (base_ms * 3) / 4;
    let max_ms = (base_ms * 5) / 4;
    let span = max_ms.saturating_sub(min_ms);
    let jitter = if span == 0 {
        0
    } else {
        (uuid::Uuid::new_v4().as_u128() as u64) % (span + 1)
    };
    Duration::from_millis(min_ms + jitter)
}

struct QueuedDelta {
    outlet_id: String,
    signal: LiveSignal,
}

struct Inner {
    config: Http2BusConfig,
    routes: Arc<dyn RouteStore>,
    now_s: Arc<dyn Fn() -> u64 + Send + Sync>,
    subs: Arc<Mutex<SubscriberState>>,
    route_tx: mpsc::UnboundedSender<RouteOp>,
    route_cache: RwLock<HashMap<String, CachedRoutes>>,
    batchers: Mutex<HashMap<(String, String), mpsc::Sender<QueuedDelta>>>,
    h2c_client: reqwest::Client,
    h2_tls_client: reqwest::Client,
    shutdown: CancellationToken,
}

/// Cloneable HTTP/2 live push receiver + micro-batched pusher.
#[derive(Clone)]
pub struct Http2LiveBus {
    inner: Arc<Inner>,
}

impl Http2LiveBus {
    pub(crate) fn new(
        config: Http2BusConfig,
        routes: Arc<dyn RouteStore>,
        now_s: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> anyhow::Result<Self> {
        let h2c_client = reqwest::Client::builder()
            .http2_prior_knowledge()
            .pool_max_idle_per_host(2)
            .build()?;
        let h2_tls_client = reqwest::Client::builder()
            .pool_max_idle_per_host(2)
            .build()?;

        let (route_tx, route_rx) = mpsc::unbounded_channel();
        let subs = Arc::new(Mutex::new(SubscriberState {
            next_id: 1,
            entries: HashMap::new(),
        }));
        let shutdown = CancellationToken::new();

        let inner = Arc::new(Inner {
            config,
            routes,
            now_s,
            subs,
            route_tx,
            route_cache: RwLock::new(HashMap::new()),
            batchers: Mutex::new(HashMap::new()),
            h2c_client,
            h2_tls_client,
            shutdown,
        });

        spawn_route_actor(Arc::clone(&inner), route_rx);
        spawn_ttl_sweeper(Arc::clone(&inner));
        Ok(Self { inner })
    }

    pub fn replica_id(&self) -> &ReplicaId {
        &self.inner.config.replica_id
    }

    /// Builds the dedicated internal Axum router serving `POST /internal/live/push`.
    /// Mount this on a private listener separate from the public ALB port.
    pub fn push_router(&self) -> Router {
        Router::new()
            .route("/internal/live/push", post(handle_push_batch))
            .with_state(Arc::clone(&self.inner))
    }

    /// Cancels background route maintenance and outbound delta batcher tasks.
    pub fn shutdown(&self) {
        self.inner.shutdown.cancel();
    }

    /// Pre-warms the subscriber route cache for `outlet_id` so the first delta
    /// of a generation avoids a cold DynamoDB query.
    pub(crate) async fn warm_routes(&self, outlet_id: &str) {
        let _ = self.inner.get_routes(outlet_id, false).await;
    }

    #[cfg(test)]
    pub(crate) fn active_outlet_count(&self) -> usize {
        self.inner
            .subs
            .lock()
            .expect("http2 subscriber lock poisoned")
            .entries
            .len()
    }

    #[cfg(test)]
    pub(crate) fn force_stale_refresh(&self, outlet_id: &str, age: Duration) {
        if let Some(entry) = self
            .inner
            .subs
            .lock()
            .expect("http2 subscriber lock poisoned")
            .entries
            .get_mut(outlet_id)
        {
            entry.last_refreshed_at = Instant::now() - age;
        }
    }

    #[cfg(test)]
    pub(crate) async fn refresh_stale_once(&self) -> usize {
        refresh_stale_routes(&self.inner).await
    }
}

impl Inner {
    fn client_for(&self, url: &PushUrl) -> &reqwest::Client {
        if url.is_https() {
            &self.h2_tls_client
        } else {
            &self.h2c_client
        }
    }

    fn store_cached_routes(&self, outlet_id: &str, routes: Vec<SubscriberRoute>) {
        let now = Instant::now();
        let refresh_after = now + jittered_cache_ttl(self.config.route_cache_ttl);
        let hard_expire_at = now + (self.config.route_cache_ttl * 10).max(Duration::from_secs(30));
        if let Ok(mut cache) = self.route_cache.write() {
            cache.insert(
                outlet_id.to_owned(),
                CachedRoutes {
                    routes,
                    refresh_after,
                    hard_expire_at,
                    refreshing: Arc::new(AtomicBool::new(false)),
                },
            );
        }
    }

    async fn get_routes(
        self: &Arc<Self>,
        outlet_id: &str,
        consistent: bool,
    ) -> anyhow::Result<Vec<SubscriberRoute>> {
        if !consistent {
            let now = Instant::now();
            let hit = self
                .route_cache
                .read()
                .ok()
                .and_then(|cache| cache.get(outlet_id).cloned());
            if let Some(entry) = hit {
                if now < entry.refresh_after {
                    return Ok(entry.routes);
                }
                if now < entry.hard_expire_at {
                    if entry
                        .refreshing
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        let inner = Arc::clone(self);
                        let oid = outlet_id.to_owned();
                        let flag = Arc::clone(&entry.refreshing);
                        tokio::spawn(async move {
                            match inner
                                .routes
                                .list_routes(&oid, false, &inner.config.allowed_hosts)
                                .await
                            {
                                Ok(fresh) => inner.store_cached_routes(&oid, fresh),
                                Err(err) => {
                                    log::debug!(
                                        outlet_id = oid,
                                        error:% = err;
                                        "background subscriber route SWR refresh failed"
                                    );
                                }
                            }
                            flag.store(false, Ordering::Release);
                        });
                    }
                    return Ok(entry.routes);
                }
            }
        }
        let routes = self
            .routes
            .list_routes(outlet_id, consistent, &self.config.allowed_hosts)
            .await?;
        self.store_cached_routes(outlet_id, routes.clone());
        Ok(routes)
    }

    fn evict_route(&self, outlet_id: &str, replica_id: &ReplicaId) {
        if let Ok(mut cache) = self.route_cache.write()
            && let Some(entry) = cache.get_mut(outlet_id)
        {
            entry.routes.retain(|r| &r.replica_id != replica_id);
            if entry.routes.is_empty() {
                cache.remove(outlet_id);
            }
        }
    }

    fn spawn_prune_route(self: &Arc<Self>, outlet_id: String, replica_id: ReplicaId) {
        self.evict_route(&outlet_id, &replica_id);
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(err) = inner.routes.delete_route(&outlet_id, &replica_id).await {
                log::debug!(
                    outlet_id,
                    replica_id:% = replica_id,
                    error:% = err;
                    "failed to prune stale subscriber route"
                );
            }
        });
    }

    fn get_or_spawn_batcher(
        self: &Arc<Self>,
        route: &SubscriberRoute,
    ) -> mpsc::Sender<QueuedDelta> {
        let key = (
            route.replica_id.as_str().to_owned(),
            route.push_url.as_str().to_owned(),
        );
        let mut guard = self.batchers.lock().expect("batchers lock poisoned");
        if let Some(tx) = guard.get(&key)
            && !tx.is_closed()
        {
            return tx.clone();
        }
        let (tx, rx) = mpsc::channel(self.config.push_queue_capacity);
        guard.insert(key, tx.clone());
        spawn_batcher_task(
            Arc::clone(self),
            route.replica_id.clone(),
            route.push_url.clone(),
            rx,
        );
        tx
    }

    async fn send_batch(
        self: &Arc<Self>,
        replica_id: &ReplicaId,
        push_url: &PushUrl,
        events: Vec<PushBatchEvent>,
        timeout: Duration,
    ) -> Result<(), PushFailure> {
        let body = PushBatchRequest {
            replica_id: replica_id.as_str().to_owned(),
            events: events.clone(),
        };
        let resp = self
            .client_for(push_url)
            .post(push_url.push_endpoint())
            .bearer_auth(&self.config.secret)
            .timeout(timeout)
            .json(&body)
            .send()
            .await
            .map_err(|err| {
                if err.is_connect() {
                    PushFailure::ConnectFailed(err.to_string())
                } else {
                    PushFailure::Transient(err.to_string())
                }
            })?;

        match resp.status() {
            StatusCode::NO_CONTENT => Ok(()),
            StatusCode::OK => {
                if let Ok(parsed) = resp.json::<PushPartialGoneResponse>().await {
                    for oid in parsed.gone_outlets {
                        self.spawn_prune_route(oid, replica_id.clone());
                    }
                }
                Ok(())
            }
            StatusCode::GONE => {
                let mut seen = HashSet::new();
                for ev in events {
                    if seen.insert(ev.outlet_id.clone()) {
                        self.spawn_prune_route(ev.outlet_id, replica_id.clone());
                    }
                }
                Err(PushFailure::StaleReplica)
            }
            status => Err(PushFailure::Transient(format!("push status {status}"))),
        }
    }
}

enum PushFailure {
    StaleReplica,
    ConnectFailed(String),
    Transient(String),
}

fn spawn_route_actor(inner: Arc<Inner>, mut rx: mpsc::UnboundedReceiver<RouteOp>) {
    tokio::spawn(async move {
        let Some(push_url) = inner.config.self_push_url.clone() else {
            while let Some(op) = rx.recv().await {
                if let RouteOp::Put { done, .. } = op {
                    let _ = done.send(Err(TransportError::InvalidInput {
                        message: "self_push_url is required to subscribe on Http2LiveBus".into(),
                    }
                    .into()));
                }
            }
            return;
        };

        loop {
            tokio::select! {
                () = inner.shutdown.cancelled() => break,
                maybe = rx.recv() => {
                    let Some(op) = maybe else { break; };
                    match op {
                        RouteOp::Put { outlet_id, expires_at_s, done } => {
                            let res = inner
                                .routes
                                .put_route(&outlet_id, &inner.config.replica_id, &push_url, expires_at_s)
                                .await;
                            let _ = done.send(res);
                        }
                        RouteOp::Delete { outlet_id } => {
                            if let Err(err) = inner
                                .routes
                                .delete_route(&outlet_id, &inner.config.replica_id)
                                .await
                            {
                                log::debug!(
                                    outlet_id,
                                    error:% = err;
                                    "failed to delete subscriber route on unsubscribe"
                                );
                            }
                        }
                    }
                }
            }
        }
    });
}

fn spawn_ttl_sweeper(inner: Arc<Inner>) {
    if inner.config.self_push_url.is_none() {
        return;
    }
    tokio::spawn(async move {
        let interval = inner
            .config
            .route_refresh_interval
            .max(Duration::from_secs(1));
        loop {
            let jitter_ms =
                (uuid::Uuid::new_v4().as_u128() as u64) % (interval.as_millis() as u64 / 10).max(1);
            tokio::select! {
                () = inner.shutdown.cancelled() => break,
                _ = tokio::time::sleep(interval + Duration::from_millis(jitter_ms)) => {
                    let refreshed = refresh_stale_routes(&inner).await;
                    if refreshed > 0 {
                        log::debug!(refreshed; "refreshed long-lived HTTP/2 subscriber routes");
                    }
                }
            }
        }
    });
}

async fn refresh_stale_routes(inner: &Arc<Inner>) -> usize {
    let now_s = (inner.now_s)();
    let expires_at_s = now_s.saturating_add(inner.config.route_ttl_secs);
    let interval = inner.config.route_refresh_interval;
    let stale: Vec<String> = {
        let mut guard = inner.subs.lock().expect("http2 subscriber lock poisoned");
        let mut out = Vec::new();
        for (oid, entry) in &mut guard.entries {
            if entry.is_ready && entry.last_refreshed_at.elapsed() >= interval {
                entry.last_refreshed_at = Instant::now();
                out.push(oid.clone());
            }
        }
        out
    };
    let count = stale.len();
    for oid in stale {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        if inner
            .route_tx
            .send(RouteOp::Put {
                outlet_id: oid,
                expires_at_s,
                done: done_tx,
            })
            .is_ok()
        {
            let _ = done_rx.await;
        }
    }
    count
}

fn spawn_batcher_task(
    inner: Arc<Inner>,
    replica_id: ReplicaId,
    push_url: PushUrl,
    mut rx: mpsc::Receiver<QueuedDelta>,
) {
    tokio::spawn(async move {
        let window = inner.config.batch_window;
        let cap = inner.config.batch_max_events.max(1);
        let mut buf = Vec::with_capacity(cap);
        let mut closed = false;

        while !closed {
            if buf.is_empty() {
                tokio::select! {
                    () = inner.shutdown.cancelled() => break,
                    item = rx.recv() => match item {
                        Some(ev) => buf.push(PushBatchEvent {
                            outlet_id: ev.outlet_id,
                            signal: ev.signal,
                        }),
                        None => break,
                    }
                }
            }
            let deadline = tokio::time::Instant::now() + window;
            while buf.len() < cap {
                tokio::select! {
                    () = inner.shutdown.cancelled() => {
                        closed = true;
                        break;
                    }
                    item = rx.recv() => match item {
                        Some(ev) => buf.push(PushBatchEvent {
                            outlet_id: ev.outlet_id,
                            signal: ev.signal,
                        }),
                        None => {
                            closed = true;
                            break;
                        }
                    },
                    _ = tokio::time::sleep_until(deadline) => break,
                }
            }
            if !buf.is_empty() {
                let events = std::mem::take(&mut buf);
                if let Err(err) = inner
                    .send_batch(
                        &replica_id,
                        &push_url,
                        events.clone(),
                        inner.config.delta_timeout,
                    )
                    .await
                {
                    match err {
                        PushFailure::StaleReplica => {
                            log::debug!(
                                replica_id:% = replica_id,
                                push_url:% = push_url;
                                "http2 delta push hit 410 stale replica; stopping batcher"
                            );
                            break;
                        }
                        PushFailure::ConnectFailed(msg) => {
                            log::debug!(
                                replica_id:% = replica_id,
                                push_url:% = push_url,
                                error = msg;
                                "http2 delta push connect failed; pruning routes and stopping batcher"
                            );
                            let mut seen = HashSet::new();
                            for ev in events {
                                if seen.insert(ev.outlet_id.clone()) {
                                    inner.spawn_prune_route(ev.outlet_id, replica_id.clone());
                                }
                            }
                            break;
                        }
                        PushFailure::Transient(msg) => {
                            log::trace!(
                                push_url:% = push_url,
                                error = msg;
                                "http2 delta push dropped"
                            );
                        }
                    }
                }
            }
        }
        if let Ok(mut guard) = inner.batchers.lock() {
            guard.remove(&(replica_id.as_str().to_owned(), push_url.as_str().to_owned()));
        }
    });
}

fn verify_bearer_secret(headers: &HeaderMap, expected: &str) -> bool {
    let Some(raw) = headers.get(header::AUTHORIZATION) else {
        return false;
    };
    let Ok(val) = raw.to_str() else {
        return false;
    };
    let Some(token) = val.strip_prefix("Bearer ") else {
        return false;
    };
    token.as_bytes().ct_eq(expected.as_bytes()).into()
}

async fn handle_push_batch(
    State(inner): State<Arc<Inner>>,
    headers: HeaderMap,
    Json(batch): Json<PushBatchRequest>,
) -> Response {
    if !verify_bearer_secret(&headers, &inner.config.secret) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if batch.replica_id != inner.config.replica_id.as_str() {
        return (
            StatusCode::GONE,
            Json(serde_json::json!({ "staleReplica": true })),
        )
            .into_response();
    }

    let mut gone_set = HashSet::new();
    {
        let guard = inner.subs.lock().expect("http2 subscriber lock poisoned");
        for ev in batch.events {
            if let Some(entry) = guard.entries.get(&ev.outlet_id) {
                let _ = entry.tx.send(ev.signal);
            } else {
                gone_set.insert(ev.outlet_id);
            }
        }
    }

    if gone_set.is_empty() {
        StatusCode::NO_CONTENT.into_response()
    } else {
        let mut gone_outlets: Vec<String> = gone_set.into_iter().collect();
        gone_outlets.sort();
        (
            StatusCode::OK,
            Json(PushPartialGoneResponse { gone_outlets }),
        )
            .into_response()
    }
}

impl LiveBus for Http2LiveBus {
    fn subscribe<'a>(
        &'a self,
        outlet_id: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<LiveSubscription>> {
        Box::pin(async move {
            let inner = Arc::clone(&self.inner);
            if inner.config.self_push_url.is_none() {
                return Err(TransportError::InvalidInput {
                    message: "self_push_url is required to subscribe on Http2LiveBus".into(),
                }
                .into());
            }

            let (rx, entry_id, is_first, ready, should_refresh) = {
                let mut guard = inner.subs.lock().expect("http2 subscriber lock poisoned");
                if let Some(entry) = guard.entries.get_mut(outlet_id) {
                    entry.refs += 1;
                    let should_refresh = entry.is_ready
                        && entry.last_refreshed_at.elapsed() >= inner.config.route_refresh_interval;
                    if should_refresh {
                        entry.last_refreshed_at = Instant::now();
                    }
                    (
                        entry.tx.subscribe(),
                        entry.id,
                        false,
                        Arc::clone(&entry.ready),
                        should_refresh,
                    )
                } else {
                    let id = guard.next_id;
                    guard.next_id += 1;
                    let (tx, rx) = broadcast::channel(BROADCAST_CAPACITY);
                    let ready = Arc::new(Notify::new());
                    guard.entries.insert(
                        outlet_id.to_owned(),
                        ChannelEntry {
                            id,
                            refs: 1,
                            tx,
                            ready: Arc::clone(&ready),
                            is_ready: false,
                            last_refreshed_at: Instant::now(),
                        },
                    );
                    (rx, id, true, ready, false)
                }
            };

            let guard = Http2SubGuard {
                state: Arc::clone(&inner.subs),
                route_tx: inner.route_tx.clone(),
                outlet_id: outlet_id.to_owned(),
                entry_id,
            };

            if is_first {
                let expires_at_s = (inner.now_s)().saturating_add(inner.config.route_ttl_secs);
                let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                inner
                    .route_tx
                    .send(RouteOp::Put {
                        outlet_id: outlet_id.to_owned(),
                        expires_at_s,
                        done: done_tx,
                    })
                    .map_err(|_| anyhow::anyhow!("http2 route actor closed"))?;
                let res = done_rx
                    .await
                    .map_err(|_| anyhow::anyhow!("http2 route actor dropped"))?;
                {
                    let mut st = inner.subs.lock().expect("http2 subscriber lock poisoned");
                    if let Some(entry) = st.entries.get_mut(outlet_id)
                        && entry.id == entry_id
                    {
                        entry.is_ready = res.is_ok();
                        entry.last_refreshed_at = Instant::now();
                    }
                }
                ready.notify_waiters();
                res?;
            } else {
                // Wait until the first subscriber's NODE# write commits before returning,
                // guaranteeing subscribe-before-read linearizability across concurrent tabs.
                let already_ready = {
                    let st = inner.subs.lock().expect("http2 subscriber lock poisoned");
                    st.entries
                        .get(outlet_id)
                        .is_some_and(|e| e.id == entry_id && e.is_ready)
                };
                if !already_ready {
                    ready.notified().await;
                    let became_ready = {
                        let st = inner.subs.lock().expect("http2 subscriber lock poisoned");
                        st.entries
                            .get(outlet_id)
                            .is_some_and(|e| e.id == entry_id && e.is_ready)
                    };
                    if !became_ready {
                        return Err(anyhow::anyhow!("subscriber route registration failed"));
                    }
                }
                if should_refresh {
                    let expires_at_s = (inner.now_s)().saturating_add(inner.config.route_ttl_secs);
                    let (done_tx, _done_rx) = tokio::sync::oneshot::channel();
                    let _ = inner.route_tx.send(RouteOp::Put {
                        outlet_id: outlet_id.to_owned(),
                        expires_at_s,
                        done: done_tx,
                    });
                }
            }

            Ok(LiveSubscription::http2(rx, guard))
        })
    }

    fn publish_delta<'a>(
        &'a self,
        outlet_id: &'a str,
        signal: LiveSignal,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let routes = self.inner.get_routes(outlet_id, false).await?;
            for route in routes {
                let tx = self.inner.get_or_spawn_batcher(&route);
                if tx
                    .try_send(QueuedDelta {
                        outlet_id: outlet_id.to_owned(),
                        signal: signal.clone(),
                    })
                    .is_err()
                {
                    log::trace!(
                        outlet_id,
                        replica_id:% = route.replica_id;
                        "http2 delta batch queue full or closed; dropping ephemeral delta"
                    );
                }
            }
            Ok(())
        })
    }

    fn publish_durable_wake<'a>(
        &'a self,
        outlet_id: &'a str,
        signal: LiveSignal,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            // Always bypass route cache with consistent_read(true) for linearizable delivery.
            let routes = self.inner.get_routes(outlet_id, true).await?;
            for route in routes {
                let event = vec![PushBatchEvent {
                    outlet_id: outlet_id.to_owned(),
                    signal: signal.clone(),
                }];
                let mut sent = false;
                for (attempt, delay) in std::iter::once(Duration::ZERO)
                    .chain(WAKE_RETRY_DELAYS)
                    .enumerate()
                {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    match self
                        .inner
                        .send_batch(
                            &route.replica_id,
                            &route.push_url,
                            event.clone(),
                            self.inner.config.wake_timeout,
                        )
                        .await
                    {
                        Ok(()) | Err(PushFailure::StaleReplica) => {
                            sent = true;
                            break;
                        }
                        Err(PushFailure::ConnectFailed(msg)) => {
                            log::debug!(
                                outlet_id,
                                replica_id:% = route.replica_id,
                                attempt,
                                error = msg;
                                "http2 durable wake connect failed; pruning route"
                            );
                            self.inner
                                .spawn_prune_route(outlet_id.to_owned(), route.replica_id.clone());
                            sent = true;
                            break;
                        }
                        Err(PushFailure::Transient(msg)) => {
                            log::debug!(
                                outlet_id,
                                replica_id:% = route.replica_id,
                                attempt,
                                error = msg;
                                "http2 durable wake transient failure; retrying"
                            );
                        }
                    }
                }
                if !sent {
                    log::warn!(
                        outlet_id,
                        replica_id:% = route.replica_id;
                        "http2 durable wake exhausted retries"
                    );
                }
            }
            Ok(())
        })
    }

    fn shutdown(&self) {
        self.inner.shutdown.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[derive(Default)]
    struct MemRouteStore {
        rows: Mutex<HashMap<(String, String), SubscriberRoute>>,
        puts: Mutex<usize>,
        deletes: Mutex<usize>,
    }

    impl RouteStore for MemRouteStore {
        fn put_route<'a>(
            &'a self,
            outlet_id: &'a str,
            replica_id: &'a ReplicaId,
            push_url: &'a PushUrl,
            expires_at_s: u64,
        ) -> BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async move {
                *self.puts.lock().unwrap() += 1;
                self.rows.lock().unwrap().insert(
                    (outlet_id.to_owned(), replica_id.as_str().to_owned()),
                    SubscriberRoute {
                        replica_id: replica_id.clone(),
                        push_url: push_url.clone(),
                        expires_at_s,
                    },
                );
                Ok(())
            })
        }

        fn delete_route<'a>(
            &'a self,
            outlet_id: &'a str,
            replica_id: &'a ReplicaId,
        ) -> BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async move {
                *self.deletes.lock().unwrap() += 1;
                self.rows
                    .lock()
                    .unwrap()
                    .remove(&(outlet_id.to_owned(), replica_id.as_str().to_owned()));
                Ok(())
            })
        }

        fn list_routes<'a>(
            &'a self,
            outlet_id: &'a str,
            _consistent: bool,
            _allowed_hosts: &'a AllowedPushHosts,
        ) -> BoxFuture<'a, anyhow::Result<Vec<SubscriberRoute>>> {
            Box::pin(async move {
                Ok(self
                    .rows
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|((oid, _), _)| oid == outlet_id)
                    .map(|(_, r)| r.clone())
                    .collect())
            })
        }
    }

    #[tokio::test]
    async fn push_endpoint_enforces_constant_time_secret_and_partial_gone() {
        let store = Arc::new(MemRouteStore::default());
        let allowed = AllowedPushHosts::loopback();
        let self_url = PushUrl::parse("http://127.0.0.1:18095", &allowed).unwrap();
        let cfg = Http2BusConfig::new("top-secret", allowed)
            .unwrap()
            .with_self_push_url(self_url);
        let bus = Http2LiveBus::new(cfg, store, Arc::new(|| 1_000)).unwrap();
        let app = bus.push_router();

        let _sub_live = bus.subscribe("live-1").await.unwrap();
        let req_body = serde_json::to_string(&PushBatchRequest {
            replica_id: bus.replica_id().as_str().to_owned(),
            events: vec![
                PushBatchEvent {
                    outlet_id: "live-1".to_owned(),
                    signal: LiveSignal::Delta {
                        generation_id: "g1".to_owned(),
                        kind: "delta".to_owned(),
                        text: "hi".to_owned(),
                    },
                },
                PushBatchEvent {
                    outlet_id: "gone-9".to_owned(),
                    signal: LiveSignal::Delta {
                        generation_id: "g1".to_owned(),
                        kind: "delta".to_owned(),
                        text: "x".to_owned(),
                    },
                },
            ],
        })
        .unwrap();

        let unauth = app
            .clone()
            .oneshot(
                Request::post("/internal/live/push")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer wrong")
                    .body(Body::from(req_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let partial = app
            .clone()
            .oneshot(
                Request::post("/internal/live/push")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer top-secret")
                    .body(Body::from(req_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(partial.status(), StatusCode::OK);
        let body_bytes = axum::body::to_bytes(partial.into_body(), 4096)
            .await
            .unwrap();
        let parsed: PushPartialGoneResponse = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(parsed.gone_outlets, vec!["gone-9"]);

        let wrong_replica = serde_json::to_string(&PushBatchRequest {
            replica_id: "old-replica".to_owned(),
            events: vec![],
        })
        .unwrap();
        let stale = app
            .oneshot(
                Request::post("/internal/live/push")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer top-secret")
                    .body(Body::from(wrong_replica))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stale.status(), StatusCode::GONE);
        bus.shutdown();
    }

    #[tokio::test]
    async fn rollover_refreshes_route_ttl_lazily_without_idle_writes() {
        let store = Arc::new(MemRouteStore::default());
        let allowed = AllowedPushHosts::loopback();
        let self_url = PushUrl::parse("http://127.0.0.1:18095", &allowed).unwrap();
        let cfg = Http2BusConfig::new("secret", allowed)
            .unwrap()
            .with_self_push_url(self_url);
        let bus = Http2LiveBus::new(cfg, store.clone(), Arc::new(|| 1_000)).unwrap();

        let sub1 = bus.subscribe("tab-1").await.unwrap();
        assert_eq!(*store.puts.lock().unwrap(), 1);
        assert_eq!(bus.refresh_stale_once().await, 0);
        assert_eq!(*store.puts.lock().unwrap(), 1);

        // Simulate > 6h elapsed during a proactive token rollover.
        bus.force_stale_refresh(
            "tab-1",
            DEFAULT_ROUTE_REFRESH_INTERVAL + Duration::from_secs(5),
        );
        let sub2 = bus.subscribe("tab-1").await.unwrap();
        drop(sub1);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(*store.puts.lock().unwrap(), 2);
        assert_eq!(*store.deletes.lock().unwrap(), 0);
        assert_eq!(bus.active_outlet_count(), 1);

        drop(sub2);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(*store.deletes.lock().unwrap(), 1);
        assert_eq!(bus.active_outlet_count(), 0);
        bus.shutdown();
    }
}
