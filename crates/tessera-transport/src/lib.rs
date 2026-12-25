//! Registered SSE stream registry and bounded replay storage for Tessera
//! outlets.
//!
//! [`Streams`] provides a cloneable async facade backed by either Redis
//! Streams + Hashes ([`Streams::redis`]) or a hermetic in-memory store
//! ([`Streams::memory`]).
//!
//! # Lifecycle and invariants
//!
//! - **Registration & object-level ownership**: [`Streams::register`] creates
//!   a random opaque `outletId` bound to `(user_id, sub, client_id)`. Both
//!   [`Streams::authorized`] (when returning `true`) and [`Streams::agent`]
//!   (when returning `Some`) as well as successful [`Streams::publish`] calls
//!   refresh the registration TTL. Unauthorized probes never refresh TTLs.
//! - **Cross-agent isolation**: [`Streams::publish`] rejects any call whose
//!   `user_id` does not match the registered owner of `id`, preventing
//!   cross-agent event delivery.
//! - **Atomic idempotent publication**: `"reply"` is the sole durable stream
//!   event kind and is terminal and idempotent per `(id, generation_id)` —
//!   concurrent or retried publications return the original event ID without
//!   appending a duplicate event. Ephemeral `"plan"`, `"delta"`, `"reasoning"`,
//!   and `"tool"` events travel exclusively over live Pub/Sub via
//!   [`LiveSignal::Delta`].
//! - **Exact rolling 24h retention**: Both backends enforce an exact rolling
//!   24-hour (`86_400s`) event retention window even on active streams whose
//!   key TTL is continuously refreshed. Redis trims via `XADD ... MINID =` on
//!   publish and clamps `XRANGE` on read; the in-memory backend applies the
//!   same millisecond cutoff.
//! - **Nonblocking bounded reads**: [`Streams::read`] is nonblocking and
//!   returns at most one page (`DEFAULT_READ_LIMIT` by default) of events with
//!   IDs strictly greater than `after` (`"0-0"` or a canonical `<ms>-<seq>`
//!   Redis stream ID). Callers drain multiple pages by passing the last
//!   returned [`Event::id`] as the next `after`.

mod dynamodb;
mod http2_bus;
mod live_bus;
mod memory;
mod redis;

pub use http2_bus::{
    Http2BusConfig, Http2LiveBus, PushBatchEvent, PushBatchRequest, PushPartialGoneResponse,
};
pub use live_bus::{AllowedPushHosts, OutletId, PushUrl, ReplicaId, SubscriberRoute};

use live_bus::LiveBus as _;

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ::redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// Default rolling retention window for stream events: 24 hours.
pub const DEFAULT_EVENT_RETENTION_SECONDS: u64 = 24 * 60 * 60;

/// Default idle TTL for stream registrations: 24 hours.
pub const DEFAULT_REGISTRATION_TTL_SECONDS: u64 = 24 * 60 * 60;

/// Default maximum number of events returned by a single [`Streams::read`] page.
pub const DEFAULT_READ_LIMIT: usize = 100;

/// One replayable SSE event stored on a registered outlet stream.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    /// Canonical Redis stream event ID (`"<ms>-<seq>"`).
    pub id: String,
    /// Event kind (`"reply"`).
    pub kind: String,
    /// JSON event payload.
    pub payload: Value,
}

/// Real-time notification emitted on an outlet's live channel.
///
/// Durable `"reply"` events emit [`LiveSignal::DurableWake`] so SSE consumers
/// immediately read from the 24-hour replay stream without polling.
/// Ephemeral agent tokens, status chunks, and pre-output `"plan"` ticker lines
/// travel as [`LiveSignal::Delta`] without bloating 24-hour stream retention.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum LiveSignal {
    DurableWake {
        id: String,
        kind: String,
    },
    Delta {
        #[serde(rename = "generationId")]
        generation_id: String,
        kind: String,
        text: String,
    },
}

impl LiveSignal {
    pub(crate) fn catchup() -> Self {
        Self::DurableWake {
            id: String::new(),
            kind: "catchup".to_owned(),
        }
    }

    /// Returns the generation identifier on a [`LiveSignal::Delta`].
    pub fn generation_id(&self) -> Option<&str> {
        match self {
            Self::Delta { generation_id, .. } => Some(generation_id.as_str()),
            Self::DurableWake { .. } => None,
        }
    }
}

/// Async receiver for live outlet signals (Pub/Sub on Redis, broadcast in memory).
pub struct LiveSubscription {
    inner: LiveSubscriptionInner,
}

enum LiveSubscriptionInner {
    Memory(tokio::sync::broadcast::Receiver<LiveSignal>),
    Mux {
        rx: tokio::sync::broadcast::Receiver<LiveSignal>,
        _guard: redis::MuxGuard,
    },
    Http2 {
        rx: tokio::sync::broadcast::Receiver<LiveSignal>,
        _guard: http2_bus::Http2SubGuard,
    },
    None,
}

impl LiveSubscription {
    pub(crate) fn memory(rx: tokio::sync::broadcast::Receiver<LiveSignal>) -> Self {
        Self {
            inner: LiveSubscriptionInner::Memory(rx),
        }
    }

    pub(crate) fn mux(
        rx: tokio::sync::broadcast::Receiver<LiveSignal>,
        guard: redis::MuxGuard,
    ) -> Self {
        Self {
            inner: LiveSubscriptionInner::Mux { rx, _guard: guard },
        }
    }

    pub(crate) fn http2(
        rx: tokio::sync::broadcast::Receiver<LiveSignal>,
        guard: http2_bus::Http2SubGuard,
    ) -> Self {
        Self {
            inner: LiveSubscriptionInner::Http2 { rx, _guard: guard },
        }
    }

    /// Creates a non-live subscription for callers falling back to bounded polling.
    pub fn none() -> Self {
        Self {
            inner: LiveSubscriptionInner::None,
        }
    }

    /// True when backed by a push channel (Redis Pub/Sub, HTTP/2 push, or in-memory broadcast).
    pub fn is_live(&self) -> bool {
        !matches!(self.inner, LiveSubscriptionInner::None)
    }

    /// Awaits the next live signal, or returns `None` when no live channel is active
    /// or the underlying channel closed.
    pub async fn recv(&mut self) -> Option<LiveSignal> {
        let result = match &mut self.inner {
            LiveSubscriptionInner::Memory(rx)
            | LiveSubscriptionInner::Mux { rx, .. }
            | LiveSubscriptionInner::Http2 { rx, .. } => rx.recv().await,
            LiveSubscriptionInner::None => return None,
        };
        match result {
            Ok(sig) => Some(sig),
            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                log::trace!(skipped; "live subscription lagged; emitting catchup wake");
                Some(LiveSignal::catchup())
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                log::trace!("live subscription closed");
                self.inner = LiveSubscriptionInner::None;
                None
            }
        }
    }
}

/// Typed domain errors returned (inside `anyhow::Error`) by [`Streams`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransportError {
    /// The outlet `id` does not exist or its registration expired.
    StreamNotFound,
    /// The outlet `id` belongs to a different `user_id`.
    AgentMismatch,
    /// A terminal `"reply"` event was already published for this `generation_id`.
    ReplyAlreadyPublished,
    /// Event `kind` was not `"reply"`.
    InvalidKind { kind: String },
    /// Cursor `after` was neither `"0-0"` nor a canonical `<ms>-<seq>` ID.
    InvalidStreamId { id: String },
    /// Caller supplied an invalid empty argument or zero bound.
    InvalidInput { message: String },
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StreamNotFound => write!(f, "outlet stream not found or expired"),
            Self::AgentMismatch => write!(f, "outlet stream belongs to a different agent"),
            Self::ReplyAlreadyPublished => {
                write!(f, "terminal reply already published for generation_id")
            }
            Self::InvalidKind { kind } => {
                write!(f, "invalid event kind {kind:?}; expected \"reply\"")
            }
            Self::InvalidStreamId { id } => {
                write!(f, "invalid stream id {id:?}; expected canonical <ms>-<seq>")
            }
            Self::InvalidInput { message } => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for TransportError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EventKind {
    Reply,
}

impl EventKind {
    pub(crate) fn parse(raw: &str) -> Result<Self, TransportError> {
        match raw {
            "reply" => Ok(Self::Reply),
            _ => Err(TransportError::InvalidKind {
                kind: raw.to_owned(),
            }),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Reply => "reply",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct StreamId {
    pub(crate) ms: u64,
    pub(crate) seq: u64,
}

impl StreamId {
    pub(crate) const MAX: Self = Self {
        ms: u64::MAX,
        seq: u64::MAX,
    };

    pub(crate) fn parse_canonical(raw: &str) -> Result<Self, TransportError> {
        let Some((ms_str, seq_str)) = raw.split_once('-') else {
            return Err(TransportError::InvalidStreamId { id: raw.to_owned() });
        };
        if !is_canonical_u64(ms_str) || !is_canonical_u64(seq_str) {
            return Err(TransportError::InvalidStreamId { id: raw.to_owned() });
        }
        let ms = ms_str
            .parse::<u64>()
            .map_err(|_| TransportError::InvalidStreamId { id: raw.to_owned() })?;
        let seq = seq_str
            .parse::<u64>()
            .map_err(|_| TransportError::InvalidStreamId { id: raw.to_owned() })?;
        Ok(Self { ms, seq })
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

fn is_canonical_u64(part: &str) -> bool {
    !part.is_empty()
        && part.bytes().all(|b| b.is_ascii_digit())
        && (part == "0" || !part.starts_with('0'))
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Config {
    pub(crate) registration_ttl_ms: u64,
    pub(crate) event_retention_ms: u64,
    pub(crate) read_limit: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            registration_ttl_ms: DEFAULT_REGISTRATION_TTL_SECONDS * 1000,
            event_retention_ms: DEFAULT_EVENT_RETENTION_SECONDS * 1000,
            read_limit: DEFAULT_READ_LIMIT,
        }
    }
}

impl Config {
    /// Redis `EXPIRE` accepts integer seconds; round non-zero sub-second TTLs
    /// up to 1s so short test TTLs never truncate to immediate deletion.
    pub(crate) fn registration_ttl_secs(self) -> u64 {
        self.registration_ttl_ms.div_ceil(1000).max(1)
    }

    pub(crate) fn event_retention_secs(self) -> u64 {
        self.event_retention_ms.div_ceil(1000).max(1)
    }

    pub(crate) fn reply_ttl_secs(self) -> u64 {
        self.registration_ttl_secs()
            .max(self.event_retention_secs())
    }

    pub(crate) fn reply_ttl_ms(self) -> u64 {
        self.registration_ttl_ms.max(self.event_retention_ms)
    }
}

/// Verified handle for publishing ephemeral live deltas (`"delta"`,
/// `"reasoning"`, or `"tool"`) to one outlet without repeating ownership
/// checks or TTL writes on every token.
///
/// Obtained from [`Streams::open_delta_publisher`], which verifies outlet
/// registration and owning `user_id` once at open time.
#[derive(Clone)]
pub struct DeltaPublisher {
    backend: DeltaPublisherBackend,
}

#[derive(Clone)]
enum DeltaPublisherBackend {
    Redis(redis::RedisDeltaPublisher),
    Http2 {
        bus: Http2LiveBus,
        outlet_id: String,
    },
    Memory(memory::MemoryDeltaPublisher),
}

impl fmt::Debug for DeltaPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match &self.backend {
            DeltaPublisherBackend::Redis(_) => "redis",
            DeltaPublisherBackend::Http2 { .. } => "http2",
            DeltaPublisherBackend::Memory(_) => "memory",
        };
        f.debug_struct("DeltaPublisher")
            .field("backend", &kind)
            .finish()
    }
}

impl DeltaPublisher {
    /// Publishes an ephemeral live delta (`"delta"`, `"reasoning"`, `"tool"`, or `"plan"`)
    /// to connected SSE listeners without writing to the 24-hour replay stream.
    ///
    /// Empty `text` is ignored as a no-op after validating `generation_id` and `kind`.
    pub async fn publish_delta(
        &self,
        generation_id: &str,
        kind: &str,
        text: &str,
    ) -> anyhow::Result<()> {
        if generation_id.is_empty() {
            return Err(TransportError::InvalidInput {
                message: "generation_id must not be empty".into(),
            }
            .into());
        }
        validate_delta_kind(kind)?;
        if text.is_empty() {
            return Ok(());
        }
        let signal = LiveSignal::Delta {
            generation_id: generation_id.to_owned(),
            kind: kind.to_owned(),
            text: text.to_owned(),
        };
        match &self.backend {
            DeltaPublisherBackend::Redis(r) => r.publish_delta(&signal).await,
            DeltaPublisherBackend::Http2 { bus, outlet_id } => {
                bus.publish_delta(outlet_id, signal).await
            }
            DeltaPublisherBackend::Memory(m) => m.publish_delta(signal),
        }
    }
}

#[derive(Clone)]
enum Backend {
    Redis(redis::RedisBackend),
    DynamoHttp2 {
        store: Arc<dynamodb::DynamoBackend>,
        bus: Http2LiveBus,
    },
    Memory(memory::MemoryBackend),
}

/// Registered SSE outlet stream store and replay reader.
///
/// Cloning `Streams` shares the underlying backend handles.
#[derive(Clone)]
pub struct Streams {
    backend: Backend,
    config: Config,
}

impl fmt::Debug for Streams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match &self.backend {
            Backend::Redis(_) => "redis",
            Backend::DynamoHttp2 { .. } => "dynamodb-http2",
            Backend::Memory(_) => "memory",
        };
        f.debug_struct("Streams")
            .field("backend", &kind)
            .field("config", &self.config)
            .finish()
    }
}

impl Streams {
    /// Creates a Redis-backed stream store using `prefix` for all keys.
    ///
    /// Uses the shared multiplexed `ConnectionManager` with nonblocking commands
    /// and atomic Lua scripts (requires Redis >= 7.0 for exact `XADD ... MINID =`).
    pub fn redis(redis: ConnectionManager, prefix: &str) -> Self {
        Self {
            backend: Backend::Redis(redis::RedisBackend::new(redis, None, prefix)),
            config: Config::default(),
        }
    }

    /// Creates a Redis-backed stream store with a Pub/Sub-capable client so
    /// connected SSE listeners wake immediately on durable writes and receive
    /// ephemeral live agent deltas.
    pub fn redis_with_pubsub(
        redis: ConnectionManager,
        client: ::redis::Client,
        prefix: &str,
    ) -> Self {
        Self {
            backend: Backend::Redis(redis::RedisBackend::new(redis, Some(client), prefix)),
            config: Config::default(),
        }
    }

    /// Creates a DynamoDB-backed 24-hour replay store paired with a Direct Rust
    /// HTTP/2 live push bus (`h2c` for `http://`, ALPN `h2` for `https://`).
    ///
    /// Returns both the [`Streams`] facade and the [`Http2LiveBus`] handle so
    /// receiving services (`tessera sse`, `tessera mcp`) can mount
    /// [`Http2LiveBus::push_router`] on an internal listener and shut it down
    /// cleanly.
    pub fn dynamodb_with_http2(
        db: aws_sdk_dynamodb::Client,
        table: impl Into<String>,
        prefix: impl Into<String>,
        bus_config: Http2BusConfig,
    ) -> anyhow::Result<(Self, Http2LiveBus)> {
        let store = Arc::new(dynamodb::DynamoBackend::new(db, table, prefix));
        let now_s = {
            let store = Arc::clone(&store);
            Arc::new(move || store.now_ms() / 1000)
        };
        let bus = Http2LiveBus::new(bus_config, store.clone(), now_s)?;
        Ok((
            Self {
                backend: Backend::DynamoHttp2 {
                    store,
                    bus: bus.clone(),
                },
                config: Config::default(),
            },
            bus,
        ))
    }

    /// Creates a hermetic in-memory stream store with the same semantics and
    /// canonical `<ms>-<seq>` event IDs as [`Streams::redis`].
    pub fn memory() -> Self {
        Self {
            backend: Backend::Memory(memory::MemoryBackend::new(Arc::new(wall_now_ms))),
            config: Config::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn memory_with_clock(clock: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        Self {
            backend: Backend::Memory(memory::MemoryBackend::new(clock)),
            config: Config::default(),
        }
    }

    /// Overrides the default 24h registration TTL and 24h event retention.
    ///
    /// Both durations must be non-zero. Note that Redis key expiry operates at
    /// 1-second resolution while rolling event retention (`MINID`) operates at
    /// millisecond resolution.
    pub fn with_ttls(
        mut self,
        registration_ttl: Duration,
        event_retention: Duration,
    ) -> anyhow::Result<Self> {
        if registration_ttl.is_zero() {
            return Err(TransportError::InvalidInput {
                message: "registration_ttl must be greater than zero".into(),
            }
            .into());
        }
        if event_retention.is_zero() {
            return Err(TransportError::InvalidInput {
                message: "event_retention must be greater than zero".into(),
            }
            .into());
        }
        self.config.registration_ttl_ms =
            u64::try_from(registration_ttl.as_millis()).unwrap_or(u64::MAX);
        self.config.event_retention_ms =
            u64::try_from(event_retention.as_millis()).unwrap_or(u64::MAX);
        Ok(self)
    }

    /// Overrides the maximum number of events returned per [`Streams::read`] call.
    pub fn with_read_limit(mut self, read_limit: usize) -> anyhow::Result<Self> {
        if read_limit == 0 {
            return Err(TransportError::InvalidInput {
                message: "read_limit must be greater than zero".into(),
            }
            .into());
        }
        self.config.read_limit = read_limit;
        Ok(self)
    }

    /// Registers a new SSE outlet bound to `(user_id, sub, client_id)` and
    /// returns its random opaque `outletId`.
    pub async fn register(
        &self,
        user_id: &str,
        sub: &str,
        client_id: &str,
    ) -> anyhow::Result<String> {
        validate_registration_owner(user_id, sub, client_id)?;
        let id = match &self.backend {
            Backend::Redis(r) => r.register(user_id, sub, client_id, self.config).await?,
            Backend::DynamoHttp2 { store, .. } => {
                store.register(user_id, sub, client_id, self.config).await?
            }
            Backend::Memory(m) => m.register(user_id, sub, client_id, self.config)?,
        };
        log::debug!(outlet_id:% = id, user_id, subject = sub, client_id; "outlet registered");
        Ok(id)
    }

    /// Idempotently resolves or provisions the canonical per-agent SSE outlet
    /// bound to `(user_id, sub, client_id)`.
    ///
    /// Calling this repeatedly for the same `(user_id, sub, client_id)` returns
    /// the exact same `outletId` and refreshes the registration TTL so clients
    /// can reconnect across generations and token expiries. Expired
    /// registrations allocate a fresh `outletId`.
    pub async fn ensure_for_user(
        &self,
        user_id: &str,
        sub: &str,
        client_id: &str,
    ) -> anyhow::Result<String> {
        validate_registration_owner(user_id, sub, client_id)?;
        let binding_hash = agent_outlet_hash(user_id, sub, client_id);
        let id = match &self.backend {
            Backend::Redis(r) => {
                r.ensure_for_user(&binding_hash, user_id, sub, client_id, self.config)
                    .await?
            }
            Backend::DynamoHttp2 { store, .. } => {
                store
                    .ensure_for_user(&binding_hash, user_id, sub, client_id, self.config)
                    .await?
            }
            Backend::Memory(m) => {
                m.ensure_for_user(&binding_hash, user_id, sub, client_id, self.config)?
            }
        };
        log::debug!(outlet_id:% = id, user_id, subject = sub, client_id; "outlet ensured for agent");
        Ok(id)
    }

    /// Idempotently resolves or provisions a default SSE outlet for
    /// `(user_id, sub, client_id, generation_id)`.
    ///
    /// Calling this twice for the same owner and `generation_id` returns the
    /// exact same `outletId` so duplicate intake retries never orphan an SSE stream.
    pub async fn ensure_for_generation(
        &self,
        user_id: &str,
        sub: &str,
        client_id: &str,
        generation_id: &str,
    ) -> anyhow::Result<String> {
        if user_id.is_empty() || generation_id.is_empty() {
            return Err(TransportError::InvalidInput {
                message: "user_id and generation_id must not be empty".into(),
            }
            .into());
        }
        let binding_hash = generation_outlet_hash(user_id, sub, client_id, generation_id);
        let id = match &self.backend {
            Backend::Redis(r) => {
                r.ensure_for_generation(&binding_hash, user_id, sub, client_id, self.config)
                    .await?
            }
            Backend::DynamoHttp2 { store, .. } => {
                store
                    .ensure_for_generation(&binding_hash, user_id, sub, client_id, self.config)
                    .await?
            }
            Backend::Memory(m) => {
                m.ensure_for_generation(&binding_hash, user_id, sub, client_id, self.config)?
            }
        };
        log::debug!(outlet_id:% = id, user_id, generation_id, subject = sub, client_id; "outlet ensured for generation");
        Ok(id)
    }

    /// Verifies that `id` is registered to `user_id` once and returns a lean
    /// [`DeltaPublisher`] that emits ephemeral deltas without per-token
    /// ownership checks or TTL refreshes.
    pub async fn open_delta_publisher(
        &self,
        id: &str,
        user_id: &str,
    ) -> anyhow::Result<DeltaPublisher> {
        validate_stream_target(id, user_id)?;
        match self.registered_agent(id).await? {
            Some(owner) if owner == user_id => {}
            Some(_) => return Err(TransportError::AgentMismatch.into()),
            None => return Err(TransportError::StreamNotFound.into()),
        }
        let backend = match &self.backend {
            Backend::Redis(r) => DeltaPublisherBackend::Redis(r.delta_publisher(id)),
            Backend::DynamoHttp2 { bus, .. } => {
                bus.warm_routes(id).await;
                DeltaPublisherBackend::Http2 {
                    bus: bus.clone(),
                    outlet_id: id.to_owned(),
                }
            }
            Backend::Memory(m) => DeltaPublisherBackend::Memory(m.delta_publisher(id)),
        };
        log::debug!(outlet_id = id, user_id; "outlet delta publisher opened");
        Ok(DeltaPublisher { backend })
    }

    /// Publishes an ephemeral live agent delta (`"delta"`, `"reasoning"`,
    /// `"tool"`, or `"plan"`) to connected SSE listeners without writing to
    /// the 24-hour replay stream.
    pub async fn publish_delta(
        &self,
        id: &str,
        user_id: &str,
        generation_id: &str,
        kind: &str,
        text: &str,
    ) -> anyhow::Result<()> {
        if id.is_empty() || user_id.is_empty() || generation_id.is_empty() || text.is_empty() {
            return Ok(());
        }
        let bytes = text.len();
        let signal = LiveSignal::Delta {
            generation_id: generation_id.to_owned(),
            kind: kind.to_owned(),
            text: text.to_owned(),
        };
        let res = match &self.backend {
            Backend::Redis(r) => r.publish_delta(id, user_id, &signal, self.config).await,
            Backend::DynamoHttp2 { store, bus } => match store.registered_agent(id).await? {
                Some(owner) if owner == user_id => bus.publish_delta(id, signal).await,
                Some(_) => Err(TransportError::AgentMismatch.into()),
                None => Err(TransportError::StreamNotFound.into()),
            },
            Backend::Memory(m) => m.publish_delta(id, user_id, signal, self.config),
        };
        log::trace!(
            outlet_id = id,
            user_id,
            generation_id,
            kind,
            bytes,
            ok = res.is_ok();
            "outlet delta published"
        );
        res
    }

    /// Subscribes to live signals (ephemeral deltas and instant durable-write
    /// wakes) for outlet `id`.
    pub async fn subscribe(&self, id: &str) -> anyhow::Result<LiveSubscription> {
        if id.is_empty() {
            return Ok(LiveSubscription::none());
        }
        let sub = match &self.backend {
            Backend::Redis(r) => r.subscribe(id).await?,
            Backend::DynamoHttp2 { bus, .. } => bus.subscribe(id).await?,
            Backend::Memory(m) => m.subscribe(id),
        };
        log::debug!(outlet_id = id, live = sub.is_live(); "outlet subscribed");
        Ok(sub)
    }

    /// Returns `true` iff `id` is a live registration matching `(user_id, sub, client_id)`.
    ///
    /// Refreshes the registration TTL only when returning `true`.
    pub async fn authorized(
        &self,
        id: &str,
        user_id: &str,
        sub: &str,
        client_id: &str,
    ) -> anyhow::Result<bool> {
        if id.is_empty() || user_id.is_empty() {
            return Ok(false);
        }
        let allowed = match &self.backend {
            Backend::Redis(r) => {
                r.authorized(id, user_id, sub, client_id, self.config)
                    .await?
            }
            Backend::DynamoHttp2 { store, .. } => {
                store
                    .authorized(id, user_id, sub, client_id, self.config)
                    .await?
            }
            Backend::Memory(m) => m.authorized(id, user_id, sub, client_id, self.config)?,
        };
        log::debug!(
            outlet_id = id,
            user_id,
            subject = sub,
            client_id,
            allowed;
            "outlet authorization checked"
        );
        Ok(allowed)
    }

    /// Looks up the registered `user_id` for `id` when `(sub, client_id)` matches.
    ///
    /// Refreshes the registration TTL only when returning `Some`.
    pub async fn agent(
        &self,
        id: &str,
        sub: &str,
        client_id: &str,
    ) -> anyhow::Result<Option<String>> {
        if id.is_empty() {
            return Ok(None);
        }
        let agent = match &self.backend {
            Backend::Redis(r) => r.agent(id, sub, client_id, self.config).await?,
            Backend::DynamoHttp2 { store, .. } => {
                store.agent(id, sub, client_id, self.config).await?
            }
            Backend::Memory(m) => m.agent(id, sub, client_id, self.config)?,
        };
        log::debug!(
            outlet_id = id,
            subject = sub,
            client_id,
            found = agent.is_some();
            "outlet agent lookup"
        );
        Ok(agent)
    }

    /// Looks up the registered `user_id` for `id` without caller `(sub, client_id)`
    /// scoping (used by workers verifying an already-admitted stream exists and
    /// belongs to the envelope's agent).
    pub async fn registered_agent(&self, id: &str) -> anyhow::Result<Option<String>> {
        if id.is_empty() {
            return Ok(None);
        }
        match &self.backend {
            Backend::Redis(r) => r.registered_agent(id).await,
            Backend::DynamoHttp2 { store, .. } => store.registered_agent(id).await,
            Backend::Memory(m) => m.registered_agent(id),
        }
    }

    /// Atomically publishes an event onto stream `id` and returns its canonical
    /// Redis event ID (`"<ms>-<seq>"`).
    ///
    /// Rejects unregistered/expired outlets (`StreamNotFound`), cross-agent
    /// deliveries (`AgentMismatch`), and unknown event kinds (`InvalidKind`).
    /// Retrying `"reply"` with the same `(id, generation_id)` returns the
    /// original event ID idempotently without appending a duplicate event.
    ///
    /// Refreshes the registration TTL and trims events older than the rolling
    /// retention window.
    pub async fn publish(
        &self,
        id: &str,
        user_id: &str,
        generation_id: &str,
        kind: &str,
        payload: &Value,
    ) -> anyhow::Result<String> {
        validate_stream_target(id, user_id)?;
        if generation_id.is_empty() {
            return Err(TransportError::InvalidInput {
                message: "generation_id must not be empty".into(),
            }
            .into());
        }
        let parsed_kind = EventKind::parse(kind)?;
        let res = match &self.backend {
            Backend::Redis(r) => {
                r.publish(
                    id,
                    user_id,
                    generation_id,
                    parsed_kind,
                    payload,
                    self.config,
                )
                .await
            }
            Backend::DynamoHttp2 { store, bus } => {
                let res = store
                    .publish(
                        id,
                        user_id,
                        generation_id,
                        parsed_kind,
                        payload,
                        self.config,
                    )
                    .await;
                if let Ok(event_id) = &res {
                    let wake = LiveSignal::DurableWake {
                        id: event_id.clone(),
                        kind: parsed_kind.as_str().to_owned(),
                    };
                    if let Err(err) = bus.publish_durable_wake(id, wake).await {
                        log::warn!(
                            outlet_id = id,
                            generation_id,
                            error:% = err;
                            "durable reply committed but http2 wake failed"
                        );
                    }
                }
                res
            }
            Backend::Memory(m) => m.publish(
                id,
                user_id,
                generation_id,
                parsed_kind,
                payload,
                self.config,
            ),
        };
        match &res {
            Ok(event_id) => {
                log::debug!(outlet_id = id, user_id, generation_id, kind, event_id:% = event_id; "outlet event published");
            }
            Err(error) => {
                log::debug!(outlet_id = id, user_id, generation_id, kind, error:%; "outlet event publish failed");
            }
        }
        res
    }

    /// Reads one nonblocking bounded page of retained events strictly after
    /// `after` (`"0-0"` or a canonical `<ms>-<seq>` Redis event ID).
    ///
    /// Events older than the rolling 24h retention window are never returned,
    /// even if no newer publish has triggered physical trimming. Does not
    /// refresh registration TTL.
    pub async fn read(&self, id: &str, after: &str) -> anyhow::Result<Vec<Event>> {
        let after_id = StreamId::parse_canonical(after)?;
        if id.is_empty() || after_id == StreamId::MAX {
            return Ok(Vec::new());
        }
        let events = match &self.backend {
            Backend::Redis(r) => r.read(id, after_id, self.config).await?,
            Backend::DynamoHttp2 { store, .. } => store.read(id, after_id, self.config).await?,
            Backend::Memory(m) => m.read(id, after_id, self.config)?,
        };
        log::trace!(
            outlet_id = id,
            after,
            count = events.len();
            "outlet stream read"
        );
        Ok(events)
    }
}

fn validate_stream_target(id: &str, user_id: &str) -> anyhow::Result<()> {
    if id.is_empty() {
        return Err(TransportError::StreamNotFound.into());
    }
    if user_id.is_empty() {
        return Err(TransportError::InvalidInput {
            message: "user_id must not be empty".into(),
        }
        .into());
    }
    Ok(())
}

fn validate_delta_kind(kind: &str) -> Result<(), TransportError> {
    match kind {
        "delta" | "reasoning" | "tool" | "plan" => Ok(()),
        _ => Err(TransportError::InvalidInput {
            message: format!(
                "invalid delta kind {kind:?}; expected \"delta\", \"reasoning\", \"tool\", or \"plan\""
            ),
        }),
    }
}

fn validate_registration_owner(user_id: &str, sub: &str, client_id: &str) -> anyhow::Result<()> {
    if user_id.is_empty() {
        return Err(TransportError::InvalidInput {
            message: "user_id must not be empty".into(),
        }
        .into());
    }
    if sub.is_empty() && client_id.is_empty() {
        return Err(TransportError::InvalidInput {
            message: "at least one of sub or client_id must be non-empty".into(),
        }
        .into());
    }
    Ok(())
}

pub(crate) fn new_outlet_id() -> String {
    Uuid::new_v4().simple().to_string()
}

pub(crate) fn agent_outlet_hash(user_id: &str, sub: &str, client_id: &str) -> String {
    let mut hasher = Sha256::new();
    for part in ["agent", user_id, sub, client_id] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

pub(crate) fn generation_outlet_hash(
    user_id: &str,
    sub: &str,
    client_id: &str,
    generation_id: &str,
) -> String {
    let mut hasher = Sha256::new();
    for part in [sub, client_id, user_id, generation_id] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use serde_json::json;

    use super::*;

    fn fake_clock(initial_ms: u64) -> (Arc<AtomicU64>, Arc<dyn Fn() -> u64 + Send + Sync>) {
        let now = Arc::new(AtomicU64::new(initial_ms));
        let reader = Arc::clone(&now);
        (now, Arc::new(move || reader.load(Ordering::SeqCst)))
    }

    #[test]
    fn canonical_stream_id_parsing_rejects_malformed_and_leading_zeros() {
        assert_eq!(
            StreamId::parse_canonical("0-0").unwrap(),
            StreamId { ms: 0, seq: 0 }
        );
        assert_eq!(
            StreamId::parse_canonical("1797661769192-42").unwrap(),
            StreamId {
                ms: 1_797_661_769_192,
                seq: 42
            }
        );
        for bad in [
            "", "0", "0-0-0", "-1-0", "01-0", "0-01", "1-a", " 0-0", "0-0 ",
        ] {
            let err = StreamId::parse_canonical(bad).unwrap_err();
            assert_eq!(err, TransportError::InvalidStreamId { id: bad.to_owned() });
        }
    }

    #[tokio::test]
    async fn exact_24h_rolling_retention_on_active_stream_at_millisecond_boundary() {
        let t0 = 1_797_000_000_000u64;
        let (clock, clock_fn) = fake_clock(t0);
        let streams = Streams::memory_with_clock(clock_fn);

        let id = streams
            .register("agent-1", "sub-1", "client-1")
            .await
            .unwrap();
        let e1 = streams
            .publish(&id, "agent-1", "m1", "reply", &json!({"step": 1}))
            .await
            .unwrap();

        // Advance 12h and publish another event to keep the stream active.
        clock.store(t0 + 12 * 3_600_000, Ordering::SeqCst);
        let e2 = streams
            .publish(&id, "agent-1", "m2", "reply", &json!({"step": 2}))
            .await
            .unwrap();

        // Exactly at 24h from e1: e1 is still within [now - 24h, now].
        clock.store(t0 + 24 * 3_600_000, Ordering::SeqCst);
        let at_24h = streams.read(&id, "0-0").await.unwrap();
        assert_eq!(
            at_24h.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            vec![e1.as_str(), e2.as_str()]
        );

        // 1ms past 24h from e1: read must exclude e1 even without a publish,
        // while keeping e2 (12h + 1ms old).
        clock.store(t0 + 24 * 3_600_000 + 1, Ordering::SeqCst);
        let past_24h = streams.read(&id, "0-0").await.unwrap();
        assert_eq!(
            past_24h.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            vec![e2.as_str()]
        );

        // Active publish at t0 + 24h + 1ms trims e1 physically and keeps e2 + e3.
        let e3 = streams
            .publish(&id, "agent-1", "m3", "reply", &json!({"done": true}))
            .await
            .unwrap();
        let after_publish = streams.read(&id, "0-0").await.unwrap();
        assert_eq!(
            after_publish
                .iter()
                .map(|e| e.id.as_str())
                .collect::<Vec<_>>(),
            vec![e2.as_str(), e3.as_str()]
        );
    }

    #[tokio::test]
    async fn registration_ttl_refresh_and_unauthorized_non_refresh() {
        let t0 = 1_797_000_000_000u64;
        let (clock, clock_fn) = fake_clock(t0);
        let streams = Streams::memory_with_clock(clock_fn);

        let id = streams
            .register("agent-1", "sub-1", "client-1")
            .await
            .unwrap();

        // Advance 20h and probe with wrong credentials: must NOT refresh TTL.
        clock.store(t0 + 20 * 3_600_000, Ordering::SeqCst);
        assert!(
            !streams
                .authorized(&id, "agent-1", "wrong", "client-1")
                .await
                .unwrap()
        );
        assert!(
            streams
                .agent(&id, "wrong", "client-1")
                .await
                .unwrap()
                .is_none()
        );

        // Authorized call at 20h refreshes TTL to 44h.
        assert!(
            streams
                .authorized(&id, "agent-1", "sub-1", "client-1")
                .await
                .unwrap()
        );

        // At 25h (past original 24h TTL), registration is still alive.
        clock.store(t0 + 25 * 3_600_000, Ordering::SeqCst);
        assert_eq!(
            streams
                .agent(&id, "sub-1", "client-1")
                .await
                .unwrap()
                .as_deref(),
            Some("agent-1")
        );

        // Publish at 48h (within 24h of the 25h `agent` refresh) refreshes again to 72h.
        clock.store(t0 + 48 * 3_600_000, Ordering::SeqCst);
        streams
            .publish(&id, "agent-1", "m1", "reply", &json!({"ok": true}))
            .await
            .unwrap();

        // At 71h59m59s still alive; at 72h exact expiry, gone.
        clock.store(t0 + 72 * 3_600_000 - 1, Ordering::SeqCst);
        assert!(
            streams
                .authorized(&id, "agent-1", "sub-1", "client-1")
                .await
                .unwrap()
        );

        // Wait another full 24h without activity -> expired.
        clock.store(t0 + 96 * 3_600_000, Ordering::SeqCst);
        assert!(
            !streams
                .authorized(&id, "agent-1", "sub-1", "client-1")
                .await
                .unwrap()
        );
        assert!(
            streams
                .agent(&id, "sub-1", "client-1")
                .await
                .unwrap()
                .is_none()
        );
        let err = streams
            .publish(&id, "agent-1", "m2", "reply", &json!({}))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<TransportError>(),
            Some(&TransportError::StreamNotFound)
        );
    }

    #[tokio::test]
    async fn ensure_for_generation_is_idempotent_and_live_signal_rejects_message_id() {
        let streams = Streams::memory();
        let first = streams
            .ensure_for_generation("agent-1", "sub-1", "client-1", "gen-1")
            .await
            .unwrap();
        let second = streams
            .ensure_for_generation("agent-1", "sub-1", "client-1", "gen-1")
            .await
            .unwrap();
        assert_eq!(first, second);

        let from_gen: LiveSignal = serde_json::from_value(json!({
            "type": "delta",
            "generationId": "gen-42",
            "kind": "delta",
            "text": "hi"
        }))
        .unwrap();
        assert_eq!(from_gen.generation_id(), Some("gen-42"));

        assert!(
            serde_json::from_value::<LiveSignal>(json!({
                "type": "delta",
                "messageId": "msg-42",
                "kind": "delta",
                "text": "hi"
            }))
            .is_err()
        );

        let wake = LiveSignal::DurableWake {
            id: "1-0".into(),
            kind: "reply".into(),
        };
        assert_eq!(wake.generation_id(), None);
    }

    #[tokio::test]
    async fn ensure_for_agent_refreshes_ttl_and_reprovisions_after_expiry() {
        let t0 = 1_797_000_000_000u64;
        let (clock, clock_fn) = fake_clock(t0);
        let streams = Streams::memory_with_clock(clock_fn);

        let id1 = streams
            .ensure_for_user("agent-1", "sub-1", "client-1")
            .await
            .unwrap();
        assert!(!id1.is_empty());
        assert!(!id1.contains("agent-1"));
        assert!(!id1.contains("sub-1"));
        assert!(!id1.contains("client-1"));

        // Advance 20h and call again: same outlet_id, TTL refreshed to t0 + 44h.
        clock.store(t0 + 20 * 3_600_000, Ordering::SeqCst);
        let id2 = streams
            .ensure_for_user("agent-1", "sub-1", "client-1")
            .await
            .unwrap();
        assert_eq!(id1, id2);

        // At t0 + 25h (past original 24h TTL), registration is still live.
        clock.store(t0 + 25 * 3_600_000, Ordering::SeqCst);
        assert!(
            streams
                .authorized(&id1, "agent-1", "sub-1", "client-1")
                .await
                .unwrap()
        );
        let id3 = streams
            .ensure_for_user("agent-1", "sub-1", "client-1")
            .await
            .unwrap();
        assert_eq!(id1, id3);

        // At t0 + 49h - 1ms (1ms before expiry from t0 + 25h refresh), still same id.
        clock.store(t0 + 49 * 3_600_000 - 1, Ordering::SeqCst);
        let id4 = streams
            .ensure_for_user("agent-1", "sub-1", "client-1")
            .await
            .unwrap();
        assert_eq!(id1, id4);

        // Advance full 24h without activity: old registration expires and a fresh id is issued.
        clock.store(t0 + 73 * 3_600_000, Ordering::SeqCst);
        assert!(
            !streams
                .authorized(&id1, "agent-1", "sub-1", "client-1")
                .await
                .unwrap()
        );
        let id5 = streams
            .ensure_for_user("agent-1", "sub-1", "client-1")
            .await
            .unwrap();
        assert_ne!(id1, id5);
        assert!(
            streams
                .authorized(&id5, "agent-1", "sub-1", "client-1")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn closed_memory_subscription_transitions_to_not_live() {
        let (tx, rx) = tokio::sync::broadcast::channel::<LiveSignal>(4);
        let mut sub = LiveSubscription::memory(rx);
        assert!(sub.is_live());
        drop(tx);
        assert_eq!(sub.recv().await, None);
        assert!(
            !sub.is_live(),
            "closed memory subscription must transition to non-live"
        );
        assert_eq!(sub.recv().await, None);
    }
}
