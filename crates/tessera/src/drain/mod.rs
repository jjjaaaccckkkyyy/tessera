//! The Drain: long-poll loops feeding the Dispatch pool. Each received
//! message is validated, checked against the stale bound and the Delivery
//! cap, held invisible by a Heartbeat while the [`Responder`] answers, and
//! settled through the Outlet (see [`settle`]).
//!
//! Retryable failures settle nothing and leave the message for visibility
//! expiry. A lost hold or a daemon cancel discards the attempt unsettled.

mod hold;
mod pool;
mod responder;
mod settle;

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use redis::aio::ConnectionManager;
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use crate::config::RunConfig;
use crate::context::ContextStore;
use crate::envelope::{Envelope, InferencePolicy, validate_envelope};
use crate::keys::Keys;
use crate::outlet::{CallbackBody, DELIVERY_CAP_EXCEEDED, Outlet, STALE_ENVELOPE_DROPPED};
use crate::sqs::{Received, SqsFabric};

pub use hold::{Hold, HoldKnobs, HoldLoss, VisibilityError, VisibilityExtender};
pub use pool::DispatchPool;
pub use responder::{
    AttemptError, GenerationResponder, Reply, Responder, STUB_REPLY_TEXT, StubResponder,
};
pub use settle::{Disposition, TaskDoneVerdict, settle_marks};

/// Deliveries up to the cap run; the next receive settles
/// `delivery-cap-exceeded` without generating.
pub const DELIVERY_CAP: u32 = 8;
/// The queue's RedrivePolicy `maxReceiveCount`: one past the cap, so the
/// cap settle happens before SQS moves the message to the DLQ.
pub const SQS_MAX_RECEIVE_COUNT: u32 = DELIVERY_CAP + 1;
pub const SQS_VISIBILITY_TIMEOUT_SECONDS: i32 = 30;
pub const SQS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
pub const SQS_RECEIVE_WAIT_SECONDS: i32 = 10;
pub const DRAIN_LOOPS: usize = 4;
pub const DRAIN_ERROR_BACKOFF: Duration = Duration::from_secs(1);
/// How long cancelled attempts get to release their messages after the
/// shutdown grace runs out.
const CANCEL_RELEASE_BUDGET: Duration = Duration::from_secs(3);

#[derive(Clone, Debug)]
pub struct DrainKnobs {
    pub loops: usize,
    pub concurrency: usize,
    pub visibility_seconds: i32,
    pub heartbeat_interval: Duration,
    pub hold_deadline: Duration,
    pub receive_wait_seconds: i32,
    pub stale_envelope_ms: u64,
    pub settled_ttl_seconds: u64,
    pub context_idle_ttl_seconds: u64,
    pub error_backoff: Duration,
    pub shutdown_grace: Duration,
}

impl DrainKnobs {
    pub fn from_config(config: &RunConfig) -> Self {
        Self {
            loops: DRAIN_LOOPS,
            concurrency: usize::try_from(config.worker.concurrency).unwrap_or(usize::MAX),
            visibility_seconds: SQS_VISIBILITY_TIMEOUT_SECONDS,
            heartbeat_interval: SQS_HEARTBEAT_INTERVAL,
            hold_deadline: Duration::from_millis(config.worker.hold_deadline_ms),
            receive_wait_seconds: SQS_RECEIVE_WAIT_SECONDS,
            stale_envelope_ms: config.worker.stale_envelope_ms,
            settled_ttl_seconds: config.worker.settled_ttl_seconds,
            context_idle_ttl_seconds: config.worker.context_idle_ttl_seconds,
            error_backoff: DRAIN_ERROR_BACKOFF,
            shutdown_grace: Duration::from_millis(config.worker.shutdown_grace_ms),
        }
    }
}

/// Everything the drain talks to.
pub struct DrainParts<R> {
    pub redis: ConnectionManager,
    pub keys: Keys,
    pub fabric: SqsFabric,
    pub outlet: Outlet,
    pub responder: R,
    /// Re-validating a queued envelope needs the same default the door used.
    pub default_route: InferencePolicy,
}

struct Shared<R> {
    redis: ConnectionManager,
    keys: Keys,
    fabric: SqsFabric,
    extender: Arc<SqsFabric>,
    outlet: Outlet,
    responder: R,
    default_route: InferencePolicy,
    knobs: DrainKnobs,
    context: ContextStore,
    cancel: CancellationToken,
}

impl<R> Shared<R> {
    async fn delete(&self, receipt: &str) {
        if let Err(error) = self.fabric.delete(receipt).await {
            tracing::warn!(error = %format!("{error:#}"), "sqs delete failed — the message will be redelivered");
        }
    }
}

/// A running drain. Dropping it leaves the loops running; call
/// [`DrainHandle::shutdown`].
pub struct DrainHandle {
    poll: CancellationToken,
    cancel: CancellationToken,
    loops: Vec<JoinHandle<()>>,
    pool: DispatchPool,
    grace: Duration,
}

pub fn start<R: Responder>(parts: DrainParts<R>, knobs: DrainKnobs) -> DrainHandle {
    let pool = DispatchPool::new(knobs.concurrency);
    let poll = CancellationToken::new();
    let cancel = CancellationToken::new();
    let grace = knobs.shutdown_grace;
    let loops_count = knobs.loops.max(1);
    let shared = Arc::new(Shared {
        redis: parts.redis.clone(),
        keys: parts.keys.clone(),
        extender: Arc::new(parts.fabric.clone()),
        fabric: parts.fabric,
        outlet: parts.outlet,
        responder: parts.responder,
        default_route: parts.default_route,
        context: ContextStore::new(
            parts.redis,
            parts.keys,
            knobs.context_idle_ttl_seconds,
        ),
        knobs,
        cancel: cancel.clone(),
    });
    tracing::info!(
        loops = loops_count,
        concurrency = pool.capacity(),
        visibility_seconds = shared.knobs.visibility_seconds,
        "drain started"
    );
    let loops = (0..loops_count)
        .map(|i| {
            tokio::spawn(
                drain_loop(Arc::clone(&shared), pool.clone(), poll.clone())
                    .instrument(tracing::info_span!("drain_loop", loop_index = i)),
            )
        })
        .collect();
    DrainHandle {
        poll,
        cancel,
        loops,
        pool,
        grace,
    }
}

impl DrainHandle {
    /// Stops polling at once, then waits up to the shutdown grace for every
    /// in-flight attempt to settle. Past the grace, the remaining attempts
    /// are cancelled and their messages released for immediate redelivery.
    /// Returns whether everything settled inside the grace.
    pub async fn shutdown(self) -> bool {
        self.poll.cancel();
        for task in self.loops {
            let _ = task.await;
        }
        if tokio::time::timeout(self.grace, self.pool.quiesce())
            .await
            .is_ok()
        {
            tracing::info!("drain stopped");
            return true;
        }
        tracing::error!(
            "shutdown grace exceeded — cancelling unsettled attempts and releasing messages to SQS"
        );
        self.cancel.cancel();
        let _ = tokio::time::timeout(CANCEL_RELEASE_BUDGET, self.pool.quiesce()).await;
        tracing::info!("drain stopped");
        false
    }
}

async fn drain_loop<R: Responder>(
    shared: Arc<Shared<R>>,
    pool: DispatchPool,
    poll: CancellationToken,
) {
    loop {
        let permit = tokio::select! {
            biased;
            () = poll.cancelled() => return,
            permit = pool.acquire() => permit,
        };
        let received = tokio::select! {
            biased;
            () = poll.cancelled() => return,
            received = shared.fabric.receive(
                shared.knobs.receive_wait_seconds,
                shared.knobs.visibility_seconds,
            ) => received,
        };
        match received {
            Ok(None) => drop(permit),
            Ok(Some(message)) => {
                let shared = Arc::clone(&shared);
                tokio::spawn(async move {
                    let _permit = permit;
                    process(&shared, message).await;
                });
            }
            Err(error) => {
                drop(permit);
                tracing::warn!(error = %format!("{error:#}"), "sqs drain receive pass failed — backing off");
                tokio::select! {
                    () = poll.cancelled() => return,
                    () = tokio::time::sleep(shared.knobs.error_backoff) => {}
                }
            }
        }
    }
}

/// Which clock found an envelope stale. Both are checked so a producer's
/// clock skew cannot dodge the bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StaleBound {
    QueuedAt,
    SentTimestamp,
}

pub fn stale_bound(
    queued_at: &str,
    sent_timestamp_ms: Option<i64>,
    stale_envelope_ms: u64,
    now_ms: i64,
) -> Option<StaleBound> {
    let stale = i64::try_from(stale_envelope_ms).unwrap_or(i64::MAX);
    if let Ok(at) = DateTime::parse_from_rfc3339(queued_at)
        && now_ms - at.timestamp_millis() > stale
    {
        return Some(StaleBound::QueuedAt);
    }
    if sent_timestamp_ms.is_some_and(|sent| now_ms - sent > stale) {
        return Some(StaleBound::SentTimestamp);
    }
    None
}

async fn process<R: Responder>(shared: &Shared<R>, message: Received) {
    let delivery = message.receive_count.unwrap_or(1);
    let wire: Value = match serde_json::from_str(&message.body) {
        Ok(wire) => wire,
        Err(error) => {
            tracing::error!(%error, delivery, "malformed envelope dropped");
            shared.delete(&message.receipt_handle).await;
            return;
        }
    };
    if wire.get("claimCheck").is_some() {
        tracing::error!(
            delivery,
            "claim-check pointer received but this drain cannot rehydrate it — abandoning for redelivery"
        );
        return;
    }
    let envelope = match validate_envelope(&wire, &shared.default_route) {
        Ok(envelope) => envelope,
        Err(detail) => {
            tracing::error!(%detail, delivery, "malformed envelope dropped");
            shared.delete(&message.receipt_handle).await;
            return;
        }
    };
    let span = tracing::info_span!(
        "attempt",
        message_id = %envelope.message_id(),
        agent_id = %envelope.agent_id(),
        interface_id = %envelope.interface_id(),
        delivery,
    );
    attempt(shared, &envelope, &message, delivery)
        .instrument(span)
        .await;
}

async fn attempt<R: Responder>(
    shared: &Shared<R>,
    envelope: &Envelope,
    message: &Received,
    delivery: u32,
) {
    let receipt = message.receipt_handle.as_str();
    if let Some(bound) = stale_bound(
        envelope.queued_at(),
        message.sent_timestamp_ms,
        shared.knobs.stale_envelope_ms,
        Utc::now().timestamp_millis(),
    ) {
        tracing::warn!(?bound, "stale envelope dropped");
        let body = CallbackBody::failed(envelope, STALE_ENVELOPE_DROPPED);
        settle::settle(shared, envelope, body, receipt, Disposition::Delete).await;
        return;
    }
    if delivery > DELIVERY_CAP {
        tracing::warn!(
            cap = DELIVERY_CAP,
            "message past the delivery cap — settled without generating; the queue-side redrive owns the DLQ audit copy"
        );
        let body = CallbackBody::failed(envelope, DELIVERY_CAP_EXCEEDED);
        settle::settle(shared, envelope, body, receipt, Disposition::KeepForRedrive).await;
        return;
    }
    // A first delivery keeps steering that arrived before it; a redelivery
    // drops what the failed attempt left unread.
    if delivery > 1 {
        let cleared: redis::RedisResult<i64> = redis::cmd("DEL")
            .arg(shared.keys.steering(envelope.message_id()))
            .query_async(&mut shared.redis.clone())
            .await;
        if let Err(error) = cleared {
            tracing::warn!(%error, "steering clear at claim failed — abandoning for redelivery");
            return;
        }
    }

    let cancel = shared.cancel.child_token();
    let hold = Hold::start(
        Arc::clone(&shared.extender),
        receipt.to_owned(),
        HoldKnobs {
            interval: shared.knobs.heartbeat_interval,
            visibility_seconds: shared.knobs.visibility_seconds,
            deadline: shared.knobs.hold_deadline,
        },
        cancel.clone(),
    );
    let started = std::time::Instant::now();
    let answer = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        answer = shared.responder.respond(envelope, cancel.clone()) => Some(answer),
    };
    let generation_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    match answer {
        _ if cancel.is_cancelled() => {
            tracing::warn!(
                loss = ?hold.loss(),
                generation_ms,
                "aborted attempt will not settle — no outcome post, no settled-mark, no delete"
            );
        }
        None => {}
        Some(Ok(reply)) => {
            tracing::info!(generation_ms, outcome = "delivered", "reply generated");
            let body = CallbackBody::delivered(envelope, reply.reply_text, reply.extra);
            settle::settle(shared, envelope, body, receipt, Disposition::Delete).await;
        }
        Some(Err(AttemptError::Permanent(error))) => {
            tracing::warn!(%error, generation_ms, "deterministic agent failure");
            let body = CallbackBody::failed(envelope, error);
            settle::settle(shared, envelope, body, receipt, Disposition::Delete).await;
        }
        Some(Err(AttemptError::Retryable(error))) => {
            tracing::warn!(
                %error,
                generation_ms,
                "generation attempt failed — message left for its visibility to expire"
            );
        }
    }
    let lost = hold.loss();
    hold.release().await;
    if shared.cancel.is_cancelled()
        && lost.is_none()
        && let Err(error) = shared.fabric.change_visibility(receipt, 0).await
    {
        tracing::warn!(%error, "releasing a cancelled attempt's message failed; it reappears at visibility expiry");
    }
}
