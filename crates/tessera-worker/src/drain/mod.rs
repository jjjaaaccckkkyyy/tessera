//! The Drain: long-poll loops feeding the Dispatch pool. Each received
//! message is validated, checked against the stale bound and the Delivery
//! cap, held invisible by a Heartbeat while the [`Responder`] answers, and
//! settled through the [`Outlet`].
//!
//! Retryable failures settle nothing and leave the message for visibility
//! expiry. A lost hold or a daemon cancel discards the attempt unsettled.

mod hold;
mod pool;
mod responder;
mod settle;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use redis::aio::ConnectionManager;
use serde_json::{Map, Value};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::claim_check::{
    CLAIM_CHECK_FETCH_TIMEOUT, CLAIM_CHECK_MAX_BODY_BYTES, ClaimCheckFetchError, ClaimCheckStore,
    SQS_INLINE_BYTES, claim_check_key,
};

use crate::context::{ContextKey, ContextLoader, ContextStore};
use crate::envelope::{Envelope, InferencePolicy, validate_envelope};
use crate::keys::Keys;
use crate::outlet::{
    CallbackBody, DEFAULT_OUTLET_SERVICE, DELIVERY_CAP_EXCEEDED, OutletError, OutletRegistry,
    STALE_ENVELOPE_DROPPED, StreamOpen,
};
use crate::sqs::{Received, SqsFabric};
use crate::usage::UsageLedger;

pub use crate::compaction::{Compacted, Compactor};
pub use hold::{Hold, HoldKnobs, HoldLoss, VisibilityError, VisibilityExtender};
pub use pool::DispatchPool;
pub use responder::{
    AttemptError, GenerationResponder, Reply, Responder, STUB_REPLY_TEXT, StubResponder,
};
pub use settle::{Disposition, TaskDoneVerdict, clear_stale_steering_marks, settle_marks};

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
    pub record_ttl_seconds: u64,
    pub context_idle_ttl_seconds: u64,
    pub error_backoff: Duration,
    pub shutdown_grace: Duration,
}

impl DrainKnobs {
    pub fn from_worker_knobs(
        concurrency: u64,
        hold_deadline_ms: u64,
        stale_envelope_ms: u64,
        record_ttl_seconds: u64,
        context_idle_ttl_seconds: u64,
        shutdown_grace_ms: u64,
    ) -> Self {
        Self {
            loops: DRAIN_LOOPS,
            concurrency: usize::try_from(concurrency).unwrap_or(usize::MAX),
            visibility_seconds: SQS_VISIBILITY_TIMEOUT_SECONDS,
            heartbeat_interval: SQS_HEARTBEAT_INTERVAL,
            hold_deadline: Duration::from_millis(hold_deadline_ms),
            receive_wait_seconds: SQS_RECEIVE_WAIT_SECONDS,
            stale_envelope_ms,
            record_ttl_seconds,
            context_idle_ttl_seconds,
            error_backoff: DRAIN_ERROR_BACKOFF,
            shutdown_grace: Duration::from_millis(shutdown_grace_ms),
        }
    }
}

/// Everything the drain talks to.
pub struct DrainParts<R> {
    pub context_loader: Arc<dyn ContextLoader>,
    pub context: ContextStore,
    pub redis: ConnectionManager,
    pub keys: Keys,
    pub fabric: SqsFabric,
    pub outlet_registry: Arc<OutletRegistry>,
    pub responder: R,
    /// Re-validating a queued envelope needs the same default the door used.
    pub default_route: InferencePolicy,
    /// Rehydrates over-bound envelopes and deletes their objects on a
    /// terminal settle. `None` disables the claim-check path: pointers are
    /// abandoned for redelivery, as if the bucket were mismatched.
    pub store: Option<ClaimCheckStore>,
    /// The billed-step ledger usage attaches to delivered outcomes. `None`
    /// settles without a `usage` field.
    pub usage: Option<UsageLedger>,
    /// Durable DynamoDB-backed usage/cost store. `None` skips durable writes.
    pub durable_usage: Option<crate::usage::DurableUsageStore>,
    /// Compacts the Agent context after over-cap delivered settles. `None`
    /// leaves the store to grow past the cap (compaction is T6's job).
    pub compactor: Option<Compactor>,
}

struct Shared<R> {
    redis: ConnectionManager,
    keys: Keys,
    fabric: SqsFabric,
    extender: Arc<SqsFabric>,
    outlet_registry: Arc<OutletRegistry>,
    responder: R,
    default_route: InferencePolicy,
    store: Option<ClaimCheckStore>,
    usage: Option<UsageLedger>,
    durable_usage: Option<crate::usage::DurableUsageStore>,
    compactor: Option<Compactor>,
    knobs: DrainKnobs,
    context_loader: Arc<dyn ContextLoader>,
    context: ContextStore,
    cancel: CancellationToken,
    /// Receipts with an attempt in flight, like the source
    /// `unsettledReceipts`: grace expiry releases every still-tracked
    /// receipt at visibility 0 for immediate redelivery.
    unsettled: Arc<Mutex<HashSet<String>>>,
}

impl<R> Shared<R> {
    async fn delete(&self, receipt: &str) {
        if let Err(error) = self.fabric.delete(receipt).await {
            log::warn!(error:% = format!("{error:#}"); "sqs delete failed — the message will be redelivered");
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
    unsettled: Arc<Mutex<HashSet<String>>>,
    fabric: SqsFabric,
}

pub fn start<R: Responder>(parts: DrainParts<R>, knobs: DrainKnobs) -> DrainHandle {
    let pool = DispatchPool::new(knobs.concurrency);
    let poll = CancellationToken::new();
    let cancel = CancellationToken::new();
    let grace = knobs.shutdown_grace;
    let loops_count = knobs.loops.max(1);
    let unsettled = Arc::new(Mutex::new(HashSet::new()));
    let shared = Arc::new(Shared {
        redis: parts.redis.clone(),
        keys: parts.keys.clone(),
        extender: Arc::new(parts.fabric.clone()),
        fabric: parts.fabric.clone(),
        outlet_registry: parts.outlet_registry,
        responder: parts.responder,
        default_route: parts.default_route,
        store: parts.store,
        usage: parts.usage,
        durable_usage: parts.durable_usage,
        compactor: parts.compactor,
        context_loader: parts.context_loader,
        context: parts.context,
        knobs,
        cancel: cancel.clone(),
        unsettled: Arc::clone(&unsettled),
    });
    log::info!(
        loops = loops_count,
        concurrency = pool.capacity(),
        visibility_seconds = shared.knobs.visibility_seconds;
        "drain started"
    );
    let loops = (0..loops_count)
        .map(|i| {
            tessera_core::log_context::spawn_with_context(tessera_core::log_context::with_fields(
                [("loop_index", i.to_string())],
                drain_loop(Arc::clone(&shared), pool.clone(), poll.clone()),
            ))
        })
        .collect();
    DrainHandle {
        poll,
        cancel,
        loops,
        pool,
        grace,
        unsettled,
        fabric: parts.fabric,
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
            log::info!("drain stopped");
            return true;
        }
        log::error!(
            "shutdown grace exceeded — cancelling unsettled attempts and releasing messages to SQS"
        );
        self.cancel.cancel();
        // Release every still-unsettled receipt at visibility 0 for
        // immediate redelivery, like the source grace-expiry path: settles
        // racing the drain fail into the same best-effort release.
        let receipts: Vec<String> = self.unsettled.lock().await.drain().collect();
        if !receipts.is_empty() {
            let _ = tokio::time::timeout(
                CANCEL_RELEASE_BUDGET,
                futures::future::join_all(
                    receipts
                        .iter()
                        .map(|receipt| self.fabric.extend(receipt, 0)),
                ),
            )
            .await;
        }
        let _ = tokio::time::timeout(CANCEL_RELEASE_BUDGET, self.pool.quiesce()).await;
        log::info!("drain stopped");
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
                log::warn!(error:% = format!("{error:#}"); "sqs drain receive pass failed — backing off");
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

fn envelope_log_fields(envelope: &Envelope, delivery: u32) -> Vec<(&'static str, String)> {
    let mut fields = vec![
        ("generation_id", envelope.generation_id().to_owned()),
        ("agent_id", envelope.agent_id().to_owned()),
        ("session_id", envelope.session_id().to_owned()),
        ("interface_id", envelope.interface_id().to_owned()),
        ("outlet_service", envelope.outlet_service().to_owned()),
        ("delivery", delivery.to_string()),
        ("delivery_attempt", delivery.to_string()),
    ];
    if envelope.outlet_service() == DEFAULT_OUTLET_SERVICE {
        fields.push((
            "outlet_id",
            envelope.outlet().outlet_id().unwrap_or("").to_owned(),
        ));
    }
    fields
}

fn stream_open_for(envelope: &Envelope) -> StreamOpen {
    // SseSink forwards `open.attempt_id` directly as `LiveSignal::Delta.generation_id`.
    // Keep `generation_id` here so SSE clients and workspace settlement watchers
    // correlate live delta/reasoning/tool frames with the owning generation.
    // `PlanReporter` still mints its own per-attempt UUID for plan events.
    StreamOpen {
        agent_id: envelope.agent_id().to_owned(),
        session_id: envelope.session_id().to_owned(),
        interface_id: envelope.interface_id().to_owned(),
        attempt_id: envelope.generation_id().to_owned(),
        target: envelope.outlet().to_target(),
        envelope_report_plan: envelope.report_plan(),
    }
}

async fn process<R: Responder>(shared: &Shared<R>, message: Received) {
    let delivery = message.receive_count.unwrap_or(1);
    let wire: Value = match serde_json::from_str(&message.body) {
        Ok(wire) => wire,
        Err(error) => {
            log::error!(error:%, delivery; "malformed envelope dropped");
            shared.delete(&message.receipt_handle).await;
            return;
        }
    };
    if wire.get("claimCheck").is_some() {
        log::debug!(
            delivery_attempt = delivery,
            path = "claim_check";
            "drain message received"
        );
        process_pointer(shared, &message, delivery, &wire).await;
        return;
    }
    let envelope = match validate_envelope(&wire, &shared.default_route) {
        Ok(envelope) => envelope,
        Err(detail) => {
            log::error!(detail:%, delivery; "malformed envelope dropped");
            shared.delete(&message.receipt_handle).await;
            return;
        }
    };
    tessera_core::log_context::with_fields(envelope_log_fields(&envelope, delivery), async {
        log::debug!(path = "inline", bytes = message.body.len(); "drain attempt started");
        attempt_inline(shared, &envelope, &message, delivery).await;
    })
    .await;
}

/// The S3 object a rehydrated envelope rode in on. A terminal settle deletes
/// it before the SQS delete; the cap settle keeps it with the pointer for
/// the DLQ audit copy.
struct Claim {
    store: ClaimCheckStore,
    key: String,
}

/// The validated queue pointer standing in for an uploaded envelope.
struct Pointer {
    bucket: String,
    key: String,
    generation_id: String,
    agent_id: String,
    interface_id: String,
    bytes: usize,
}

/// The pointer schema the inlet writes: `v` 1, all ids non-empty, and bytes
/// over the inline bound up to the claim-check cap. Strict, like the source:
/// unknown keys fail the pointer.
fn parse_pointer(wire: &Value) -> Option<Pointer> {
    let obj = wire.as_object()?;
    if obj.get("v")?.as_u64()? != 1 {
        return None;
    }
    if !obj.get("claimCheck")?.as_bool()? {
        return None;
    }
    for key in obj.keys() {
        if ![
            "v",
            "claimCheck",
            "bucket",
            "key",
            "generationId",
            "agentId",
            "interfaceId",
            "bytes",
        ]
        .contains(&key.as_str())
        {
            return None;
        }
    }
    let nonempty = |name: &str| -> Option<&str> {
        let value = obj.get(name)?.as_str()?;
        (!value.is_empty()).then_some(value)
    };
    let bytes = obj.get("bytes")?.as_u64()?;
    if bytes <= SQS_INLINE_BYTES as u64 || bytes > CLAIM_CHECK_MAX_BODY_BYTES as u64 {
        return None;
    }
    Some(Pointer {
        bucket: nonempty("bucket")?.to_owned(),
        key: nonempty("key")?.to_owned(),
        generation_id: nonempty("generationId")?.to_owned(),
        agent_id: nonempty("agentId")?.to_owned(),
        interface_id: nonempty("interfaceId")?.to_owned(),
        bytes: usize::try_from(bytes).ok()?,
    })
}

/// Rehydrates one pointer: the cheap checks settle without a hold, while the
/// S3 fetch and the generation share one heartbeat hold (started before the
/// fetch, released once after the attempt).
async fn process_pointer<R: Responder>(
    shared: &Shared<R>,
    message: &Received,
    delivery: u32,
    wire: &Value,
) {
    let receipt = message.receipt_handle.as_str();
    let Some(pointer) = parse_pointer(wire) else {
        log::error!(delivery; "invalid claim-check pointer — dropping");
        shared.delete(receipt).await;
        return;
    };
    let Some(store) = shared.store.clone() else {
        log::error!(
            generation_id = pointer.generation_id,
            delivery;
            "claim-check pointer received but no store is configured — abandoning for redelivery"
        );
        return;
    };
    if store.bucket() != pointer.bucket {
        log::error!(
            generation_id = pointer.generation_id,
            bucket = pointer.bucket,
            delivery;
            "claim-check bucket mismatch — abandoning for redelivery"
        );
        return;
    }
    if pointer.key != claim_check_key(&pointer.generation_id) {
        log::error!(
            generation_id = pointer.generation_id;
            "claim-check key mismatch — dropping"
        );
        shared.delete(receipt).await;
        return;
    }
    let claim = Claim {
        store,
        key: pointer.key.clone(),
    };
    let cancel = shared.cancel.child_token();
    let hold = start_hold(shared, receipt, &cancel).await;
    let started = Instant::now();
    let fetched = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        fetched = fetch_pointer(&claim.store, &pointer) => Some(fetched),
    };
    let bytes = match fetched {
        None => {
            // Daemon-cancelled while the S3 fetch rode the hold: release
            // at visibility 0 for immediate redelivery when the hold is
            // still intact, like the source finally path. A lost hold
            // already stopped beating, so there is nothing to release.
            if cancel.is_cancelled() && hold.loss().is_none() {
                let _ = shared.fabric.extend(receipt, 0).await;
            }
            hold.release().await;
            return;
        }
        Some(Ok(bytes)) => bytes,
        Some(Err(ClaimCheckFetchError::Oversize)) => {
            log::error!(
                generation_id = pointer.generation_id;
                "oversize claim-check object — dropping"
            );
            delete_claim(&claim, &pointer.generation_id).await;
            shared.delete(receipt).await;
            hold.release().await;
            return;
        }
        Some(Err(ClaimCheckFetchError::Transient(error))) => {
            if cancel.is_cancelled() {
                hold.release().await;
                return;
            }
            if delivery > DELIVERY_CAP {
                log::error!(
                    generation_id = pointer.generation_id,
                    error:%;
                    "claim-check fetch failed past the delivery cap — marking poison"
                );
                mark_poison(shared, &pointer.generation_id).await;
            } else {
                log::warn!(
                    generation_id = pointer.generation_id,
                    error:%;
                    "claim-check fetch failed — abandoning for redelivery"
                );
            }
            hold.release().await;
            return;
        }
    };
    if cancel.is_cancelled() {
        hold.release().await;
        return;
    }
    let Some(envelope) = hydrate(shared, &bytes, &pointer) else {
        delete_claim(&claim, &pointer.generation_id).await;
        shared.delete(receipt).await;
        hold.release().await;
        return;
    };
    tessera_core::log_context::with_fields(envelope_log_fields(&envelope, delivery), async {
        log::debug!(path = "claim_check", bytes = bytes.len(); "drain attempt started");
        attempt_claimed(ClaimedAttempt {
            shared,
            envelope: &envelope,
            message,
            delivery,
            hold,
            cancel,
            claim,
            started,
        })
        .await;
    })
    .await;
}

/// One S3 fetch under the fetch timeout; the timeout counts as transient.
async fn fetch_pointer(
    store: &ClaimCheckStore,
    pointer: &Pointer,
) -> Result<Vec<u8>, ClaimCheckFetchError> {
    match tokio::time::timeout(
        CLAIM_CHECK_FETCH_TIMEOUT,
        store.get(&pointer.key, CLAIM_CHECK_MAX_BODY_BYTES),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(ClaimCheckFetchError::Transient(
            "claim-check fetch timed out".into(),
        )),
    }
}

/// Validates the fetched bytes against the pointer and parses the envelope.
/// `None` deletes the object and the message: oversize, corrupt, or a
/// mismatched identity.
fn hydrate<R>(shared: &Shared<R>, bytes: &[u8], pointer: &Pointer) -> Option<Envelope> {
    if bytes.len() != pointer.bytes || bytes.len() > CLAIM_CHECK_MAX_BODY_BYTES {
        log::error!(
            generation_id = pointer.generation_id;
            "claim-check byte mismatch — dropping"
        );
        return None;
    }
    let wire: Value = match serde_json::from_slice(bytes) {
        Ok(wire) => wire,
        Err(error) => {
            log::error!(
                generation_id = pointer.generation_id,
                error:%;
                "corrupt claim-check object — dropping"
            );
            return None;
        }
    };
    let envelope = match validate_envelope(&wire, &shared.default_route) {
        Ok(envelope) => envelope,
        Err(detail) => {
            log::error!(
                generation_id = pointer.generation_id,
                detail:%;
                "corrupt claim-check object — dropping"
            );
            return None;
        }
    };
    if envelope.generation_id() != pointer.generation_id
        || envelope.agent_id() != pointer.agent_id
        || envelope.interface_id() != pointer.interface_id
    {
        log::error!(
            generation_id = pointer.generation_id;
            "claim-check identity mismatch — dropping"
        );
        return None;
    }
    Some(envelope)
}

/// A fetch that kept failing past the delivery cap: no outlet post, no SQS
/// delete — only the record's settled status and failed verdict, leaving the
/// pointer for the DLQ. A marks failure leaves the message for redelivery.
async fn mark_poison<R>(shared: &Shared<R>, generation_id: &str) {
    let mut con = shared.redis.clone();
    let record = shared.keys.generation_record(generation_id);
    let result: redis::RedisResult<()> = redis::pipe()
        .atomic()
        .cmd("HSET")
        .arg(&record)
        .arg(crate::record::GENERATION_RECORD_STATUS_FIELD)
        .arg(crate::record::GENERATION_RECORD_SETTLED_STATUS)
        .arg(crate::record::GENERATION_RECORD_VERDICT_FIELD)
        .arg(TaskDoneVerdict::Failed.as_str())
        .arg(crate::record::GENERATION_RECORD_SETTLED_AT_FIELD)
        .arg(crate::record::now_ms())
        .ignore()
        .cmd("EXPIRE")
        .arg(&record)
        .arg(shared.knobs.record_ttl_seconds)
        .ignore()
        .query_async(&mut con)
        .await;
    if let Err(error) = result {
        log::error!(
            error:%,
            generation_id;
            "poison marks MULTI failed — message left for redelivery"
        );
    }
}

/// Best-effort S3 delete after a settle or a poisoned object: a failure
/// WARNs and the bucket lifecycle reaps the leftover.
async fn delete_claim(claim: &Claim, generation_id: &str) {
    if let Err(error) = claim.store.delete(&claim.key).await {
        log::warn!(
            error:% = format!("{error:#}"),
            key = claim.key.as_str(),
            generation_id;
            "claim-check S3 delete failed"
        );
    }
}

async fn settle_without_generation<R: Responder>(
    shared: &Shared<R>,
    envelope: &Envelope,
    body: CallbackBody,
    receipt: &str,
    disposition: Disposition,
    claim: Option<&Claim>,
    cancel: CancellationToken,
) {
    match shared
        .outlet_registry
        .open_stream(stream_open_for(envelope), cancel)
        .await
    {
        Ok(stream) => {
            settle::settle(
                shared,
                settle::SettleContext {
                    envelope,
                    receipt,
                    disposition,
                    claim,
                    parent: None,
                },
                stream,
                body,
            )
            .await;
        }
        Err(OutletError::UnknownService { service }) => {
            // Stale drops and cap-exceeded receives settle poison rather than abandoning for another 8 deliveries.
            log::warn!(
                outlet_service = service,
                disposition:?;
                "unknown outlet service during non-generation settle — marking poison"
            );
            settle::mark_poison_and_cleanup(shared, envelope, receipt, disposition, claim).await;
        }
        Err(OutletError::Permanent { code, reason }) => {
            log::warn!(
                error_code = code,
                reason:%,
                disposition:?;
                "permanent outlet failure during non-generation settle — marking poison"
            );
            settle::mark_poison_and_cleanup(shared, envelope, receipt, disposition, claim).await;
        }
        Err(err) => {
            log::warn!(
                error:% = err,
                disposition:?;
                "transient outlet failure during non-generation settle — leaving SQS for redelivery"
            );
        }
    }
}

async fn attempt_inline<R: Responder>(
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
        log::warn!(bound:?; "stale envelope dropped");
        let body = failed_body(envelope, STALE_ENVELOPE_DROPPED);
        settle_without_generation(
            shared,
            envelope,
            body,
            receipt,
            Disposition::Delete,
            None,
            shared.cancel.child_token(),
        )
        .await;
        return;
    }
    if delivery > DELIVERY_CAP {
        log::warn!(
            cap = DELIVERY_CAP;
            "message past the delivery cap — settled without generating; the queue-side redrive owns the DLQ audit copy"
        );
        let body = failed_body(envelope, DELIVERY_CAP_EXCEEDED);
        settle_without_generation(
            shared,
            envelope,
            body,
            receipt,
            Disposition::KeepForRedrive,
            None,
            shared.cancel.child_token(),
        )
        .await;
        return;
    }
    // A first delivery keeps steering that arrived before it; a redelivery
    // drops what the failed attempt left unread.
    if delivery > 1 && clear_stale_steering(shared, envelope).await.is_err() {
        return;
    }

    let cancel = shared.cancel.child_token();
    let hold = start_hold(shared, receipt, &cancel).await;
    let started = Instant::now();
    run_generation(shared, envelope, message, hold, cancel, None, started).await;
}

/// The claimed-envelope half's inputs, bundled so `attempt_claimed` stays
/// under the argument limit.
struct ClaimedAttempt<'a, R> {
    shared: &'a Shared<R>,
    envelope: &'a Envelope,
    message: &'a Received,
    delivery: u32,
    hold: Hold,
    cancel: CancellationToken,
    claim: Claim,
    started: Instant,
}
/// The claimed-envelope half of an attempt: the hold already covers the S3
/// fetch, and the checks, generation, and settle run under it.
async fn attempt_claimed<R: Responder>(params: ClaimedAttempt<'_, R>) {
    let ClaimedAttempt {
        shared,
        envelope,
        message,
        delivery,
        hold,
        cancel,
        claim,
        started,
    } = params;
    let receipt = message.receipt_handle.as_str();
    if let Some(bound) = stale_bound(
        envelope.queued_at(),
        message.sent_timestamp_ms,
        shared.knobs.stale_envelope_ms,
        Utc::now().timestamp_millis(),
    ) {
        log::warn!(bound:?; "stale envelope dropped");
        let body = failed_body(envelope, STALE_ENVELOPE_DROPPED);
        settle_without_generation(
            shared,
            envelope,
            body,
            receipt,
            Disposition::Delete,
            Some(&claim),
            cancel,
        )
        .await;
        hold.release().await;
        return;
    }
    if delivery > DELIVERY_CAP {
        log::warn!(
            cap = DELIVERY_CAP;
            "message past the delivery cap — settled without generating; the queue-side redrive owns the DLQ audit copy"
        );
        let body = failed_body(envelope, DELIVERY_CAP_EXCEEDED);
        settle_without_generation(
            shared,
            envelope,
            body,
            receipt,
            Disposition::KeepForRedrive,
            Some(&claim),
            cancel,
        )
        .await;
        hold.release().await;
        return;
    }
    // A first delivery keeps steering that arrived before it; a redelivery
    // drops what the failed attempt left unread.
    if delivery > 1 && clear_stale_steering(shared, envelope).await.is_err() {
        hold.release().await;
        return;
    }
    run_generation(
        shared,
        envelope,
        message,
        hold,
        cancel,
        Some(claim),
        started,
    )
    .await;
}

/// Drops what a failed attempt left unread on a redelivery, keeping
/// first-delivery steering that arrived before the push. `Err` abandons the
/// message for redelivery.
async fn clear_stale_steering<R>(shared: &Shared<R>, envelope: &Envelope) -> Result<(), ()> {
    let cleared: redis::RedisResult<(Vec<Option<String>>, i64)> =
        settle::clear_stale_steering_marks(&shared.keys, envelope.generation_id())
            .query_async(&mut shared.redis.clone())
            .await;
    match cleared {
        Ok((json, _)) => {
            let dropped = crate::record::cleared_steering_count(json);
            if dropped > 0 {
                log::warn!(dropped; "redelivery dropped stale steering entries");
            }
            Ok(())
        }
        Err(error) => {
            log::warn!(error:%; "steering clear at claim failed — abandoning for redelivery");
            Err(())
        }
    }
}

/// Starts the heartbeat hold that keeps one message invisible across
/// hydration and generation. Losing it cancels `on_lost`.
async fn start_hold<R>(shared: &Shared<R>, receipt: &str, on_lost: &CancellationToken) -> Hold {
    shared.unsettled.lock().await.insert(receipt.to_owned());
    let mut hold = Hold::start(
        Arc::clone(&shared.extender),
        receipt.to_owned(),
        HoldKnobs {
            interval: shared.knobs.heartbeat_interval,
            visibility_seconds: shared.knobs.visibility_seconds,
            deadline: shared.knobs.hold_deadline,
        },
        on_lost.clone(),
    );
    hold.unsettle = Some((Arc::clone(&shared.unsettled), receipt.to_owned()));
    hold
}

enum RedeliveryState {
    AlreadySettled,
    ResumePostFinish(CallbackBody),
    Fresh,
    Unavailable,
}

async fn read_redelivery_state<R>(shared: &Shared<R>, generation_id: &str) -> RedeliveryState {
    let record = shared.keys.generation_record(generation_id);
    let mut con = shared.redis.clone();
    let res: redis::RedisResult<(Option<String>, Option<String>)> = redis::cmd("HMGET")
        .arg(&record)
        .arg(crate::record::GENERATION_RECORD_STATUS_FIELD)
        .arg(crate::record::GENERATION_RECORD_TERMINAL_BODY_FIELD)
        .query_async(&mut con)
        .await;
    match res {
        Ok((Some(status), _)) if status == crate::record::GENERATION_RECORD_SETTLED_STATUS => {
            RedeliveryState::AlreadySettled
        }
        Ok((_, Some(raw))) if !raw.is_empty() => match serde_json::from_str::<CallbackBody>(&raw) {
            Ok(body) => RedeliveryState::ResumePostFinish(body),
            Err(error) => {
                log::warn!(error:%, generation_id; "corrupt terminalBodyJson in generation record — ignoring");
                RedeliveryState::Fresh
            }
        },
        Ok(_) => RedeliveryState::Fresh,
        Err(error) => {
            log::warn!(error:%, generation_id; "redelivery status check failed — abandoning for redelivery");
            RedeliveryState::Unavailable
        }
    }
}

/// Checks redelivery short-circuit, opens the outlet stream, hydrates context
/// via `ContextLoader`, generates under the hold, settles, then releases the
/// hold exactly once.
async fn run_generation<R: Responder>(
    shared: &Shared<R>,
    envelope: &Envelope,
    message: &Received,
    hold: Hold,
    cancel: CancellationToken,
    claim: Option<Claim>,
    started: Instant,
) {
    let receipt = message.receipt_handle.as_str();
    match read_redelivery_state(shared, envelope.generation_id()).await {
        RedeliveryState::AlreadySettled => {
            log::info!("redelivery short-circuit: generation already settled — cleaning up SQS/S3");
            if let Some(claim) = &claim {
                delete_claim(claim, envelope.generation_id()).await;
            }
            shared.delete(receipt).await;
            release_tail(shared, receipt, hold).await;
            return;
        }
        RedeliveryState::ResumePostFinish(canonical) => {
            log::info!(
                outcome:? = canonical.outcome;
                "redelivery short-circuit: resuming post-finish settlement from terminalBodyJson"
            );
            settle::resume_post_finish_settle(
                shared,
                settle::SettleContext {
                    envelope,
                    receipt,
                    disposition: Disposition::Delete,
                    claim: claim.as_ref(),
                    parent: None,
                },
                canonical,
            )
            .await;
            release_tail(shared, receipt, hold).await;
            return;
        }
        RedeliveryState::Unavailable => {
            release_tail(shared, receipt, hold).await;
            return;
        }
        RedeliveryState::Fresh => {}
    }

    let stream = match shared
        .outlet_registry
        .open_stream(stream_open_for(envelope), cancel.clone())
        .await
    {
        Ok(stream) => stream,
        Err(OutletError::UnknownService { service }) => {
            log::warn!(
                outlet_service = service;
                "unknown outlet service — abandoning SQS message for rolling-deploy redelivery"
            );
            release_tail(shared, receipt, hold).await;
            return;
        }
        Err(OutletError::Permanent { code, reason }) => {
            log::warn!(
                error_code = code,
                reason:%;
                "permanent outlet open failure — marking poison and deleting SQS message"
            );
            settle::mark_poison_and_cleanup(
                shared,
                envelope,
                receipt,
                Disposition::Delete,
                claim.as_ref(),
            )
            .await;
            release_tail(shared, receipt, hold).await;
            return;
        }
        Err(err) => {
            log::warn!(
                error:% = err;
                "outlet open failed — abandoning SQS message for redelivery"
            );
            release_tail(shared, receipt, hold).await;
            return;
        }
    };

    let key = ContextKey::new(envelope.agent_id(), envelope.session_id());
    let loaded_context = if envelope.is_system_task() {
        crate::context::LoadedContext::empty(key)
    } else {
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                stream.abort().await;
                release_tail(shared, receipt, hold).await;
                return;
            }
            res = shared.context_loader.load(&key) => match res {
                Ok(loaded) => loaded,
                Err(error) => {
                    log::warn!(
                        error:%,
                        session_id = key.session_id;
                        "post-SQS context load failed — aborting outlet stream and abandoning SQS message"
                    );
                    stream.abort().await;
                    release_tail(shared, receipt, hold).await;
                    return;
                }
            },
        }
    };

    let emitter = stream.emitter();
    let answer = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        answer = shared.responder.respond(envelope, loaded_context, emitter, message.receive_count, cancel.clone()) => Some(answer),
    };
    let generation_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    match answer {
        _ if cancel.is_cancelled() => {
            stream.abort().await;
            log::warn!(
                loss:? = hold.loss(),
                generation_ms;
                "aborted attempt will not settle — no outcome post, no settled-mark, no delete"
            );
        }
        None => {
            stream.abort().await;
        }
        Some(Ok(reply)) => {
            let reply_bytes = reply.reply_text.len();
            log::info!(generation_ms, outcome = "delivered"; "reply generated");
            log::debug!(
                reply_bytes,
                has_claim = claim.is_some();
                "attempt entering settle"
            );
            let parent = reply.span_context.clone();
            let body = delivered_with_usage(shared, envelope, reply).await;
            settle::settle(
                shared,
                settle::SettleContext {
                    envelope,
                    receipt,
                    disposition: Disposition::Delete,
                    claim: claim.as_ref(),
                    parent: parent.as_ref(),
                },
                stream,
                body,
            )
            .await;
        }
        Some(Err(AttemptError::Permanent {
            message: error,
            span_context,
        })) => {
            log::warn!(error:%, generation_ms; "deterministic agent failure");
            let body = failed_body(envelope, &error);
            settle::settle(
                shared,
                settle::SettleContext {
                    envelope,
                    receipt,
                    disposition: Disposition::Delete,
                    claim: claim.as_ref(),
                    parent: span_context.as_ref(),
                },
                stream,
                body,
            )
            .await;
        }
        Some(Err(AttemptError::Retryable(error))) => {
            stream.abort().await;
            log::warn!(
                error:%,
                generation_ms;
                "generation attempt failed — message left for its visibility to expire"
            );
        }
    }
    release_tail(shared, receipt, hold).await;
}

/// Stops the hold's beats and waits for an in-flight beat to land, so no
/// extension can race the next visibility change. A daemon-cancelled attempt
/// whose hold is intact releases its message at once for redelivery.
async fn release_tail<R>(shared: &Shared<R>, receipt: &str, hold: Hold) {
    let lost = hold.loss();
    hold.release().await;
    if shared.cancel.is_cancelled()
        && lost.is_none()
        && let Err(error) = shared.fabric.extend(receipt, 0).await
    {
        log::warn!(error:%; "releasing a cancelled attempt's message failed; it reappears at visibility expiry");
    }
}

/// The delivered body with the settled usage total merged first, so the wire
/// order matches the source (`usage` right after `replyText`). The ledger
/// wins over a responder-provided field; without a total the responder's
/// fields ride alone, and without a ledger the body carries no `usage`.
async fn delivered_with_usage<R>(
    shared: &Shared<R>,
    envelope: &Envelope,
    reply: Reply,
) -> CallbackBody {
    let mut extra = Map::new();
    let total = match &shared.usage {
        Some(ledger) => ledger.read_total(envelope.generation_id()).await,
        None => None,
    };
    if reply.extra.get("usage").is_none()
        && let Some(total) = total
    {
        extra.insert(
            "usage".to_owned(),
            serde_json::to_value(total).expect("a usage total serializes"),
        );
    }
    for (key, value) in reply.extra {
        if !extra.contains_key(&key) {
            extra.insert(key, value);
        }
    }
    CallbackBody::delivered(envelope, reply.reply_text, extra)
}

fn failed_body(envelope: &Envelope, error: &str) -> CallbackBody {
    let mut body = CallbackBody::failed(envelope, error);
    if envelope.system_task() == Some(tessera_core::types::SystemTask::GenerateAgentPrompt) {
        body.extra.insert(
            "systemTask".into(),
            Value::String(
                tessera_core::types::SystemTask::GenerateAgentPrompt
                    .as_str()
                    .to_owned(),
            ),
        );
        if let Some(bot_id) = envelope.bot_id() {
            body.extra
                .insert("botId".into(), Value::String(bot_id.to_owned()));
        }
    }
    body
}
