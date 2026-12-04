//! Settlement of one received message, in this order:
//!
//! 1. The record's `settling` status, before the outlet ladder: a redelivery
//!    that lands while the outlet, the context append, or the marks MULTI is
//!    still running loses its register to the task guards instead of
//!    reviving the entry.
//! 2. Outlet POST. An exhausted outlet logs "reply lost" and the settle goes
//!    on: a duplicate generation is worse than a lost reply.
//! 3. The context append, for delivered outcomes only: the human text plus
//!    the AI reply, atomically, with a refreshed idle TTL. A failed append
//!    leaves the message for redelivery; failed, stale, and cap-exceeded
//!    settles skip this step and never touch the store.
//! 4. The marks `MULTI`: settled status, steering clear, task retirement,
//!    and the record TTL refresh, atomically.
//! 5. SQS `DeleteMessage`, last, so a crash mid-settle redelivers to an
//!    idempotent receiver instead of losing the outcome. Delivery-cap
//!    settles skip it so the queue-side redrive moves the message to the DLQ.
//! 6. Compaction, for delivered outcomes only: when the store grew past the
//!    cap, one inference folds the dropped prefix into a fresh summary and
//!    the rewrite trims the messages back under the cap.
//!    Between the outlet POST and the marks MULTI, the settle also mints one
//!    postprocess job when `POSTPROCESS_QUEUE_URL` is set: best-effort, never
//!    gating the settle, skipped entirely when unset.

use super::Claim;
use crate::envelope::Envelope;
use crate::keys::Keys;
use crate::outlet::{CallbackBody, Outcome};
use crate::record::{
    GENERATION_RECORD_SETTLED_AT_FIELD, GENERATION_RECORD_SETTLED_STATUS,
    GENERATION_RECORD_STATUS_FIELD, GENERATION_RECORD_STEERING_COUNT_FIELD,
    GENERATION_RECORD_STEERING_JSON_FIELD, GENERATION_RECORD_VERDICT_FIELD,
};

use super::Shared;
use super::responder::Responder;

/// The task-done verdict written to the record's `verdict` field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskDoneVerdict {
    Accomplished,
    Expired,
    Failed,
}

impl TaskDoneVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accomplished => "accomplished",
            Self::Expired => "expired",
            Self::Failed => "failed",
        }
    }

    pub fn of(body: &CallbackBody) -> Self {
        match (body.outcome, body.error.as_deref()) {
            (Outcome::Delivered, _) => Self::Accomplished,
            (_, Some(crate::outlet::STALE_ENVELOPE_DROPPED)) => Self::Expired,
            _ => Self::Failed,
        }
    }
}

/// Whether the settle ends with an SQS delete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Delete,
    /// Leave the message for the queue-side redrive (the DLQ audit copy).
    KeepForRedrive,
}

/// Writes the record's settle status, clears its pending steering, and
/// retires task state atomically. The drained count comes from the cleared
/// array's length. The record expiry rides the same MULTI: an `HSET` on a
/// missing key creates it TTL-less, and the settle paths below can be the
/// record's first write (a stale drop with no steers or usage), so the TTL
/// refreshes here rather than trusting an earlier write.
pub fn settle_marks(
    keys: &Keys,
    envelope: &Envelope,
    verdict: TaskDoneVerdict,
    record_ttl_seconds: u64,
    now_ms: u64,
) -> redis::Pipeline {
    let message_id = envelope.message_id();
    let agent_id = envelope.agent_id();
    let record = keys.generation_record(message_id);
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("HMGET")
        .arg(&record)
        .arg(GENERATION_RECORD_STEERING_JSON_FIELD)
        .cmd("HSET")
        .arg(&record)
        .arg(GENERATION_RECORD_STATUS_FIELD)
        .arg(GENERATION_RECORD_SETTLED_STATUS)
        .arg(GENERATION_RECORD_VERDICT_FIELD)
        .arg(verdict.as_str())
        .arg(GENERATION_RECORD_SETTLED_AT_FIELD)
        .arg(now_ms)
        .cmd("HDEL")
        .arg(&record)
        .arg(GENERATION_RECORD_STEERING_COUNT_FIELD)
        .arg(GENERATION_RECORD_STEERING_JSON_FIELD)
        .cmd("SREM")
        .arg(keys.task_index(agent_id))
        .arg(message_id)
        .ignore()
        .cmd("DEL")
        .arg(keys.task_entry(agent_id, message_id))
        .ignore()
        .cmd("EXPIRE")
        .arg(&record)
        .arg(record_ttl_seconds)
        .ignore();
    pipe
}

/// The redelivery clear: what a failed attempt left unread, read back
/// before the HDEL so the dropped total counts entries, not fields.
/// `settle_marks` folds the same read into the settle MULTI; this one runs
/// alone because the redelivery never settles here.
pub fn clear_stale_steering_marks(keys: &crate::keys::Keys, message_id: &str) -> redis::Pipeline {
    let record = keys.generation_record(message_id);
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("HMGET")
        .arg(&record)
        .arg(crate::record::GENERATION_RECORD_STEERING_JSON_FIELD)
        .cmd("HDEL")
        .arg(&record)
        .arg(crate::record::GENERATION_RECORD_STEERING_COUNT_FIELD)
        .arg(crate::record::GENERATION_RECORD_STEERING_JSON_FIELD);
    pipe
}

pub(super) async fn settle<R: Responder>(
    shared: &Shared<R>,
    envelope: &Envelope,
    body: CallbackBody,
    receipt: &str,
    disposition: Disposition,
    claim: Option<&Claim>,
    parent: Option<&opentelemetry::trace::SpanContext>,
) {
    // The list-versus-settle race closes here: from this write until the
    // settle MULTI below confirms, the registry refuses late task writes
    // and the live list skips this push. The write carries the record TTL
    // in the same MULTI — a first-delivery settle can create the record
    // here, and a crash between two separate writes would strand it without
    // expiry. A write failure leaves the message for redelivery.
    let record = shared.keys.generation_record(envelope.message_id());
    let mut settling = redis::pipe();
    settling
        .atomic()
        .cmd("HSET")
        .arg(&record)
        .arg(crate::record::GENERATION_RECORD_STATUS_FIELD)
        .arg(crate::record::GENERATION_RECORD_SETTLING_STATUS)
        .ignore()
        .cmd("EXPIRE")
        .arg(&record)
        .arg(shared.knobs.record_ttl_seconds)
        .ignore();
    if let Err(error) = settling.query_async::<()>(&mut shared.redis.clone()).await {
        tracing::error!(%error, "settling MULTI failed — message left for redelivery");
        return;
    }
    if let Err(error) = shared
        .outlet
        .post(&body, envelope.reply_to().as_ref())
        .await
    {
        tracing::error!(outcome = ?body.outcome, %error, "outlet exhausted — reply lost");
    }
    // Only settled delivered pairs reach the store: the human text plus the
    // AI reply, appended before the marks MULTI so a failed append leaves the
    // message for redelivery instead of settling a history gap. Failed,
    // stale, and cap-exceeded settles never touch the store.
    if let Err(error) = crate::context::append_settled_pair(&shared.context, envelope, &body).await
    {
        tracing::error!(%error, "context append failed — message left for redelivery");
        return;
    }
    // The postprocess feed: one job per settled attempt for the queued
    // consumer, between the outcome POST and the settle ack. Best-effort
    // like the trace export — any failure logs and the settle goes on, and
    // an unset queue URL skips the mint entirely.
    if let Some(publisher) = &shared.postprocess {
        publisher.publish(envelope, &body).await;
    }
    let verdict = TaskDoneVerdict::of(&body);
    let marks = settle_marks(
        &shared.keys,
        envelope,
        verdict,
        shared.knobs.record_ttl_seconds,
        crate::record::now_ms(),
    );
    let mut con = shared.redis.clone();
    // SREM, DEL, and EXPIRE run `.ignore()`d, so only the HMGET array and
    // the HSET/HDEL counts come back.
    match marks
        .query_async::<(Vec<Option<String>>, i64, i64)>(&mut con)
        .await
    {
        Ok((json, ..)) => {
            let dropped = crate::record::cleared_steering_count(json);
            if dropped > 0 {
                tracing::warn!(dropped, "settle dropped steering entries");
            }
        }
        Err(error) => {
            tracing::error!(%error, "settled marks MULTI failed — message left for redelivery");
            return;
        }
    }
    if disposition == Disposition::Delete {
        // The object goes before the SQS delete; the cap settle keeps both
        // with the pointer for the DLQ audit copy.
        if let Some(claim) = claim {
            super::delete_claim(claim, envelope.message_id()).await;
        }
        shared.delete(receipt).await;
    }
    // Compaction runs after the settle completed: the outcome is already
    // durable, so a compaction failure only logs and the next over-cap
    // settle retries. Only delivered outcomes can push the store over the
    // cap; everything else skips inside the compactor.
    if let Some(compactor) = &shared.compactor {
        match compactor.compact_settled(envelope, &body, parent).await {
            Ok(crate::compaction::Compacted::Compacted { kept }) => {
                tracing::info!(kept, "compacted Agent context after settle");
            }
            Ok(crate::compaction::Compacted::Skipped) => {}
            Err(error) => {
                tracing::warn!(%error, "compaction failed — store left for the next settle");
            }
        }
    }
    tracing::info!(outcome = ?body.outcome, verdict = verdict.as_str(), ?disposition, "settled");
}
