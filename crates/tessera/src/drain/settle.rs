//! Settlement of one received message, in this order:
//!
//! 1. Outlet POST. An exhausted outlet logs "reply lost" and the settle goes
//!    on: a duplicate generation is worse than a lost reply.
//! 2. The context append, for delivered outcomes only: the human text plus
//!    the AI reply, atomically, with a refreshed idle TTL. A failed append
//!    leaves the message for redelivery; failed, stale, and cap-exceeded
//!    settles skip this step and never touch the store.
//! 3. The marks `MULTI`: settled-mark, steering delete, task retirement, and
//!    the done tombstone, atomically.
//! 4. SQS `DeleteMessage`, last, so a crash mid-settle redelivers to an
//!    idempotent receiver instead of losing the outcome. Delivery-cap
//!    settles skip it so the queue-side redrive moves the message to the DLQ.
//! 5. Compaction, for delivered outcomes only: when the store grew past the
//!    cap, one inference folds the dropped prefix into a fresh summary and
//!    the rewrite trims the messages back under the cap.

use super::Claim;
use crate::envelope::Envelope;
use crate::keys::Keys;
use crate::outlet::{CallbackBody, Outcome};

use super::Shared;
use super::responder::Responder;

/// The task-done tombstone written with the settled-mark.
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

/// The marks `MULTI`. The steering `DEL` is the only reply kept: how many
/// unread steering entries the settle dropped (Redis drops empty sets, so
/// any positive count means entries existed).
pub fn settle_marks(
    keys: &Keys,
    envelope: &Envelope,
    verdict: TaskDoneVerdict,
    settled_ttl_seconds: u64,
) -> redis::Pipeline {
    let message_id = envelope.message_id();
    let agent_id = envelope.agent_id();
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("SET")
        .arg(keys.settled(message_id))
        .arg("1")
        .arg("EX")
        .arg(settled_ttl_seconds)
        .ignore()
        .cmd("DEL")
        .arg(keys.steering(message_id))
        .cmd("SREM")
        .arg(keys.task_index(agent_id))
        .arg(message_id)
        .ignore()
        .cmd("DEL")
        .arg(keys.task_entry(agent_id, message_id))
        .ignore()
        .cmd("DEL")
        .arg(keys.task_settling(message_id))
        .ignore()
        .cmd("SET")
        .arg(keys.task_done(message_id))
        .arg(verdict.as_str())
        .arg("EX")
        .arg(settled_ttl_seconds)
        .ignore();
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
    // The settling flag goes before the outlet ladder: a redelivery that
    // lands while the outlet, the context append, or the marks MULTI is
    // still running loses its register to the task guards instead of
    // reviving the entry. The marks MULTI below deletes the flag.
    crate::task::mark_task_settling(
        &mut shared.redis.clone(),
        &shared.keys,
        envelope.message_id(),
    )
    .await;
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
    let verdict = TaskDoneVerdict::of(&body);
    let marks = settle_marks(
        &shared.keys,
        envelope,
        verdict,
        shared.knobs.settled_ttl_seconds,
    );
    let mut con = shared.redis.clone();
    match marks.query_async::<(i64,)>(&mut con).await {
        Ok((dropped,)) => {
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
