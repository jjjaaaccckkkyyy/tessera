//! The inlet behind the door. [`SqsInlet`] is the production one: a Redis
//! seen-mark makes a push idempotent per generationId, the queue depth bounds
//! the backlog, and oversize envelopes ride an S3 claim-check.

use std::future::Future;

use redis::aio::ConnectionManager;
use tokio_util::sync::CancellationToken;

use crate::config::IntakeConfig;
use tessera_core::keys::Keys;
use tessera_queue::claim_check::{
    ClaimCheckPointer, ClaimCheckStore, SQS_INLINE_BYTES, claim_check_key,
};
use tessera_queue::sqs::SqsFabric;

/// How long a push may hold the seen key before another push may take over.
pub const CLAIM_LEASE_SECONDS: u64 = 60;
const SEEN_COMMITTED: &str = "1";
const CLAIM_PREFIX: &str = "claim:";

/// A validated envelope ready to queue; `envelope_json` is the normalized bytes.
#[derive(Clone, Debug)]
pub struct Push {
    pub generation_id: String,
    pub agent_id: String,
    pub interface_id: String,
    pub envelope_json: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InletOutcome {
    /// Queued. `promote_failed` means the seen-mark still holds the claim, so
    /// a retry inside the lease answers inflight instead of duplicate.
    Accepted {
        promote_failed: bool,
    },
    /// Already queued under this generationId.
    Duplicate,
    /// Another push of this generationId holds the claim.
    Inflight,
    Saturated {
        depth: u64,
    },
    /// Over the SQS inline bound with no claim-check store.
    Oversize,
    /// Redis, SQS, or S3 failed; nothing is queued. `rollback_failed_key`
    /// names a claim-check object whose delete failed, so it is orphaned.
    Unreachable {
        rollback_failed_key: Option<String>,
    },
}

pub trait Inlet: Send + Sync + 'static {
    fn claim_check_enabled(&self) -> bool;
    fn push(&self, push: Push) -> impl Future<Output = InletOutcome> + Send;
}

#[derive(Clone, Copy, Debug)]
pub struct InletKnobs {
    pub seen_ttl_seconds: u64,
    pub max_backlog: u64,
}

impl From<&IntakeConfig> for InletKnobs {
    fn from(config: &IntakeConfig) -> Self {
        Self {
            seen_ttl_seconds: config.seen_ttl_seconds,
            max_backlog: config.max_backlog,
        }
    }
}

pub struct SqsInlet {
    redis: ConnectionManager,
    client: redis::Client,
    keys: Keys,
    fabric: SqsFabric,
    store: Option<ClaimCheckStore>,
    knobs: InletKnobs,
    cancel: CancellationToken,
}

/// Deletes `key` only while it still holds `token`, so a push whose lease
/// expired never removes a newer owner's claim: WATCH the mark, re-read
/// it, and DEL inside the watched MULTI only while the value is still this
/// attempt's token.
pub async fn release_claim(
    client: &redis::Client,
    key: &str,
    token: &str,
) -> redis::RedisResult<()> {
    let mut con = client.get_multiplexed_async_connection().await?;
    let _: () = redis::cmd("WATCH").arg(key).query_async(&mut con).await?;
    let current: Option<String> = redis::cmd("GET").arg(key).query_async(&mut con).await?;
    if current.as_deref() != Some(token) {
        let _: () = redis::cmd("UNWATCH").query_async(&mut con).await?;
        return Ok(());
    }
    let mut pipe = redis::pipe();
    pipe.atomic().cmd("DEL").arg(key);
    let executed: Option<Vec<i64>> = pipe.query_async(&mut con).await?;
    if executed.is_none() {
        log::warn!(key:%; "claim release lost its race — the lease expires on its own");
    }
    Ok(())
}

fn lost_claim_verdict(current: Option<&str>) -> InletOutcome {
    match current {
        Some(SEEN_COMMITTED) => InletOutcome::Duplicate,
        _ => InletOutcome::Inflight,
    }
}

impl SqsInlet {
    pub fn new(
        redis: ConnectionManager,
        client: redis::Client,
        keys: Keys,
        fabric: SqsFabric,
        store: Option<ClaimCheckStore>,
        knobs: InletKnobs,
    ) -> Self {
        Self {
            redis,
            client,
            keys,
            fabric,
            store,
            knobs,
            cancel: CancellationToken::new(),
        }
    }

    pub fn with_cancel(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }

    async fn release(&self, key: &str, token: &str) {
        if let Err(error) = release_claim(&self.client, key, token).await {
            log::warn!(error:%, key:%; "intake claim release failed; the lease expires on its own");
        }
    }

    async fn send(&self, push: Push) -> InletOutcome {
        let mut con = self.redis.clone();
        let seen_key = self.keys.seen(&push.generation_id);
        let seen: Option<String> =
            match redis::cmd("GET").arg(&seen_key).query_async(&mut con).await {
                Ok(seen) => seen,
                Err(error) => {
                    log::warn!(error:%; "intake seen-mark read failed");
                    return InletOutcome::Unreachable {
                        rollback_failed_key: None,
                    };
                }
            };
        match seen.as_deref() {
            Some(SEEN_COMMITTED) => {
                log::debug!(generation_id:% = push.generation_id; "inlet seen-mark hit: duplicate");
                return InletOutcome::Duplicate;
            }
            Some(_) => {
                log::debug!(generation_id:% = push.generation_id; "inlet seen-mark hit: inflight");
                return InletOutcome::Inflight;
            }
            None => {}
        }
        let depth = match self.fabric.depth().await {
            Ok(depth) => depth,
            Err(error) => {
                log::warn!(error:% = format!("{error:#}"); "intake queue depth read failed");
                return InletOutcome::Unreachable {
                    rollback_failed_key: None,
                };
            }
        };
        if depth >= self.knobs.max_backlog {
            log::debug!(
                generation_id:% = push.generation_id,
                depth,
                max_backlog = self.knobs.max_backlog;
                "inlet backlog saturated"
            );
            return InletOutcome::Saturated { depth };
        }
        let bytes = push.envelope_json.len();
        let oversize = bytes > SQS_INLINE_BYTES;
        let store = match (&self.store, oversize) {
            (None, true) => {
                log::debug!(generation_id:% = push.generation_id, bytes; "inlet rejected oversize inline envelope");
                return InletOutcome::Oversize;
            }
            (store, true) => store.as_ref(),
            (_, false) => None,
        };
        log::debug!(
            generation_id:% = push.generation_id,
            agent_id:% = push.agent_id,
            interface_id:% = push.interface_id,
            depth,
            bytes,
            claim_check = store.is_some();
            "inlet enqueue path selected"
        );

        let token = format!("{CLAIM_PREFIX}{}", uuid::Uuid::new_v4());
        let claimed: Option<String> = match redis::cmd("SET")
            .arg(&seen_key)
            .arg(&token)
            .arg("NX")
            .arg("EX")
            .arg(CLAIM_LEASE_SECONDS)
            .query_async(&mut con)
            .await
        {
            Ok(claimed) => claimed,
            Err(error) => {
                log::warn!(error:%; "intake claim failed");
                return InletOutcome::Unreachable {
                    rollback_failed_key: None,
                };
            }
        };
        if claimed.is_none() {
            let current: Option<String> =
                match redis::cmd("GET").arg(&seen_key).query_async(&mut con).await {
                    Ok(current) => current,
                    Err(error) => {
                        log::warn!(error:%; "intake seen-mark re-read failed");
                        return InletOutcome::Unreachable {
                            rollback_failed_key: None,
                        };
                    }
                };
            return lost_claim_verdict(current.as_deref());
        }

        let (body, uploaded) = match store {
            Some(store) => {
                let key = claim_check_key(&push.generation_id);
                let pointer = ClaimCheckPointer {
                    v: 1,
                    claim_check: true,
                    bucket: store.bucket().to_owned(),
                    key: key.clone(),
                    generation_id: push.generation_id.clone(),
                    agent_id: push.agent_id.clone(),
                    interface_id: push.interface_id.clone(),
                    bytes,
                };
                if let Err(error) = store
                    .put(&key, push.envelope_json.into_bytes(), &self.cancel)
                    .await
                {
                    log::warn!(error:% = format!("{error:#}"), key:%; "intake claim-check upload failed");
                    self.release(&seen_key, &token).await;
                    return InletOutcome::Unreachable {
                        rollback_failed_key: None,
                    };
                }
                (
                    serde_json::to_string(&pointer).expect("a pointer serializes"),
                    Some((store, key)),
                )
            }
            None => (push.envelope_json, None),
        };

        let sqs_message_id = match self.fabric.send(&body).await {
            Ok(id) => id,
            Err(error) => {
                log::warn!(error:% = format!("{error:#}"); "intake send failed");
                let mut rollback_failed_key = None;
                if let Some((store, key)) = uploaded
                    && let Err(error) = store.delete(&key).await
                {
                    log::warn!(error:% = format!("{error:#}"), key:%; "intake claim-check delete failed");
                    rollback_failed_key = Some(key);
                }
                self.release(&seen_key, &token).await;
                return InletOutcome::Unreachable {
                    rollback_failed_key,
                };
            }
        };
        log::debug!(
            generation_id:% = push.generation_id,
            agent_id:% = push.agent_id,
            interface_id:% = push.interface_id,
            sqs_message_id:% = sqs_message_id,
            bytes,
            claim_check = uploaded.is_some();
            "inlet enqueued to sqs"
        );

        let promoted: redis::RedisResult<()> = redis::cmd("SET")
            .arg(&seen_key)
            .arg(SEEN_COMMITTED)
            .arg("EX")
            .arg(self.knobs.seen_ttl_seconds)
            .query_async(&mut con)
            .await;
        if let Err(error) = &promoted {
            log::warn!(error:%; "intake seen-mark promote failed");
        }
        InletOutcome::Accepted {
            promote_failed: promoted.is_err(),
        }
    }
}

impl Inlet for SqsInlet {
    fn claim_check_enabled(&self) -> bool {
        self.store.is_some()
    }

    fn push(&self, push: Push) -> impl Future<Output = InletOutcome> + Send {
        self.send(push)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_claim_re_read_as_committed_answers_duplicate() {
        assert_eq!(
            lost_claim_verdict(Some(SEEN_COMMITTED)),
            InletOutcome::Duplicate
        );
    }

    #[test]
    fn a_lost_claim_re_read_as_held_or_gone_stays_inflight() {
        assert_eq!(
            lost_claim_verdict(Some("claim:owner")),
            InletOutcome::Inflight
        );
        assert_eq!(lost_claim_verdict(None), InletOutcome::Inflight);
    }
}
