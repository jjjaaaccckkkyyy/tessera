//! The Heartbeat hold: while an attempt runs, re-set the message's
//! visibility every interval so no other receive can take it.
//!
//! The hold is lost, and the attempt must not settle, when the deadline bound
//! passes (a wedged attempt then stops beating so visibility expires), when a
//! failing beat leaves less than one interval of invisibility, or on a sender
//! fault (the receipt handle is no longer ours).

use std::collections::HashSet;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

pub use tessera_queue::sqs::{VisibilityError, VisibilityExtender};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HoldKnobs {
    pub interval: Duration,
    pub visibility_seconds: i32,
    /// How long after the start the hold keeps beating at most.
    pub deadline: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HoldLoss {
    Deadline,
    VisibilityMargin,
    SenderFault,
}

pub struct Hold {
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
    loss: Arc<OnceLock<HoldLoss>>,
    pub(crate) unsettle: Option<(Arc<Mutex<HashSet<String>>>, String)>,
}

impl Hold {
    /// Starts beating `receipt`; `on_lost` is cancelled if the hold is lost.
    pub fn start<E: VisibilityExtender>(
        extender: Arc<E>,
        receipt: String,
        knobs: HoldKnobs,
        on_lost: CancellationToken,
    ) -> Self {
        let stop = CancellationToken::new();
        let loss = Arc::new(OnceLock::new());
        let receipt_prefix = crate::sqs::receipt_prefix(&receipt).to_owned();
        let receipt_len = receipt.len();
        log::debug!(
            receipt_prefix:% = receipt_prefix,
            receipt_len,
            interval_ms = knobs.interval.as_millis() as u64,
            visibility_seconds = knobs.visibility_seconds;
            "sqs hold started"
        );
        let task = tessera_core::log_context::spawn_with_context(beat(
            extender,
            receipt,
            knobs,
            on_lost,
            stop.clone(),
            Arc::clone(&loss),
        ));
        Self {
            stop,
            task: Some(task),
            loss,
            unsettle: None,
        }
    }

    pub fn loss(&self) -> Option<HoldLoss> {
        self.loss.get().copied()
    }

    /// Stops beating and waits for an in-flight beat to be abandoned, so no
    /// extension can land after the caller's next visibility change.
    pub async fn release(mut self) {
        self.stop.cancel();
        if self.unsettle.is_some() {
            let (set, receipt) = self.unsettle.take().expect("checked above");
            set.lock().await.remove(&receipt);
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }

    fn untrack(&mut self) {
        let Some((set, receipt)) = self.unsettle.take() else {
            return;
        };
        let removed = set.try_lock().is_ok_and(|mut guard| {
            guard.remove(&receipt);
            true
        });
        if !removed && let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                set.lock().await.remove(&receipt);
            });
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.stop.cancel();
        self.untrack();
    }
}

async fn beat<E: VisibilityExtender>(
    extender: Arc<E>,
    receipt: String,
    knobs: HoldKnobs,
    on_lost: CancellationToken,
    stop: CancellationToken,
    loss: Arc<OnceLock<HoldLoss>>,
) {
    let started = Instant::now();
    let stop_at = started + knobs.deadline;
    let window = Duration::from_secs(u64::try_from(knobs.visibility_seconds).unwrap_or(0));
    let mut extended_until = started + window;
    let mut failures = 0u32;
    let mut ticker = tokio::time::interval_at(started + knobs.interval, knobs.interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let lose = |reason: HoldLoss, failures: u32| {
        let _ = loss.set(reason);
        log::warn!(
            reason:?,
            consecutive_failures = failures;
            "sqs hold lost — aborting the in-flight attempt before a duplicate settle"
        );
        on_lost.cancel();
    };
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            _ = ticker.tick() => {}
        }
        let beat_started = Instant::now();
        if beat_started >= stop_at {
            lose(HoldLoss::Deadline, failures);
            return;
        }
        let result = tokio::select! {
            biased;
            () = stop.cancelled() => return,
            result = extender.extend(&receipt, knobs.visibility_seconds) => result,
        };
        match result {
            Ok(()) => {
                failures = 0;
                extended_until = beat_started + window;
                log::trace!(
                    receipt_prefix = crate::sqs::receipt_prefix(&receipt),
                    receipt_len = receipt.len(),
                    visibility_seconds = knobs.visibility_seconds;
                    "sqs hold extended"
                );
            }
            Err(error) => {
                failures += 1;
                log::warn!(
                    error:%,
                    consecutive_failures = failures;
                    "sqs visibility heartbeat failed — the message becomes receivable if this persists"
                );
                if error.sender_fault {
                    lose(HoldLoss::SenderFault, failures);
                    return;
                }
                if Instant::now() + knobs.interval >= extended_until {
                    lose(HoldLoss::VisibilityMargin, failures);
                    return;
                }
            }
        }
    }
}
