//! The SQS fabric over one queue: send and approximate depth for the intake
//! inlet; receive-one, visibility changes, and delete for the drain.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use aws_config::SdkConfig;
use aws_sdk_sqs::error::{DisplayErrorContext, ProvideErrorMetadata as _, SdkError};
use aws_sdk_sqs::types::{MessageSystemAttributeName, QueueAttributeName};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct VisibilityError {
    /// The request itself was refused (for example an invalid or expired
    /// receipt handle), so retrying cannot help.
    pub sender_fault: bool,
    pub message: String,
}

pub trait VisibilityExtender: Send + Sync + 'static {
    fn extend(
        &self,
        receipt: &str,
        seconds: i32,
    ) -> impl Future<Output = Result<(), VisibilityError>> + Send;
}

/// How many handles one visibility batch carries at most, like the source
/// 10-entry `ChangeMessageVisibilityBatch` chunks.
pub const HEARTBEAT_BATCH_CHUNK: usize = 10;
/// How long the batcher lingers for more beats before flushing a partial
/// chunk, like the source 50 ms heartbeat window.
pub const HEARTBEAT_BATCH_WINDOW: Duration = Duration::from_millis(50);

#[derive(Clone, Debug)]
pub struct SqsFabric {
    client: aws_sdk_sqs::Client,
    queue_url: String,
    heartbeats: HeartbeatBatcher<SqsBatchSender>,
}

/// Returns a UTF-8-safe short prefix (at most 12 bytes) of an SQS receipt handle
/// for log correlation without exposing the opaque handle.
pub fn receipt_prefix(receipt: &str) -> &str {
    let end = receipt.floor_char_boundary(receipt.len().min(12));
    &receipt[..end]
}

impl SqsFabric {
    pub fn new(sdk: &SdkConfig, queue_url: &str) -> Self {
        let client = aws_sdk_sqs::Client::new(sdk);
        let heartbeats = HeartbeatBatcher::new(Arc::new(SqsBatchSender {
            client: client.clone(),
            queue_url: queue_url.to_owned(),
        }));
        Self {
            client,
            queue_url: queue_url.to_owned(),
            heartbeats,
        }
    }

    pub fn client(&self) -> &aws_sdk_sqs::Client {
        &self.client
    }

    pub fn queue_url(&self) -> &str {
        &self.queue_url
    }

    /// Returns the SQS message id.
    pub async fn send(&self, body: &str) -> anyhow::Result<String> {
        let bytes = body.len();
        let out = self
            .client
            .send_message()
            .queue_url(&self.queue_url)
            .message_body(body)
            .send()
            .await?;
        let sqs_message_id = out.message_id.unwrap_or_default();
        log::debug!(sqs_message_id:% = sqs_message_id, bytes; "sqs message sent");
        Ok(sqs_message_id)
    }

    /// One long-poll receive of at most one message, with the delivery count
    /// and server send time the drain's cap and stale checks need.
    pub async fn receive(
        &self,
        wait_seconds: i32,
        visibility_seconds: i32,
    ) -> anyhow::Result<Option<Received>> {
        let out = self
            .client
            .receive_message()
            .queue_url(&self.queue_url)
            .max_number_of_messages(1)
            .wait_time_seconds(wait_seconds)
            .visibility_timeout(visibility_seconds)
            .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
            .message_system_attribute_names(MessageSystemAttributeName::SentTimestamp)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("{}", DisplayErrorContext(&e)))?;
        let Some(message) = out.messages.unwrap_or_default().into_iter().next() else {
            log::trace!(wait_seconds; "sqs receive poll empty");
            return Ok(None);
        };
        let (receive_count, sent_timestamp_ms) =
            parse_receive_attributes(message.attributes.as_ref());
        let (Some(body), Some(receipt_handle)) = (message.body, message.receipt_handle) else {
            log::debug!("sqs message missing body or receipt handle");
            return Ok(None);
        };
        log::debug!(
            sqs_message_id = message.message_id.as_deref().unwrap_or(""),
            delivery_attempt = receive_count,
            bytes = body.len(),
            receipt_prefix = receipt_prefix(&receipt_handle),
            receipt_len = receipt_handle.len();
            "sqs message received"
        );
        Ok(Some(Received {
            body,
            receipt_handle,
            receive_count,
            sent_timestamp_ms,
        }))
    }

    /// Re-sets the message's invisibility to `seconds` from now; 0 releases it.
    pub async fn change_visibility(
        &self,
        receipt_handle: &str,
        seconds: i32,
    ) -> Result<(), VisibilityError> {
        let prefix = receipt_prefix(receipt_handle);
        let receipt_len = receipt_handle.len();
        match self
            .client
            .change_message_visibility()
            .queue_url(&self.queue_url)
            .receipt_handle(receipt_handle)
            .visibility_timeout(seconds)
            .send()
            .await
        {
            Ok(_) => {
                log::debug!(
                    seconds,
                    receipt_prefix = prefix,
                    receipt_len;
                    "sqs visibility changed"
                );
                Ok(())
            }
            Err(error) => {
                let status = error.raw_response().map(|r| r.status().as_u16());
                let throttled = error.code().is_some_and(|code| code.contains("Throttl"));
                let sender_fault = matches!(error, SdkError::ServiceError(_))
                    && status.is_some_and(|s| (400..500).contains(&s))
                    && !throttled;
                log::debug!(
                    seconds,
                    receipt_prefix = prefix,
                    receipt_len,
                    status,
                    sender_fault;
                    "sqs visibility change failed"
                );
                Err(VisibilityError {
                    sender_fault,
                    message: DisplayErrorContext(&error).to_string(),
                })
            }
        }
    }

    pub async fn delete(&self, receipt_handle: &str) -> anyhow::Result<()> {
        let prefix = receipt_prefix(receipt_handle);
        let receipt_len = receipt_handle.len();
        self.client
            .delete_message()
            .queue_url(&self.queue_url)
            .receipt_handle(receipt_handle)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("{}", DisplayErrorContext(&e)))?;
        log::debug!(receipt_prefix = prefix, receipt_len; "sqs message deleted");
        Ok(())
    }

    /// Visible + in flight + delayed. Approximate, so the backlog ceiling is
    /// loose: a few concurrent pushes can pass it.
    pub async fn depth(&self) -> anyhow::Result<u64> {
        let names = [
            QueueAttributeName::ApproximateNumberOfMessages,
            QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
            QueueAttributeName::ApproximateNumberOfMessagesDelayed,
        ];
        let mut request = self
            .client
            .get_queue_attributes()
            .queue_url(&self.queue_url);
        for name in &names {
            request = request.attribute_names(name.clone());
        }
        let attributes = request.send().await?.attributes.unwrap_or_default();
        let mut depth = 0u64;
        for name in &names {
            let raw = attributes.get(name).map(String::as_str).unwrap_or("0");
            depth += raw
                .parse::<u64>()
                .map_err(|_| anyhow::anyhow!("queue attribute {name} is not a count: {raw}"))?;
        }
        Ok(depth)
    }
}

impl VisibilityExtender for SqsFabric {
    fn extend(
        &self,
        receipt: &str,
        seconds: i32,
    ) -> impl Future<Output = Result<(), VisibilityError>> + Send {
        let batcher = self.heartbeats.clone();
        let receipt = receipt.to_owned();
        async move { batcher.beat(receipt, seconds).await }
    }
}

/// One visibility batch entry: the caller's string id rides back on the
/// per-entry result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchEntry {
    pub id: String,
    pub receipt: String,
    pub seconds: i32,
}

/// One batch entry's outcome, mirroring the source per-entry results: a
/// `Failed` entry faults the sender when SQS says so, an `Omitted` entry
/// (or a duplicated success) is the batcher's own malformation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchEntryOutcome {
    Ok,
    Failed {
        code: String,
        message: String,
        sender_fault: bool,
    },
    Omitted,
}

/// Sends one visibility batch. The trait keeps the batching decision
/// hermetically testable behind a fake; the SQS sender below is the
/// production implementation.
pub trait VisibilityBatchSender: Send + Sync + 'static {
    fn send_batch(
        &self,
        entries: Vec<BatchEntry>,
    ) -> impl Future<Output = Result<Vec<(String, BatchEntryOutcome)>, String>> + Send;
}

type BeatReply = tokio::sync::oneshot::Sender<Result<(), VisibilityError>>;

struct Beat {
    receipt: String,
    seconds: i32,
    reply: BeatReply,
}

/// Coalesces visibility beats over [`HEARTBEAT_BATCH_WINDOW`] into
/// [`HEARTBEAT_BATCH_CHUNK`]-sized batches: the newest timeout wins per
/// handle, every waiter's outcome resolves from its entry's result, and a
/// zero timeout (an immediate release) flushes without lingering. Clone
/// shares the background task.
#[derive(Clone, Debug)]
pub struct HeartbeatBatcher<S> {
    tx: tokio::sync::mpsc::UnboundedSender<Beat>,
    marker: std::marker::PhantomData<S>,
}

impl<S: VisibilityBatchSender> HeartbeatBatcher<S> {
    pub fn new(sender: Arc<S>) -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Self::run(sender, rx));
        Self {
            tx,
            marker: std::marker::PhantomData,
        }
    }

    /// Queue one beat; resolves once its batch entry lands.
    pub fn beat(
        &self,
        receipt: String,
        seconds: i32,
    ) -> impl Future<Output = Result<(), VisibilityError>> + Send {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let beat = Beat {
            receipt,
            seconds,
            reply: reply_tx,
        };
        async move {
            self.tx.send(beat).map_err(|_| VisibilityError {
                sender_fault: false,
                message: "the heartbeat batcher is gone".into(),
            })?;
            reply_rx.await.map_err(|_| VisibilityError {
                sender_fault: false,
                message: "the heartbeat batcher dropped the beat".into(),
            })?
        }
    }

    async fn run(sender: std::sync::Arc<S>, mut rx: tokio::sync::mpsc::UnboundedReceiver<Beat>) {
        let mut pending: Vec<Beat> = Vec::new();
        while let Some(first) = rx.recv().await {
            pending.push(first);
            // Drain whatever else arrived and linger the window for
            // stragglers.
            while let Ok(beat) = rx.try_recv() {
                pending.push(beat);
                if Self::flush_now(&pending) {
                    break;
                }
            }
            if !Self::flush_now(&pending) {
                let deadline = tokio::time::Instant::now() + HEARTBEAT_BATCH_WINDOW;
                while let Ok(Some(beat)) = tokio::time::timeout_at(deadline, rx.recv()).await {
                    pending.push(beat);
                    if Self::flush_now(&pending) {
                        break;
                    }
                }
                while let Ok(beat) = rx.try_recv() {
                    pending.push(beat);
                    if Self::flush_now(&pending) {
                        break;
                    }
                }
            }
            let beats = std::mem::take(&mut pending);
            Self::flush(&sender, beats).await;
        }
    }

    /// Ten distinct handles or a zero timeout flush at once, like the
    /// source (`pending.size >= 10 || visibilityTimeout === 0`).
    fn flush_now(pending: &[Beat]) -> bool {
        if pending.iter().any(|beat| beat.seconds == 0) {
            return true;
        }
        let mut distinct = 0;
        let mut seen: Vec<&str> = Vec::new();
        for beat in pending {
            if !seen.contains(&beat.receipt.as_str()) {
                seen.push(beat.receipt.as_str());
                distinct += 1;
            }
        }
        distinct >= HEARTBEAT_BATCH_CHUNK
    }

    /// Sends the coalesced beats oldest-first in 10-entry chunks: the newest
    /// timeout wins per handle and every waiter resolves from its entry's
    /// result. One send at a time, so an older extension never lands after
    /// a newer release.
    async fn flush(sender: &std::sync::Arc<S>, beats: Vec<Beat>) {
        let mut order: Vec<String> = Vec::new();
        let mut slots: HashMap<String, (i32, Vec<BeatReply>)> = HashMap::new();
        for beat in beats {
            match slots.get_mut(&beat.receipt) {
                Some((seconds, replies)) => {
                    *seconds = beat.seconds;
                    replies.push(beat.reply);
                }
                None => {
                    order.push(beat.receipt.clone());
                    slots.insert(beat.receipt, (beat.seconds, vec![beat.reply]));
                }
            }
        }
        for chunk in order.chunks(HEARTBEAT_BATCH_CHUNK) {
            let entries: Vec<BatchEntry> = chunk
                .iter()
                .enumerate()
                .map(|(index, receipt)| {
                    let seconds = slots.get(receipt.as_str()).map(|(s, _)| *s).unwrap_or(0);
                    BatchEntry {
                        id: index.to_string(),
                        receipt: receipt.clone(),
                        seconds,
                    }
                })
                .collect();
            let chunk_len = entries.len();
            let outcomes = sender.send_batch(entries).await;
            log::trace!(
                chunk_len,
                ok = outcomes.is_ok();
                "sqs heartbeat batch flushed"
            );
            Self::resolve_chunk(chunk, &mut slots, outcomes);
        }
    }

    fn resolve_chunk(
        chunk: &[String],
        slots: &mut HashMap<String, (i32, Vec<BeatReply>)>,
        outcomes: Result<Vec<(String, BatchEntryOutcome)>, String>,
    ) {
        // Process failures last, like the source, so a conflicting success
        // entry never hides a sender fault.
        let mut ordered: Vec<(String, BatchEntryOutcome, bool)> = Vec::new();
        match outcomes {
            Ok(results) => {
                let mut by_id: HashMap<String, Vec<BatchEntryOutcome>> = HashMap::new();
                for (id, outcome) in results {
                    by_id.entry(id).or_default().push(outcome);
                }
                for (index, receipt) in chunk.iter().enumerate() {
                    let id = index.to_string();
                    let outcome = match by_id.remove(&id) {
                        Some(mut outcomes) if outcomes.len() == 1 => outcomes.pop().unwrap(),
                        Some(_) => BatchEntryOutcome::Failed {
                            code: "Malformed".into(),
                            message: "SQS ChangeMessageVisibilityBatch malformed entry result"
                                .into(),
                            sender_fault: false,
                        },
                        None => BatchEntryOutcome::Omitted,
                    };
                    let failed = !matches!(outcome, BatchEntryOutcome::Ok);
                    ordered.push((receipt.clone(), outcome, failed));
                }
            }
            Err(message) => {
                for receipt in chunk {
                    ordered.push((
                        receipt.clone(),
                        BatchEntryOutcome::Failed {
                            code: "Transport".into(),
                            message: message.clone(),
                            sender_fault: false,
                        },
                        true,
                    ));
                }
            }
        }
        ordered.sort_by_key(|(_, _, failed)| *failed);
        for (receipt, outcome, _) in ordered {
            let (_, replies) = slots.remove(&receipt).unwrap_or((0, Vec::new()));
            let result = match outcome {
                BatchEntryOutcome::Ok => Ok(()),
                BatchEntryOutcome::Failed {
                    code,
                    message,
                    sender_fault,
                } => Err(VisibilityError {
                    sender_fault,
                    message: format!(
                        "SQS ChangeMessageVisibilityBatch entry failed ({code}): {message}"
                    ),
                }),
                BatchEntryOutcome::Omitted => Err(VisibilityError {
                    sender_fault: false,
                    message: "SQS ChangeMessageVisibilityBatch omitted entry result".into(),
                }),
            };
            for reply in replies {
                let _ = reply.send(result.clone());
            }
        }
    }
}

#[derive(Clone, Debug)]
struct SqsBatchSender {
    client: aws_sdk_sqs::Client,
    queue_url: String,
}

impl VisibilityBatchSender for SqsBatchSender {
    async fn send_batch(
        &self,
        entries: Vec<BatchEntry>,
    ) -> Result<Vec<(String, BatchEntryOutcome)>, String> {
        let built: Vec<aws_sdk_sqs::types::ChangeMessageVisibilityBatchRequestEntry> = entries
            .iter()
            .map(|entry| {
                aws_sdk_sqs::types::ChangeMessageVisibilityBatchRequestEntry::builder()
                    .id(entry.id.clone())
                    .receipt_handle(entry.receipt.clone())
                    .visibility_timeout(entry.seconds)
                    .build()
            })
            .collect::<Result<_, _>>()
            .map_err(|error| format!("unbuildable batch entry: {error}"))?;
        let out = self
            .client
            .change_message_visibility_batch()
            .queue_url(&self.queue_url)
            .set_entries(Some(built))
            .send()
            .await
            .map_err(|error| DisplayErrorContext(&error).to_string())?;
        let mut outcomes = Vec::new();
        for entry in out.successful {
            outcomes.push((entry.id, BatchEntryOutcome::Ok));
        }
        for entry in out.failed {
            outcomes.push((
                entry.id,
                BatchEntryOutcome::Failed {
                    code: entry.code,
                    message: entry.message.unwrap_or_else(|| "no message".into()),
                    sender_fault: entry.sender_fault,
                },
            ));
        }
        Ok(outcomes)
    }
}

/// One received message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Received {
    pub body: String,
    pub receipt_handle: String,
    /// `ApproximateReceiveCount`: 1 on the first delivery.
    pub receive_count: Option<u32>,
    /// `SentTimestamp`, epoch milliseconds, minted by SQS.
    pub sent_timestamp_ms: Option<i64>,
}

/// The receive count (>= 1) and the send time (> 0), each absent when the
/// queue omitted it or sent something unparseable.
pub fn parse_receive_attributes(
    attributes: Option<&HashMap<MessageSystemAttributeName, String>>,
) -> (Option<u32>, Option<i64>) {
    let Some(attributes) = attributes else {
        return (None, None);
    };
    let count = attributes
        .get(&MessageSystemAttributeName::ApproximateReceiveCount)
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|n| *n >= 1);
    let sent = attributes
        .get(&MessageSystemAttributeName::SentTimestamp)
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|ms| *ms > 0);
    (count, sent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct FakeSender {
        calls: Mutex<Vec<Vec<BatchEntry>>>,
        fail_receipts: Vec<String>,
        transport_error: Option<String>,
    }

    impl FakeSender {
        fn clean() -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                fail_receipts: Vec::new(),
                transport_error: None,
            }
        }
    }

    impl VisibilityBatchSender for FakeSender {
        async fn send_batch(
            &self,
            entries: Vec<BatchEntry>,
        ) -> Result<Vec<(String, BatchEntryOutcome)>, String> {
            if let Some(error) = &self.transport_error {
                return Err(error.clone());
            }
            self.calls.lock().unwrap().push(entries.clone());
            Ok(entries
                .into_iter()
                .map(|entry| {
                    let outcome = if self.fail_receipts.contains(&entry.receipt) {
                        BatchEntryOutcome::Failed {
                            code: "ReceiptHandleIsInvalid".into(),
                            message: "gone".into(),
                            sender_fault: true,
                        }
                    } else {
                        BatchEntryOutcome::Ok
                    };
                    (entry.id, outcome)
                })
                .collect())
        }
    }

    fn setup() -> (HeartbeatBatcher<FakeSender>, Arc<FakeSender>) {
        let sender = Arc::new(FakeSender::clean());
        let batcher = HeartbeatBatcher::new(Arc::clone(&sender));
        (batcher, sender)
    }

    #[tokio::test]
    async fn ten_concurrent_beats_ride_one_batch() {
        let (batcher, sender) = setup();
        let waits: Vec<_> = (0..10)
            .map(|i| batcher.beat(format!("receipt-{i}"), 30))
            .collect();
        for outcome in futures::future::join_all(waits).await {
            outcome.expect("batched beat resolves");
        }
        let calls = sender.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "ten handles coalesce: {calls:?}");
        assert_eq!(calls[0].len(), 10);
    }

    #[tokio::test]
    async fn an_eleventh_handle_opens_a_second_chunk() {
        let (batcher, sender) = setup();
        let waits: Vec<_> = (0..10)
            .map(|i| batcher.beat(format!("receipt-{i}"), 30))
            .collect();
        for outcome in futures::future::join_all(waits).await {
            outcome.expect("first chunk resolves");
        }
        batcher
            .beat("receipt-10".to_owned(), 30)
            .await
            .expect("second chunk resolves");
        let calls = sender.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "10 + 1 chunks: {calls:?}");
        assert_eq!(calls[0].len(), 10);
        assert_eq!(calls[1].len(), 1);
    }

    #[tokio::test]
    async fn the_newest_timeout_wins_per_handle() {
        let (batcher, sender) = setup();
        // Same-task sends keep channel order, so the second timeout wins.
        let (first, second) = futures::future::join(
            batcher.beat("receipt-same".to_owned(), 30),
            batcher.beat("receipt-same".to_owned(), 60),
        )
        .await;
        first.expect("coalesced waiter resolves");
        second.expect("coalesced waiter resolves");
        let calls = sender.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].len(), 1, "one entry per handle: {calls:?}");
        assert_eq!(calls[0][0].seconds, 60, "the newest timeout wins");
    }

    #[tokio::test]
    async fn a_failed_entry_faults_its_waiter_only() {
        let sender = Arc::new(FakeSender {
            calls: Mutex::new(Vec::new()),
            fail_receipts: vec!["receipt-bad".into()],
            transport_error: None,
        });
        let batcher = HeartbeatBatcher::new(Arc::clone(&sender));
        let (good, bad) = futures::future::join(
            batcher.beat("receipt-good".to_owned(), 30),
            batcher.beat("receipt-bad".to_owned(), 30),
        )
        .await;
        good.expect("the good entry resolves");
        let error = bad.expect_err("the failed entry rejects");
        assert!(error.sender_fault, "SQS faults the sender: {error:?}");
        assert!(
            error.message.contains("ReceiptHandleIsInvalid"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn a_transport_error_rejects_every_waiter() {
        let sender = Arc::new(FakeSender {
            calls: Mutex::new(Vec::new()),
            fail_receipts: Vec::new(),
            transport_error: Some("wedged".into()),
        });
        let batcher = HeartbeatBatcher::new(Arc::clone(&sender));
        let outcomes = futures::future::join_all([
            batcher.beat("receipt-1".to_owned(), 30),
            batcher.beat("receipt-2".to_owned(), 30),
        ])
        .await;
        for outcome in outcomes {
            let error = outcome.expect_err("transport errors reject");
            assert!(!error.sender_fault);
            assert!(error.message.contains("wedged"), "{error:?}");
        }
    }
}
