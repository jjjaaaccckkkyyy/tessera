//! The postprocess pipeline core: the queued job, the summary delivery, the
//! compaction sink, and the compaction gate. The live SQS consumer loop, CLI
//! flags, and settle hookup land in a follow-up slice on top of these types.
//!
//! Source parity: `postprocess-publisher.ts` (job mint, `replyTo` redaction,
//! `gordon-postprocess/` claim-check offload past 1 MiB),
//! `summary-delivery.ts` (delivery shape, input digest, output-token budget),
//! `postprocess.ts` (flag defaults, job deadline margin, job parse), and the
//! pure shapes of `postprocess-run.ts` (job deadline, delete gate, sink
//! POST) plus the `compactionGate` node of `postprocess-graph.ts`.
//!
//! Tessera renames: there is no conversation id — context is keyed by agent
//! + interface (ADR-0001) — and stored turns carry no message ids, so the
//!   delivery anchors by index instead of by message id.
pub mod consumer;

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use crate::claim_check::{CLAIM_CHECK_MAX_BODY_BYTES, SQS_INLINE_BYTES};
use crate::context::{AgentContext, ContextMessage, ContextRole};
use crate::digest_proof::{DIGEST_HEADER, DigestProof, TIMESTAMP_HEADER, build_digest_proof};
use crate::envelope::Envelope;
use crate::outlet::{CallbackBody, Outcome};

/// The S3 prefix postprocess jobs past the inline bound lift their bytes
/// into. The claim id is minted (a UUID), so it needs no URI encoding.
pub const POSTPROCESS_CLAIM_KEY_PREFIX: &str = "gordon-postprocess/";
/// An envelope plus an outcome past the inline bound: the claim ceiling plus
/// the inline bound, like the source cap.
pub const POSTPROCESS_CLAIM_CHECK_MAX_BODY_BYTES: usize =
    CLAIM_CHECK_MAX_BODY_BYTES + SQS_INLINE_BYTES;

/// How many recent messages a compaction keeps verbatim from the anchor on.
pub const DEFAULT_COMPACTION_KEEP_MESSAGES: usize = 20;
/// Estimated-token trigger: the gate trips past this, never at it.
pub const DEFAULT_COMPACTION_TOKEN_THRESHOLD: usize = 150_000;
/// Message-count trigger: the gate trips past this, never at it.
pub const DEFAULT_COMPACTION_MESSAGE_THRESHOLD: usize = 200;
/// Target summary token budget; sets `{{targetWords}}` (0.75x) and
/// `{{targetTokens}}` in the compaction system prompt. Output token cap is
/// configured per route in `POSTPROCESS_COMPACT_INFERENCE_ROUTING` (8000 when
/// omitted).
pub const DEFAULT_COMPACTION_SUMMARY_TARGET_TOKENS: u64 = 8_000;
/// Words per token for the compaction prompt's word budget.
pub const COMPACTION_WORDS_PER_TOKEN: f64 = 0.75;
/// margin; a window at or under it derives a zero deadline.
pub const JOB_DEADLINE_MARGIN_SECONDS: u64 = 30;
/// One sink POST attempt lives this long, like the source fetch timeout.
pub const SINK_POST_TIMEOUT: Duration = Duration::from_secs(10);

/// The queued postprocess job: version 1, the `replyTo`-stripped envelope,
/// the settled outcome, and the settle-time clock in millis.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PostprocessJob {
    pub version: u8,
    pub envelope: Value,
    pub outcome: CallbackBody,
    pub emitted_at_ms: u64,
}

/// Mint one job for a settled attempt. The envelope rides redacted: `replyTo`
/// holds per-envelope callback secrets that must never enter the queue.
pub fn mint_job(envelope: &Envelope, outcome: &CallbackBody, emitted_at_ms: u64) -> PostprocessJob {
    let mut redacted: Value =
        serde_json::from_str(&envelope.to_json()).expect("a normalized envelope re-parses");
    if let Value::Object(map) = &mut redacted {
        map.remove("replyTo");
        map.remove("attachments");
        if let Some(attachments) = envelope.attachments()
            && !attachments.is_empty()
        {
            map.insert(
                "messageText".into(),
                Value::String(crate::envelope::format_attachment_history_text(
                    envelope.message_text(),
                    &attachments,
                )),
            );
        }
    }
    PostprocessJob {
        version: 1,
        envelope: redacted,
        outcome: outcome.clone(),
        emitted_at_ms,
    }
}

/// The S3 key for a minted postprocess job body.
pub fn postprocess_claim_check_key(claim_id: &str) -> String {
    format!("{POSTPROCESS_CLAIM_KEY_PREFIX}{claim_id}.json")
}

/// Where a minted job goes: inline on the queue, or lifted to S3 with a
/// pointer riding the queue instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueuedJob {
    Inline(String),
    ClaimCheck { key: String, body: String },
}

#[derive(Debug, thiserror::Error)]
pub enum PostprocessError {
    #[error("postprocess job of {bytes} bytes exceeds the claim-check cap of {cap} bytes")]
    TooLarge { bytes: usize, cap: usize },
}

/// Serialize a minted job for the queue: inline at or under the SQS bound,
/// claim-check offload past it, an error past the cap (the caller logs and
/// the settle proceeds without a postprocess feed, like the source).
pub fn encode_job(job: &PostprocessJob, claim_id: &str) -> Result<QueuedJob, PostprocessError> {
    let body = serde_json::to_string(job).expect("a job serializes");
    let bytes = body.len();
    if bytes <= SQS_INLINE_BYTES {
        return Ok(QueuedJob::Inline(body));
    }
    if bytes > POSTPROCESS_CLAIM_CHECK_MAX_BODY_BYTES {
        tracing::error!(
            bytes,
            cap = POSTPROCESS_CLAIM_CHECK_MAX_BODY_BYTES,
            "postprocess job past the claim-check cap; settle proceeds without it"
        );
        return Err(PostprocessError::TooLarge {
            bytes,
            cap: POSTPROCESS_CLAIM_CHECK_MAX_BODY_BYTES,
        });
    }
    Ok(QueuedJob::ClaimCheck {
        key: postprocess_claim_check_key(claim_id),
        body,
    })
}

/// The queue body standing in for an offloaded job.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PostprocessClaimPointer {
    pub v: u8,
    pub claim_check: bool,
    pub job: String,
    pub bucket: String,
    pub key: String,
    pub claim_id: String,
    pub message_id: String,
    pub agent_id: String,
    pub interface_id: String,
    pub bytes: usize,
}

impl PostprocessClaimPointer {
    pub fn new(bucket: &str, claim_id: &str, job: &PostprocessJob, body: &str) -> Self {
        Self {
            v: 1,
            claim_check: true,
            job: "postprocess".into(),
            bucket: bucket.into(),
            key: postprocess_claim_check_key(claim_id),
            claim_id: claim_id.into(),
            message_id: job.outcome.message_id.clone(),
            agent_id: job.outcome.agent_id.clone(),
            interface_id: job.outcome.interface_id.clone(),
            bytes: body.len(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum JobParseError {
    #[error("postprocess job is not JSON: {0}")]
    NotJson(String),
    #[error("postprocess job miss: {0}")]
    Miss(String),
    #[error("body is a claim-check pointer, not an inline job")]
    IsClaimPointer,
}

/// True when the queue body is a claim-check pointer instead of an inline
/// job; the consumer hydrates it from S3.
pub fn is_claim_check_body(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .map(|parsed| parsed.get("claimCheck") == Some(&Value::Bool(true)))
        .unwrap_or(false)
}

/// Parse one inline queue body into a job. A body carrying `replyTo` is a
/// miss: minted jobs never carry it, so its presence means a foreign writer.
pub fn parse_postprocess_job(body: &str) -> Result<PostprocessJob, JobParseError> {
    if is_claim_check_body(body) {
        return Err(JobParseError::IsClaimPointer);
    }
    let job: PostprocessJob =
        serde_json::from_str(body).map_err(|error| JobParseError::NotJson(error.to_string()))?;
    if job.version != 1 {
        return Err(JobParseError::Miss(format!(
            "unsupported version {}",
            job.version
        )));
    }
    if job.envelope.get("replyTo").is_some() {
        return Err(JobParseError::Miss(
            "envelope must not carry replyTo".into(),
        ));
    }
    if job.envelope.get("attachments").is_some() {
        return Err(JobParseError::Miss(
            "envelope must not carry attachments".into(),
        ));
    }
    Ok(job)
}

/// Parse one claim-check pointer body, checking the shape the publisher
/// minted: version 1, a true flag, and the postprocess job tag.
pub fn parse_claim_pointer(body: &str) -> Result<PostprocessClaimPointer, JobParseError> {
    let pointer: PostprocessClaimPointer =
        serde_json::from_str(body).map_err(|error| JobParseError::NotJson(error.to_string()))?;
    if pointer.v != 1 || !pointer.claim_check || pointer.job != "postprocess" {
        return Err(JobParseError::Miss(
            "not a postprocess claim-check pointer".into(),
        ));
    }
    if pointer.bytes <= SQS_INLINE_BYTES || pointer.bytes > POSTPROCESS_CLAIM_CHECK_MAX_BODY_BYTES {
        return Err(JobParseError::Miss(format!(
            "pointer byte count {} outside the offload range",
            pointer.bytes
        )));
    }
    Ok(pointer)
}

/// The per-job deadline: the visibility timeout minus the fixed margin, from
/// now. Past the margin the deadline is now: the job is cut and left for
/// redelivery.
pub fn job_deadline_at(visibility_timeout_seconds: u64, now_ms: u64) -> u64 {
    now_ms
        + visibility_timeout_seconds
            .saturating_sub(JOB_DEADLINE_MARGIN_SECONDS)
            .saturating_mul(1000)
}

/// The delete gate: a job deletes only when no summary is owed, or the owed
/// summary delivered. Anything else stays for redelivery.
pub fn delete_gate(summary_owed: bool, summary_delivered: bool) -> bool {
    !summary_owed || summary_delivered
}

/// Tokens per the source estimate: total UTF-8 bytes over four, rounded up.
pub fn estimate_conversation_tokens(summary: &str, texts: &[&str]) -> usize {
    let mut bytes = summary.len();
    for text in texts {
        bytes += text.len();
    }
    bytes.div_ceil(4)
}

/// The prompt's word budget for a summary token target.
pub fn compaction_target_words(target_tokens: u64) -> u64 {
    ((target_tokens as f64) * COMPACTION_WORDS_PER_TOKEN)
        .floor()
        .max(1.0) as u64
}

/// The gate knobs; defaults mirror the source stated defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionGateConfig {
    pub keep_messages: usize,
    pub token_threshold: usize,
    pub message_threshold: usize,
}

impl Default for CompactionGateConfig {
    fn default() -> Self {
        Self {
            keep_messages: DEFAULT_COMPACTION_KEEP_MESSAGES,
            token_threshold: DEFAULT_COMPACTION_TOKEN_THRESHOLD,
            message_threshold: DEFAULT_COMPACTION_MESSAGE_THRESHOLD,
        }
    }
}

/// Why a tripped gate compacts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateTrigger {
    Tokens,
    Messages,
    Both,
}

/// Why a gate skips: under both triggers, or tripped with no compactable
/// prefix (the conversation fits in the keep window).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkipReason {
    BelowThreshold,
    EmptyPrefix,
}

/// The compactable prefix of a loaded conversation: everything before the
/// anchor compacts into the fresh summary; the anchor onward stays verbatim.
/// `anchor_index` counts from the oldest stored message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionSplit {
    pub anchor_index: usize,
    pub evicted: Vec<ContextMessage>,
    pub kept: Vec<ContextMessage>,
}

/// The gate verdict over a loaded conversation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompactionGateDecision {
    Compact {
        split: CompactionSplit,
        reason: GateTrigger,
        estimated_tokens: usize,
        message_count: usize,
    },
    Skip {
        reason: SkipReason,
        estimated_tokens: usize,
        message_count: usize,
    },
}

/// Decide whether a loaded conversation compacts. The caller loads the store
/// after the settle append, so the pending pair is already included. The
/// anchor is the oldest kept human turn at or before the keep window: kept
/// turns stay verbatim, so the cut never strands a reply without its human
/// turn.
pub fn compaction_gate(
    context: &AgentContext,
    config: &CompactionGateConfig,
) -> CompactionGateDecision {
    let texts: Vec<&str> = context
        .messages
        .iter()
        .map(|message| message.text.as_str())
        .collect();
    let estimated_tokens = estimate_conversation_tokens(&context.summary, &texts);
    let message_count = context.messages.len();
    let token_trip = estimated_tokens > config.token_threshold;
    let message_trip = message_count > config.message_threshold;
    if !token_trip && !message_trip {
        return CompactionGateDecision::Skip {
            reason: SkipReason::BelowThreshold,
            estimated_tokens,
            message_count,
        };
    }
    let Some(split) = split_for_compaction(context, config.keep_messages) else {
        return CompactionGateDecision::Skip {
            reason: SkipReason::EmptyPrefix,
            estimated_tokens,
            message_count,
        };
    };
    CompactionGateDecision::Compact {
        reason: match (token_trip, message_trip) {
            (true, true) => GateTrigger::Both,
            (true, false) => GateTrigger::Tokens,
            (false, true) => GateTrigger::Messages,
            (false, false) => unreachable!("a trip was checked above"),
        },
        estimated_tokens,
        message_count,
        split,
    }
}

fn split_for_compaction(context: &AgentContext, keep_messages: usize) -> Option<CompactionSplit> {
    let total = context.messages.len();
    if keep_messages < 1 || total <= keep_messages {
        return None;
    }
    let mut anchor = total - keep_messages;
    while anchor > 0 && context.messages[anchor].role != ContextRole::Human {
        anchor -= 1;
    }
    if anchor < 1 {
        return None;
    }
    Some(CompactionSplit {
        anchor_index: anchor,
        evicted: context.messages[..anchor].to_vec(),
        kept: context.messages[anchor..].to_vec(),
    })
}

/// The usage the sink records beside a delivery. `generation::Usage` stays
/// trace-local, so the delivery carries this serializable subset.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SummaryUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub cost_estimated: bool,
}

fn is_false(value: &bool) -> bool {
    !value
}

impl From<&crate::generation::Usage> for SummaryUsage {
    fn from(usage: &crate::generation::Usage) -> Self {
        Self {
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            cached_input_tokens: usage.cached_input_tokens,
            cost_usd: usage.cost_usd,
            cost_estimated: usage.cost_estimated,
        }
    }
}

/// The compaction summary delivery: version 2, the agent + interface pair,
/// the fresh summary, the anchor index into the pre-split conversation, the
/// kept turns, and the digest over the compacted-away prefix.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SummaryDelivery {
    pub v: u8,
    pub agent_id: String,
    pub interface_id: String,
    pub message_id: String,
    pub summary: String,
    pub anchor_index: usize,
    pub compacted_count: usize,
    pub messages: Vec<ContextMessage>,
    pub emitted_at_ms: u64,
    pub outcome: Outcome,
    pub input_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<SummaryUsage>,
}

/// The digest binding a delivery to the exact prefix it compacted: `sha256:`
/// over the canonical JSON of the version, the ids, the anchor, the prior
/// summary, and the evicted turns.
pub fn summary_input_digest(
    agent_id: &str,
    interface_id: &str,
    anchor_index: usize,
    prior_summary: &str,
    evicted: &[ContextMessage],
) -> String {
    let canonical = serde_json::json!({
        "v": 2,
        "agentId": agent_id,
        "interfaceId": interface_id,
        "anchorIndex": anchor_index,
        "summary": prior_summary,
        "evicted": evicted.iter().map(|message| serde_json::json!({
            "role": message.role.as_str(),
            "text": message.text,
        })).collect::<Vec<_>>(),
    });
    let hash =
        Sha256::digest(serde_json::to_string(&canonical).expect("canonical JSON serializes"));
    format!("sha256:{}", hex::encode(hash))
}

/// Build the sink payload after a successful compaction: the fresh summary,
/// the kept turns, and the digest over the prior summary plus the evicted
/// prefix.
#[allow(clippy::too_many_arguments)]
pub fn build_summary_delivery(
    agent_id: &str,
    interface_id: &str,
    message_id: &str,
    prior_summary: &str,
    split: &CompactionSplit,
    summary: &str,
    outcome: Outcome,
    emitted_at_ms: u64,
    generation_id: Option<&str>,
    usage: Option<&crate::generation::Usage>,
) -> SummaryDelivery {
    SummaryDelivery {
        v: 2,
        agent_id: agent_id.into(),
        interface_id: interface_id.into(),
        message_id: message_id.into(),
        summary: summary.into(),
        anchor_index: split.anchor_index,
        compacted_count: split.evicted.len(),
        messages: split.kept.clone(),
        emitted_at_ms,
        outcome,
        input_digest: summary_input_digest(
            agent_id,
            interface_id,
            split.anchor_index,
            prior_summary,
            &split.evicted,
        ),
        generation_id: generation_id.map(str::to_owned),
        usage: usage.map(SummaryUsage::from),
    }
}

fn valid_digest_shape(digest: &str) -> bool {
    let Some(hex) = digest.strip_prefix("sha256:") else {
        return false;
    };
    hex.len() == 64
        && hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Debug, thiserror::Error)]
pub enum DeliveryParseError {
    #[error("summary delivery is not JSON: {0}")]
    NotJson(String),
    #[error("summary delivery miss: {0}")]
    Miss(String),
}

/// Parse one delivery body, checking the shape the sink serves: version 2, a
/// nonblank summary, a nonempty kept window, and a well-formed input digest.
pub fn parse_summary_delivery(body: &str) -> Result<SummaryDelivery, DeliveryParseError> {
    let delivery: SummaryDelivery = serde_json::from_str(body)
        .map_err(|error| DeliveryParseError::NotJson(error.to_string()))?;
    if delivery.v != 2 {
        return Err(DeliveryParseError::Miss(format!(
            "unsupported version {}",
            delivery.v
        )));
    }
    if delivery.summary.trim().is_empty() {
        return Err(DeliveryParseError::Miss("summary must be nonblank".into()));
    }
    if delivery.messages.is_empty() {
        return Err(DeliveryParseError::Miss(
            "messages must keep at least one turn".into(),
        ));
    }
    if !valid_digest_shape(&delivery.input_digest) {
        return Err(DeliveryParseError::Miss(
            "inputDigest must be sha256:<64 lowercase hex>".into(),
        ));
    }
    Ok(delivery)
}

/// The compaction sink: one digest-proved POST per fresh summary, mirroring
/// the outlet proof scheme (`x-timestamp` + `x-digest`, HMAC-SHA3-512) via
/// `digest_proof`. A duplicate POST is idempotent at the sink, so the
/// consumer redelivers on failure and lets the queue retry.
#[derive(Clone, Debug)]
pub struct SummarySink {
    url: String,
    secret: String,
    http: reqwest::Client,
    timeout: Duration,
}

impl SummarySink {
    pub fn new(url: &str, secret: &str) -> Self {
        Self {
            url: url.into(),
            secret: secret.into(),
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("the sink HTTP client builds"),
            timeout: SINK_POST_TIMEOUT,
        }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// The proof plus body for a delivery at one timestamp: the unit-test
    /// seam for the wire shape without touching the network.
    pub fn request_parts(
        &self,
        delivery: &SummaryDelivery,
        timestamp_seconds: u64,
    ) -> (DigestProof, Vec<u8>) {
        let raw = serde_json::to_vec(delivery).expect("a summary delivery serializes");
        let proof = build_digest_proof(&self.secret, &raw, timestamp_seconds);
        (proof, raw)
    }

    /// POST one delivery; any transport error or non-2xx status is an error
    /// and the caller leaves the job for redelivery.
    pub async fn deliver(&self, delivery: &SummaryDelivery) -> Result<(), SinkError> {
        let (proof, raw) = self.request_parts(delivery, crate::digest_proof::now_seconds());
        let response = self
            .http
            .post(&self.url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(TIMESTAMP_HEADER, &proof.timestamp)
            .header(DIGEST_HEADER, &proof.digest)
            .timeout(self.timeout)
            .body(raw)
            .send()
            .await
            .map_err(|error| SinkError::Transport(error.to_string()))?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            return Ok(());
        }
        tracing::warn!(status, url = %self.url, "summary sink refused the delivery");
        Err(SinkError::Status(status))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    #[error("sink POST transport failed: {0}")]
    Transport(String),
    #[error("sink POST refused: http {0}")]
    Status(u16),
}

/// The settle-time publisher: mints one job per settled attempt and enqueues
/// it on the postprocess queue, claim-checking oversize bodies through the
/// shared S3 bucket. Every failure logs and continues — the settle is never
/// gated on the postprocess feed, the same best-effort rule as the trace
/// export.
#[derive(Clone)]
pub struct PostprocessPublisher {
    fabric: crate::sqs::SqsFabric,
    store: Option<crate::claim_check::ClaimCheckStore>,
}

impl PostprocessPublisher {
    pub fn new(
        fabric: crate::sqs::SqsFabric,
        store: Option<crate::claim_check::ClaimCheckStore>,
    ) -> Self {
        Self { fabric, store }
    }

    pub fn queue_url(&self) -> &str {
        self.fabric.queue_url()
    }

    /// Enqueues one settled attempt's job. Logs and returns on every
    /// failure: the caller settles without a postprocess feed, like the
    /// source.
    pub async fn publish(&self, envelope: &Envelope, outcome: &CallbackBody) {
        let now_ms = crate::record::now_ms();
        let claim_id = uuid::Uuid::new_v4().simple().to_string();
        let job = mint_job(envelope, outcome, now_ms);
        match encode_job(&job, &claim_id) {
            Ok(QueuedJob::Inline(body)) => {
                if let Err(error) = self.fabric.send(&body).await {
                    tracing::error!(%error, "postprocess enqueue failed — settle proceeds without it");
                }
            }
            Ok(QueuedJob::ClaimCheck { key, body }) => {
                let Some(store) = &self.store else {
                    tracing::error!(
                        key,
                        bytes = body.len(),
                        "postprocess job past the inline bound with no claim-check bucket — settle proceeds without it"
                    );
                    return;
                };
                let cancel = tokio_util::sync::CancellationToken::new();
                if let Err(error) = store.put(&key, body.clone().into_bytes(), &cancel).await {
                    tracing::error!(%error, key, "postprocess claim-check upload failed — settle proceeds without it");
                    return;
                }
                let pointer = PostprocessClaimPointer::new(store.bucket(), &claim_id, &job, &body);
                let pointer_body =
                    serde_json::to_string(&pointer).expect("a claim pointer serializes");
                if let Err(error) = self.fabric.send(&pointer_body).await {
                    tracing::error!(%error, "postprocess pointer enqueue failed — settle proceeds without it");
                }
            }
            Err(PostprocessError::TooLarge { .. }) => {
                // `encode_job` already logged the drop; the settle proceeds.
            }
        }
    }
}

/// The hermetic compaction-sink outlet: an in-memory conversation store
/// behind the deferred sink routes, so the consumer can be exercised
/// without a real sink. `tessera simulate` merges these routes into its
/// loopback outlet app. Conversations are keyed by agent + interface
/// (ADR-0001); the single-segment id is `agentId:interfaceId`.
#[derive(Clone, Debug, Default)]
pub struct LoopbackSink {
    secret: String,
    conversations:
        std::sync::Arc<tokio::sync::Mutex<std::collections::HashMap<String, AgentContext>>>,
}

/// Bodies past this are refused with 413, mirroring the queue's inline
/// bound on the sink side.
pub const LOOPBACK_SINK_MAX_BODY_BYTES: usize = SQS_INLINE_BYTES;

impl LoopbackSink {
    pub fn new(secret: &str) -> Self {
        Self {
            secret: secret.into(),
            conversations: std::sync::Arc::new(tokio::sync::Mutex::new(
                std::collections::HashMap::new(),
            )),
        }
    }

    fn key(agent_id: &str, interface_id: &str) -> String {
        format!("{agent_id}:{interface_id}")
    }

    /// The stored conversation for one agent + interface pair, if a delivery
    /// landed for it.
    pub async fn get(&self, agent_id: &str, interface_id: &str) -> Option<AgentContext> {
        self.conversations
            .lock()
            .await
            .get(&Self::key(agent_id, interface_id))
            .cloned()
    }

    /// Every stored pair with its message count, sorted for stable reads.
    pub async fn list(&self) -> Vec<(String, String, usize)> {
        let mut out: Vec<(String, String, usize)> = self
            .conversations
            .lock()
            .await
            .iter()
            .map(|(key, context)| {
                let (agent_id, interface_id) = key
                    .split_once(':')
                    .map(|(agent, interface)| (agent.to_owned(), interface.to_owned()))
                    .unwrap_or((key.clone(), String::new()));
                (agent_id, interface_id, context.messages.len())
            })
            .collect();
        out.sort();
        out
    }

    /// The deferred sink routes: `GET /conversations`, `GET
    /// /conversations/{agent_id}/{interface_id}` (plus the single-segment
    /// `GET /conversations/{id}` alias), and the digest-proved `POST
    /// /postprocess`. State-generic so it merges into any router: handlers
    /// close over a clone instead of taking `State`. Merge ahead of any
    /// fallback: the sink routes take precedence.
    pub fn router<S>(&self) -> axum::Router<S>
    where
        S: Clone + Send + Sync + 'static,
    {
        use axum::extract::Path;
        use axum::http::{HeaderMap, StatusCode};
        use axum::response::IntoResponse as _;
        let sink = self.clone();
        let listed = sink.clone();
        let paired = sink.clone();
        let singled = sink.clone();
        let posted = sink;
        axum::Router::new()
            .route(
                "/conversations",
                axum::routing::get(move || {
                    let listed = listed.clone();
                    async move {
                        let listed: Vec<serde_json::Value> = listed
                            .list()
                            .await
                            .into_iter()
                            .map(|(agent_id, interface_id, message_count)| {
                                serde_json::json!({
                                    "agentId": agent_id,
                                    "interfaceId": interface_id,
                                    "messageCount": message_count,
                                })
                            })
                            .collect();
                        axum::Json(listed).into_response()
                    }
                }),
            )
            .route(
                "/conversations/{agent_id}/{interface_id}",
                axum::routing::get(
                    move |Path((agent_id, interface_id)): Path<(String, String)>| {
                        let paired = paired.clone();
                        async move {
                            match paired.get(&agent_id, &interface_id).await {
                                Some(context) => axum::Json(context).into_response(),
                                None => StatusCode::NOT_FOUND.into_response(),
                            }
                        }
                    },
                ),
            )
            .route(
                "/conversations/{id}",
                axum::routing::get(move |Path(id): Path<String>| {
                    let singled = singled.clone();
                    async move {
                        let Some((agent_id, interface_id)) = id.split_once(':') else {
                            return StatusCode::NOT_FOUND.into_response();
                        };
                        match singled.get(agent_id, interface_id).await {
                            Some(context) => axum::Json(context).into_response(),
                            None => StatusCode::NOT_FOUND.into_response(),
                        }
                    }
                }),
            )
            .route(
                "/postprocess",
                axum::routing::post(move |headers: HeaderMap, body: axum::body::Bytes| {
                    let posted = posted.clone();
                    async move {
                        if body.len() > LOOPBACK_SINK_MAX_BODY_BYTES {
                            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
                        }
                        let timestamp = headers
                            .get(TIMESTAMP_HEADER)
                            .and_then(|value| value.to_str().ok());
                        let digest = headers
                            .get(DIGEST_HEADER)
                            .and_then(|value| value.to_str().ok());
                        if !crate::digest_proof::verify_digest_proof(
                            &posted.secret,
                            &body,
                            timestamp,
                            digest,
                            crate::digest_proof::now_seconds(),
                        ) {
                            return StatusCode::FORBIDDEN.into_response();
                        }
                        let raw = match String::from_utf8(body.to_vec()) {
                            Ok(raw) => raw,
                            Err(_) => {
                                return StatusCode::BAD_REQUEST.into_response();
                            }
                        };
                        let delivery = match parse_summary_delivery(&raw) {
                            Ok(delivery) => delivery,
                            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
                        };
                        posted.conversations.lock().await.insert(
                            Self::key(&delivery.agent_id, &delivery.interface_id),
                            AgentContext {
                                summary: delivery.summary,
                                messages: delivery.messages,
                            },
                        );
                        axum::Json(serde_json::json!({"ok": true})).into_response()
                    }
                }),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest_proof::verify_digest_proof;

    fn test_envelope_with_reply_to() -> Envelope {
        let wire = serde_json::json!({
            "v": 1,
            "agentId": "agent-7",
            "interfaceId": "web",
            "messageText": "hello there",
            "messageId": "msg-1",
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-18T10:00:00.000Z",
            "replyTo": {"url": "https://cb.example/hook", "secret": "s3cr3t-s3cr3t-s3cr3t"},
        });
        crate::envelope::validate_envelope(&wire, &[]).expect("the fixture is valid")
    }

    fn test_outcome(envelope: &Envelope) -> CallbackBody {
        CallbackBody::delivered(envelope, "hi back".into(), Default::default())
    }

    fn stored_context(pairs: usize) -> AgentContext {
        let mut messages = Vec::new();
        for index in 0..pairs {
            messages.push(ContextMessage {
                role: ContextRole::Human,
                text: format!("question {index}"),
            });
            messages.push(ContextMessage {
                role: ContextRole::Ai,
                text: format!("answer {index}"),
            });
        }
        AgentContext {
            summary: String::new(),
            messages,
        }
    }

    #[test]
    fn mint_strips_reply_to_but_keeps_identity() {
        let envelope = test_envelope_with_reply_to();
        assert!(envelope.reply_to().is_some(), "fixture carries replyTo");
        let job = mint_job(&envelope, &test_outcome(&envelope), 1_700_000_000_000);
        assert_eq!(job.version, 1);
        assert!(
            job.envelope.get("replyTo").is_none(),
            "mint redacts replyTo"
        );
        assert_eq!(job.envelope["messageId"], Value::String("msg-1".into()));
        assert_eq!(job.outcome.message_id, "msg-1");
    }

    #[test]
    fn small_jobs_ride_inline_and_parse_back() {
        let envelope = test_envelope_with_reply_to();
        let job = mint_job(&envelope, &test_outcome(&envelope), 42);
        let QueuedJob::Inline(body) = encode_job(&job, "claim-1").expect("small jobs inline")
        else {
            panic!("small jobs must ride inline");
        };
        assert!(!is_claim_check_body(&body));
        let parsed = parse_postprocess_job(&body).expect("minted jobs parse");
        assert_eq!(parsed, job);
    }

    #[test]
    fn past_one_mibi_jobs_offload_under_the_postprocess_prefix() {
        let envelope = test_envelope_with_reply_to();
        let mut outcome = test_outcome(&envelope);
        outcome.reply_text = Some("x".repeat(SQS_INLINE_BYTES + 8));
        let job = mint_job(&envelope, &outcome, 42);
        let QueuedJob::ClaimCheck { key, body } =
            encode_job(&job, "claim-9").expect("big jobs offload")
        else {
            panic!("past-inline jobs must offload");
        };
        assert_eq!(key, "gordon-postprocess/claim-9.json");
        let pointer = PostprocessClaimPointer::new("bucket-1", "claim-9", &job, &body);
        assert_eq!(pointer.key, key);
        assert!(pointer.bytes > SQS_INLINE_BYTES);
        let pointer_body = serde_json::to_string(&pointer).expect("pointer serializes");
        assert!(is_claim_check_body(&pointer_body));
        assert!(matches!(
            parse_postprocess_job(&pointer_body),
            Err(JobParseError::IsClaimPointer)
        ));
        let parsed = parse_claim_pointer(&pointer_body).expect("pointer parses");
        assert_eq!(parsed, pointer);
    }

    #[test]
    fn past_the_cap_jobs_error() {
        let envelope = test_envelope_with_reply_to();
        let mut outcome = test_outcome(&envelope);
        outcome.reply_text = Some("x".repeat(POSTPROCESS_CLAIM_CHECK_MAX_BODY_BYTES + 1));
        let job = mint_job(&envelope, &outcome, 42);
        assert!(matches!(
            encode_job(&job, "claim-big"),
            Err(PostprocessError::TooLarge { .. })
        ));
    }

    #[test]
    fn job_parse_rejects_reply_to_and_versions() {
        let envelope = test_envelope_with_reply_to();
        let job = mint_job(&envelope, &test_outcome(&envelope), 42);
        let mut raw = serde_json::to_value(&job).expect("job serializes");
        raw["envelope"]["replyTo"] =
            serde_json::json!({"url": "https://evil.example/", "secret": "x"});
        assert!(matches!(
            parse_postprocess_job(&serde_json::to_string(&raw).unwrap()),
            Err(JobParseError::Miss(_))
        ));
        let mut versioned = serde_json::to_value(&job).expect("job serializes");
        versioned["version"] = serde_json::json!(2);
        assert!(matches!(
            parse_postprocess_job(&serde_json::to_string(&versioned).unwrap()),
            Err(JobParseError::Miss(_))
        ));
        assert!(matches!(
            parse_postprocess_job("{nope"),
            Err(JobParseError::NotJson(_))
        ));
    }

    #[test]
    fn sink_request_proof_verifies_like_the_outlet_scheme() {
        let context = stored_context(30);
        let split = split_for_compaction(&context, 20).expect("tripped context splits");
        let delivery = build_summary_delivery(
            "agent-7",
            "web",
            "msg-1",
            &context.summary,
            &split,
            "a fresh summary",
            Outcome::Delivered,
            1_700_000_000_000,
            Some("gen-1"),
            None,
        );
        assert_eq!(delivery.v, 2);
        assert_eq!(delivery.anchor_index, split.anchor_index);
        assert_eq!(delivery.compacted_count, split.evicted.len());
        assert_eq!(delivery.messages, split.kept);
        assert!(delivery.input_digest.starts_with("sha256:"));
        let sink = SummarySink::new("https://sink.example/compact", "topsecret");
        let timestamp = 1_700_000_100;
        let (proof, raw) = sink.request_parts(&delivery, timestamp);
        assert_eq!(proof.timestamp, timestamp.to_string());
        assert!(verify_digest_proof(
            "topsecret",
            &raw,
            Some(&proof.timestamp),
            Some(&proof.digest),
            timestamp,
        ));
        let mut tampered = raw.clone();
        tampered.push(b' ');
        assert!(!verify_digest_proof(
            "topsecret",
            &tampered,
            Some(&proof.timestamp),
            Some(&proof.digest),
            timestamp,
        ));
        let parsed =
            parse_summary_delivery(&String::from_utf8(raw).unwrap()).expect("deliveries parse");
        assert_eq!(parsed, delivery);
    }

    #[test]
    fn gate_trips_on_tokens_messages_or_both() {
        let token_config = CompactionGateConfig {
            keep_messages: 2,
            token_threshold: 10,
            message_threshold: usize::MAX,
        };
        let mut context = stored_context(2);
        context.messages[0].text = "y".repeat(400);
        let decision = compaction_gate(&context, &token_config);
        assert!(matches!(
            decision,
            CompactionGateDecision::Compact {
                reason: GateTrigger::Tokens,
                ..
            }
        ));

        let message_config = CompactionGateConfig {
            keep_messages: 20,
            token_threshold: usize::MAX,
            message_threshold: 3,
        };
        let context = stored_context(30);
        let decision = compaction_gate(&context, &message_config);
        match decision {
            CompactionGateDecision::Compact {
                reason: GateTrigger::Messages,
                message_count,
                estimated_tokens,
                split,
            } => {
                assert_eq!(message_count, 60);
                assert!(estimated_tokens > 0);
                assert_eq!(split.anchor_index, 40);
                assert_eq!(split.evicted.len(), 40);
                assert_eq!(split.kept.len(), 20);
                assert_eq!(split.kept[0].role, ContextRole::Human);
            }
            other => panic!("message trip must compact, got {other:?}"),
        }

        let both_config = CompactionGateConfig {
            keep_messages: 20,
            token_threshold: 10,
            message_threshold: 3,
        };
        let decision = compaction_gate(&stored_context(30), &both_config);
        assert!(matches!(
            decision,
            CompactionGateDecision::Compact {
                reason: GateTrigger::Both,
                ..
            }
        ));
    }

    #[test]
    fn gate_skips_below_threshold_and_on_empty_prefix() {
        let decision = compaction_gate(&stored_context(2), &CompactionGateConfig::default());
        assert!(matches!(
            decision,
            CompactionGateDecision::Skip {
                reason: SkipReason::BelowThreshold,
                ..
            }
        ));

        let hair_trigger = CompactionGateConfig {
            keep_messages: 20,
            token_threshold: 0,
            message_threshold: 0,
        };
        let decision = compaction_gate(&stored_context(2), &hair_trigger);
        assert!(
            matches!(
                decision,
                CompactionGateDecision::Skip {
                    reason: SkipReason::EmptyPrefix,
                    ..
                }
            ),
            "a tripped gate with no compactable prefix skips"
        );
    }

    #[test]
    fn budgets_match_the_source_factors() {
        assert_eq!(compaction_target_words(8_000), 6_000);
        assert_eq!(DEFAULT_COMPACTION_SUMMARY_TARGET_TOKENS, 8_000);
        assert_eq!(job_deadline_at(30, 1_000_000), 1_000_000);
        assert!(delete_gate(false, false));
        assert!(!delete_gate(true, false));
        assert!(delete_gate(true, true));
    }

    async fn loopback_sink(status: u16) -> (SummarySink, tokio::task::JoinHandle<Vec<u8>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback binds");
        let address = listener.local_addr().expect("loopback has an address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("one connection");
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let mut head = Vec::new();
            loop {
                let mut chunk = [0u8; 1024];
                let read = stream.read(&mut chunk).await.expect("request reads");
                head.extend_from_slice(&chunk[..read]);
                if head.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let header_end = head
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .expect("headers end")
                + 4;
            let headers =
                String::from_utf8(head[..header_end].to_vec()).expect("headers are ASCII");
            let length: usize = headers
                .lines()
                .find_map(|line| {
                    line.strip_prefix("content-length:")
                        .or_else(|| line.strip_prefix("Content-Length:"))
                        .map(|value| value.trim().parse().expect("length parses"))
                })
                .expect("a content length");
            let mut body = head[header_end..].to_vec();
            while body.len() < length {
                let mut chunk = vec![0u8; length - body.len()];
                let read = stream.read(&mut chunk).await.expect("body reads");
                body.extend_from_slice(&chunk[..read]);
            }
            let reason = if (200..300).contains(&status) {
                "OK"
            } else {
                "Error"
            };
            let response = format!(
                "HTTP/1.1 {status} {reason}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("response writes");
            let mut raw = headers.into_bytes();
            raw.extend_from_slice(&body);
            raw
        });
        (
            SummarySink::new(&format!("http://{address}/compact"), "loopback-secret"),
            server,
        )
    }

    fn header_value(raw: &[u8], name: &str) -> String {
        let text = String::from_utf8_lossy(raw);
        text.lines()
            .find_map(|line| {
                let (key, value) = line.split_once(':')?;
                (key.trim().eq_ignore_ascii_case(name)).then(|| value.trim().to_owned())
            })
            .unwrap_or_else(|| panic!("{name} header rides the sink POST"))
    }

    #[tokio::test]
    async fn sink_posts_the_digest_proved_payload() {
        let context = stored_context(30);
        let split = split_for_compaction(&context, 20).expect("tripped context splits");
        let delivery = build_summary_delivery(
            "agent-7",
            "web",
            "msg-1",
            &context.summary,
            &split,
            "a fresh summary",
            Outcome::Delivered,
            1_700_000_000_000,
            None,
            None,
        );
        let (sink, server) = loopback_sink(200).await;
        sink.deliver(&delivery).await.expect("2xx delivers");
        let raw = server.await.expect("server joins");
        let timestamp = header_value(&raw, "x-timestamp");
        let digest = header_value(&raw, "x-digest");
        let body = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|index| raw[index + 4..].to_vec())
            .expect("a body rides the POST");
        assert!(verify_digest_proof(
            "loopback-secret",
            &body,
            Some(&timestamp),
            Some(&digest),
            timestamp.parse().expect("numeric timestamp"),
        ));
        let parsed = parse_summary_delivery(&String::from_utf8(body).unwrap())
            .expect("the POST body is the delivery");
        assert_eq!(parsed.summary, "a fresh summary");
    }

    #[tokio::test]
    async fn sink_refusals_error_for_redelivery() {
        let context = stored_context(30);
        let split = split_for_compaction(&context, 20).expect("tripped context splits");
        let delivery = build_summary_delivery(
            "agent-7",
            "web",
            "msg-1",
            &context.summary,
            &split,
            "a fresh summary",
            Outcome::Delivered,
            1_700_000_000_000,
            None,
            None,
        );
        let (sink, server) = loopback_sink(500).await;
        assert!(matches!(
            sink.deliver(&delivery).await,
            Err(SinkError::Status(500))
        ));
        server.await.expect("server joins");
    }
}
