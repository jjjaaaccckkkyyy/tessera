//! Server-owned Agent context backed by DynamoDB (ADR-0001, ADR-0008):
//! one epoch-isolated item group per `agentId` + `sessionId`:
//! - `SK = "META"` holds `{summary, epoch, revision, head_seq, tail_seq, expires_at, min_item_ttl_at}`
//! - `SK = "MSG#<20-digit-epoch>#<20-digit-seq>#<6-digit-chunk>"` holds `{role, text, chunk_idx, chunk_count, expires_at}`
//!
//! Why this layout:
//! - Partitioning turns across sort-key items avoids DynamoDB's 400 KiB item limit
//!   on >200-turn conversations while chunking turns at `CONTEXT_MAX_TURN_CHUNK_BYTES`
//!   handles individual turns > 400 KiB inside one atomic `TransactWriteItems`.
//! - `append_delivered_context` commits `META` sequence allocation and turn chunk writes in a
//!   single `TransactWriteItems` transaction, eliminating sequence holes and torn writes.
//! - Embedding `epoch` in message sort keys and starting `revision` at a fresh non-zero
//!   `u64` prevents ABA across both read-path expiry resets and background TTL reaps.
//! - Read paths enforce `META.expires_at > now` and re-verify `META` after multi-page
//!   queries so paginated reads never tear across concurrent compaction or expiry resets.
//! - Turn items carry a longer `expires_at` (`>= min_item_ttl_at > META.expires_at`)
//!   that refreshes lazily before `new_ttl >= min_item_ttl_at`, so live turns never
//!   expire while `META` is active and idle partitions still reap via DynamoDB TTL.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, DeleteRequest, KeySchemaElement, KeyType,
    Put, ReturnValue, ScalarAttributeType, TimeToLiveSpecification, TransactWriteItem, Update,
    WriteRequest,
};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use tessera_core::envelope::Envelope;
use tessera_core::keys::Keys;
use tessera_core::outlet::{CallbackBody, Outcome};

/// Idle expiry refreshed by every append and compaction: 30 days.
pub const CONTEXT_IDLE_TTL_SECONDS: u64 = 30 * 24 * 60 * 60;
/// The rolling message cap. Enforced by compaction, never by writes.
pub const CONTEXT_MESSAGE_CAP: usize = 200;
/// Default DynamoDB table name for Tessera context and auth state.
pub const DEFAULT_CONTEXT_TABLE_NAME: &str = "tessera-context";
/// Maximum UTF-8 bytes per `MSG#` DynamoDB item, leaving >100 KiB headroom under
/// DynamoDB's 400 KiB single-item limit for keys and metadata attributes.
pub const CONTEXT_MAX_TURN_CHUNK_BYTES: usize = 300 * 1024;
/// Maximum combined UTF-8 bytes for one `(human, ai)` pair so `META` plus all
/// turn chunks fit comfortably within DynamoDB's 4 MiB / 100-item `TransactWriteItems` cap.
pub const CONTEXT_MAX_PAIR_BYTES: usize = 3 * 1024 * 1024;
/// Maximum UTF-8 bytes for a compaction `summary` stored on `META`, keeping
/// `META` safely below DynamoDB's 400 KiB single-item ceiling.
pub const CONTEXT_MAX_SUMMARY_BYTES: usize = 300 * 1024;

const META_SK: &str = "META";
const MSG_SK_PREFIX: &str = "MSG#";
const MAX_CHUNK_IDX: usize = 999_999;
const MAX_TX_ATTEMPTS: usize = 24;
const MAX_READ_ATTEMPTS: usize = 8;
const TTL_REFRESH_CONCURRENCY: usize = 16;

/// Who spoke one stored turn. Serializes as the assembler's `"human"`/`"ai"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ContextRole {
    Human,
    Ai,
}

impl ContextRole {
    /// The assembler wire name this role serializes as.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Human => "human",
            Self::Ai => "ai",
        }
    }

    fn from_wire(raw: &str) -> Option<Self> {
        match raw {
            "human" => Some(Self::Human),
            "ai" => Some(Self::Ai),
            _ => None,
        }
    }
}

/// One replayable turn of Agent context.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextMessage {
    pub role: ContextRole,
    pub text: String,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// The stored conversation state: a compaction-written summary, the recent
/// turns, and a monotonic compaction revision used for optimistic concurrency
/// (CAS) in `compact_rewrite_context`. Empty is `{"summary":"","messages":[]}`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentContext {
    pub summary: String,
    pub messages: Vec<ContextMessage>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub revision: u64,
}

impl AgentContext {
    pub fn empty() -> Self {
        Self::default()
    }
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Session-scoped partition key for server-owned Agent context.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct ContextKey {
    pub agent_id: String,
    pub session_id: String,
}

impl ContextKey {
    pub fn new(agent_id: impl Into<String>, session_id: impl Into<String>) -> Self {
        Self {
            agent_id: agent_id.into(),
            session_id: session_id.into(),
        }
    }
}

/// Hydrated Agent context plus partition metadata returned by [`ContextLoader::load`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LoadedContext {
    pub key: ContextKey,
    pub context: AgentContext,
    pub epoch: Option<u64>,
    pub loaded_at_ms: u64,
}

impl LoadedContext {
    pub fn empty(key: ContextKey) -> Self {
        Self {
            key,
            context: AgentContext::empty(),
            epoch: None,
            loaded_at_ms: crate::record::now_ms(),
        }
    }
}

/// Object-safe seam for post-SQS Agent context hydration in the worker Drain.
pub trait ContextLoader: Send + Sync {
    fn load<'a>(
        &'a self,
        key: &'a ContextKey,
    ) -> BoxFuture<'a, Result<LoadedContext, ContextError>>;
}

/// Outcome of an optimistic-concurrency compaction rewrite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactRewriteOutcome {
    /// Rewrite landed and incremented `revision`; value is kept message count.
    Rewritten(u64),
    /// Key was absent or expired between load and rewrite; nothing changed.
    Missing,
    /// Another compactor already incremented `revision` since load; aborted
    /// without dropping messages.
    StaleRevision,
}

#[derive(Debug, thiserror::Error)]
pub enum ContextError {
    /// The store could not be reached or rejected a documented bound. Callers
    /// must treat this as "unknown", never as a new conversation.
    #[error("context store unavailable: {0}")]
    Unavailable(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MetaRecord {
    summary: String,
    epoch: u64,
    revision: u64,
    head_seq: u64,
    tail_seq: u64,
    expires_at: u64,
    min_item_ttl_at: u64,
}

struct TurnChunk {
    epoch: u64,
    seq: u64,
    chunk_idx: usize,
    chunk_count: usize,
    role: ContextRole,
    text: String,
}

fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

static UNIQUE_NONCE: AtomicU64 = AtomicU64::new(0);

/// Generates a non-zero `u64` within IEEE-754 safe integer range (`<= 2^53 - 1`)
/// for fresh epochs and revisions so even physically reaped partitions never
/// collide with an earlier `revision = 0`.
fn fresh_unique_u64() -> u64 {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let seq = UNIQUE_NONCE.fetch_add(1, Ordering::Relaxed);
    let rand_bits = uuid::Uuid::new_v4().as_u128() as u64;
    let low_20 = (rand_bits ^ seq) & ((1 << 20) - 1);
    let candidate = ((secs & ((1 << 32) - 1)) << 20) | low_20;
    candidate.max(1)
}

fn item_ttl_for(now: u64, idle_ttl_seconds: u64) -> u64 {
    now.saturating_add(idle_ttl_seconds.saturating_mul(2))
        .saturating_add(1)
}

fn msg_sk_chunk(epoch: u64, seq: u64, chunk_idx: usize) -> String {
    format!("{MSG_SK_PREFIX}{epoch:020}#{seq:020}#{chunk_idx:06}")
}

fn msg_sk_start(epoch: u64, seq: u64) -> String {
    msg_sk_chunk(epoch, seq, 0)
}

fn msg_sk_end(epoch: u64, seq: u64) -> String {
    msg_sk_chunk(epoch, seq, MAX_CHUNK_IDX)
}

fn msg_sk_epoch_max(epoch: u64) -> String {
    msg_sk_end(epoch, u64::MAX)
}

fn parse_msg_key(sk: &str) -> Option<(u64, u64, usize)> {
    let rest = sk.strip_prefix(MSG_SK_PREFIX)?;
    let mut parts = rest.split('#');
    let epoch = parts.next()?.parse::<u64>().ok()?;
    let seq = parts.next()?.parse::<u64>().ok()?;
    let chunk_idx = parts.next()?.parse::<usize>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((epoch, seq, chunk_idx))
}

fn attr_s<'a>(item: &'a HashMap<String, AttributeValue>, key: &str) -> Option<&'a str> {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
}

fn attr_u64(item: &HashMap<String, AttributeValue>, key: &str) -> Option<u64> {
    item.get(key)
        .and_then(|v| v.as_n().ok())
        .and_then(|s| s.parse::<u64>().ok())
}

fn parse_meta(item: &HashMap<String, AttributeValue>) -> Option<MetaRecord> {
    let summary = attr_s(item, "summary")?.to_owned();
    let epoch = attr_u64(item, "epoch").filter(|&v| v > 0)?;
    let revision = attr_u64(item, "revision").filter(|&v| v > 0)?;
    let head_seq = attr_u64(item, "head_seq")?;
    let tail_seq = attr_u64(item, "tail_seq")?;
    if tail_seq < head_seq {
        return None;
    }
    let expires_at = attr_u64(item, "expires_at")?;
    let min_item_ttl_at = attr_u64(item, "min_item_ttl_at").unwrap_or(expires_at);
    Some(MetaRecord {
        summary,
        epoch,
        revision,
        head_seq,
        tail_seq,
        expires_at,
        min_item_ttl_at,
    })
}

fn parse_turn_chunk(item: &HashMap<String, AttributeValue>) -> Option<TurnChunk> {
    let sk = attr_s(item, "sk")?;
    let (epoch, seq, sk_chunk_idx) = parse_msg_key(sk)?;
    let role = ContextRole::from_wire(attr_s(item, "role")?)?;
    let text = attr_s(item, "text")?.to_owned();
    let chunk_idx = attr_u64(item, "chunk_idx")
        .and_then(|v| usize::try_from(v).ok())
        .unwrap_or(sk_chunk_idx);
    if chunk_idx != sk_chunk_idx {
        return None;
    }
    let chunk_count = attr_u64(item, "chunk_count")
        .and_then(|v| usize::try_from(v).ok())
        .unwrap_or(1);
    if chunk_count == 0 || chunk_idx >= chunk_count {
        return None;
    }
    Some(TurnChunk {
        epoch,
        seq,
        chunk_idx,
        chunk_count,
        role,
        text,
    })
}

fn split_text_chunks(text: &str, max_bytes: usize) -> Vec<&str> {
    if text.is_empty() {
        return vec![""];
    }
    let step = max_bytes.max(4);
    let mut chunks = Vec::with_capacity(text.len().div_ceil(step));
    let mut rest = text;
    while !rest.is_empty() {
        if rest.len() <= step {
            chunks.push(rest);
            break;
        }
        let mut end = step;
        while end > 0 && !rest.is_char_boundary(end) {
            end -= 1;
        }
        debug_assert!(end > 0);
        chunks.push(&rest[..end]);
        rest = &rest[end..];
    }
    chunks
}

fn validate_pair_bounds(human: &str, ai: &str) -> Result<(), ContextError> {
    let total = human.len().saturating_add(ai.len());
    if total > CONTEXT_MAX_PAIR_BYTES {
        return Err(ContextError::Unavailable(format!(
            "context turn pair exceeds {CONTEXT_MAX_PAIR_BYTES} byte limit ({total} bytes)"
        )));
    }
    Ok(())
}

fn validate_summary_bounds(summary: &str) -> Result<(), ContextError> {
    if summary.len() > CONTEXT_MAX_SUMMARY_BYTES {
        return Err(ContextError::Unavailable(format!(
            "context summary exceeds {CONTEXT_MAX_SUMMARY_BYTES} byte limit ({} bytes)",
            summary.len()
        )));
    }
    Ok(())
}

fn is_update_conditional_check_failed(err: &SdkError<UpdateItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(service_err.err(), UpdateItemError::ConditionalCheckFailedException(_))
    )
}

fn is_update_retryable_conflict(err: &SdkError<UpdateItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(
                service_err.err(),
                UpdateItemError::TransactionConflictException(_)
                    | UpdateItemError::ProvisionedThroughputExceededException(_)
                    | UpdateItemError::RequestLimitExceeded(_)
            )
    )
}

fn is_tx_retryable(err: &SdkError<TransactWriteItemsError>) -> bool {
    let SdkError::ServiceError(service_err) = err else {
        return false;
    };
    match service_err.err() {
        TransactWriteItemsError::TransactionInProgressException(_)
        | TransactWriteItemsError::ProvisionedThroughputExceededException(_)
        | TransactWriteItemsError::RequestLimitExceeded(_) => true,
        TransactWriteItemsError::TransactionCanceledException(canceled) => {
            canceled.cancellation_reasons().iter().any(|reason| {
                matches!(
                    reason.code(),
                    Some(
                        "ConditionalCheckFailed"
                            | "TransactionConflict"
                            | "ProvisionedThroughputExceeded"
                            | "ThrottlingException"
                    )
                )
            })
        }
        _ => false,
    }
}

async fn backoff_sleep(attempt: usize) {
    let base_ms = 4u64 << attempt.min(5);
    let jitter = (uuid::Uuid::new_v4().as_u128() as u64) % (base_ms / 2 + 1);
    tokio::time::sleep(Duration::from_millis(base_ms + jitter)).await;
}

/// Ensures the DynamoDB context table `(pk: S, sk: S)` exists with TTL enabled
/// on `expires_at`. Idempotent: ignores `ResourceInUseException`.
pub async fn ensure_context_table(
    client: &DynamoClient,
    table_name: &str,
) -> Result<(), ContextError> {
    let create = client
        .create_table()
        .table_name(table_name)
        .billing_mode(BillingMode::PayPerRequest)
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .map_err(|e| ContextError::Unavailable(e.to_string()))?,
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("sk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .map_err(|e| ContextError::Unavailable(e.to_string()))?,
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()
                .map_err(|e| ContextError::Unavailable(e.to_string()))?,
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("sk")
                .key_type(KeyType::Range)
                .build()
                .map_err(|e| ContextError::Unavailable(e.to_string()))?,
        )
        .send()
        .await;

    match create {
        Ok(_) => {}
        Err(SdkError::ServiceError(err)) if err.err().is_resource_in_use_exception() => {}
        Err(err) => return Err(ContextError::Unavailable(err.to_string())),
    }

    if let Err(err) = client
        .update_time_to_live()
        .table_name(table_name)
        .time_to_live_specification(
            TimeToLiveSpecification::builder()
                .enabled(true)
                .attribute_name("expires_at")
                .build()
                .map_err(|e| ContextError::Unavailable(e.to_string()))?,
        )
        .send()
        .await
    {
        // Repeated enablement returns ValidationException once TTL is active.
        log::debug!(table = table_name, err:%; "update_time_to_live ignored");
    }

    Ok(())
}

#[derive(Clone, Debug)]
struct MemPartition {
    summary: String,
    epoch: u64,
    revision: u64,
    head_seq: u64,
    tail_seq: u64,
    expires_at: u64,
    messages: BTreeMap<u64, ContextMessage>,
}

#[derive(Clone)]
enum ContextBackend {
    Dynamo {
        client: DynamoClient,
        table_name: String,
    },
    Memory {
        partitions: Arc<Mutex<HashMap<String, MemPartition>>>,
    },
    Unreachable {
        reason: String,
    },
}

#[derive(Clone)]
pub struct ContextStore {
    backend: ContextBackend,
    keys: Keys,
    idle_ttl_seconds: u64,
}

impl ContextStore {
    /// Production DynamoDB-backed context store.
    pub fn dynamodb(
        client: DynamoClient,
        table_name: impl Into<String>,
        keys: Keys,
        idle_ttl_seconds: u64,
    ) -> Self {
        Self {
            backend: ContextBackend::Dynamo {
                client,
                table_name: table_name.into(),
            },
            keys,
            idle_ttl_seconds: idle_ttl_seconds.max(1),
        }
    }

    /// Hermetic in-memory store with identical partition, CAS, bound, and read-path TTL semantics.
    pub fn memory(keys: Keys, idle_ttl_seconds: u64) -> Self {
        Self {
            backend: ContextBackend::Memory {
                partitions: Arc::new(Mutex::new(HashMap::new())),
            },
            keys,
            idle_ttl_seconds: idle_ttl_seconds.max(1),
        }
    }

    /// Store that always returns [`ContextError::Unavailable`]; used in outage tests.
    pub fn unreachable(reason: impl Into<String>) -> Self {
        Self {
            backend: ContextBackend::Unreachable {
                reason: reason.into(),
            },
            keys: Keys::with_prefix("tessera-unreachable:"),
            idle_ttl_seconds: 60,
        }
    }

    pub fn key_for_context(&self, key: &ContextKey) -> String {
        self.keys.context(&key.agent_id, &key.session_id)
    }

    pub fn key_for(&self, agent_id: &str, interface_id: &str) -> String {
        self.key_for_context(&ContextKey::new(agent_id, interface_id))
    }

    /// Loads the session-scoped conversation state with partition metadata.
    /// Missing, malformed, or expired contexts read as [`LoadedContext::empty`].
    /// Store outages propagate as [`ContextError::Unavailable`], never empty.
    pub async fn load_context(&self, key: &ContextKey) -> Result<LoadedContext, ContextError> {
        let pk = self.key_for_context(key);
        match &self.backend {
            ContextBackend::Unreachable { reason } => {
                Err(ContextError::Unavailable(reason.clone()))
            }
            ContextBackend::Memory { partitions } => {
                let now = now_epoch_secs();
                let guard = partitions.lock().expect("memory context lock");
                let Some(part) = guard.get(&pk) else {
                    return Ok(LoadedContext::empty(key.clone()));
                };
                if part.expires_at <= now {
                    return Ok(LoadedContext::empty(key.clone()));
                }
                let messages = part
                    .messages
                    .range((part.head_seq.saturating_add(1))..)
                    .map(|(_, msg)| msg.clone())
                    .collect();
                Ok(LoadedContext {
                    key: key.clone(),
                    context: AgentContext {
                        summary: part.summary.clone(),
                        messages,
                        revision: part.revision,
                    },
                    epoch: Some(part.epoch),
                    loaded_at_ms: crate::record::now_ms(),
                })
            }
            ContextBackend::Dynamo { client, table_name } => {
                load_dynamo(client, table_name, key, &pk).await
            }
        }
    }

    /// Loads the conversation state. Missing, malformed, or expired contexts
    /// read as empty. Store outages propagate as [`ContextError::Unavailable`],
    /// never empty.
    pub async fn load(
        &self,
        agent_id: &str,
        interface_id: &str,
    ) -> Result<AgentContext, ContextError> {
        self.load_context(&ContextKey::new(agent_id, interface_id))
            .await
            .map(|loaded| loaded.context)
    }

    /// Appends one delivered human/AI pair atomically via `TransactWriteItems`
    /// for `key` and refreshes the idle TTL. Never trims at 200 messages.
    /// Returns the live message count after the append.
    pub async fn append_delivered_context(
        &self,
        key: &ContextKey,
        human: &str,
        ai: &str,
    ) -> Result<u64, ContextError> {
        validate_pair_bounds(human, ai)?;
        let pk = self.key_for_context(key);

        match &self.backend {
            ContextBackend::Unreachable { reason } => {
                Err(ContextError::Unavailable(reason.clone()))
            }
            ContextBackend::Memory { partitions } => {
                let now = now_epoch_secs();
                let new_ttl = now.saturating_add(self.idle_ttl_seconds);
                let mut guard = partitions.lock().expect("memory context lock");
                let part = guard.entry(pk).or_insert_with(|| MemPartition {
                    summary: String::new(),
                    epoch: fresh_unique_u64(),
                    revision: fresh_unique_u64(),
                    head_seq: 0,
                    tail_seq: 0,
                    expires_at: new_ttl,
                    messages: BTreeMap::new(),
                });
                if part.expires_at <= now {
                    part.summary.clear();
                    part.epoch = fresh_unique_u64().max(part.epoch.saturating_add(1));
                    part.revision = fresh_unique_u64().max(part.revision.saturating_add(1));
                    part.head_seq = 0;
                    part.tail_seq = 0;
                    part.messages.clear();
                }
                part.expires_at = new_ttl;
                let seq_h = part.tail_seq.saturating_add(1);
                let seq_a = part.tail_seq.saturating_add(2);
                part.tail_seq = seq_a;
                part.messages.insert(
                    seq_h,
                    ContextMessage {
                        role: ContextRole::Human,
                        text: human.to_owned(),
                    },
                );
                part.messages.insert(
                    seq_a,
                    ContextMessage {
                        role: ContextRole::Ai,
                        text: ai.to_owned(),
                    },
                );
                Ok(part.tail_seq.saturating_sub(part.head_seq))
            }
            ContextBackend::Dynamo { client, table_name } => {
                append_dynamo(client, table_name, &pk, self.idle_ttl_seconds, human, ai).await
            }
        }
    }

    /// Appends one delivered human/AI pair atomically via `TransactWriteItems`
    /// and refreshes the idle TTL. Never trims at 200 messages. Returns the live
    /// message count after the append.
    pub async fn append_delivered(
        &self,
        agent_id: &str,
        interface_id: &str,
        human: &str,
        ai: &str,
    ) -> Result<u64, ContextError> {
        self.append_delivered_context(&ContextKey::new(agent_id, interface_id), human, ai)
            .await
    }

    /// Rewrites the summary and advances `head_seq` past the first `drop_first`
    /// live messages atomically for `key` when `revision == expected_revision`.
    pub async fn compact_rewrite_context(
        &self,
        key: &ContextKey,
        drop_first: u64,
        summary: &str,
        expected_revision: u64,
    ) -> Result<CompactRewriteOutcome, ContextError> {
        validate_summary_bounds(summary)?;
        let pk = self.key_for_context(key);

        match &self.backend {
            ContextBackend::Unreachable { reason } => {
                Err(ContextError::Unavailable(reason.clone()))
            }
            ContextBackend::Memory { partitions } => {
                let now = now_epoch_secs();
                let new_ttl = now.saturating_add(self.idle_ttl_seconds);
                let mut guard = partitions.lock().expect("memory context lock");
                let Some(part) = guard.get_mut(&pk) else {
                    return Ok(CompactRewriteOutcome::Missing);
                };
                if part.expires_at <= now {
                    return Ok(CompactRewriteOutcome::Missing);
                }
                if part.revision != expected_revision {
                    return Ok(CompactRewriteOutcome::StaleRevision);
                }
                let drop_n = usize::try_from(drop_first).unwrap_or(usize::MAX);
                let evicted_seqs: Vec<u64> = part
                    .messages
                    .range((part.head_seq.saturating_add(1))..)
                    .take(drop_n)
                    .map(|(seq, _)| *seq)
                    .collect();
                if let Some(&last_seq) = evicted_seqs.last() {
                    part.head_seq = last_seq;
                }
                for seq in evicted_seqs {
                    part.messages.remove(&seq);
                }
                part.summary = summary.to_owned();
                part.revision = part.revision.saturating_add(1);
                part.expires_at = new_ttl;
                let kept = part
                    .messages
                    .range((part.head_seq.saturating_add(1))..)
                    .count() as u64;
                Ok(CompactRewriteOutcome::Rewritten(kept))
            }
            ContextBackend::Dynamo { client, table_name } => {
                compact_dynamo(
                    client,
                    table_name,
                    &pk,
                    self.idle_ttl_seconds,
                    drop_first,
                    summary,
                    expected_revision,
                )
                .await
            }
        }
    }

    /// Rewrites the summary and advances `head_seq` past the first `drop_first`
    /// live messages atomically when `revision == expected_revision`.
    pub async fn compact_rewrite(
        &self,
        agent_id: &str,
        interface_id: &str,
        drop_first: u64,
        summary: &str,
        expected_revision: u64,
    ) -> Result<CompactRewriteOutcome, ContextError> {
        self.compact_rewrite_context(
            &ContextKey::new(agent_id, interface_id),
            drop_first,
            summary,
            expected_revision,
        )
        .await
    }
}

impl ContextLoader for ContextStore {
    fn load<'a>(
        &'a self,
        key: &'a ContextKey,
    ) -> BoxFuture<'a, Result<LoadedContext, ContextError>> {
        Box::pin(self.load_context(key))
    }
}

async fn get_meta_raw(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
) -> Result<Option<HashMap<String, AttributeValue>>, ContextError> {
    let out = client
        .get_item()
        .table_name(table_name)
        .key("pk", AttributeValue::S(pk.to_owned()))
        .key("sk", AttributeValue::S(META_SK.to_owned()))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| ContextError::Unavailable(e.to_string()))?;
    Ok(out.item)
}

struct QueryOutcome {
    messages: Vec<ContextMessage>,
    saw_pagination: bool,
    incomplete: bool,
}

async fn query_epoch_messages(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    meta: &MetaRecord,
) -> Result<QueryOutcome, ContextError> {
    if meta.tail_seq <= meta.head_seq {
        return Ok(QueryOutcome {
            messages: Vec::new(),
            saw_pagination: false,
            incomplete: false,
        });
    }

    let low_sk = msg_sk_start(meta.epoch, meta.head_seq.saturating_add(1));
    let high_sk = msg_sk_end(meta.epoch, meta.tail_seq);
    let mut chunks = Vec::new();
    let mut exclusive_start_key = None;
    let mut page_count = 0usize;

    loop {
        let mut req = client
            .query()
            .table_name(table_name)
            .key_condition_expression("pk = :pk AND sk BETWEEN :low AND :high")
            .expression_attribute_values(":pk", AttributeValue::S(pk.to_owned()))
            .expression_attribute_values(":low", AttributeValue::S(low_sk.clone()))
            .expression_attribute_values(":high", AttributeValue::S(high_sk.clone()))
            .consistent_read(true);
        if let Some(start) = exclusive_start_key {
            req = req.set_exclusive_start_key(Some(start));
        }
        let page = req
            .send()
            .await
            .map_err(|e| ContextError::Unavailable(e.to_string()))?;
        page_count += 1;
        for item in page.items() {
            let Some(chunk) = parse_turn_chunk(item) else {
                return Ok(QueryOutcome {
                    messages: Vec::new(),
                    saw_pagination: page_count > 1,
                    incomplete: true,
                });
            };
            chunks.push(chunk);
        }
        match page.last_evaluated_key {
            Some(next) if !next.is_empty() => exclusive_start_key = Some(next),
            _ => break,
        }
    }

    let saw_pagination = page_count > 1;
    let expected_count = meta.tail_seq.saturating_sub(meta.head_seq);
    let mut messages = Vec::new();
    let mut expected_seq = meta.head_seq.saturating_add(1);
    let mut iter = chunks.into_iter().peekable();

    while let Some(first) = iter.next() {
        if first.epoch != meta.epoch || first.seq != expected_seq || first.chunk_idx != 0 {
            return Ok(QueryOutcome {
                messages: Vec::new(),
                saw_pagination,
                incomplete: true,
            });
        }
        let role = first.role;
        let chunk_count = first.chunk_count;
        let mut text = first.text;
        for expected_chunk in 1..chunk_count {
            let Some(next_chunk) = iter.next() else {
                return Ok(QueryOutcome {
                    messages: Vec::new(),
                    saw_pagination,
                    incomplete: true,
                });
            };
            if next_chunk.epoch != meta.epoch
                || next_chunk.seq != expected_seq
                || next_chunk.chunk_idx != expected_chunk
                || next_chunk.chunk_count != chunk_count
                || next_chunk.role != role
            {
                return Ok(QueryOutcome {
                    messages: Vec::new(),
                    saw_pagination,
                    incomplete: true,
                });
            }
            text.push_str(&next_chunk.text);
        }
        messages.push(ContextMessage { role, text });
        expected_seq = expected_seq.saturating_add(1);
    }

    let incomplete = u64::try_from(messages.len()).unwrap_or(u64::MAX) != expected_count;
    Ok(QueryOutcome {
        messages,
        saw_pagination,
        incomplete,
    })
}

async fn load_dynamo(
    client: &DynamoClient,
    table_name: &str,
    key: &ContextKey,
    pk: &str,
) -> Result<LoadedContext, ContextError> {
    for attempt in 0..MAX_READ_ATTEMPTS {
        let now = now_epoch_secs();
        let Some(raw_meta) = get_meta_raw(client, table_name, pk).await? else {
            log::debug!(table = table_name, outcome = "missing"; "context loaded");
            return Ok(LoadedContext::empty(key.clone()));
        };
        let Some(meta) = parse_meta(&raw_meta) else {
            log::debug!(table = table_name, outcome = "malformed"; "context loaded");
            return Ok(LoadedContext::empty(key.clone()));
        };
        if meta.expires_at <= now {
            log::debug!(table = table_name, outcome = "expired"; "context loaded");
            return Ok(LoadedContext::empty(key.clone()));
        }

        let outcome = query_epoch_messages(client, table_name, pk, &meta).await?;

        // Re-verify META after paginated or incomplete reads so concurrent compaction
        // or expiry resets never surface a torn prefix/tail snapshot.
        if outcome.saw_pagination || outcome.incomplete {
            let post_now = now_epoch_secs();
            let Some(raw_after) = get_meta_raw(client, table_name, pk).await? else {
                return Ok(LoadedContext::empty(key.clone()));
            };
            let Some(after) = parse_meta(&raw_after) else {
                return Ok(LoadedContext::empty(key.clone()));
            };
            if after.expires_at <= post_now {
                return Ok(LoadedContext::empty(key.clone()));
            }
            if after.epoch != meta.epoch
                || after.revision != meta.revision
                || after.head_seq != meta.head_seq
            {
                backoff_sleep(attempt).await;
                continue;
            }
            if outcome.incomplete {
                return Err(ContextError::Unavailable(
                    "context partition missing turn items".into(),
                ));
            }
        } else if meta.expires_at <= now_epoch_secs() {
            return Ok(LoadedContext::empty(key.clone()));
        }

        log::debug!(
            table = table_name,
            epoch = meta.epoch,
            revision = meta.revision,
            message_count = outcome.messages.len(),
            attempt;
            "context loaded"
        );
        return Ok(LoadedContext {
            key: key.clone(),
            context: AgentContext {
                summary: meta.summary,
                messages: outcome.messages,
                revision: meta.revision,
            },
            epoch: Some(meta.epoch),
            loaded_at_ms: crate::record::now_ms(),
        });
    }

    Err(ContextError::Unavailable(
        "exhausted retries reading coherent context snapshot".into(),
    ))
}

fn build_turn_put_items(
    table_name: &str,
    pk: &str,
    epoch: u64,
    seq: u64,
    role: ContextRole,
    text: &str,
    item_ttl: u64,
) -> Result<Vec<TransactWriteItem>, ContextError> {
    let chunks = split_text_chunks(text, CONTEXT_MAX_TURN_CHUNK_BYTES);
    let chunk_count = chunks.len();
    let mut items = Vec::with_capacity(chunk_count);
    for (chunk_idx, chunk_text) in chunks.into_iter().enumerate() {
        let put = Put::builder()
            .table_name(table_name)
            .item("pk", AttributeValue::S(pk.to_owned()))
            .item("sk", AttributeValue::S(msg_sk_chunk(epoch, seq, chunk_idx)))
            .item("role", AttributeValue::S(role.as_str().to_owned()))
            .item("text", AttributeValue::S(chunk_text.to_owned()))
            .item("chunk_idx", AttributeValue::N(chunk_idx.to_string()))
            .item("chunk_count", AttributeValue::N(chunk_count.to_string()))
            .item("expires_at", AttributeValue::N(item_ttl.to_string()))
            .condition_expression("attribute_not_exists(pk)")
            .build()
            .map_err(|e| ContextError::Unavailable(e.to_string()))?;
        items.push(TransactWriteItem::builder().put(put).build());
    }
    Ok(items)
}

async fn append_dynamo(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    idle_ttl_seconds: u64,
    human: &str,
    ai: &str,
) -> Result<u64, ContextError> {
    for attempt in 0..MAX_TX_ATTEMPTS {
        let now = now_epoch_secs();
        let new_ttl = now.saturating_add(idle_ttl_seconds);
        let new_item_ttl = item_ttl_for(now, idle_ttl_seconds);

        let raw_meta = get_meta_raw(client, table_name, pk).await?;
        let (meta_tx, epoch, seq_h, seq_a, live_count, cleanup_old_epoch) = match raw_meta {
            None => {
                let epoch = fresh_unique_u64();
                let revision = fresh_unique_u64();
                let put = Put::builder()
                    .table_name(table_name)
                    .item("pk", AttributeValue::S(pk.to_owned()))
                    .item("sk", AttributeValue::S(META_SK.to_owned()))
                    .item("summary", AttributeValue::S(String::new()))
                    .item("epoch", AttributeValue::N(epoch.to_string()))
                    .item("revision", AttributeValue::N(revision.to_string()))
                    .item("head_seq", AttributeValue::N("0".into()))
                    .item("tail_seq", AttributeValue::N("2".into()))
                    .item("expires_at", AttributeValue::N(new_ttl.to_string()))
                    .item(
                        "min_item_ttl_at",
                        AttributeValue::N(new_item_ttl.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)")
                    .build()
                    .map_err(|e| ContextError::Unavailable(e.to_string()))?;
                (
                    TransactWriteItem::builder().put(put).build(),
                    epoch,
                    1u64,
                    2u64,
                    2u64,
                    None,
                )
            }
            Some(raw) => match parse_meta(&raw) {
                None => {
                    // Self-heal a malformed META row left by external writes or partial legacy data.
                    let epoch = fresh_unique_u64();
                    let revision = fresh_unique_u64();
                    let put = Put::builder()
                        .table_name(table_name)
                        .item("pk", AttributeValue::S(pk.to_owned()))
                        .item("sk", AttributeValue::S(META_SK.to_owned()))
                        .item("summary", AttributeValue::S(String::new()))
                        .item("epoch", AttributeValue::N(epoch.to_string()))
                        .item("revision", AttributeValue::N(revision.to_string()))
                        .item("head_seq", AttributeValue::N("0".into()))
                        .item("tail_seq", AttributeValue::N("2".into()))
                        .item("expires_at", AttributeValue::N(new_ttl.to_string()))
                        .item(
                            "min_item_ttl_at",
                            AttributeValue::N(new_item_ttl.to_string()),
                        )
                        .condition_expression(
                            "attribute_not_exists(epoch) OR attribute_not_exists(revision) OR attribute_not_exists(head_seq) OR attribute_not_exists(tail_seq) OR attribute_not_exists(expires_at) OR NOT attribute_type(expires_at, :n_type) OR NOT attribute_type(epoch, :n_type) OR NOT attribute_type(revision, :n_type) OR NOT attribute_type(head_seq, :n_type) OR NOT attribute_type(tail_seq, :n_type)",
                        )
                        .expression_attribute_values(":n_type", AttributeValue::S("N".into()))
                        .build()
                        .map_err(|e| ContextError::Unavailable(e.to_string()))?;
                    (
                        TransactWriteItem::builder().put(put).build(),
                        epoch,
                        1u64,
                        2u64,
                        2u64,
                        None,
                    )
                }
                Some(meta) if meta.expires_at <= now => {
                    let new_epoch = fresh_unique_u64().max(meta.epoch.saturating_add(1));
                    let new_rev = fresh_unique_u64().max(meta.revision.saturating_add(1));
                    let update = Update::builder()
                        .table_name(table_name)
                        .key("pk", AttributeValue::S(pk.to_owned()))
                        .key("sk", AttributeValue::S(META_SK.to_owned()))
                        .update_expression(
                            "SET summary = :empty, epoch = :new_epoch, revision = :new_rev, head_seq = :zero, tail_seq = :two, expires_at = :ttl, min_item_ttl_at = :item_ttl",
                        )
                        .condition_expression(
                            "epoch = :old_epoch AND revision = :old_rev AND tail_seq = :old_tail AND expires_at <= :now",
                        )
                        .expression_attribute_values(":empty", AttributeValue::S(String::new()))
                        .expression_attribute_values(":new_epoch", AttributeValue::N(new_epoch.to_string()))
                        .expression_attribute_values(":new_rev", AttributeValue::N(new_rev.to_string()))
                        .expression_attribute_values(":zero", AttributeValue::N("0".into()))
                        .expression_attribute_values(":two", AttributeValue::N("2".into()))
                        .expression_attribute_values(":ttl", AttributeValue::N(new_ttl.to_string()))
                        .expression_attribute_values(
                            ":item_ttl",
                            AttributeValue::N(new_item_ttl.to_string()),
                        )
                        .expression_attribute_values(":old_epoch", AttributeValue::N(meta.epoch.to_string()))
                        .expression_attribute_values(":old_rev", AttributeValue::N(meta.revision.to_string()))
                        .expression_attribute_values(":old_tail", AttributeValue::N(meta.tail_seq.to_string()))
                        .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                        .build()
                        .map_err(|e| ContextError::Unavailable(e.to_string()))?;
                    (
                        TransactWriteItem::builder().update(update).build(),
                        new_epoch,
                        1u64,
                        2u64,
                        2u64,
                        Some((meta.epoch, meta.head_seq, meta.tail_seq)),
                    )
                }
                Some(meta) => {
                    let refresh_items = new_ttl >= meta.min_item_ttl_at;
                    if refresh_items && meta.tail_seq > meta.head_seq {
                        refresh_epoch_item_ttls(
                            client,
                            table_name,
                            pk,
                            meta.epoch,
                            meta.head_seq,
                            new_item_ttl,
                        )
                        .await?;
                    }
                    let seq_h = meta.tail_seq.saturating_add(1);
                    let seq_a = meta.tail_seq.saturating_add(2);
                    let mut expr = "SET tail_seq = :new_tail, expires_at = :ttl".to_owned();
                    let mut upd = Update::builder()
                        .table_name(table_name)
                        .key("pk", AttributeValue::S(pk.to_owned()))
                        .key("sk", AttributeValue::S(META_SK.to_owned()))
                        .condition_expression(
                            "epoch = :old_epoch AND revision = :old_rev AND head_seq = :old_head AND tail_seq = :old_tail AND expires_at > :now",
                        )
                        .expression_attribute_values(":new_tail", AttributeValue::N(seq_a.to_string()))
                        .expression_attribute_values(":ttl", AttributeValue::N(new_ttl.to_string()))
                        .expression_attribute_values(":old_epoch", AttributeValue::N(meta.epoch.to_string()))
                        .expression_attribute_values(":old_rev", AttributeValue::N(meta.revision.to_string()))
                        .expression_attribute_values(":old_head", AttributeValue::N(meta.head_seq.to_string()))
                        .expression_attribute_values(":old_tail", AttributeValue::N(meta.tail_seq.to_string()))
                        .expression_attribute_values(":now", AttributeValue::N(now.to_string()));
                    if refresh_items {
                        expr.push_str(", min_item_ttl_at = :item_ttl");
                        upd = upd.expression_attribute_values(
                            ":item_ttl",
                            AttributeValue::N(new_item_ttl.to_string()),
                        );
                    }
                    let update = upd
                        .update_expression(expr)
                        .build()
                        .map_err(|e| ContextError::Unavailable(e.to_string()))?;
                    (
                        TransactWriteItem::builder().update(update).build(),
                        meta.epoch,
                        seq_h,
                        seq_a,
                        seq_a.saturating_sub(meta.head_seq),
                        None,
                    )
                }
            },
        };

        let mut tx_items = Vec::new();
        tx_items.push(meta_tx);
        tx_items.extend(build_turn_put_items(
            table_name,
            pk,
            epoch,
            seq_h,
            ContextRole::Human,
            human,
            new_item_ttl,
        )?);
        tx_items.extend(build_turn_put_items(
            table_name,
            pk,
            epoch,
            seq_a,
            ContextRole::Ai,
            ai,
            new_item_ttl,
        )?);

        match client
            .transact_write_items()
            .set_transact_items(Some(tx_items))
            .send()
            .await
        {
            Ok(_) => {
                if let Some((old_epoch, old_head, old_tail)) = cleanup_old_epoch
                    && old_tail > old_head
                    && let Ok(old_sks) = query_sks_in_range(
                        client,
                        table_name,
                        pk,
                        &msg_sk_start(old_epoch, old_head.saturating_add(1)),
                        &msg_sk_end(old_epoch, old_tail),
                    )
                    .await
                    && !old_sks.is_empty()
                {
                    delete_turn_sks(client, table_name, pk, &old_sks).await;
                }
                return Ok(live_count);
            }
            Err(err) if is_tx_retryable(&err) => {
                backoff_sleep(attempt).await;
                continue;
            }
            Err(err) => return Err(ContextError::Unavailable(err.to_string())),
        }
    }

    Err(ContextError::Unavailable(
        "exhausted transactional retries appending context turns".into(),
    ))
}

async fn compact_dynamo(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    idle_ttl_seconds: u64,
    drop_first: u64,
    summary: &str,
    expected_revision: u64,
) -> Result<CompactRewriteOutcome, ContextError> {
    for attempt in 0..MAX_TX_ATTEMPTS {
        let now = now_epoch_secs();
        let new_ttl = now.saturating_add(idle_ttl_seconds);
        let new_item_ttl = item_ttl_for(now, idle_ttl_seconds);

        let Some(raw_meta) = get_meta_raw(client, table_name, pk).await? else {
            return Ok(CompactRewriteOutcome::Missing);
        };
        let Some(meta) = parse_meta(&raw_meta) else {
            return Ok(CompactRewriteOutcome::Missing);
        };
        if meta.expires_at <= now {
            return Ok(CompactRewriteOutcome::Missing);
        }
        if meta.revision != expected_revision {
            return Ok(CompactRewriteOutcome::StaleRevision);
        }

        let (evicted_sks, new_head_seq) = if drop_first > 0 {
            collect_evicted_sks(client, table_name, pk, &meta, drop_first).await?
        } else {
            (Vec::new(), meta.head_seq)
        };

        let refresh_items = new_ttl >= meta.min_item_ttl_at;
        if refresh_items && meta.tail_seq > new_head_seq {
            refresh_epoch_item_ttls(
                client,
                table_name,
                pk,
                meta.epoch,
                new_head_seq,
                new_item_ttl,
            )
            .await?;
        }

        let next_rev = expected_revision.saturating_add(1);
        let mut expr =
            "SET summary = :s, head_seq = :new_head, revision = :next_rev, expires_at = :ttl"
                .to_owned();
        let mut req = client
            .update_item()
            .table_name(table_name)
            .key("pk", AttributeValue::S(pk.to_owned()))
            .key("sk", AttributeValue::S(META_SK.to_owned()))
            .condition_expression(
                "epoch = :expected_epoch AND revision = :expected_rev AND head_seq = :expected_head AND expires_at > :now",
            )
            .expression_attribute_values(":s", AttributeValue::S(summary.to_owned()))
            .expression_attribute_values(":new_head", AttributeValue::N(new_head_seq.to_string()))
            .expression_attribute_values(":next_rev", AttributeValue::N(next_rev.to_string()))
            .expression_attribute_values(":ttl", AttributeValue::N(new_ttl.to_string()))
            .expression_attribute_values(":expected_epoch", AttributeValue::N(meta.epoch.to_string()))
            .expression_attribute_values(
                ":expected_rev",
                AttributeValue::N(expected_revision.to_string()),
            )
            .expression_attribute_values(":expected_head", AttributeValue::N(meta.head_seq.to_string()))
            .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
            .return_values(ReturnValue::AllNew);
        if refresh_items {
            expr.push_str(", min_item_ttl_at = :item_ttl");
            req = req.expression_attribute_values(
                ":item_ttl",
                AttributeValue::N(new_item_ttl.to_string()),
            );
        }

        match req.update_expression(expr).send().await {
            Ok(out) => {
                if !evicted_sks.is_empty() {
                    delete_turn_sks(client, table_name, pk, &evicted_sks).await;
                }
                let updated = out.attributes.unwrap_or_default();
                let tail_seq = attr_u64(&updated, "tail_seq").unwrap_or(new_head_seq);
                return Ok(CompactRewriteOutcome::Rewritten(
                    tail_seq.saturating_sub(new_head_seq),
                ));
            }
            Err(err) if is_update_conditional_check_failed(&err) => {
                let recheck = get_meta_raw(client, table_name, pk).await?;
                let still_live = recheck
                    .as_ref()
                    .and_then(parse_meta)
                    .is_some_and(|m| m.expires_at > now_epoch_secs());
                return Ok(if still_live {
                    CompactRewriteOutcome::StaleRevision
                } else {
                    CompactRewriteOutcome::Missing
                });
            }
            Err(err) if is_update_retryable_conflict(&err) => {
                backoff_sleep(attempt).await;
                continue;
            }
            Err(err) => return Err(ContextError::Unavailable(err.to_string())),
        }
    }

    Err(ContextError::Unavailable(
        "exhausted retries committing compaction rewrite".into(),
    ))
}

async fn collect_evicted_sks(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    meta: &MetaRecord,
    drop_first: u64,
) -> Result<(Vec<String>, u64), ContextError> {
    let want = usize::try_from(drop_first).unwrap_or(usize::MAX);
    let low_sk = msg_sk_start(meta.epoch, meta.head_seq.saturating_add(1));
    let high_sk = msg_sk_epoch_max(meta.epoch);
    let mut evicted_sks = Vec::new();
    let mut new_head_seq = meta.head_seq;
    let mut current_seq: Option<u64> = None;
    let mut distinct_msgs = 0usize;
    let mut exclusive_start_key = None;

    'pages: loop {
        let mut req = client
            .query()
            .table_name(table_name)
            .key_condition_expression("pk = :pk AND sk BETWEEN :low AND :high")
            .expression_attribute_values(":pk", AttributeValue::S(pk.to_owned()))
            .expression_attribute_values(":low", AttributeValue::S(low_sk.clone()))
            .expression_attribute_values(":high", AttributeValue::S(high_sk.clone()))
            .projection_expression("sk")
            .consistent_read(true);
        if let Some(start) = exclusive_start_key {
            req = req.set_exclusive_start_key(Some(start));
        }
        let page = req
            .send()
            .await
            .map_err(|e| ContextError::Unavailable(e.to_string()))?;
        for item in page.items() {
            let Some(sk) = attr_s(item, "sk") else {
                continue;
            };
            let Some((epoch, seq, _chunk)) = parse_msg_key(sk) else {
                continue;
            };
            if epoch != meta.epoch {
                continue;
            }
            if current_seq != Some(seq) {
                if distinct_msgs >= want {
                    break 'pages;
                }
                distinct_msgs += 1;
                current_seq = Some(seq);
                new_head_seq = seq;
            }
            evicted_sks.push(sk.to_owned());
        }
        match page.last_evaluated_key {
            Some(next) if !next.is_empty() => exclusive_start_key = Some(next),
            _ => break,
        }
    }

    Ok((evicted_sks, new_head_seq))
}

async fn query_sks_in_range(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    low_sk: &str,
    high_sk: &str,
) -> Result<Vec<String>, ContextError> {
    let mut sks = Vec::new();
    let mut exclusive_start_key = None;
    loop {
        let mut req = client
            .query()
            .table_name(table_name)
            .key_condition_expression("pk = :pk AND sk BETWEEN :low AND :high")
            .expression_attribute_values(":pk", AttributeValue::S(pk.to_owned()))
            .expression_attribute_values(":low", AttributeValue::S(low_sk.to_owned()))
            .expression_attribute_values(":high", AttributeValue::S(high_sk.to_owned()))
            .projection_expression("sk")
            .consistent_read(true);
        if let Some(start) = exclusive_start_key {
            req = req.set_exclusive_start_key(Some(start));
        }
        let page = req
            .send()
            .await
            .map_err(|e| ContextError::Unavailable(e.to_string()))?;
        for item in page.items() {
            if let Some(sk) = attr_s(item, "sk") {
                sks.push(sk.to_owned());
            }
        }
        match page.last_evaluated_key {
            Some(next) if !next.is_empty() => exclusive_start_key = Some(next),
            _ => break,
        }
    }
    Ok(sks)
}

async fn refresh_epoch_item_ttls(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    epoch: u64,
    after_seq: u64,
    new_item_ttl: u64,
) -> Result<(), ContextError> {
    let low_sk = msg_sk_start(epoch, after_seq.saturating_add(1));
    let high_sk = msg_sk_epoch_max(epoch);
    let mut stale_sks = Vec::new();
    let mut exclusive_start_key = None;

    loop {
        let mut req = client
            .query()
            .table_name(table_name)
            .key_condition_expression("pk = :pk AND sk BETWEEN :low AND :high")
            .expression_attribute_values(":pk", AttributeValue::S(pk.to_owned()))
            .expression_attribute_values(":low", AttributeValue::S(low_sk.clone()))
            .expression_attribute_values(":high", AttributeValue::S(high_sk.clone()))
            .projection_expression("sk, expires_at")
            .consistent_read(true);
        if let Some(start) = exclusive_start_key {
            req = req.set_exclusive_start_key(Some(start));
        }
        let page = req
            .send()
            .await
            .map_err(|e| ContextError::Unavailable(e.to_string()))?;
        for item in page.items() {
            if let Some(sk) = attr_s(item, "sk") {
                let exp = attr_u64(item, "expires_at").unwrap_or(0);
                if exp < new_item_ttl {
                    stale_sks.push(sk.to_owned());
                }
            }
        }
        match page.last_evaluated_key {
            Some(next) if !next.is_empty() => exclusive_start_key = Some(next),
            _ => break,
        }
    }
    log::trace!(
        table = table_name,
        epoch,
        stale_count = stale_sks.len();
        "refreshing context item ttls"
    );

    let mut join_set = JoinSet::new();
    for sk in stale_sks {
        while join_set.len() >= TTL_REFRESH_CONCURRENCY {
            if let Some(res) = join_set.join_next().await {
                res.map_err(|e| ContextError::Unavailable(e.to_string()))??;
            }
        }
        let client = client.clone();
        let table_name = table_name.to_owned();
        let pk = pk.to_owned();
        join_set.spawn(async move {
            let res = client
                .update_item()
                .table_name(&table_name)
                .key("pk", AttributeValue::S(pk))
                .key("sk", AttributeValue::S(sk))
                .update_expression("SET expires_at = :ttl")
                .condition_expression("attribute_exists(pk) AND expires_at < :ttl")
                .expression_attribute_values(":ttl", AttributeValue::N(new_item_ttl.to_string()))
                .send()
                .await;
            match res {
                Ok(_) => Ok(()),
                Err(err) if is_update_conditional_check_failed(&err) => Ok(()),
                Err(err) => Err(ContextError::Unavailable(err.to_string())),
            }
        });
    }
    while let Some(res) = join_set.join_next().await {
        res.map_err(|e| ContextError::Unavailable(e.to_string()))??;
    }
    Ok(())
}

async fn delete_turn_sks(client: &DynamoClient, table_name: &str, pk: &str, sks: &[String]) {
    for chunk in sks.chunks(25) {
        let mut pending = Vec::with_capacity(chunk.len());
        for sk in chunk {
            let Ok(del) = DeleteRequest::builder()
                .key("pk", AttributeValue::S(pk.to_owned()))
                .key("sk", AttributeValue::S(sk.clone()))
                .build()
            else {
                continue;
            };
            pending.push(WriteRequest::builder().delete_request(del).build());
        }
        for _ in 0..4 {
            if pending.is_empty() {
                break;
            }
            match client
                .batch_write_item()
                .request_items(table_name, pending)
                .send()
                .await
            {
                Ok(out) => {
                    pending = out
                        .unprocessed_items
                        .and_then(|mut map| map.remove(table_name))
                        .unwrap_or_default();
                }
                Err(err) => {
                    log::debug!(table = table_name, err:%; "best-effort turn cleanup failed");
                    break;
                }
            }
        }
    }
}

/// Settle's context gate: only delivered outcomes with a reply append to the
/// store; failed, stale, and cap-exceeded settles leave Agent context alone
/// (ADR-0005). Returns the stored message count when an append ran.
pub async fn append_settled_pair_for_key(
    store: &ContextStore,
    key: &ContextKey,
    envelope: &Envelope,
    body: &CallbackBody,
) -> Result<Option<u64>, ContextError> {
    if body.outcome != Outcome::Delivered {
        log::debug!(
            message_id:% = envelope.message_id(),
            outcome:? = body.outcome;
            "context append skipped for non-delivered outcome"
        );
        return Ok(None);
    }
    let Some(reply) = body.reply_text.as_deref() else {
        log::debug!(
            message_id:% = envelope.message_id();
            "context append skipped: missing reply text"
        );
        return Ok(None);
    };
    let count = store
        .append_delivered_context(key, envelope.message_text(), reply)
        .await?;
    log::debug!(
        message_id:% = envelope.message_id(),
        agent_id:% = key.agent_id,
        session_id:% = key.session_id,
        interface_id:% = envelope.interface_id(),
        human_bytes = envelope.message_text().len(),
        ai_bytes = reply.len(),
        live_messages = count;
        "context pair appended"
    );
    Ok(Some(count))
}

/// Settle's context gate using `interface_id` as the legacy partition suffix
/// until callers migrate to [`append_settled_pair_for_key`].
pub async fn append_settled_pair(
    store: &ContextStore,
    envelope: &Envelope,
    body: &CallbackBody,
) -> Result<Option<u64>, ContextError> {
    let key = ContextKey::new(envelope.agent_id(), envelope.interface_id());
    append_settled_pair_for_key(store, &key, envelope, body).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tessera_core::envelope::validate_envelope;

    fn sample_envelope() -> Envelope {
        validate_envelope(
            &serde_json::json!({
                "v": 1,
                "agentId": "agent-1",
                "interfaceId": "web",
                "messageText": "hi",
                "messageId": "m-1",
                "triage": {"confidence": 1, "gate": 0.5, "questions": []},
                "queuedAt": "2026-11-20T00:00:00.000Z",
            }),
            &[],
        )
        .expect("sample envelope validates")
    }

    #[test]
    fn agent_context_empty_round_trips_like_the_assembler_input() {
        let json = serde_json::to_value(AgentContext::empty()).expect("serializes");
        assert_eq!(json, serde_json::json!({"summary": "", "messages": []}));
        let parsed: AgentContext = serde_json::from_value(json).expect("deserializes");
        assert_eq!(parsed, AgentContext::empty());
    }

    #[test]
    fn message_roles_serialize_as_human_and_ai() {
        let ctx = AgentContext {
            summary: "earlier".into(),
            messages: vec![
                ContextMessage {
                    role: ContextRole::Human,
                    text: "hi".into(),
                },
                ContextMessage {
                    role: ContextRole::Ai,
                    text: "hello".into(),
                },
            ],
            revision: 0,
        };
        assert_eq!(
            serde_json::to_value(&ctx).expect("serializes"),
            serde_json::json!({
                "summary": "earlier",
                "messages": [
                    {"role": "human", "text": "hi"},
                    {"role": "ai", "text": "hello"},
                ]
            })
        );
    }

    #[test]
    fn idle_ttl_default_is_thirty_days() {
        assert_eq!(CONTEXT_IDLE_TTL_SECONDS, 2_592_000);
    }

    #[test]
    fn chunk_splitting_preserves_utf8_boundaries_for_oversized_turns() {
        let unit = "🦀a"; // 5 bytes: 4-byte emoji + 1-byte ASCII
        let big = unit.repeat(200_000); // 1,000,000 bytes > 400 KiB
        let chunks = split_text_chunks(&big, CONTEXT_MAX_TURN_CHUNK_BYTES);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            assert!(chunk.len() <= CONTEXT_MAX_TURN_CHUNK_BYTES);
        }
        assert_eq!(chunks.concat(), big);
        assert_eq!(
            split_text_chunks("", CONTEXT_MAX_TURN_CHUNK_BYTES),
            vec![""]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn failed_settles_never_touch_the_context_store() {
        let store = ContextStore::unreachable("must not be called");
        let envelope = sample_envelope();
        let failed = CallbackBody::failed(&envelope, "stale-envelope-dropped");
        assert_eq!(
            append_settled_pair(&store, &envelope, &failed)
                .await
                .expect("failed settle skips the store"),
            None,
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn memory_store_enforces_revision_cas_and_preserves_concurrent_appends() {
        let store = ContextStore::memory(Keys::with_prefix("test:"), 60);
        store
            .append_delivered("a", "web", "h1", "a1")
            .await
            .unwrap();
        store
            .append_delivered("a", "web", "h2", "a2")
            .await
            .unwrap();
        let snap = store.load("a", "web").await.unwrap();
        assert_eq!(snap.messages.len(), 4);
        assert!(snap.revision > 0);

        store
            .append_delivered("a", "web", "h3", "a3")
            .await
            .unwrap();

        assert_eq!(
            store
                .compact_rewrite("a", "web", 2, "sum1", snap.revision)
                .await
                .unwrap(),
            CompactRewriteOutcome::Rewritten(4)
        );
        assert_eq!(
            store
                .compact_rewrite("a", "web", 2, "stale", snap.revision)
                .await
                .unwrap(),
            CompactRewriteOutcome::StaleRevision
        );
        let after = store.load("a", "web").await.unwrap();
        assert_eq!(after.summary, "sum1");
        assert_eq!(after.revision, snap.revision + 1);
        assert_eq!(after.messages.len(), 4);
        assert_eq!(after.messages[0].text, "h2");
        assert_eq!(after.messages[3].text, "a3");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn memory_store_rejects_oversized_pairs_and_summaries() {
        let store = ContextStore::memory(Keys::with_prefix("bounds:"), 60);
        let too_big = "x".repeat(CONTEXT_MAX_PAIR_BYTES + 1);
        let err = store
            .append_delivered("a", "web", &too_big, "ok")
            .await
            .unwrap_err();
        assert!(matches!(err, ContextError::Unavailable(_)));

        let ok_big = "x".repeat(CONTEXT_MAX_PAIR_BYTES);
        assert_eq!(
            store
                .append_delivered("a", "web", &ok_big, "")
                .await
                .unwrap(),
            2
        );
        let snap = store.load("a", "web").await.unwrap();
        let big_summary = "s".repeat(CONTEXT_MAX_SUMMARY_BYTES + 1);
        let err = store
            .compact_rewrite("a", "web", 2, &big_summary, snap.revision)
            .await
            .unwrap_err();
        assert!(matches!(err, ContextError::Unavailable(_)));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn memory_store_enforces_idle_ttl_and_avoids_revision_aba() {
        let store = ContextStore::memory(Keys::with_prefix("aba:"), 1);
        store
            .append_delivered("a", "web", "h1", "a1")
            .await
            .unwrap();
        let before_expiry = store.load("a", "web").await.unwrap();
        assert!(before_expiry.revision > 0);

        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert_eq!(store.load("a", "web").await.unwrap(), AgentContext::empty());
        assert_eq!(
            store
                .compact_rewrite("a", "web", 2, "expired", before_expiry.revision)
                .await
                .unwrap(),
            CompactRewriteOutcome::Missing
        );

        store
            .append_delivered("a", "web", "h2", "a2")
            .await
            .unwrap();
        let after_reset = store.load("a", "web").await.unwrap();
        assert_ne!(after_reset.revision, before_expiry.revision);
        assert_eq!(
            store
                .compact_rewrite("a", "web", 2, "aba", before_expiry.revision)
                .await
                .unwrap(),
            CompactRewriteOutcome::StaleRevision
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn memory_store_keeps_past_200_messages_until_compaction() {
        let store = ContextStore::memory(Keys::with_prefix("cap:"), 60);
        for i in 0..105 {
            let count = store
                .append_delivered("a", "web", &format!("h{i}"), &format!("a{i}"))
                .await
                .unwrap();
            assert_eq!(count, ((i + 1) * 2) as u64);
        }
        let loaded = store.load("a", "web").await.unwrap();
        assert_eq!(loaded.messages.len(), 210);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn context_loader_trait_object_loads_present_absent_and_expired_sessions() {
        let store = ContextStore::memory(Keys::with_prefix("loader:"), 1);
        let loader: Arc<dyn ContextLoader> = Arc::new(store.clone());
        let key = ContextKey::new("agent-1", "default");

        let absent = loader.load(&key).await.expect("absent reads empty");
        assert_eq!(absent.key, key);
        assert_eq!(absent.context, AgentContext::empty());
        assert_eq!(absent.epoch, None);

        store
            .append_delivered_context(&key, "hello", "world")
            .await
            .unwrap();
        let present = loader.load(&key).await.expect("present loads");
        assert_eq!(present.key, key);
        assert!(present.epoch.is_some());
        assert!(present.loaded_at_ms > 0);
        assert_eq!(present.context.messages.len(), 2);
        assert_eq!(present.context.messages[0].text, "hello");
        assert_eq!(present.context.messages[1].text, "world");

        tokio::time::sleep(Duration::from_millis(1200)).await;
        let expired = loader.load(&key).await.expect("expired reads empty");
        assert_eq!(expired.key, key);
        assert_eq!(expired.context, AgentContext::empty());
        assert_eq!(expired.epoch, None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn context_loader_trait_object_propagates_unavailable_without_substituting_empty() {
        let loader: Arc<dyn ContextLoader> = Arc::new(ContextStore::unreachable("dynamo outage"));
        let key = ContextKey::new("agent-1", "default");
        let err = loader.load(&key).await.unwrap_err();
        assert!(matches!(err, ContextError::Unavailable(msg) if msg == "dynamo outage"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn memory_store_isolates_sessions_for_same_agent() {
        let store = ContextStore::memory(Keys::with_prefix("iso:"), 60);
        let default_key = ContextKey::new("agent-1", "default");
        let second_key = ContextKey::new("agent-1", "sess-2");

        assert_ne!(
            store.key_for_context(&default_key),
            store.key_for_context(&second_key)
        );
        assert_eq!(
            store.key_for_context(&default_key),
            "iso:context:agent-1:default"
        );
        assert_eq!(
            store.key_for_context(&second_key),
            "iso:context:agent-1:sess-2"
        );

        store
            .append_delivered_context(&default_key, "d-h1", "d-a1")
            .await
            .unwrap();
        store
            .append_delivered_context(&default_key, "d-h2", "d-a2")
            .await
            .unwrap();
        store
            .append_delivered_context(&second_key, "s2-h1", "s2-a1")
            .await
            .unwrap();

        let default_loaded = store.load_context(&default_key).await.unwrap();
        let second_loaded = store.load_context(&second_key).await.unwrap();
        assert_eq!(default_loaded.context.messages.len(), 4);
        assert_eq!(second_loaded.context.messages.len(), 2);
        assert_eq!(default_loaded.context.messages[0].text, "d-h1");
        assert_eq!(second_loaded.context.messages[0].text, "s2-h1");
        assert_ne!(default_loaded.epoch, second_loaded.epoch);
        assert_ne!(
            default_loaded.context.revision,
            second_loaded.context.revision
        );

        assert_eq!(
            store
                .compact_rewrite_context(
                    &default_key,
                    2,
                    "default summary",
                    default_loaded.context.revision,
                )
                .await
                .unwrap(),
            CompactRewriteOutcome::Rewritten(2)
        );

        let default_after = store.load_context(&default_key).await.unwrap();
        let second_after = store.load_context(&second_key).await.unwrap();
        assert_eq!(default_after.context.summary, "default summary");
        assert_eq!(default_after.context.messages.len(), 2);
        assert_eq!(default_after.context.messages[0].text, "d-h2");
        assert_eq!(second_after.context.summary, "");
        assert_eq!(second_after.context.messages.len(), 2);
        assert_eq!(second_after.context.messages[0].text, "s2-h1");
        assert_eq!(
            second_after.context.revision,
            second_loaded.context.revision
        );

        let envelope = sample_envelope();
        let delivered =
            CallbackBody::delivered(&envelope, "reply-s2".into(), serde_json::Map::new());
        assert_eq!(
            append_settled_pair_for_key(&store, &second_key, &envelope, &delivered)
                .await
                .unwrap(),
            Some(4)
        );
        let failed = CallbackBody::failed(&envelope, "failed");
        assert_eq!(
            append_settled_pair_for_key(&store, &default_key, &envelope, &failed)
                .await
                .unwrap(),
            None
        );

        assert_eq!(
            store
                .load_context(&default_key)
                .await
                .unwrap()
                .context
                .messages
                .len(),
            2
        );
        assert_eq!(
            store
                .load_context(&second_key)
                .await
                .unwrap()
                .context
                .messages
                .len(),
            4
        );
    }
}
