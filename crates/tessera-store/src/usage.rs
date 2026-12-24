//! The usage ledger: one Redis hash per generationId accumulating every billed
//! model step, failed attempts included. Cost accrues as integer nanodollars
//! so redeliveries cannot drift a float sum, and the settled total is
//! reported only when every executed step carried a usage frame.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::types::AttributeValue;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use tessera_core::keys::Keys;
use tessera_core::types::{UsageRecord, UsageRecordKind};

use crate::ddb::attr_s;

/// One nanodollar is 1e-9 USD: the integer unit cost accrues in.
pub const NANO_USD_PER_USD: f64 = 1_000_000_000.0;

/// One billed model step. A missing frame (`None`) taints the message total
/// instead of recording a partial sum.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct UsageFrame {
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub cost_usd: Option<f64>,
    pub cached_input_tokens: Option<i64>,
    pub cost_estimated: bool,
}

/// The settled wire total: `UsageV1` on the delivered outcome callback.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageTotal {
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_estimated: Option<bool>,
}

/// The ledger behind `tessera:gen:<generationId>`. Memory is the hermetic
/// stand-in; Redis is production (one MULTI per step, the same presence
/// rule on both).
#[derive(Clone)]
pub enum UsageLedger {
    Redis(RedisUsageLedger),
    Memory(MemoryUsageLedger),
}

impl UsageLedger {
    /// Production: every step runs one MULTI (`HINCRBY`s plus the record-TTL
    /// `EXPIRE` plus a trailing field-scoped `HMGET`) against `key_prefix`.
    pub fn redis(redis: ConnectionManager, key_prefix: &str, ttl_seconds: u64) -> Self {
        Self::Redis(RedisUsageLedger::new(redis, key_prefix, ttl_seconds))
    }

    /// Hermetic stand-in with the same accumulation and presence rule.
    pub fn memory() -> Self {
        Self::Memory(MemoryUsageLedger::default())
    }

    /// Fails open: a Redis write error WARNs naming the generationId and taints
    /// it, so no later read can emit an unverified sum. The total rides the
    /// write's own MULTI: `None` when the write failed, the id is tainted,
    /// or the counters never parse whole.
    pub async fn record_step(
        &self,
        generation_id: &str,
        step: Option<UsageFrame>,
    ) -> Option<UsageTotal> {
        match self {
            Self::Redis(ledger) => ledger.record_step(generation_id, step).await,
            Self::Memory(ledger) => ledger.record_step(generation_id, step).await,
        }
    }

    /// `None` when no step recorded, when any step lacked a frame, when the
    /// generation was tainted by a write error, or when the counters are
    /// corrupt. Served from the write path's own snapshot — no extra I/O.
    pub async fn read_total(&self, generation_id: &str) -> Option<UsageTotal> {
        match self {
            Self::Redis(ledger) => ledger.read_total(generation_id).await,
            Self::Memory(ledger) => ledger.read_total(generation_id).await,
        }
    }
}

/// The production ledger over the generation record: one hash per
/// generationId, shared with pending steering and settle status, so the total
/// read is field-scoped — never the whole hash.
#[derive(Clone)]
pub struct RedisUsageLedger {
    redis: ConnectionManager,
    key_prefix: String,
    ttl_seconds: u64,
    tainted: Arc<Mutex<HashSet<String>>>,
    last: Arc<Mutex<HashMap<String, UsageTotal>>>,
}

impl RedisUsageLedger {
    pub fn new(redis: ConnectionManager, key_prefix: &str, ttl_seconds: u64) -> Self {
        Self {
            redis,
            key_prefix: key_prefix.to_owned(),
            ttl_seconds,
            tainted: Arc::new(Mutex::new(HashSet::new())),
            last: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn key(&self, generation_id: &str) -> String {
        tessera_core::keys::Keys::with_prefix(&self.key_prefix).generation_record(generation_id)
    }

    pub async fn record_step(
        &self,
        generation_id: &str,
        step: Option<UsageFrame>,
    ) -> Option<UsageTotal> {
        let step_present = step.is_some();
        let key = self.key(generation_id);
        let mut pipe = redis::pipe();
        pipe.atomic();
        match step {
            Some(frame) => {
                pipe.cmd("HINCRBY")
                    .arg(&key)
                    .arg("inputTokens")
                    .arg(frame.input_tokens)
                    .ignore()
                    .cmd("HINCRBY")
                    .arg(&key)
                    .arg("outputTokens")
                    .arg(frame.output_tokens)
                    .ignore()
                    .cmd("HINCRBY")
                    .arg(&key)
                    .arg("totalTokens")
                    .arg(frame.total_tokens)
                    .ignore()
                    .cmd("HINCRBY")
                    .arg(&key)
                    .arg("steps")
                    .arg(1)
                    .ignore();
                if let Some(cost) = frame.cost_usd {
                    pipe.cmd("HINCRBY")
                        .arg(&key)
                        .arg("costNanoUsd")
                        .arg((cost * NANO_USD_PER_USD).round() as i64)
                        .ignore()
                        .cmd("HINCRBY")
                        .arg(&key)
                        .arg("costedSteps")
                        .arg(1)
                        .ignore();
                }
                if let Some(cached) = frame.cached_input_tokens {
                    pipe.cmd("HINCRBY")
                        .arg(&key)
                        .arg("cachedInputTokens")
                        .arg(cached)
                        .ignore();
                }
                if frame.cost_estimated {
                    pipe.cmd("HINCRBY")
                        .arg(&key)
                        .arg("estimatedSteps")
                        .arg(1)
                        .ignore();
                }
            }
            None => {
                pipe.cmd("HINCRBY")
                    .arg(&key)
                    .arg("steps")
                    .arg(1)
                    .ignore()
                    .cmd("HINCRBY")
                    .arg(&key)
                    .arg("missingSteps")
                    .arg(1)
                    .ignore();
            }
        }
        pipe.cmd("EXPIRE").arg(&key).arg(self.ttl_seconds).ignore();
        // The total read rides the same MULTI, last: field-scoped HMGET,
        // never the whole hash — steering payloads share the record — and
        // the snapshot lands after the queued increments.
        let mut hmget = redis::cmd("HMGET");
        hmget.arg(&key);
        for field in crate::record::GENERATION_RECORD_USAGE_FIELDS {
            hmget.arg(field);
        }
        pipe.add_command(hmget);
        let mut con = self.redis.clone();
        // The total read is the MULTI's own trailing HMGET — the only
        // non-ignored reply, after the queued increments.
        let (values,): (Vec<Option<String>>,) = match pipe.query_async(&mut con).await {
            Ok(values) => values,
            Err(error) => {
                self.tainted
                    .lock()
                    .expect("usage taint lock")
                    .insert(generation_id.to_owned());
                log::warn!(
                    error:%,
                    generation_id;
                    "usage ledger write failed — the settled usage stays absent"
                );
                return None;
            }
        };
        if self
            .tainted
            .lock()
            .expect("usage taint lock")
            .contains(generation_id)
        {
            return None;
        }
        let total = total_from_fields(&values);
        if total.is_none() {
            log::warn!(
                generation_id;
                "usage ledger total invalid — the settled usage stays absent"
            );
        }
        if let Some(total) = total.clone() {
            self.last
                .lock()
                .expect("usage totals lock")
                .insert(generation_id.to_owned(), total);
        }
        log::debug!(
            generation_id,
            has_step = step_present,
            has_total = total.is_some();
            "usage step recorded"
        );
        total
    }

    pub async fn read_total(&self, generation_id: &str) -> Option<UsageTotal> {
        if self
            .tainted
            .lock()
            .expect("usage taint lock")
            .contains(generation_id)
        {
            return None;
        }
        self.last
            .lock()
            .expect("usage totals lock")
            .get(generation_id)
            .cloned()
    }
}

/// The hermetic ledger: same accumulation and presence rule, no I/O.
#[derive(Clone, Default)]
pub struct MemoryUsageLedger {
    totals: Arc<Mutex<HashMap<String, MemoryEntry>>>,
}

#[derive(Default)]
struct MemoryEntry {
    steps: i64,
    missing_steps: i64,
    input_tokens: i64,
    output_tokens: i64,
    total_tokens: i64,
    cost_nano_usd: i64,
    costed_steps: i64,
    cached_input_tokens: Option<i64>,
    estimated_steps: i64,
}

impl MemoryUsageLedger {
    pub async fn record_step(
        &self,
        generation_id: &str,
        step: Option<UsageFrame>,
    ) -> Option<UsageTotal> {
        let mut totals = self.totals.lock().expect("usage totals lock");
        let entry = totals.entry(generation_id.to_owned()).or_default();
        entry.steps += 1;
        match step {
            Some(frame) => {
                entry.input_tokens += frame.input_tokens;
                entry.output_tokens += frame.output_tokens;
                entry.total_tokens += frame.total_tokens;
                if let Some(cost) = frame.cost_usd {
                    entry.cost_nano_usd += (cost * NANO_USD_PER_USD).round() as i64;
                    entry.costed_steps += 1;
                }
                if let Some(cached) = frame.cached_input_tokens {
                    entry.cached_input_tokens =
                        Some(entry.cached_input_tokens.unwrap_or(0) + cached);
                }
                if frame.cost_estimated {
                    entry.estimated_steps += 1;
                }
            }
            None => entry.missing_steps += 1,
        }
        total_from_entry(entry)
    }

    pub async fn read_total(&self, generation_id: &str) -> Option<UsageTotal> {
        let totals = self.totals.lock().expect("usage totals lock");
        totals.get(generation_id).and_then(total_from_entry)
    }
}

/// One parser for both ledgers: the Redis field-scoped `HMGET` values and
/// the memory counters stringify into the same record shape before
/// validation. Absent optional fields stay absent — never zero-filled into
/// a guessed sum.
fn total_from_fields(values: &[Option<String>]) -> Option<UsageTotal> {
    use crate::record::GENERATION_RECORD_USAGE_FIELDS;
    if values.len() != GENERATION_RECORD_USAGE_FIELDS.len() {
        return None;
    }
    let at = |index: usize| values[index].as_deref().unwrap_or("0");
    let number = |index: usize| at(index).parse::<f64>().ok().filter(|n| n.is_finite());
    let steps = number(3)?;
    let missing = match values[8].as_deref() {
        None => 0.0,
        Some(raw) => raw.parse::<f64>().ok().filter(|n| n.is_finite())?,
    };
    if !matches!(
        steps.partial_cmp(&1.0),
        Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
    ) || missing != 0.0
    {
        return None;
    }
    let input = number(0)?;
    let output = number(1)?;
    let total = number(2)?;
    let cost_nano = number(4)?;
    let costed = number(5)?;
    let estimated = number(7)?;
    let cached = match values[6].as_deref() {
        None => None,
        Some(raw) => Some(raw.parse::<f64>().ok().filter(|n| n.is_finite())?),
    };
    Some(UsageTotal {
        input_tokens: input as i64,
        output_tokens: output as i64,
        total_tokens: total as i64,
        cost_usd: (costed > 0.0).then(|| cost_nano / NANO_USD_PER_USD),
        cached_input_tokens: cached.map(|n| n as i64),
        cost_estimated: (estimated > 0.0).then_some(true),
    })
}

/// The memory entry through the same parser: counters stringify exactly as
/// `HINCRBY` would store them.
fn total_from_entry(entry: &MemoryEntry) -> Option<UsageTotal> {
    let field = |count: i64| Some(count.to_string());
    total_from_fields(&[
        field(entry.input_tokens),
        field(entry.output_tokens),
        field(entry.total_tokens),
        field(entry.steps),
        field(entry.cost_nano_usd),
        field(entry.costed_steps),
        entry.cached_input_tokens.map(|cached| cached.to_string()),
        field(entry.estimated_steps),
        field(entry.missing_steps),
    ])
}

/// Convert a USD float to rounded integer nanodollars when finite and non-negative.
pub fn cost_usd_to_nano_usd(cost_usd: Option<f64>) -> Option<u64> {
    let cost = cost_usd.filter(|c| c.is_finite() && *c >= 0.0)?;
    Some((cost * NANO_USD_PER_USD).round() as u64)
}

#[derive(Debug, thiserror::Error)]
pub enum DurableUsageError {
    #[error("durable usage store unavailable: {0}")]
    Unavailable(String),
    #[error("durable usage record invalid: {0}")]
    Invalid(String),
}

#[derive(Clone)]
enum DurableBackend {
    Dynamo {
        client: DynamoClient,
        table_name: String,
    },
    Memory(Arc<Mutex<HashMap<String, HashMap<String, UsageRecord>>>>),
}

/// Durable per-generation and per-compaction usage/cost store sharing the
/// DynamoDB context table `(pk: S, sk: S)` with zero extra tables.
///
/// Keys:
/// - `pk = "{prefix}usage:{agent_id}"`
/// - `sk = "{generation_id}#{kind}"`
#[derive(Clone)]
pub struct DurableUsageStore {
    backend: DurableBackend,
    keys: Keys,
}

impl DurableUsageStore {
    pub fn dynamodb(client: DynamoClient, table_name: impl Into<String>, keys: Keys) -> Self {
        Self {
            backend: DurableBackend::Dynamo {
                client,
                table_name: table_name.into(),
            },
            keys,
        }
    }

    pub fn memory(keys: Keys) -> Self {
        Self {
            backend: DurableBackend::Memory(Arc::new(Mutex::new(HashMap::new()))),
            keys,
        }
    }

    fn pk(&self, agent_id: &str) -> String {
        format!("{}usage:{agent_id}", self.keys.prefix())
    }

    fn sk(generation_id: &str, kind: UsageRecordKind) -> String {
        format!("{generation_id}#{}", kind.as_str())
    }

    pub async fn put(&self, record: &UsageRecord) -> Result<(), DurableUsageError> {
        let pk = self.pk(&record.agent_id);
        let sk = Self::sk(&record.generation_id, record.kind);
        match &self.backend {
            DurableBackend::Memory(mem) => {
                mem.lock()
                    .expect("durable usage memory lock")
                    .entry(pk)
                    .or_default()
                    .insert(sk, record.clone());
                Ok(())
            }
            DurableBackend::Dynamo { client, table_name } => {
                let payload = serde_json::to_string(record)
                    .map_err(|err| DurableUsageError::Invalid(err.to_string()))?;
                client
                    .put_item()
                    .table_name(table_name)
                    .item("pk", AttributeValue::S(pk))
                    .item("sk", AttributeValue::S(sk))
                    .item("payload", AttributeValue::S(payload))
                    .send()
                    .await
                    .map_err(|err| DurableUsageError::Unavailable(err.to_string()))?;
                Ok(())
            }
        }
    }

    pub async fn get(
        &self,
        agent_id: &str,
        generation_id: &str,
        kind: UsageRecordKind,
    ) -> Result<Option<UsageRecord>, DurableUsageError> {
        let pk = self.pk(agent_id);
        let sk = Self::sk(generation_id, kind);
        match &self.backend {
            DurableBackend::Memory(mem) => Ok(mem
                .lock()
                .expect("durable usage memory lock")
                .get(&pk)
                .and_then(|entries| entries.get(&sk))
                .cloned()),
            DurableBackend::Dynamo { client, table_name } => {
                let out = client
                    .get_item()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk))
                    .key("sk", AttributeValue::S(sk))
                    .send()
                    .await
                    .map_err(|err| DurableUsageError::Unavailable(err.to_string()))?;
                let Some(item) = out.item() else {
                    return Ok(None);
                };
                let Some(raw) = attr_s(item, "payload") else {
                    return Err(DurableUsageError::Invalid("missing payload".into()));
                };
                serde_json::from_str(raw)
                    .map(Some)
                    .map_err(|err| DurableUsageError::Invalid(err.to_string()))
            }
        }
    }

    /// List all usage records for one agent, newest first.
    pub async fn list_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Vec<UsageRecord>, DurableUsageError> {
        let pk = self.pk(agent_id);
        let mut items = match &self.backend {
            DurableBackend::Memory(mem) => mem
                .lock()
                .expect("durable usage memory lock")
                .get(&pk)
                .map(|entries| entries.values().cloned().collect::<Vec<_>>())
                .unwrap_or_default(),
            DurableBackend::Dynamo { client, table_name } => {
                let mut rows = Vec::new();
                let mut start_key = None;
                loop {
                    let mut req = client
                        .query()
                        .table_name(table_name)
                        .key_condition_expression("pk = :pk")
                        .expression_attribute_values(":pk", AttributeValue::S(pk.clone()));
                    if let Some(key) = start_key.take() {
                        req = req.set_exclusive_start_key(Some(key));
                    }
                    let out = req
                        .send()
                        .await
                        .map_err(|err| DurableUsageError::Unavailable(err.to_string()))?;
                    for item in out.items() {
                        if let Some(raw) = attr_s(item, "payload") {
                            let record: UsageRecord = serde_json::from_str(raw)
                                .map_err(|err| DurableUsageError::Invalid(err.to_string()))?;
                            rows.push(record);
                        }
                    }
                    match out.last_evaluated_key() {
                        Some(key) if !key.is_empty() => start_key = Some(key.clone()),
                        _ => break,
                    }
                }
                rows
            }
        };
        items.sort_by(|a, b| {
            b.recorded_at_ms
                .cmp(&a.recorded_at_ms)
                .then_with(|| b.generation_id.cmp(&a.generation_id))
                .then_with(|| a.kind.as_str().cmp(b.kind.as_str()))
        });
        Ok(items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tessera_core::types::CostDetails;

    fn sample_record(
        agent_id: &str,
        generation_id: &str,
        kind: UsageRecordKind,
        recorded_at_ms: u64,
        cost_usd: f64,
    ) -> UsageRecord {
        UsageRecord {
            agent_id: agent_id.into(),
            session_id: "thr-1".into(),
            generation_id: generation_id.into(),
            kind,
            service: Some("isoquant".into()),
            model: Some("deepseek-v4.1-flash".into()),
            input_tokens: 1_000,
            output_tokens: 200,
            total_tokens: 1_200,
            cached_input_tokens: 100,
            reasoning_tokens: 50,
            cost_nano_usd: cost_usd_to_nano_usd(Some(cost_usd)),
            cost_usd: Some(cost_usd),
            cost_estimated: true,
            cost_details: CostDetails::from_parts(
                cost_usd,
                Some(0.000054),
                Some(0.000078),
                Some(0.0000005),
            ),
            steps: 1,
            recorded_at_ms,
        }
    }

    #[tokio::test]
    async fn durable_usage_store_memory_isolates_agents_and_kinds() {
        let store = DurableUsageStore::memory(Keys::with_prefix("test:"));
        let gen_a = sample_record(
            "agent-a",
            "g-1",
            UsageRecordKind::Generation,
            100,
            0.0001325,
        );
        let cmp_a = sample_record("agent-a", "g-1", UsageRecordKind::Compaction, 200, 0.00004);
        let gen_b = sample_record("agent-b", "g-1", UsageRecordKind::Generation, 300, 0.0002);

        store.put(&gen_a).await.unwrap();
        store.put(&cmp_a).await.unwrap();
        store.put(&gen_b).await.unwrap();

        assert_eq!(
            store
                .get("agent-a", "g-1", UsageRecordKind::Generation)
                .await
                .unwrap(),
            Some(gen_a.clone())
        );
        assert_eq!(
            store
                .get("agent-a", "g-1", UsageRecordKind::Compaction)
                .await
                .unwrap(),
            Some(cmp_a.clone())
        );
        assert_eq!(
            store
                .get("agent-b", "g-1", UsageRecordKind::Compaction)
                .await
                .unwrap(),
            None
        );

        let list_a = store.list_for_agent("agent-a").await.unwrap();
        assert_eq!(list_a, vec![cmp_a, gen_a]);
        let list_b = store.list_for_agent("agent-b").await.unwrap();
        assert_eq!(list_b, vec![gen_b]);
    }
}
