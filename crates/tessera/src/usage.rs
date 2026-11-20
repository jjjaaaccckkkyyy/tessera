//! The usage ledger: one Redis hash per messageId accumulating every billed
//! model step, failed attempts included. Cost accrues as integer nanodollars
//! so redeliveries cannot drift a float sum, and the settled total is
//! reported only when every executed step carried a usage frame.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};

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

/// The ledger behind `tessera:usage:<messageId>`. Memory is the hermetic
/// stand-in; Redis is production (one MULTI per step, the same presence
/// rule on both).
#[derive(Clone)]
pub enum UsageLedger {
    Redis(RedisUsageLedger),
    Memory(MemoryUsageLedger),
}

impl UsageLedger {
    /// Production: every step runs one MULTI (`HINCRBY`s plus the seen-TTL
    /// `EXPIRE`) against `key_prefix`.
    pub fn redis(redis: ConnectionManager, key_prefix: &str, ttl_seconds: u64) -> Self {
        Self::Redis(RedisUsageLedger::new(redis, key_prefix, ttl_seconds))
    }

    /// Hermetic stand-in with the same accumulation and presence rule.
    pub fn memory() -> Self {
        Self::Memory(MemoryUsageLedger::default())
    }

    /// Fails open: a Redis write error WARNs naming the messageId and taints
    /// it, so no later read can emit an unverified sum.
    pub async fn record_step(&self, message_id: &str, step: Option<UsageFrame>) {
        match self {
            Self::Redis(ledger) => ledger.record_step(message_id, step).await,
            Self::Memory(ledger) => ledger.record_step(message_id, step).await,
        }
    }

    /// `None` when no step recorded, when any step lacked a frame, when the
    /// message was tainted by a write error, or when the hash is corrupt.
    pub async fn read_total(&self, message_id: &str) -> Option<UsageTotal> {
        match self {
            Self::Redis(ledger) => ledger.read_total(message_id).await,
            Self::Memory(ledger) => ledger.read_total(message_id).await,
        }
    }
}

/// The production ledger over a Redis hash per messageId.
#[derive(Clone)]
pub struct RedisUsageLedger {
    redis: ConnectionManager,
    key_prefix: String,
    ttl_seconds: u64,
    tainted: Arc<Mutex<HashSet<String>>>,
}

impl RedisUsageLedger {
    pub fn new(redis: ConnectionManager, key_prefix: &str, ttl_seconds: u64) -> Self {
        Self {
            redis,
            key_prefix: key_prefix.to_owned(),
            ttl_seconds,
            tainted: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    fn key(&self, message_id: &str) -> String {
        format!("{}usage:{message_id}", self.key_prefix)
    }

    pub async fn record_step(&self, message_id: &str, step: Option<UsageFrame>) {
        let key = self.key(message_id);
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
        let mut con = self.redis.clone();
        let result: redis::RedisResult<()> = pipe.query_async(&mut con).await;
        if let Err(error) = result {
            self.tainted
                .lock()
                .expect("usage taint lock")
                .insert(message_id.to_owned());
            tracing::warn!(
                %error,
                message_id,
                "usage ledger write failed — the settled usage stays absent"
            );
        }
    }

    pub async fn read_total(&self, message_id: &str) -> Option<UsageTotal> {
        if self
            .tainted
            .lock()
            .expect("usage taint lock")
            .contains(message_id)
        {
            return None;
        }
        let mut con = self.redis.clone();
        let hash: HashMap<String, String> = match redis::cmd("HGETALL")
            .arg(self.key(message_id))
            .query_async(&mut con)
            .await
        {
            Ok(hash) => hash,
            Err(error) => {
                tracing::warn!(
                    %error,
                    message_id,
                    "usage ledger read failed — the settled usage stays absent"
                );
                return None;
            }
        };
        let mut counts = HashMap::with_capacity(hash.len());
        for (field, value) in &hash {
            match value.parse::<i64>() {
                Ok(count) => {
                    counts.insert(field.clone(), count);
                }
                Err(_) => return None,
            }
        }
        total_from_counts(&counts)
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
    pub async fn record_step(&self, message_id: &str, step: Option<UsageFrame>) {
        let mut totals = self.totals.lock().expect("usage totals lock");
        let entry = totals.entry(message_id.to_owned()).or_default();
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
    }

    pub async fn read_total(&self, message_id: &str) -> Option<UsageTotal> {
        let totals = self.totals.lock().expect("usage totals lock");
        let entry = totals.get(message_id)?;
        let mut counts = HashMap::new();
        counts.insert("steps".to_owned(), entry.steps);
        counts.insert("missingSteps".to_owned(), entry.missing_steps);
        counts.insert("inputTokens".to_owned(), entry.input_tokens);
        counts.insert("outputTokens".to_owned(), entry.output_tokens);
        counts.insert("totalTokens".to_owned(), entry.total_tokens);
        counts.insert("costNanoUsd".to_owned(), entry.cost_nano_usd);
        counts.insert("costedSteps".to_owned(), entry.costed_steps);
        if let Some(cached) = entry.cached_input_tokens {
            counts.insert("cachedInputTokens".to_owned(), cached);
        }
        counts.insert("estimatedSteps".to_owned(), entry.estimated_steps);
        total_from_counts(&counts)
    }
}

/// The presence rule both ledgers share: steps from failed attempts stay in
/// the hash, so a later delivered read reports all billed steps — but any
/// missing frame, an empty hash, or a corrupt one omits the total (never
/// zero, never partial).
fn total_from_counts(counts: &HashMap<String, i64>) -> Option<UsageTotal> {
    let at = |field: &str| counts.get(field).copied().unwrap_or(0);
    if at("steps") < 1 || at("missingSteps") != 0 {
        return None;
    }
    Some(UsageTotal {
        input_tokens: at("inputTokens"),
        output_tokens: at("outputTokens"),
        total_tokens: at("totalTokens"),
        cost_usd: (at("costedSteps") > 0).then(|| at("costNanoUsd") as f64 / NANO_USD_PER_USD),
        cached_input_tokens: counts.get("cachedInputTokens").copied(),
        cost_estimated: (at("estimatedSteps") > 0).then_some(true),
    })
}
