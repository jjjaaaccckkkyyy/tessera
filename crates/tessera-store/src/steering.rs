//! Caller steering: per-push member arrays the door appends to inside the
//! generation record, the generation loop drains at its processing
//! boundaries, and the settle `MULTI` clears.
//!
//! An intake `202` means accepted, not applied: the members wait for the
//! next boundary. Members are JSON `{"steeringId","text"}` so byte-identical
//! reposts deduplicate against the array itself; a redelivery clears the
//! previous delivery's leftovers at claim (see `drain`), and a `settled`
//! record status inside the settled window turns late posts into `409`.

use std::sync::LazyLock;

use redis::aio::ConnectionManager;
use serde_json::{Value, json};

use crate::record::{
    GENERATION_RECORD_STEERING_COUNT_FIELD, GENERATION_RECORD_STEERING_JSON_FIELD,
};
use tessera_core::envelope::schema::{Keys as Strictness, Presence, Schema, StrCheck};
use tessera_core::keys::Keys;
/// How many pending steers one push holds; exact retries still succeed at
/// capacity (the dedupe check runs before the cap check).
pub const STEERING_CAP: usize = 64;
/// The UTF-8 byte bound on one steering text.
pub const DEFAULT_STEERING_MAX_TEXT_BYTES: usize = 8192;
/// How long a `settled` record refuses steering, in seconds.
pub const DEFAULT_STEERING_SETTLED_WINDOW_SECONDS: u64 = 300;

/// Operator knobs for the steering door.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SteeringKnobs {
    pub settled_window_seconds: u64,
    pub record_ttl_seconds: u64,
    pub max_text_bytes: usize,
}

impl Default for SteeringKnobs {
    fn default() -> Self {
        Self {
            settled_window_seconds: DEFAULT_STEERING_SETTLED_WINDOW_SECONDS,
            record_ttl_seconds: tessera_core::types::DEFAULT_SEEN_TTL_SECONDS,
            max_text_bytes: DEFAULT_STEERING_MAX_TEXT_BYTES,
        }
    }
}

/// Everything the steering door route needs beyond the envelope inlet.
#[derive(Clone)]
pub struct SteeringDeps {
    pub redis: ConnectionManager,
    pub keys: Keys,
    pub knobs: SteeringKnobs,
}

/// One validated steering entry: the caller's `steeringId` plus its text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SteeringEntry {
    pub steering_id: String,
    pub text: String,
}

/// Validates a steering request body. `Err` carries the 400 `detail` for the
/// first issue, formatted as `<path>: <message>`.
pub fn validate_steering_body(
    wire: &Value,
    max_text_bytes: usize,
) -> Result<SteeringEntry, String> {
    let schema = Schema::Object(
        vec![
            (
                "steeringId",
                Presence::Required,
                Schema::Str(vec![StrCheck::Min(1, None)]),
            ),
            (
                "text",
                Presence::Required,
                Schema::Str(vec![
                    StrCheck::Min(1, None),
                    StrCheck::MaxBytes(max_text_bytes),
                ]),
            ),
        ],
        Strictness::Strict,
        None,
    );
    let parsed = schema.run(Some(wire));
    if let Some(first) = parsed.issues.first() {
        return Err(first.detail());
    }
    let Value::Object(map) = parsed.value else {
        return Err("(root): Invalid input: expected object, received null".into());
    };
    let steering_id = map
        .get("steeringId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let text = map
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok(SteeringEntry { steering_id, text })
}

/// The list member: `{"steeringId","text"}` in field order, so identical posts
/// serialize byte-identically and the member scan itself is the dedupe.
pub fn member_bytes(entry: &SteeringEntry) -> String {
    json!({"steeringId": entry.steering_id, "text": entry.text}).to_string()
}

/// What one append did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendOutcome {
    Accepted,
    Duplicate,
    Settled,
    Overflow,
}

/// Atomic Redis Lua append matching `settled_within_window` and
/// `parse_steering_array`: checks the settled gate from `settledAtMs`,
/// parses and validates `steeringJson`, deduplicates before checking the cap,
/// writes `steeringCount` + `steeringJson`, and refreshes the record TTL in
/// one atomic step so concurrent callers and daemons never exceed the cap.
static APPEND_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| redis::Script::new(APPEND_LUA));

const APPEND_LUA: &str = r#"
local key = KEYS[1]
local wire = ARGV[1]
local cap = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local window_secs = tonumber(ARGV[4])
local now_ms = tonumber(ARGV[5])
local max_safe_int = 9007199254740991

local vals = redis.call("HMGET", key, "status", "settledAtMs", "steeringJson")
local status = vals[1]
local settled_at = vals[2]
local raw = vals[3]

if status == "settled" then
  if not settled_at or settled_at == "" then
    return {"settled", 0}
  end
  if not string.match(settled_at, "^%-?%d+$") then
    return {"settled", 0}
  end
  local at = tonumber(settled_at)
  if not at or at < -max_safe_int or at > max_safe_int then
    return {"settled", 0}
  end
  if (now_ms - at) <= (window_secs * 1000) then
    return {"settled", 0}
  end
end

local members = {}
if raw and raw ~= "" then
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or type(decoded) ~= "table" then
    return redis.error_reply("ERR invalid steering array payload")
  end
  local count = 0
  for k, v in pairs(decoded) do
    if type(k) ~= "number" or k < 1 or math.floor(k) ~= k or type(v) ~= "string" then
      return redis.error_reply("ERR invalid steering array payload")
    end
    count = count + 1
  end
  if count ~= #decoded then
    return redis.error_reply("ERR invalid steering array payload")
  end
  members = decoded
end

for _, member in ipairs(members) do
  if member == wire then
    redis.call("EXPIRE", key, ttl)
    return {"duplicate", #members}
  end
end

if #members >= cap then
  return {"overflow", #members}
end

table.insert(members, wire)
local after = #members
redis.call("HSET", key, "steeringCount", after, "steeringJson", cjson.encode(members))
redis.call("EXPIRE", key, ttl)
return {"accepted", after}
"#;

/// Appends one entry to the push's record atomically via a Redis Lua script:
/// checks the settled gate from `settledAtMs`, deduplicates byte-identical
/// reposts before checking the cap (refreshing the TTL even on duplicates),
/// then writes count, array, and TTL in one atomic step. A Redis failure,
/// including a corrupt array or wrong-typed record, returns `Err` so the door
/// fails closed with 503.
pub async fn append(
    con: &mut ConnectionManager,
    keys: &Keys,
    generation_id: &str,
    entry: &SteeringEntry,
    knobs: &SteeringKnobs,
) -> Result<AppendOutcome, redis::RedisError> {
    let key = keys.generation_record(generation_id);
    let wire = member_bytes(entry);
    let (outcome, members): (String, usize) = APPEND_SCRIPT
        .key(&key)
        .arg(&wire)
        .arg(STEERING_CAP)
        .arg(knobs.record_ttl_seconds)
        .arg(knobs.settled_window_seconds)
        .arg(crate::record::now_ms())
        .invoke_async(con)
        .await?;
    match outcome.as_str() {
        "settled" => {
            log::debug!(
                generation_id,
                steering_id:% = entry.steering_id,
                bytes = entry.text.len(),
                outcome = "settled";
                "steering append"
            );
            Ok(AppendOutcome::Settled)
        }
        "duplicate" => {
            log::debug!(
                generation_id,
                steering_id:% = entry.steering_id,
                bytes = entry.text.len(),
                members,
                outcome = "duplicate";
                "steering append"
            );
            Ok(AppendOutcome::Duplicate)
        }
        "overflow" => {
            log::debug!(
                generation_id,
                steering_id:% = entry.steering_id,
                bytes = entry.text.len(),
                members,
                outcome = "overflow";
                "steering append"
            );
            Ok(AppendOutcome::Overflow)
        }
        "accepted" => {
            log::debug!(
                generation_id,
                steering_id:% = entry.steering_id,
                bytes = entry.text.len(),
                members,
                outcome = "accepted";
                "steering append"
            );
            Ok(AppendOutcome::Accepted)
        }
        other => Err(redis::RedisError::from(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unexpected steering append outcome: {other}"),
        ))),
    }
}

/// Parses the record's steering array back into member wires. A corrupt
/// array fails closed: the door cannot dedupe against bytes it cannot read,
/// so the append answers 503 instead of risking a double entry or a lost
/// cap. Missing or empty reads as no members.
fn parse_steering_array(raw: Option<&str>) -> Result<Vec<String>, redis::RedisError> {
    match raw {
        None | Some("") => Ok(Vec::new()),
        Some(raw) => match serde_json::from_str::<Vec<serde_json::Value>>(raw) {
            Ok(members) if members.iter().all(|member| member.is_string()) => Ok(members
                .into_iter()
                .filter_map(|member| member.as_str().map(str::to_owned))
                .collect()),
            _ => Err(redis::RedisError::from(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid steering array payload",
            ))),
        },
    }
}

/// What one boundary drain read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SteeringRead {
    pub entries: Vec<SteeringEntry>,
}

impl SteeringRead {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Drains the push's record: reads the steering array and clears both
/// steering fields in one MULTI, so a concurrent append lands wholly before
/// the read (and is drained with it) or wholly after the clear (and waits
/// for the next boundary) — never in between. Malformed members are skipped
/// with one `WARN` each (never carrying the text); a Redis failure, or a
/// corrupt array, is an `Err` so the boundary fails open with its own
/// single `WARN`.
pub async fn drain(
    con: &mut ConnectionManager,
    keys: &Keys,
    generation_id: &str,
) -> Result<SteeringRead, redis::RedisError> {
    let key = keys.generation_record(generation_id);
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("HMGET")
        .arg(&key)
        .arg(GENERATION_RECORD_STEERING_JSON_FIELD)
        .cmd("HDEL")
        .arg(&key)
        .arg(GENERATION_RECORD_STEERING_COUNT_FIELD)
        .arg(GENERATION_RECORD_STEERING_JSON_FIELD);
    let (json, _cleared): (Vec<Option<String>>, i64) = pipe.query_async(con).await?;
    let raw = json.into_iter().next().flatten();
    let members = match raw.as_deref() {
        None | Some("") => Vec::new(),
        Some(raw) => parse_steering_array(Some(raw))?,
    };
    Ok(parse_members(members, generation_id))
}

/// Parses drained members, skipping malformed ones. Well-formed siblings
/// still inject, and an all-malformed list drains clean.
pub fn parse_members(members: Vec<String>, generation_id: &str) -> SteeringRead {
    let schema = Schema::Object(
        vec![
            (
                "steeringId",
                Presence::Required,
                Schema::Str(vec![StrCheck::Min(1, None)]),
            ),
            ("text", Presence::Required, Schema::Str(vec![])),
        ],
        Strictness::Strip,
        None,
    );
    let mut entries = Vec::new();
    for member in members {
        let wire: Value = match serde_json::from_str(&member) {
            Ok(wire) => wire,
            Err(_) => {
                // The serde message is fixed text: it must never quote the
                // member, which may carry steer text.
                log::warn!(
                    generation_id,
                    err = "payload is not valid JSON";
                    "malformed steering entry skipped"
                );
                continue;
            }
        };
        let steering_id = wire
            .get("steeringId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let parsed = schema.run(Some(&wire));
        if let Some(first) = parsed.issues.first() {
            let detail = first.detail();
            if steering_id.is_empty() {
                log::warn!(
                    generation_id,
                    err:% = detail;
                    "malformed steering entry skipped"
                );
            } else {
                log::warn!(
                    generation_id,
                    steering_id:% = steering_id,
                    err:% = detail;
                    "malformed steering entry skipped"
                );
            }
            continue;
        }
        let text = wire
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        entries.push(SteeringEntry { steering_id, text });
    }
    SteeringRead { entries }
}

/// One injected model message.
pub fn human_message(entry: &SteeringEntry) -> String {
    format!("[caller steering] {}", entry.text)
}

/// Accumulates one generation's injected steering ids across boundaries.
/// The outcome's `steering.applied` lists them (min 1) and is omitted when
/// none were injected.
#[derive(Clone, Debug, Default)]
pub struct SteeringSession {
    applied: Vec<String>,
}

impl SteeringSession {
    /// Records a boundary's drain and returns its injected messages.
    pub fn inject(&mut self, read: &SteeringRead) -> Vec<String> {
        let mut messages = Vec::with_capacity(read.entries.len());
        for entry in &read.entries {
            self.applied.push(entry.steering_id.clone());
            messages.push(human_message(entry));
        }
        messages
    }

    pub fn applied(&self) -> &[String] {
        &self.applied
    }

    /// The `steering` outcome object, or `None` when nothing injected.
    pub fn applied_value(&self) -> Option<Value> {
        if self.applied.is_empty() {
            None
        } else {
            Some(json!({"applied": self.applied}))
        }
    }
}
