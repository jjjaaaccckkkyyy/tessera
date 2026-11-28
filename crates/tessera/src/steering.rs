//! Caller steering: per-message lists the door appends to, the generation
//! loop drains at its processing boundaries, and the settle `MULTI` deletes.
//!
//! An intake `202` means accepted, not applied: the list waits for the next
//! boundary. Members are JSON `{"steeringId","text"}` so byte-identical
//! reposts deduplicate against the list itself; a redelivery clears the previous
//! delivery's leftovers at claim (see `drain`), and the settled-mark turns
//! late posts into `409`.

use redis::aio::ConnectionManager;
use serde_json::{Value, json};

use crate::envelope::schema::{Keys as Strictness, Presence, Schema, StrCheck};
use crate::keys::Keys;

/// How many pending steers one push holds; exact retries still succeed at
/// capacity (the dedupe check runs before the cap check).
pub const STEERING_CAP: usize = 64;
/// How long one accepted steer lives on its push's list; every accepted
/// append refreshes the window.
pub const DEFAULT_STEERING_TTL_SECONDS: u64 = 900;
/// The UTF-8 byte bound on one steering text.
pub const DEFAULT_STEERING_MAX_TEXT_BYTES: usize = 8192;

/// The append Lua: settled beats already-seen beats the cap, and the expiry
/// rides the same script as the `RPUSH` — there is never a bare `EXPIRE`.
/// The push's steering rides a list in append order, like the source record.
const APPEND_SCRIPT: &str = r"if redis.call('GET', KEYS[1]) ~= false then return 'settled' end
local members = redis.call('LRANGE', KEYS[2], 0, -1)
for _, member in ipairs(members) do
  if member == ARGV[1] then
    redis.call('EXPIRE', KEYS[2], tonumber(ARGV[2]))
    return 'duplicate'
  end
end
if #members >= tonumber(ARGV[3]) then return 'overflow' end
redis.call('RPUSH', KEYS[2], ARGV[1])
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[2]))
return 'accepted'";

/// The drain Lua: `LRANGE` + `DEL` in one step so concurrent appends are
/// never lost between the read and the delete. Members come back in append
/// order, so the first steered entry stays first.
const DRAIN_SCRIPT: &str = r"local members = redis.call('LRANGE', KEYS[1], 0, -1)
redis.call('DEL', KEYS[1])
return members";

/// Operator knobs for the steering door.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SteeringKnobs {
    pub ttl_seconds: u64,
    pub max_text_bytes: usize,
}

impl Default for SteeringKnobs {
    fn default() -> Self {
        Self {
            ttl_seconds: DEFAULT_STEERING_TTL_SECONDS,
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

/// Appends one entry to the push's list. A Redis failure — including a
/// wrong-typed key — is an `Err` so the door fails closed with 503.
pub async fn append(
    con: &mut ConnectionManager,
    keys: &Keys,
    message_id: &str,
    entry: &SteeringEntry,
    knobs: &SteeringKnobs,
) -> Result<AppendOutcome, redis::RedisError> {
    let reply: String = redis::Script::new(APPEND_SCRIPT)
        .key(keys.settled(message_id))
        .key(keys.steering(message_id))
        .arg(member_bytes(entry))
        .arg(knobs.ttl_seconds)
        .arg(STEERING_CAP)
        .invoke_async(con)
        .await?;
    match reply.as_str() {
        "accepted" => Ok(AppendOutcome::Accepted),
        "duplicate" => Ok(AppendOutcome::Duplicate),
        "settled" => Ok(AppendOutcome::Settled),
        "overflow" => Ok(AppendOutcome::Overflow),
        _ => Err(redis::RedisError::from(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid steering append reply",
        ))),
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

/// Drains the push's list through the drain Lua. Malformed members are
/// skipped with one `WARN` each (never carrying the text); a Redis failure
/// is an `Err` so the boundary fails open with its own single `WARN`.
pub async fn drain(
    con: &mut ConnectionManager,
    keys: &Keys,
    message_id: &str,
) -> Result<SteeringRead, redis::RedisError> {
    let members: Vec<String> = redis::Script::new(DRAIN_SCRIPT)
        .key(keys.steering(message_id))
        .invoke_async(con)
        .await?;
    Ok(parse_members(members, message_id))
}

/// Parses drained members, skipping malformed ones. Well-formed siblings
/// still inject, and an all-malformed list drains clean.
pub fn parse_members(members: Vec<String>, message_id: &str) -> SteeringRead {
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
                tracing::warn!(
                    message_id,
                    err = "payload is not valid JSON",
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
                tracing::warn!(
                    message_id,
                    err = %detail,
                    "malformed steering entry skipped"
                );
            } else {
                tracing::warn!(
                    message_id,
                    steering_id = %steering_id,
                    err = %detail,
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
