//! Server-owned Agent context: one JSON value per agent + interface,
//! shaped like the assembler's input (`{summary, messages[]}`).
//!
//! Only settled `delivered` pairs append, as one human message plus one AI
//! reply; failed, stale, cap-exceeded, and retryable attempts never touch the
//! store. Appends are a single Lua script, so concurrent generations on one
//! agent + interface stay lock-free with server-side atomicity (arrival order
//! wins; interleavings stay undefined per ADR-0005). Every append refreshes
//! the idle TTL; writes never trim — the 200-message cap is compaction's job.

use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};

use crate::envelope::Envelope;
use crate::keys::Keys;
use crate::outlet::{CallbackBody, Outcome};

/// Idle expiry refreshed by every append: 30 days.
pub const CONTEXT_IDLE_TTL_SECONDS: u64 = 30 * 24 * 60 * 60;
/// The rolling message cap. Enforced by compaction, never by writes.
pub const CONTEXT_MESSAGE_CAP: usize = 200;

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
}

/// One replayable turn of Agent context.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextMessage {
    pub role: ContextRole,
    pub text: String,
}

/// The stored conversation state: a compaction-written summary plus the
/// recent turns. Empty is `{"summary":"","messages":[]}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentContext {
    pub summary: String,
    pub messages: Vec<ContextMessage>,
}

impl AgentContext {
    pub fn empty() -> Self {
        Self {
            summary: String::new(),
            messages: Vec::new(),
        }
    }
}

/// Appends one human/AI pair to the JSON value at `KEYS[1]` and refreshes its
/// idle TTL to `ARGV[3]`, atomically. A missing key starts from empty; a
/// value that is not our shape is rebuilt (messages that are not
/// `{role, text}` pairs are dropped) so one bad write can never wedge the
/// conversation. Returns the message count after the append.
const APPEND_PAIR_LUA: &str = r#"
local raw = redis.call('GET', KEYS[1])
local ctx = nil
if raw then
  local ok, decoded = pcall(cjson.decode, raw)
  if ok and type(decoded) == 'table' then
    ctx = decoded
  end
end
if ctx == nil then
  ctx = {}
end
if type(ctx['summary']) ~= 'string' then
  ctx['summary'] = ''
end
local clean = {}
local existing = ctx['messages']
if type(existing) == 'table' then
  for _, entry in ipairs(existing) do
    if type(entry) == 'table'
      and (entry['role'] == 'human' or entry['role'] == 'ai')
      and type(entry['text']) == 'string' then
      clean[#clean + 1] = entry
    end
  end
end
clean[#clean + 1] = { role = 'human', text = ARGV[1] }
clean[#clean + 1] = { role = 'ai', text = ARGV[2] }
ctx['messages'] = clean
redis.call('SET', KEYS[1], cjson.encode(ctx), 'EX', ARGV[3])
return #clean
"#;

/// Rewrites the summary and drops the first `ARGV[1]` stored messages at
/// `KEYS[1]`, refreshing the idle TTL to `ARGV[3]` — all atomically. A
/// missing key reads as "nothing to compact" (`-1`): the value expired
/// between the load and the rewrite, so there is nothing to trim. A value
/// that is not our shape keeps its valid pairs (same rebuild as the append
/// path) so concurrent appends landing mid-compaction are never lost: only
/// the prefix read for the fold is dropped, never the freshly appended
/// tail. Returns the message count kept.
const COMPACT_REWRITE_LUA: &str = r#"
local raw = redis.call('GET', KEYS[1])
if not raw then
  return -1
end
local ok, decoded = pcall(cjson.decode, raw)
local ctx = nil
if ok and type(decoded) == 'table' then
  ctx = decoded
end
if ctx == nil then
  ctx = {}
end
if type(ctx['summary']) ~= 'string' then
  ctx['summary'] = ''
end
local clean = {}
local existing = ctx['messages']
if type(existing) == 'table' then
  for _, entry in ipairs(existing) do
    if type(entry) == 'table'
      and (entry['role'] == 'human' or entry['role'] == 'ai')
      and type(entry['text']) == 'string' then
      clean[#clean + 1] = entry
    end
  end
end
local drop = tonumber(ARGV[1])
if drop == nil or drop < 0 then
  drop = 0
end
if drop > #clean then
  drop = #clean
end
local kept = {}
for i = drop + 1, #clean do
  kept[#kept + 1] = clean[i]
end
ctx['summary'] = ARGV[2]
ctx['messages'] = kept
redis.call('SET', KEYS[1], cjson.encode(ctx), 'EX', ARGV[3])
return #kept
"#;

#[derive(Debug, thiserror::Error)]
pub enum ContextError {
    /// The store could not be reached. Callers must treat this as "unknown",
    /// never as a new conversation.
    #[error("context store unavailable: {0}")]
    Unavailable(String),
}

impl From<redis::RedisError> for ContextError {
    fn from(error: redis::RedisError) -> Self {
        Self::Unavailable(error.to_string())
    }
}

#[derive(Clone)]
pub struct ContextStore {
    redis: ConnectionManager,
    keys: Keys,
    idle_ttl_seconds: u64,
}

impl ContextStore {
    pub fn new(redis: ConnectionManager, keys: Keys, idle_ttl_seconds: u64) -> Self {
        Self {
            redis,
            keys,
            idle_ttl_seconds,
        }
    }

    pub fn key_for(&self, agent_id: &str, interface_id: &str) -> String {
        self.keys.context(agent_id, interface_id)
    }

    /// Loads the conversation state. A missing key reads as empty; a value
    /// that is not our JSON shape also reads as empty (with a WARN) because
    /// only this store writes the key. A Redis failure is an error, never an
    /// empty conversation.
    pub async fn load(
        &self,
        agent_id: &str,
        interface_id: &str,
    ) -> Result<AgentContext, ContextError> {
        let mut con = self.redis.clone();
        let raw: Option<String> = redis::cmd("GET")
            .arg(self.key_for(agent_id, interface_id))
            .query_async(&mut con)
            .await?;
        let Some(raw) = raw else {
            return Ok(AgentContext::empty());
        };
        match serde_json::from_str(&raw) {
            Ok(context) => Ok(context),
            Err(error) => {
                tracing::warn!(
                    agent_id,
                    interface_id,
                    %error,
                    "context value is not our shape; reading it as empty"
                );
                Ok(AgentContext::empty())
            }
        }
    }

    /// Appends one delivered pair and refreshes the idle TTL. Returns the
    /// message count after the append.
    pub async fn append_delivered(
        &self,
        agent_id: &str,
        interface_id: &str,
        human: &str,
        ai: &str,
    ) -> Result<u64, ContextError> {
        let mut con = self.redis.clone();
        let count: i64 = redis::cmd("EVAL")
            .arg(APPEND_PAIR_LUA)
            .arg(1)
            .arg(self.key_for(agent_id, interface_id))
            .arg(human)
            .arg(ai)
            .arg(self.idle_ttl_seconds)
            .query_async(&mut con)
            .await?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// Rewrites the summary and drops the first `drop_first` stored
    /// messages, atomically. Returns the kept message count, or `None` when
    /// the key is missing (expired between the load and the rewrite).
    pub async fn compact_rewrite(
        &self,
        agent_id: &str,
        interface_id: &str,
        drop_first: u64,
        summary: &str,
    ) -> Result<Option<u64>, ContextError> {
        let mut con = self.redis.clone();
        let kept: i64 = redis::cmd("EVAL")
            .arg(COMPACT_REWRITE_LUA)
            .arg(1)
            .arg(self.key_for(agent_id, interface_id))
            .arg(drop_first.to_string())
            .arg(summary)
            .arg(self.idle_ttl_seconds)
            .query_async(&mut con)
            .await?;
        Ok(u64::try_from(kept).ok())
    }
}
/// The store seam the postprocess consumer compacts through: load the
/// conversation, then rewrite it with the fresh summary. [`ContextStore`]
/// is the production implementation; hermetic consumer tests bring their
/// own memory backend. Boxed futures keep the trait object-safe.
pub trait ContextStorePort: Send + Sync {
    fn load(
        &self,
        agent_id: &str,
        interface_id: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<AgentContext, ContextError>> + Send + '_>>;
    fn compact_rewrite(
        &self,
        agent_id: &str,
        interface_id: &str,
        drop_first: u64,
        summary: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Option<u64>, ContextError>> + Send + '_>>;
}

impl ContextStorePort for ContextStore {
    fn load(
        &self,
        agent_id: &str,
        interface_id: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<AgentContext, ContextError>> + Send + '_>>
    {
        let this = self.clone();
        let agent_id = agent_id.to_owned();
        let interface_id = interface_id.to_owned();
        Box::pin(async move { ContextStore::load(&this, &agent_id, &interface_id).await })
    }

    fn compact_rewrite(
        &self,
        agent_id: &str,
        interface_id: &str,
        drop_first: u64,
        summary: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Option<u64>, ContextError>> + Send + '_>>
    {
        let this = self.clone();
        let agent_id = agent_id.to_owned();
        let interface_id = interface_id.to_owned();
        let summary = summary.to_owned();
        Box::pin(async move {
            ContextStore::compact_rewrite(&this, &agent_id, &interface_id, drop_first, &summary)
                .await
        })
    }
}

/// Settles one outcome into the store: appends the human text plus the AI
/// reply when the outcome is delivered, and touches nothing otherwise.
/// Returns whether a pair was appended. The drain calls this between the
/// outlet POST and the marks MULTI, so a failed append leaves the message
/// for redelivery instead of settling a history gap.
pub async fn append_settled_pair(
    store: &ContextStore,
    envelope: &Envelope,
    body: &CallbackBody,
) -> Result<bool, ContextError> {
    if body.outcome != Outcome::Delivered {
        return Ok(false);
    }
    let history_text = match envelope.attachments() {
        Some(attachments) if !attachments.is_empty() => {
            crate::envelope::format_attachment_history_text(envelope.message_text(), &attachments)
        }
        _ => envelope.message_text().to_owned(),
    };
    store
        .append_delivered(
            envelope.agent_id(),
            envelope.interface_id(),
            &history_text,
            body.reply_text.as_deref().unwrap_or_default(),
        )
        .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_context_serializes_to_the_assembler_shape() {
        assert_eq!(
            serde_json::to_string(&AgentContext::empty()).unwrap(),
            r#"{"summary":"","messages":[]}"#
        );
    }

    #[test]
    fn roles_serialize_as_human_and_ai() {
        let context = AgentContext {
            summary: String::new(),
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
        };
        assert_eq!(
            serde_json::to_string(&context).unwrap(),
            r#"{"summary":"","messages":[{"role":"human","text":"hi"},{"role":"ai","text":"hello"}]}"#
        );
    }

    #[test]
    fn the_store_key_scopes_state_by_agent_and_interface() {
        let keys = Keys::with_prefix("tessera-test:");
        assert_eq!(
            keys.context("agent-7", "web"),
            "tessera-test:context:agent-7:web"
        );
        assert_ne!(
            keys.context("agent-7", "web"),
            keys.context("agent-7", "discord")
        );
        assert_ne!(
            keys.context("agent-7", "web"),
            keys.context("agent-8", "web")
        );
    }

    #[test]
    fn knob_defaults_match_the_spec() {
        assert_eq!(CONTEXT_IDLE_TTL_SECONDS, 2_592_000);
        assert_eq!(CONTEXT_MESSAGE_CAP, 200);
    }

    /// A store nobody can reach: any Redis touch fails fast (nothing
    /// listens on port 1), so `Ok(false)` proves the outcome never touched
    /// the store.
    fn unreachable_store() -> ContextStore {
        let client = redis::Client::open("redis://127.0.0.1:1/").expect("a client always builds");
        let manager = client
            .get_connection_manager_lazy(
                redis::aio::ConnectionManagerConfig::new()
                    .set_number_of_retries(0)
                    .set_connection_timeout(Some(std::time::Duration::from_millis(200))),
            )
            .expect("lazy builds without connecting");
        ContextStore::new(manager, Keys::with_prefix("tessera-test:"), 60)
    }

    fn test_envelope() -> Envelope {
        let wire = serde_json::json!({
            "v": 1,
            "agentId": "agent-7",
            "interfaceId": "web",
            "messageText": "hello there",
            "messageId": "msg-1",
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-18T10:00:00.000Z"
        });
        crate::envelope::validate_envelope(&wire, &[]).expect("the fixture is valid")
    }

    #[tokio::test]
    async fn non_delivered_outcomes_never_touch_the_store() {
        let store = unreachable_store();
        let envelope = test_envelope();
        for error in [
            "stale-envelope-dropped",
            "delivery-cap-exceeded",
            "something broke",
        ] {
            let body = CallbackBody::failed(&envelope, error);
            assert!(
                !append_settled_pair(&store, &envelope, &body).await.unwrap(),
                "{error} must not append"
            );
        }
    }

    #[tokio::test]
    async fn delivered_outcomes_attempt_the_append() {
        let store = unreachable_store();
        let envelope = test_envelope();
        let body = CallbackBody::delivered(&envelope, "hi back".into(), Default::default());
        let error = append_settled_pair(&store, &envelope, &body)
            .await
            .expect_err("no Redis answers on port 1");
        assert!(matches!(error, ContextError::Unavailable(_)));
    }
}
