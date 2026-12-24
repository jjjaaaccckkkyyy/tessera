//! Internal-only v1 SQS Envelope preparation.
//!
//! Callers never supply raw Envelope JSON or identity fields over HTTP; the
//! gateway verifies the OIDC `id_token` into an [`AgentIdentity`] and builds a
//! validated [`Envelope`] here before pushing to the Inlet.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Map, Value, json};

use crate::envelope::{Envelope, InferenceRoute, PromptSelection, validate_envelope};
use crate::outlet::OutletDescriptor;
use crate::types::SystemTask;

/// Default `interfaceId` stamped when an internal caller omits one.
pub const DEFAULT_MCP_INTERFACE_ID: &str = "mcp";

/// Verified agent identity derived strictly from an authenticated OIDC `id_token`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentIdentity {
    pub agent_id: String,
    pub agent_name: Option<String>,
}

/// Minimal caller or internal input for constructing a v1 SQS Envelope.
///
/// Identity (`agentId` / `agentName`) is never carried here; it is stamped
/// strictly from [`AgentIdentity`] inside [`prepare_envelope`].
#[derive(Clone, Debug, Default)]
pub struct PrepareEnvelopeInput {
    pub prompt: String,
    pub generation_id: Option<String>,
    pub session_id: Option<String>,
    pub interface_id: Option<String>,
    pub outlet: Option<OutletDescriptor>,
    pub system_prompt_template: Option<PromptSelection>,
    pub report_plan: Option<bool>,
    pub inference: Option<Value>,
    pub effort: Option<String>,
    pub max_output_tokens: Option<u64>,
    pub temperature: Option<f64>,
    pub bot_id: Option<String>,
    pub allow_agent_prompt_setup: Option<bool>,
    pub system_task: Option<SystemTask>,
    pub system_message: Option<String>,
    pub generation: Option<Value>,
    pub openrouter_provider: Option<Value>,
    pub search: Option<Value>,
    pub fetch: Option<Value>,
    pub mcp: Option<Value>,
    pub actor: Option<Value>,
    pub ambient: Option<Value>,
    pub attachments: Option<Value>,
    pub inline_compact: Option<bool>,
    pub traceparent: Option<String>,
}

/// Constructs and validates a v1 SQS [`Envelope`] from a verified
/// [`AgentIdentity`] and minimal [`PrepareEnvelopeInput`].
///
/// Rejects blank `agent_id`, blank `prompt`, or explicit blank `generationId`,
/// generates a UUID v4 `generationId` when omitted, defaults `interfaceId` to
/// `"mcp"`, defaults `outlet` to built-in `sse` (while preserving
/// operator-registered non-SSE [`OutletDescriptor`]s per ADR-0010), and
/// validates the result through [`validate_envelope`].
pub fn prepare_envelope(
    identity: &AgentIdentity,
    input: PrepareEnvelopeInput,
    default_route: &[InferenceRoute],
    queued_at: DateTime<Utc>,
) -> Result<Envelope, String> {
    if identity.agent_id.trim().is_empty() {
        return Err("agent_id must not be blank".into());
    }
    if input.prompt.trim().is_empty() {
        return Err("prompt must not be blank".into());
    }

    let generation_id = match input.generation_id {
        None => uuid::Uuid::new_v4().to_string(),
        Some(id) if !id.trim().is_empty() => id,
        Some(_) => return Err("generationId: must be a non-empty string".into()),
    };
    let interface_id = input
        .interface_id
        .unwrap_or_else(|| DEFAULT_MCP_INTERFACE_ID.to_owned());
    let queued_at_str = queued_at.to_rfc3339_opts(SecondsFormat::Millis, true);
    let outlet = input.outlet.unwrap_or_default();

    let mut map = Map::new();
    map.insert("v".into(), json!(1));
    map.insert("agentId".into(), Value::String(identity.agent_id.clone()));
    if let Some(name) = identity
        .agent_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        map.insert("agentName".into(), Value::String(name.to_owned()));
    }
    map.insert("interfaceId".into(), Value::String(interface_id));
    map.insert("prompt".into(), Value::String(input.prompt));
    map.insert("generationId".into(), Value::String(generation_id));
    map.insert("queuedAt".into(), Value::String(queued_at_str));
    map.insert(
        "outlet".into(),
        serde_json::to_value(outlet).expect("OutletDescriptor serializes"),
    );

    if let Some(session_id) = input.session_id {
        map.insert("sessionId".into(), Value::String(session_id));
    }
    if let Some(template) = input.system_prompt_template {
        let mut tmpl = Map::new();
        tmpl.insert("name".into(), Value::String(template.name));
        if let Some(label) = template.label {
            tmpl.insert("label".into(), Value::String(label));
        }
        map.insert("systemPromptTemplate".into(), Value::Object(tmpl));
    }
    if let Some(v) = input.report_plan {
        map.insert("reportPlan".into(), Value::Bool(v));
    }
    if let Some(v) = input.inference {
        map.insert("inference".into(), v);
    }
    if let Some(v) = input.openrouter_provider {
        map.insert("openrouter_provider".into(), v);
    }
    if let Some(v) = input.search {
        map.insert("search".into(), v);
    }
    if let Some(v) = input.fetch {
        map.insert("fetch".into(), v);
    }
    if let Some(v) = input.bot_id {
        map.insert("botId".into(), Value::String(v));
    }
    if let Some(v) = input.allow_agent_prompt_setup {
        map.insert("allowAgentPromptSetup".into(), Value::Bool(v));
    }
    if let Some(task) = input.system_task {
        map.insert("systemTask".into(), Value::String(task.as_str().to_owned()));
    }
    if let Some(v) = input.system_message {
        map.insert("systemMessage".into(), Value::String(v));
    }
    if let Some(v) = input.generation {
        map.insert("generation".into(), v);
    }
    if let Some(v) = input.mcp {
        map.insert("mcp".into(), v);
    }
    if let Some(v) = input.actor {
        map.insert("actor".into(), v);
    }
    if let Some(v) = input.effort {
        map.insert("effort".into(), Value::String(v));
    }
    if let Some(v) = input.traceparent {
        map.insert("traceparent".into(), Value::String(v));
    }
    if let Some(v) = input.temperature {
        map.insert("temperature".into(), json!(v));
    }
    if let Some(v) = input.max_output_tokens {
        map.insert("maxOutputTokens".into(), json!(v));
    }
    if let Some(v) = input.ambient {
        map.insert("ambient".into(), v);
    }
    if let Some(v) = input.attachments {
        map.insert("attachments".into(), v);
    }
    if let Some(v) = input.inline_compact {
        map.insert("inlineCompact".into(), Value::Bool(v));
    }

    validate_envelope(&Value::Object(map), default_route)
}
