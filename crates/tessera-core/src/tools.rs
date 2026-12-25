//! Tool contracts, observation formatting, fetch stats, task-registration wire
//! schema, and bounded result summarization seam.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use crate::types::AGENT_PROMPT_MAX_BYTES;

const _: () = assert!(AGENT_PROMPT_MAX_BYTES == 16_384);

/// Format a tool failure the way the model expects to see it: a JSON object
/// with a single `error` string. Serializing cannot fail; the message is
/// embedded verbatim.
pub fn error_observation(message: &str) -> String {
    serde_json::to_string(&serde_json::json!({ "error": message }))
        .unwrap_or_else(|_| r#"{"error":"tool failed"}"#.to_owned())
}

/// The shrink telemetry for an over-cap tool result that the ring cut
/// down: the applied method (`cut`, `markdown`, `summary`, `refuse`) and
/// the outcome (`shrunk`, `fallback-cut`, `refused`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolShrinkTelemetry {
    pub method: String,
    pub outcome: String,
}

/// The `web_fetch` chain telemetry carried on tool outcomes and reports.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FetchCallStats {
    /// Started engine chains, retry included.
    pub chains: u64,
    /// Chains that answered a complete response.
    pub ok: u64,
    /// Chains that failed.
    pub error: u64,
    /// The final attempt's complete response bytes.
    pub bytes: u64,
    /// The final attempt's complete response status, when it had one.
    pub statuses: BTreeMap<String, u64>,
    /// Whether the automatic retry ran.
    pub retried: bool,
    /// The first failure's class when the retry ran (`started`) or a skip
    /// reason (`failure-not-retryable`, `method-ineligible`,
    /// `insufficient-time`).
    pub retry_note: Option<&'static str>,
    /// `recovered`, `exhausted`, or `None` when the retry never ran.
    pub retry_outcome: Option<&'static str>,
}

/// One tool call's settled shape for the loop: an answered observation the
/// model reads, or an expired attempt deadline the loop surfaces retryable.
/// A tool failure never fails generation — it answers `{"error":"..."}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallOutcome {
    Answered(String),
    DeadlineExceeded,
}

/// A model-facing tool: name, description, and JSON Schema arguments.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value,
}

/// Serialize one tool specification in the OpenAI function-calling shape.
pub fn tool_spec_openai_json(tool: &ToolSpec) -> serde_json::Value {
    serde_json::json!({
        "type": "function",
        "function": {
            "name": tool.name,
            "description": tool.description,
            "parameters": tool.parameters,
        }
    })
}

/// Serialize one tool specification in the OpenTelemetry GenAI attribute shape.
pub fn tool_spec_otel_json(tool: &ToolSpec) -> serde_json::Value {
    serde_json::json!({
        "type": "function",
        "name": tool.name,
        "description": tool.description,
        "parameters": tool.parameters,
    })
}

/// Measure the wire tool definitions sent on an inference leg: count and total
/// UTF-8 byte length of each OpenAI-style function tool definition serialized
/// as compact JSON. Returns `None` when no tools are offered.
pub fn tool_definitions_size(tools: &[ToolSpec]) -> Option<(usize, usize)> {
    if tools.is_empty() {
        return None;
    }
    let bytes = tools
        .iter()
        .map(|tool| tool_spec_openai_json(tool).to_string().len())
        .sum();
    Some((tools.len(), bytes))
}

/// One model-requested call: the provider's call id plus the parsed name
/// and arguments.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: serde_json::Value,
}

/// What one execution hands back to the loop: model-visible text, whether
/// the call failed, and whether the attempt deadline expired mid-call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolOutcome {
    pub text: String,
    pub is_error: bool,
    pub deadline_exceeded: bool,
    pub error: Option<String>,
    pub latency_ms: u64,
    pub result_count: usize,
    pub provider: Option<String>,
    pub tier: Option<Vec<String>>,
    pub served_mode: Option<String>,
    pub fetch_stats: Option<FetchCallStats>,
    pub shrink: Option<ToolShrinkTelemetry>,
    pub ask: Option<Vec<String>>,
}

impl ToolOutcome {
    pub fn ok(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_error: false,
            deadline_exceeded: false,
            error: None,
            latency_ms: 0,
            result_count: 0,
            provider: None,
            tier: None,
            served_mode: None,
            fetch_stats: None,
            shrink: None,
            ask: None,
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        let message = message.into();
        Self {
            text: error_observation(&message),
            is_error: true,
            deadline_exceeded: false,
            error: Some(message),
            latency_ms: 0,
            result_count: 0,
            provider: None,
            tier: None,
            served_mode: None,
            fetch_stats: None,
            shrink: None,
            ask: None,
        }
    }

    pub fn deadline(message: impl Into<String>) -> Self {
        let message = message.into();
        Self {
            text: error_observation(&message),
            is_error: true,
            deadline_exceeded: true,
            error: Some(message),
            latency_ms: 0,
            result_count: 0,
            provider: None,
            tier: None,
            served_mode: None,
            fetch_stats: None,
            shrink: None,
            ask: None,
        }
    }
}

/// Executes one model-requested call.
pub trait ToolExecutor: Send + Sync {
    fn execute<'a>(&'a self, call: &'a ToolCall) -> impl Future<Output = ToolOutcome> + Send + 'a;
}

/// Optional task-registration gate state read by Tessera's task-gate policy.
/// Keeps task-registration domain state off the generic `ToolExecutor` trait.
pub trait TaskGate: Send + Sync {
    fn registration_available(&self) -> bool;
    fn task_accepted(&self) -> bool;
}

/// Object-safe seam for bounded auxiliary summarization of oversized tool
/// results (used by MCP shrink policies without depending on the LLM driver).
pub trait ResultSummarizer: Send + Sync + std::fmt::Debug {
    fn summarize<'a>(
        &'a self,
        source: &'a str,
        max_output_bytes: Option<u64>,
        max_output_tokens: Option<u64>,
    ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>>;
}

/// Who authored the work estimate on a task registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EstimateSource {
    Model,
    System,
}

impl EstimateSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::System => "system",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "model" => Some(Self::Model),
            "system" => Some(Self::System),
            _ => None,
        }
    }
}

/// Validated `register_task` arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRegistration {
    pub description: String,
    pub estimated_turns: u64,
    pub estimate_source: EstimateSource,
}

pub const REGISTER_TASK_TOOL_NAME: &str = "register_task";

/// The model-facing definition for `register_task`.
pub fn register_task_tool_spec() -> ToolSpec {
    ToolSpec {
        name: REGISTER_TASK_TOOL_NAME.into(),
        description: "Optionally register the push's working line before doing multi-step work. When helpful, include this in your first batch of tool calls (or on its own turn beforehand) with a short user-facing description of what you are doing and your estimated turn count. It is a preference, not a requirement: tool calls still run without it. One-shot answers that need no tools stay unregistered: do not call this for them.".into(),
        parameters: serde_json::json!({
            "type": "object",
            "properties": {
                "description": {
                    "type": "string",
                    "description": "Short user-facing description of the planned work, in the Conversation language. Describe the work, not private reasoning, secrets, or the final answer.",
                },
                "estimatedTurns": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Your estimated count of further tool turns to finish the work.",
                },
            },
            "required": ["description", "estimatedTurns"],
            "additionalProperties": false,
        }),
    }
}

/// Validates one `register_task` call's arguments.
pub fn parse_register_task_arguments(args: &serde_json::Value) -> Result<TaskRegistration, String> {
    let description = args
        .get("description")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "description: expected a string".to_owned())?;
    if description.trim().is_empty() {
        return Err("description: must be nonempty text".to_owned());
    }
    let estimated_turns = args
        .get("estimatedTurns")
        .and_then(serde_json::Value::as_u64)
        .filter(|turns| *turns >= 1)
        .ok_or_else(|| "estimatedTurns: expected an integer of at least 1".to_owned())?;
    Ok(TaskRegistration {
        description: description.to_owned(),
        estimated_turns,
        estimate_source: EstimateSource::Model,
    })
}

pub const SET_AGENT_PROMPT_TOOL_NAME: &str = "set_agent_prompt";
pub const SET_AGENT_PROMPT_VALIDATION_ERROR: &str =
    "prompt must be non-empty and at most 16384 UTF-8 bytes (~3000 tokens)";
pub const SET_AGENT_PROMPT_ALREADY_INITIALIZED_ERROR: &str =
    "agent prompt is already set; do not call set_agent_prompt again";
pub const SET_AGENT_PROMPT_SUPERSEDED_ERROR: &str =
    "agent prompt generation was superseded by a newer update; do not call set_agent_prompt again";
pub const SET_AGENT_PROMPT_UNAVAILABLE_ERROR: &str =
    "temporary store error saving agent prompt; answer the user normally";
pub const SET_AGENT_PROMPT_SAVED_NOTE: &str =
    "Prompt saved and will apply starting on the next turn.";

/// The model-facing definition for the one-shot `set_agent_prompt` setup tool.
pub fn set_agent_prompt_tool_spec() -> ToolSpec {
    ToolSpec {
        name: SET_AGENT_PROMPT_TOOL_NAME.into(),
        description: "One-shot setup tool that saves your durable system prompt from your Role and any user preferences. Takes effect starting on the next turn. Keep it concise: at most ~3,000 tokens (hard limit 16384 UTF-8 bytes).".into(),
        parameters: serde_json::json!({
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "Non-empty durable system prompt authored from your Role and any user preferences. Aim for at most ~3,000 tokens (hard limit 16384 UTF-8 bytes).",
                },
            },
            "required": ["prompt"],
            "additionalProperties": false,
        }),
    }
}

/// Validates one `set_agent_prompt` call's arguments against the strict schema
/// and byte cap.
pub fn parse_set_agent_prompt_arguments(arguments: &serde_json::Value) -> Result<String, String> {
    let Some(obj) = arguments.as_object() else {
        return Err(SET_AGENT_PROMPT_VALIDATION_ERROR.to_owned());
    };
    if let Some(extra) = obj.keys().find(|key| key.as_str() != "prompt") {
        return Err(format!(
            "unexpected argument `{extra}`; {SET_AGENT_PROMPT_VALIDATION_ERROR}"
        ));
    }
    let Some(prompt) = obj.get("prompt").and_then(serde_json::Value::as_str) else {
        return Err(SET_AGENT_PROMPT_VALIDATION_ERROR.to_owned());
    };
    if prompt.trim().is_empty() || prompt.len() > AGENT_PROMPT_MAX_BYTES {
        return Err(SET_AGENT_PROMPT_VALIDATION_ERROR.to_owned());
    }
    Ok(prompt.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_becomes_a_single_error_object() {
        assert_eq!(
            error_observation("search timed out after 15000 ms"),
            r#"{"error":"search timed out after 15000 ms"}"#
        );
    }

    #[test]
    fn invalid_arguments_render_without_a_fallback_shape() {
        let observation = error_observation("invalid arguments: missing required field `query`");
        let parsed: serde_json::Value = serde_json::from_str(&observation).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({ "error": "invalid arguments: missing required field `query`" })
        );
    }

    #[test]
    fn tool_spec_serializers_match_openai_and_otel_shapes() {
        let spec = ToolSpec {
            name: "web_search".into(),
            description: "Search the web".into(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": { "query": { "type": "string" } },
                "required": ["query"],
            }),
        };
        assert_eq!(
            tool_spec_openai_json(&spec),
            serde_json::json!({
                "type": "function",
                "function": {
                    "name": "web_search",
                    "description": "Search the web",
                    "parameters": spec.parameters,
                }
            })
        );
        assert_eq!(
            tool_spec_otel_json(&spec),
            serde_json::json!({
                "type": "function",
                "name": "web_search",
                "description": "Search the web",
                "parameters": spec.parameters,
            })
        );
        assert_eq!(
            tool_definitions_size(std::slice::from_ref(&spec)),
            Some((1, tool_spec_openai_json(&spec).to_string().len()))
        );
    }

    #[test]
    fn set_agent_prompt_spec_matches_strict_schema() {
        let spec = set_agent_prompt_tool_spec();
        assert_eq!(spec.name, "set_agent_prompt");
        assert!(spec.description.contains("3,000 tokens"));
        assert!(spec.description.contains("16384 UTF-8 bytes"));
        assert_eq!(spec.parameters["type"], "object");
        assert_eq!(spec.parameters["required"], serde_json::json!(["prompt"]));
        assert_eq!(spec.parameters["additionalProperties"], false);
        assert_eq!(spec.parameters["properties"]["prompt"]["type"], "string");
    }

    #[test]
    fn parse_set_agent_prompt_arguments_validates_strictly() {
        let ok = parse_set_agent_prompt_arguments(&serde_json::json!({
            "prompt": "Be crisp and evidence-based."
        }))
        .unwrap();
        assert_eq!(ok, "Be crisp and evidence-based.");

        let exact_cap = "a".repeat(AGENT_PROMPT_MAX_BYTES);
        assert_eq!(
            parse_set_agent_prompt_arguments(&serde_json::json!({ "prompt": exact_cap })).unwrap(),
            exact_cap
        );

        let too_large = "a".repeat(AGENT_PROMPT_MAX_BYTES + 1);
        for invalid in [
            serde_json::json!({ "prompt": "" }),
            serde_json::json!({ "prompt": "   \n\t " }),
            serde_json::json!({ "prompt": too_large }),
            serde_json::json!({ "prompt": "ok", "extra": true }),
            serde_json::json!({}),
            serde_json::json!({ "prompt": 123 }),
            serde_json::json!("not an object"),
        ] {
            let err = parse_set_agent_prompt_arguments(&invalid)
                .expect_err(&format!("expected error for {invalid}"));
            assert!(
                err.contains("non-empty")
                    && err.contains("16384 UTF-8 bytes")
                    && err.contains("~3000 tokens"),
                "error message must match contract, got: {err}"
            );
        }
    }
}
