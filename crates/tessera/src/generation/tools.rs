//! Tool errors as observations: a failed tool call never fails generation.
//!
//! The tool loop (T11/T12 search, fetch, MCP) feeds a failed call's error
//! back to the model as an ordinary `{"error":"..."}` tool observation and
//! continues the turn, exactly like the source `errorObservation`. This
//! module owns the shape so every tool reports it identically.

/// Format a tool failure the way the model expects to see it: a JSON object
/// with a single `error` string. Serializing cannot fail; the message is
/// embedded verbatim.
pub fn error_observation(message: &str) -> String {
    serde_json::to_string(&serde_json::json!({ "error": message }))
        .unwrap_or_else(|_| r#"{"error":"tool failed"}"#.to_owned())
}

/// The shrink telemetry for an over-cap tool result that the ring cut
/// down: the applied method (`cut`, `markdown`, `summary`, `refuse`) and
/// the outcome (`shrunk`, `fallback-cut`, `refused`) — the source
/// `ToolExecutionIo` `shrink` member.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolShrinkTelemetry {
    pub method: String,
    pub outcome: String,
}

/// One tool call's settled shape for the loop: an answered observation the
/// model reads, or an expired attempt deadline the loop surfaces retryable.
/// A tool failure never fails generation — it answers `{"error":"..."}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallOutcome {
    Answered(String),
    DeadlineExceeded,
}

/// A model-facing tool: name, description, and JSON Schema arguments. This
/// is Tessera's own shape (rig sees only the converted definitions inside
/// the generation loop), so tool providers stay swappable.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value,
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
        .map(|tool| {
            serde_json::json!({
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                }
            })
            .to_string()
            .len()
        })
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
/// the call failed (failures ride as error observations, never as loop
/// errors), and whether the attempt deadline expired mid-call (the loop
/// fails the attempt retryable instead of reporting an observation, like
/// the source `deadlineExceededOutcome`). The raw error message and the
/// call's own latency ride along for the execution report; the model sees
/// only the observation text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolOutcome {
    pub text: String,
    pub is_error: bool,
    pub deadline_exceeded: bool,
    pub error: Option<String>,
    pub latency_ms: u64,
    /// Result units the call produced (search hits, fused rows, MCP content
    /// items); 0 for errors and for calls that count nothing.
    pub result_count: usize,
    /// The serving provider slug (`web_search`) or MCP server id; `None`
    /// for fetch, task, and synthesized outcomes.
    pub provider: Option<String>,
    /// The search ladder entry that served the call (single slug or merge
    /// tier); `None` outside `web_search`.
    pub tier: Option<Vec<String>>,
    /// The provider's escalated serving mode, when it named one.
    pub served_mode: Option<String>,
    /// The `web_fetch` chain telemetry (`requests`/`ok`/`error`/`bytes`/
    /// `statuses`, counted in chains), `None` outside `web_fetch`. The
    /// source `ToolExecutionReport` `fetch` dialect member.
    pub fetch_stats: Option<super::fetch::FetchCallStats>,
    /// The shrink the ring applied to an over-cap result, `None` when the
    /// result fit. The source `ToolExecutionIo` `shrink` member.
    pub shrink: Option<ToolShrinkTelemetry>,
    /// The search ask features the call ran under (`content`, `since`,
    /// `domains`, `snippets`, `native`), `None` outside `web_search`. The
    /// source `ToolExecutionIo` `ask` member.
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

/// Executes one model-requested call. Implementations open fresh
/// connections per call; ordinary failures become an [`error_observation`]
/// inside the outcome, while an expired attempt deadline rides
/// [`ToolOutcome::deadline`] so the loop fails the attempt retryable.
pub trait ToolExecutor: Send + Sync {
    fn execute<'a>(&'a self, call: &'a ToolCall) -> impl Future<Output = ToolOutcome> + Send + 'a;
    /// Whether the first-batch registration gate is live for this attempt:
    /// the tasks seam is wired, so unregistered batches hold their work.
    fn registration_available(&self) -> bool {
        false
    }
    /// Whether one registration was accepted for this attempt: the gate
    /// opened and sibling calls may run.
    fn task_accepted(&self) -> bool {
        false
    }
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
}
