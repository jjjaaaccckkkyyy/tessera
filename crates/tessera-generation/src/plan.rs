//! Working-line plan reporting: best-effort per-turn status emitted through
//! [`OutletEmitter`] while a push generates.
//!
//! The loop calls the hook after registration and before dispatching work.
//! The emitter enqueues onto the stream's bounded channel so the tools do not wait.
//!
//! GATING: [`OutletEmitter`] enforces the operator kill-switch over the
//! envelope ask (`operator_enabled && envelope_report_plan.unwrap_or(true)`).
//! A repeated iteration (redelivered round) submits once: the reporter
//! remembers the newest submitted iteration per attempt.

use std::sync::atomic::{AtomicU64, Ordering};

pub use tessera_core::envelope::{PLAN_TEXT_MAX_BYTES, PLAN_TEXT_MAX_WORDS, PlanEvent, PlanSource};
use tessera_core::outlet::{OutletEmitter, OutletEvent, ToolEvent};

/// One model-requested call of the executed round, in execution order.
/// `arguments` is `None` when the call's arguments were unparseable; such
/// calls never source a line.
#[derive(Clone, Copy, Debug)]
pub struct RoundCall<'a> {
    pub name: &'a str,
    pub arguments: Option<&'a serde_json::Value>,
}

/// The pending tool round. `iteration` is 1-based. The gate
/// inputs mirror the source turn: `blocked` rounds (no accepted estimate
/// backing them) and unregistered pushes submit nothing; `registered_now`
/// lets the fresh description win the round; `mcp_only` lets an explicit
/// `report_plan` text supply the line when no search or fetch call did.
#[derive(Clone, Copy, Debug)]
pub struct ToolRound<'a> {
    pub iteration: u64,
    pub calls: &'a [RoundCall<'a>],
    pub blocked: bool,
    pub registered: bool,
    pub registered_now: bool,
    pub mcp_only: bool,
}

/// The per-round plan hook. Implementations are synchronous, best-effort,
/// and never fail generation; the default [`NoopPlanHook`] drops every
/// round.
pub trait PlanHook: Send + Sync {
    fn on_tool_round(&self, round: &ToolRound<'_>);
}

/// The default hook: reporting unwired, every round dropped.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopPlanHook;

impl PlanHook for NoopPlanHook {
    fn on_tool_round(&self, _round: &ToolRound<'_>) {}
}

/// The per-attempt plan reporter: deduplicates by iteration, derives the line,
/// and emits `OutletEvent::Plan` through `emitter`. The `reportPlan`
/// kill-switch is enforced once inside `OutletEmitter::emit`.
pub struct PlanReporter {
    emitter: OutletEmitter,
    agent_id: String,
    interface_id: String,
    generation_id: String,
    attempt_id: String,
    notified_iteration: AtomicU64,
}

impl std::fmt::Debug for PlanReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlanReporter")
            .field("report_plan", &self.emitter.report_plan_enabled())
            .field("agent_id", &self.agent_id)
            .field("interface_id", &self.interface_id)
            .field("generation_id", &self.generation_id)
            .field("attempt_id", &self.attempt_id)
            .finish()
    }
}

impl PlanReporter {
    /// Builds the attempt's reporter around the attempt's [`OutletEmitter`].
    pub fn new(
        emitter: OutletEmitter,
        agent_id: impl Into<String>,
        interface_id: impl Into<String>,
        generation_id: impl Into<String>,
        attempt_id: impl Into<String>,
    ) -> Self {
        Self {
            emitter,
            agent_id: agent_id.into(),
            interface_id: interface_id.into(),
            generation_id: generation_id.into(),
            attempt_id: attempt_id.into(),
            notified_iteration: AtomicU64::new(0),
        }
    }

    /// Whether this attempt reports at all: delegates to `OutletEmitter`.
    pub fn reporting(&self) -> bool {
        self.emitter.report_plan_enabled()
    }
}

/// Extracts a concise user-facing detail string for built-in tools whose
/// arguments carry human-readable status. Arbitrary MCP tool arguments are
/// never forwarded.
pub fn tool_call_detail(call: &RoundCall<'_>) -> Option<String> {
    let args = call.arguments?;
    match call.name {
        "register_task" => args
            .get("description")
            .and_then(serde_json::Value::as_str)
            .map(collapse_whitespace)
            .filter(|desc| !desc.is_empty())
            .map(|desc| bounded_preview(&desc)),
        REPORT_PLAN_TOOL_NAME => report_plan_text(args),
        "web_search" => args
            .get("query")
            .and_then(serde_json::Value::as_str)
            .map(collapse_whitespace)
            .filter(|query| !query.is_empty())
            .map(|query| bounded_preview(&query)),
        "web_fetch" => args
            .get("workingLines")
            .and_then(serde_json::Value::as_str)
            .filter(|lines| tessera_tools::fetch::valid_working_lines(lines))
            .map(collapse_whitespace),
        _ => None,
    }
}

/// Emits one [`OutletEvent::Tool`] frame per call in `round`, in call order.
/// Not gated by `reportPlan` so tool progress streams even when plan reporting is off.
pub fn emit_tool_round(emitter: &OutletEmitter, round: &ToolRound<'_>) {
    if round.iteration == 0 {
        return;
    }
    let status = if round.blocked { "blocked" } else { "started" };
    for call in round.calls {
        let detail = (!round.blocked).then(|| tool_call_detail(call)).flatten();
        emitter.emit(OutletEvent::Tool(ToolEvent {
            name: call.name.to_owned(),
            status: status.to_owned(),
            detail,
        }));
    }
}

impl PlanHook for PlanReporter {
    fn on_tool_round(&self, round: &ToolRound<'_>) {
        emit_tool_round(&self.emitter, round);
        if !self.reporting() || round.iteration == 0 {
            return;
        }
        // Blocked rounds and pushes with no accepted estimate submit
        // nothing, like the source turn: only backed work reports a line.
        // The gate runs before the dedup so a held round never consumes
        // its iteration.
        if round.blocked || !round.registered {
            log::debug!(
                generation_id:% = self.generation_id,
                iteration = round.iteration,
                blocked = round.blocked,
                registered = round.registered;
                "plan line skipped by gate"
            );
            return;
        }
        // One event per iteration: a redelivered round resubmits nothing.
        if self
            .notified_iteration
            .fetch_max(round.iteration, Ordering::SeqCst)
            >= round.iteration
        {
            return;
        }
        let Some((text, sources)) = round_line(round) else {
            return;
        };
        let event = match PlanEvent::new(
            &self.agent_id,
            &self.interface_id,
            &self.generation_id,
            &self.attempt_id,
            round.iteration,
            chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            text,
            sources,
        ) {
            Ok(event) => event,
            Err(error) => {
                log::debug!(error:%, generation_id:% = self.generation_id; "plan line invalid — the line is lost, generation continues");
                return;
            }
        };
        log::debug!(
            generation_id:% = self.generation_id,
            iteration = round.iteration;
            "plan line submitted"
        );
        self.emitter.emit(OutletEvent::Plan(event));
    }
}

/// Derives the round's working line, mirroring the source turn derivation:
/// blocked rounds and pushes with no accepted estimate yield nothing; a
/// round that just registered reports the fresh description; else the
/// batch's `web_search` queries and valid `web_fetch` working lines join
/// into one line; else an explicit `report_plan` text fills the gap, but
/// only for MCP-only rounds (no search or fetch sourcing the line). Sources
/// ride first-seen order, deduplicated.
pub fn round_line(round: &ToolRound<'_>) -> Option<(String, Vec<PlanSource>)> {
    if round.blocked || !round.registered {
        return None;
    }
    let calls = round.calls;
    if round.registered_now
        && let Some(description) = calls
            .iter()
            .find(|call| call.name == "register_task")
            .and_then(|call| call.arguments)
            .and_then(|arguments| arguments.get("description"))
            .and_then(serde_json::Value::as_str)
    {
        return Some((bounded_preview(description), vec![PlanSource::RegisterTask]));
    }
    let mut actions = Vec::new();
    let mut sources = Vec::new();
    for call in calls {
        if call.name == "web_search" {
            let query = call
                .arguments
                .and_then(|arguments| arguments.get("query"))
                .and_then(serde_json::Value::as_str)
                .map(collapse_whitespace)
                .filter(|query| !query.is_empty());
            if let Some(query) = query {
                if !sources.contains(&PlanSource::WebSearch) {
                    sources.push(PlanSource::WebSearch);
                }
                actions.push(format!("Searching the web: {query}"));
            }
        } else if call.name == "web_fetch" {
            let lines = call
                .arguments
                .and_then(|arguments| arguments.get("workingLines"))
                .and_then(serde_json::Value::as_str)
                .filter(|lines| tessera_tools::fetch::valid_working_lines(lines));
            if let Some(lines) = lines {
                if !sources.contains(&PlanSource::WebFetch) {
                    sources.push(PlanSource::WebFetch);
                }
                actions.push(collapse_whitespace(lines));
            }
        }
    }
    if !actions.is_empty() {
        return Some((bounded_preview(&actions.join("; ")), sources));
    }
    // No derivable batch: an explicit `report_plan` text supplies the line,
    // but only when the round is MCP-only work the search and fetch rings
    // could not source.
    if !round.mcp_only {
        return None;
    }
    let text = calls
        .iter()
        .find(|call| call.name == REPORT_PLAN_TOOL_NAME)
        .and_then(|call| call.arguments)
        .and_then(report_plan_text)?;
    Some((text, vec![PlanSource::ReportPlan]))
}

/// Collapses every whitespace run to one space, trimming the ends.
fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Validates one `report_plan` call's arguments: exactly one `text` member
/// carrying plan-valid text. Mirrors the source working-line argument rule.
fn report_plan_text(arguments: &serde_json::Value) -> Option<String> {
    let object = arguments.as_object()?;
    if object.len() != 1 {
        return None;
    }
    let text = object.get("text")?.as_str()?;
    if !tessera_tools::fetch::valid_working_lines(text) {
        return None;
    }
    Some(collapse_whitespace(text))
}

/// The built-in working-line tool: the per-turn status the model supplies
/// when no search or fetch batch in its round already did. The catalog
/// rejects MCP servers that bind this name, so a `report_plan` call always
/// reaches the executor below.
pub const REPORT_PLAN_TOOL_NAME: &str = "report_plan";

/// The model-facing `report_plan` definition: include this call in the same
/// batch with the working line for the turn. Everything the tool needs to
/// know rides the description — the tool is only offered when the tasks
/// seam is wired and reporting resolves on for the push.
pub fn report_plan_tool_spec() -> tessera_core::tools::ToolSpec {
    tessera_core::tools::ToolSpec {
        name: REPORT_PLAN_TOOL_NAME.into(),
        description: "On every work turn after task registration, include this call in the same batch with the working line for that turn. The line is a short user-facing status of the current step in the Conversation language, at most 15 words and 1024 UTF-8 bytes, with no secrets, private reasoning, or final answer. Registration already supplied the line for the first turn, so start from the second work turn. A web_search query or valid web_fetch workingLines in the same batch supplies the line instead and this call is skipped; otherwise this call supplies it. Never call for direct answers or registration-only turns. Delivery is best-effort; never retry or repair it.".into(),
        parameters: serde_json::json!({
            "type": "object",
            "properties": {
                "text": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Short user-facing status of the current step in the Conversation language.",
                },
            },
            "required": ["text"],
            "additionalProperties": false,
        }),
    }
}

/// Executes `report_plan` calls. The call never touches the registry and
/// never submits anything itself: a valid text rides a skipped observation
/// (the loop upgrades it to accepted when the round's line wins explicit
/// submission), anything else a failed one.
#[derive(Clone, Copy, Debug, Default)]
pub struct PlanToolExecutor;

impl tessera_core::tools::ToolExecutor for PlanToolExecutor {
    async fn execute(
        &self,
        call: &tessera_core::tools::ToolCall,
    ) -> tessera_core::tools::ToolOutcome {
        if call.name != REPORT_PLAN_TOOL_NAME {
            return tessera_core::tools::ToolOutcome::error(
                "report_plan is not bound for this push",
            );
        }
        match report_plan_text(&call.arguments) {
            Some(_) => tessera_core::tools::ToolOutcome::ok(
                r#"{"status":"skipped","reason":"no MCP-only work requiring a working line"}"#,
            ),
            None => tessera_core::tools::ToolOutcome {
                text: r#"{"status":"failed","reason":"expected only text, at most 15 words and 1024 UTF-8 bytes"}"#.into(),
                is_error: true,
                deadline_exceeded: false,
                error: Some(
                    "report_plan expected only text, at most 15 words and 1024 UTF-8 bytes".into(),
                ),
                latency_ms: 0,
                result_count: 0,
                provider: None,
                tier: None,
                served_mode: None,
                fetch_stats: None,
                shrink: None,
                ask: None,
            },
        }
    }
}

/// Collapses whitespace runs and bounds the line to the plan text limits,
/// truncating with an ellipsis. Mirrors the source `boundedPreview`.
pub fn bounded_preview(text: &str) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.split_whitespace().count() <= PLAN_TEXT_MAX_WORDS
        && collapsed.len() <= PLAN_TEXT_MAX_BYTES
    {
        return collapsed;
    }
    let preview = collapsed
        .split_whitespace()
        .take(PLAN_TEXT_MAX_WORDS)
        .collect::<Vec<_>>()
        .join(" ");
    const ELLIPSIS: &str = "…";
    let budget = PLAN_TEXT_MAX_BYTES.saturating_sub(ELLIPSIS.len());
    let mut bytes = 0;
    let mut kept = String::new();
    for point in preview.chars() {
        let size = point.len_utf8();
        if bytes + size > budget {
            break;
        }
        kept.push(point);
        bytes += size;
    }
    format!("{}…", kept.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn tool_call_detail_extracts_builtin_summaries_and_omits_unknown_tools() {
        let reg_args =
            json!({"description": "  Investigate   CI   flakiness  ", "estimatedTurns": 3});
        assert_eq!(
            tool_call_detail(&RoundCall {
                name: "register_task",
                arguments: Some(&reg_args),
            }),
            Some("Investigate CI flakiness".to_owned())
        );

        let plan_args = json!({"text": "  Comparing   recent   logs  "});
        assert_eq!(
            tool_call_detail(&RoundCall {
                name: REPORT_PLAN_TOOL_NAME,
                arguments: Some(&plan_args),
            }),
            Some("Comparing recent logs".to_owned())
        );

        let search_args = json!({"query": "  rust  async   cancellation  "});
        assert_eq!(
            tool_call_detail(&RoundCall {
                name: "web_search",
                arguments: Some(&search_args),
            }),
            Some("rust async cancellation".to_owned())
        );

        let fetch_args = json!({"workingLines": "  Reading release notes  "});
        assert_eq!(
            tool_call_detail(&RoundCall {
                name: "web_fetch",
                arguments: Some(&fetch_args),
            }),
            Some("Reading release notes".to_owned())
        );

        let mcp_args = json!({"secret": "token", "description": "do not leak"});
        assert_eq!(
            tool_call_detail(&RoundCall {
                name: "mcp_custom_tool",
                arguments: Some(&mcp_args),
            }),
            None
        );

        let blank_reg = json!({"description": "   ", "estimatedTurns": 1});
        assert_eq!(
            tool_call_detail(&RoundCall {
                name: "register_task",
                arguments: Some(&blank_reg),
            }),
            None
        );

        let bad_plan = json!({"text": "ok", "extra": true});
        assert_eq!(
            tool_call_detail(&RoundCall {
                name: REPORT_PLAN_TOOL_NAME,
                arguments: Some(&bad_plan),
            }),
            None
        );

        let long_query = (0..25)
            .map(|i| format!("word{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let long_args = json!({"query": long_query});
        let detail = tool_call_detail(&RoundCall {
            name: "web_search",
            arguments: Some(&long_args),
        })
        .expect("bounded detail");
        assert!(detail.ends_with('…'));
        assert!(detail.split_whitespace().count() <= PLAN_TEXT_MAX_WORDS);
    }
}
