//! Working-line plan reporting: the best-effort per-turn status POSTed to
//! the outcome route while a push generates.
//!
//! LOOP ANCHOR (implemented by the tool-loop owner; this module only defines
//! the contract): after each executed tool round — the results appended to
//! the history, before the next model call — the loop calls
//! `hook.on_tool_round(&ToolRound { iteration, calls })` with the 1-based
//! iteration of the round that just ran: at most once per round, never on
//! tool-free turns. The call is synchronous and best-effort: the hook spawns
//! the POST and returns, so it never stalls the next model call — the loop
//! shape stays untouched apart from this call.
//!
//! WIRING (implemented by the tool-loop owner): per attempt, build one
//! [`PlanReporter`] with the outlet handle, the operator knob, the
//! envelope's `reportPlan` flag, the envelope ids, a freshly minted
//! `attempt_id` (`uuid::Uuid::new_v4().to_string()`, separating retried
//! attempts of one push), and `envelope.reply_to().cloned()`; pass
//! `&reporter` as the loop's plan hook, or [`&NoopPlanHook`](NoopPlanHook)
//! when reporting resolves off. Either side gates again, so passing a
//! reporter unconditionally is also correct.
//!
//! GATING: the operator knob wins over the envelope ask —
//! `REPORT_PLAN_ENABLED=off` drops every line, `reportPlan: false` drops the
//! push's lines, and an absent ask defaults on. A repeated iteration
//! (redelivered round) submits once: the reporter remembers the newest
//! submitted iteration per attempt.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::envelope::{PLAN_TEXT_MAX_BYTES, PLAN_TEXT_MAX_WORDS, PlanEvent, PlanSource, ReplyTo};
use crate::outlet::Outlet;

/// One model-requested call of the executed round, in execution order.
/// `arguments` is `None` when the call's arguments were unparseable; such
/// calls never source a line.
#[derive(Clone, Copy, Debug)]
pub struct RoundCall<'a> {
    pub name: &'a str,
    pub arguments: Option<&'a serde_json::Value>,
}

/// The tool round that just executed: results appended, next model call
/// pending. `iteration` is 1-based: the first tool round is 1.
#[derive(Clone, Copy, Debug)]
pub struct ToolRound<'a> {
    pub iteration: u64,
    pub calls: &'a [RoundCall<'a>],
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

/// The per-attempt plan reporter: gates on the knob and the envelope ask,
/// deduplicates by iteration, derives the line, and submits it through the
/// outlet. Constructed once per attempt by the tool-loop wiring.
pub struct PlanReporter {
    outlet: Outlet,
    report_plan_enabled: bool,
    report_plan: bool,
    agent_id: String,
    interface_id: String,
    message_id: String,
    attempt_id: String,
    reply_to: Option<ReplyTo>,
    notified_iteration: AtomicU64,
}

impl std::fmt::Debug for PlanReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlanReporter")
            .field("report_plan_enabled", &self.report_plan_enabled)
            .field("report_plan", &self.report_plan)
            .field("agent_id", &self.agent_id)
            .field("interface_id", &self.interface_id)
            .field("message_id", &self.message_id)
            .field("attempt_id", &self.attempt_id)
            .finish()
    }
}

impl PlanReporter {
    /// Builds the attempt's reporter. `report_plan` is the envelope's raw
    /// ask: `None` (absent) defaults on here, so the wiring passes
    /// `envelope.report_plan()` straight through.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        outlet: Outlet,
        report_plan_enabled: bool,
        report_plan: Option<bool>,
        agent_id: impl Into<String>,
        interface_id: impl Into<String>,
        message_id: impl Into<String>,
        attempt_id: impl Into<String>,
        reply_to: Option<ReplyTo>,
    ) -> Self {
        Self {
            outlet,
            report_plan_enabled,
            report_plan: report_plan.unwrap_or(true),
            agent_id: agent_id.into(),
            interface_id: interface_id.into(),
            message_id: message_id.into(),
            attempt_id: attempt_id.into(),
            reply_to,
            notified_iteration: AtomicU64::new(0),
        }
    }

    /// Whether this attempt reports at all: the knob wins over the ask.
    pub fn reporting(&self) -> bool {
        self.report_plan_enabled && self.report_plan
    }
}

impl PlanHook for PlanReporter {
    fn on_tool_round(&self, round: &ToolRound<'_>) {
        if !self.reporting() || round.iteration == 0 {
            return;
        }
        // One POST per iteration: a redelivered round resubmits nothing.
        if self
            .notified_iteration
            .fetch_max(round.iteration, Ordering::SeqCst)
            >= round.iteration
        {
            return;
        }
        let Some((text, sources)) = working_line(round.calls) else {
            return;
        };
        let event = PlanEvent::new(
            &self.agent_id,
            &self.interface_id,
            &self.message_id,
            &self.attempt_id,
            round.iteration,
            chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            text,
            sources,
        );
        match event {
            Ok(event) => self.outlet.submit_plan(&event, self.reply_to.as_ref()),
            Err(error) => {
                tracing::debug!(%error, message_id = %self.message_id, "plan line invalid — the line is lost, generation continues");
            }
        }
    }
}

/// Derives the round's working line, mirroring the source turn derivation:
/// the `register_task` description wins (the first-turn line the model
/// registered before any other work); else the batch's `web_search` queries
/// and valid `web_fetch` working lines join into one line; else an explicit
/// `report_plan` text fills the gap when the round carried nothing
/// derivable. Sources ride first-seen order, deduplicated.
fn working_line(calls: &[RoundCall<'_>]) -> Option<(String, Vec<PlanSource>)> {
    if let Some(description) = calls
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
                .filter(|lines| crate::generation::fetch::valid_working_lines(lines));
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
    // No derivable batch: an explicit `report_plan` text supplies the line.
    // The source additionally requires an MCP-only round and an accepted
    // estimate, which the hook cannot see (it reads names and args only);
    // the line stays best-effort either way, so Tessera submits whenever no
    // other line won the round.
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
    if !crate::generation::fetch::valid_working_lines(text) {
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
/// know rides the description — the tool is only offered when the tasks seam
/// is wired and reporting resolves on for the push.
pub fn report_plan_tool_spec() -> crate::generation::ToolSpec {
    crate::generation::ToolSpec {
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
/// (the hook submits the line when no batch line won the round), anything
/// else a failed one. Deviation from the source: the observation never
/// reports `accepted` — acceptance is decided after the round by the hook,
/// which the executor cannot see.
#[derive(Clone, Copy, Debug, Default)]
pub struct PlanToolExecutor;

impl crate::generation::ToolExecutor for PlanToolExecutor {
    async fn execute(&self, call: &crate::generation::ToolCall) -> crate::generation::ToolOutcome {
        if call.name != REPORT_PLAN_TOOL_NAME {
            return crate::generation::ToolOutcome::error(format!(
                "report_plan is not bound for this push",
            ));
        }
        match report_plan_text(&call.arguments) {
            Some(_) => crate::generation::ToolOutcome::ok(
                r#"{"status":"skipped","reason":"no MCP-only work requiring a working line"}"#,
            ),
            None => crate::generation::ToolOutcome {
                text: r#"{"status":"failed","reason":"expected only text, at most 15 words and 1024 UTF-8 bytes"}"#.into(),
                is_error: true,
            },
        }
    }
}

/// Collapses whitespace runs and bounds the line to the plan text limits,
/// truncating with an ellipsis. Mirrors the source `boundedPreview`.
pub fn bounded_preview(text: &str) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.split_whitespace().count() <= PLAN_TEXT_MAX_WORDS
        && collapsed.as_bytes().len() <= PLAN_TEXT_MAX_BYTES
    {
        return collapsed;
    }
    let preview = collapsed
        .split_whitespace()
        .take(PLAN_TEXT_MAX_WORDS)
        .collect::<Vec<_>>()
        .join(" ");
    const ELLIPSIS: &str = "…";
    let budget = PLAN_TEXT_MAX_BYTES.saturating_sub(ELLIPSIS.as_bytes().len());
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

    fn configured() -> Outlet {
        Outlet::new(crate::outlet::OutletConfig {
            callback_url: "http://127.0.0.1:9/cb".into(),
            callback_secret: "test-secret-0123456789".into(),
            attempts: 1,
            attempt_timeout: std::time::Duration::from_millis(50),
            backoff_base: std::time::Duration::from_millis(10),
            report_plan_enabled: true,
        })
    }

    fn reporter_with(report_plan_enabled: bool, report_plan: Option<bool>) -> PlanReporter {
        PlanReporter::new(
            configured(),
            report_plan_enabled,
            report_plan,
            "agent-1",
            "web",
            "m-1",
            "attempt-1",
            None,
        )
    }

    fn round<'a>(calls: &'a [RoundCall<'a>], iteration: u64) -> ToolRound<'a> {
        ToolRound { iteration, calls }
    }

    #[test]
    fn the_knob_wins_over_the_envelope_ask() {
        assert!(reporter_with(true, None).reporting());
        assert!(reporter_with(true, Some(true)).reporting());
        assert!(!reporter_with(true, Some(false)).reporting());
        assert!(!reporter_with(false, None).reporting());
        assert!(!reporter_with(false, Some(true)).reporting());
    }

    #[test]
    fn a_gated_reporter_drops_rounds_without_posting() {
        // No runtime, no receiver: a gated hook must return before any
        // spawn, so this passes with no Tokio context at all.
        let reporter = reporter_with(false, Some(true));
        let call = RoundCall {
            name: "register_task",
            arguments: Some(&serde_json::json!({"description": "index the docs"})),
        };
        reporter.on_tool_round(&round(&[call], 1));
    }

    #[test]
    fn the_first_turn_line_is_the_registration_description() {
        let calls = [RoundCall {
            name: "register_task",
            arguments: Some(&serde_json::json!({"description": "  index   the docs "})),
        }];
        assert_eq!(
            working_line(&calls),
            Some(("index the docs".into(), vec![PlanSource::RegisterTask]))
        );
    }

    #[test]
    fn search_and_fetch_batches_derive_the_line() {
        let search = [RoundCall {
            name: "web_search",
            arguments: Some(&serde_json::json!({"query": "  rust   async "})),
        }];
        assert_eq!(
            working_line(&search),
            Some((
                "Searching the web: rust async".into(),
                vec![PlanSource::WebSearch]
            ))
        );
        let fetch = [RoundCall {
            name: "web_fetch",
            arguments: Some(
                &serde_json::json!({"method": "GET", "url": "https://x.test", "workingLines": "reading the changelog"})
            ),
        }];
        assert_eq!(
            working_line(&fetch),
            Some(("reading the changelog".into(), vec![PlanSource::WebFetch]))
        );
        // Blank queries and invalid working lines source nothing.
        let blank = [RoundCall {
            name: "web_search",
            arguments: Some(&serde_json::json!({"query": "   "})),
        }];
        assert_eq!(working_line(&blank), None);
        let invalid = [RoundCall {
            name: "web_fetch",
            arguments: Some(
                &serde_json::json!({"method": "GET", "url": "https://x.test", "workingLines": "   "})
            ),
        }];
        assert_eq!(working_line(&invalid), None);
        assert_eq!(working_line(&[]), None);
        let unparseable = [RoundCall {
            name: "register_task",
            arguments: None,
        }];
        assert_eq!(working_line(&unparseable), None);
    }

    #[test]
    fn a_long_tool_turn_joins_search_and_fetch_in_first_seen_order() {
        let search_args =
            serde_json::json!({"query": "rust async"});
        let fetch_args = serde_json::json!({"method": "GET", "url": "https://x.test", "workingLines": "reading the changelog"});
        let calls = [
            RoundCall { name: "web_fetch", arguments: Some(&fetch_args) },
            RoundCall { name: "mcp_echo", arguments: Some(&serde_json::json!({})) },
            RoundCall { name: "web_search", arguments: Some(&search_args) },
            RoundCall { name: "web_search", arguments: Some(&search_args) },
        ];
        assert_eq!(
            working_line(&calls),
            Some((
                "reading the changelog; Searching the web: rust async; Searching the web: rust async".into(),
                vec![PlanSource::WebFetch, PlanSource::WebSearch]
            ))
        );
    }

    #[test]
    fn registration_wins_over_a_search_batch() {
        let register_args = serde_json::json!({"description": "index the docs"});
        let search_args = serde_json::json!({"query": "rust"});
        let calls = [
            RoundCall { name: "web_search", arguments: Some(&search_args) },
            RoundCall { name: "register_task", arguments: Some(&register_args) },
        ];
        assert_eq!(
            working_line(&calls),
            Some(("index the docs".into(), vec![PlanSource::RegisterTask]))
        );
    }

    #[test]
    fn an_explicit_report_plan_text_fills_a_lineless_round() {
        let report_args = serde_json::json!({"text": "probing the edge cases"});
        let calls = [RoundCall { name: "report_plan", arguments: Some(&report_args) }];
        assert_eq!(
            working_line(&calls),
            Some(("probing the edge cases".into(), vec![PlanSource::ReportPlan]))
        );
        // Extra members or invalid text disqualify the fallback.
        let extra = [RoundCall {
            name: "report_plan",
            arguments: Some(&serde_json::json!({"text": "ok", "other": 1})),
        }];
        assert_eq!(working_line(&extra), None);
        let invalid = [RoundCall {
            name: "report_plan",
            arguments: Some(&serde_json::json!({"text": "   "})),
        }];
        assert_eq!(working_line(&invalid), None);
    }

    #[test]
    fn the_working_line_tool_name_is_register_compatible() {
        assert_eq!(REPORT_PLAN_TOOL_NAME, "report_plan");
        assert!(crate::generation::mcp::RESERVED_TOOL_NAMES.contains(&REPORT_PLAN_TOOL_NAME));
        let spec = report_plan_tool_spec();
        assert_eq!(spec.name, "report_plan");
        assert_eq!(
            spec.parameters["required"],
            serde_json::json!(["text"])
        );
    }

    #[tokio::test]
    async fn the_working_line_tool_answers_skipped_or_failed() {
        use crate::generation::{ToolCall, ToolExecutor};

        let executor = PlanToolExecutor;
        let valid = ToolCall {
            id: "call-1".into(),
            name: "report_plan".into(),
            arguments: serde_json::json!({"text": "probing the edge cases"}),
        };
        let outcome = executor.execute(&valid).await;
        assert!(!outcome.is_error);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&outcome.text).unwrap()["status"],
            serde_json::json!("skipped")
        );
        let invalid = ToolCall {
            id: "call-2".into(),
            name: "report_plan".into(),
            arguments: serde_json::json!({"text": "   "}),
        };
        let outcome = executor.execute(&invalid).await;
        assert!(outcome.is_error);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&outcome.text).unwrap()["status"],
            serde_json::json!("failed")
        );
        let misrouted = ToolCall {
            id: "call-3".into(),
            name: "web_search".into(),
            arguments: serde_json::json!({}),
        };
        assert!(executor.execute(&misrouted).await.is_error);
    }

    #[test]
    fn preview_collapses_whitespace_and_bounds_words_and_bytes() {
        assert_eq!(bounded_preview("  index   the docs "), "index the docs");
        let long = (0..20).map(|n| format!("word{n}")).collect::<Vec<_>>().join(" ");
        let preview = bounded_preview(&long);
        assert!(preview.ends_with('…'), "{preview}");
        assert_eq!(preview.trim_end_matches('…').split_whitespace().count(), 15);
        let wide = "é".repeat(PLAN_TEXT_MAX_BYTES + 1);
        let preview = bounded_preview(&wide);
        assert!(preview.ends_with('…'), "byte-bound truncation keeps char boundaries");
        assert!(preview.as_bytes().len() <= PLAN_TEXT_MAX_BYTES + "…".len());
    }
}
