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

/// Derives the round's working line. S1 covers the first-turn line: the
/// `register_task` description, which the model supplies as the push's
/// public working line before any other work. Search, fetch, and
/// `report_plan` derivation land in S2.
fn working_line(calls: &[RoundCall<'_>]) -> Option<(String, Vec<PlanSource>)> {
    let call = calls.iter().find(|call| call.name == "register_task")?;
    let description = call.arguments?.get("description")?.as_str()?;
    Some((bounded_preview(description), vec![PlanSource::RegisterTask]))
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
    fn rounds_without_a_registration_have_no_line_yet() {
        let search = [RoundCall {
            name: "web_search",
            arguments: Some(&serde_json::json!({"query": "rust"})),
        }];
        assert_eq!(working_line(&search), None);
        assert_eq!(working_line(&[]), None);
        let unparseable = [RoundCall {
            name: "register_task",
            arguments: None,
        }];
        assert_eq!(working_line(&unparseable), None);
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
