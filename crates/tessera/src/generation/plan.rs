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
//! when reporting resolves off.
//!
//! GATING: the operator knob wins over the envelope ask —
//! `WORKING_LINE_REPORTING_ENABLED=off` drops every line, `reportPlan: false` drops the
//! push's lines, and an absent ask defaults on. A repeated iteration
//! (redelivered round) submits once: the reporter remembers the newest
//! submitted iteration per attempt.
//!
//! DIVERGENCE (parity-loop, temporary): the canonical `PlanEvent`,
//! `PlanSource`, text bounds, `reportPlan` accessor, and `submit_plan` live
//! with sibling slices and are not in this tree yet. This module carries
//! wire-identical equivalents until the branches compose; the loop-side
//! contract below (hook call, param, tool offer, routing) already matches
//! the shared spec exactly.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::envelope::ReplyTo;
use crate::outlet::Outlet;

/// The working-line text bounds: at most 15 words and 1024 UTF-8 bytes.
/// Canonical home: the envelope module; duplicated here until composition.
pub const PLAN_TEXT_MAX_BYTES: usize = 1024;
pub const PLAN_TEXT_MAX_WORDS: usize = 15;

/// One tool name that may source a working-line plan event. Canonical home:
/// the envelope module; duplicated here until composition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PlanSource {
    #[serde(rename = "register_task")]
    RegisterTask,
    #[serde(rename = "web_search")]
    WebSearch,
    #[serde(rename = "web_fetch")]
    WebFetch,
    #[serde(rename = "report_plan")]
    ReportPlan,
}

/// One model-requested call of the executed round, in execution order.
/// `arguments` is `None` when the call's arguments were unparseable; such
/// calls never source a line.
#[derive(Clone, Copy, Debug)]
pub struct RoundCall<'a> {
    pub name: &'a str,
    pub arguments: Option<&'a serde_json::Value>,
}

/// The tool round that just executed: results appended, next model call
/// pending. `iteration` is 1-based: the first tool round is 1. The gate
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

/// The per-attempt plan reporter: gates on the knob and the envelope ask,
/// deduplicates by iteration, derives the line, and submits it. Constructed
/// once per attempt by the tool-loop wiring.
pub struct PlanReporter {
    outlet: Outlet,
    http: reqwest::Client,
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
    /// ask: `None` (absent) defaults on here, so the wiring passes the
    /// envelope flag straight through.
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
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("the plan reporter HTTP client builds"),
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

    /// One best-effort working-line POST to the outcome route: the
    /// envelope's reply-to URL, or else the configured callback route. A
    /// single attempt under the per-attempt timeout, digest-proofed like the
    /// outcome ladder; the response is dropped at headers and every failure
    /// only logs. Fire-and-forget: the caller never waits.
    ///
    /// DIVERGENCE (parity-loop, temporary): mirrors `Outlet::submit_plan`
    /// until composition; the outlet handle still supplies the route and
    /// timeout.
    fn submit(&self, body: Vec<u8>, timestamp: String, digest: String, url: url::Url) {
        use crate::digest_proof::{DIGEST_HEADER, TIMESTAMP_HEADER};
        let client = self.http.clone();
        let timeout = self.outlet.config().attempt_timeout;
        tokio::spawn(async move {
            let sent = client
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .header(TIMESTAMP_HEADER, timestamp)
                .header(DIGEST_HEADER, digest)
                .timeout(timeout)
                .body(body)
                .send()
                .await;
            match sent {
                Ok(response) => {
                    let status = response.status().as_u16();
                    drop(response);
                    tracing::debug!(status, "plan submission answered");
                }
                Err(error) => {
                    tracing::debug!(%error, "plan submission failed — the line is lost, generation continues");
                }
            }
        });
    }
}

impl PlanHook for PlanReporter {
    fn on_tool_round(&self, round: &ToolRound<'_>) {
        if !self.reporting() || round.iteration == 0 {
            return;
        }
        // Blocked rounds and pushes with no accepted estimate submit
        // nothing, like the source turn: only backed work reports a line.
        // The gate runs before the dedup so a held round never consumes
        // its iteration.
        if round.blocked || !round.registered {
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
        let Some((text, sources)) = round_line(round) else {
            return;
        };
        let event = match plan_event(PlanEventParams {
            agent_id: &self.agent_id,
            interface_id: &self.interface_id,
            message_id: &self.message_id,
            attempt_id: &self.attempt_id,
            iteration: round.iteration,
            emitted_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            text,
            sources,
        }) {
            Ok(event) => event,
            Err(error) => {
                tracing::debug!(%error, message_id = %self.message_id, "plan line invalid — the line is lost, generation continues");
                return;
            }
        };
        let (url, secret) = match self.reply_to.as_ref() {
            Some(reply_to) => (reply_to.url.as_str(), reply_to.secret.as_str()),
            None => (
                self.outlet.config().callback_url.as_str(),
                self.outlet.config().callback_secret.as_str(),
            ),
        };
        let Ok(parsed) = url::Url::parse(url) else {
            tracing::debug!(
                url,
                "plan submission skipped: the outcome route is not a URL"
            );
            return;
        };
        if !matches!(parsed.scheme(), "http" | "https") {
            tracing::debug!(
                scheme = parsed.scheme(),
                "plan submission skipped: unsupported receiver protocol"
            );
            return;
        }
        let raw = serde_json::to_vec(&event).expect("a plan event serializes");
        let proof = crate::digest_proof::build_digest_proof(
            secret,
            &raw,
            crate::digest_proof::now_seconds(),
        );
        self.submit(raw, proof.timestamp, proof.digest, parsed);
    }
}

/// The working-line plan event's inputs, bundled so `plan_event` stays under
/// the argument limit.
struct PlanEventParams<'a> {
    agent_id: &'a str,
    interface_id: &'a str,
    message_id: &'a str,
    attempt_id: &'a str,
    iteration: u64,
    emitted_at: String,
    text: String,
    sources: Vec<PlanSource>,
}
/// The working-line plan event body: wire-identical to the canonical
/// `PlanEvent` until composition.
fn plan_event(params: PlanEventParams<'_>) -> Result<serde_json::Value, String> {
    let PlanEventParams {
        agent_id,
        interface_id,
        message_id,
        attempt_id,
        iteration,
        emitted_at,
        text,
        sources,
    } = params;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("text must not be empty".into());
    }
    if trimmed.len() > PLAN_TEXT_MAX_BYTES {
        return Err(format!(
            "text must not exceed {PLAN_TEXT_MAX_BYTES} UTF-8 bytes"
        ));
    }
    if trimmed.split_whitespace().count() > PLAN_TEXT_MAX_WORDS {
        return Err(format!("text must not exceed {PLAN_TEXT_MAX_WORDS} words"));
    }
    if sources.is_empty() || sources.len() > 4 {
        return Err("sources must name one to four tools".into());
    }
    let mut seen = [false; 4];
    for source in &sources {
        let slot = match source {
            PlanSource::RegisterTask => 0,
            PlanSource::WebSearch => 1,
            PlanSource::WebFetch => 2,
            PlanSource::ReportPlan => 3,
        };
        if seen[slot] {
            return Err("sources must be unique".into());
        }
        seen[slot] = true;
    }
    if iteration < 1 {
        return Err("iteration must be positive".into());
    }
    Ok(serde_json::json!({
        "v": 1,
        "event": "working-lines",
        "ephemeral": true,
        "agentId": agent_id,
        "interfaceId": interface_id,
        "messageId": message_id,
        "attemptId": attempt_id,
        "iteration": iteration,
        "nextIteration": iteration + 1,
        "emittedAt": emitted_at,
        "text": trimmed,
        "sources": sources,
    }))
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
/// know rides the description — the tool is only offered when the tasks
/// seam is wired and reporting resolves on for the push.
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
/// (the loop upgrades it to accepted when the round's line wins explicit
/// submission), anything else a failed one.
#[derive(Clone, Copy, Debug, Default)]
pub struct PlanToolExecutor;

impl crate::generation::ToolExecutor for PlanToolExecutor {
    async fn execute(&self, call: &crate::generation::ToolCall) -> crate::generation::ToolOutcome {
        if call.name != REPORT_PLAN_TOOL_NAME {
            return crate::generation::ToolOutcome::error("report_plan is not bound for this push");
        }
        match report_plan_text(&call.arguments) {
            Some(_) => crate::generation::ToolOutcome::ok(
                r#"{"status":"skipped","reason":"no MCP-only work requiring a working line"}"#,
            ),
            None => crate::generation::ToolOutcome {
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
