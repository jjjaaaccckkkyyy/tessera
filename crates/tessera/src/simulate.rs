//! `tessera simulate`: one-shot and interactive local runs, or a thin client
//! driving an external daemon's intake door.
//!
//! Local mode (no `--intake-url`) is backend-free: the push travels the real
//! intake door (auth, schema validation, the `202`/`duplicate` contract) over
//! HTTP on loopback, a loopback inlet drives the real
//! [`GenerationResponder`] synchronously, and the real
//! [`Outlet`] POSTs the outcome to a loopback receiver that verifies the
//! Digest proof. Nothing here touches Redis, SQS, or S3: context, steering,
//! and task registration stay unwired, so every push generates from bundled
//! prompts alone. Retryable generation failures settle `failed-deterministic`
//! — there is no queue to redeliver through — and the process exits nonzero
//! unless the push (one-shot) or every push (interactive) delivered.
//!
//! External-daemon mode (`--intake-url` plus `--intake-key`) drives a live
//! daemon instead: envelopes POST to its door, the loopback outlet (on
//! `--port`, default 8099) receives the outcome callbacks, and one-shot runs
//! can rehearse caller steering (`--steer-after-ms` + `--steer-text`). The
//! interactive session speaks the same slash commands as the source
//! simulator.
//!
//! Session memory is recorded per session and travels by direct responder
//! injection, never on the envelope: envelopes carry no context (ADR-0001),
//! so the memory bypasses the door. The injection seam lives with the
//! tool-loop owner — [`SessionMemory::exchanges`] is the payload it injects,
//! oldest first — and the loopback inlet is the call site.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};

use crate::cli::SimulateArgs;
use crate::config::{InferenceConfig, IntakeConfig, IntakeKey};
use crate::digest_proof::{DIGEST_HEADER, TIMESTAMP_HEADER, now_seconds, verify_digest_proof};
use crate::drain::{AttemptError, GenerationResponder, Reply, Responder};
use crate::envelope::{InferenceRoute, validate_envelope};
use crate::generation::{Effort, GenerationConfig, Generator, OpenRouterConfig};
use crate::intake::{Door, Inlet, InletOutcome, Push, serve};
use crate::outlet::{CallbackBody, Outlet, OutletConfig};
use crate::usage::UsageLedger;

fn next_message_id(counter: &AtomicU64) -> String {
    let n = counter.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    format!("simulate-{nanos}-{n}")
}
const SIMULATE_KEY_NAME: &str = "simulate";
const SIMULATE_KEY: &str = "simulate-ephemeral-intake-key";
/// The shared secret the loopback outlet proves against.
const SIMULATE_CALLBACK_SECRET: &str = "simulate-loopback-secret";
/// The shared secret the loopback compaction sink proves against: the same
/// digest scheme as the outlet, keyed separately so outlet and sink proofs
/// never cross.
pub const SIMULATE_SINK_SECRET: &str = "simulate-loopback-sink-secret";
/// The caller-steering id the one-shot rehearsal posts under.
pub const ONE_SHOT_STEER_ID: &str = "steer-1";
/// Default loopback outlet port in external-daemon mode.
pub const DEFAULT_OUTLET_PORT: u16 = 8099;

/// Verified delivered outcome bodies by push id. Redeliveries overwrite;
/// nothing unverified is ever stored, so the waiters below never see a
/// forgery and carry no second verified-check. Working-line plan events
/// are never stored: nothing reads them back.
struct ReceiverState {
    secret: String,
    outcomes: Mutex<HashMap<String, Value>>,
    /// The latest settled push: what `/steer` targets and what the session
    /// replays from.
    last_outcome: Mutex<Option<String>>,
    arrived: Notify,
}

async fn record(
    State(state): State<Arc<ReceiverState>>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let timestamp = headers.get(TIMESTAMP_HEADER).and_then(|v| v.to_str().ok());
    let digest = headers.get(DIGEST_HEADER).and_then(|v| v.to_str().ok());
    let verified = verify_digest_proof(&state.secret, &body, timestamp, digest, now_seconds());
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    // Working-line plan events share the outcome route in both modes but
    // nothing reads them back: verified lines for unsettled pushes print
    // and drop; settled, invalid, and unverified lines drop silently.
    if body.get("event").is_some() {
        if verified
            && let Some((message_id, text)) = plan_display(&body)
            && !state.outcomes.lock().await.contains_key(&message_id)
        {
            println!("(working) {text}");
        }
        return if verified {
            StatusCode::OK.into_response()
        } else {
            StatusCode::FORBIDDEN.into_response()
        };
    }
    let Some(message_id) = body
        .get("messageId")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        // Nothing can await an id-less body - drop it.
        return if verified {
            StatusCode::OK.into_response()
        } else {
            StatusCode::FORBIDDEN.into_response()
        };
    };
    if !verified {
        // A forged or stale post never touches the waiters: the 403 is the
        // whole response.
        return StatusCode::FORBIDDEN.into_response();
    }
    if body.get("outcome").is_some() {
        state
            .outcomes
            .lock()
            .await
            .insert(message_id.to_owned(), body);
        *state.last_outcome.lock().await = Some(message_id.to_owned());
        state.arrived.notify_waiters();
    }
    StatusCode::OK.into_response()
}

/// A valid working-line plan event's display pair: the push it belongs to
/// and its line. `None` for outcome bodies and invalid events — only valid
/// lines print. Validity is the canonical constructor's (text bounds,
/// source rules), not just the shape: the daemon only ever POSTs lines
/// that pass it.
fn plan_display(body: &Value) -> Option<(String, String)> {
    body.get("event")?;
    let event: crate::envelope::PlanEvent = serde_json::from_value(body.clone()).ok()?;
    let valid = crate::envelope::PlanEvent::new(
        event.agent_id,
        event.interface_id,
        event.message_id,
        event.attempt_id,
        event.iteration,
        event.emitted_at,
        event.text,
        event.sources,
    )
    .ok()?;
    Some((valid.message_id, valid.text))
}

/// The loopback inlet: validates the queued bytes back into an Envelope,
/// generates through the responder, and settles through the real outlet to
/// the loopback receiver. No queue, so the first attempt settles whatever it
/// answers — retryable failures post `failed-deterministic` instead of
/// riding visibility expiry.
#[derive(Clone)]
struct LoopbackInlet {
    responder: GenerationResponder,
    outlet: Outlet,
    default_route: Vec<InferenceRoute>,
    /// The hermetic billed-step ledger behind delivered `usage`: the loopback
    /// responder records every executed leg on it, and the inlet merges the
    /// settled total into the outcome first — mirroring the drain.
    usage: UsageLedger,
}

impl LoopbackInlet {
    /// Replays the session's delivered turns through the responder: the
    /// memory's exchanges ride oldest first, bypassing the envelope door
    /// (ADR-0001). The session loop shares the handle and records every
    /// delivered turn into it.
    fn with_memory(mut self, memory: Arc<std::sync::Mutex<SessionMemory>>) -> Self {
        self.responder = self.responder.with_memory(memory);
        self
    }

    /// The delivered body with the settled usage total merged first, so the
    /// wire order matches the drain (`usage` right after `replyText`). The
    /// responder never puts `usage` in `extra`, so a settled total always
    /// lands first; without a total the responder's fields ride alone.
    async fn delivered_body(
        &self,
        envelope: &crate::envelope::Envelope,
        reply: Reply,
    ) -> CallbackBody {
        let mut extra = Map::new();
        if reply.extra.get("usage").is_none()
            && let Some(total) = self.usage.read_total(envelope.message_id()).await
        {
            extra.insert(
                "usage".into(),
                serde_json::to_value(total).expect("a usage total serializes"),
            );
        }
        for (key, value) in reply.extra {
            if !extra.contains_key(&key) {
                extra.insert(key, value);
            }
        }
        CallbackBody::delivered(envelope, reply.reply_text, extra)
    }

    async fn outcome_for(&self, envelope: &crate::envelope::Envelope) -> InletOutcome {
        let cancel = tokio_util::sync::CancellationToken::new();
        // The session's exchanges ride the responder's memory seam, oldest
        // first, bypassing the envelope door (ADR-0001).
        let body = match self.responder.respond(envelope, None, cancel).await {
            Ok(reply) => self.delivered_body(envelope, reply).await,
            Err(
                AttemptError::Retryable(error) | AttemptError::Permanent { message: error, .. },
            ) => CallbackBody::failed(envelope, error),
        };
        match self.outlet.post(&body, envelope.reply_to().as_ref()).await {
            Ok(()) => InletOutcome::Accepted {
                promote_failed: false,
            },
            Err(error) => {
                tracing::warn!(%error, "loopback outlet post failed");
                InletOutcome::Unreachable {
                    rollback_failed_key: None,
                }
            }
        }
    }
}

impl Inlet for LoopbackInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, push: Push) -> InletOutcome {
        let wire: Value = match serde_json::from_str(&push.envelope_json) {
            Ok(wire) => wire,
            Err(_) => {
                return InletOutcome::Unreachable {
                    rollback_failed_key: None,
                };
            }
        };
        let envelope = match validate_envelope(&wire, &self.default_route) {
            Ok(envelope) => envelope,
            Err(detail) => {
                tracing::warn!(detail, "loopback inlet refused its own normalized envelope");
                return InletOutcome::Unreachable {
                    rollback_failed_key: None,
                };
            }
        };
        self.outcome_for(&envelope).await
    }
}

/// Eviction chunk size for Simulator session context so the surviving prefix
/// stays cache-stable across turns instead of shifting every turn.
pub const CONTEXT_EVICTION_CHUNK: usize = 40;

/// The session's memory: every delivered turn's human text and assistant
/// reply, oldest first. The payload [`SessionMemory::exchanges`] builds is
/// what the responder seam injects, so a second session line reuses the
/// first turn's context without the context ever riding an envelope.
#[derive(Debug, Default)]
pub struct SessionMemory {
    turns: Vec<(String, String)>,
}

impl SessionMemory {
    /// Records one delivered turn, evicting oldest turns in chunks of
    /// [`CONTEXT_EVICTION_CHUNK`] messages once [`crate::context::CONTEXT_MESSAGE_CAP`]
    /// is exceeded.
    pub fn record(&mut self, user: String, assistant: String) {
        self.turns.push((user, assistant));
        let total_messages = self.turns.len() * 2;
        if total_messages > crate::context::CONTEXT_MESSAGE_CAP {
            let overflow = total_messages - crate::context::CONTEXT_MESSAGE_CAP;
            let drop_messages = overflow.div_ceil(CONTEXT_EVICTION_CHUNK) * CONTEXT_EVICTION_CHUNK;
            let drop_turns = (drop_messages / 2).min(self.turns.len());
            self.turns.drain(..drop_turns);
        }
    }
    /// Whether any turn delivered yet.
    pub fn is_empty(&self) -> bool {
        self.turns.is_empty()
    }

    /// How many turns delivered.
    pub fn len(&self) -> usize {
        self.turns.len()
    }

    /// The injection payload, oldest first: `(role, text)` pairs with roles
    /// `user` and `assistant`, matching the responder's replayed exchanges.
    pub fn exchanges(&self) -> Vec<(String, String)> {
        let mut out = Vec::with_capacity(self.turns.len() * 2);
        for (user, assistant) in &self.turns {
            out.push(("user".to_owned(), user.clone()));
            out.push(("assistant".to_owned(), assistant.clone()));
        }
        out
    }

    /// One-line `/context` display: turn count and total replayed bytes.
    pub fn summary(&self) -> String {
        let bytes: usize = self
            .turns
            .iter()
            .map(|(user, assistant)| user.len() + assistant.len())
            .sum();
        format!("{} turn(s), {bytes} bytes replayed", self.turns.len())
    }

    /// Forgets every turn; the next line starts a fresh session.
    pub fn clear(&mut self) {
        self.turns.clear();
    }
}

/// Cap on remembered tool call errors: the ledger drops the oldest first
/// while sequence numbers keep rising, like the source session.
pub const TOOL_ERROR_HISTORY_CAP: usize = 200;

/// The `/error` selector: the latest failing turn, everything remembered,
/// one entry by number, or an unparseable argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCommandMode {
    /// Show the latest failing turn's errors.
    Latest,
    /// Show every remembered error.
    All,
    /// Show one error by its sequence number.
    Index(usize),
    /// The argument was neither `all` nor a number: prints the usage hint.
    Invalid,
}

/// Parses an `/error` index: a positive number with no leading zero, like the
/// source. Anything else is invalid (never a default index).
fn parse_error_index(arg: &str) -> Option<usize> {
    let mut bytes = arg.bytes();
    if !matches!(bytes.next(), Some(b'1'..=b'9')) {
        return None;
    }
    if !bytes.all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    arg.parse().ok()
}

/// One failed tool call observed in a settled outcome, numbered session-wide.
/// Tessera has no `/mcp` source, so every entry comes from a turn's outcome
/// body (`tools` reports with `ok: false`); the turn's message id is both the
/// group and the label. `turn` stays `None`: the loop's reports carry no turn
/// number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallErrorEntry {
    pub seq: usize,
    pub group_id: String,
    pub label: String,
    pub tool: String,
    pub via: Option<String>,
    pub turn: Option<u64>,
    pub latency_ms: u64,
    pub error: String,
    pub fetch: Option<String>,
    pub generation_id: Option<String>,
}

/// The session's failed-tool-call ledger: every settled outcome's failed tool
/// reports, oldest first, numbered from 1 until `/reset` clears it. The
/// one-shot run records into its own ledger and drops it on exit.
#[derive(Debug, Default)]
pub struct ToolErrorLog {
    entries: Vec<ToolCallErrorEntry>,
    next_seq: usize,
}

impl ToolErrorLog {
    /// Records one settled outcome's failed tool reports under its message
    /// id. Outcomes without failures record nothing and consume no numbers.
    pub fn record_outcome(&mut self, body: &Value, label: &str) {
        let next = extract_turn_tool_errors(body, label, self.next_seq + 1);
        if next.is_empty() {
            return;
        }
        self.next_seq += next.len();
        self.entries.extend(next);
        if self.entries.len() > TOOL_ERROR_HISTORY_CAP {
            self.entries
                .drain(..self.entries.len() - TOOL_ERROR_HISTORY_CAP);
        }
    }

    /// Every remembered entry, oldest first.
    pub fn entries(&self) -> &[ToolCallErrorEntry] {
        &self.entries
    }

    /// Forgets every entry and restarts numbering: `/reset` starts a fresh
    /// session, so old numbers must not leak into it.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.next_seq = 0;
    }
}

/// Extracts one outcome's failed tool reports as ledger entries numbered from
/// `start_seq`, oldest report first. Pure over the callback body.
pub fn extract_turn_tool_errors(
    body: &Value,
    label: &str,
    start_seq: usize,
) -> Vec<ToolCallErrorEntry> {
    let generation_id = body
        .get("generationId")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let group_id = body
        .get("messageId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let Some(tools) = body.get("tools").and_then(Value::as_array) else {
        return Vec::new();
    };
    tools
        .iter()
        .filter(|report| report.get("ok") != Some(&Value::Bool(true)))
        .enumerate()
        .map(|(index, report)| ToolCallErrorEntry {
            seq: start_seq + index,
            group_id: group_id.clone(),
            label: label.to_owned(),
            tool: report
                .get("tool")
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_owned(),
            via: via_of(report),
            turn: report.get("turn").and_then(Value::as_u64),
            latency_ms: report.get("latencyMs").and_then(Value::as_u64).unwrap_or(0),
            error: report
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("failed")
                .to_owned(),
            fetch: report.get("fetch").and_then(fetch_dialect_of),
            generation_id: generation_id.clone(),
        })
        .collect()
}

/// The serving dialect of one failed report: the provider, the tier, or both,
/// like the source's `viaOf`. Nothing when the report names neither.
fn via_of(report: &Value) -> Option<String> {
    let provider = report.get("provider").and_then(Value::as_str);
    let tiers = report.get("tier").and_then(Value::as_array).map(|tiers| {
        tiers
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    });
    match (provider, tiers) {
        (Some(provider), Some(tiers)) => Some(format!("{provider} (tier [{tiers}])")),
        (Some(provider), None) => Some(provider.to_owned()),
        (None, Some(tiers)) => Some(format!("tier [{tiers}]")),
        (None, None) => None,
    }
}

/// The fetch dialect of one failed report (`fetch 1/2 ok, 512B, 200×1`), like
/// the source's `fetchDialectOf` without its leading `, ` separator. Nothing
/// when the report carries no usable fetch summary.
fn fetch_dialect_of(fetch: &Value) -> Option<String> {
    let requests = fetch.get("requests")?.as_u64()?;
    let ok = fetch.get("ok")?.as_u64()?;
    let bytes = fetch.get("bytes")?.as_u64()?;
    let mut dialect = format!("fetch {ok}/{requests} ok, {bytes}B");
    if let Some(statuses) = fetch.get("statuses").and_then(Value::as_object) {
        let mut pairs: Vec<(&String, &Value)> = statuses.iter().collect();
        pairs.sort_by(|first, second| first.0.cmp(second.0));
        let rendered = pairs
            .iter()
            .map(|(status, count)| format!("{status}×{count}"))
            .collect::<Vec<_>>()
            .join(" ");
        if !rendered.is_empty() {
            dialect.push_str(&format!(", {rendered}"));
        }
    }
    Some(dialect)
}

/// The `/error` usage hint.
const ERROR_USAGE: &str = "usage: /error [all | <number>] — show tool call errors from the latest failing turn or /mcp call, all recorded errors, or one error by number";

/// The `label[, generation id]` head of a latest/by-number block.
fn error_head(label: &str, generation_id: Option<&str>) -> String {
    match generation_id {
        Some(id) => format!("{label}, generation {id}"),
        None => label.to_owned(),
    }
}

/// Formats the ledger for `/error`, mirroring the source shapes: the latest
/// failing turn under its label (plus the earlier-errors trailer when older
/// turns are remembered), everything under per-entry labels, or one entry by
/// number with its recorded range on a miss.
pub fn format_tool_call_errors(entries: &[ToolCallErrorEntry], mode: &ErrorCommandMode) -> String {
    if *mode == ErrorCommandMode::Invalid {
        return ERROR_USAGE.to_owned();
    }
    let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
        return "No tool call errors in this session.".to_owned();
    };
    let all = *mode == ErrorCommandMode::All;
    let (selected, header): (Vec<&ToolCallErrorEntry>, String) = match mode {
        ErrorCommandMode::Latest => {
            let selected: Vec<&ToolCallErrorEntry> = entries
                .iter()
                .filter(|entry| entry.group_id == last.group_id)
                .collect();
            let head = selected.first().copied().unwrap_or(last);
            let count = selected.len();
            let header = format!(
                "Tool call errors ({} · {count} {}):",
                error_head(&head.label, head.generation_id.as_deref()),
                if count == 1 { "error" } else { "errors" }
            );
            (selected, header)
        }
        ErrorCommandMode::All => {
            let header = format!(
                "Tool call errors ({} {} in this session):",
                entries.len(),
                if entries.len() == 1 {
                    "error"
                } else {
                    "errors"
                }
            );
            (entries.iter().collect(), header)
        }
        ErrorCommandMode::Index(index) => {
            let Some(found) = entries.iter().find(|entry| entry.seq == *index) else {
                return format!(
                    "No tool call error #{index} (recorded: #{}..#{}).",
                    first.seq, last.seq
                );
            };
            let header = format!(
                "Tool call error #{} ({}):",
                found.seq,
                error_head(&found.label, found.generation_id.as_deref())
            );
            (vec![found], header)
        }
        ErrorCommandMode::Invalid => return ERROR_USAGE.to_owned(),
    };
    let mut blocks = Vec::with_capacity(selected.len());
    for entry in &selected {
        let mut meta = Vec::new();
        if all {
            meta.push(entry.label.clone());
        }
        if let Some(turn) = entry.turn {
            meta.push(format!("turn {turn}"));
        }
        meta.push(format!("{}ms", entry.latency_ms));
        let mut lines = vec![format!(
            "#{} {} ({})",
            entry.seq,
            entry.tool,
            meta.join(", ")
        )];
        if let Some(via) = &entry.via {
            lines.push(format!("via: {via}"));
        }
        if let Some(fetch) = &entry.fetch {
            lines.push(format!("fetch: {fetch}"));
        }
        if all && let Some(generation) = &entry.generation_id {
            lines.push(format!("generation: {generation}"));
        }
        lines.push(format!("error:\n{}", entry.error));
        blocks.push(lines.join("\n"));
    }
    let mut parts = vec![format!("{header}\n{}", blocks.join("\n\n"))];
    if *mode == ErrorCommandMode::Latest && entries.len() > selected.len() {
        let earlier = entries.len() - selected.len();
        parts.push(format!(
            "({earlier} earlier tool {} in this session — run /error all to view all)",
            if earlier == 1 { "error" } else { "errors" }
        ));
    }
    parts.join("\n\n")
}

/// The one-shot session id line: every disposition names the push it settled,
/// like the source's `(sessionId: <conversationId>)`. Tessera pushes carry no
/// conversation id — the message id is the push's identity — so it names the
/// message id instead.
pub fn session_id_line(message_id: &str) -> String {
    format!("(sessionId: {message_id})")
}

/// Parsed `/compact` subcommand mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactCommandMode {
    Toggle,
    Set(bool),
    Default,
    Invalid(String),
}

/// Notice for the session's per-push inline compaction value after `/compact`.
pub fn inline_compact_notice(value: Option<bool>) -> String {
    match value {
        Some(true) => "inline compaction: on (envelope inlineCompact: true)".into(),
        Some(false) => "inline compaction: off (envelope inlineCompact: false)".into(),
        None => "inline compaction: daemon default (envelope inlineCompact omitted)".into(),
    }
}

/// One parsed session line.
#[derive(Debug, PartialEq, Eq)]
pub enum SessionLine {
    /// An ordinary push.
    Message(String),
    /// `/steer <text>`: steer the last push (external-daemon mode only).
    Steer(String),
    /// `/tasks`: list the agent's live tasks (external-daemon mode only).
    Tasks,
    /// `/context`: show the session memory summary.
    Context,
    /// `/compact [on|off|default]`: toggle or set per-push inline compaction.
    Compact(CompactCommandMode),
    /// `/error [all|<n>]`: show recorded tool call errors.
    Error(ErrorCommandMode),
    /// `/file ...`: manage or send staged local file attachments.
    File(crate::simulate_attachments::FileCommand),
    /// `/help` or `/h`: show the session commands.
    Help,
    /// `/reset`: forget the session memory.
    Reset,
    /// `/quit`, `/exit`, or `/q`: end the session.
    Exit,
    /// A line the session cannot use: prints the usage hint it carries.
    Usage(String),
}

/// Parses one interactive session line. Anything outside the slash commands
/// is an ordinary push.
pub fn parse_session_line(text: &str) -> SessionLine {
    let line = text.trim();
    if line == "/steer" {
        return SessionLine::Usage("usage: /steer <text> — steer the last push".into());
    }
    if let Some(text) = line.strip_prefix("/steer ") {
        let text = text.trim();
        return if text.is_empty() {
            SessionLine::Usage("usage: /steer <text> — steer the last push".into())
        } else {
            SessionLine::Steer(text.to_owned())
        };
    }
    if line == "/tasks" {
        return SessionLine::Tasks;
    }
    if line == "/context" {
        return SessionLine::Context;
    }
    if let Some(arg) = line.strip_prefix("/compact")
        && (arg.is_empty() || arg.starts_with(char::is_whitespace))
    {
        let arg = arg.trim();
        let mode = match arg {
            "" => CompactCommandMode::Toggle,
            "on" | "true" => CompactCommandMode::Set(true),
            "off" | "false" => CompactCommandMode::Set(false),
            "default" => CompactCommandMode::Default,
            other => CompactCommandMode::Invalid(other.to_owned()),
        };
        return SessionLine::Compact(mode);
    }
    if line == "/help" || line == "/h" {
        return SessionLine::Help;
    }
    if line == "/reset" {
        return SessionLine::Reset;
    }
    if line == "/quit" || line == "/exit" || line == "/q" {
        return SessionLine::Exit;
    }
    if let Some(arg) = line
        .strip_prefix("/errors")
        .or_else(|| line.strip_prefix("/error"))
        && (arg.is_empty() || arg.starts_with(char::is_whitespace))
    {
        let arg = arg.trim();
        if arg.is_empty() {
            return SessionLine::Error(ErrorCommandMode::Latest);
        }
        if arg == "all" {
            return SessionLine::Error(ErrorCommandMode::All);
        }
        if let Some(index) = parse_error_index(arg) {
            return SessionLine::Error(ErrorCommandMode::Index(index));
        }
        return SessionLine::Error(ErrorCommandMode::Invalid);
    }
    if let Some(arg) = line.strip_prefix("/file")
        && (arg.is_empty() || arg.starts_with(char::is_whitespace))
    {
        let exists = |candidate: &str| std::path::Path::new(candidate).exists();
        return SessionLine::File(crate::simulate_attachments::parse_file_command(
            arg,
            Some(&exists),
        ));
    }
    if line.starts_with('/') {
        return SessionLine::Usage(
            "unknown command — /steer /tasks /context /compact /error /file /help /reset /quit"
                .into(),
        );
    }
    SessionLine::Message(line.to_owned())
}

const SESSION_HELP: &str = "commands: /steer <text> (external daemon only) | /tasks (external daemon only) | /context | /compact [on|off|default] | /error [all|<n>] | /file [path|rm|clear|send|help] | /reset | /help | /quit";
/// flag must parse as JSON, generation asks ride top-level fields exactly
/// like the source (`temperature`, `maxOutputTokens`, `effort`, each omitted
/// when its flag is unset), and `--report-plan off` carries
/// `reportPlan: false`. The door validates shapes; a value that parses here
/// but violates the schema is refused at intake with a pointed 400.
pub fn apply_envelope_knobs(wire: &mut Value, args: &SimulateArgs) -> anyhow::Result<()> {
    fn attach(wire: &mut Value, key: &str, raw: &Option<String>) -> anyhow::Result<()> {
        if let Some(raw) = raw {
            let value: Value = serde_json::from_str(raw)
                .map_err(|error| anyhow::anyhow!("--{key}-json is not valid JSON: {error}"))?;
            wire[key] = value;
        }
        Ok(())
    }
    attach(wire, "search", &args.search_json)?;
    if args.fetch_off {
        // The ring stays configured; `off` overlays it, like the source.
        let mut fetch = match &args.fetch_json {
            Some(raw) => match serde_json::from_str(raw) {
                Ok(Value::Object(map)) => map,
                Ok(_) => {
                    anyhow::bail!("--fetch-json must be a JSON object to combine with --fetch-off")
                }
                Err(error) => anyhow::bail!("--fetch-json is not valid JSON: {error}"),
            },
            None => serde_json::Map::new(),
        };
        fetch.insert("off".into(), Value::Bool(true));
        wire["fetch"] = Value::Object(fetch);
    } else {
        attach(wire, "fetch", &args.fetch_json)?;
    }
    attach(wire, "mcp", &args.mcp_json)?;
    attach(wire, "actor", &args.actor_json)?;
    attach(wire, "generation", &args.generation_json)?;
    attach(wire, "ambient", &args.ambient_json)?;
    attach(wire, "inference", &args.inference_json)?;
    if let Some(temperature) = args.temperature {
        wire["temperature"] = json!(temperature);
    }
    if let Some(tokens) = args.max_output_tokens {
        wire["maxOutputTokens"] = json!(tokens);
    }
    if let Some(effort) = args.effort {
        wire["effort"] = Value::String(effort.as_str().to_owned());
    }
    if let Some(name) = &args.dynamic_prompt {
        let level = name.trim();
        if level.is_empty() {
            anyhow::bail!("--dynamic-prompt must not be blank");
        }
        if !crate::envelope::dynamic_prompt_name(level) {
            anyhow::bail!(
                "--dynamic-prompt must look like a prompt level (leading letter or digit, then letters, digits, '.', '_' or '-'), not {level:?}"
            );
        }
        wire["dynamicPrompt"] = Value::String(level.to_owned());
    }
    if let Some(text) = &args.system_message {
        if text.trim().is_empty() {
            anyhow::bail!("--system-message must not be empty or whitespace-only");
        }
        wire["systemMessage"] = Value::String(text.clone());
    }
    if let Some(name) = &args.prompt_name
        && !name.trim().is_empty()
    {
        let mut prompt = serde_json::Map::new();
        prompt.insert("name".into(), Value::String(name.clone()));
        if let Some(label) = &args.prompt_label {
            prompt.insert("label".into(), Value::String(label.clone()));
        }
        wire["prompt"] = Value::Object(prompt);
    }
    match args.report_plan.trim() {
        "on" => {}
        "off" => {
            wire["reportPlan"] = Value::Bool(false);
        }
        other => anyhow::bail!("--report-plan must be `on` or `off`, not {other:?}"),
    }
    if let Some(inline_compact) = parse_inline_compact_flag(args.inline_compact.as_deref())? {
        wire["inlineCompact"] = Value::Bool(inline_compact);
    }
    Ok(())
}

fn parse_inline_compact_flag(raw: Option<&str>) -> anyhow::Result<Option<bool>> {
    match raw.map(str::trim) {
        None => Ok(None),
        Some("on" | "true") => Ok(Some(true)),
        Some("off" | "false") => Ok(Some(false)),
        Some(other) => anyhow::bail!("--inline-compact must be `on` or `off`, not {other:?}"),
    }
}

fn envelope_for(
    args: &SimulateArgs,
    counter: &AtomicU64,
    message_text: &str,
    reply_to: Option<(&str, &str)>,
    attachments: &[crate::envelope::EnvelopeAttachment],
) -> anyhow::Result<Value> {
    let mut wire = json!({
        "v": 1,
        "agentId": args.agent_id,
        "interfaceId": args.interface_id,
        "messageText": message_text,
        "messageId": next_message_id(counter),
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "retries": 0,
        "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        "inference": [{"service": "openrouter", "model": args.model}],
    });
    if let Some(name) = &args.agent_name
        && !name.trim().is_empty()
    {
        wire["agentName"] = Value::String(name.clone());
    }
    apply_envelope_knobs(&mut wire, args)?;
    if !attachments.is_empty() {
        wire["attachments"] = serde_json::to_value(attachments)?;
    }
    if let Some((url, secret)) = reply_to {
        wire["replyTo"] = json!({"url": url, "secret": secret});
    }
    Ok(wire)
}

/// POSTs one envelope to an external daemon's door: `true` when the push was
/// accepted and an outcome callback will follow, `false` on a door-absorbed
/// duplicate (no callback follows). Refusals bail with the door's detail.
pub async fn push_envelope(
    http: &reqwest::Client,
    intake_url: &str,
    intake_key: &str,
    wire: &Value,
) -> anyhow::Result<bool> {
    let message_id = wire["messageId"].as_str().unwrap_or_default().to_owned();
    let response = http
        .post(format!("{intake_url}/v1/envelopes"))
        .header("x-api-key", intake_key)
        .json(wire)
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|error| anyhow::anyhow!("simulator could not reach the intake door: {error}"))?;
    match response.status() {
        StatusCode::ACCEPTED => {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            if body["duplicate"] == Value::Bool(true) {
                tracing::warn!(
                    message_id,
                    "simulator push absorbed as a duplicate — nothing was re-pushed"
                );
                return Ok(false);
            }
            tracing::info!(message_id, door = intake_url, "simulator pushed envelope");
            Ok(true)
        }
        StatusCode::BAD_REQUEST => {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let detail = body["detail"].as_str().unwrap_or("(no detail)");
            anyhow::bail!("intake door rejected the envelope schema: {detail}")
        }
        StatusCode::UNAUTHORIZED => {
            anyhow::bail!(
                "intake door rejected the api key (401 unauthorized): check --intake-key / SIMULATOR_INTAKE_KEY"
            )
        }
        StatusCode::PAYLOAD_TOO_LARGE => {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let detail = body["detail"]
                .as_str()
                .unwrap_or("envelope exceeds intake payload limit");
            anyhow::bail!("intake door rejected oversize envelope (413): {detail}")
        }
        StatusCode::SERVICE_UNAVAILABLE => {
            anyhow::bail!("intake door could not reach its inlet (503 inlet unreachable)")
        }
        status => anyhow::bail!("intake door answered unexpectedly ({status})"),
    }
}

/// POSTs one steering entry to an external daemon's door for a pushed
/// message. Best-effort for rehearsals: failures warn and the generation
/// continues without the steer.
pub async fn post_steering(
    http: &reqwest::Client,
    intake_url: &str,
    intake_key: &str,
    message_id: &str,
    steering_id: &str,
    text: &str,
) -> anyhow::Result<()> {
    let response = http
        .post(format!("{intake_url}/v1/envelopes/{message_id}/steering"))
        .header("x-api-key", intake_key)
        .json(&json!({"steeringId": steering_id, "text": text}))
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|error| anyhow::anyhow!("simulator could not reach the intake door: {error}"))?;
    match response.status() {
        StatusCode::ACCEPTED => {
            tracing::info!(message_id, steering_id, "simulator posted steering");
            Ok(())
        }
        StatusCode::CONFLICT => {
            tracing::warn!(
                message_id,
                steering_id,
                "simulator steer refused: the push already settled"
            );
            Ok(())
        }
        StatusCode::BAD_REQUEST => {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let detail = body["detail"].as_str().unwrap_or("(no detail)");
            anyhow::bail!("intake door rejected the steering body: {detail}")
        }
        StatusCode::UNAUTHORIZED => {
            anyhow::bail!("intake door rejected the api key (401 unauthorized)")
        }
        status => anyhow::bail!("intake door answered the steer unexpectedly ({status})"),
    }
}

struct ExternalTarget {
    intake_url: String,
    intake_key: String,
    reply_secret: String,
}

struct Simulate {
    door_url: String,
    outlet_base: String,
    key: String,
    receiver: Arc<ReceiverState>,
    http: reqwest::Client,
    args: SimulateArgs,
    counter: AtomicU64,
    external: Option<ExternalTarget>,
    memory: Arc<std::sync::Mutex<SessionMemory>>,
    tool_errors: ToolErrorLog,
    launch_inline_compact: Option<bool>,
    inline_compact: Option<bool>,
    tray: crate::simulate_attachments::AttachmentTray,
}
/// What one push came back with: the assistant reply for delivered
/// outcomes (`None` when the push failed), or a door-absorbed duplicate
/// that earns no callback and no reply. Duplicates exit 0 and never fail
/// the session, like the source simulator.
#[derive(Debug)]
enum PushOutcome {
    Replied(Option<String>),
    Duplicate,
}

impl Simulate {
    fn envelope(
        &self,
        message_text: &str,
        attachments: &[crate::envelope::EnvelopeAttachment],
    ) -> anyhow::Result<(Value, String)> {
        let reply_to = self.external.as_ref().map(|external| {
            (
                format!("{}/cb", self.outlet_base),
                external.reply_secret.clone(),
            )
        });
        let mut push_args = self.args.clone();
        push_args.inline_compact = self
            .inline_compact
            .map(|enabled| if enabled { "on" } else { "off" }.to_owned());
        let wire = envelope_for(
            &push_args,
            &self.counter,
            message_text,
            reply_to
                .as_ref()
                .map(|(url, secret)| (url.as_str(), secret.as_str())),
            attachments,
        )?;
        let message_id = wire["messageId"].as_str().unwrap_or_default().to_owned();
        Ok((wire, message_id))
    }

    /// Waits for the push's outcome callback, warning once when the turn
    /// stays pending past `pending_warn_ms`: a retry hint, never an expiry —
    /// the wait still runs to `timeout`, and 0 disables the warn. Only
    /// verified outcomes are stored, so whatever arrives here already
    /// passed the Digest proof.
    async fn wait_for_callback(
        &self,
        message_id: &str,
        timeout: Duration,
        pending_warn_ms: u64,
    ) -> anyhow::Result<Value> {
        let started = tokio::time::Instant::now();
        let deadline = started + timeout;
        let mut warned = false;
        loop {
            {
                let outcomes = self.receiver.outcomes.lock().await;
                if let Some(body) = outcomes.get(message_id) {
                    return Ok(body.clone());
                }
            }
            let now = tokio::time::Instant::now();
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                anyhow::bail!("loopback outlet delivered no callback for {message_id}");
            }
            if !warned && pending_warn_ms > 0 {
                let warn_at = started + Duration::from_millis(pending_warn_ms);
                if now >= warn_at {
                    tracing::warn!(
                        message_id,
                        pending_warn_ms,
                        "turn still pending — a retry hint, never an expiry"
                    );
                    warned = true;
                }
            }
            // Wake at the warn point so a quiet turn still warns on time.
            let slice = if !warned && pending_warn_ms > 0 {
                let warn_in = (started + Duration::from_millis(pending_warn_ms))
                    .saturating_duration_since(now);
                remaining.min(warn_in).max(Duration::from_millis(1))
            } else {
                remaining
            };
            let _ = tokio::time::timeout(slice, self.receiver.arrived.notified()).await;
        }
    }

    /// Delivers one push locally through the real intake door and loopback
    /// inlet, returning the assistant reply on delivery. The reply prints
    /// before the outcome extras, like the source. A door-absorbed
    /// duplicate prints a notice and earns no callback.
    async fn deliver_local(
        &mut self,
        wire: &Value,
        message_id: &str,
    ) -> anyhow::Result<PushOutcome> {
        let response = self
            .http
            .post(format!("{}/v1/envelopes", self.door_url))
            .header("x-api-key", &self.key)
            .json(wire)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        if response.status() != StatusCode::ACCEPTED {
            let status = response.status();
            let detail = response.text().await.unwrap_or_default();
            anyhow::bail!("intake refused the push ({status}): {detail}");
        }
        let body: Value = response.json().await.unwrap_or(Value::Null);
        if body["duplicate"] == Value::Bool(true) {
            println!(
                "(the door absorbed this push as a duplicate — nothing was re-pushed, this turn gets no reply)"
            );
            return Ok(PushOutcome::Duplicate);
        }
        let wait =
            Duration::from_millis(self.args.timeout_ms).saturating_add(Duration::from_secs(30));
        // Only verified outcomes are stored, so whatever arrives here
        // already passed the Digest proof.
        let callback = self
            .wait_for_callback(message_id, wait, self.args.pending_warn_ms)
            .await?;
        // Every settled outcome feeds the session's `/error` ledger, even a
        // delivered one: failed tool reports ride delivered outcomes too.
        self.tool_errors.record_outcome(&callback, message_id);
        let reply = outcome_reply(&callback, message_id)?;
        if let Some(text) = &reply {
            println!("{text}");
        }
        for line in outcome_extras_lines(&callback) {
            println!("{line}");
        }
        Ok(PushOutcome::Replied(reply))
    }

    /// Delivers one push to the external daemon, rehearsing caller steering
    /// mid-generation when the flags ask for it, and returning the assistant
    /// reply on delivery.
    async fn deliver_external(
        &mut self,
        external: &ExternalTarget,
        wire: &Value,
        message_id: &str,
    ) -> anyhow::Result<PushOutcome> {
        if !push_envelope(&self.http, &external.intake_url, &external.intake_key, wire).await? {
            println!(
                "(the door absorbed this push as a duplicate — nothing was re-pushed, this turn gets no reply)"
            );
            return Ok(PushOutcome::Duplicate);
        }
        // The caller-steering rehearsal: the steer lands mid-generation, a
        // fixed delay after the accepted push. Best-effort and detached, so
        // a slow door never holds the outcome wait.
        if let (Some(after_ms), Some(text)) =
            (self.args.steer_after_ms, self.args.steer_text.clone())
        {
            let http = self.http.clone();
            let (intake_url, intake_key) =
                (external.intake_url.clone(), external.intake_key.clone());
            let message_id = message_id.to_owned();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(after_ms)).await;
                if let Err(error) = post_steering(
                    &http,
                    &intake_url,
                    &intake_key,
                    &message_id,
                    ONE_SHOT_STEER_ID,
                    &text,
                )
                .await
                {
                    tracing::warn!(%error, message_id, "steer rehearsal failed — generation continues unsteered");
                }
            });
        }
        let wait =
            Duration::from_millis(self.args.timeout_ms).saturating_add(Duration::from_secs(30));
        // Only verified outcomes are stored, so whatever arrives here
        // already passed the Digest proof.
        let callback = self
            .wait_for_callback(message_id, wait, self.args.pending_warn_ms)
            .await?;
        // Every settled outcome feeds the session's `/error` ledger, even a
        // delivered one: failed tool reports ride delivered outcomes too.
        self.tool_errors.record_outcome(&callback, message_id);
        let reply = outcome_reply(&callback, message_id)?;
        if let Some(text) = &reply {
            println!("{text}");
        }
        for line in outcome_extras_lines(&callback) {
            println!("{line}");
        }
        Ok(PushOutcome::Replied(reply))
    }

    async fn deliver_one(
        &mut self,
        message_text: &str,
        attachments: &[crate::envelope::EnvelopeAttachment],
    ) -> anyhow::Result<(String, PushOutcome)> {
        let (wire, message_id) = self.envelope(message_text, attachments)?;
        match crate::simulate_attachments::check_envelope_fit(&wire) {
            crate::simulate_attachments::EnvelopeFitResult::Oversize { reason, .. } => {
                anyhow::bail!("simulator refused oversize envelope before push: {reason}");
            }
            crate::simulate_attachments::EnvelopeFitResult::Ok {
                envelope_bytes,
                requires_claim_check: true,
            } => {
                tracing::warn!(
                    envelope_bytes,
                    "simulator envelope exceeds 1 MiB SQS inline bound — intake requires S3_CLAIM_CHECK_BUCKET"
                );
            }
            crate::simulate_attachments::EnvelopeFitResult::Ok { .. } => {}
        }
        let outcome = match &self.external {
            Some(external) => {
                let external = ExternalTarget {
                    intake_url: external.intake_url.clone(),
                    intake_key: external.intake_key.clone(),
                    reply_secret: external.reply_secret.clone(),
                };
                self.deliver_external(&external, &wire, &message_id).await
            }
            None => self.deliver_local(&wire, &message_id).await,
        };
        // The one-shot run prints the session id line after a settled push,
        // so a delivery error prints it here before propagating: every
        // disposition names its push, like the source.
        outcome
            .map(|outcome| (message_id.clone(), outcome))
            .inspect_err(|_| {
                println!("{}", session_id_line(&message_id));
            })
    }

    async fn run(mut self) -> anyhow::Result<()> {
        if self.external.is_none()
            && (self.args.steer_after_ms.is_some() || self.args.steer_text.is_some())
        {
            anyhow::bail!(
                "--steer-after-ms/--steer-text rehearse caller steering against a live daemon; set --intake-url/--intake-key (the session steers with /steer)"
            );
        }
        let cli_files = crate::simulate_attachments::parse_cli_attachments(&self.args.files, None)
            .map_err(|reason| anyhow::anyhow!("{reason}"))?;
        if !self.args.interactive {
            if self.args.message.is_none() && cli_files.is_empty() {
                anyhow::bail!("supply --message, --file, or --interactive");
            }
            let composed =
                crate::simulate_attachments::compose_turn(self.args.message.as_deref(), &cli_files);
            let (message_id, outcome) = self
                .deliver_one(&composed.message_text, &composed.attachments)
                .await?;
            println!("{}", session_id_line(&message_id));
            match outcome {
                PushOutcome::Duplicate => return Ok(()),
                PushOutcome::Replied(None) => anyhow::bail!("the push failed"),
                PushOutcome::Replied(Some(_)) => return Ok(()),
            }
        }
        if !cli_files.is_empty() {
            for file in cli_files {
                let staged = crate::simulate_attachments::stage_loaded_attachment(&self.tray, file)
                    .map_err(|reason| anyhow::anyhow!("{reason}"))?;
                self.tray = staged.tray;
            }
        }
        if let Some(message) = self.args.message.clone() {
            let files = std::mem::take(&mut self.tray);
            let composed = crate::simulate_attachments::compose_turn(Some(&message), &files.files);
            match self
                .deliver_one(&composed.message_text, &composed.attachments)
                .await
            {
                Ok((_, PushOutcome::Duplicate)) => {}
                Ok((_, PushOutcome::Replied(None))) => {
                    self.tray =
                        crate::simulate_attachments::restore_attachments(&self.tray, &files.files);
                    anyhow::bail!("the push failed");
                }
                Ok((_, PushOutcome::Replied(Some(reply)))) => {
                    self.memory
                        .lock()
                        .expect("the session memory lock holds")
                        .record(composed.context_text, reply);
                }
                Err(error) => {
                    self.tray =
                        crate::simulate_attachments::restore_attachments(&self.tray, &files.files);
                    return Err(error);
                }
            }
        }
        self.repl().await
    }

    async fn repl(&mut self) -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let stdin = tokio::io::stdin();
        let mut lines = BufReader::new(stdin).lines();
        let mut delivered_all = true;
        let mut last_message_id: Option<String> = None;
        while let Some(line) = lines.next_line().await? {
            let line = line.trim().to_owned();
            if line.is_empty() {
                continue;
            }
            match parse_session_line(&line) {
                SessionLine::Exit => break,
                SessionLine::Help => println!("{SESSION_HELP}"),
                SessionLine::Reset => {
                    self.memory
                        .lock()
                        .expect("the session memory lock holds")
                        .clear();
                    self.tool_errors.clear();
                    last_message_id = None;
                    println!("session reset — memory forgotten");
                }
                SessionLine::Context => {
                    println!(
                        "memory: {}",
                        self.memory
                            .lock()
                            .expect("the session memory lock holds")
                            .summary()
                    );
                }
                SessionLine::Compact(mode) => match mode {
                    CompactCommandMode::Toggle => {
                        self.inline_compact = Some(!self.inline_compact.unwrap_or(false));
                        println!("{}", inline_compact_notice(self.inline_compact));
                    }
                    CompactCommandMode::Set(enabled) => {
                        self.inline_compact = Some(enabled);
                        println!("{}", inline_compact_notice(self.inline_compact));
                    }
                    CompactCommandMode::Default => {
                        self.inline_compact = self.launch_inline_compact;
                        println!("{}", inline_compact_notice(self.inline_compact));
                    }
                    CompactCommandMode::Invalid(raw) => {
                        println!("usage: /compact [on|off|default] — got {raw:?}");
                    }
                },
                SessionLine::Error(mode) => {
                    println!(
                        "{}",
                        format_tool_call_errors(self.tool_errors.entries(), &mode)
                    );
                }
                SessionLine::Usage(hint) => println!("{hint}"),
                SessionLine::Tasks => {
                    if let Some(external) = &self.external {
                        match list_tasks(&self.http, external, &self.args.agent_id).await {
                            Ok(tasks) => println!("{tasks}"),
                            Err(error) => eprintln!("simulate: {error}"),
                        }
                    } else {
                        println!("tasks need the external daemon (--intake-url)");
                    }
                }
                SessionLine::Steer(text) => {
                    if let Some(external) = &self.external {
                        match &last_message_id {
                            Some(message_id) => {
                                if let Err(error) = post_steering(
                                    &self.http,
                                    &external.intake_url,
                                    &external.intake_key,
                                    message_id,
                                    &format!("session-{}", next_message_id(&self.counter)),
                                    &text,
                                )
                                .await
                                {
                                    eprintln!("simulate: steer failed: {error}");
                                }
                            }
                            None => println!("nothing to steer yet — send a push first"),
                        }
                    } else {
                        println!("steering needs the external daemon (--intake-url)");
                    }
                }
                SessionLine::File(command) => match command {
                    crate::simulate_attachments::FileCommand::Send(text) => {
                        if self.tray.files.is_empty() {
                            println!("No files staged. Use /file <path> to stage a file first.");
                            continue;
                        }
                        let files = std::mem::take(&mut self.tray);
                        let composed = crate::simulate_attachments::compose_turn(
                            text.as_deref(),
                            &files.files,
                        );
                        match self
                            .deliver_one(&composed.message_text, &composed.attachments)
                            .await
                        {
                            Ok((_, PushOutcome::Duplicate)) => {}
                            Ok((_, PushOutcome::Replied(reply))) => {
                                last_message_id = self.last_message_id().await;
                                match reply {
                                    Some(reply) => {
                                        self.memory
                                            .lock()
                                            .expect("the session memory lock holds")
                                            .record(composed.context_text, reply);
                                    }
                                    None => {
                                        self.tray =
                                            crate::simulate_attachments::restore_attachments(
                                                &self.tray,
                                                &files.files,
                                            );
                                        delivered_all = false;
                                    }
                                }
                            }
                            Err(error) => {
                                self.tray = crate::simulate_attachments::restore_attachments(
                                    &self.tray,
                                    &files.files,
                                );
                                eprintln!("simulate: {error}");
                                delivered_all = false;
                            }
                        }
                    }
                    other => {
                        let result = crate::simulate_attachments::execute_file_tray_command(
                            &self.tray, &other,
                        );
                        self.tray = result.tray;
                        if !result.notice.is_empty() {
                            println!("{}", result.notice);
                        }
                    }
                },
                SessionLine::Message(text) => {
                    // The steer target always names the latest push, even a
                    // failed one: the receiver marks every verified outcome.
                    // Duplicates earn no callback and fail nothing: the
                    // session continues, like the source.
                    let files = std::mem::take(&mut self.tray);
                    let composed =
                        crate::simulate_attachments::compose_turn(Some(&text), &files.files);
                    match self
                        .deliver_one(&composed.message_text, &composed.attachments)
                        .await
                    {
                        Ok((_, PushOutcome::Duplicate)) => {}
                        Ok((_, PushOutcome::Replied(reply))) => {
                            last_message_id = self.last_message_id().await;
                            match reply {
                                Some(reply) => {
                                    self.memory
                                        .lock()
                                        .expect("the session memory lock holds")
                                        .record(composed.context_text, reply);
                                }
                                None => {
                                    self.tray = crate::simulate_attachments::restore_attachments(
                                        &self.tray,
                                        &files.files,
                                    );
                                    delivered_all = false;
                                }
                            }
                        }
                        Err(error) => {
                            self.tray = crate::simulate_attachments::restore_attachments(
                                &self.tray,
                                &files.files,
                            );
                            return Err(error);
                        }
                    }
                }
            }
        }
        if !delivered_all {
            anyhow::bail!("one or more pushes failed");
        }
        Ok(())
    }

    /// The most recent push's message id, when the session pushed before.
    /// Only verified outcomes mark a push: working-line plan events share
    /// the route but never mark one, and unverified posts never land.
    async fn last_message_id(&self) -> Option<String> {
        self.receiver.last_outcome.lock().await.clone()
    }
}

/// The delivered outcome's display extras, in source order: usage,
/// generation id, tool turns, per-tool rows, served prompt, effective
/// bounds, steering. Pure over the callback body; missing fields skip.
/// Tool rows stay bare (`tool {name} — ok|error`): per-call provider/via
/// never reaches the loop's [`ToolCallReport`], so full rows would need
/// a loop behavior change — the reported unit-2 gap.
pub fn outcome_extras_lines(body: &Value) -> Vec<String> {
    let mut lines = Vec::new();
    if let Some(usage) = body.get("usage")
        && let Some(line) = usage_line(usage)
    {
        lines.push(line);
    }
    if let Some(id) = body.get("generationId").and_then(Value::as_str) {
        lines.push(format!("(generation: {id})"));
    }
    if let Some(turns) = body.get("toolTurns").and_then(Value::as_u64) {
        match body
            .get("generation")
            .and_then(|bounds| bounds.get("maxTurn"))
            .and_then(Value::as_u64)
        {
            Some(suggested) => lines.push(format!("(turns: {turns} of suggested {suggested})")),
            None => lines.push(format!("(turns: {turns})")),
        }
    }
    if let Some(tools) = body.get("tools").and_then(Value::as_array) {
        if tools.is_empty() {
            lines.push("(tools: )".into());
        }
        for tool in tools {
            let name = tool.get("name").and_then(Value::as_str).unwrap_or("?");
            let mark = match tool.get("ok") {
                Some(Value::Bool(true)) => "ok",
                _ => "error",
            };
            lines.push(format!("tool {name} — {mark}"));
        }
    }
    if let Some(prompt) = body.get("prompt") {
        let name = prompt.get("name").and_then(Value::as_str).unwrap_or("?");
        let version = prompt
            .get("version")
            .map(|raw| {
                raw.as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| raw.to_string())
            })
            .unwrap_or_else(|| "?".into());
        lines.push(format!("(prompt: {name} @ v{version})"));
    }
    if let Some(bounds) = body.get("generation")
        && let Some(line) = bounds_line(bounds)
    {
        lines.push(line);
    }
    if let Some(steering) = body.get("steering") {
        let applied: Vec<&str> = steering
            .get("applied")
            .and_then(Value::as_array)
            .map(|ids| ids.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        lines.push(format!("steering applied: {}", applied.join(", ")));
    }
    lines
}

/// The settled usage total as one line: tokens in/out/total, the estimated
/// or exact cost when the provider reported one, and cached input tokens
/// with their share when reported.
fn usage_line(usage: &Value) -> Option<String> {
    let input = usage.get("inputTokens")?.as_i64()?;
    let output = usage.get("outputTokens")?.as_i64()?;
    let total = usage.get("totalTokens")?.as_i64()?;
    let mut line = format!("(usage: {input} input, {output} output, {total} total tokens");
    if let Some(cost) = usage.get("costUsd").and_then(Value::as_f64) {
        let estimated = usage
            .get("costEstimated")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        line.push_str(&format!(", {}{cost}", if estimated { "~$" } else { "$" }));
    }
    if let Some(cached) = usage.get("cachedInputTokens").and_then(Value::as_i64) {
        line.push_str(&format!(
            ", {cached} cached{}",
            cached_share(usage, input, cached)
        ));
    }
    line.push(')');
    Some(line)
}

/// The cached input tokens' share of all input, as the source renders it:
/// whole percents bare, fractions to one decimal.
fn cached_share(usage: &Value, input: i64, cached: i64) -> String {
    if usage.get("cachedInputTokens").is_none() || input <= 0 {
        return String::new();
    }
    let rounded = (cached as f64 / input as f64 * 1000.0).round() / 10.0;
    if rounded.fract() == 0.0 {
        format!(" ({}%)", rounded as i64)
    } else {
        format!(" ({rounded:.1}%)")
    }
}

/// The effective generation bounds as one line: total/idle always ride the
/// delivered outcome together, with the asked turn caps when set.
fn bounds_line(bounds: &Value) -> Option<String> {
    let total = bounds.get("totalMs")?.as_u64()?;
    let idle = bounds.get("idleMs")?.as_u64()?;
    let mut line = format!("(generation bounds: total {total}ms / idle {idle}ms");
    if let Some(max_turn) = bounds.get("maxTurn").and_then(Value::as_u64) {
        line.push_str(&format!(" / maxTurn {max_turn}"));
    }
    if let Some(limit) = bounds.get("recursionLimit").and_then(Value::as_u64) {
        line.push_str(&format!(" / recursionLimit {limit}"));
    }
    line.push(')');
    Some(line)
}

/// The delivered outcome's assistant reply, or `None` when the push failed
/// (the error already went to stderr). Anything but `delivered` counts as
/// failed for the exit status.
fn outcome_reply(body: &Value, message_id: &str) -> anyhow::Result<Option<String>> {
    let outcome = body["outcome"].as_str().unwrap_or_default();
    if outcome == "delivered" {
        Ok(Some(
            body["replyText"].as_str().unwrap_or_default().to_owned(),
        ))
    } else {
        let error = body["error"].as_str().unwrap_or("generation failed");
        eprintln!("simulate: {message_id} failed: {error}");
        Ok(None)
    }
}

/// Lists the agent's live tasks through the external daemon's door.
async fn list_tasks(
    http: &reqwest::Client,
    external: &ExternalTarget,
    agent_id: &str,
) -> anyhow::Result<String> {
    let response = http
        .get(format!("{}/v1/tasks/{agent_id}", external.intake_url))
        .header("x-api-key", &external.intake_key)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|error| anyhow::anyhow!("simulator could not reach the intake door: {error}"))?;
    if response.status() != StatusCode::OK {
        anyhow::bail!(
            "intake door answered the task list unexpectedly ({})",
            response.status()
        );
    }
    Ok(response.text().await.unwrap_or_default())
}

fn validate_steer_flags(args: &SimulateArgs) -> anyhow::Result<()> {
    match (&args.steer_after_ms, &args.steer_text) {
        (None, None) => Ok(()),
        (Some(_), None) => {
            anyhow::bail!("--steer-after-ms requires --steer-text (the pair steers together)")
        }
        (None, Some(_)) => {
            anyhow::bail!("--steer-text requires --steer-after-ms (the pair steers together)")
        }
        (Some(_), Some(text)) => {
            if text.trim().is_empty() {
                anyhow::bail!("--steer-text must not be empty");
            }
            if args.message.is_none() || args.interactive {
                anyhow::bail!(
                    "--steer-after-ms/--steer-text require --message without --interactive (the one-shot steer — the session steers with /steer)"
                );
            }
            Ok(())
        }
    }
}

/// Backstops the clap boundary for directly constructed args: a set
/// temperature stays finite within 0-2 and a set output token ceiling
/// stays >= 1. Unset asks skip validation; the daemon default applies.
fn validate_generation_flags(args: &SimulateArgs) -> anyhow::Result<()> {
    if let Some(temperature) = args.temperature
        && (!temperature.is_finite() || !(0.0..=2.0).contains(&temperature))
    {
        anyhow::bail!("--temperature must be finite within 0-2, not {temperature}");
    }
    if let Some(tokens) = args.max_output_tokens
        && tokens < 1
    {
        anyhow::bail!("--max-output-tokens must be >= 1");
    }
    Ok(())
}

/// Validates `--inference-json` up front with the envelope's own policy
/// rules, and refuses a non-default `--model` alongside it: the policy
/// replaces the model route, so carrying both is ambiguous. The default is
/// the env-or-crate value clap itself falls back to.
fn validate_inference_flags(args: &SimulateArgs) -> anyhow::Result<()> {
    if let Some(raw) = &args.inference_json {
        let value: Value = serde_json::from_str(raw)
            .map_err(|error| anyhow::anyhow!("--inference-json is not valid JSON: {error}"))?;
        crate::envelope::parse_inference_policy(&value).map_err(|detail| {
            anyhow::anyhow!("--inference-json is not an inference policy: {detail}")
        })?;
        let resolved_default = std::env::var("OPENROUTER_MODEL")
            .unwrap_or_else(|_| crate::config::DEFAULT_OPENROUTER_MODEL.into());
        if args.model != resolved_default {
            anyhow::bail!(
                "--inference-json replaces the model route; drop --model or pass the default ({resolved_default:?})"
            );
        }
    }
    Ok(())
}

/// One-shot or interactive runs through the real intake with a loopback
/// outlet. Backend-free without `--intake-url`; against a live daemon with
/// it, serving the loopback outlet on `--port`.
pub async fn run(args: SimulateArgs) -> anyhow::Result<()> {
    crate::daemon::init_tracing();
    validate_steer_flags(&args)?;
    validate_generation_flags(&args)?;
    validate_inference_flags(&args)?;
    match args.report_plan.trim() {
        "on" | "off" => {}
        other => anyhow::bail!("--report-plan must be `on` or `off`, not {other:?}"),
    }
    if args.prompt_label.is_some() && args.prompt_name.is_none() {
        anyhow::bail!("--prompt-label requires --prompt-name");
    }
    let external = match (&args.intake_url, &args.intake_key) {
        (Some(url), Some(key)) => Some(ExternalTarget {
            intake_url: url.clone(),
            intake_key: key.clone(),
            reply_secret: uuid::Uuid::new_v4().simple().to_string(),
        }),
        (Some(_), None) => {
            anyhow::bail!("--intake-url requires --intake-key (SIMULATOR_INTAKE_KEY)")
        }
        (None, Some(_)) => {
            anyhow::bail!("--intake-key requires --intake-url")
        }
        (None, None) => None,
    };
    let api_key = args
        .api_key
        .clone()
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!("OPENROUTER_API_KEY is required by the inference policy (or --api-key)")
        })?;
    let mut openrouter = OpenRouterConfig::new(api_key.clone());
    if let Some(base_url) = &args.base_url {
        openrouter = openrouter.with_base_url(base_url.clone());
    }
    let generator = Generator::openrouter(openrouter);
    // The hermetic billed-step ledger: the loopback responder records every
    // executed leg on it, and the inlet merges the settled total into the
    // delivered outcome — the same presence rule as the drain, backend-free.
    let usage = UsageLedger::memory();
    let launch_inline_compact = parse_inline_compact_flag(args.inline_compact.as_deref())?;
    let responder = GenerationResponder::new(
        generator,
        GenerationConfig {
            // Unset asks fall back to the daemon defaults (low, 4096, 0.9),
            // matching what the wire omits.
            effort_default: args.effort.unwrap_or(Effort::Low),
            effort_max: Effort::Max,
            max_output_tokens: args.max_output_tokens.unwrap_or(4096),
            temperature: args.temperature.unwrap_or(0.9),
            timeout_ms: args.timeout_ms,
            idle_timeout_ms: args.idle_ms,
            total_ceiling_ms: args.timeout_ms.saturating_add(30_000),
            recursion_limit: Some(17),
            compaction_enabled: false,
            compaction_token_threshold: crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
            compaction_keep_messages: crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
            compaction_summary_target_tokens:
                crate::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
            compaction_timeout_ms: crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
            compaction_inference_routing: None,
            has_openrouter_key: true,
            has_isoquant_key: true,
        },
    )
    .with_usage(usage.clone());

    let receiver_secret = external
        .as_ref()
        .map(|target| target.reply_secret.clone())
        .unwrap_or_else(|| SIMULATE_CALLBACK_SECRET.to_owned());
    let receiver = Arc::new(ReceiverState {
        secret: receiver_secret,
        outcomes: Mutex::new(HashMap::new()),
        last_outcome: Mutex::new(None),
        arrived: Notify::new(),
    });
    let outlet_port = if external.is_some() { args.port } else { 0 };
    let outlet_listener = TcpListener::bind(format!("127.0.0.1:{outlet_port}")).await?;
    let outlet_base = format!("http://{}", outlet_listener.local_addr()?);
    let outlet_app = axum::Router::new()
        .merge(crate::postprocess::LoopbackSink::new(SIMULATE_SINK_SECRET).router())
        .fallback(record)
        .with_state(Arc::clone(&receiver));
    let outlet_task = tokio::spawn(async move { axum::serve(outlet_listener, outlet_app).await });

    let default_route = vec![InferenceRoute::openrouter(args.model.clone())];
    let memory = Arc::new(std::sync::Mutex::new(SessionMemory::default()));
    let loopback_outlet = Outlet::new(OutletConfig {
        callback_url: format!("{outlet_base}/cb"),
        callback_secret: SIMULATE_CALLBACK_SECRET.to_owned(),
        attempts: 3,
        attempt_timeout: Duration::from_secs(10),
        backoff_base: Duration::from_millis(200),
        report_plan_enabled: true,
    });
    // Working-line plan events ride the loopback outlet while a push
    // generates: the knob stays on here and the envelope's `reportPlan:
    // false` still opts a push out. Without a tasks seam no local round
    // sources a line, so this only fires through the daemon's reply-to in
    // external-daemon mode — wired identically either way.
    let responder = responder.with_plans(loopback_outlet.clone(), true);
    let inlet = LoopbackInlet {
        responder,
        outlet: loopback_outlet,
        default_route: default_route.clone(),
        usage,
    }
    .with_memory(Arc::clone(&memory));
    let door = Door::new(
        IntakeConfig {
            port: 0,
            keys: vec![IntakeKey {
                name: SIMULATE_KEY_NAME.into(),
                key: SIMULATE_KEY.into(),
                actor: true,
            }],
            body_warn_bytes: 1_048_576,
            seen_ttl_seconds: 3600,
            max_backlog: 16,
        },
        InferenceConfig {
            openrouter_api_key: Some(api_key),
            openrouter_base_url: args.base_url.clone(),
            isoquant_api_key: None,
            isoquant_base_url: crate::config::DEFAULT_ISOQUANT_BASE_URL.to_owned(),
            isoquant_pricing: crate::config::default_isoquant_pricing(),
            default_route,
            effort_default: args.effort.unwrap_or(Effort::Low),
            effort_max: Effort::Max,
            max_output_tokens: args.max_output_tokens.unwrap_or(4096),
            temperature: args.temperature.unwrap_or(0.9),
            timeout_ms: args.timeout_ms,
            idle_timeout_ms: args.idle_ms,
            recursion_limit: Some(17),
            inline_compact_enabled: false,
            inline_compact_token_threshold:
                crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
            inline_compact_keep_messages: crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
            inline_compact_summary_target_tokens:
                crate::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
            inline_compact_timeout_ms: crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
            inline_compact_inference_routing: None,
        },
        inlet,
    );
    let door_listener = TcpListener::bind("127.0.0.1:0").await?;
    let door_url = format!("http://{}", door_listener.local_addr()?);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let serve_task = tokio::spawn(serve(door_listener, door, async move {
        let _ = shutdown_rx.await;
    }));
    let http = reqwest::Client::new();
    let outcome = Simulate {
        door_url,
        outlet_base,
        key: SIMULATE_KEY.to_owned(),
        receiver,
        http,
        args,
        counter: AtomicU64::new(0),
        external,
        memory,
        tool_errors: ToolErrorLog::default(),
        launch_inline_compact,
        inline_compact: launch_inline_compact,
        tray: crate::simulate_attachments::AttachmentTray::default(),
    }
    .run()
    .await;

    let _ = shutdown_tx.send(());
    serve_task.abort();
    outlet_task.abort();
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_lines_parse_commands_and_messages() {
        assert_eq!(
            parse_session_line("hello there"),
            SessionLine::Message("hello there".into())
        );
        assert_eq!(
            parse_session_line("/steer focus on latency"),
            SessionLine::Steer("focus on latency".into())
        );
        assert!(matches!(
            parse_session_line("/steer"),
            SessionLine::Usage(_)
        ));
        assert_eq!(parse_session_line("/tasks"), SessionLine::Tasks);
        assert_eq!(parse_session_line("/context"), SessionLine::Context);
        assert_eq!(parse_session_line("/help"), SessionLine::Help);
        assert_eq!(parse_session_line("/reset"), SessionLine::Reset);
        assert_eq!(parse_session_line("/quit"), SessionLine::Exit);
        assert_eq!(parse_session_line("/exit"), SessionLine::Exit);
        assert!(matches!(
            parse_session_line("/bogus"),
            SessionLine::Usage(_)
        ));
    }
    #[test]
    fn outcome_reply_splits_delivery_from_failure() {
        let delivered = serde_json::json!({
            "outcome": "delivered",
            "replyText": "hi",
        });
        assert_eq!(
            outcome_reply(&delivered, "m-1").expect("delivered parses"),
            Some("hi".into()),
            "delivery carries the reply the one-shot prints"
        );
        let failed = serde_json::json!({
            "outcome": "failed-deterministic",
            "error": "boom",
        });
        assert_eq!(
            outcome_reply(&failed, "m-2").expect("failure parses"),
            None,
            "failure carries no reply: the one-shot bails, exit nonzero"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn run_rejects_bad_flags_before_any_network() {
        // Every rejection below lands before the door binds or any key
        // resolves: each is an Err `run` hands to main for a nonzero exit.
        let mut args = pending_sim().args;
        args.report_plan = "maybe".into();
        assert!(super::run(args).await.is_err());
        let mut args = pending_sim().args;
        args.prompt_label = Some("production".into());
        assert!(super::run(args).await.is_err());
        let args = pending_sim().args;
        assert!(super::run(args).await.is_err());
    }
    #[test]
    fn the_second_session_line_reuses_first_turn_context() {
        let mut memory = SessionMemory::default();
        assert!(memory.is_empty());
        memory.record("first question".into(), "first answer".into());
        memory.record("follow-up".into(), "second answer".into());
        assert_eq!(memory.len(), 2);
        // The injection payload carries every prior turn, oldest first, so
        // the responder reuses the first turn when answering the second.
        assert_eq!(
            memory.exchanges(),
            vec![
                ("user".to_owned(), "first question".to_owned()),
                ("assistant".to_owned(), "first answer".to_owned()),
                ("user".to_owned(), "follow-up".to_owned()),
                ("assistant".to_owned(), "second answer".to_owned()),
            ]
        );
        assert!(memory.summary().contains("2 turn(s)"));
        memory.clear();
        assert!(memory.is_empty());
    }

    #[test]
    fn steer_flags_require_a_one_shot_pair() {
        let mut args = SimulateArgs {
            message: Some("hi".into()),
            interactive: false,
            agent_id: "a".into(),
            interface_id: "web".into(),
            agent_name: None,
            model: "m".into(),
            effort: Some(Effort::High),
            temperature: Some(0.9),
            max_output_tokens: Some(3500),
            api_key: None,
            base_url: None,
            timeout_ms: 1000,
            idle_ms: 500,
            search_json: None,
            fetch_json: None,
            fetch_off: false,
            dynamic_prompt: None,
            system_message: None,
            inference_json: None,
            mcp_json: None,
            actor_json: None,
            prompt_name: None,
            prompt_label: None,
            ambient_json: None,
            generation_json: None,
            report_plan: "on".into(),
            inline_compact: None,
            files: Vec::new(),
            steer_after_ms: Some(100),
            steer_text: Some("focus".into()),
            intake_url: None,
            intake_key: None,
            port: DEFAULT_OUTLET_PORT,
            pending_warn_ms: 60_000,
        };
        assert!(validate_steer_flags(&args).is_ok());
        args.interactive = true;
        assert!(validate_steer_flags(&args).is_err());
        args.interactive = false;
        args.steer_text = None;
        assert!(validate_steer_flags(&args).is_err());
    }

    #[test]
    fn generation_flags_reject_out_of_range_direct_values() {
        let mut args = pending_sim().args;
        assert!(validate_generation_flags(&args).is_ok());
        args.temperature = Some(2.5);
        assert!(validate_generation_flags(&args).is_err());
        args.temperature = Some(f64::NAN);
        assert!(validate_generation_flags(&args).is_err());
        args.temperature = Some(0.9);
        args.max_output_tokens = Some(0);
        assert!(validate_generation_flags(&args).is_err());
    }

    #[test]
    fn pending_warn_defaults_to_sixty_seconds() {
        use crate::cli::{Cli, Command};
        use clap::Parser as _;

        let cli = Cli::try_parse_from(["tessera", "simulate", "--message", "hi"])
            .expect("simulate parses");
        let Command::Simulate(args) = cli.command else {
            panic!("not simulate");
        };
        assert_eq!(args.pending_warn_ms, 60_000);
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn pending_sim() -> Simulate {
        Simulate {
            door_url: "http://127.0.0.1:1".into(),
            outlet_base: "http://127.0.0.1:1".into(),
            key: "k".into(),
            receiver: Arc::new(ReceiverState {
                secret: "s".into(),
                outcomes: Mutex::new(HashMap::new()),
                last_outcome: Mutex::new(None),
                arrived: Notify::new(),
            }),
            http: reqwest::Client::new(),
            args: SimulateArgs {
                message: None,
                interactive: true,
                agent_id: "a".into(),
                interface_id: "web".into(),
                agent_name: None,
                model: "m".into(),
                effort: Some(Effort::High),
                temperature: Some(0.9),
                max_output_tokens: Some(3500),
                api_key: None,
                base_url: None,
                timeout_ms: 1000,
                idle_ms: 500,
                search_json: None,
                fetch_json: None,
                fetch_off: false,
                dynamic_prompt: None,
                system_message: None,
                inference_json: None,
                mcp_json: None,
                actor_json: None,
                prompt_name: None,
                prompt_label: None,
                ambient_json: None,
                generation_json: None,
                report_plan: "on".into(),
                inline_compact: None,
                files: Vec::new(),
                steer_after_ms: None,
                steer_text: None,
                intake_url: None,
                intake_key: None,
                port: DEFAULT_OUTLET_PORT,
                pending_warn_ms: 60_000,
            },
            counter: AtomicU64::new(0),
            external: None,
            memory: Arc::new(std::sync::Mutex::new(SessionMemory::default())),
            tool_errors: ToolErrorLog::default(),
            launch_inline_compact: None,
            inline_compact: None,
            tray: crate::simulate_attachments::AttachmentTray::default(),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_still_pending_turn_warns_once_then_times_out() {
        let captured = Captured::default();
        let sink = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || sink.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let sim = pending_sim();
        let Err(error) = sim
            .wait_for_callback("m-missing", Duration::from_millis(350), 100)
            .await
        else {
            panic!("no callback ever arrives");
        };
        assert!(
            error.to_string().contains("delivered no callback"),
            "{error}"
        );
        let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert_eq!(
            log.matches("turn still pending").count(),
            1,
            "exactly one warn per still-pending turn, got:\n{log}"
        );
        assert!(log.contains("m-missing"), "{log}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_warn_budget_stays_silent() {
        let captured = Captured::default();
        let sink = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || sink.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let sim = pending_sim();
        let Err(_) = sim
            .wait_for_callback("m-missing", Duration::from_millis(150), 0)
            .await
        else {
            panic!("no callback ever arrives");
        };
        let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert!(
            !log.contains("turn still pending"),
            "0 disables the warn, got:\n{log}"
        );
    }
    #[test]
    fn outcome_extras_lines_renders_source_exact_strings() {
        let body = serde_json::json!({
            "v": 1, "agentId": "a", "interfaceId": "web", "messageId": "m-1",
            "outcome": "delivered", "replyText": "hi",
            "usage": {"inputTokens": 42, "outputTokens": 7, "totalTokens": 49,
                      "costUsd": 0.000123, "cachedInputTokens": 17},
            "generationId": "gen-mock-1",
            "toolTurns": 1,
            "prompt": {"name": "tessera-core", "version": 3},
            "generation": {"totalMs": 115000, "idleMs": 35000, "maxTurn": 6,
                          "recursionLimit": 17},
            "steering": {"applied": ["steer-1", "steer-2"]},
            "tools": [{"name": "web_search", "ok": false},
                      {"name": "register_task", "ok": true}],
        });
        assert_eq!(
            outcome_extras_lines(&body),
            vec![
                "(usage: 42 input, 7 output, 49 total tokens, $0.000123, 17 cached (40.5%))",
                "(generation: gen-mock-1)",
                "(turns: 1 of suggested 6)",
                "tool web_search — error",
                "tool register_task — ok",
                "(prompt: tessera-core @ v3)",
                "(generation bounds: total 115000ms / idle 35000ms / maxTurn 6 / recursionLimit 17)",
                "steering applied: steer-1, steer-2",
            ]
        );
    }

    #[test]
    fn outcome_extras_lines_skips_missing_fields() {
        let failed = serde_json::json!({
            "v": 1, "agentId": "a", "interfaceId": "web", "messageId": "m-2",
            "outcome": "failed-deterministic", "error": "boom",
        });
        let plain_turns = serde_json::json!({
            "v": 1, "agentId": "a", "interfaceId": "web", "messageId": "m-4",
            "outcome": "delivered", "replyText": "hi", "toolTurns": 2,
            "usage": {"inputTokens": 1, "outputTokens": 2, "totalTokens": 3,
                      "costUsd": 0.5, "costEstimated": true},
        });
        assert!(
            outcome_extras_lines(&failed).is_empty(),
            "a failed outcome carries no report fields"
        );
        assert_eq!(
            outcome_extras_lines(&plain_turns),
            vec![
                "(usage: 1 input, 2 output, 3 total tokens, ~$0.5)",
                "(turns: 2)",
            ]
        );
        let bare = serde_json::json!({
            "v": 1, "agentId": "a", "interfaceId": "web", "messageId": "m-3",
            "outcome": "delivered", "replyText": "hi",
            "usage": {"inputTokens": 1, "outputTokens": 2, "totalTokens": 3},
            "steering": {},
            "tools": [],
        });
        assert_eq!(
            outcome_extras_lines(&bare),
            vec![
                "(usage: 1 input, 2 output, 3 total tokens)",
                "(tools: )",
                "steering applied: ",
            ]
        );
    }

    #[test]
    fn pushed_envelopes_carry_no_context() {
        let sim = pending_sim();
        let wire =
            envelope_for(&sim.args, &sim.counter, "hello", None, &[]).expect("the envelope builds");
        assert!(
            wire.get("context").is_none(),
            "memory bypasses the door — no context rides the wire: {wire}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn loopback_outcome_merges_the_ledger_total_first() {
        use crate::usage::{UsageFrame, UsageLedger};

        let ledger = UsageLedger::memory();
        ledger
            .record_step(
                "m-ledger",
                Some(UsageFrame {
                    input_tokens: 42,
                    output_tokens: 7,
                    total_tokens: 49,
                    cost_usd: Some(0.5),
                    cached_input_tokens: None,
                    cost_estimated: false,
                }),
            )
            .await;
        let inlet = LoopbackInlet {
            responder: GenerationResponder::new(
                crate::generation::Generator::openrouter(crate::generation::OpenRouterConfig::new(
                    "sk-or-test",
                )),
                crate::generation::GenerationConfig {
                    effort_default: Effort::High,
                    effort_max: Effort::Max,
                    max_output_tokens: 3500,
                    temperature: 0.9,
                    timeout_ms: 1000,
                    idle_timeout_ms: 500,
                    total_ceiling_ms: 31_000,
                    recursion_limit: Some(17),
                    compaction_enabled: false,
                    compaction_token_threshold:
                        crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        crate::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_inference_routing: None,
                    has_openrouter_key: true,
                    has_isoquant_key: true,
                },
            ),
            outlet: Outlet::new(OutletConfig {
                callback_url: "http://127.0.0.1:1/cb".into(),
                callback_secret: "secret-0123456789".into(),
                attempts: 1,
                attempt_timeout: Duration::from_millis(100),
                backoff_base: Duration::from_millis(1),
                report_plan_enabled: true,
            }),
            default_route: vec![],
            usage: ledger,
        };
        let envelope = crate::envelope::validate_envelope(
            &serde_json::json!({
                "v": 1, "agentId": "a", "interfaceId": "web",
                "messageText": "hi", "messageId": "m-ledger",
                "triage": {"confidence": 1, "gate": 0.5, "questions": []},
                "queuedAt": "2026-11-20T00:00:00.000Z",
            }),
            &[],
        )
        .expect("the envelope validates");
        let body = inlet
            .delivered_body(&envelope, crate::drain::Reply::text("hello"))
            .await;
        let keys: Vec<&str> = body.extra.keys().map(String::as_str).collect();
        assert_eq!(
            body.extra.get("usage"),
            Some(&serde_json::json!({"inputTokens": 42, "outputTokens": 7,
                "totalTokens": 49, "costUsd": 0.5})),
            "the ledger total merges into the outcome: {keys:?}"
        );
        assert_eq!(
            keys.first(),
            Some(&"usage"),
            "usage rides first, right after replyText: {keys:?}"
        );
    }
    #[test]
    fn plan_lines_validate_before_display() {
        let valid = serde_json::json!({
            "v": 1, "event": "working-lines", "ephemeral": true,
            "agentId": "a", "interfaceId": "web", "messageId": "m-plan",
            "attemptId": "att-1", "iteration": 1, "nextIteration": 2,
            "emittedAt": "2026-11-20T00:00:00.000Z",
            "text": "triaging the inbox now", "sources": ["report_plan"],
        });
        let (id, text) = plan_display(&valid).expect("a valid line displays");
        assert_eq!(id, "m-plan");
        assert_eq!(text, "triaging the inbox now");
        // Outcome bodies are not plan lines.
        let outcome = serde_json::json!({
            "v": 1, "agentId": "a", "interfaceId": "web", "messageId": "m-plan",
            "outcome": "delivered", "replyText": "done",
        });
        assert!(plan_display(&outcome).is_none());
        // Over-long lines and sourceless events never display.
        let mut wordy = valid.clone();
        wordy["text"] = serde_json::json!(
            "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen"
        );
        assert!(plan_display(&wordy).is_none());
        let mut sourceless = valid.clone();
        sourceless["sources"] = serde_json::json!([]);
        assert!(plan_display(&sourceless).is_none());
    }

    /// Posts a raw body through the loopback receiver with a valid Digest
    /// proof, like the outlet does. Returns the HTTP status the receiver
    /// answered with.
    async fn post_recorded(sim: &Simulate, raw: Vec<u8>) -> StatusCode {
        use axum::extract::State;
        use axum::response::IntoResponse as _;
        let proof =
            crate::digest_proof::build_digest_proof("s", &raw, crate::digest_proof::now_seconds());
        let mut headers = HeaderMap::new();
        headers.insert(TIMESTAMP_HEADER, proof.timestamp.parse().unwrap());
        headers.insert(DIGEST_HEADER, proof.digest.parse().unwrap());
        record(State(Arc::clone(&sim.receiver)), headers, Bytes::from(raw))
            .await
            .into_response()
            .status()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn wait_for_callback_skips_working_line_bodies() {
        let sim = pending_sim();
        // A working-line plan event lands first on the shared outcome route,
        // then the outcome it precedes. The line prints but is never stored.
        let status = post_recorded(
            &sim,
            serde_json::to_vec(&serde_json::json!({
                "v": 1, "event": "working-lines", "ephemeral": true,
                "agentId": "a", "interfaceId": "web", "messageId": "m-plan",
                "attemptId": "att-1", "iteration": 1, "nextIteration": 2,
                "emittedAt": "2026-11-20T00:00:00.000Z",
                "text": "triaging the inbox now", "sources": ["report_plan"],
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(sim.receiver.outcomes.lock().await.is_empty());
        let status = post_recorded(
            &sim,
            serde_json::to_vec(&serde_json::json!({
                "v": 1, "agentId": "a", "interfaceId": "web",
                "messageId": "m-plan",
                "outcome": "delivered", "replyText": "done",
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let got = sim
            .wait_for_callback("m-plan", Duration::from_secs(5), 0)
            .await
            .expect("the outcome follows the line");
        assert_eq!(got["outcome"], serde_json::json!("delivered"));
        assert_eq!(got["replyText"], serde_json::json!("done"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unverified_outcomes_never_land() {
        use axum::extract::State;
        use axum::response::IntoResponse as _;
        let sim = pending_sim();
        // No Digest headers at all: the receiver 403s without storing,
        // marking, or waking anyone.
        let raw = serde_json::to_vec(&serde_json::json!({
            "v": 1, "agentId": "a", "interfaceId": "web", "messageId": "m-forged",
            "outcome": "delivered", "replyText": "forged",
        }))
        .unwrap();
        let response = record(
            State(Arc::clone(&sim.receiver)),
            HeaderMap::new(),
            Bytes::from(raw),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(sim.receiver.outcomes.lock().await.is_empty());
        assert!(sim.receiver.last_outcome.lock().await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn settled_pushes_drop_late_working_lines() {
        let sim = pending_sim();
        // The outcome settles the push first.
        let status = post_recorded(
            &sim,
            serde_json::to_vec(&serde_json::json!({
                "v": 1, "agentId": "a", "interfaceId": "web", "messageId": "m-late",
                "outcome": "delivered", "replyText": "done",
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            sim.receiver.last_outcome.lock().await.as_deref(),
            Some("m-late")
        );
        // A late working line for the settled push drops: no print target,
        // no store.
        let status = post_recorded(
            &sim,
            serde_json::to_vec(&serde_json::json!({
                "v": 1, "event": "working-lines", "ephemeral": true,
                "agentId": "a", "interfaceId": "web", "messageId": "m-late",
                "attemptId": "att-1", "iteration": 2, "nextIteration": 3,
                "emittedAt": "2026-11-20T00:00:00.000Z",
                "text": "still triaging", "sources": ["report_plan"],
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            sim.receiver.outcomes.lock().await.len(),
            1,
            "the late line drops instead of queuing behind the outcome"
        );
        // An invalid plan-shaped body drops too.
        let status = post_recorded(&sim, b"not json".to_vec()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(sim.receiver.outcomes.lock().await.len(), 1);
    }
    #[test]
    fn inference_json_conflicts_with_an_explicit_model() {
        let mut args = pending_sim().args;
        // The default model (env or crate default) leaves the policy free.
        args.model = std::env::var("OPENROUTER_MODEL")
            .unwrap_or_else(|_| crate::config::DEFAULT_OPENROUTER_MODEL.into());
        args.inference_json = Some(r#"[{"service":"openrouter","model":"mock/direct"}]"#.into());
        assert!(validate_inference_flags(&args).is_ok());
        // An explicit model alongside a policy is ambiguous: refuse.
        args.model = "other/model".into();
        assert!(validate_inference_flags(&args).is_err());
        // The policy itself must parse and satisfy the envelope's rules.
        args.model = std::env::var("OPENROUTER_MODEL")
            .unwrap_or_else(|_| crate::config::DEFAULT_OPENROUTER_MODEL.into());
        args.inference_json = Some("not json".into());
        assert!(validate_inference_flags(&args).is_err());
        args.inference_json = Some(r#"[{"service":"other","model":"x"}]"#.into());
        assert!(validate_inference_flags(&args).is_err());
    }
    #[test]
    fn error_command_parses_latest_all_number_and_invalid() {
        assert_eq!(
            parse_session_line("/error"),
            SessionLine::Error(ErrorCommandMode::Latest)
        );
        assert_eq!(
            parse_session_line("/errors"),
            SessionLine::Error(ErrorCommandMode::Latest)
        );
        assert_eq!(
            parse_session_line("  /error  "),
            SessionLine::Error(ErrorCommandMode::Latest)
        );
        assert_eq!(
            parse_session_line("/error all"),
            SessionLine::Error(ErrorCommandMode::All)
        );
        assert_eq!(
            parse_session_line("/errors all"),
            SessionLine::Error(ErrorCommandMode::All)
        );
        assert_eq!(
            parse_session_line("/error 3"),
            SessionLine::Error(ErrorCommandMode::Index(3))
        );
        assert_eq!(
            parse_session_line("/error 0"),
            SessionLine::Error(ErrorCommandMode::Invalid)
        );
        assert_eq!(
            parse_session_line("/error 01"),
            SessionLine::Error(ErrorCommandMode::Invalid)
        );
        assert_eq!(
            parse_session_line("/error bogus"),
            SessionLine::Error(ErrorCommandMode::Invalid)
        );
        assert!(matches!(
            parse_session_line("/errorful"),
            SessionLine::Usage(_)
        ));
    }

    fn error_body(
        message_id: &str,
        generation_id: Option<&str>,
        tools: serde_json::Value,
    ) -> serde_json::Value {
        let mut body = serde_json::json!({
            "v": 1, "agentId": "a", "interfaceId": "web", "messageId": message_id,
            "outcome": "delivered", "replyText": "hi", "tools": tools,
        });
        if let Some(id) = generation_id {
            body["generationId"] = serde_json::json!(id);
        }
        body
    }

    fn two_error_entries() -> Vec<ToolCallErrorEntry> {
        let first = error_body(
            "m-1",
            Some("gen-9"),
            serde_json::json!([
                {"tool": "web_search", "provider": "exa", "tier": ["octen"],
                 "fetch": {"requests": 2, "ok": 1, "error": 1, "bytes": 512,
                           "statuses": {"200": 1, "500": 1}},
                 "latencyMs": 120, "resultCount": 0, "ok": false, "error": "boom"},
                {"tool": "web_fetch", "latencyMs": 9, "resultCount": 1, "ok": true},
            ]),
        );
        let second = error_body(
            "m-9",
            None,
            serde_json::json!([
                {"tool": "register_task", "latencyMs": 5, "resultCount": 0,
                 "ok": false},
            ]),
        );
        let mut entries = extract_turn_tool_errors(&first, "m-1", 1);
        entries.extend(extract_turn_tool_errors(&second, "m-9", 2));
        entries
    }

    #[test]
    fn error_extraction_skips_ok_reports_and_numbers_from_start() {
        let entries = extract_turn_tool_errors(
            &error_body(
                "m-1",
                Some("gen-9"),
                serde_json::json!([
                    {"tool": "web_fetch", "latencyMs": 9, "resultCount": 1, "ok": true},
                ]),
            ),
            "m-1",
            1,
        );
        assert!(entries.is_empty());
        let entries = two_error_entries();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].seq, 1);
        assert_eq!(entries[1].seq, 2);
        assert_eq!(entries[0].via.as_deref(), Some("exa (tier [octen])"));
        assert_eq!(
            entries[0].fetch.as_deref(),
            Some("fetch 1/2 ok, 512B, 200×1 500×1")
        );
        assert_eq!(entries[1].via, None);
        assert_eq!(entries[1].error, "failed");
    }

    #[test]
    fn error_format_covers_latest_all_number_empty_and_range_miss() {
        let entries = two_error_entries();
        assert_eq!(
            format_tool_call_errors(&entries, &ErrorCommandMode::Latest),
            "Tool call errors (m-9 · 1 error):\n\
             #2 register_task (5ms)\n\
             error:\n\
             failed\n\
             \n\
             (1 earlier tool error in this session — run /error all to view all)"
        );
        assert_eq!(
            format_tool_call_errors(&entries, &ErrorCommandMode::All),
            "Tool call errors (2 errors in this session):\n\
             #1 web_search (m-1, 120ms)\n\
             via: exa (tier [octen])\n\
             fetch: fetch 1/2 ok, 512B, 200×1 500×1\n\
             generation: gen-9\n\
             error:\n\
             boom\n\
             \n\
             #2 register_task (m-9, 5ms)\n\
             error:\n\
             failed"
        );
        assert_eq!(
            format_tool_call_errors(&entries, &ErrorCommandMode::Index(1)),
            "Tool call error #1 (m-1, generation gen-9):\n\
             #1 web_search (120ms)\n\
             via: exa (tier [octen])\n\
             fetch: fetch 1/2 ok, 512B, 200×1 500×1\n\
             error:\n\
             boom"
        );
        assert_eq!(
            format_tool_call_errors(&entries, &ErrorCommandMode::Index(7)),
            "No tool call error #7 (recorded: #1..#2)."
        );
        assert_eq!(
            format_tool_call_errors(&[], &ErrorCommandMode::Latest),
            "No tool call errors in this session."
        );
        assert_eq!(
            format_tool_call_errors(&entries, &ErrorCommandMode::Invalid),
            "usage: /error [all | <number>] — show tool call errors from the latest failing turn or /mcp call, all recorded errors, or one error by number"
        );
    }

    #[test]
    fn error_format_renders_turn_and_singular_counts() {
        let entries = vec![ToolCallErrorEntry {
            seq: 4,
            group_id: "m-4".into(),
            label: "m-4".into(),
            tool: "web_fetch".into(),
            via: None,
            turn: Some(2),
            latency_ms: 30,
            error: "timeout".into(),
            fetch: None,
            generation_id: None,
        }];
        assert_eq!(
            format_tool_call_errors(&entries, &ErrorCommandMode::Latest),
            "Tool call errors (m-4 · 1 error):\n\
             #4 web_fetch (turn 2, 30ms)\n\
             error:\n\
             timeout"
        );
        assert_eq!(
            format_tool_call_errors(&entries, &ErrorCommandMode::All),
            "Tool call errors (1 error in this session):\n\
             #4 web_fetch (m-4, turn 2, 30ms)\n\
             error:\n\
             timeout"
        );
    }

    #[test]
    fn session_id_line_names_the_push() {
        assert_eq!(session_id_line("m-1"), "(sessionId: m-1)");
    }

    #[test]
    fn tool_error_log_caps_groups_and_clears() {
        let mut log = ToolErrorLog::default();
        assert!(log.entries().is_empty());
        // An ok-only outcome records nothing and consumes no numbers.
        log.record_outcome(
            &error_body(
                "m-0",
                None,
                serde_json::json!([
                    {"tool": "web_fetch", "latencyMs": 1, "resultCount": 1, "ok": true},
                ]),
            ),
            "m-0",
        );
        assert!(log.entries().is_empty());
        for n in 1..=TOOL_ERROR_HISTORY_CAP + 5 {
            let id = format!("m-{n}");
            log.record_outcome(
                &error_body(
                    &id,
                    None,
                    serde_json::json!([
                        {"tool": "t", "latencyMs": 1, "resultCount": 0,
                         "ok": false, "error": "x"},
                    ]),
                ),
                &id,
            );
        }
        assert_eq!(log.entries().len(), TOOL_ERROR_HISTORY_CAP);
        assert_eq!(log.entries().first().map(|entry| entry.seq), Some(6));
        assert_eq!(
            log.entries().last().map(|entry| entry.seq),
            Some(TOOL_ERROR_HISTORY_CAP + 5)
        );
        log.clear();
        assert!(log.entries().is_empty());
        log.record_outcome(
            &error_body(
                "m-new",
                None,
                serde_json::json!([
                    {"tool": "t", "latencyMs": 1, "resultCount": 0,
                     "ok": false, "error": "x"},
                ]),
            ),
            "m-new",
        );
        assert_eq!(log.entries().first().map(|entry| entry.seq), Some(1));
    }
}
