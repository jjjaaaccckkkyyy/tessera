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

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};

use crate::cli::SimulateArgs;
use crate::config::{InferenceConfig, IntakeConfig, IntakeKey};
use crate::digest_proof::{DIGEST_HEADER, TIMESTAMP_HEADER, now_seconds, verify_digest_proof};
use crate::drain::{AttemptError, GenerationResponder, Responder};
use crate::envelope::{InferenceRoute, validate_envelope};
use crate::generation::{Effort, GenerationConfig, Generator, OpenRouterConfig};
use crate::intake::{Door, Inlet, InletOutcome, Push, serve};
use crate::outlet::{CallbackBody, Outlet, OutletConfig};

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
/// The caller-steering id the one-shot rehearsal posts under.
pub const ONE_SHOT_STEER_ID: &str = "steer-1";
/// Default loopback outlet port in external-daemon mode.
pub const DEFAULT_OUTLET_PORT: u16 = 8099;

#[derive(Clone)]
struct Received {
    body: Value,
    verified: bool,
}

struct ReceiverState {
    secret: String,
    received: Mutex<Vec<(String, Received)>>,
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
    let message_id = body
        .get("messageId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    state
        .received
        .lock()
        .await
        .push((message_id, Received { body, verified }));
    state.arrived.notify_waiters();
    if verified {
        StatusCode::OK.into_response()
    } else {
        StatusCode::FORBIDDEN.into_response()
    }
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

    async fn outcome_for(&self, envelope: &crate::envelope::Envelope) -> InletOutcome {
        let cancel = tokio_util::sync::CancellationToken::new();
        // The session's exchanges ride the responder's memory seam, oldest
        // first, bypassing the envelope door (ADR-0001).
        let body = match self.responder.respond(envelope, cancel).await {
            Ok(reply) => CallbackBody::delivered(envelope, reply.reply_text, reply.extra),
            Err(AttemptError::Retryable(error) | AttemptError::Permanent(error)) => {
                CallbackBody::failed(envelope, error)
            }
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

/// The session's memory: every delivered turn's human text and assistant
/// reply, oldest first. The payload [`SessionMemory::exchanges`] builds is
/// what the responder seam injects, so a second session line reuses the
/// first turn's context without the context ever riding an envelope.
#[derive(Debug, Default)]
pub struct SessionMemory {
    turns: Vec<(String, String)>,
}

impl SessionMemory {
    /// Records one delivered turn.
    pub fn record(&mut self, user: String, assistant: String) {
        self.turns.push((user, assistant));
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
    if line == "/help" || line == "/h" {
        return SessionLine::Help;
    }
    if line == "/reset" {
        return SessionLine::Reset;
    }
    if line == "/quit" || line == "/exit" || line == "/q" {
        return SessionLine::Exit;
    }
    if line.starts_with('/') {
        return SessionLine::Usage(
            "unknown command — /steer /tasks /context /help /reset /quit".into(),
        );
    }
    SessionLine::Message(line.to_owned())
}

const SESSION_HELP: &str = "commands: /steer <text> (external daemon only) | /tasks (external daemon only) | /context | /reset | /help | /quit";

/// Attaches the per-envelope knobs to a simulate wire value: every `--*-json`
/// flag must parse as JSON, and `--report-plan off` carries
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
    attach(wire, "fetch", &args.fetch_json)?;
    attach(wire, "mcp", &args.mcp_json)?;
    attach(wire, "actor", &args.actor_json)?;
    attach(wire, "generation", &args.generation_json)?;
    attach(wire, "ambient", &args.ambient_json)?;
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
    Ok(())
}

fn envelope_for(
    args: &SimulateArgs,
    counter: &AtomicU64,
    message_text: &str,
    reply_to: Option<(&str, &str)>,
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
}

impl Simulate {
    fn envelope(&self, message_text: &str) -> anyhow::Result<(Value, String)> {
        let reply_to = self.external.as_ref().map(|external| {
            (
                format!("{}/cb", self.outlet_base),
                external.reply_secret.clone(),
            )
        });
        let wire = envelope_for(
            &self.args,
            &self.counter,
            message_text,
            reply_to
                .as_ref()
                .map(|(url, secret)| (url.as_str(), secret.as_str())),
        )?;
        let message_id = wire["messageId"].as_str().unwrap_or_default().to_owned();
        Ok((wire, message_id))
    }

    /// Waits for the push's outcome callback, warning once when the turn
    /// stays pending past `pending_warn_ms`: a retry hint, never an expiry —
    /// the wait still runs to `timeout`, and 0 disables the warn.
    async fn wait_for_callback(
        &self,
        message_id: &str,
        timeout: Duration,
        pending_warn_ms: u64,
    ) -> anyhow::Result<Received> {
        let started = tokio::time::Instant::now();
        let deadline = started + timeout;
        let mut warned = false;
        loop {
            {
                let received = self.receiver.received.lock().await;
                if let Some((_, callback)) = received.iter().find(|(id, _)| id == message_id) {
                    return Ok(callback.clone());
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
    /// inlet, returning the assistant reply on delivery.
    async fn deliver_local(&self, message_text: &str) -> anyhow::Result<Option<String>> {
        let (wire, message_id) = self.envelope(message_text)?;
        let response = self
            .http
            .post(format!("{}/v1/envelopes", self.door_url))
            .header("x-api-key", &self.key)
            .json(&wire)
            .send()
            .await?;
        if response.status() != StatusCode::ACCEPTED {
            let status = response.status();
            let detail = response.text().await.unwrap_or_default();
            anyhow::bail!("intake refused the push ({status}): {detail}");
        }
        let wait =
            Duration::from_millis(self.args.timeout_ms).saturating_add(Duration::from_secs(30));
        let callback = self
            .wait_for_callback(&message_id, wait, self.args.pending_warn_ms)
            .await?;
        if !callback.verified {
            anyhow::bail!("loopback outlet refused the Digest proof for {message_id}");
        }
        Ok(outcome_reply(&callback.body, &message_id)?)
    }

    /// Delivers one push to the external daemon, rehearsing caller steering
    /// mid-generation when the flags ask for it, and returning the assistant
    /// reply on delivery.
    async fn deliver_external(
        &self,
        external: &ExternalTarget,
        message_text: &str,
    ) -> anyhow::Result<Option<String>> {
        let (wire, message_id) = self.envelope(message_text)?;
        if !push_envelope(
            &self.http,
            &external.intake_url,
            &external.intake_key,
            &wire,
        )
        .await?
        {
            return Ok(None);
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
            let message_id = message_id.clone();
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
        let callback = self
            .wait_for_callback(&message_id, wait, self.args.pending_warn_ms)
            .await?;
        if !callback.verified {
            anyhow::bail!("loopback outlet refused the Digest proof for {message_id}");
        }
        Ok(outcome_reply(&callback.body, &message_id)?)
    }

    async fn deliver_one(&mut self, message_text: &str) -> anyhow::Result<Option<String>> {
        let reply = match &self.external {
            Some(external) => {
                let external = ExternalTarget {
                    intake_url: external.intake_url.clone(),
                    intake_key: external.intake_key.clone(),
                    reply_secret: external.reply_secret.clone(),
                };
                self.deliver_external(&external, message_text).await?
            }
            None => self.deliver_local(message_text).await?,
        };
        if let Some(reply) = &reply {
            println!("{reply}");
        }
        Ok(reply)
    }

    async fn run(mut self) -> anyhow::Result<()> {
        if self.external.is_none()
            && (self.args.steer_after_ms.is_some() || self.args.steer_text.is_some())
        {
            anyhow::bail!(
                "--steer-after-ms/--steer-text rehearse caller steering against a live daemon; set --intake-url/--intake-key (the session steers with /steer)"
            );
        }
        if let Some(message) = self.args.message.clone()
            && !self.args.interactive
        {
            let delivered = self.deliver_one(&message).await?.is_some();
            if !delivered {
                anyhow::bail!("the push failed");
            }
            return Ok(());
        }
        if self.args.interactive {
            if let Some(message) = self.args.message.clone() {
                if self.deliver_one(&message).await?.is_none() {
                    anyhow::bail!("the push failed");
                }
            }
            self.repl().await
        } else {
            anyhow::bail!("supply --message or --interactive")
        }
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
                SessionLine::Message(text) => match self.deliver_one(&text).await? {
                    Some(reply) => {
                        self.memory
                            .lock()
                            .expect("the session memory lock holds")
                            .record(text, reply);
                        last_message_id = self.last_message_id().await;
                    }
                    None => delivered_all = false,
                },
            }
        }
        if !delivered_all {
            anyhow::bail!("one or more pushes failed");
        }
        Ok(())
    }

    /// The most recent push's message id, when the session pushed before.
    /// The receiver only stores callbacks, so this re-reads the last
    /// delivered pair in arrival order.
    async fn last_message_id(&self) -> Option<String> {
        self.receiver
            .received
            .lock()
            .await
            .last()
            .map(|(id, _)| id.clone())
    }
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

/// One-shot or interactive runs through the real intake with a loopback
/// outlet. Backend-free without `--intake-url`; against a live daemon with
/// it, serving the loopback outlet on `--port`.
pub async fn run(args: SimulateArgs) -> anyhow::Result<()> {
    crate::daemon::init_tracing();
    validate_steer_flags(&args)?;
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
    let responder = GenerationResponder::new(
        generator,
        GenerationConfig {
            effort_default: args.effort,
            effort_max: Effort::Max,
            max_output_tokens: 3500,
            temperature: 0.9,
            timeout_ms: args.timeout_ms,
            idle_timeout_ms: args.idle_ms,
            total_ceiling_ms: args.timeout_ms.saturating_add(30_000),
            recursion_limit: 17,
            has_openrouter_key: true,
        },
    );

    let receiver_secret = external
        .as_ref()
        .map(|target| target.reply_secret.clone())
        .unwrap_or_else(|| SIMULATE_CALLBACK_SECRET.to_owned());
    let receiver = Arc::new(ReceiverState {
        secret: receiver_secret,
        received: Mutex::new(Vec::new()),
        arrived: Notify::new(),
    });
    let outlet_port = if external.is_some() { args.port } else { 0 };
    let outlet_listener = TcpListener::bind(format!("127.0.0.1:{outlet_port}")).await?;
    let outlet_base = format!("http://{}", outlet_listener.local_addr()?);
    let outlet_app = axum::Router::new()
        .fallback(record)
        .with_state(Arc::clone(&receiver));
    let outlet_task = tokio::spawn(async move { axum::serve(outlet_listener, outlet_app).await });

    let default_route = vec![InferenceRoute::openrouter(args.model.clone())];
    let memory = Arc::new(std::sync::Mutex::new(SessionMemory::default()));
    let inlet = LoopbackInlet {
        responder,
        outlet: Outlet::new(OutletConfig {
            callback_url: format!("{outlet_base}/cb"),
            callback_secret: SIMULATE_CALLBACK_SECRET.to_owned(),
            attempts: 3,
            attempt_timeout: Duration::from_secs(10),
            backoff_base: Duration::from_millis(200),
            report_plan_enabled: true,
        }),
        default_route: default_route.clone(),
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
            default_route,
            effort_default: args.effort,
            effort_max: Effort::Max,
            max_output_tokens: 3500,
            temperature: 0.9,
            timeout_ms: args.timeout_ms,
            idle_timeout_ms: args.idle_ms,
            recursion_limit: 17,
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
            effort: Effort::High,
            api_key: None,
            base_url: None,
            timeout_ms: 1000,
            idle_ms: 500,
            search_json: None,
            fetch_json: None,
            mcp_json: None,
            actor_json: None,
            prompt_name: None,
            prompt_label: None,
            ambient_json: None,
            generation_json: None,
            report_plan: "on".into(),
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
                received: Mutex::new(Vec::new()),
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
                effort: Effort::High,
                api_key: None,
                base_url: None,
                timeout_ms: 1000,
                idle_ms: 500,
                search_json: None,
                fetch_json: None,
                mcp_json: None,
                actor_json: None,
                prompt_name: None,
                prompt_label: None,
                ambient_json: None,
                generation_json: None,
                report_plan: "on".into(),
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
}
