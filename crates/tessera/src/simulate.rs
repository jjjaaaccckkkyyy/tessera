//! `tessera simulate`: one-shot and interactive local runs with no backend.
//!
//! The push travels the real intake door (auth, schema validation, the
//! `202`/`duplicate` contract) over HTTP on loopback, a loopback inlet
//! drives the real [`GenerationResponder`] synchronously, and the real
//! [`Outlet`] POSTs the outcome to a loopback receiver that verifies the
//! Digest proof. Nothing here touches Redis, SQS, or S3: context, steering,
//! and task registration stay unwired, so every push generates from bundled
//! prompts alone. Retryable generation failures settle `failed-deterministic`
//! — there is no queue to redeliver through — and the process exits nonzero
//! unless the push (one-shot) or every push (interactive) delivered.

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
    async fn outcome_for(&self, envelope: &crate::envelope::Envelope) -> InletOutcome {
        let cancel = tokio_util::sync::CancellationToken::new();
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

struct Simulate {
    door_url: String,
    key: String,
    receiver: Arc<ReceiverState>,
    http: reqwest::Client,
    args: SimulateArgs,
    counter: AtomicU64,
}

impl Simulate {
    fn envelope(&self, message_text: &str) -> Value {
        let mut wire = json!({
            "v": 1,
            "agentId": self.args.agent_id,
            "interfaceId": self.args.interface_id,
            "messageText": message_text,
            "messageId": next_message_id(&self.counter),
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "retries": 0,
            "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "inference": [{"service": "openrouter", "model": self.args.model}],
        });
        if let Some(name) = &self.args.agent_name
            && !name.trim().is_empty()
        {
            wire["agentName"] = Value::String(name.clone());
        }
        wire
    }

    async fn wait_for_callback(
        &self,
        message_id: &str,
        timeout: Duration,
    ) -> anyhow::Result<Received> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let received = self.receiver.received.lock().await;
                if let Some((_, callback)) = received.iter().find(|(id, _)| id == message_id) {
                    return Ok(callback.clone());
                }
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                anyhow::bail!("loopback outlet delivered no callback for {message_id}");
            }
            let _ = tokio::time::timeout(remaining, self.receiver.arrived.notified()).await;
        }
    }

    async fn deliver_one(&self, message_text: &str) -> anyhow::Result<bool> {
        let wire = self.envelope(message_text);
        let message_id = wire["messageId"].as_str().unwrap_or_default().to_owned();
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
        let callback = self.wait_for_callback(&message_id, wait).await?;
        if !callback.verified {
            anyhow::bail!("loopback outlet refused the Digest proof for {message_id}");
        }
        let outcome = callback.body["outcome"].as_str().unwrap_or_default();
        if outcome == "delivered" {
            let reply = callback.body["replyText"].as_str().unwrap_or_default();
            println!("{reply}");
            Ok(true)
        } else {
            let error = callback.body["error"]
                .as_str()
                .unwrap_or("generation failed");
            eprintln!("simulate: {message_id} failed: {error}");
            Ok(false)
        }
    }

    async fn run(self) -> anyhow::Result<()> {
        if let Some(message) = self.args.message.clone()
            && !self.args.interactive
        {
            let delivered = self.deliver_one(&message).await?;
            if !delivered {
                anyhow::bail!("the push failed");
            }
            return Ok(());
        }
        if self.args.interactive {
            if let Some(message) = self.args.message.clone() {
                let delivered = self.deliver_one(&message).await?;
                if !delivered {
                    anyhow::bail!("the push failed");
                }
            }
            self.repl().await
        } else {
            anyhow::bail!("supply --message or --interactive")
        }
    }

    async fn repl(&self) -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let stdin = tokio::io::stdin();
        let mut lines = BufReader::new(stdin).lines();
        let mut delivered_all = true;
        while let Some(line) = lines.next_line().await? {
            let line = line.trim().to_owned();
            if line.is_empty() {
                continue;
            }
            if line == "/quit" || line == "/exit" {
                break;
            }
            if !self.deliver_one(&line).await? {
                delivered_all = false;
            }
        }
        if !delivered_all {
            anyhow::bail!("one or more pushes failed");
        }
        Ok(())
    }
}

/// One-shot or interactive local runs through the real intake with a
/// loopback outlet. Backend-free: no Redis, SQS, or S3.
pub async fn run(args: SimulateArgs) -> anyhow::Result<()> {
    crate::daemon::init_tracing();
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

    let receiver = Arc::new(ReceiverState {
        secret: SIMULATE_CALLBACK_SECRET.to_owned(),
        received: Mutex::new(Vec::new()),
        arrived: Notify::new(),
    });
    let outlet_listener = TcpListener::bind("127.0.0.1:0").await?;
    let outlet_base = format!("http://{}", outlet_listener.local_addr()?);
    let outlet_app = axum::Router::new()
        .fallback(record)
        .with_state(Arc::clone(&receiver));
    let outlet_task = tokio::spawn(async move { axum::serve(outlet_listener, outlet_app).await });

    let default_route = vec![InferenceRoute::openrouter(args.model.clone())];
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
    };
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
        key: SIMULATE_KEY.to_owned(),
        receiver,
        http,
        args,
        counter: AtomicU64::new(0),
    }
    .run()
    .await;

    let _ = shutdown_tx.send(());
    serve_task.abort();
    outlet_task.abort();
    outcome
}
