//! The loopback seam for service-backed drain tests: envelopes onto a
//! per-run queue (directly or through a served intake door), a drain wired
//! to a scripted responder, and queue and mark inspection. Pair it with
//! `tests/support/outlet_receiver.rs` for the receiving end.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use aws_sdk_sqs::types::QueueAttributeName;
use chrono::{SecondsFormat, Utc};
use serde_json::{Value, json};
use tessera::drain::{
    AttemptError, DrainHandle, DrainKnobs, DrainParts, Reply, Responder, STUB_REPLY_TEXT,
};
use tessera::envelope::{Envelope, validate_envelope};
use tessera::outlet::{CallbackService, OutletRegistry, StreamKnobs};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::{Infra, id_token, inference, token};

pub const OUTLET_SECRET: &str = "it-outlet-secret-0123456789";

/// Routes drain logs to the test output when `RUST_LOG` is set.
pub fn init_logs() {
    let _ = tessera::observability::init_test_logging();
}

/// An Envelope with a fresh `queuedAt` targeting the loopback callback service.
pub fn envelope(generation_id: &str) -> Value {
    json!({
        "v": 1,
        "agentId": "agent-it",
        "agentName": "Atlas",
        "interfaceId": "web",
        "outlet": {"service": "callback"},
        "prompt": "hello there",
        "generationId": generation_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "retries": 0,
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
    })
}

/// The normalized bytes intake would queue for `wire`.
pub fn normalized(wire: &Value) -> String {
    validate_envelope(wire, &inference().default_route)
        .unwrap()
        .to_json()
}

/// Short windows so redelivery and heartbeat rows finish in seconds.
pub fn fast_knobs() -> DrainKnobs {
    DrainKnobs {
        loops: 2,
        concurrency: 2,
        visibility_seconds: 2,
        heartbeat_interval: Duration::from_millis(500),
        hold_deadline: Duration::from_secs(60),
        receive_wait_seconds: 1,
        stale_envelope_ms: 120_000,
        record_ttl_seconds: 3600,
        context_idle_ttl_seconds: 2_592_000,
        error_backoff: Duration::from_millis(200),
        shutdown_grace: Duration::from_secs(10),
    }
}

pub fn outlet_registry(url: &str) -> Arc<OutletRegistry> {
    let mut registry = OutletRegistry::new(StreamKnobs {
        attempts: 3,
        attempt_timeout: Duration::from_secs(2),
        backoff_base: Duration::from_millis(50),
        report_plan_enabled: true,
        ..StreamKnobs::default()
    });
    registry.register(Arc::new(CallbackService::new(url, OUTLET_SECRET, true)));
    Arc::new(registry)
}

/// What a scripted responder does on its nth call (1-based).
#[derive(Clone, Debug)]
pub enum Step {
    Reply,
    /// Reply after this long, unless cancelled first.
    Delay(Duration),
    Retryable,
    Permanent(&'static str),
    /// Never answer; return only once cancelled.
    Hang,
}

type Script = Box<dyn Fn(u32) -> Step + Send + Sync>;

pub struct Scripted {
    calls: AtomicU32,
    script: Script,
}

impl Scripted {
    pub fn new(script: impl Fn(u32) -> Step + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicU32::new(0),
            script: Box::new(script),
        })
    }

    pub fn always(step: Step) -> Arc<Self> {
        Self::new(move |_| step.clone())
    }

    pub fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }

    /// Waits until at least `n` calls have started.
    pub async fn wait_calls(&self, n: u32, within: Duration) {
        wait_until(within, &format!("{n} responder call(s)"), || async {
            self.calls() >= n
        })
        .await;
    }
}

impl Responder for Scripted {
    async fn respond(
        &self,
        _envelope: &Envelope,
        _context: tessera::context::LoadedContext,
        _emitter: tessera::outlet::OutletEmitter,
        _delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let cancelled = || AttemptError::Retryable("attempt cancelled".into());
        match (self.script)(n) {
            Step::Reply => Ok(Reply::text(STUB_REPLY_TEXT)),
            Step::Delay(delay) => tokio::select! {
                () = cancel.cancelled() => Err(cancelled()),
                () = tokio::time::sleep(delay) => Ok(Reply::text(STUB_REPLY_TEXT)),
            },
            Step::Retryable => Err(AttemptError::Retryable(format!(
                "scripted retryable failure {n}"
            ))),
            Step::Permanent(message) => Err(AttemptError::permanent(message)),
            Step::Hang => {
                cancel.cancelled().await;
                Err(cancelled())
            }
        }
    }
}

/// Polls `condition` every 50 ms; panics naming `what` after `within`.
pub async fn wait_until<F, Fut>(within: Duration, what: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + within;
    while !condition().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out after {within:?} waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The MCP gateway served on a loopback port.
pub struct ServedMcp {
    pub base: String,
    shutdown: CancellationToken,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl ServedMcp {
    pub async fn start(router: axum::Router, shutdown: CancellationToken) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        let trigger = shutdown.clone();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = stopped.await;
                    trigger.cancel();
                })
                .await
                .unwrap();
        });
        Self {
            base,
            shutdown,
            stop: Some(stop),
            task,
        }
    }

    pub async fn call_tool(&self, name: &str, arguments: Value) -> (u16, Value) {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments }
        });
        let response = reqwest::Client::new()
            .post(format!("{}/mcp", self.base))
            .bearer_auth(token())
            .header("x-id-token", id_token())
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    pub async fn stop(mut self) {
        self.shutdown.cancel();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(10), self.task).await;
    }
}

impl Infra {
    pub fn drain_parts<R>(&self, outlet_url: &str, responder: R) -> DrainParts<R> {
        let context = tessera::context::ContextStore::memory(self.keys.clone(), 2_592_000);
        let context_loader: Arc<dyn tessera::context::ContextLoader> = Arc::new(context.clone());
        DrainParts {
            context,
            context_loader,
            redis: self.redis.clone(),
            keys: self.keys.clone(),
            fabric: self.fabric(),
            outlet_registry: outlet_registry(outlet_url),
            responder,
            default_route: inference().default_route,
            store: self.store(),
            usage: Some(tessera::usage::UsageLedger::memory()),
            compactor: None,
        }
    }

    pub fn start_drain<R: Responder>(
        &self,
        outlet_url: &str,
        responder: R,
        knobs: DrainKnobs,
    ) -> DrainHandle {
        tessera::drain::start(self.drain_parts(outlet_url, responder), knobs)
    }

    /// Queues the normalized envelope directly, bypassing the door.
    pub async fn send_envelope(&self, wire: &Value) {
        self.send_raw(&normalized(wire)).await;
    }

    pub async fn send_raw(&self, body: &str) {
        self.fabric()
            .send(body)
            .await
            .expect("send to the per-run queue");
    }

    pub async fn get(&self, key: &str) -> Option<String> {
        redis::cmd("GET")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    pub async fn exists(&self, key: &str) -> bool {
        let n: i64 = redis::cmd("EXISTS")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        n == 1
    }

    /// (visible, in flight) on the main queue.
    pub async fn queue_counts(&self) -> (u64, u64) {
        let attributes = self
            .sqs
            .get_queue_attributes()
            .queue_url(&self.queue_url)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessages)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessagesNotVisible)
            .send()
            .await
            .unwrap()
            .attributes
            .unwrap_or_default();
        let count = |name: QueueAttributeName| {
            attributes
                .get(&name)
                .and_then(|v| v.parse().ok())
                .unwrap_or(0)
        };
        (
            count(QueueAttributeName::ApproximateNumberOfMessages),
            count(QueueAttributeName::ApproximateNumberOfMessagesNotVisible),
        )
    }

    /// Waits until nothing is visible or in flight: every message was deleted
    /// (or moved to the DLQ).
    pub async fn wait_queue_empty(&self, within: Duration) {
        wait_until(within, "the queue to empty", || async {
            self.queue_counts().await == (0, 0)
        })
        .await;
    }

    /// One receive from the DLQ, waiting up to `within` for a body.
    pub async fn dlq_body(&self, within: Duration) -> Option<String> {
        let dlq = self.dlq_url.as_ref().expect("a queue created with_dlq");
        let deadline = tokio::time::Instant::now() + within;
        while tokio::time::Instant::now() < deadline {
            let out = self
                .sqs
                .receive_message()
                .queue_url(dlq)
                .wait_time_seconds(1)
                .visibility_timeout(300)
                .send()
                .await
                .unwrap();
            if let Some(message) = out.messages.unwrap_or_default().into_iter().next() {
                return message.body;
            }
        }
        None
    }

    /// One raw receive from the main queue with its receive count.
    pub async fn receive_raw(&self, wait_seconds: i32) -> Option<(String, Option<u32>)> {
        let received = self
            .fabric()
            .receive(wait_seconds, 300)
            .await
            .expect("receive");
        received.map(|m| (m.body, m.receive_count))
    }
}
