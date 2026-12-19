//! External SSE outlet client: registers an HTTP-owned outlet via
//! `POST /v1/outlets`, streams replayable `plan` and `reply` events from
//! `GET /v1/outlets/{outletId}/events` with `Authorization: Bearer`, and
//! reconnects using `Last-Event-ID`.

use std::sync::Arc;
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::header::{ACCEPT, CACHE_CONTROL};
use serde_json::{Value, json};
use tokio::sync::oneshot;

use crate::{ReceiverState, plan_display};

/// Server-assigned SSE outlet coordinates returned by `POST /v1/outlets`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredOutlet {
    pub outlet_id: String,
    pub events: String,
    pub events_url: String,
}

/// Registers an SSE outlet for `agent_id` via `POST /v1/outlets`.
pub async fn register_outlet(
    http: &reqwest::Client,
    intake_url: &str,
    access_token: &str,
    agent_id: &str,
) -> anyhow::Result<RegisteredOutlet> {
    let response = http
        .post(format!("{intake_url}/v1/outlets"))
        .bearer_auth(access_token)
        .json(&json!({ "agentId": agent_id }))
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|error| {
            anyhow::anyhow!(
                "simulator could not reach the intake door: {}",
                error.without_url()
            )
        })?;
    match response.status() {
        StatusCode::CREATED => {
            let body: Value = response.json().await.map_err(|error| {
                anyhow::anyhow!("intake door returned unreadable outlet registration JSON: {error}")
            })?;
            let outlet_id = body
                .get("outletId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    anyhow::anyhow!("intake door returned outlet registration without outletId")
                })?
                .to_owned();
            let events = body
                .get("events")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    anyhow::anyhow!("intake door returned outlet registration without events path")
                })?
                .to_owned();
            if !events.starts_with('/')
                || events.starts_with("//")
                || events.contains('?')
                || events.contains('#')
            {
                anyhow::bail!(
                    "intake door returned an invalid relative outlet events path: {events:?}"
                );
            }
            let events_url = format!("{intake_url}{events}");
            tracing::info!(
                outlet_id,
                events,
                door = intake_url,
                "simulator registered SSE outlet"
            );
            Ok(RegisteredOutlet {
                outlet_id,
                events,
                events_url,
            })
        }
        StatusCode::BAD_REQUEST => {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let detail = error_detail(&body).unwrap_or("(no detail)");
            anyhow::bail!("intake door rejected outlet registration (400): {detail}")
        }
        StatusCode::UNAUTHORIZED => {
            anyhow::bail!(
                "intake door rejected the access token (401 unauthorized): check --access-token / SIMULATOR_ACCESS_TOKEN"
            )
        }
        StatusCode::FORBIDDEN => {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let detail = error_detail(&body).unwrap_or("forbidden");
            anyhow::bail!("intake door refused outlet registration (403): {detail}")
        }
        StatusCode::NOT_FOUND => {
            anyhow::bail!("intake door does not expose /v1/outlets (404 not found)")
        }
        StatusCode::SERVICE_UNAVAILABLE => {
            anyhow::bail!("intake door outlet registry unavailable (503)")
        }
        status => anyhow::bail!("intake door answered outlet registration unexpectedly ({status})"),
    }
}

fn error_detail(body: &Value) -> Option<&str> {
    body.get("detail")
        .and_then(Value::as_str)
        .or_else(|| body.get("error").and_then(Value::as_str))
}

/// One parsed Server-Sent Event frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    pub event: String,
    pub id: Option<String>,
    pub data: String,
}

/// Incremental W3C SSE frame parser supporting `\n`, `\r\n`, and `\r` line
/// endings, multi-line `data:`, comments, `retry:`, and `Last-Event-ID`.
#[derive(Debug)]
pub struct SseParser {
    buffer: Vec<u8>,
    pending_cr: bool,
    first_line: bool,
    event_type: Option<String>,
    data: String,
    has_data: bool,
    pending_id: Option<Option<String>>,
    last_event_id: Option<String>,
    retry_ms: Option<u64>,
}

impl Default for SseParser {
    fn default() -> Self {
        Self {
            buffer: Vec::new(),
            pending_cr: false,
            first_line: true,
            event_type: None,
            data: String::new(),
            has_data: false,
            pending_id: None,
            last_event_id: None,
            retry_ms: None,
        }
    }
}

impl SseParser {
    pub fn last_event_id(&self) -> Option<&str> {
        self.last_event_id.as_deref()
    }

    pub fn retry_ms(&self) -> Option<u64> {
        self.retry_ms
    }

    /// Resets per-connection partial line and event buffers while preserving
    /// `last_event_id` and `retry_ms` across reconnects.
    pub fn reset_for_reconnect(&mut self) {
        self.buffer.clear();
        self.pending_cr = false;
        self.first_line = true;
        self.event_type = None;
        self.data.clear();
        self.has_data = false;
        self.pending_id = None;
    }

    pub fn push_bytes(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        let mut events = Vec::new();
        for &byte in chunk {
            if self.pending_cr {
                self.pending_cr = false;
                if byte == b'\n' {
                    continue;
                }
            }
            if byte == b'\r' {
                self.pending_cr = true;
                if let Some(event) = self.finish_line() {
                    events.push(event);
                }
            } else if byte == b'\n' {
                if let Some(event) = self.finish_line() {
                    events.push(event);
                }
            } else {
                self.buffer.push(byte);
            }
        }
        events
    }

    fn finish_line(&mut self) -> Option<SseEvent> {
        let raw = std::mem::take(&mut self.buffer);
        let text = String::from_utf8_lossy(&raw);
        let line = if self.first_line {
            self.first_line = false;
            text.strip_prefix('\u{FEFF}').unwrap_or(&text)
        } else {
            &text
        };

        if line.is_empty() {
            // Commit pending_id only when the event frame completes so an
            // interrupted partial frame before EOF is replayed on reconnect.
            if let Some(id) = self.pending_id.take() {
                self.last_event_id = id;
            }
            let event_type = self.event_type.take();
            if !self.has_data {
                return None;
            }
            self.has_data = false;
            let mut data = std::mem::take(&mut self.data);
            if data.ends_with('\n') {
                data.pop();
            }
            return Some(SseEvent {
                event: event_type.unwrap_or_else(|| "message".to_owned()),
                id: self.last_event_id.clone(),
                data,
            });
        }

        if line.starts_with(':') {
            return None;
        }

        let (field, value) = match line.split_once(':') {
            Some((field, rest)) => (field, rest.strip_prefix(' ').unwrap_or(rest)),
            None => (line, ""),
        };

        match field {
            "event" => self.event_type = Some(value.to_owned()),
            "data" => {
                self.data.push_str(value);
                self.data.push('\n');
                self.has_data = true;
            }
            "id" => {
                if !value.contains('\0') {
                    self.pending_id = Some(if value.is_empty() {
                        None
                    } else {
                        Some(value.to_owned())
                    });
                }
            }
            "retry" => {
                if !value.is_empty()
                    && value.bytes().all(|b| b.is_ascii_digit())
                    && let Ok(ms) = value.parse::<u64>()
                {
                    self.retry_ms = Some(ms);
                }
            }
            _ => {}
        }

        None
    }
}

/// Spawns the background SSE stream task for `events_url` and resolves the
/// returned oneshot once the initial connection reaches `200 OK` (or fails fast
/// on `401`/`403`/`404`).
pub fn spawn_sse_reader(
    http: reqwest::Client,
    events_url: String,
    access_token: String,
    receiver: Arc<ReceiverState>,
) -> (
    tokio::task::JoinHandle<()>,
    oneshot::Receiver<anyhow::Result<()>>,
) {
    let (ready_tx, ready_rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        run_sse_loop(http, events_url, access_token, receiver, ready_tx).await;
    });
    (handle, ready_rx)
}

async fn run_sse_loop(
    http: reqwest::Client,
    events_url: String,
    access_token: String,
    receiver: Arc<ReceiverState>,
    ready_tx: oneshot::Sender<anyhow::Result<()>>,
) {
    let mut ready_tx = Some(ready_tx);
    let mut parser = SseParser::default();
    let mut attempt = 0u32;

    loop {
        let mut req = http
            .get(&events_url)
            .bearer_auth(&access_token)
            .header(ACCEPT, "text/event-stream")
            .header(CACHE_CONTROL, "no-cache");
        if let Some(last_id) = parser.last_event_id().filter(|s| !s.is_empty()) {
            req = req.header("Last-Event-ID", last_id);
        }

        let connect = tokio::time::timeout(Duration::from_secs(30), req.send()).await;
        match connect {
            Ok(Ok(mut response)) => match response.status() {
                StatusCode::OK => {
                    attempt = 0;
                    if let Some(tx) = ready_tx.take() {
                        let _ = tx.send(Ok(()));
                    }
                    loop {
                        match response.chunk().await {
                            Ok(Some(chunk)) => {
                                for event in parser.push_bytes(&chunk) {
                                    dispatch_sse_event(&receiver, event).await;
                                }
                            }
                            Ok(None) => {
                                tracing::debug!("outlet SSE stream reached EOF; reconnecting");
                                break;
                            }
                            Err(error) => {
                                tracing::debug!(
                                    error = %error.without_url(),
                                    "outlet SSE stream interrupted; reconnecting"
                                );
                                break;
                            }
                        }
                    }
                    parser.reset_for_reconnect();
                }
                StatusCode::UNAUTHORIZED => {
                    let msg = "intake door rejected the access token on SSE stream (401 unauthorized): check --access-token / SIMULATOR_ACCESS_TOKEN";
                    receiver.set_stream_error(msg.to_owned()).await;
                    if let Some(tx) = ready_tx.take() {
                        let _ = tx.send(Err(anyhow::anyhow!("{msg}")));
                    }
                    return;
                }
                StatusCode::FORBIDDEN => {
                    let msg = "intake door refused SSE stream access (403 forbidden)";
                    receiver.set_stream_error(msg.to_owned()).await;
                    if let Some(tx) = ready_tx.take() {
                        let _ = tx.send(Err(anyhow::anyhow!("{msg}")));
                    }
                    return;
                }
                StatusCode::NOT_FOUND => {
                    let msg = "outlet SSE stream not found (404 not found)";
                    receiver.set_stream_error(msg.to_owned()).await;
                    if let Some(tx) = ready_tx.take() {
                        let _ = tx.send(Err(anyhow::anyhow!("{msg}")));
                    }
                    return;
                }
                status => {
                    tracing::warn!(%status, "outlet SSE stream answered unexpectedly; retrying");
                    if let Some(tx) = ready_tx.take() {
                        let _ = tx.send(Ok(()));
                    }
                }
            },
            Ok(Err(error)) => {
                tracing::debug!(
                    error = %error.without_url(),
                    "outlet SSE connection failed; retrying"
                );
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Ok(()));
                }
            }
            Err(_) => {
                tracing::debug!("outlet SSE connection timed out; retrying");
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Ok(()));
                }
            }
        }

        let delay = parser
            .retry_ms()
            .map(Duration::from_millis)
            .unwrap_or_else(|| Duration::from_millis(100u64.saturating_mul(1u64 << attempt.min(4))))
            .min(Duration::from_secs(2));
        attempt = attempt.saturating_add(1);
        tokio::time::sleep(delay).await;
    }
}

pub(crate) async fn dispatch_sse_event(receiver: &ReceiverState, event: SseEvent) {
    if let Some(id) = event.id.as_deref().filter(|s| !s.is_empty())
        && !receiver.mark_sse_id_seen(id).await
    {
        return;
    }
    let Ok(body) = serde_json::from_str::<Value>(&event.data) else {
        tracing::debug!(event = %event.event, "dropping non-JSON SSE payload");
        return;
    };
    match event.event.as_str() {
        "plan" => {
            if let Some((message_id, text)) = plan_display(&body)
                && !receiver.outcomes.lock().await.contains_key(&message_id)
            {
                println!("(working) {text}");
            }
        }
        "reply" => {
            let Some(message_id) = body
                .get("messageId")
                .and_then(Value::as_str)
                .map(str::to_owned)
            else {
                return;
            };
            if body.get("outcome").is_some() {
                receiver
                    .outcomes
                    .lock()
                    .await
                    .insert(message_id.clone(), body);
                *receiver.last_outcome.lock().await = Some(message_id);
                receiver.arrived.notify_waiters();
            }
        }
        other => {
            tracing::debug!(event = other, "ignoring unrecognized SSE event type");
        }
    }
}
