//! The Outlet: outcome and working-line plan delivery over either registered
//! SSE streams (`Outlet::streaming`, used by the production daemon) or local
//! digest-proofed HTTP callbacks (`Outlet::new`, used by simulator and tests).
//!
//! Streaming mode never falls back to HTTP callbacks and requires an `outletId`.
//! Terminal `"reply"` events publish with the configured timeout/retry ladder
//! and read back the stored event so idempotent redeliveries converge on the
//! original reply instead of diverging.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tessera_transport::{Streams, TransportError};

use crate::digest_proof::{DIGEST_HEADER, TIMESTAMP_HEADER, build_digest_proof, now_seconds};
use crate::envelope::{Envelope, PlanEvent, ReplyTo};

pub const STALE_ENVELOPE_DROPPED: &str = "stale-envelope-dropped";
pub const DELIVERY_CAP_EXCEEDED: &str = "delivery-cap-exceeded";
pub const CALLBACK_ATTEMPTS_MAX: u32 = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    #[serde(rename = "delivered")]
    Delivered,
    #[serde(rename = "failed-deterministic")]
    FailedDeterministic,
}

/// The outcome callback body. Failure bodies carry only the ids and the
/// error; `extra` holds the delivered-only report fields (usage, effective
/// generation bounds, prompt, steering, tools) in the order they were added.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CallbackBody {
    pub v: u8,
    pub agent_id: String,
    pub interface_id: String,
    pub message_id: String,
    pub outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CallbackBody {
    pub fn delivered(envelope: &Envelope, reply_text: String, extra: Map<String, Value>) -> Self {
        Self {
            v: 1,
            agent_id: envelope.agent_id().to_owned(),
            interface_id: envelope.interface_id().to_owned(),
            message_id: envelope.message_id().to_owned(),
            outcome: Outcome::Delivered,
            reply_text: Some(reply_text),
            error: None,
            extra,
        }
    }

    pub fn failed(envelope: &Envelope, error: impl Into<String>) -> Self {
        Self {
            v: 1,
            agent_id: envelope.agent_id().to_owned(),
            interface_id: envelope.interface_id().to_owned(),
            message_id: envelope.message_id().to_owned(),
            outcome: Outcome::FailedDeterministic,
            reply_text: None,
            error: Some(error.into()),
            extra: Map::new(),
        }
    }
}

#[derive(Clone)]
pub struct OutletConfig {
    pub callback_url: String,
    pub callback_secret: String,
    /// 1..=10.
    pub attempts: u32,
    pub attempt_timeout: Duration,
    pub backoff_base: Duration,
    /// The working-lines kill-switch: `false` drops every plan event before
    /// the POST, overriding any envelope `reportPlan` ask.
    pub report_plan_enabled: bool,
}

impl std::fmt::Debug for OutletConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutletConfig")
            .field("callback_url", &self.callback_url)
            .field("callback_secret", &"<redacted>")
            .field("attempts", &self.attempts)
            .field("attempt_timeout", &self.attempt_timeout)
            .field("backoff_base", &self.backoff_base)
            .field("report_plan_enabled", &self.report_plan_enabled)
            .finish()
    }
}

/// Server-approved delivery outlet preference requested at Intake.
///
/// Per ADR-0009, callers never supply arbitrary webhook URLs; SSE on the
/// Intake HTTP server is the default outlet.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum PreferredOutlet {
    Sse {
        #[serde(default, rename = "outletId", skip_serializing_if = "Option::is_none")]
        outlet_id: Option<String>,
    },
}

impl Default for PreferredOutlet {
    fn default() -> Self {
        Self::Sse { outlet_id: None }
    }
}

impl OutletConfig {
    /// Default configuration for SSE streaming outlets (no callback URL or secret).
    pub fn streaming_default() -> Self {
        Self {
            callback_url: String::new(),
            callback_secret: String::new(),
            attempts: 3,
            attempt_timeout: Duration::from_secs(5),
            backoff_base: Duration::from_millis(200),
            report_plan_enabled: true,
        }
    }

    /// The longest an exhausted ladder can take: every attempt times out and
    /// every backoff but the last is slept.
    pub fn worst_case(&self) -> Duration {
        let attempts = self.attempts.max(1);
        self.attempt_timeout * attempts + self.backoff_base * ((1u32 << (attempts - 1)) - 1)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OutletError {
    #[error(
        "callback failed after {attempts} {}: receiver refused (http {status}) — route failure, not retried",
        if *attempts == 1 { "attempt" } else { "attempts" }
    )]
    Refused { attempts: u32, status: u16 },
    #[error("streaming outlet requires an outletId")]
    MissingOutletId,
    #[error(
        "stream publish failed after {attempts} {}: {reason} — not retried",
        if *attempts == 1 { "attempt" } else { "attempts" }
    )]
    StreamRefused { attempts: u32, reason: String },
    #[error("callback failed after {attempts} attempts: {last}")]
    Exhausted { attempts: u32, last: String },
}

#[derive(Clone)]
enum Transport {
    Callback(reqwest::Client),
    Streaming(Box<Streams>),
}

#[derive(Clone)]
pub struct Outlet {
    config: OutletConfig,
    transport: Transport,
}

impl std::fmt::Debug for Outlet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mode = match &self.transport {
            Transport::Callback(_) => "callback",
            Transport::Streaming(_) => "streaming",
        };
        f.debug_struct("Outlet")
            .field("config", &self.config)
            .field("mode", &mode)
            .finish()
    }
}

impl Outlet {
    pub fn new(config: OutletConfig) -> Self {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("the outlet HTTP client builds");
        Self {
            config,
            transport: Transport::Callback(http),
        }
    }

    pub fn streaming(config: OutletConfig, streams: Streams) -> Self {
        Self {
            config,
            transport: Transport::Streaming(Box::new(streams)),
        }
    }

    pub fn config(&self) -> &OutletConfig {
        &self.config
    }

    pub fn is_streaming(&self) -> bool {
        matches!(self.transport, Transport::Streaming(_))
    }

    pub fn streams(&self) -> Option<&Streams> {
        match &self.transport {
            Transport::Streaming(streams) => Some(streams),
            Transport::Callback(_) => None,
        }
    }

    /// Publishes an ephemeral live agent delta (`"delta"`, `"reasoning"`, or
    /// `"tool"`) to connected SSE clients when running in streaming mode.
    pub async fn publish_delta(
        &self,
        outlet_id: &str,
        agent_id: &str,
        message_id: &str,
        kind: &str,
        text: &str,
    ) {
        let Transport::Streaming(streams) = &self.transport else {
            return;
        };
        if let Err(error) = streams
            .publish_delta(outlet_id, agent_id, message_id, kind, text)
            .await
        {
            tracing::debug!(%error, outlet_id, message_id, "ephemeral delta publish skipped");
        }
    }

    /// Delivers a terminal outcome and returns the canonical `CallbackBody`
    /// that reached the receiver. In streaming mode this reads back the
    /// stored `"reply"` event when `publish` is idempotent on a redelivery so
    /// context and settle marks never diverge from the client's SSE stream.
    pub async fn deliver(
        &self,
        body: &CallbackBody,
        outlet_id: Option<&str>,
        reply_to: Option<&ReplyTo>,
    ) -> Result<CallbackBody, OutletError> {
        match &self.transport {
            Transport::Callback(http) => {
                post_callback(http, &self.config, body, reply_to).await?;
                Ok(body.clone())
            }
            Transport::Streaming(streams) => {
                publish_reply(streams, &self.config, body, outlet_id).await
            }
        }
    }

    pub async fn post(
        &self,
        body: &CallbackBody,
        reply_to: Option<&ReplyTo>,
    ) -> Result<(), OutletError> {
        self.deliver(body, None, reply_to).await.map(|_| ())
    }
}

async fn post_callback(
    http: &reqwest::Client,
    config: &OutletConfig,
    body: &CallbackBody,
    reply_to: Option<&ReplyTo>,
) -> Result<(), OutletError> {
    let (url, secret) = match reply_to {
        Some(reply_to) => (reply_to.url.as_str(), reply_to.secret.as_str()),
        None => (
            config.callback_url.as_str(),
            config.callback_secret.as_str(),
        ),
    };
    let raw = serde_json::to_vec(body).expect("a callback body serializes");
    let attempts = config.attempts.max(1);
    let mut last = String::new();
    for attempt in 1..=attempts {
        // Minted per attempt: a long backoff could otherwise push the
        // proof outside the receiver's freshness window.
        let proof = build_digest_proof(secret, &raw, now_seconds());
        let sent = http
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(TIMESTAMP_HEADER, &proof.timestamp)
            .header(DIGEST_HEADER, &proof.digest)
            .timeout(config.attempt_timeout)
            .body(raw.clone())
            .send()
            .await;
        match sent {
            Ok(response) => {
                let status = response.status().as_u16();
                // Dropping the response without reading it releases the body.
                drop(response);
                if (200..300).contains(&status) {
                    return Ok(());
                }
                if status == 401 || status == 403 || (300..400).contains(&status) {
                    return Err(OutletError::Refused {
                        attempts: attempt,
                        status,
                    });
                }
                last = format!("callback http {status}");
            }
            Err(error) => {
                last = if error.is_timeout() {
                    format!(
                        "callback timed out after {} ms",
                        config.attempt_timeout.as_millis()
                    )
                } else {
                    format!("callback transport error: {}", error.without_url())
                };
            }
        }
        tracing::debug!(attempt, attempts, error = %last, "outlet attempt failed");
        if attempt < attempts {
            tokio::time::sleep(config.backoff_base * (1u32 << (attempt - 1))).await;
        }
    }
    Err(OutletError::Exhausted { attempts, last })
}

async fn publish_reply(
    streams: &Streams,
    config: &OutletConfig,
    body: &CallbackBody,
    outlet_id: Option<&str>,
) -> Result<CallbackBody, OutletError> {
    let Some(outlet_id) = outlet_id.filter(|id| !id.trim().is_empty()) else {
        return Err(OutletError::MissingOutletId);
    };
    let payload = serde_json::to_value(body).expect("a callback body serializes");
    let attempts = config.attempts.max(1);
    let mut last = String::new();
    for attempt in 1..=attempts {
        let step = tokio::time::timeout(config.attempt_timeout, async {
            let event_id = streams
                .publish(
                    outlet_id,
                    &body.agent_id,
                    &body.message_id,
                    "reply",
                    &payload,
                )
                .await?;
            read_published_reply(streams, outlet_id, &event_id).await
        })
        .await;
        match step {
            Ok(Ok(canonical)) => return Ok(canonical),
            Ok(Err(error)) => {
                if let Some(reason) = non_retryable_transport_error(&error) {
                    return Err(OutletError::StreamRefused {
                        attempts: attempt,
                        reason,
                    });
                }
                last = format!("stream delivery error: {error}");
            }
            Err(_) => {
                last = format!(
                    "stream delivery timed out after {} ms",
                    config.attempt_timeout.as_millis()
                );
            }
        }
        tracing::debug!(attempt, attempts, error = %last, "streaming outlet attempt failed");
        if attempt < attempts {
            tokio::time::sleep(config.backoff_base * (1u32 << (attempt - 1))).await;
        }
    }
    Err(OutletError::Exhausted { attempts, last })
}

fn non_retryable_transport_error(error: &anyhow::Error) -> Option<String> {
    let transport = error.downcast_ref::<TransportError>()?;
    match transport {
        TransportError::StreamNotFound
        | TransportError::AgentMismatch
        | TransportError::InvalidKind { .. }
        | TransportError::InvalidStreamId { .. }
        | TransportError::InvalidInput { .. } => Some(transport.to_string()),
        TransportError::ReplyAlreadyPublished => None,
    }
}

async fn read_published_reply(
    streams: &Streams,
    outlet_id: &str,
    event_id: &str,
) -> anyhow::Result<CallbackBody> {
    let mut cursor = cursor_before(event_id);
    loop {
        let page = streams.read(outlet_id, &cursor).await?;
        if let Some(found) = page.iter().find(|event| event.id == event_id) {
            let stored: CallbackBody = serde_json::from_value(found.payload.clone())
                .map_err(|error| anyhow::anyhow!("stored reply event is malformed: {error}"))?;
            return Ok(stored);
        }
        match page.last() {
            Some(last) => cursor = last.id.clone(),
            None => anyhow::bail!("published reply missing from replay stream"),
        }
    }
}

fn cursor_before(event_id: &str) -> String {
    let Some((ms_str, seq_str)) = event_id.split_once('-') else {
        return "0-0".to_owned();
    };
    let (Ok(ms), Ok(seq)) = (ms_str.parse::<u64>(), seq_str.parse::<u64>()) else {
        return "0-0".to_owned();
    };
    if seq > 0 {
        format!("{ms}-{}", seq - 1)
    } else if ms > 0 {
        format!("{}-0", ms - 1)
    } else {
        "0-0".to_owned()
    }
}

impl Outlet {
    /// One best-effort working-line plan event on the configured transport:
    /// HTTP callback when created with [`Outlet::new`], or registered SSE
    /// stream when created with [`Outlet::streaming`]. Fire-and-forget: the
    /// caller never waits, so an unanswered notification cannot stall
    /// generation.
    pub fn submit_plan(&self, event: &PlanEvent, reply_to: Option<&ReplyTo>) {
        self.submit_plan_to(event, None, reply_to);
    }

    pub fn submit_plan_to(
        &self,
        event: &PlanEvent,
        outlet_id: Option<&str>,
        reply_to: Option<&ReplyTo>,
    ) {
        if !self.config.report_plan_enabled {
            return;
        }
        match &self.transport {
            Transport::Callback(client) => {
                let (url, secret) = match reply_to {
                    Some(reply_to) => (reply_to.url.as_str(), reply_to.secret.as_str()),
                    None => (
                        self.config.callback_url.as_str(),
                        self.config.callback_secret.as_str(),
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
                let raw = serde_json::to_vec(event).expect("a plan event serializes");
                let proof = build_digest_proof(secret, &raw, now_seconds());
                let client = client.clone();
                let timeout = self.config.attempt_timeout;
                let timestamp = proof.timestamp.clone();
                let digest = proof.digest.clone();
                tokio::spawn(async move {
                    let sent = client
                        .post(parsed)
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .header(TIMESTAMP_HEADER, timestamp)
                        .header(DIGEST_HEADER, digest)
                        .timeout(timeout)
                        .body(raw)
                        .send()
                        .await;
                    match sent {
                        Ok(response) => {
                            let status = response.status().as_u16();
                            // Destroy at headers, every status alike: no response
                            // body or acknowledgement participates in the plan.
                            drop(response);
                            tracing::debug!(status, "plan submission answered");
                        }
                        Err(error) => {
                            tracing::debug!(%error, "plan submission failed — the line is lost, generation continues");
                        }
                    }
                });
            }
            Transport::Streaming(streams) => {
                let Some(outlet_id) = outlet_id.filter(|id| !id.trim().is_empty()) else {
                    tracing::debug!(
                        message_id = %event.message_id,
                        "plan submission skipped: streaming outlet requires an outletId"
                    );
                    return;
                };
                let payload = serde_json::to_value(event).expect("a plan event serializes");
                let streams = streams.clone();
                let outlet_id = outlet_id.to_owned();
                let agent_id = event.agent_id.clone();
                let message_id = event.message_id.clone();
                let timeout = self.config.attempt_timeout;
                tokio::spawn(async move {
                    let sent = tokio::time::timeout(
                        timeout,
                        streams.publish(&outlet_id, &agent_id, &message_id, "plan", &payload),
                    )
                    .await;
                    match sent {
                        Ok(Ok(stream_id)) => {
                            tracing::debug!(%stream_id, "plan stream event published");
                        }
                        Ok(Err(error)) => {
                            tracing::debug!(%error, "plan stream publish failed — the line is lost, generation continues");
                        }
                        Err(_) => {
                            tracing::debug!(
                                timeout_ms = timeout.as_millis(),
                                "plan stream publish timed out — the line is lost, generation continues"
                            );
                        }
                    }
                });
            }
        }
    }
}
