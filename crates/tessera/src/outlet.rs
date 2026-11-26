//! The Outlet: one digest-proofed `POST` per outcome to the envelope's
//! Reply-to, or else the configured callback route.
//!
//! 2xx is delivered. 3xx, 401, and 403 fail at once: a redirect is never
//! followed (the proof headers must not hop) and its `Location` is never
//! surfaced, and a refused credential will not succeed on retry. Any other
//! status or transport error retries with `backoff_base × 2^(n-1)` between
//! attempts, each under its own timeout and with a freshly minted proof.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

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

impl OutletConfig {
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
    #[error("callback failed after {attempts} attempts: {last}")]
    Exhausted { attempts: u32, last: String },
}

#[derive(Clone, Debug)]
pub struct Outlet {
    config: OutletConfig,
    http: reqwest::Client,
}

impl Outlet {
    pub fn new(config: OutletConfig) -> Self {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("the outlet HTTP client builds");
        Self { config, http }
    }

    pub fn config(&self) -> &OutletConfig {
        &self.config
    }

    pub async fn post(
        &self,
        body: &CallbackBody,
        reply_to: Option<&ReplyTo>,
    ) -> Result<(), OutletError> {
        let (url, secret) = match reply_to {
            Some(reply_to) => (reply_to.url.as_str(), reply_to.secret.as_str()),
            None => (
                self.config.callback_url.as_str(),
                self.config.callback_secret.as_str(),
            ),
        };
        let raw = serde_json::to_vec(body).expect("a callback body serializes");
        let attempts = self.config.attempts.max(1);
        let mut last = String::new();
        for attempt in 1..=attempts {
            // Minted per attempt: a long backoff could otherwise push the
            // proof outside the receiver's freshness window.
            let proof = build_digest_proof(secret, &raw, now_seconds());
            let sent = self
                .http
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .header(TIMESTAMP_HEADER, &proof.timestamp)
                .header(DIGEST_HEADER, &proof.digest)
                .timeout(self.config.attempt_timeout)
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
                            self.config.attempt_timeout.as_millis()
                        )
                    } else {
                        format!("callback transport error: {}", error.without_url())
                    };
                }
            }
            tracing::debug!(attempt, attempts, error = %last, "outlet attempt failed");
            if attempt < attempts {
                tokio::time::sleep(self.config.backoff_base * (1u32 << (attempt - 1))).await;
            }
        }
        Err(OutletError::Exhausted { attempts, last })
    }
}

impl Outlet {
    /// One best-effort working-line plan POST to the outcome route: the
    /// envelope's reply-to URL, or else the configured callback route. A
    /// single attempt under the per-attempt timeout, digest-proofed like the
    /// outcome ladder; the response is dropped at headers and every failure
    /// (DNS, refused, timeout) only logs. Fire-and-forget: the caller never
    /// waits, so an unanswered notification cannot stall generation.
    pub fn submit_plan(&self, event: &PlanEvent, reply_to: Option<&ReplyTo>) {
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
        let client = self.http.clone();
        let timeout = self.config.attempt_timeout;
        // The digest signs the exact bytes posted; keep the borrow alive.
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
}
