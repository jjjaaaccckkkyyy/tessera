use std::time::Duration;

use super::{
    BoxFuture, CallbackBody, OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT, OutletCapabilities, OutletError,
    OutletEvent, OutletService, OutletSink, OutletTarget, StreamOpen, TerminalReceipt,
};
use crate::digest_proof::{DIGEST_HEADER, TIMESTAMP_HEADER, build_digest_proof, now_seconds};

/// Opt-in operator-configured HTTP callback service with HMAC-SHA3-512 Digest proof.
/// Target parameters are rejected to uphold ADR-0009's SSRF boundary.
#[derive(Clone)]
pub struct CallbackService {
    url: String,
    secret: String,
    settle_on_exhausted: bool,
    plan_timeout: Duration,
    client: reqwest::Client,
}

impl std::fmt::Debug for CallbackService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackService")
            .field("url", &self.url)
            .field("secret", &"<redacted>")
            .field("settle_on_exhausted", &self.settle_on_exhausted)
            .finish()
    }
}

impl CallbackService {
    pub fn new(
        url: impl Into<String>,
        secret: impl Into<String>,
        settle_on_exhausted: bool,
    ) -> Self {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("the callback HTTP client builds");
        Self {
            url: url.into(),
            secret: secret.into(),
            settle_on_exhausted,
            plan_timeout: Duration::from_millis(OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT),
            client,
        }
    }

    pub fn with_plan_timeout(mut self, timeout: Duration) -> Self {
        self.plan_timeout = timeout;
        self
    }
}

impl OutletService for CallbackService {
    fn name(&self) -> &str {
        "callback"
    }

    fn capabilities(&self) -> OutletCapabilities {
        OutletCapabilities {
            settle_on_exhausted: self.settle_on_exhausted,
        }
    }

    fn validate_target(&self, target: &OutletTarget) -> Result<(), OutletError> {
        if let Some(first_key) = target.params.keys().next() {
            return Err(OutletError::Permanent {
                code: "invalid_target",
                reason: format!("outlet.target.{first_key}: callback target takes no fields"),
            });
        }
        Ok(())
    }

    fn open_sink<'a>(
        &'a self,
        _open: &'a StreamOpen,
    ) -> BoxFuture<'a, Result<Box<dyn OutletSink>, OutletError>> {
        Box::pin(async move {
            Ok(Box::new(CallbackSink {
                client: self.client.clone(),
                url: self.url.clone(),
                secret: self.secret.clone(),
                plan_timeout: self.plan_timeout,
            }) as Box<dyn OutletSink>)
        })
    }
}

struct CallbackSink {
    client: reqwest::Client,
    url: String,
    secret: String,
    plan_timeout: Duration,
}

impl OutletSink for CallbackSink {
    fn send<'a>(&'a mut self, event: OutletEvent) -> BoxFuture<'a, Result<(), OutletError>> {
        Box::pin(async move {
            if let OutletEvent::Plan(plan) = event {
                let raw = serde_json::to_vec(&plan).expect("a plan event serializes");
                post_callback_once(
                    &self.client,
                    &self.url,
                    &self.secret,
                    Some(self.plan_timeout),
                    raw,
                )
                .await?;
            }
            Ok(())
        })
    }

    fn finish<'a>(
        &'a mut self,
        body: &'a CallbackBody,
    ) -> BoxFuture<'a, Result<TerminalReceipt, OutletError>> {
        Box::pin(async move {
            let raw = serde_json::to_vec(body).expect("a callback body serializes");
            // Timeout is enforced centrally by `OutletStream`'s pump task (`knobs.attempt_timeout`).
            post_callback_once(&self.client, &self.url, &self.secret, None, raw).await?;
            Ok(TerminalReceipt {
                canonical: None,
                external_id: None,
                dropped_events: 0,
                terminal_attempts: 1,
            })
        })
    }
}

async fn post_callback_once(
    client: &reqwest::Client,
    url: &str,
    secret: &str,
    timeout: Option<Duration>,
    raw: Vec<u8>,
) -> Result<(), OutletError> {
    let proof = build_digest_proof(secret, &raw, now_seconds());
    let mut req = client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header(TIMESTAMP_HEADER, &proof.timestamp)
        .header(DIGEST_HEADER, &proof.digest)
        .body(raw);
    if let Some(timeout) = timeout {
        req = req.timeout(timeout);
    }
    match req.send().await {
        Ok(response) => {
            let status = response.status().as_u16();
            drop(response);
            if (200..300).contains(&status) {
                Ok(())
            } else if status == 401 || status == 403 || (300..400).contains(&status) {
                Err(OutletError::Permanent {
                    code: "callback_refused",
                    reason: format!("receiver refused (http {status})"),
                })
            } else {
                Err(OutletError::Retryable {
                    reason: format!("callback http {status}"),
                })
            }
        }
        Err(error) => Err(OutletError::Retryable {
            reason: if error.is_timeout() {
                "callback timed out".into()
            } else {
                format!("callback transport error: {}", error.without_url())
            },
        }),
    }
}
