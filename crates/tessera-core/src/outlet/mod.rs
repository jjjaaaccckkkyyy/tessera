//! The Outlet: operator-owned stream service registry, secret-free intake
//! catalog, concrete per-attempt stream session (`OutletStream` /
//! `OutletEmitter`), and built-in `SseService` / opt-in `CallbackService`.

mod callback;
mod catalog;
mod registry;
mod sse;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::envelope::{Envelope, PlanEvent};

pub use callback::CallbackService;
pub use catalog::{OutletCatalog, OutletCatalogEntry};
pub use registry::{OutletEmitter, OutletRegistry, OutletStream};
pub use sse::SseService;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub const STALE_ENVELOPE_DROPPED: &str = "stale-envelope-dropped";
pub const DELIVERY_CAP_EXCEEDED: &str = "delivery-cap-exceeded";

pub const DEFAULT_OUTLET_SERVICE: &str = "sse";
pub const OUTLET_ATTEMPTS_DEFAULT: u32 = 3;
pub const OUTLET_ATTEMPTS_MAX: u32 = 10;
pub const OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT: u64 = 5_000;
pub const OUTLET_BACKOFF_BASE_MS_DEFAULT: u64 = 200;
pub const OUTLET_FLUSH_TIMEOUT_MS_DEFAULT: u64 = 250;
pub const OUTLET_CHANNEL_CAPACITY_DEFAULT: usize = 256;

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
#[derive(Clone, Debug, PartialEq, Serialize)]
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

impl<'de> Deserialize<'de> for CallbackBody {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct RawCallbackBody {
            v: u8,
            agent_id: String,
            interface_id: String,
            #[serde(default)]
            message_id: Option<String>,
            outcome: Outcome,
            #[serde(default)]
            reply_text: Option<String>,
            #[serde(default)]
            error: Option<String>,
            #[serde(flatten)]
            extra: Map<String, Value>,
        }

        let mut raw = RawCallbackBody::deserialize(deserializer)?;
        // Delivered callbacks already carry an LLM provider `generationId` inside
        // `extra` (from `settler.rs`). Only promote `generationId` into the push
        // identifier when legacy `messageId` is absent so both shapes coexist
        // cleanly without clobbering `extra["generationId"]`.
        let message_id = match raw.message_id {
            Some(id) => id,
            None => match raw.extra.remove("generationId") {
                Some(Value::String(id)) => id,
                Some(_) => {
                    return Err(serde::de::Error::custom(
                        "generationId must be a string when messageId is absent",
                    ));
                }
                None => return Err(serde::de::Error::missing_field("messageId")),
            },
        };
        Ok(Self {
            v: raw.v,
            agent_id: raw.agent_id,
            interface_id: raw.interface_id,
            message_id,
            outcome: raw.outcome,
            reply_text: raw.reply_text,
            error: raw.error,
            extra: raw.extra,
        })
    }
}

impl CallbackBody {
    /// Per-push generation identifier (temporary accessor during the expand phase).
    pub fn generation_id(&self) -> &str {
        &self.message_id
    }

    pub fn delivered(envelope: &Envelope, reply_text: String, extra: Map<String, Value>) -> Self {
        Self {
            v: 1,
            agent_id: envelope.agent_id().to_owned(),
            interface_id: envelope.interface_id().to_owned(),
            message_id: envelope.generation_id().to_owned(),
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
            message_id: envelope.generation_id().to_owned(),
            outcome: Outcome::FailedDeterministic,
            reply_text: None,
            error: Some(error.into()),
            extra: Map::new(),
        }
    }
}

/// Validates an outlet service slug against `^[a-z0-9][a-z0-9_-]{0,63}$`.
pub fn is_valid_service_slug(service: &str) -> bool {
    let bytes = service.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first_ok = matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9');
    first_ok
        && bytes[1..]
            .iter()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
}

fn non_empty_str_param<'a>(params: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn sse_outlet_id<'a>(service: &str, params: &'a Map<String, Value>) -> Option<&'a str> {
    if service != DEFAULT_OUTLET_SERVICE {
        return None;
    }
    non_empty_str_param(params, "outletId")
}

/// Wire descriptor carried on Envelopes and PromptSubmissions (`outlet: { service, target? }`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OutletDescriptor {
    pub service: String,
    #[serde(default)]
    pub target: Map<String, Value>,
}

impl Default for OutletDescriptor {
    fn default() -> Self {
        Self::default_sse()
    }
}

impl OutletDescriptor {
    pub fn default_sse() -> Self {
        Self {
            service: DEFAULT_OUTLET_SERVICE.to_owned(),
            target: Map::new(),
        }
    }

    pub fn sse_with_id(id: impl Into<String>) -> Self {
        let mut target = Map::new();
        target.insert("outletId".into(), Value::String(id.into()));
        Self {
            service: DEFAULT_OUTLET_SERVICE.to_owned(),
            target,
        }
    }

    pub fn outlet_id(&self) -> Option<&str> {
        sse_outlet_id(&self.service, &self.target)
    }

    pub fn to_target(&self) -> OutletTarget {
        OutletTarget {
            service: self.service.clone(),
            params: self.target.clone(),
        }
    }
}

/// Service selection and service-specific routing parameters passed to `OutletService`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutletTarget {
    pub service: String,
    #[serde(default)]
    pub params: Map<String, Value>,
}

impl OutletTarget {
    pub fn new(service: impl Into<String>, params: Map<String, Value>) -> Self {
        Self {
            service: service.into(),
            params,
        }
    }

    pub fn sse(outlet_id: impl Into<String>) -> Self {
        let mut params = Map::new();
        params.insert("outletId".into(), Value::String(outlet_id.into()));
        Self {
            service: DEFAULT_OUTLET_SERVICE.to_owned(),
            params,
        }
    }

    pub fn callback() -> Self {
        Self {
            service: "callback".into(),
            params: Map::new(),
        }
    }

    pub fn str_param(&self, key: &str) -> Option<&str> {
        non_empty_str_param(&self.params, key)
    }

    pub fn outlet_id(&self) -> Option<&str> {
        sse_outlet_id(&self.service, &self.params)
    }
}

/// Per-attempt identity and policy passed when opening a stream.
/// Carries `attempt_id` (not `message_id`) so intermediate deltas correlate by
/// attempt while terminal delivery uses `CallbackBody.message_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamOpen {
    pub agent_id: String,
    pub session_id: String,
    pub interface_id: String,
    pub attempt_id: String,
    pub target: OutletTarget,
    pub envelope_report_plan: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolEvent {
    pub name: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Ordered non-terminal stream frames emitted during generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutletEvent {
    Delta(String),
    Reasoning(String),
    Tool(ToolEvent),
    Plan(PlanEvent),
}

impl OutletEvent {
    pub fn kind_tag(&self) -> &'static str {
        match self {
            Self::Delta(_) => "delta",
            Self::Reasoning(_) => "reasoning",
            Self::Tool(_) => "tool",
            Self::Plan(_) => "plan",
        }
    }
}

/// Classified outlet failure modes for Drain settlement and rolling deploys.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OutletError {
    #[error("unknown outlet service {service:?}")]
    UnknownService { service: String },
    #[error("permanent outlet failure ({code}): {reason}")]
    Permanent { code: &'static str, reason: String },
    #[error("retryable outlet failure: {reason}")]
    Retryable { reason: String },
    #[error("outlet delivery exhausted after {attempts} attempts: {last}")]
    Exhausted { attempts: u32, last: String },
    #[error("outlet operation cancelled")]
    Cancelled,
}

impl OutletError {
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable { .. } | Self::Exhausted { .. })
    }

    pub fn is_permanent(&self) -> bool {
        matches!(self, Self::Permanent { .. })
    }
}

/// Result of terminal delivery.
#[derive(Clone, Debug, PartialEq)]
pub struct TerminalReceipt {
    pub canonical: Option<CallbackBody>,
    pub external_id: Option<String>,
    pub dropped_events: u64,
    pub terminal_attempts: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OutletCapabilities {
    pub settle_on_exhausted: bool,
}

/// Operator policy shared across services in `OutletRegistry`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamKnobs {
    pub report_plan_enabled: bool,
    pub attempts: u32,
    pub attempt_timeout: Duration,
    pub backoff_base: Duration,
    pub flush_timeout: Duration,
    pub channel_capacity: usize,
}

impl Default for StreamKnobs {
    fn default() -> Self {
        Self {
            report_plan_enabled: true,
            attempts: OUTLET_ATTEMPTS_DEFAULT,
            attempt_timeout: Duration::from_millis(OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT),
            backoff_base: Duration::from_millis(OUTLET_BACKOFF_BASE_MS_DEFAULT),
            flush_timeout: Duration::from_millis(OUTLET_FLUSH_TIMEOUT_MS_DEFAULT),
            channel_capacity: OUTLET_CHANNEL_CAPACITY_DEFAULT,
        }
    }
}

impl StreamKnobs {
    pub fn effective_report_plan(&self, envelope_ask: Option<bool>) -> bool {
        self.report_plan_enabled && envelope_ask.unwrap_or(true)
    }

    /// Maximum time the flush + retry/backoff ladder can occupy when every
    /// intermediate flush and terminal attempt hits its timeout.
    pub fn worst_case(&self) -> Duration {
        let attempts = self.attempts.max(1);
        let shift = (attempts - 1).min(30);
        let backoff_steps = (1u32 << shift) - 1;
        self.flush_timeout
            .saturating_add(self.attempt_timeout.saturating_mul(attempts))
            .saturating_add(self.backoff_base.saturating_mul(backoff_steps))
    }
}

/// Operator-registered drop-in outlet service.
pub trait OutletService: Send + Sync {
    fn name(&self) -> &str;
    fn capabilities(&self) -> OutletCapabilities {
        OutletCapabilities::default()
    }
    fn validate_target(&self, target: &OutletTarget) -> Result<(), OutletError>;
    fn open_sink<'a>(
        &'a self,
        open: &'a StreamOpen,
    ) -> BoxFuture<'a, Result<Box<dyn OutletSink>, OutletError>>;
}

/// Narrow sequential backend seam driven exclusively by `OutletStream`'s pump task.
pub trait OutletSink: Send {
    fn send<'a>(&'a mut self, event: OutletEvent) -> BoxFuture<'a, Result<(), OutletError>>;
    /// Executes one single terminal delivery attempt (no retry loop inside backends).
    fn finish<'a>(
        &'a mut self,
        body: &'a CallbackBody,
    ) -> BoxFuture<'a, Result<TerminalReceipt, OutletError>>;
    fn abort(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}
