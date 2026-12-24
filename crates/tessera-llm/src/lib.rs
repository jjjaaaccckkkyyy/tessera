//! LLM transport, provider clients, and generic `AgentRun` runtime.
//!
//! This crate is the sole contact point for `rig-core` and `rig-agent` in the
//! workspace (ADR-0003). Everything above it works with plain Tessera types
//! (`GenSpec`, `GenOutcome`, `GenError`, `Turn`, `PendingCall`, `RunSession`,
//! `TurnPolicy`) and never imports Rig.

pub mod isoquant;
pub mod prompt_cache;
pub mod providers;
pub mod runner;
pub mod session;
mod watchdog;
mod wire;

use std::time::Duration;

use serde_json::{Value, json};
pub use tessera_core::effort::{Effort, ParseEffortError};
pub use tessera_core::envelope::{ProviderRouting, RouteService};
pub use tessera_core::types::{
    CostDetails, InferenceTurnReport, ToolCallReport, TurnToolCall, Usage,
};

pub use isoquant::{
    DEFAULT_ISOQUANT_BASE_URL, Isoquant, IsoquantConfig, IsoquantModelPricing, IsoquantPricing,
    PROVIDER_NAME as ISOQUANT_PROVIDER_NAME, default_isoquant_pricing, estimate_cost,
    estimate_cost_details, parse_models_pricing,
};
pub use prompt_cache::{
    PromptCacheAnchors, apply_prompt_cache_breakpoints, supports_explicit_cache_control,
};
pub use providers::{LlmClient, OpenRouterConfig};
pub use runner::{
    BeforeModelCtx, BeforeModelDecision, PendingCall, ToolBatchCtx, ToolBatchDecision, TurnPolicy,
};
pub use session::{BYTES_PER_TOKEN, COMPACTION_MARKER, RunSession, TranscriptSnapshot};

/// Who spoke one message of the assembled stack: a system level, or a
/// replayed turn of Agent context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    System,
    User,
    Assistant,
}

/// One ordered message of the assembled stack.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Turn {
    pub role: Role,
    pub text: String,
}

impl Turn {
    pub fn system(text: impl Into<String>) -> Self {
        Self {
            role: Role::System,
            text: text.into(),
        }
    }

    pub fn user(text: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            text: text.into(),
        }
    }

    pub fn assistant(text: impl Into<String>) -> Self {
        Self {
            role: Role::Assistant,
            text: text.into(),
        }
    }
}

/// One OpenAI-compatible multimodal user content part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UserContentPart {
    Text { text: String },
    ImageUrl { url: String },
    File { filename: String, file_data: String },
}

impl UserContentPart {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text { text: text.into() }
    }

    pub fn to_wire_json(&self) -> Value {
        match self {
            Self::Text { text } => json!({ "type": "text", "text": text }),
            Self::ImageUrl { url } => json!({
                "type": "image_url",
                "image_url": { "url": url }
            }),
            Self::File {
                filename,
                file_data,
            } => json!({
                "type": "file",
                "file": {
                    "filename": filename,
                    "file_data": file_data
                }
            }),
        }
    }
}

/// Everything one generation needs, already resolved against operator
/// defaults and ceilings.
#[derive(Clone, Debug)]
pub struct GenSpec {
    /// The service this leg sends to.
    pub service: RouteService,
    /// Model slug, e.g. `anthropic/claude-sonnet-4.5` for OpenRouter or
    /// `glm-5.3-flash` for Isoquant.
    pub model: String,
    /// The full ordered stack: system levels, replayed exchanges, ambient.
    pub messages: Vec<Turn>,
    /// The incoming human message, before steering and tool rounds.
    pub prompt: String,
    /// Optional multimodal content parts for the incoming human message.
    /// When non-empty, these replace `prompt` on the wire verbatim.
    pub prompt_parts: Vec<UserContentPart>,
    /// `None` omits `temperature` on the wire (route `temperature: null`).
    pub temperature: Option<f64>,
    /// `None` omits `max_tokens` on the wire (route `maxOutputTokens: null`).
    pub max_output_tokens: Option<u64>,
    /// `None` leaves reasoning to the model's default (route `effort: null`).
    pub effort: Option<Effort>,
    pub routing: ProviderRouting,
    /// Maximum gap between text, reasoning or tool argument fragments.
    pub idle: Duration,
    /// Optional OpenRouter sticky-routing session identifier.
    pub session_id: Option<String>,
    /// Optional prefix-caching breakpoint anchors for supported OpenRouter models.
    pub cache_anchors: Option<PromptCacheAnchors>,
}

/// A streamed fragment, handed to the caller as it lands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delta<'a> {
    Text(&'a str),
    Reasoning(&'a str),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GenOutcome {
    pub text: String,
    pub reasoning: String,
    pub usage: Usage,
    /// Every model step's usage in turn order, terminal turn last.
    pub usage_steps: Vec<Usage>,
    /// Per-turn timing, routing, and usage records in turn order.
    pub inference_turns: Vec<InferenceTurnReport>,
    /// The upstream provider OpenRouter routed to, when it reports one.
    pub upstream_provider: Option<String>,
    /// How many substantive tool turns the loop ran.
    pub tool_turns: u64,
    /// Every executed call in turn order, across all tool turns.
    pub tool_calls: Vec<ToolCallReport>,
    /// The terminal turn's provider response id, when reported.
    pub generation_id: Option<String>,
    /// The model the wire reported serving the terminal turn, when named.
    pub served_model: Option<String>,
    /// The transport request id the provider reported, when sent.
    pub request_id: Option<String>,
}

/// Executed tool-loop progress carried across fallback legs so the next route
/// replays answered rounds as messages instead of re-executing tool calls.
#[derive(Debug, Default)]
pub struct LoopResume {
    pub(crate) history: Option<TranscriptSnapshot>,
    pub reasoning: String,
    pub tool_turns: u64,
    pub tool_calls: Vec<ToolCallReport>,
    /// Accumulated tool-output bytes against the per-attempt context budget.
    pub tool_budget_used: u64,
    /// Executed tool rounds so far: the step bound spans fallback legs.
    pub steps: u64,
    /// Billed model steps so far: recorded when the leg fails retryably so
    /// the next leg bills only its own turns.
    pub usage_steps: Vec<Usage>,
    /// Per-turn timing, routing, and usage records before a resumable failure.
    pub inference_turns: Vec<InferenceTurnReport>,
    /// Next monotonic turn index to assign across resumed fallback legs.
    pub next_turn_index: u64,
    /// Transcript length recorded at the start of the previous model turn.
    pub prev_transcript_len: usize,
}

impl LoopResume {
    pub fn with_steering(spec: &GenSpec, turns: &[Turn]) -> Self {
        Self {
            history: Some(TranscriptSnapshot::new(spec, turns)),
            ..Self::default()
        }
    }

    /// Tool calls executed in rounds prior to a resumable failure.
    pub fn tool_calls(&self) -> &[ToolCallReport] {
        &self.tool_calls
    }

    /// Drain billed model steps recorded before a resumable failure so the
    /// next fallback leg bills only its own turns.
    pub fn take_usage_steps(&mut self) -> Vec<Usage> {
        std::mem::take(&mut self.usage_steps)
    }

    /// Drain per-turn inference reports recorded before a resumable failure.
    pub fn take_inference_turns(&mut self) -> Vec<InferenceTurnReport> {
        std::mem::take(&mut self.inference_turns)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum GenError {
    /// The idle watchdog fired: no text, reasoning or tool arguments for this long.
    #[error("model stream idle for {0:?}")]
    Idle(Duration),
    #[error("provider failure (retryable: {retryable}): {message}")]
    Provider { message: String, retryable: bool },
    /// A retryable failure after tool rounds ran: the failed leg's progress
    /// rides along so the fallback leg resumes instead of restarting.
    #[error("retryable failure after {tool_turns} tool turns: {message}")]
    Resume {
        message: String,
        tool_turns: u64,
        resume: LoopResume,
    },
}

impl GenError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Idle(_) => true,
            Self::Provider { retryable, .. } => *retryable,
            Self::Resume { .. } => true,
        }
    }

    /// The carried progress when this is a resumable failure, `None`
    /// otherwise. Consumes the error; non-resumable failures carry nothing.
    pub fn into_resume(self) -> Option<LoopResume> {
        match self {
            Self::Resume { resume, .. } => Some(resume),
            _ => None,
        }
    }
}
