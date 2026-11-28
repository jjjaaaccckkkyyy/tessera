//! Generation: the only module that talks to rig (ADR-0003).
//!
//! Everything outside this module sees plain Tessera types ([`GenSpec`],
//! [`GenOutcome`], [`GenError`], [`Effort`]) so the inference leg can be
//! swapped without touching intake, drain, outlet, or store code. The rig
//! version is pinned exactly in the workspace manifest.

mod effort;
pub mod fetch;
pub mod mcp;
mod openrouter;
pub mod plan;
mod prompt_source;
pub mod prompts;
mod resolve;
pub mod search;
pub mod search_providers;
mod tools;
mod watchdog;
use std::time::Duration;

pub use crate::envelope::ProviderRouting;
pub use crate::observability::PromptSourceKind;
pub use effort::{Effort, ParseEffortError};
pub use openrouter::OpenRouterConfig;
pub use prompt_source::{
    PromptServingConfig, PromptSource, ResolvedCore, ResolvedDynamic, ResolvedIdentity,
    ResolvedPersona, ResolvedPrompts,
};
pub use resolve::{EffectiveBounds, GenerationConfig, Resolved, resolve};

pub use fetch::FetchConfig;
pub use search::SearchConfig;
pub use tools::{CallOutcome, ToolCall, ToolExecutor, ToolOutcome, ToolSpec, error_observation};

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

/// Everything one generation needs, already resolved against operator
/// defaults and ceilings.
#[derive(Clone, Debug)]
pub struct GenSpec {
    /// OpenRouter model slug, e.g. `anthropic/claude-sonnet-4.5`.
    pub model: String,
    /// The full ordered stack: system levels, replayed exchanges, ambient.
    pub messages: Vec<Turn>,
    /// The incoming human message; always sent last.
    pub prompt: String,
    pub temperature: f64,
    pub max_output_tokens: u64,
    /// `None` leaves reasoning to the model's default.
    pub effort: Option<Effort>,
    pub routing: ProviderRouting,
    /// Idle watchdog window: the stream aborts when no content or reasoning
    /// arrives for this long.
    pub idle: Duration,
}

/// A streamed fragment, handed to the caller as it lands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delta<'a> {
    Text(&'a str),
    Reasoning(&'a str),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Usage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    /// Provider-cached input tokens, when the provider reports them.
    pub cached_input_tokens: Option<u64>,
}

/// One executed tool call's report for the delivered outcome: the
/// model-facing tool name, whether the call failed, the raw error message
/// when it did, and the call's own execution latency in milliseconds —
/// the source `ToolExecutionReport` core (`tool`, `ok`, `error`,
/// `latencyMs`). Provider, tier, and result-count dialects ride the rings'
/// own telemetry, not this loop-level report.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolCallReport {
    pub tool: String,
    pub ok: bool,
    pub error: Option<String>,
    pub latency_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GenOutcome {
    pub text: String,
    pub reasoning: String,
    pub usage: Usage,
    /// Every model step's usage in turn order, terminal turn last: the
    /// source bills every inference step, so the settled total sums all
    /// turns, not just the terminal one.
    pub usage_steps: Vec<Usage>,
    /// The upstream provider OpenRouter routed to, when it reports one.
    pub upstream_provider: Option<String>,
    /// How many tool turns the loop ran: turns that executed at least one
    /// model-requested call.
    pub tool_turns: u64,
    /// Every executed call in turn order, across all tool turns.
    pub tool_calls: Vec<ToolCallReport>,
    /// The terminal turn's provider response id (OpenRouter's `gen-...`
    /// generation id), when the provider reported one.
    pub generation_id: Option<String>,
}

/// Executed tool-loop progress carried across fallback legs: the answered
/// rounds replay as messages so the next route resumes where the failed one
/// stopped instead of re-executing its calls. Source parity:
/// `inference-runner.ts` pins the working route and resumes later calls with
/// the graph history intact.
#[derive(Debug, Default)]
pub struct LoopResume {
    pub(crate) history: Vec<rig_core::completion::Message>,
    pub(crate) reasoning: String,
    pub(crate) tool_turns: u64,
    pub(crate) tool_calls: Vec<ToolCallReport>,
    /// Accumulated tool-output bytes against the per-attempt context budget.
    pub(crate) tool_budget_used: u64,
    /// Executed tool rounds so far: the step bound spans fallback legs.
    pub(crate) steps: u64,
    /// Billed model steps so far: recorded when the leg fails retryably so
    /// the next leg bills only its own turns, like the source ledger.
    pub(crate) usage_steps: Vec<Usage>,
}

#[derive(Debug, thiserror::Error)]
pub enum GenError {
    /// The idle watchdog fired: no content or reasoning for this long.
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
/// Injected context between tool-loop turns: drained steering rides the next
/// model request. The loop calls it after every executed tool round; an
/// empty return is a silent no-op, and the single-shot path never calls it.
pub trait BetweenTurns: Send {
    fn between_turns(&mut self) -> impl Future<Output = Vec<Turn>> + Send;
}
/// The tool loop's two bounds, kept distinct like the source: the advisory
/// suggestion rides the ambient hint only, while the hard step bound fails
/// the attempt past it. Registration-only and working-line-only batches
/// consume neither.
#[derive(Clone, Copy, Debug)]
pub struct LoopLimits {
    /// Advisory suggested total; hint text only, never a stop.
    pub hint_turns: u64,
    /// Hard bound on executed tool rounds; exceeding it fails the attempt.
    pub max_steps: u64,
}

#[derive(Clone)]
pub struct Generator {
    inner: openrouter::Client,
}

impl Generator {
    pub fn openrouter(config: OpenRouterConfig) -> Self {
        Self {
            inner: openrouter::Client::new(config),
        }
    }

    /// Stream one completion for `spec`, handing every fragment to `on_delta`.
    pub async fn generate(
        &self,
        spec: &GenSpec,
        on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, GenError> {
        self.inner.generate(spec, on_delta).await
    }

    /// Stream one tool-using completion: each turn offers the bound tools,
    /// executes the model's calls through `executor` (failures ride back as
    /// error observations), drains `boundary` after every tool round so its
    /// turns ride the next request, and replays until the model answers with
    /// text or `limits.max_steps` tool rounds run. With no tools this is
    /// `generate` and the boundary never runs.
    pub async fn generate_with_tools(
        &self,
        spec: &GenSpec,
        tools: &[ToolSpec],
        executor: &impl ToolExecutor,
        limits: LoopLimits,
        boundary: Option<&mut impl BetweenTurns>,
        hook: &dyn plan::PlanHook,
        mut on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, GenError> {
        self.inner
            .generate_loop(
                spec,
                tools,
                executor,
                limits,
                boundary,
                hook,
                None,
                &mut on_delta,
            )
            .await
    }

    /// The fallback entry: `resume` carries a failed leg's executed rounds
    /// so this leg replays them as messages instead of re-executing. `None`
    /// starts a fresh attempt.
    pub async fn generate_with_tools_resumed(
        &self,
        spec: &GenSpec,
        tools: &[ToolSpec],
        executor: &impl ToolExecutor,
        limits: LoopLimits,
        boundary: Option<&mut impl BetweenTurns>,
        hook: &dyn plan::PlanHook,
        resume: Option<LoopResume>,
        mut on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, GenError> {
        self.inner
            .generate_loop(
                spec,
                tools,
                executor,
                limits,
                boundary,
                hook,
                resume,
                &mut on_delta,
            )
            .await
    }
}
