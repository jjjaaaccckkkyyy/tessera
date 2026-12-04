//! Generation: the only module that talks to rig (ADR-0003).
//!
//! Everything outside this module sees plain Tessera types ([`GenSpec`],
//! [`GenOutcome`], [`GenError`], [`Effort`]) so the inference leg can be
//! swapped without touching intake, drain, outlet, or store code. The rig
//! version is pinned exactly in the workspace manifest.

mod effort;
pub mod fetch;
pub mod fetch_retry;
pub mod inflight;
pub mod isoquant;
pub mod mcp;
mod openrouter;
pub mod plan;
mod prompt_source;
pub mod prompts;
mod resolve;
pub mod search;
pub mod search_providers;
pub mod shrink;
pub mod summarize;
mod tools;
mod watchdog;
use std::time::Duration;

pub use crate::envelope::{ProviderRouting, RouteService};
pub use crate::observability::PromptSourceKind;
pub use effort::{Effort, ParseEffortError};
pub use isoquant::{
    CostDetails, DEFAULT_ISOQUANT_BASE_URL, IsoquantConfig, IsoquantModelPricing, IsoquantPricing,
    default_isoquant_pricing, estimate_cost, estimate_cost_details,
};
pub use openrouter::OpenRouterConfig;
pub use prompt_source::{
    PromptServingConfig, PromptSource, ResolvedCore, ResolvedDynamic, ResolvedIdentity,
    ResolvedPersona, ResolvedPrompts, ResolvedToolsGuide,
};
pub use resolve::{
    EffectiveBounds, GenerationConfig, RECURSION_FLOOR, Resolved, ResolvedRoute, resolve,
    resolve_effort,
};

pub use fetch::FetchConfig;
pub use inflight::{
    COMPACTION_INSTRUCTIONS, COMPACTION_MARKER, COMPACTION_MAX_OUTPUT_TOKENS,
    COMPACTION_MAX_SUMMARY_BYTES, COMPACTION_TIMEOUT, DEFAULT_COMPACTION_THRESHOLD_BYTES,
    compaction_prefix, compaction_records, transcript_bytes, valid_summary,
};
pub use search::SearchConfig;
pub use summarize::{SUMMARY_INSTRUCTIONS, SummaryRoute, ToolResultSummarizer};
pub use tools::{
    CallOutcome, ToolCall, ToolExecutor, ToolOutcome, ToolShrinkTelemetry, ToolSpec,
    error_observation,
};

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
    /// The service this leg sends to.
    pub service: RouteService,
    /// Model slug, e.g. `anthropic/claude-sonnet-4.5` for OpenRouter or
    /// `glm-5.3-flash` for Isoquant.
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
    /// The cost rode the operator's Isoquant pricing instead of a provider
    /// report, like the source `costEstimated` leg flag.
    pub cost_estimated: bool,
    /// The provider's routing metadata object (`strategy`, `region`,
    /// `endpoints`, ...), when the wire reported one. Trace-only, like the
    /// source `openRouterInferenceMetadata` capture.
    pub router_metadata: Option<serde_json::Value>,
    /// The span-attribute breakdown behind `cost_usd`: a measured `{total}`
    /// or an estimated `{input, output, input_cache_read?}`, like the source
    /// `generation-cost.ts` detail members. Trace-only: the settled record
    /// keeps the summed cost.
    pub cost_details: Option<isoquant::CostDetails>,
}

/// One executed tool call's report for the delivered outcome: the
/// model-facing tool name, whether the call failed, the raw error message
/// when it did, the call's own execution latency in milliseconds, the
/// result count, and the serving dialect (search provider slug / MCP server
/// id, search ladder tier, escalated serving mode) — the source
/// `ToolExecutionReport` (`tool`, `latencyMs`, `resultCount`, `ok`,
/// `error`, plus `provider` / `tier` / `servedMode` when the ring names
/// them). The fetch stats object stays schema-only, like the source: no
/// ring populates it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolCallReport {
    pub tool: String,
    pub ok: bool,
    pub error: Option<String>,
    pub latency_ms: u64,
    pub result_count: usize,
    pub provider: Option<String>,
    pub tier: Option<Vec<String>>,
    pub served_mode: Option<String>,
    /// The `web_fetch` chain telemetry, `None` for every other tool. Rides
    /// the outlet report as the source `fetch` dialect object; every field
    /// stays optional, so the outlet contract never breaks.
    pub fetch: Option<fetch::FetchCallStats>,
    /// The model-facing call arguments as JSON, for the trace span input.
    pub input: Option<String>,
    /// The shrink the ring applied to an over-cap result, `None` when the
    /// result fit. Trace-only, like the source `ToolExecutionIo` member:
    /// the outlet report carries counts, never result bytes.
    pub shrink: Option<ToolShrinkTelemetry>,
    /// The search ask features the call ran under, `None` outside
    /// `web_search`. Trace-only.
    pub ask: Option<Vec<String>>,
    /// The answered observation text, for the trace span output. The outlet
    /// report carries counts and errors, never result bytes.
    pub output: String,
    /// The loop iteration that executed the call, so the trace groups one
    /// round's member spans under one round parent.
    pub round_index: u64,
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
    /// The model the wire reported serving the terminal turn, when it named
    /// one (the SSE `model` field on both services).
    pub served_model: Option<String>,
    /// The transport request id the provider reported, when it sent one
    /// (HTTP header or SDK metadata, per-leg attribution).
    pub request_id: Option<String>,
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
    /// In-flight compaction beside tool execution (default off): an
    /// over-threshold transcript summarizes older rounds through the same
    /// route's model before the next request.
    pub compaction_enabled: bool,
    /// Serialized transcript content bytes that trigger a compaction check.
    pub compaction_threshold_bytes: u64,
}

#[derive(Clone)]
pub struct Generator {
    inner: openrouter::Client,
}

/// The tool-using generation's inputs, bundled so `generate_with_tools` and
/// `generate_with_tools_resumed` stay under the argument limit. The delta
/// callback rides separately so it keeps its original `impl Trait` bound.
/// Public because the integration tests drive `generate_with_tools` from
/// outside the crate.
pub struct GenerateWithToolsParams<'a, E, B> {
    pub spec: &'a GenSpec,
    pub tools: &'a [ToolSpec],
    pub executor: &'a E,
    pub limits: LoopLimits,
    pub boundary: Option<&'a mut B>,
    pub hook: &'a dyn plan::PlanHook,
}
impl Generator {
    pub fn openrouter(config: OpenRouterConfig) -> Self {
        Self {
            inner: openrouter::Client::new(config),
        }
    }

    /// Serve Isoquant legs through the same driver at the Isoquant base URL.
    /// A generator without this fails every Isoquant leg closed, like an
    /// OpenRouter leg without its key.
    pub fn with_isoquant(mut self, config: IsoquantConfig) -> Self {
        self.inner = self.inner.with_isoquant(&config);
        self
    }

    /// Stream one completion for `spec`, handing every fragment to `on_delta`.
    pub async fn generate(
        &self,
        spec: &GenSpec,
        on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>> {
        self.inner.generate(spec, on_delta).await
    }

    /// Stream one tool-using completion: each turn offers the bound tools,
    /// executes the model's calls through `executor` (failures ride back as
    /// error observations), drains `boundary` after every tool round so its
    /// turns ride the next request, and replays until the model answers with
    /// text or `limits.max_steps` tool rounds run. With no tools this is
    /// `generate` and the boundary never runs.
    pub async fn generate_with_tools<E, B>(
        &self,
        params: GenerateWithToolsParams<'_, E, B>,
        on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>>
    where
        E: ToolExecutor,
        B: BetweenTurns,
    {
        let GenerateWithToolsParams {
            spec,
            tools,
            executor,
            limits,
            boundary,
            hook,
        } = params;
        self.inner
            .generate_loop(
                openrouter::GenerateLoopParams {
                    spec,
                    tools,
                    executor,
                    limits,
                    boundary,
                    hook,
                    resume: None,
                },
                on_delta,
            )
            .await
    }

    /// The fallback entry: `resume` carries a failed leg's executed rounds
    /// so this leg replays them as messages instead of re-executing. `None`
    /// starts a fresh attempt.
    pub async fn generate_with_tools_resumed<E, B>(
        &self,
        params: GenerateWithToolsParams<'_, E, B>,
        resume: Option<LoopResume>,
        on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>>
    where
        E: ToolExecutor,
        B: BetweenTurns,
    {
        let GenerateWithToolsParams {
            spec,
            tools,
            executor,
            limits,
            boundary,
            hook,
        } = params;
        self.inner
            .generate_loop(
                openrouter::GenerateLoopParams {
                    spec,
                    tools,
                    executor,
                    limits,
                    boundary,
                    hook,
                    resume,
                },
                on_delta,
            )
            .await
    }
}
