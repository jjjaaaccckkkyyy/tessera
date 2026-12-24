//! Tessera agent generation domain: composable turn policies, prompt serving,
//! route resolution, attachments, summarization, and plan hooks.
//!
//! [`Generator`] supplies Tessera's turn policies to the agent loop in
//! [`tessera_llm`], which owns the model providers and Rig runtime (ADR-0003).

pub mod attachments;
pub mod inflight;
pub mod plan;
mod policies;
mod prompt_source;
pub mod prompts;
mod resolve;
pub mod summarize;

pub use tessera_core::effort::{Effort, ParseEffortError};
pub use tessera_core::envelope::{ProviderRouting, RouteService};
pub use tessera_core::tools;
pub use tessera_core::tools::{
    CallOutcome, TaskGate, ToolCall, ToolExecutor, ToolOutcome, ToolShrinkTelemetry, ToolSpec,
    error_observation, tool_definitions_size,
};
pub use tessera_core::types::{
    InferenceTurnReport, PromptSourceKind, ToolCallReport, TurnToolCall, Usage,
};

pub use tessera_llm::isoquant;
pub use tessera_llm::prompt_cache;
pub use tessera_llm::{
    CostDetails, DEFAULT_ISOQUANT_BASE_URL, Delta, GenError, GenOutcome, GenSpec, Isoquant,
    IsoquantConfig, IsoquantModelPricing, IsoquantPricing, LlmClient, LoopResume, OpenRouterConfig,
    PromptCacheAnchors, Role, Turn, UserContentPart, apply_prompt_cache_breakpoints,
    default_isoquant_pricing, estimate_cost, estimate_cost_details, parse_models_pricing,
    supports_explicit_cache_control,
};

pub use attachments::{
    InvalidAttachmentError, RenderedUserContent, estimate_content_bytes, estimate_parts_bytes,
    render_user_content, sanitize_content_for_compaction,
};
pub use inflight::{
    BYTES_PER_TOKEN, COMPACTION_INSTRUCTIONS, COMPACTION_MARKER, COMPACTION_MAX_OUTPUT_TOKENS,
    COMPACTION_MAX_SUMMARY_BYTES, COMPACTION_TIMEOUT, DEFAULT_COMPACTION_THRESHOLD_BYTES,
    DEFAULT_INLINE_COMPACT_KEEP_MESSAGES, DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
    DEFAULT_INLINE_COMPACT_TIMEOUT_MS, DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
    compaction_instructions, compaction_target_words, valid_summary, valid_summary_for_budget,
};
pub use prompt_source::{
    PromptServingConfig, PromptSource, ResolvedCore, ResolvedDynamic, ResolvedIdentity,
    ResolvedPersona, ResolvedPrompts, ResolvedToolsGuide,
};
pub use resolve::{
    EffectiveBounds, GenerationConfig, RECURSION_FLOOR, Resolved, ResolvedRoute, resolve,
    resolve_effort,
};
pub use summarize::{SUMMARY_INSTRUCTIONS, SummaryRoute, ToolResultSummarizer};

/// Injected context between tool-loop turns: drained steering rides the next
/// model request. The loop calls it after every executed tool round; an
/// empty return is a silent no-op, and the single-shot path never calls it.
pub trait BetweenTurns: Send {
    fn between_turns(&mut self) -> impl Future<Output = Vec<Turn>> + Send;
}

/// The tool loop's bounds and inline compaction knobs.
#[derive(Clone, Debug)]
pub struct LoopLimits {
    /// Advisory suggested total; hint text only, never a stop.
    pub hint_turns: u64,
    /// Hard bound on executed tool rounds; exceeding it fails the attempt.
    pub max_steps: u64,
    /// In-flight compaction between tool rounds (default off).
    pub compaction_enabled: bool,
    /// Estimated transcript token threshold above which in-flight compaction triggers.
    pub compaction_token_threshold: u64,
    /// Minimum recent non-system messages kept verbatim when in-flight compaction runs.
    pub compaction_keep_messages: usize,
    /// Target summary token budget for inline compaction.
    pub compaction_summary_target_tokens: u64,
    /// Per-check timeout for auxiliary in-flight compaction inference in milliseconds.
    pub compaction_timeout_ms: u64,
    /// Optional dedicated compaction route(s); `None` reuses the reply route with
    /// `max_output_tokens = Some(8_000)`.
    pub compaction_routes: Option<Vec<ResolvedRoute>>,
}

impl Default for LoopLimits {
    fn default() -> Self {
        Self {
            hint_turns: 6,
            max_steps: RECURSION_FLOOR,
            compaction_enabled: false,
            compaction_token_threshold: DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
            compaction_keep_messages: DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
            compaction_summary_target_tokens: DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
            compaction_timeout_ms: DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
            compaction_routes: None,
        }
    }
}

/// Supplies Tessera's turn policies to the agent loop in [`LlmClient::run_agent`].
#[derive(Clone)]
pub struct Generator {
    client: LlmClient,
}

/// The tool-using generation's inputs.
pub struct GenerateWithToolsParams<'a, E, B> {
    pub spec: &'a GenSpec,
    pub tools: &'a [ToolSpec],
    pub executor: &'a E,
    pub task_gate: Option<&'a dyn TaskGate>,
    pub limits: LoopLimits,
    pub boundary: Option<&'a mut B>,
    pub hook: &'a dyn plan::PlanHook,
}

impl Generator {
    pub fn openrouter(config: OpenRouterConfig) -> Self {
        Self {
            client: LlmClient::openrouter(config),
        }
    }

    pub fn from_client(client: LlmClient) -> Self {
        Self { client }
    }

    /// Serve Isoquant legs through the same driver at the Isoquant base URL.
    pub fn with_isoquant(mut self, config: IsoquantConfig) -> Self {
        self.client = self.client.with_isoquant(&config);
        self
    }

    /// Stream one single-shot completion for `spec`.
    pub async fn generate(
        &self,
        spec: &GenSpec,
        on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>> {
        self.client.generate(spec, on_delta).await
    }

    /// Stream one tool-using completion with Tessera's composable turn policies.
    pub async fn generate_with_tools<E, B>(
        &self,
        params: GenerateWithToolsParams<'_, E, B>,
        on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>>
    where
        E: ToolExecutor,
        B: BetweenTurns,
    {
        self.generate_with_tools_resumed(params, None, on_delta)
            .await
    }

    /// Resumable fallback entry carrying executed rounds from a prior failed leg.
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
            task_gate,
            limits,
            boundary,
            hook,
        } = params;
        let mut policy =
            policies::TesseraTurnPolicy::new(tools, executor, task_gate, hook, boundary, limits);
        self.client
            .run_agent(spec, resume, &mut policy, on_delta)
            .await
    }
}
