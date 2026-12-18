//! OpenRouter over rig's OpenAI-compatible chat driver, plus the tool loop.
//!
//! The loop is plain multi-turn chat: each turn offers the bound tools,
//! streams under the idle watchdog, executes the model's calls through a
//! [`ToolExecutor`], and replays results as `tool` messages. Failures never
//! fail generation — the executor renders them as error observations and
//! the turn continues.

use futures::future::join_all;
use std::time::Duration;

use rig_core::catalog::{ModelFacts, ModelSpec};
use rig_core::completion::message::Reasoning;
use rig_core::completion::{
    AssistantContent, AssistantMessage, CompletionRequest, Message, ToolDefinition,
};
use rig_core::driver::Model;
use rig_core::error::EncodeError;
use rig_core::error::ProviderError;
use rig_core::message::{CallId, ToolCall as RigToolCall, ToolName};
use rig_core::providers::openai::wire::{Chat, OPENROUTER};
use rig_core::providers::openai::{OpenAI, OpenAIConfig};
use rig_core::providers::openrouter::extension::OpenRouterExt;
use rig_core::providers::registry::ProviderId;
use rig_core::wire::{Body, Descriptor, Encoded, Mode, Wire};

use serde_json::{Value, json};

use super::RouteService;
use super::plan::PlanHook;
use super::tools::{ToolCall, ToolExecutor, ToolOutcome, ToolSpec};
use super::{
    BetweenTurns, Delta, GenError, GenOutcome, GenSpec, Role, Usage, isoquant::IsoquantConfig,
    watchdog,
};

/// rig's own stall timer. SSE keepalive comments reset it, so it is only a
/// last-resort backstop; [`GenSpec::idle`] is the real watchdog.
const DEFAULT_STALL_BACKSTOP: Duration = Duration::from_secs(300);
/// The per-attempt tool-context budget: accumulated tool output past this
/// clamps into a budget-naming error observation. Source parity:
/// `toolset/turn.ts` `TOOL_CONTEXT_MAX_BYTES`.
const TOOL_CONTEXT_MAX_BYTES: u64 = 1_048_576;
/// Internal sentinel replaced by `TesseraWire` with exact multimodal content
/// parts (`UserContentPart::to_wire_json`) right before HTTP transmission.
const PROMPT_PARTS_SENTINEL: &str = "\u{0000}__TESSERA_PROMPT_PARTS__";

/// Wrapper around rig's OpenAI Chat Completions wire that splices exact
/// multimodal content parts, injects transient `<system-reminder>` turn hints,
/// attaches route-gated OpenRouter `cache_control` breakpoints, and adds
/// OpenRouter `session_id` sticky routing right before HTTP transmission.
#[derive(Clone, Debug)]
struct TesseraWire {
    inner: Chat,
    service: RouteService,
    model: String,
    prompt_parts: Option<Vec<Value>>,
    turn_hint: Option<String>,
    session_id: Option<String>,
    cache_anchors: Option<super::PromptCacheAnchors>,
}

impl Wire for TesseraWire {
    type Op = <Chat as Wire>::Op;
    type Payload = <Chat as Wire>::Payload;
    type Frame = <Chat as Wire>::Frame;
    type Event = <Chat as Wire>::Event;
    type Decoder<'id> = <Chat as Wire>::Decoder<'id>;
    type Reassembler = <Chat as Wire>::Reassembler;

    fn describe(&self) -> Descriptor<'_> {
        self.inner.describe()
    }

    fn encode(&self, request: CompletionRequest, mode: Mode) -> Result<Encoded, EncodeError> {
        let mut encoded = self.inner.encode(request, mode)?;
        let needs_cache = self.cache_anchors.is_some()
            && super::supports_explicit_cache_control(self.service, &self.model);
        let needs_session = self.service == RouteService::OpenRouter && self.session_id.is_some();
        if (self.prompt_parts.is_some() || self.turn_hint.is_some() || needs_cache || needs_session)
            && let Body::Bytes(bytes) = encoded.request.body_mut()
            && let Ok(mut body) = serde_json::from_slice::<Value>(bytes)
        {
            if let Some(parts) = &self.prompt_parts {
                patch_prompt_parts(&mut body, parts);
            }
            if let Some(hint) = &self.turn_hint {
                patch_turn_hint(&mut body, hint);
            }
            if needs_cache
                && let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut)
            {
                super::apply_prompt_cache_breakpoints(
                    messages,
                    self.service,
                    &self.model,
                    self.cache_anchors,
                );
            }
            if needs_session
                && let Some(session_id) = &self.session_id
                && let Some(map) = body.as_object_mut()
            {
                map.insert("session_id".into(), Value::String(session_id.clone()));
            }
            if let Ok(serialized) = serde_json::to_vec(&body) {
                *bytes = serialized;
            }
        }
        Ok(encoded)
    }

    fn decoder<'id>(&self) -> Self::Decoder<'id> {
        self.inner.decoder()
    }

    fn reassembler(&self) -> Self::Reassembler {
        self.inner.reassembler()
    }
}

fn patch_prompt_parts(body: &mut Value, parts: &[Value]) {
    let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) else {
        return;
    };
    for message in messages {
        if message.get("role").and_then(Value::as_str) != Some("user") {
            continue;
        }
        let Some(content) = message.get_mut("content") else {
            continue;
        };
        if content.as_str() == Some(PROMPT_PARTS_SENTINEL) {
            *content = Value::Array(parts.to_vec());
            return;
        }
        if let Some(arr) = content.as_array_mut()
            && let Some(pos) = arr.iter().position(|item| {
                item.get("type").and_then(Value::as_str) == Some("text")
                    && item.get("text").and_then(Value::as_str) == Some(PROMPT_PARTS_SENTINEL)
            })
        {
            arr.splice(pos..=pos, parts.iter().cloned());
            return;
        }
    }
}

fn patch_turn_hint(body: &mut Value, hint: &str) {
    let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) else {
        return;
    };
    if let Some(last) = messages.last_mut()
        && last.get("role").and_then(Value::as_str) == Some("user")
    {
        let Some(content) = last.get_mut("content") else {
            return;
        };
        match content {
            Value::String(text) => {
                let owned = std::mem::take(text);
                *content = json!([
                    { "type": "text", "text": owned },
                    { "type": "text", "text": hint }
                ]);
            }
            Value::Array(parts) => {
                parts.push(json!({ "type": "text", "text": hint }));
            }
            _ => {
                *content = json!([{ "type": "text", "text": hint }]);
            }
        }
    } else {
        messages.push(json!({ "role": "user", "content": hint }));
    }
}

#[derive(Clone, Debug)]
pub struct OpenRouterConfig {
    pub api_key: String,
    /// Defaults to `https://openrouter.ai/api/v1`. Tests point it at a local
    /// mock (`http://127.0.0.1:PORT`, no `/v1`).
    pub base_url: Option<String>,
    pub stall_backstop: Duration,
}
impl OpenRouterConfig {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: None,
            stall_backstop: DEFAULT_STALL_BACKSTOP,
        }
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }

    pub fn with_stall_backstop(mut self, backstop: Duration) -> Self {
        self.stall_backstop = backstop;
        self
    }
}

#[derive(Clone)]
pub(super) struct Client {
    openrouter: OpenAI,
    isoquant: Option<(OpenAI, super::isoquant::IsoquantPricing)>,
    stall_backstop: Duration,
}

/// The multi-turn tool loop's inputs, bundled so `generate_loop` stays under
/// the argument limit. The delta callback rides separately so it keeps its
/// original `impl Trait` bound.
pub(super) struct GenerateLoopParams<'a, E, B> {
    pub spec: &'a GenSpec,
    pub tools: &'a [ToolSpec],
    pub executor: &'a E,
    pub limits: super::LoopLimits,
    pub boundary: Option<&'a mut B>,
    pub hook: &'a dyn PlanHook,
    pub resume: Option<super::LoopResume>,
}
impl Client {
    pub(super) fn new(config: OpenRouterConfig) -> Self {
        let mut cfg = OpenAIConfig::with_key(&OPENROUTER, config.api_key);
        if let Some(url) = config.base_url {
            cfg = cfg.with_base_url(url);
        }
        Self {
            openrouter: cfg.client(),
            isoquant: None,
            stall_backstop: config.stall_backstop,
        }
    }

    /// Serve Isoquant legs through the same OpenAI-compatible driver at
    /// the Isoquant base URL. The wire already sends the output cap as
    /// `max_tokens`; the per-model facts below re-inject `reasoning_content`
    /// on outgoing assistant turns.
    pub(super) fn with_isoquant(mut self, config: &IsoquantConfig) -> Self {
        let mut cfg = OpenAIConfig::with_key(&OPENROUTER, config.api_key.clone());
        cfg = cfg.with_base_url(config.base_url.clone());
        self.isoquant = Some((cfg.client(), config.pricing.clone()));
        self
    }

    /// Facts binding one Isoquant model to its `reasoning_content` rebuild
    /// field, so multi-turn assistant history replays reasoning the way the
    /// source `isoquantBody` re-injection does. A declared vendor answers
    /// under any dialect name, and Isoquant ids never collide with
    /// OpenRouter slugs, so the bound spec cannot leak onto other legs.
    fn isoquant_facts(model: &str) -> ModelFacts {
        let facts = ProviderId::declare("isoquant").ok().map(|provider| {
            let mut spec = ModelSpec::new(provider, model);
            spec.compat = spec.compat.with_reasoning_field("reasoning_content");
            ModelFacts::new(std::sync::Arc::new(spec))
        });
        facts.unwrap_or_default()
    }

    /// A leg the generator cannot serve: an Isoquant route without its
    /// config fails closed, like an OpenRouter route without its key. The
    /// error is retryable so the responder falls back to the next route,
    /// mirroring a missing-credential request failure in the source.
    fn unservable(&self, spec: &GenSpec) -> Option<GenError> {
        (spec.service == RouteService::Isoquant && self.isoquant.is_none()).then(|| {
            GenError::Provider {
                message: format!("isoquant leg with no IsoquantConfig: {}", spec.model),
                retryable: true,
            }
        })
    }

    fn model(&self, spec: &GenSpec) -> Model<TesseraWire> {
        self.model_with_hint(spec, None)
    }

    fn model_with_hint(&self, spec: &GenSpec, turn_hint: Option<String>) -> Model<TesseraWire> {
        let base = match spec.service {
            RouteService::OpenRouter => self.openrouter.chat(spec.model.clone()),
            RouteService::Isoquant => {
                let (client, _) = self
                    .isoquant
                    .as_ref()
                    .expect("the unservable guard serves every Isoquant leg");
                let mut model = client.chat(spec.model.clone());
                model.wire = model.wire.with_facts(Self::isoquant_facts(&spec.model));
                model
            }
        };
        let prompt_parts = (!spec.prompt_parts.is_empty()).then(|| {
            spec.prompt_parts
                .iter()
                .map(super::UserContentPart::to_wire_json)
                .collect()
        });
        Model::new(
            TesseraWire {
                inner: base.wire,
                service: spec.service,
                model: spec.model.clone(),
                prompt_parts,
                turn_hint,
                session_id: spec.session_id.clone(),
                cache_anchors: spec.cache_anchors,
            },
            base.transport,
        )
        .with_idle_timeout(Some(self.stall_backstop.max(spec.idle)))
    }

    /// One turn's billed usage: the provider's reported cost wins; an
    /// Isoquant leg without one estimates from the operator pricing and
    /// marks it estimated. Unlisted models report tokens without cost.
    fn turn_usage(
        &self,
        spec: &GenSpec,
        response: &rig_core::completion::CompletionResponse,
    ) -> Usage {
        let measured = response.usage.cost.as_ref().map(|c| c.total);
        let mut details = measured.and_then(super::isoquant::CostDetails::measured);
        if spec.service == RouteService::Isoquant
            && measured.is_none()
            && let (Some(input), Some(output)) =
                (response.usage.input_tokens, response.usage.output_tokens)
        {
            let cached = response.usage.cached_input_tokens.unwrap_or(0);
            details = match &self.isoquant {
                Some((_, pricing)) => super::isoquant::estimate_cost_details(
                    pricing,
                    &spec.model,
                    input,
                    cached,
                    output,
                ),
                None => super::isoquant::estimate_cost_details(
                    &super::isoquant::default_isoquant_pricing(),
                    &spec.model,
                    input,
                    cached,
                    output,
                ),
            };
        }
        let router_metadata = response
            .raw
            .get("metadata")
            .filter(|metadata| metadata.is_object())
            .cloned();
        Usage {
            input_tokens: response.usage.input_tokens,
            output_tokens: response.usage.output_tokens,
            reasoning_tokens: response.usage.reasoning_tokens,
            cost_usd: details.as_ref().and_then(|details| details.total),
            cached_input_tokens: response.usage.cached_input_tokens,
            cost_estimated: measured.is_none()
                && details
                    .as_ref()
                    .is_some_and(|details| details.input.is_some() || details.output.is_some()),
            cost_details: details,
            router_metadata,
        }
    }

    /// The model the wire reported serving the turn, when it named one.
    fn served_model(response: &rig_core::completion::CompletionResponse) -> Option<String> {
        response
            .raw
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    pub(super) async fn generate(
        &self,
        spec: &GenSpec,
        mut on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>> {
        if let Some(unservable) = self.unservable(spec) {
            return Err(Box::new(unservable));
        }
        let mut stream = self
            .model(spec)
            .stream(request(spec, &[], &[]))
            .map_err(GenError::from)
            .map_err(Box::new)?;
        let (text, reasoning) = watchdog::drain(&mut stream, spec.idle, &mut on_delta).await?;
        let response = stream
            .finish()
            .await
            .map_err(GenError::from)
            .map_err(Box::new)?;
        let usage = self.turn_usage(spec, &response);
        let served_model = Self::served_model(&response);
        let request_id = response.provider_request_id.clone();
        Ok(GenOutcome {
            text,
            reasoning,
            usage: usage.clone(),
            usage_steps: vec![usage],
            upstream_provider: (spec.service == RouteService::OpenRouter)
                .then(|| response.extras_lossy::<OpenRouterExt>().provider)
                .flatten(),
            tool_turns: 0,
            tool_calls: Vec::new(),
            generation_id: response.origin.response_id,
            served_model,
            request_id,
        })
    }

    /// The in-flight compaction check after an executed round: an
    /// over-threshold transcript summarizes older rounds through the same
    /// route's model, and the history carries the summary instead of the
    /// replayed rounds. Gated checks return before any inference; only
    /// checks that reach inference trace.
    async fn maybe_compact(
        &self,
        history: &mut Vec<Message>,
        usage_steps: &mut Vec<super::Usage>,
        spec: &GenSpec,
        limits: &super::LoopLimits,
    ) {
        if !limits.compaction_enabled {
            return;
        }
        let Some(prefix) = super::inflight::compaction_prefix_with_keep(
            history,
            limits.compaction_token_threshold,
            limits.compaction_keep_messages,
        ) else {
            return;
        };
        let started = std::time::Instant::now();
        let (transcript_bytes, estimated_tokens) =
            super::inflight::estimate_transcript_tokens(history);
        let span = tracing::info_span!(
            "inflight-context-compaction",
            transcriptBytes = transcript_bytes,
            estimatedTokens = estimated_tokens,
            eligibleMessages = prefix,
        );
        let _guard = span.enter();
        let records = super::inflight::compaction_records(&history[..prefix]);
        let timeout = Duration::from_millis(limits.compaction_timeout_ms);
        let target_tokens = limits.compaction_summary_target_tokens;
        let instructions = super::inflight::compaction_instructions(target_tokens);
        let compaction_route = limits.compaction_routes.as_ref().and_then(|r| r.first());
        let summary_spec = match compaction_route {
            Some(route) => GenSpec {
                service: route.service,
                model: route.model.clone(),
                messages: vec![super::Turn::system(instructions)],
                prompt: records,
                prompt_parts: Vec::new(),
                temperature: route.temperature,
                max_output_tokens: route.max_output_tokens,
                effort: route.effort,
                routing: spec.routing.clone(),
                idle: timeout,
                session_id: None,
                cache_anchors: None,
            },
            None => GenSpec {
                service: spec.service,
                model: spec.model.clone(),
                messages: vec![super::Turn::system(instructions)],
                prompt: records,
                prompt_parts: Vec::new(),
                temperature: spec.temperature,
                max_output_tokens: Some(
                    crate::envelope::COMPACTION_INFERENCE_DEFAULT_MAX_OUTPUT_TOKENS,
                ),
                effort: spec.effort,
                routing: spec.routing.clone(),
                idle: timeout,
                session_id: None,
                cache_anchors: None,
            },
        };
        let summary = tokio::time::timeout(timeout, self.generate(&summary_spec, |_| {})).await;
        let text = summary
            .ok()
            .and_then(|outcome| outcome.ok())
            .map(|outcome| {
                usage_steps.push(outcome.usage.clone());
                outcome.text
            })
            .unwrap_or_default();
        if !super::inflight::valid_summary_for_budget(&text, target_tokens) {
            tracing::warn!(
                outcome = if started.elapsed() >= timeout {
                    "timeout"
                } else {
                    "invalid_summary"
                },
                "context compaction produced no usable summary; continuing with uncompacted history"
            );
            return;
        }
        history.drain(..prefix);
        history.insert(
            0,
            Message::assistant(format!(
                "{}{}",
                super::inflight::COMPACTION_MARKER,
                text.trim()
            )),
        );
        tracing::info!(
            outcome = "completed",
            latencyMs = started.elapsed().as_millis() as u64,
            "context compaction summarized older rounds"
        );
    }

    /// One tool call through the executor, shared by the sequential and the
    /// concurrent dispatch paths so both report invalid arguments identically.
    async fn execute_one(
        executor: &impl ToolExecutor,
        call: &RigToolCall,
        invalid: &Option<String>,
    ) -> ToolOutcome {
        // The report latency is the call's own execution time, like the
        // source `Date.now() - startedAt`: invalid arguments and gate
        // outcomes that never execute report zero.
        let started = std::time::Instant::now();
        let mut outcome = match invalid {
            Some(raw) => ToolOutcome::error(format!("invalid tool arguments: {raw}")),
            None => {
                executor
                    .execute(&ToolCall {
                        id: call.id.wire().into_owned(),
                        name: call.function.name.as_str().to_owned(),
                        arguments: serde_json::Value::Object(call.function.arguments.clone()),
                    })
                    .await
            }
        };
        if invalid.is_none() {
            outcome.latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        }
        outcome
    }

    /// Multi-turn tool loop over fresh requests per turn. `history` replays
    /// the assembled stack plus every answered tool round, and `boundary`
    /// drains after every executed tool round so its turns ride the next
    /// request. With no tools this is `generate` and the boundary never runs.
    pub(super) async fn generate_loop<E, B>(
        &self,
        params: GenerateLoopParams<'_, E, B>,
        mut on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>>
    where
        E: ToolExecutor,
        B: BetweenTurns,
    {
        let GenerateLoopParams {
            spec,
            tools,
            executor,
            limits,
            mut boundary,
            hook,
            resume,
        } = params;
        if let Some(unservable) = self.unservable(spec) {
            return Err(Box::new(unservable));
        }
        let resumed = resume.unwrap_or_default();
        let mut history: Vec<Message> = resumed.history;
        let mut reasoning_all = resumed.reasoning;
        let mut tool_turns = resumed.tool_turns;
        let mut tool_calls: Vec<super::ToolCallReport> = resumed.tool_calls;
        let mut tool_budget_used: u64 = resumed.tool_budget_used;
        let mut steps = resumed.steps;
        let mut usage_steps: Vec<super::Usage> = resumed.usage_steps;
        let mut answer_only = false;
        loop {
            // Answer-only recovery re-prompts with no tools bound: the model
            // must answer directly, like the source steer without tools.
            let offered: &[ToolSpec] = if answer_only { &[] } else { tools };
            let turn_hint = (!offered.is_empty())
                .then(|| super::prompts::runtime_turn_hint(tool_turns, limits.hint_turns));
            let request = request(spec, offered, &history);
            let mut stream = self
                .model_with_hint(spec, turn_hint)
                .stream(request)
                .map_err(|error| {
                    Box::new(resume_err(ResumeErrParams {
                        error: error.into(),
                        history: &history,
                        reasoning: &reasoning_all,
                        tool_turns,
                        tool_calls: &tool_calls,
                        tool_budget_used,
                        steps,
                        usage_steps: &usage_steps,
                    }))
                })?;
            let (text, reasoning) = watchdog::drain(&mut stream, spec.idle, &mut on_delta)
                .await
                .map_err(|error| {
                    Box::new(resume_err(ResumeErrParams {
                        error: *error,
                        history: &history,
                        reasoning: &reasoning_all,
                        tool_turns,
                        tool_calls: &tool_calls,
                        tool_budget_used,
                        steps,
                        usage_steps: &usage_steps,
                    }))
                })?;
            reasoning_all.push_str(&reasoning);
            let response = stream.finish().await.map_err(|error| {
                Box::new(resume_err(ResumeErrParams {
                    error: error.into(),
                    history: &history,
                    reasoning: &reasoning_all,
                    tool_turns,
                    tool_calls: &tool_calls,
                    tool_budget_used,
                    steps,
                    usage_steps: &usage_steps,
                }))
            })?;
            // A turn the provider cut off (`length`, `content_filter`) is
            // terminal even when it surfaced tool calls: the loop answers
            // the truncated text and runs nothing, like the source.
            let terminal = response
                .finish_reason()
                .is_some_and(|finish| finish.truncated_output());
            // The terminal turn's usage feeds the trace and reply; every
            // turn's usage also bills, summed below into the settled total.
            let usage = self.turn_usage(spec, &response);
            usage_steps.push(usage.clone());
            // Upstream routing attribution rides OpenRouter legs only, like
            // the source `openRouter` leg field; Isoquant legs attribute
            // via the served model.
            let provider = (spec.service == RouteService::OpenRouter)
                .then(|| response.extras_lossy::<OpenRouterExt>().provider)
                .flatten();
            let generation_id = response.origin.response_id.clone();
            let served_model = Self::served_model(&response);
            if terminal {
                return Ok(GenOutcome {
                    text,
                    reasoning: reasoning_all,
                    usage: usage.clone(),
                    usage_steps: usage_steps.clone(),
                    upstream_provider: provider,
                    tool_turns,
                    tool_calls,
                    generation_id,
                    served_model: served_model.clone(),
                    request_id: response.provider_request_id.clone(),
                });
            }
            let mut calls: Vec<(RigToolCall, Option<String>)> = Vec::new();
            for content in response.choice {
                if let AssistantContent::ToolCall(call) = content {
                    let raw = call.function.invalid_arguments.clone();
                    calls.push((call, raw));
                }
            }
            if calls.is_empty() {
                return Ok(GenOutcome {
                    text,
                    reasoning: reasoning_all,
                    usage: usage.clone(),
                    usage_steps: usage_steps.clone(),
                    upstream_provider: provider,
                    tool_turns,
                    tool_calls,
                    generation_id,
                    served_model: served_model.clone(),
                    request_id: response.provider_request_id.clone(),
                });
            }
            if answer_only {
                // The recovery re-prompt answered with tools anyway: fail
                // the attempt permanent, like the source answer-only guard.
                return Err(Box::new(GenError::Provider {
                    message: "Gordon answer-only recovery must not call tools".into(),
                    retryable: false,
                }));
            }
            // Source turn accounting: only batches with substantive work —
            // anything besides registration and working-line calls — advance
            // the reported turn count. The suggestion is advisory only; the
            // hard bound is the recursion step limit, enforced below after
            // the batch executes.
            let substantive = calls.iter().any(|(call, _)| {
                let name = call.function.name.as_str();
                name != crate::task::REGISTER_TASK_TOOL_NAME
                    && name != crate::generation::plan::REPORT_PLAN_TOOL_NAME
            });
            let mut assistant_blocks: Vec<AssistantContent> = Vec::new();
            if !text.is_empty() {
                assistant_blocks.push(AssistantContent::text(text.clone()));
            }
            // Isoquant continues a chain from the prior turn's reasoning:
            // replay this turn's under the bound `reasoning_content` field.
            // OpenRouter legs keep history text-only, byte-identical.
            if spec.service == RouteService::Isoquant && !reasoning.is_empty() {
                assistant_blocks.push(AssistantContent::Reasoning(Reasoning::new(
                    reasoning.clone(),
                )));
            }
            for (call, _) in &calls {
                assistant_blocks.push(AssistantContent::ToolCall(call.clone()));
            }
            let mut results: Vec<(CallId, ToolName, String)> = Vec::new();
            let report_base = tool_calls.len();
            // Source batch protocol, batch-atomic: with the tasks seam
            // wired and no accepted estimate yet, the batch must carry
            // exactly one valid registration, or every call takes the
            // batch error and nothing executes. An already-registered
            // batch errors its registration calls alone; a lone
            // registration with no substantive work is skipped, never
            // executed. Only the surviving calls run, concurrently and in
            // declaration order.
            let available = executor.registration_available();
            let accepted_before = executor.task_accepted();
            let register_name = crate::task::REGISTER_TASK_TOOL_NAME;
            let report_name = crate::generation::plan::REPORT_PLAN_TOOL_NAME;
            let mut by_index: Vec<Option<ToolOutcome>> = (0..calls.len()).map(|_| None).collect();
            let register_positions: Vec<usize> = calls
                .iter()
                .enumerate()
                .filter(|(_, (call, _))| call.function.name.as_str() == register_name)
                .map(|(index, _)| index)
                .collect();
            let register_index = if register_positions.len() == 1 {
                Some(register_positions[0])
            } else {
                None
            };
            let single_valid = match register_index {
                Some(index) => {
                    let (call, invalid) = &calls[index];
                    invalid.is_none()
                        && crate::task::parse_register_task_arguments(&Value::Object(
                            call.function.arguments.clone(),
                        ))
                        .is_ok()
                }
                None => false,
            };
            // The gate's substantive check is stricter than the turn
            // counter's: unparseable and unbound calls are not work.
            let gate_substantive = calls.iter().any(|(call, invalid)| {
                let name = call.function.name.as_str();
                name != register_name
                    && name != report_name
                    && invalid.is_none()
                    && tools.iter().any(|tool| tool.name == name)
            });
            if !accepted_before && single_valid && !gate_substantive {
                // A registration-only batch carries no substantive work, so
                // nothing executes: each call takes its transcript
                // observation — skipped for the registration itself, invalid
                // arguments or unknown tool for the rest — like the source
                // answer-only turn. Text answers now; an empty turn
                // re-prompts with no tools bound.
                for (call, invalid) in &calls {
                    let name = call.function.name.as_str();
                    let outcome = if name == register_name || name == report_name {
                        ToolOutcome::ok(
                            r#"{"status":"skipped","reason":"no substantive tool work"}"#,
                        )
                    } else if invalid.is_some() {
                        ToolOutcome::error("invalid tool arguments")
                    } else {
                        ToolOutcome::error(format!("unknown tool: {name}"))
                    };
                    tool_calls.push(super::ToolCallReport {
                        tool: name.to_owned(),
                        ok: !outcome.is_error,
                        error: outcome.error.clone(),
                        latency_ms: outcome.latency_ms,
                        result_count: outcome.result_count,
                        provider: outcome.provider.clone(),
                        tier: outcome.tier.clone(),
                        served_mode: outcome.served_mode.clone(),
                        fetch: outcome.fetch_stats.clone(),
                        input: Some(Value::Object(call.function.arguments.clone()).to_string()),
                        shrink: outcome.shrink.clone(),
                        ask: outcome.ask.clone(),
                        output: outcome.text.clone(),
                        round_index: steps,
                    });
                    results.push((call.id.clone(), call.function.name.clone(), outcome.text));
                }
                history.push(Message::Assistant(AssistantMessage::new(assistant_blocks)));
                for (id, name, text) in results {
                    history.push(Message::tool_result(id, name, text));
                }
                if text.is_empty() {
                    answer_only = true;
                    // The steer node still runs before the recovery
                    // re-prompt: freshly drained turns join the history
                    // so steering posted mid-flight rides the answer.
                    if let Some(boundary) = boundary.as_mut() {
                        for turn in boundary.between_turns().await {
                            history.push(match turn.role {
                                Role::System => Message::system(turn.text),
                                Role::User => Message::user(turn.text),
                                Role::Assistant => Message::assistant(turn.text),
                            });
                        }
                    }
                    continue;
                }
                return Ok(GenOutcome {
                    text,
                    reasoning: reasoning_all,
                    usage: usage.clone(),
                    usage_steps: usage_steps.clone(),
                    upstream_provider: provider,
                    tool_turns,
                    tool_calls,
                    generation_id,
                    served_model: served_model.clone(),
                    request_id: response.provider_request_id.clone(),
                });
            }
            let rejected =
                available && !accepted_before && (register_positions.len() != 1 || !single_valid);
            if rejected {
                let reason = if register_positions.len() != 1 {
                    "initial tool work requires exactly one register_task call in the same batch"
                } else {
                    "register_task expected only description, a nonempty string, and estimatedTurns, a positive integer"
                };
                let outcome = ToolOutcome::error(format!(
                    "{reason}; no calls executed. Correct the registration and resubmit it with the intended work."
                ));
                by_index = (0..calls.len()).map(|_| Some(outcome.clone())).collect();
            } else {
                if accepted_before {
                    for (index, (call, _)) in calls.iter().enumerate() {
                        if call.function.name.as_str() == register_name {
                            by_index[index] = Some(ToolOutcome::error(
                                "task already registered; do not call register_task again. The original full-task estimate is unchanged.",
                            ));
                        }
                    }
                } else if let Some(index) = register_index
                    && single_valid
                    && !gate_substantive
                {
                    by_index[index] = Some(ToolOutcome::ok(
                        r#"{"status":"skipped","reason":"no substantive tool work"}"#,
                    ));
                }
                if !accepted_before && single_valid && gate_substantive {
                    let index = register_index.expect("a single valid registration executes");
                    let (call, invalid) = &calls[index];
                    by_index[index] = Some(Self::execute_one(executor, call, invalid).await);
                }
                if available && !executor.task_accepted() {
                    for slot in by_index.iter_mut() {
                        if slot.is_none() {
                            *slot = Some(ToolOutcome::error(
                                "no calls executed without accepted task registration; resubmit one valid register_task call with the intended work.",
                            ));
                        }
                    }
                }
                let pending: Vec<(usize, &(RigToolCall, Option<String>))> = calls
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| by_index[*index].is_none())
                    .collect();
                let rest: Vec<(usize, ToolOutcome)> =
                    join_all(pending.iter().map(|(index, (call, invalid))| async move {
                        (*index, Self::execute_one(executor, call, invalid).await)
                    }))
                    .await;
                for (index, outcome) in rest {
                    by_index[index] = Some(outcome);
                }
            }
            let mut outcomes: Vec<ToolOutcome> = by_index
                .into_iter()
                .map(|outcome| outcome.expect("every call dispatched exactly once"))
                .collect();
            if outcomes.iter().any(|outcome| outcome.deadline_exceeded) {
                // Source: an expired attempt deadline mid-batch fails the
                // attempt retryable; the failed round's calls never replay,
                // so the next leg resumes from the pre-round history.
                return Err(Box::new(GenError::Resume {
                    message: "generation timeout: the attempt budget expired during a tool turn"
                        .into(),
                    tool_turns,
                    resume: super::LoopResume {
                        history: history.clone(),
                        reasoning: reasoning_all.clone(),
                        tool_turns,
                        tool_calls: tool_calls.clone(),
                        tool_budget_used,
                        steps,
                        usage_steps: usage_steps.clone(),
                    },
                }));
            }
            let registered = executor.task_accepted();
            let registered_now = registered && !accepted_before;
            let blocked = available && !registered;
            // MCP-only work the rings could not source: substantive, and
            // every call is registration, working-line, unparseable,
            // unbound, or sourceless — like the source turn predicate.
            let mcp_only = gate_substantive
                && calls.iter().all(|(call, invalid)| {
                    let name = call.function.name.as_str();
                    name == register_name
                        || name == report_name
                        || invalid.is_some()
                        || !offered.iter().any(|tool| tool.name == name)
                        || (name != "web_search" && name != "web_fetch")
                });
            let arg_values: Vec<Option<Value>> = calls
                .iter()
                .map(|(call, invalid)| {
                    invalid
                        .is_none()
                        .then(|| Value::Object(call.function.arguments.clone()))
                })
                .collect();
            let round_calls: Vec<super::plan::RoundCall<'_>> = calls
                .iter()
                .zip(arg_values.iter())
                .map(|((call, _), arguments)| super::plan::RoundCall {
                    name: call.function.name.as_str(),
                    arguments: arguments.as_ref(),
                })
                .collect();
            // An explicit `report_plan` text supplies the round's line only
            // when no other line won it: the first valid call reports
            // accepted, later ones already-reported, the rest keep the
            // executor's skipped observation, like the source turn.
            let explicit_won = matches!(
                super::plan::round_line(&super::plan::ToolRound {
                    iteration: 0,
                    calls: &round_calls,
                    blocked,
                    registered,
                    registered_now,
                    mcp_only,
                }),
                Some((_, ref sources))
                    if sources == &[super::plan::PlanSource::ReportPlan]
            );
            if explicit_won {
                let mut first = true;
                for (index, (call, invalid)) in calls.iter().enumerate() {
                    if call.function.name.as_str() != report_name || invalid.is_some() {
                        continue;
                    }
                    outcomes[index] = if first {
                        first = false;
                        ToolOutcome::ok(r#"{"status":"accepted"}"#)
                    } else {
                        ToolOutcome::ok(
                            r#"{"status":"skipped","reason":"already reported this iteration"}"#,
                        )
                    };
                }
            }
            for ((call, _), outcome) in calls.iter().zip(outcomes) {
                tool_calls.push(super::ToolCallReport {
                    tool: call.function.name.as_str().to_owned(),
                    ok: !outcome.is_error,
                    error: outcome.error.clone(),
                    latency_ms: outcome.latency_ms,
                    result_count: outcome.result_count,
                    provider: outcome.provider.clone(),
                    tier: outcome.tier.clone(),
                    served_mode: outcome.served_mode.clone(),
                    fetch: outcome.fetch_stats.clone(),
                    input: Some(Value::Object(call.function.arguments.clone()).to_string()),
                    shrink: outcome.shrink.clone(),
                    ask: outcome.ask.clone(),
                    output: outcome.text.clone(),
                    round_index: steps,
                });
                results.push((call.id.clone(), call.function.name.clone(), outcome.text));
            }
            // Source step accounting: every executed batch consumes the
            // recursion bound, but only unblocked substantive batches
            // advance the reported turn count. Past the bound the attempt
            // fails permanent — the advisory suggestion never stops it.
            steps += 1;
            if substantive && !blocked {
                tool_turns += 1;
            }
            if steps > limits.max_steps {
                return Err(Box::new(GenError::Provider {
                    message: format!(
                        "generation recursion limit exceeded after {steps} tool rounds"
                    ),
                    retryable: false,
                }));
            }
            // The per-attempt tool-context budget: oversized output never
            // replays to the model. It clamps into a budget-naming error
            // observation and taints the call's report, like the source.
            for (index, (_, _, text)) in results.iter_mut().enumerate() {
                let bytes = text.len() as u64;
                let remaining = TOOL_CONTEXT_MAX_BYTES.saturating_sub(tool_budget_used);
                if bytes <= remaining {
                    tool_budget_used += bytes;
                    continue;
                }
                let clamped = ToolOutcome::error(format!(
                    "tool output ({bytes} bytes) exceeds remaining per-attempt tool context budget ({remaining} of {TOOL_CONTEXT_MAX_BYTES} bytes remaining); synthesize from gathered evidence or issue a narrower query"
                ));
                *text = clamped.text;
                tool_budget_used =
                    TOOL_CONTEXT_MAX_BYTES.min(tool_budget_used.saturating_add(text.len() as u64));
                if let Some(report) = tool_calls.get_mut(report_base + index) {
                    report.ok = false;
                    report.error = Some("tool_context_budget_exceeded".into());
                }
                tracing::warn!(
                    bytes,
                    remaining,
                    max_bytes = TOOL_CONTEXT_MAX_BYTES,
                    "tool output exceeds the per-attempt tool context budget; clamped to an error observation"
                );
            }
            history.push(Message::Assistant(AssistantMessage::new(assistant_blocks)));
            for (id, name, text) in results {
                history.push(Message::tool_result(id, name, text));
            }
            // The per-round plan hook: the round's results are appended,
            // the next model call is pending. Fires at most once per
            // executed round with the 1-based iteration just run; tool-free
            // turns never reach here. The hook itself applies the source
            // submission gates from the round flags. Synchronous and
            // best-effort — the hook spawns its POST and returns, so the
            // next model call is never stalled. (Sibling anchor: keep this
            // shape — hook call after results append, before the next
            // model call.)
            hook.on_tool_round(&super::plan::ToolRound {
                iteration: steps,
                calls: &round_calls,
                blocked,
                registered,
                registered_now,
                mcp_only,
            });
            // The mid-generation boundary: freshly drained turns join the
            // history so the next request carries them. An empty drain is a
            // silent no-op; without a boundary the loop runs unchanged.
            if let Some(boundary) = boundary.as_mut() {
                for turn in boundary.between_turns().await {
                    history.push(match turn.role {
                        Role::System => Message::system(turn.text),
                        Role::User => Message::user(turn.text),
                        Role::Assistant => Message::assistant(turn.text),
                    });
                }
            }
            // The in-flight compaction check: an over-threshold transcript
            // summarizes older rounds beside tool execution, so the next
            // request carries the summary instead of the replayed rounds. A
            // gated check returns before any inference; only checks that
            // reach inference trace.
            self.maybe_compact(&mut history, &mut usage_steps, spec, &limits)
                .await;
        }
    }
}

/// A turn-level failure's context: retryable errors carry the loop progress
/// so the fallback leg resumes with the graph history intact.
struct ResumeErrParams<'a> {
    error: GenError,
    history: &'a [Message],
    reasoning: &'a str,
    tool_turns: u64,
    tool_calls: &'a [super::ToolCallReport],
    tool_budget_used: u64,
    steps: u64,
    usage_steps: &'a [super::Usage],
}
/// A turn-level failure that keeps the executed rounds: retryable errors
/// carry the loop progress so the fallback leg resumes with the graph
/// history intact; deterministic errors drop it (no leg follows).
fn resume_err(params: ResumeErrParams<'_>) -> GenError {
    let ResumeErrParams {
        error,
        history,
        reasoning,
        tool_turns,
        tool_calls,
        tool_budget_used,
        steps,
        usage_steps,
    } = params;
    if !error.is_retryable() {
        return error;
    }
    GenError::Resume {
        message: error.to_string(),
        tool_turns,
        resume: super::LoopResume {
            history: history.to_vec(),
            reasoning: reasoning.to_owned(),
            tool_turns,
            tool_calls: tool_calls.to_vec(),
            tool_budget_used,
            steps,
            usage_steps: usage_steps.to_vec(),
        },
    }
}
fn request(spec: &GenSpec, tools: &[ToolSpec], history: &[Message]) -> CompletionRequest {
    // Isoquant continues a chain from the prior turn's reasoning: ask rig to
    // keep foreign reasoning blocks as reasoning (rebuilt under the bound
    // `reasoning_content` field) instead of downgrading them to text.
    // OpenRouter legs keep the default, history stays text-only there.
    let foreign_reasoning = spec.service == RouteService::Isoquant;
    // The assembled stack keeps its source order as distinct messages:
    // system levels, replayed exchanges, then ambient, ahead of the prompt.
    let messages = spec.messages.iter().map(|turn| match turn.role {
        Role::System => Message::system(turn.text.clone()),
        Role::User => Message::user(turn.text.clone()),
        Role::Assistant => Message::assistant(turn.text.clone()),
    });
    let prompt_msg = if !spec.prompt_parts.is_empty() {
        Message::user(PROMPT_PARTS_SENTINEL)
    } else {
        Message::user(spec.prompt.clone())
    };
    let mut req = CompletionRequest::new(prompt_msg).messages(messages);
    req.chat_history
        .extend(history.iter().cloned().map(std::sync::Arc::new));
    if let Some(temperature) = spec.temperature {
        req = req.temperature(temperature);
    }
    if let Some(max_output_tokens) = spec.max_output_tokens {
        req = req.max_tokens(max_output_tokens);
    }
    req.foreign_reasoning = foreign_reasoning;
    if !tools.is_empty() {
        let definitions = tools
            .iter()
            .filter_map(|tool| {
                Some(ToolDefinition::new(
                    ToolName::new(tool.name.clone()).ok()?,
                    tool.description.clone(),
                    tool.parameters.clone(),
                ))
            })
            .collect::<Vec<_>>();
        if !definitions.is_empty() {
            req = req.tools(definitions);
        }
    }
    // rig's typed `.reasoning()` checks effort against its own model catalog
    // and refuses levels it believes a model lacks (e.g. `max` on Claude).
    // Effort rides verbatim instead and OpenRouter decides; ceilings are
    // Tessera policy, applied before the spec gets here.
    if let Some(effort) = spec.effort {
        req = req.additional_params(json!({ "reasoning": { "effort": effort.as_str() } }));
    }
    // The provider object rides as one verbatim JSON value: `order` and
    // `allow_fallbacks` plus every other accepted envelope pref (pinning,
    // exclusion, price ceilings) land exactly as the push asked. One path
    // keeps keys rig's typed prefs lack (e.g. `enforce_distillable_text`)
    // from being silently dropped.
    if !spec.routing.is_empty() {
        let mut provider = serde_json::Map::with_capacity(spec.routing.extra.len() + 2);
        if !spec.routing.order.is_empty() {
            provider.insert("order".into(), json!(spec.routing.order));
        }
        if let Some(allow) = spec.routing.allow_fallbacks {
            provider.insert("allow_fallbacks".into(), json!(allow));
        }
        for (key, value) in &spec.routing.extra {
            provider.insert(key.clone(), value.clone());
        }
        req = req.additional_params(json!({ "provider": provider }));
    }
    req
}

impl From<ProviderError> for GenError {
    fn from(err: ProviderError) -> Self {
        match err {
            ProviderError::Stalled(d) => GenError::Idle(d),
            other => GenError::Provider {
                retryable: other.is_retryable(),
                message: other.to_string(),
            },
        }
    }
}
