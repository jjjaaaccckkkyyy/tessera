//! LLM provider registry and HTTP/streaming driver for OpenRouter and Isoquant.

use std::sync::Arc;
use std::time::Duration;

use rig_agent::run::{AgentRunStep, RunSpec, prepare_request};
use rig_core::completion::message::UserContent;
use rig_core::completion::{
    AssistantContent, CompletionRequest, CompletionResponse, FinishReason, Message,
    ProviderCapabilities, ToolDefinition,
};
use rig_core::driver::Model;
use rig_core::error::ProviderError;
use rig_core::message::ToolName;
use rig_core::providers::openai::wire::OPENROUTER;
use rig_core::providers::openai::{OpenAI, OpenAIConfig};
use rig_core::providers::openrouter::extension::OpenRouterExt;
use serde_json::{Value, json};
use tessera_core::tools::ToolSpec;
use tessera_core::types::{InferenceTurnReport, now_epoch_ms};

use crate::isoquant::{Isoquant, IsoquantConfig};
use crate::runner::{TurnPolicy, run_agent_loop};
use crate::session::RunSession;
use crate::wire::TesseraWire;
use crate::{Delta, GenError, GenOutcome, GenSpec, LoopResume, RouteService, Usage, watchdog};

/// rig's own stall timer. SSE keepalive comments reset it, so it is only a
/// last-resort backstop; [`GenSpec::idle`] is the real watchdog.
const DEFAULT_STALL_BACKSTOP: Duration = Duration::from_secs(300);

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

/// Unified LLM transport client holding Rig provider clients for OpenRouter
/// and (optionally) Isoquant.
#[derive(Clone)]
pub struct LlmClient {
    openrouter: OpenAI,
    isoquant: Option<Isoquant>,
    stall_backstop: Duration,
}

impl LlmClient {
    pub fn openrouter(config: OpenRouterConfig) -> Self {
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

    pub fn with_isoquant(mut self, config: &IsoquantConfig) -> Self {
        self.isoquant = Some(Isoquant::from_config(config.clone()));
        self
    }

    pub(crate) fn unservable(&self, spec: &GenSpec) -> Option<GenError> {
        (spec.service == RouteService::Isoquant && self.isoquant.is_none()).then(|| {
            GenError::Provider {
                message: format!("isoquant leg with no IsoquantConfig: {}", spec.model),
                retryable: true,
            }
        })
    }

    pub(crate) fn model(
        &self,
        spec: &GenSpec,
        current_turn_override: Option<usize>,
    ) -> Model<TesseraWire> {
        let base = match spec.service {
            RouteService::OpenRouter => self.openrouter.chat(spec.model.clone()),
            RouteService::Isoquant => {
                let client = self
                    .isoquant
                    .as_ref()
                    .expect("the unservable guard serves every Isoquant leg");
                client.completion(spec.model.clone())
            }
        };
        let prompt_parts = (!spec.prompt_parts.is_empty()).then(|| {
            spec.prompt_parts
                .iter()
                .map(crate::UserContentPart::to_wire_json)
                .collect()
        });
        let mut cache_anchors = spec.cache_anchors;
        if let (Some(idx), Some(anchors)) = (current_turn_override, cache_anchors.as_mut())
            && anchors.current_turn_idx.is_some()
        {
            anchors.current_turn_idx = Some(idx);
        }
        Model::new(
            TesseraWire {
                inner: base.wire,
                service: spec.service,
                model: spec.model.clone(),
                prompt_parts,
                session_id: spec.session_id.clone(),
                cache_anchors,
            },
            base.transport,
        )
        .with_idle_timeout(Some(self.stall_backstop.max(spec.idle)))
    }

    pub(crate) fn turn_usage(&self, spec: &GenSpec, response: &CompletionResponse) -> Usage {
        let raw_input_cost = response
            .raw
            .pointer("/usage/cost_details/upstream_inference_prompt_cost")
            .and_then(Value::as_f64);
        let raw_output_cost = response
            .raw
            .pointer("/usage/cost_details/upstream_inference_completions_cost")
            .and_then(Value::as_f64);
        let measured = response.usage.cost.as_ref().and_then(|c| {
            crate::isoquant::CostDetails::from_parts(
                c.total,
                c.input.or(raw_input_cost),
                c.output.or(raw_output_cost),
                c.cache_read,
            )
        });
        let has_measured = measured.is_some();
        let mut details = measured;
        let served_model = Self::served_model(response);
        if spec.service == RouteService::Isoquant
            && details.is_none()
            && let (Some(input), Some(output)) =
                (response.usage.input_tokens, response.usage.output_tokens)
        {
            let cached = response.usage.cached_input_tokens.unwrap_or(0);
            let default_pricing;
            let table = match &self.isoquant {
                Some(client) => client.pricing(),
                None => {
                    default_pricing = crate::isoquant::default_isoquant_pricing();
                    &default_pricing
                }
            };
            details = served_model
                .as_deref()
                .and_then(|m| {
                    crate::isoquant::estimate_cost_details(table, m, input, cached, output)
                })
                .or_else(|| {
                    crate::isoquant::estimate_cost_details(
                        table,
                        &spec.model,
                        input,
                        cached,
                        output,
                    )
                });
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
            cost_estimated: !has_measured
                && details
                    .as_ref()
                    .is_some_and(|details| details.input.is_some() || details.output.is_some()),
            cost_details: details,
            router_metadata,
        }
    }

    pub(crate) fn served_model(response: &CompletionResponse) -> Option<String> {
        response
            .raw
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    pub(crate) fn upstream_provider(
        service: RouteService,
        response: &CompletionResponse,
    ) -> Option<String> {
        (service == RouteService::OpenRouter)
            .then(|| response.extras_lossy::<OpenRouterExt>().provider)
            .flatten()
    }

    /// Stream one single-shot completion for `spec`.
    pub async fn generate(
        &self,
        spec: &GenSpec,
        on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>> {
        self.complete(spec, on_delta)
            .await
            .map(|(outcome, _)| outcome)
    }

    /// Stream one single-shot completion, also returning whether the response
    /// ended cleanly with `FinishReason::Stop` and zero tool calls (used by
    /// inline compaction to reject truncated summaries).
    pub async fn complete(
        &self,
        spec: &GenSpec,
        mut on_delta: impl FnMut(Delta<'_>),
    ) -> Result<(GenOutcome, bool), Box<GenError>> {
        if let Some(unservable) = self.unservable(spec) {
            return Err(Box::new(unservable));
        }
        let mut session = RunSession::new(spec, &[]);
        let AgentRunStep::CallModel {
            prompt, history, ..
        } = session.next_step()?
        else {
            return Err(Box::new(GenError::Provider {
                message: "AgentRun did not start with CallModel".into(),
                retryable: false,
            }));
        };
        let input_json = session.trace_messages_json(0, None);
        let (req, _) = prepare_completion_request(spec, &[], prompt, &history, None)?;
        let mut stream = self
            .model(spec, None)
            .stream(req)
            .map_err(GenError::from)
            .map_err(Box::new)?;
        let turn_started_at_ms = now_epoch_ms();
        let turn_instant = std::time::Instant::now();
        let mut ttft_ms: Option<u64> = None;
        let (text, reasoning) = watchdog::drain(&mut stream, spec.idle, &mut |delta| {
            if ttft_ms.is_none() {
                ttft_ms =
                    Some(u64::try_from(turn_instant.elapsed().as_millis()).unwrap_or(u64::MAX));
            }
            on_delta(delta);
        })
        .await?;
        let response = stream
            .finish()
            .await
            .map_err(GenError::from)
            .map_err(Box::new)?;
        let turn_ended_at_ms = now_epoch_ms().max(turn_started_at_ms);
        let usage = self.turn_usage(spec, &response);
        let served_model = Self::served_model(&response);
        let upstream_provider = Self::upstream_provider(spec.service, &response);
        let request_id = response.provider_request_id.clone();
        let generation_id = response.origin.response_id.clone();
        let complete_text = response.finish_reason() == Some(FinishReason::Stop)
            && !response
                .choice
                .iter()
                .any(|part| matches!(part, AssistantContent::ToolCall(_)));
        let turn_report = InferenceTurnReport {
            turn_index: 0,
            started_at_ms: turn_started_at_ms,
            ended_at_ms: turn_ended_at_ms,
            ttft_ms,
            requested_service: spec.service.as_str().to_owned(),
            requested_model: spec.model.clone(),
            served_model: served_model.clone(),
            served_provider: upstream_provider.clone(),
            request_id: request_id.clone(),
            provider_generation_id: generation_id.clone(),
            usage: usage.clone(),
            input_json,
            reasoning: reasoning.clone(),
            output_text: text.clone(),
            available_tools: Vec::new(),
            tool_calls: Vec::new(),
            tool_call_details: Vec::new(),
        };
        log::debug!(
            model:% = spec.model,
            served_model = served_model.as_deref().unwrap_or(""),
            request_id = request_id.as_deref().unwrap_or(""),
            complete_text,
            text_bytes = text.len(),
            input_tokens = usage.input_tokens,
            output_tokens = usage.output_tokens,
            cost_usd = usage.cost_usd,
            cost_estimated = usage.cost_estimated;
            "llm single-shot completion finished"
        );
        Ok((
            GenOutcome {
                text,
                reasoning,
                usage: usage.clone(),
                usage_steps: vec![usage],
                inference_turns: vec![turn_report],
                upstream_provider,
                tool_turns: 0,
                tool_calls: Vec::new(),
                generation_id,
                served_model,
                request_id,
            },
            complete_text,
        ))
    }

    /// Drive a multi-turn tool loop through Rig's sans-IO `AgentRun`,
    /// delegating domain decisions to `policy`.
    pub async fn run_agent<P: TurnPolicy>(
        &self,
        spec: &GenSpec,
        resume: Option<LoopResume>,
        policy: &mut P,
        on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, Box<GenError>> {
        run_agent_loop(self, spec, resume, policy, on_delta).await
    }
}

pub(crate) fn build_run_spec(spec: &GenSpec) -> RunSpec {
    let mut run_spec = RunSpec::new();
    run_spec.temperature = spec.temperature;
    run_spec.max_tokens = spec.max_output_tokens;
    let mut additional = serde_json::Map::new();
    if let Some(effort) = spec.effort {
        match spec.service {
            RouteService::Isoquant => {
                additional.insert("reasoning_effort".into(), json!(effort.as_str()));
            }
            RouteService::OpenRouter => {
                additional.insert("reasoning".into(), json!({ "effort": effort.as_str() }));
            }
        }
    }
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
        additional.insert("provider".into(), Value::Object(provider));
    }
    if !additional.is_empty() {
        run_spec.additional_params = Some(Value::Object(additional));
    }
    run_spec
}

/// Inject a transient `<system-reminder>` turn hint directly onto the typed
/// `CompletionRequest` without storing it in `RunSession` or JSON-patching the
/// wire body.
///
/// Mirrors the wire contract:
/// - If `prompt` is a normal `User` message (no `ToolResult` parts), append a
///   `UserContent::text(hint)` part to it.
/// - Otherwise (e.g. a `ToolResult` turn, which encodes as `role: "tool"` on
///   the wire), move `prompt` into `chat_history` and set `prompt` to a new
///   `Message::user(hint)`.
fn inject_turn_hint(req: &mut CompletionRequest, hint: String) {
    let is_plain_user = req.chat_history.last().is_some_and(|last| {
        matches!(
            last.as_ref(),
            Message::User { content }
                if !content
                    .iter()
                    .any(|part| matches!(part, UserContent::ToolResult(_)))
        )
    });
    if is_plain_user && let Some(last) = req.chat_history.last_mut() {
        let mut next = (**last).clone();
        if let Message::User { content } = &mut next {
            content.push(UserContent::text(hint));
        }
        *last = Arc::new(next);
    } else {
        req.chat_history.push(Arc::new(Message::user(hint)));
    }
}

pub(crate) fn prepare_completion_request(
    spec: &GenSpec,
    tools: &[&ToolSpec],
    prompt: Arc<Message>,
    history: &[Arc<Message>],
    turn_hint: Option<String>,
) -> Result<(CompletionRequest, rig_agent::run::PreparedRequest), Box<GenError>> {
    let run_spec = build_run_spec(spec);
    let definitions: Vec<Arc<ToolDefinition>> = tools
        .iter()
        .filter_map(|tool| {
            Some(Arc::new(ToolDefinition::new(
                ToolName::new(tool.name.clone()).ok()?,
                tool.description.clone(),
                tool.parameters.clone(),
            )))
        })
        .collect();
    let prepared = prepare_request(
        &run_spec,
        &ProviderCapabilities::default(),
        history,
        definitions,
        None,
        None,
    )
    .map_err(|err| {
        Box::new(GenError::Provider {
            message: err.to_string(),
            retryable: false,
        })
    })?;
    let mut req = prepared.clone().apply(CompletionRequest::new(prompt));
    if let Some(hint) = turn_hint {
        inject_turn_hint(&mut req, hint);
    }
    req.foreign_reasoning = spec.service == RouteService::Isoquant;
    Ok((req, prepared))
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Effort, ProviderRouting};

    fn spec(service: RouteService, effort: Option<Effort>) -> GenSpec {
        GenSpec {
            service,
            model: "deepseek-v4.1-flash".into(),
            messages: Vec::new(),
            prompt: "hi".into(),
            prompt_parts: Vec::new(),
            temperature: None,
            max_output_tokens: None,
            effort,
            routing: ProviderRouting::default(),
            idle: Duration::from_secs(5),
            session_id: None,
            cache_anchors: None,
        }
    }

    #[test]
    fn build_run_spec_uses_reasoning_effort_for_isoquant_and_reasoning_object_for_openrouter() {
        let iq = build_run_spec(&spec(RouteService::Isoquant, Some(Effort::Low)));
        let iq_params = iq.additional_params.expect("isoquant sets params");
        assert_eq!(iq_params["reasoning_effort"], "low");
        assert!(iq_params.get("reasoning").is_none(), "{iq_params}");

        let or = build_run_spec(&spec(RouteService::OpenRouter, Some(Effort::Low)));
        let or_params = or.additional_params.expect("openrouter sets params");
        assert_eq!(or_params["reasoning"], json!({ "effort": "low" }));
        assert!(or_params.get("reasoning_effort").is_none(), "{or_params}");

        let none = build_run_spec(&spec(RouteService::Isoquant, None));
        assert!(none.additional_params.is_none());
    }
}
