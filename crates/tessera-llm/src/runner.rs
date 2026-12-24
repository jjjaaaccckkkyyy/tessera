//! Pure sans-IO `AgentRun` turn driver parameterized by [`TurnPolicy`].
//!
//! Zero Tessera domain rules (`register_task`, `report_plan`, `PlanHook`,
//! steering, or inline compaction) live here; all of them plug in cleanly via
//! [`TurnPolicy`].

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::providers::{LlmClient, prepare_completion_request};
use crate::session::RunSession;
use crate::{
    Delta, GenError, GenOutcome, GenSpec, LoopResume, RouteService, ToolCallReport, Usage, watchdog,
};
use rig_agent::run::{
    AgentRunStep, InvalidToolCallAction, ModelTurn, ModelTurnOutcome, PendingToolCall, RunSpec,
    ToolAnswer, TurnPolicy as RigTurnPolicy, prepare_request,
};
use rig_core::completion::message::Reasoning;
use rig_core::completion::{AssistantContent, ProviderCapabilities, ToolDefinition};
use rig_core::message::{CallId, ToolCall as RigToolCall, ToolName};
use rig_core::tool::{ToolOutput, ToolResult as RigToolResult};
use serde_json::{Map, Value, json};
use tessera_core::tools::ToolSpec;
use tessera_core::types::{InferenceTurnReport, TurnToolCall, now_epoch_ms};

/// Rig-free view of one pending tool call emitted by the model.
#[derive(Clone, Debug)]
pub struct PendingCall {
    pub id: String,
    pub name: String,
    pub arguments: Map<String, Value>,
    pub invalid_arguments: Option<String>,
}

/// Read-only context handed to [`TurnPolicy::before_model`].
pub struct BeforeModelCtx<'a> {
    pub tool_turns: u64,
    pub steps: u64,
    pub answer_only: bool,
    pub spec: &'a GenSpec,
}

/// Decision returned by [`TurnPolicy::before_model`].
pub struct BeforeModelDecision<'a> {
    pub offered_tools: Vec<&'a ToolSpec>,
    pub turn_hint: Option<String>,
}

/// Read-only context handed to [`TurnPolicy::execute_tools`].
pub struct ToolBatchCtx<'a> {
    pub steps: u64,
    pub tool_turns: u64,
    pub model_text: &'a str,
    pub offered_names: &'a [String],
    pub tool_budget_used: &'a mut u64,
}

/// Outcome returned by [`TurnPolicy::execute_tools`].
pub enum ToolBatchDecision {
    /// Normal executed (or gate-rejected) batch.
    Continue {
        answers: Vec<String>,
        reports: Vec<ToolCallReport>,
        increment_step: bool,
        increment_tool_turn: bool,
    },
    /// Registration-only short-circuit: append round & answers, then either
    /// return the model's text immediately (`finish_now = true`) or re-prompt
    /// answer-only (`finish_now = false`).
    ShortCircuit {
        answers: Vec<String>,
        reports: Vec<ToolCallReport>,
        finish_now: bool,
    },
    /// Attempt deadline expired during tool execution: fail retryably with
    /// pre-round [`LoopResume`].
    DeadlineExceeded,
    /// Hard non-retryable failure (e.g. recursion limit exceeded).
    Abort(String),
}

/// Supplies tool selection, execution and between-turn decisions to the
/// `AgentRun` loop driven by [`LlmClient::run_agent`].
pub trait TurnPolicy: Send {
    fn before_model<'a>(&'a mut self, ctx: &BeforeModelCtx<'_>) -> BeforeModelDecision<'a>;

    fn execute_tools<'a>(
        &'a mut self,
        calls: &'a [PendingCall],
        ctx: &'a mut ToolBatchCtx<'a>,
    ) -> impl Future<Output = ToolBatchDecision> + Send + 'a;

    fn after_tools<'a>(
        &'a mut self,
        session: &'a mut RunSession,
        usage_steps: &'a mut Vec<Usage>,
        inference_turns: &'a mut Vec<InferenceTurnReport>,
        next_turn_index: &'a mut u64,
        spec: &'a GenSpec,
        client: &'a LlmClient,
    ) -> impl Future<Output = ()> + Send + 'a;

    fn after_short_circuit<'a>(
        &'a mut self,
        session: &'a mut RunSession,
    ) -> impl Future<Output = ()> + Send + 'a;
}

struct LoopState {
    session: RunSession,
    reasoning_all: String,
    tool_turns: u64,
    tool_calls: Vec<ToolCallReport>,
    tool_budget_used: u64,
    steps: u64,
    usage_steps: Vec<Usage>,
    inference_turns: Vec<InferenceTurnReport>,
    next_turn_index: u64,
    prev_transcript_len: usize,
}

impl LoopState {
    fn from_resume(spec: &GenSpec, resume: Option<LoopResume>) -> Self {
        let resumed = resume.unwrap_or_default();
        let session = match resumed.history {
            Some(snapshot) => RunSession::from_snapshot(snapshot),
            None => RunSession::new(spec, &[]),
        };
        let next_turn_index = resumed
            .next_turn_index
            .max(u64::try_from(resumed.inference_turns.len()).unwrap_or(u64::MAX));
        Self {
            session,
            reasoning_all: resumed.reasoning,
            tool_turns: resumed.tool_turns,
            tool_calls: resumed.tool_calls,
            tool_budget_used: resumed.tool_budget_used,
            steps: resumed.steps,
            usage_steps: resumed.usage_steps,
            inference_turns: resumed.inference_turns,
            next_turn_index,
            prev_transcript_len: resumed.prev_transcript_len,
        }
    }

    fn snapshot(&self) -> LoopResume {
        LoopResume {
            history: Some(self.session.snapshot()),
            reasoning: self.reasoning_all.clone(),
            tool_turns: self.tool_turns,
            tool_calls: self.tool_calls.clone(),
            tool_budget_used: self.tool_budget_used,
            steps: self.steps,
            usage_steps: self.usage_steps.clone(),
            inference_turns: self.inference_turns.clone(),
            next_turn_index: self.next_turn_index,
            prev_transcript_len: self.prev_transcript_len,
        }
    }

    fn resume_err(&self, error: GenError) -> Box<GenError> {
        if !error.is_retryable() {
            return Box::new(error);
        }
        Box::new(GenError::Resume {
            message: error.to_string(),
            tool_turns: self.tool_turns,
            resume: self.snapshot(),
        })
    }

    fn into_outcome(
        self,
        text: String,
        usage: Usage,
        provider: Option<String>,
        generation_id: Option<String>,
        served_model: Option<String>,
        request_id: Option<String>,
    ) -> GenOutcome {
        GenOutcome {
            text,
            reasoning: self.reasoning_all,
            usage,
            usage_steps: self.usage_steps,
            inference_turns: self.inference_turns,
            upstream_provider: provider,
            tool_turns: self.tool_turns,
            tool_calls: self.tool_calls,
            generation_id,
            served_model,
            request_id,
        }
    }
}

struct LastTurnMeta {
    text: String,
    assistant_blocks: Vec<AssistantContent>,
    usage: Usage,
    provider: Option<String>,
    generation_id: Option<String>,
    served_model: Option<String>,
    request_id: Option<String>,
    offered_names: Vec<String>,
}

pub(crate) async fn run_agent_loop<P: TurnPolicy>(
    client: &LlmClient,
    spec: &GenSpec,
    resume: Option<LoopResume>,
    policy: &mut P,
    mut on_delta: impl FnMut(Delta<'_>),
) -> Result<GenOutcome, Box<GenError>> {
    if let Some(unservable) = client.unservable(spec) {
        return Err(Box::new(unservable));
    }

    let provider_name = match spec.service {
        RouteService::OpenRouter => "openrouter",
        RouteService::Isoquant => crate::isoquant::PROVIDER_NAME,
    };
    tessera_core::log_context::with_fields(
        [
            ("provider", provider_name.to_owned()),
            ("model", spec.model.clone()),
        ],
        async move {
        let mut state = LoopState::from_resume(spec, resume);
        let mut answer_only = false;
        let mut last_turn: Option<LastTurnMeta> = None;

        loop {
            match state.session.next_step()? {
                AgentRunStep::CallModel {
                    prompt, history, ..
                } => {
                    let decision = policy.before_model(&BeforeModelCtx {
                        tool_turns: state.tool_turns,
                        steps: state.steps,
                        answer_only,
                        spec,
                    });
                    let offered_names: Vec<String> = decision
                        .offered_tools
                        .iter()
                        .map(|t| t.name.clone())
                        .collect();
                    let available_tools: Vec<ToolSpec> =
                        decision.offered_tools.iter().map(|t| (*t).clone()).collect();
                    let turn_input_json = (state.next_turn_index > 0)
                        .then(|| {
                            state.session.trace_messages_json(
                                state.prev_transcript_len,
                                decision.turn_hint.as_deref(),
                            )
                        })
                        .flatten();
                    state.prev_transcript_len = state.session.message_count();
                    let (req, prepared) = prepare_completion_request(
                        spec,
                        &decision.offered_tools,
                        prompt,
                        &history,
                        decision.turn_hint,
                    )?;
                    let current_override = state
                        .session
                        .has_summary()
                        .then(|| state.session.current_turn_index());
                    let model = client.model(spec, current_override);

                    let turn_started_at_ms = now_epoch_ms();
                    let turn_instant = std::time::Instant::now();
                    let mut ttft_ms: Option<u64> = None;
                    let mut stream = model
                        .stream(req)
                        .map_err(|error| state.resume_err(error.into()))?;
                    let (text, reasoning) =
                        watchdog::drain(&mut stream, spec.idle, &mut |delta| {
                            if ttft_ms.is_none() {
                                ttft_ms = Some(
                                    u64::try_from(turn_instant.elapsed().as_millis())
                                        .unwrap_or(u64::MAX),
                                );
                            }
                            on_delta(delta);
                        })
                        .await
                        .map_err(|error| state.resume_err(*error))?;
                    state.reasoning_all.push_str(&reasoning);
                    let response = stream
                        .finish()
                        .await
                        .map_err(|error| state.resume_err(error.into()))?;
                    let turn_ended_at_ms = now_epoch_ms().max(turn_started_at_ms);

                    let terminal = response
                        .finish_reason()
                        .is_some_and(|finish| finish.truncated_output());
                    let usage = client.turn_usage(spec, &response);
                    state.usage_steps.push(usage.clone());
                    let provider = LlmClient::upstream_provider(spec.service, &response);
                    let generation_id = response.origin.response_id.clone();
                    let served_model = LlmClient::served_model(&response);
                    let request_id = response.provider_request_id.clone();

                    let tool_call_details: Vec<TurnToolCall> = response
                        .choice
                        .iter()
                        .filter_map(|content| match content {
                            AssistantContent::ToolCall(call) => Some(TurnToolCall {
                                id: call.id.wire().into_owned(),
                                name: call.function.name.as_str().to_owned(),
                                arguments: call
                                    .function
                                    .invalid_arguments
                                    .clone()
                                    .unwrap_or_else(|| {
                                        Value::Object(call.function.arguments.clone()).to_string()
                                    }),
                            }),
                            _ => None,
                        })
                        .collect();
                    let emitted_tool_calls: Vec<String> = tool_call_details
                        .iter()
                        .map(|call| call.name.clone())
                        .collect();
                    let has_calls = !emitted_tool_calls.is_empty();
                    let turn_index = state.next_turn_index;
                    state.next_turn_index = state.next_turn_index.saturating_add(1);
                    state.inference_turns.push(InferenceTurnReport {
                        turn_index,
                        started_at_ms: turn_started_at_ms,
                        ended_at_ms: turn_ended_at_ms,
                        ttft_ms,
                        requested_service: spec.service.as_str().to_owned(),
                        requested_model: spec.model.clone(),
                        served_model: served_model.clone(),
                        served_provider: provider.clone(),
                        request_id: request_id.clone(),
                        provider_generation_id: generation_id.clone(),
                        usage: usage.clone(),
                        input_json: turn_input_json,
                        reasoning: reasoning.clone(),
                        output_text: text.clone(),
                        available_tools,
                        tool_calls: emitted_tool_calls,
                        tool_call_details,
                    });

                    if terminal || !has_calls {
                        log::debug!(
                            step = state.steps,
                            tool_turns = state.tool_turns,
                            terminal,
                            has_calls,
                            served_model = served_model.as_deref().unwrap_or(""),
                            provider = provider.as_deref().unwrap_or(""),
                            request_id = request_id.as_deref().unwrap_or(""),
                            provider_generation_id = generation_id.as_deref().unwrap_or(""),
                            input_tokens = usage.input_tokens,
                            output_tokens = usage.output_tokens,
                            cost_usd = usage.cost_usd,
                            cost_estimated = usage.cost_estimated,
                            text_bytes = text.len(),
                            reasoning_bytes = reasoning.len();
                            "llm turn finished"
                        );
                        return Ok(state.into_outcome(
                            text,
                            usage,
                            provider,
                            generation_id,
                            served_model,
                            request_id,
                        ));
                    }

                    if answer_only {
                        return Err(Box::new(GenError::Provider {
                            message: "Gordon answer-only recovery must not call tools".into(),
                            retryable: false,
                        }));
                    }

                    let assistant_blocks =
                        build_assistant_blocks(spec.service, &text, &reasoning, &response.choice);
                    let turn_policy = batch_turn_policy(&prepared.policy, &assistant_blocks)?;
                    let mut model_turn = ModelTurn::from_policy(&response, turn_policy);
                    model_turn.choice = assistant_blocks.clone();
                    match state.session.model_response(model_turn)? {
                        ModelTurnOutcome::Continue { .. } => {
                            log::debug!(
                                step = state.steps,
                                tool_turns = state.tool_turns,
                                served_model = served_model.as_deref().unwrap_or(""),
                                request_id = request_id.as_deref().unwrap_or(""),
                                input_tokens = usage.input_tokens,
                                output_tokens = usage.output_tokens,
                                text_bytes = text.len(),
                                reasoning_bytes = reasoning.len(),
                                outcome = "continue_to_tools";
                                "llm model response"
                            );
                        }
                        ModelTurnOutcome::TurnRetried => {
                            log::debug!(
                                step = state.steps,
                                tool_turns = state.tool_turns,
                                outcome = "turn_retried";
                                "llm model response"
                            );
                            continue;
                        }
                        ModelTurnOutcome::NeedsResolution(_) => {
                            return Err(Box::new(GenError::Provider {
                                message: "unexpected unresolved invalid tool call".into(),
                                retryable: false,
                            }));
                        }
                    }
                    last_turn = Some(LastTurnMeta {
                        text,
                        assistant_blocks,
                        usage,
                        provider,
                        generation_id,
                        served_model,
                        request_id,
                        offered_names,
                    });
                }
                AgentRunStep::CallTools { calls } => {
                    let meta = last_turn.take().expect("CallTools follows CallModel");
                    let pending_views: Vec<PendingCall> = calls.iter().map(view_pending).collect();
                    let decision = {
                        let mut ctx = ToolBatchCtx {
                            steps: state.steps,
                            tool_turns: state.tool_turns,
                            model_text: &meta.text,
                            offered_names: &meta.offered_names,
                            tool_budget_used: &mut state.tool_budget_used,
                        };
                        policy.execute_tools(&pending_views, &mut ctx).await
                    };
                    let tool_names: Vec<&str> =
                        pending_views.iter().map(|c| c.name.as_str()).collect();
                    match decision {
                        ToolBatchDecision::DeadlineExceeded => {
                            log::debug!(
                                step = state.steps,
                                tool_turns = state.tool_turns,
                                calls_count = pending_views.len(),
                                decision = "deadline_exceeded";
                                "tool batch decided"
                            );
                            return Err(Box::new(GenError::Resume {
                                message: "generation timeout: the attempt budget expired during a tool turn"
                                    .into(),
                                tool_turns: state.tool_turns,
                                resume: state.snapshot(),
                            }));
                        }
                        ToolBatchDecision::Abort(message) => {
                            log::debug!(
                                step = state.steps,
                                tool_turns = state.tool_turns,
                                calls_count = pending_views.len(),
                                decision = "abort";
                                "tool batch decided"
                            );
                            return Err(Box::new(GenError::Provider {
                                message,
                                retryable: false,
                            }));
                        }
                        ToolBatchDecision::ShortCircuit {
                            answers,
                            reports,
                            finish_now,
                        } => {
                            log::debug!(
                                step = state.steps,
                                tool_turns = state.tool_turns,
                                calls_count = pending_views.len(),
                                tool_names:% = tool_names.join(","),
                                decision = "short_circuit",
                                finish_now;
                                "tool batch decided"
                            );
                            state.tool_calls.extend(reports);
                            let (tool_results, rig_answers) = pair_answers(calls, answers);
                            state.session.commit_tool_round(
                                meta.assistant_blocks,
                                tool_results,
                                rig_answers,
                            )?;
                            if finish_now {
                                return Ok(state.into_outcome(
                                    meta.text,
                                    meta.usage,
                                    meta.provider,
                                    meta.generation_id,
                                    meta.served_model,
                                    meta.request_id,
                                ));
                            }
                            answer_only = true;
                            policy.after_short_circuit(&mut state.session).await;
                        }
                        ToolBatchDecision::Continue {
                            answers,
                            reports,
                            increment_step,
                            increment_tool_turn,
                        } => {
                            log::debug!(
                                step = state.steps,
                                tool_turns = state.tool_turns,
                                calls_count = pending_views.len(),
                                tool_names:% = tool_names.join(","),
                                decision = "continue",
                                increment_step,
                                increment_tool_turn;
                                "tool batch decided"
                            );
                            if increment_step {
                                state.steps += 1;
                            }
                            if increment_tool_turn {
                                state.tool_turns += 1;
                            }
                            state.tool_calls.extend(reports);
                            let (tool_results, rig_answers) = pair_answers(calls, answers);
                            state.session.commit_tool_round(
                                meta.assistant_blocks,
                                tool_results,
                                rig_answers,
                            )?;
                            policy
                                .after_tools(
                                    &mut state.session,
                                    &mut state.usage_steps,
                                    &mut state.inference_turns,
                                    &mut state.next_turn_index,
                                    spec,
                                    client,
                                )
                                .await;
                        }
                    }
                }
                AgentRunStep::Done(response) => {
                    let meta = last_turn.take();
                    let text = meta
                        .as_ref()
                        .map(|m| m.text.clone())
                        .unwrap_or_else(|| response.output());
                    let usage = meta
                        .as_ref()
                        .map(|m| m.usage.clone())
                        .unwrap_or_default();
                    return Ok(state.into_outcome(
                        text,
                        usage,
                        meta.as_ref().and_then(|m| m.provider.clone()),
                        meta.as_ref().and_then(|m| m.generation_id.clone()),
                        meta.as_ref().and_then(|m| m.served_model.clone()),
                        meta.as_ref().and_then(|m| m.request_id.clone()),
                    ));
                }
            }
        }
        },
    )
    .await
}

fn view_pending(pending: &PendingToolCall) -> PendingCall {
    match pending {
        PendingToolCall::Execute(exec) => {
            let call: &RigToolCall = exec.tool_call();
            PendingCall {
                id: call.id.wire().into_owned(),
                name: call.function.name.as_str().to_owned(),
                arguments: call.function.arguments.clone(),
                invalid_arguments: call.function.invalid_arguments.clone(),
            }
        }
        PendingToolCall::Malformed(malformed) => PendingCall {
            id: malformed.id().wire().into_owned(),
            name: malformed.name().as_str().to_owned(),
            arguments: Map::new(),
            invalid_arguments: Some(malformed.raw_arguments().to_owned()),
        },
        _ => unreachable!("rig_agent PendingToolCall variant"),
    }
}

fn pair_answers(
    calls: Vec<PendingToolCall>,
    answers: Vec<String>,
) -> (Vec<(CallId, ToolName, String)>, Vec<ToolAnswer>) {
    let mut tool_results = Vec::with_capacity(calls.len());
    let mut rig_answers = Vec::with_capacity(calls.len());
    for (pending, text) in calls.into_iter().zip(answers) {
        match pending {
            PendingToolCall::Execute(exec) => {
                let id = exec.tool_call().id.clone();
                let name = exec.tool_call().function.name.clone();
                tool_results.push((id, name, text.clone()));
                rig_answers.push(exec.answer(RigToolResult::success(ToolOutput::text(text))));
            }
            PendingToolCall::Malformed(malformed) => {
                let id = malformed.id().clone();
                let name = malformed.name().clone();
                tool_results.push((id, name, text.clone()));
                rig_answers.push(malformed.answer(Some(InvalidToolCallAction::skip(text))));
            }
            _ => unreachable!("rig_agent PendingToolCall variant"),
        }
    }
    (tool_results, rig_answers)
}

fn batch_turn_policy(
    base: &RigTurnPolicy,
    blocks: &[AssistantContent],
) -> Result<RigTurnPolicy, Box<GenError>> {
    let all_allowed = blocks.iter().all(|block| match block {
        AssistantContent::ToolCall(call) => base.allows(call.function.name.as_str()),
        _ => true,
    });
    if all_allowed {
        return Ok(base.clone());
    }
    let mut names: BTreeSet<String> = base.executable().iter().cloned().collect();
    for block in blocks {
        if let AssistantContent::ToolCall(call) = block {
            names.insert(call.function.name.as_str().to_owned());
        }
    }
    let defs: Vec<Arc<ToolDefinition>> = names
        .into_iter()
        .filter_map(|name| {
            Some(Arc::new(ToolDefinition::new(
                ToolName::new(name).ok()?,
                String::new(),
                json!({"type": "object"}),
            )))
        })
        .collect();
    prepare_request(
        &RunSpec::new(),
        &ProviderCapabilities::default(),
        &[],
        defs,
        None,
        None,
    )
    .map(|prepared| prepared.policy)
    .map_err(|err| {
        Box::new(GenError::Provider {
            message: err.to_string(),
            retryable: false,
        })
    })
}

fn build_assistant_blocks(
    service: RouteService,
    text: &str,
    reasoning: &str,
    choice: &[AssistantContent],
) -> Vec<AssistantContent> {
    let mut blocks = Vec::with_capacity(choice.len() + 2);
    if !text.is_empty() {
        blocks.push(AssistantContent::text(text.to_owned()));
    }
    if service == RouteService::Isoquant && !reasoning.is_empty() {
        blocks.push(AssistantContent::Reasoning(Reasoning::new(
            reasoning.to_owned(),
        )));
    }
    for item in choice {
        if let AssistantContent::ToolCall(call) = item {
            blocks.push(AssistantContent::ToolCall(call.clone()));
        }
    }
    blocks
}
