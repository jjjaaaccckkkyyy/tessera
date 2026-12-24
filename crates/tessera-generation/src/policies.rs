//! Composable Tessera agent turn policies running on top of
//! `tessera_llm::TurnPolicy` (`AgentRun`).
//!
//! Splits Tessera's domain rules cleanly out of the LLM transport/runtime:
//! - [`TaskGatePolicy`]: dynamic `register_task` / `report_plan` visibility,
//!   batch-atomic first-round registration gate, and `answer_only` recovery.
//! - [`PlanPolicy`]: [`PlanHook::on_tool_round`] emission and explicit
//!   `report_plan` reconciliation.
//! - [`SteeringPolicy`]: drains [`BetweenTurns`] into [`RunSession`].
//! - [`InlineCompactPolicy`]: measures [`RunSession`] size, runs bounded
//!   auxiliary summarization, validates the summary, and splices it in.
//! - [`TesseraTurnPolicy`]: composes all four plus 1 MiB tool-budget clamping
//!   and `max_steps` recursion enforcement.

use std::time::Duration;

use crate::attachments::sanitize_content_for_compaction;
use crate::inflight::{compaction_instructions, valid_summary_for_budget};
use crate::plan::{PlanHook, PlanSource, REPORT_PLAN_TOOL_NAME, RoundCall, ToolRound, round_line};
use crate::prompts::runtime_turn_hint;
use crate::{BetweenTurns, LoopLimits};
use futures::future::join_all;
use serde_json::Value;
use tessera_core::tools::{
    REGISTER_TASK_TOOL_NAME, SET_AGENT_PROMPT_ALREADY_INITIALIZED_ERROR,
    SET_AGENT_PROMPT_SUPERSEDED_ERROR, SET_AGENT_PROMPT_TOOL_NAME, TaskGate, ToolCall,
    ToolExecutor, ToolOutcome, ToolSpec, parse_register_task_arguments,
};
use tessera_llm::{
    BeforeModelCtx, BeforeModelDecision, GenSpec, InferenceTurnReport, LlmClient, PendingCall,
    RunSession, ToolBatchCtx, ToolBatchDecision, ToolCallReport, Turn, TurnPolicy, Usage,
};

/// Per-attempt tool-context budget: accumulated tool output past this clamps
/// into a budget-naming error observation.
pub(crate) const TOOL_CONTEXT_MAX_BYTES: u64 = 1_048_576;

fn is_bookkeeping_tool(name: &str) -> bool {
    name == REGISTER_TASK_TOOL_NAME
        || name == REPORT_PLAN_TOOL_NAME
        || name == SET_AGENT_PROMPT_TOOL_NAME
}

fn is_set_agent_prompt_terminal(outcome: &ToolOutcome) -> bool {
    !outcome.is_error
        || matches!(
            outcome.error.as_deref(),
            Some(SET_AGENT_PROMPT_ALREADY_INITIALIZED_ERROR | SET_AGENT_PROMPT_SUPERSEDED_ERROR)
        )
}

struct TaskGatePolicy<'a> {
    gate: Option<&'a dyn TaskGate>,
    accepted_before_turn: bool,
    agent_prompt_settled: bool,
}

impl<'a> TaskGatePolicy<'a> {
    fn new(gate: Option<&'a dyn TaskGate>) -> Self {
        Self {
            gate,
            accepted_before_turn: false,
            agent_prompt_settled: false,
        }
    }

    fn mark_agent_prompt_settled(&mut self) {
        self.agent_prompt_settled = true;
    }

    fn registration_available(&self) -> bool {
        self.gate.is_some_and(TaskGate::registration_available)
    }

    fn task_accepted(&self) -> bool {
        self.gate.is_some_and(TaskGate::task_accepted)
    }

    fn filter_offered<'t>(
        &mut self,
        tools: &'t [ToolSpec],
        answer_only: bool,
    ) -> Vec<&'t ToolSpec> {
        let accepted = self.task_accepted();
        self.accepted_before_turn = accepted;
        let hidden = if accepted {
            REGISTER_TASK_TOOL_NAME
        } else {
            REPORT_PLAN_TOOL_NAME
        };
        tools
            .iter()
            .filter(|tool| {
                !answer_only
                    && tool.name != hidden
                    && !(self.agent_prompt_settled && tool.name == SET_AGENT_PROMPT_TOOL_NAME)
            })
            .collect()
    }
}

struct PlanPolicy<'a> {
    hook: &'a dyn PlanHook,
}

impl<'a> PlanPolicy<'a> {
    fn new(hook: &'a dyn PlanHook) -> Self {
        Self { hook }
    }

    fn notify_and_reconcile(
        &self,
        round: &ToolRound<'_>,
        calls: &[PendingCall],
        outcomes: &mut [ToolOutcome],
    ) {
        let explicit_won = matches!(
            round_line(round),
            Some((_, ref sources)) if sources == &[PlanSource::ReportPlan]
        );
        if !explicit_won {
            return;
        }
        let mut first = true;
        for (index, call) in calls.iter().enumerate() {
            if call.name != REPORT_PLAN_TOOL_NAME || call.invalid_arguments.is_some() {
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
}

struct SteeringPolicy<'a, B> {
    boundary: Option<&'a mut B>,
}

impl<'a, B: BetweenTurns> SteeringPolicy<'a, B> {
    fn new(boundary: Option<&'a mut B>) -> Self {
        Self { boundary }
    }

    async fn drain(&mut self, session: &mut RunSession) -> bool {
        let Some(boundary) = self.boundary.as_deref_mut() else {
            return false;
        };
        let turns = boundary.between_turns().await;
        session.append_user_turns(turns)
    }
}

struct InlineCompactPolicy {
    limits: LoopLimits,
}

impl InlineCompactPolicy {
    fn new(limits: LoopLimits) -> Self {
        Self { limits }
    }

    async fn maybe_compact(
        &self,
        session: &mut RunSession,
        usage_steps: &mut Vec<Usage>,
        inference_turns: &mut Vec<InferenceTurnReport>,
        next_turn_index: &mut u64,
        spec: &GenSpec,
        client: &LlmClient,
    ) -> bool {
        if !self.limits.compaction_enabled {
            return false;
        }
        let (transcript_bytes, estimated_tokens) =
            session.size_bytes_and_tokens(&spec.prompt_parts);
        if estimated_tokens <= self.limits.compaction_token_threshold {
            return false;
        }
        let eligible = session.eligible_compaction_indices(self.limits.compaction_keep_messages);
        if eligible.is_empty() {
            return false;
        }
        let started = std::time::Instant::now();
        let records = session.compaction_records_json(&eligible, sanitize_content_for_compaction);
        let timeout = Duration::from_millis(self.limits.compaction_timeout_ms);
        let target_tokens = self.limits.compaction_summary_target_tokens;
        let instructions = compaction_instructions(target_tokens);
        let compaction_route = self
            .limits
            .compaction_routes
            .as_ref()
            .and_then(|routes| routes.first());
        let summary_spec = match compaction_route {
            Some(route) => GenSpec {
                service: route.service,
                model: route.model.clone(),
                messages: vec![Turn::system(instructions)],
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
                messages: vec![Turn::system(instructions)],
                prompt: records,
                prompt_parts: Vec::new(),
                temperature: spec.temperature,
                max_output_tokens: Some(
                    tessera_core::envelope::COMPACTION_INFERENCE_DEFAULT_MAX_OUTPUT_TOKENS,
                ),
                effort: spec.effort,
                routing: spec.routing.clone(),
                idle: timeout,
                session_id: None,
                cache_anchors: None,
            },
        };
        let summary = tokio::time::timeout(timeout, client.complete(&summary_spec, |_| {})).await;
        let text = summary
            .ok()
            .and_then(|outcome| outcome.ok())
            .and_then(|(outcome, complete_text)| {
                usage_steps.push(outcome.usage);
                for mut turn in outcome.inference_turns {
                    turn.turn_index = *next_turn_index;
                    *next_turn_index = next_turn_index.saturating_add(1);
                    inference_turns.push(turn);
                }
                complete_text.then_some(outcome.text)
            })
            .unwrap_or_default();
        if !valid_summary_for_budget(&text, target_tokens) {
            log::warn!(
                transcriptBytes = transcript_bytes,
                estimatedTokens = estimated_tokens,
                eligibleMessages = eligible.len(),
                outcome = if started.elapsed() >= timeout {
                    "timeout"
                } else {
                    "invalid_summary"
                };
                "context compaction produced no usable summary; continuing with uncompacted history"
            );
            return false;
        }
        session.replace_compacted(&eligible, &text);
        true
    }
}

/// Composed Tessera agent policy plugged into `tessera_llm::LlmClient::run_agent`.
pub(crate) struct TesseraTurnPolicy<'a, E, B> {
    tools: &'a [ToolSpec],
    executor: &'a E,
    task_gate: TaskGatePolicy<'a>,
    plan: PlanPolicy<'a>,
    steering: SteeringPolicy<'a, B>,
    compaction: InlineCompactPolicy,
}

impl<'a, E: ToolExecutor, B: BetweenTurns> TesseraTurnPolicy<'a, E, B> {
    pub(crate) fn new(
        tools: &'a [ToolSpec],
        executor: &'a E,
        task_gate: Option<&'a dyn TaskGate>,
        hook: &'a dyn PlanHook,
        boundary: Option<&'a mut B>,
        limits: LoopLimits,
    ) -> Self {
        Self {
            tools,
            executor,
            task_gate: TaskGatePolicy::new(task_gate),
            plan: PlanPolicy::new(hook),
            steering: SteeringPolicy::new(boundary),
            compaction: InlineCompactPolicy::new(limits),
        }
    }
}

impl<E: ToolExecutor, B: BetweenTurns> TurnPolicy for TesseraTurnPolicy<'_, E, B> {
    fn before_model<'a>(&'a mut self, ctx: &BeforeModelCtx<'_>) -> BeforeModelDecision<'a> {
        let offered = self.task_gate.filter_offered(self.tools, ctx.answer_only);
        let turn_hint = (!offered.is_empty())
            .then(|| runtime_turn_hint(ctx.tool_turns, self.compaction.limits.hint_turns));
        BeforeModelDecision {
            offered_tools: offered,
            turn_hint,
        }
    }

    async fn execute_tools<'a>(
        &'a mut self,
        calls: &'a [PendingCall],
        ctx: &'a mut ToolBatchCtx<'a>,
    ) -> ToolBatchDecision {
        let accepted_before = self.task_gate.accepted_before_turn;
        let available = self.task_gate.registration_available();
        let register_name = REGISTER_TASK_TOOL_NAME;

        let has_setup = calls
            .iter()
            .any(|call| call.name == SET_AGENT_PROMPT_TOOL_NAME);
        let substantive = calls.iter().any(|call| !is_bookkeeping_tool(&call.name));
        let setup_only_bypass = has_setup && !substantive;

        let register_positions: Vec<usize> = calls
            .iter()
            .enumerate()
            .filter(|(_, call)| call.name == register_name)
            .map(|(index, _)| index)
            .collect();
        let register_index = (register_positions.len() == 1).then(|| register_positions[0]);
        let single_valid = register_index.is_some_and(|index| {
            let call = &calls[index];
            call.invalid_arguments.is_none()
                && parse_register_task_arguments(&Value::Object(call.arguments.clone())).is_ok()
        });

        let gate_substantive = calls.iter().any(|call| {
            !is_bookkeeping_tool(&call.name)
                && call.invalid_arguments.is_none()
                && self.tools.iter().any(|tool| tool.name == call.name)
        });

        if !accepted_before && single_valid && !gate_substantive && !has_setup {
            log::debug!(
                step = ctx.steps,
                tool_turns = ctx.tool_turns,
                calls_count = calls.len(),
                finish_now = !ctx.model_text.is_empty();
                "tool batch short-circuited on registration"
            );
            let mut answers = Vec::with_capacity(calls.len());
            let mut reports = Vec::with_capacity(calls.len());
            for call in calls {
                let outcome = if call.name == register_name || call.name == REPORT_PLAN_TOOL_NAME {
                    ToolOutcome::ok(r#"{"status":"skipped","reason":"no substantive tool work"}"#)
                } else if call.invalid_arguments.is_some() {
                    ToolOutcome::error("invalid tool arguments")
                } else {
                    ToolOutcome::error(format!("unknown tool: {}", call.name))
                };
                reports.push(report_for_call(call, &outcome, ctx.steps, None));
                answers.push(outcome.text);
            }
            return ToolBatchDecision::ShortCircuit {
                answers,
                reports,
                finish_now: !ctx.model_text.is_empty(),
            };
        }

        let mut by_index: Vec<Option<ToolOutcome>> = vec![None; calls.len()];
        let mut timings: Vec<Option<(u64, u64)>> = vec![None; calls.len()];
        let rejected = !setup_only_bypass
            && available
            && !accepted_before
            && (register_positions.len() != 1 || !single_valid);
        if rejected {
            log::debug!(
                step = ctx.steps,
                tool_turns = ctx.tool_turns,
                calls_count = calls.len(),
                register_count = register_positions.len(),
                single_valid;
                "tool batch rejected by task gate"
            );
            let reason = if register_positions.len() != 1 {
                "initial tool work requires exactly one register_task call in the same batch"
            } else {
                "register_task expected only description, a nonempty string, and estimatedTurns, a positive integer"
            };
            let outcome = ToolOutcome::error(format!(
                "{reason}; no calls executed. Correct the registration and resubmit it with the intended work."
            ));
            by_index = vec![Some(outcome); calls.len()];
        } else {
            if accepted_before {
                for (index, call) in calls.iter().enumerate() {
                    if call.name == register_name {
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
                let (outcome, span) = execute_one(self.executor, &calls[index]).await;
                by_index[index] = Some(outcome);
                timings[index] = span;
            }
            if available && !setup_only_bypass && !self.task_gate.task_accepted() {
                for slot in &mut by_index {
                    if slot.is_none() {
                        *slot = Some(ToolOutcome::error(
                            "no calls executed without accepted task registration; resubmit one valid register_task call with the intended work.",
                        ));
                    }
                }
            }
        }

        let registered = self.task_gate.task_accepted();
        let registered_now = registered && !accepted_before;
        let blocked = !setup_only_bypass && available && !registered;

        let mcp_only = gate_substantive
            && calls.iter().all(|call| {
                is_bookkeeping_tool(&call.name)
                    || call.invalid_arguments.is_some()
                    || !ctx.offered_names.iter().any(|name| name == &call.name)
                    || (call.name != "web_search" && call.name != "web_fetch")
            });

        let arg_values: Vec<Option<Value>> = calls
            .iter()
            .map(|call| {
                call.invalid_arguments
                    .is_none()
                    .then(|| Value::Object(call.arguments.clone()))
            })
            .collect();
        let round_calls: Vec<RoundCall<'_>> = calls
            .iter()
            .zip(arg_values.iter())
            .map(|(call, arguments)| RoundCall {
                name: call.name.as_str(),
                arguments: arguments.as_ref(),
            })
            .collect();
        let round = ToolRound {
            iteration: ctx.steps + 1,
            calls: &round_calls,
            blocked,
            registered,
            registered_now,
            mcp_only,
        };
        self.plan.hook.on_tool_round(&round);

        let pending_indices: Vec<usize> = (0..calls.len())
            .filter(|index| by_index[*index].is_none())
            .collect();
        let executor = self.executor;
        let rest = join_all(pending_indices.iter().map(|&index| {
            let call = &calls[index];
            async move {
                let (outcome, span) = execute_one(executor, call).await;
                (index, outcome, span)
            }
        }))
        .await;
        for (index, outcome, span) in rest {
            by_index[index] = Some(outcome);
            timings[index] = span;
        }

        let mut outcomes: Vec<ToolOutcome> = by_index
            .into_iter()
            .map(|outcome| outcome.expect("every call dispatched exactly once"))
            .collect();
        if outcomes.iter().any(|outcome| outcome.deadline_exceeded) {
            return ToolBatchDecision::DeadlineExceeded;
        }

        let next_steps = ctx.steps + 1;
        if next_steps > self.compaction.limits.max_steps {
            return ToolBatchDecision::Abort(format!(
                "generation recursion limit exceeded after {next_steps} tool rounds"
            ));
        }

        self.plan.notify_and_reconcile(&round, calls, &mut outcomes);

        for (call, outcome) in calls.iter().zip(outcomes.iter()) {
            if call.name == SET_AGENT_PROMPT_TOOL_NAME && is_set_agent_prompt_terminal(outcome) {
                self.task_gate.mark_agent_prompt_settled();
            }
        }

        let mut answers = Vec::with_capacity(calls.len());
        let mut reports = Vec::with_capacity(calls.len());
        for ((call, outcome), span) in calls.iter().zip(outcomes).zip(timings) {
            reports.push(report_for_call(call, &outcome, ctx.steps, span));
            answers.push(outcome.text);
        }
        clamp_tool_budget(&mut answers, &mut reports, ctx.tool_budget_used);

        ToolBatchDecision::Continue {
            answers,
            reports,
            increment_step: true,
            increment_tool_turn: substantive && !blocked,
        }
    }

    async fn after_tools<'a>(
        &'a mut self,
        session: &'a mut RunSession,
        usage_steps: &'a mut Vec<Usage>,
        inference_turns: &'a mut Vec<InferenceTurnReport>,
        next_turn_index: &'a mut u64,
        spec: &'a GenSpec,
        client: &'a LlmClient,
    ) {
        self.steering.drain(session).await;
        self.compaction
            .maybe_compact(
                session,
                usage_steps,
                inference_turns,
                next_turn_index,
                spec,
                client,
            )
            .await;
    }

    async fn after_short_circuit<'a>(&'a mut self, session: &'a mut RunSession) {
        self.steering.drain(session).await;
    }
}

async fn execute_one(
    executor: &impl ToolExecutor,
    call: &PendingCall,
) -> (ToolOutcome, Option<(u64, u64)>) {
    let started_at_ms = tessera_core::types::now_epoch_ms();
    let started = std::time::Instant::now();
    let mut outcome = match &call.invalid_arguments {
        Some(raw) => ToolOutcome::error(format!("invalid tool arguments: {raw}")),
        None => {
            executor
                .execute(&ToolCall {
                    id: call.id.clone(),
                    name: call.name.clone(),
                    arguments: Value::Object(call.arguments.clone()),
                })
                .await
        }
    };
    let ended_at_ms = tessera_core::types::now_epoch_ms().max(started_at_ms);
    if call.invalid_arguments.is_none() {
        outcome.latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    }
    (outcome, Some((started_at_ms, ended_at_ms)))
}

fn report_for_call(
    call: &PendingCall,
    outcome: &ToolOutcome,
    round_index: u64,
    timing: Option<(u64, u64)>,
) -> ToolCallReport {
    ToolCallReport {
        tool: call.name.clone(),
        call_id: Some(call.id.clone()),
        ok: !outcome.is_error,
        error: outcome.error.clone(),
        latency_ms: outcome.latency_ms,
        started_at_ms: timing.map(|(s, _)| s),
        ended_at_ms: timing.map(|(_, e)| e),
        result_count: outcome.result_count,
        provider: outcome.provider.clone(),
        tier: outcome.tier.clone(),
        served_mode: outcome.served_mode.clone(),
        fetch: outcome.fetch_stats.clone(),
        input: Some(Value::Object(call.arguments.clone()).to_string()),
        shrink: outcome.shrink.clone(),
        ask: outcome.ask.clone(),
        output: outcome.text.clone(),
        round_index,
    }
}

fn clamp_tool_budget(
    answers: &mut [String],
    reports: &mut [ToolCallReport],
    tool_budget_used: &mut u64,
) {
    for (index, text) in answers.iter_mut().enumerate() {
        let bytes = text.len() as u64;
        let remaining = TOOL_CONTEXT_MAX_BYTES.saturating_sub(*tool_budget_used);
        if bytes <= remaining {
            *tool_budget_used += bytes;
            continue;
        }
        let clamped = ToolOutcome::error(format!(
            "tool output ({bytes} bytes) exceeds remaining per-attempt tool context budget ({remaining} of {TOOL_CONTEXT_MAX_BYTES} bytes remaining); synthesize from gathered evidence or issue a narrower query"
        ));
        *text = clamped.text;
        *tool_budget_used =
            TOOL_CONTEXT_MAX_BYTES.min(tool_budget_used.saturating_add(text.len() as u64));
        if let Some(report) = reports.get_mut(index) {
            report.ok = false;
            report.error = Some("tool_context_budget_exceeded".into());
        }
        log::warn!(
            bytes,
            remaining,
            max_bytes = TOOL_CONTEXT_MAX_BYTES;
            "tool output exceeds the per-attempt tool context budget; clamped to an error observation"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use serde_json::{Map, json};
    use tessera_core::tools::{SET_AGENT_PROMPT_UNAVAILABLE_ERROR, set_agent_prompt_tool_spec};

    use super::*;
    use crate::plan::{NoopPlanHook, report_plan_tool_spec};

    struct TestGate {
        available: bool,
        accepted: AtomicBool,
    }

    impl TaskGate for TestGate {
        fn registration_available(&self) -> bool {
            self.available
        }

        fn task_accepted(&self) -> bool {
            self.accepted.load(Ordering::SeqCst)
        }
    }

    struct StubExecutor<'a> {
        gate: Option<&'a TestGate>,
        setup_outcome: ToolOutcome,
        setup_calls: AtomicUsize,
        search_calls: AtomicUsize,
    }

    impl ToolExecutor for StubExecutor<'_> {
        async fn execute(&self, call: &ToolCall) -> ToolOutcome {
            match call.name.as_str() {
                REGISTER_TASK_TOOL_NAME => {
                    if let Some(gate) = self.gate {
                        gate.accepted.store(true, Ordering::SeqCst);
                    }
                    ToolOutcome::ok(r#"{"status":"accepted"}"#)
                }
                SET_AGENT_PROMPT_TOOL_NAME => {
                    self.setup_calls.fetch_add(1, Ordering::SeqCst);
                    self.setup_outcome.clone()
                }
                REPORT_PLAN_TOOL_NAME => ToolOutcome::ok(r#"{"status":"accepted"}"#),
                "web_search" => {
                    self.search_calls.fetch_add(1, Ordering::SeqCst);
                    ToolOutcome::ok(r#"[]"#)
                }
                other => ToolOutcome::error(format!("unknown tool: {other}")),
            }
        }
    }

    struct NoBoundary;

    impl BetweenTurns for NoBoundary {
        async fn between_turns(&mut self) -> Vec<Turn> {
            Vec::new()
        }
    }

    fn test_spec() -> GenSpec {
        GenSpec {
            service: tessera_core::envelope::RouteService::OpenRouter,
            model: "test/model".into(),
            messages: vec![],
            prompt: "hi".into(),
            prompt_parts: vec![],
            temperature: None,
            max_output_tokens: None,
            effort: None,
            routing: Default::default(),
            idle: Duration::from_secs(10),
            session_id: None,
            cache_anchors: None,
        }
    }

    fn test_tools() -> Vec<ToolSpec> {
        vec![
            tessera_core::tools::register_task_tool_spec(),
            report_plan_tool_spec(),
            set_agent_prompt_tool_spec(),
            ToolSpec {
                name: "web_search".into(),
                description: "search".into(),
                parameters: json!({"type": "object"}),
            },
        ]
    }

    fn call(name: &str, args: Value) -> PendingCall {
        let map = match args {
            Value::Object(m) => m,
            _ => Map::new(),
        };
        PendingCall {
            id: format!("call-{name}"),
            name: name.into(),
            arguments: map,
            invalid_arguments: None,
        }
    }

    fn offered_names(
        policy: &mut TesseraTurnPolicy<'_, StubExecutor<'_>, NoBoundary>,
        spec: &GenSpec,
        tool_turns: u64,
    ) -> (Vec<String>, Option<String>) {
        let decision = policy.before_model(&BeforeModelCtx {
            tool_turns,
            steps: 0,
            answer_only: false,
            spec,
        });
        let names = decision
            .offered_tools
            .iter()
            .map(|t| t.name.clone())
            .collect();
        (names, decision.turn_hint)
    }

    struct RecordingPlanHook {
        blocked: std::sync::Mutex<Vec<bool>>,
    }

    impl PlanHook for RecordingPlanHook {
        fn on_tool_round(&self, round: &ToolRound<'_>) {
            self.blocked.lock().unwrap().push(round.blocked);
        }
    }

    #[tokio::test]
    async fn setup_only_bypasses_task_gate_skips_tool_turn_and_hides_after_save() {
        let tools = test_tools();
        let gate = TestGate {
            available: true,
            accepted: AtomicBool::new(false),
        };
        let executor = StubExecutor {
            gate: Some(&gate),
            setup_outcome: ToolOutcome::ok(
                r#"{"status":"saved","revision":1,"note":"Prompt saved and will apply starting on the next turn."}"#,
            ),
            setup_calls: AtomicUsize::new(0),
            search_calls: AtomicUsize::new(0),
        };
        let hook = RecordingPlanHook {
            blocked: std::sync::Mutex::new(Vec::new()),
        };
        let spec = test_spec();
        let mut policy: TesseraTurnPolicy<'_, _, NoBoundary> = TesseraTurnPolicy::new(
            &tools,
            &executor,
            Some(&gate),
            &hook,
            None,
            LoopLimits::default(),
        );

        let (initial_offered, initial_hint) = offered_names(&mut policy, &spec, 0);
        assert!(initial_offered.contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));
        assert_eq!(
            initial_hint.as_deref(),
            Some(
                r#"<system-reminder type="runtime-turn-hint">Completed tool turns: 0. Suggested total: 6.</system-reminder>"#
            )
        );

        let calls = vec![call(
            SET_AGENT_PROMPT_TOOL_NAME,
            json!({"prompt": "Be concise."}),
        )];
        let mut budget = 0;
        let decision = policy
            .execute_tools(
                &calls,
                &mut ToolBatchCtx {
                    steps: 0,
                    tool_turns: 0,
                    model_text: "",
                    offered_names: &initial_offered,
                    tool_budget_used: &mut budget,
                },
            )
            .await;
        match decision {
            ToolBatchDecision::Continue {
                increment_tool_turn,
                answers,
                ..
            } => {
                assert!(
                    !increment_tool_turn,
                    "setup-only batch must not count toward tool_turns"
                );
                assert!(answers[0].contains(r#""status":"saved""#));
            }
            _ => panic!("expected Continue"),
        }
        assert_eq!(executor.setup_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *hook.blocked.lock().unwrap(),
            vec![false],
            "bypassed setup-only round must not emit blocked tool status"
        );

        let (next_offered, next_hint) = offered_names(&mut policy, &spec, 0);
        assert!(
            !next_offered.contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
            "set_agent_prompt must be hidden after successful save"
        );
        assert!(
            next_hint
                .as_deref()
                .unwrap()
                .contains("Completed tool turns: 0."),
            "runtime_turn_hint stays at 0 after setup-only batch"
        );
    }

    #[tokio::test]
    async fn setup_with_report_plan_bypasses_gate_and_does_not_count_tool_turn() {
        let tools = test_tools();
        let gate = TestGate {
            available: true,
            accepted: AtomicBool::new(false),
        };
        let executor = StubExecutor {
            gate: Some(&gate),
            setup_outcome: ToolOutcome::ok(r#"{"status":"saved","revision":1}"#),
            setup_calls: AtomicUsize::new(0),
            search_calls: AtomicUsize::new(0),
        };
        let hook = NoopPlanHook;
        let spec = test_spec();
        let mut policy: TesseraTurnPolicy<'_, _, NoBoundary> = TesseraTurnPolicy::new(
            &tools,
            &executor,
            Some(&gate),
            &hook,
            None,
            LoopLimits::default(),
        );

        let (offered, _) = offered_names(&mut policy, &spec, 0);
        let calls = vec![
            call(SET_AGENT_PROMPT_TOOL_NAME, json!({"prompt": "Be concise."})),
            call(REPORT_PLAN_TOOL_NAME, json!({"plan": "Setting up"})),
        ];
        let mut budget = 0;
        let decision = policy
            .execute_tools(
                &calls,
                &mut ToolBatchCtx {
                    steps: 0,
                    tool_turns: 0,
                    model_text: "",
                    offered_names: &offered,
                    tool_budget_used: &mut budget,
                },
            )
            .await;
        match decision {
            ToolBatchDecision::Continue {
                increment_tool_turn,
                reports,
                ..
            } => {
                assert!(!increment_tool_turn);
                assert!(reports[0].ok);
                assert!(reports[1].ok);
            }
            _ => panic!("expected Continue"),
        }
        assert_eq!(executor.setup_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn setup_with_register_task_only_executes_setup_without_short_circuiting() {
        let tools = test_tools();
        let gate = TestGate {
            available: true,
            accepted: AtomicBool::new(false),
        };
        let executor = StubExecutor {
            gate: Some(&gate),
            setup_outcome: ToolOutcome::ok(r#"{"status":"saved","revision":1}"#),
            setup_calls: AtomicUsize::new(0),
            search_calls: AtomicUsize::new(0),
        };
        let hook = NoopPlanHook;
        let spec = test_spec();
        let mut policy: TesseraTurnPolicy<'_, _, NoBoundary> = TesseraTurnPolicy::new(
            &tools,
            &executor,
            Some(&gate),
            &hook,
            None,
            LoopLimits::default(),
        );

        let (offered, _) = offered_names(&mut policy, &spec, 0);
        let calls = vec![
            call(
                REGISTER_TASK_TOOL_NAME,
                json!({"description": "Setup", "estimatedTurns": 1}),
            ),
            call(SET_AGENT_PROMPT_TOOL_NAME, json!({"prompt": "Be concise."})),
        ];
        let mut budget = 0;
        let decision = policy
            .execute_tools(
                &calls,
                &mut ToolBatchCtx {
                    steps: 0,
                    tool_turns: 0,
                    model_text: "",
                    offered_names: &offered,
                    tool_budget_used: &mut budget,
                },
            )
            .await;
        match decision {
            ToolBatchDecision::Continue {
                increment_tool_turn,
                answers,
                reports,
                ..
            } => {
                assert!(!increment_tool_turn);
                assert!(answers[0].contains("skipped"));
                assert!(reports[1].ok);
            }
            _ => panic!("expected Continue instead of short-circuit"),
        }
        assert_eq!(executor.setup_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn setup_paired_with_substantive_tool_enforces_normal_task_gate() {
        let tools = test_tools();
        let gate = TestGate {
            available: true,
            accepted: AtomicBool::new(false),
        };
        let executor = StubExecutor {
            gate: Some(&gate),
            setup_outcome: ToolOutcome::ok(r#"{"status":"saved","revision":1}"#),
            setup_calls: AtomicUsize::new(0),
            search_calls: AtomicUsize::new(0),
        };
        let hook = NoopPlanHook;
        let spec = test_spec();
        let mut policy: TesseraTurnPolicy<'_, _, NoBoundary> = TesseraTurnPolicy::new(
            &tools,
            &executor,
            Some(&gate),
            &hook,
            None,
            LoopLimits::default(),
        );

        let (offered, _) = offered_names(&mut policy, &spec, 0);
        let calls = vec![
            call(SET_AGENT_PROMPT_TOOL_NAME, json!({"prompt": "Be concise."})),
            call("web_search", json!({"query": "news"})),
        ];
        let mut budget = 0;
        let decision = policy
            .execute_tools(
                &calls,
                &mut ToolBatchCtx {
                    steps: 0,
                    tool_turns: 0,
                    model_text: "",
                    offered_names: &offered,
                    tool_budget_used: &mut budget,
                },
            )
            .await;
        match decision {
            ToolBatchDecision::Continue {
                increment_tool_turn,
                reports,
                ..
            } => {
                assert!(!increment_tool_turn);
                assert!(!reports[0].ok);
                assert!(!reports[1].ok);
                assert!(
                    reports[1]
                        .error
                        .as_deref()
                        .unwrap()
                        .contains("register_task")
                );
            }
            _ => panic!("expected Continue with gate rejection"),
        }
        assert_eq!(executor.setup_calls.load(Ordering::SeqCst), 0);
        assert_eq!(executor.search_calls.load(Ordering::SeqCst), 0);
        let (next_offered, _) = offered_names(&mut policy, &spec, 0);
        assert!(next_offered.contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));

        let calls_with_reg = vec![
            call(
                REGISTER_TASK_TOOL_NAME,
                json!({"description": "Search news", "estimatedTurns": 1}),
            ),
            call(SET_AGENT_PROMPT_TOOL_NAME, json!({"prompt": "Be concise."})),
            call("web_search", json!({"query": "news"})),
        ];
        let decision = policy
            .execute_tools(
                &calls_with_reg,
                &mut ToolBatchCtx {
                    steps: 1,
                    tool_turns: 0,
                    model_text: "",
                    offered_names: &next_offered,
                    tool_budget_used: &mut budget,
                },
            )
            .await;
        match decision {
            ToolBatchDecision::Continue {
                increment_tool_turn,
                reports,
                ..
            } => {
                assert!(
                    increment_tool_turn,
                    "substantive call counts toward tool_turns"
                );
                assert!(reports.iter().all(|r| r.ok));
            }
            _ => panic!("expected Continue"),
        }
        assert_eq!(executor.setup_calls.load(Ordering::SeqCst), 1);
        assert_eq!(executor.search_calls.load(Ordering::SeqCst), 1);
        let (after_offered, _) = offered_names(&mut policy, &spec, 1);
        assert!(!after_offered.contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));
    }

    #[tokio::test]
    async fn already_initialized_hides_tool_while_transient_error_keeps_it_offered() {
        let tools = test_tools();
        let hook = NoopPlanHook;
        let spec = test_spec();

        let already = StubExecutor {
            gate: None,
            setup_outcome: ToolOutcome::error(SET_AGENT_PROMPT_ALREADY_INITIALIZED_ERROR),
            setup_calls: AtomicUsize::new(0),
            search_calls: AtomicUsize::new(0),
        };
        let mut policy_already: TesseraTurnPolicy<'_, _, NoBoundary> =
            TesseraTurnPolicy::new(&tools, &already, None, &hook, None, LoopLimits::default());
        let (offered, _) = offered_names(&mut policy_already, &spec, 0);
        let calls = vec![call(
            SET_AGENT_PROMPT_TOOL_NAME,
            json!({"prompt": "Be concise."}),
        )];
        let mut budget = 0;
        let _ = policy_already
            .execute_tools(
                &calls,
                &mut ToolBatchCtx {
                    steps: 0,
                    tool_turns: 0,
                    model_text: "",
                    offered_names: &offered,
                    tool_budget_used: &mut budget,
                },
            )
            .await;
        let (next_already, _) = offered_names(&mut policy_already, &spec, 0);
        assert!(
            !next_already.contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
            "AlreadyInitialized must hide set_agent_prompt for remaining rounds"
        );

        let transient = StubExecutor {
            gate: None,
            setup_outcome: ToolOutcome::error(SET_AGENT_PROMPT_UNAVAILABLE_ERROR),
            setup_calls: AtomicUsize::new(0),
            search_calls: AtomicUsize::new(0),
        };
        let mut policy_transient: TesseraTurnPolicy<'_, _, NoBoundary> =
            TesseraTurnPolicy::new(&tools, &transient, None, &hook, None, LoopLimits::default());
        let (offered, _) = offered_names(&mut policy_transient, &spec, 0);
        let _ = policy_transient
            .execute_tools(
                &calls,
                &mut ToolBatchCtx {
                    steps: 0,
                    tool_turns: 0,
                    model_text: "",
                    offered_names: &offered,
                    tool_budget_used: &mut budget,
                },
            )
            .await;
        let (next_transient, _) = offered_names(&mut policy_transient, &spec, 0);
        assert!(
            next_transient.contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
            "transient error must not hide set_agent_prompt"
        );

        let superseded = StubExecutor {
            gate: None,
            setup_outcome: ToolOutcome::error(SET_AGENT_PROMPT_SUPERSEDED_ERROR),
            setup_calls: AtomicUsize::new(0),
            search_calls: AtomicUsize::new(0),
        };
        let mut policy_superseded: TesseraTurnPolicy<'_, _, NoBoundary> = TesseraTurnPolicy::new(
            &tools,
            &superseded,
            None,
            &hook,
            None,
            LoopLimits::default(),
        );
        let (offered, _) = offered_names(&mut policy_superseded, &spec, 0);
        let _ = policy_superseded
            .execute_tools(
                &calls,
                &mut ToolBatchCtx {
                    steps: 0,
                    tool_turns: 0,
                    model_text: "",
                    offered_names: &offered,
                    tool_budget_used: &mut budget,
                },
            )
            .await;
        let (next_superseded, _) = offered_names(&mut policy_superseded, &spec, 0);
        assert!(
            !next_superseded.contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
            "GenerationSuperseded must hide set_agent_prompt for remaining rounds"
        );
    }
}
