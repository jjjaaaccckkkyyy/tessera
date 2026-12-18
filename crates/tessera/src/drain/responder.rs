//! The generation seam: the drain hands a validated Envelope to a
//! [`Responder`] and settles whatever it answers. The stub answers a fixed
//! canned reply; the real responder wraps `tessera::generation`.

use std::future::Future;
use std::time::Duration;

use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use crate::context::ContextStore;
use crate::envelope::Envelope;

pub const STUB_REPLY_TEXT: &str = "Tessera received your message.";

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Reply {
    pub reply_text: String,
    /// Extra delivered-callback fields (usage, effective bounds, ...), merged
    /// into the outcome body after `replyText`.
    pub extra: Map<String, Value>,
    /// The attempt root's span context, carried so post-settle work
    /// (compaction) parents onto this attempt's trace. `None` without a
    /// tracer.
    pub span_context: Option<opentelemetry::trace::SpanContext>,
}

impl Reply {
    pub fn text(reply_text: impl Into<String>) -> Self {
        Self {
            reply_text: reply_text.into(),
            extra: Map::new(),
            span_context: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AttemptError {
    /// Leave the message for visibility expiry; a redelivery tries again.
    #[error("{0}")]
    Retryable(String),
    /// Settle `failed-deterministic` with this error; retrying cannot help.
    /// The attempt root's span context ferries along so the settle still
    /// parents onto the attempt trace; `None` before the attempt opens.
    #[error("{message}")]
    Permanent {
        message: String,
        span_context: Option<opentelemetry::trace::SpanContext>,
    },
}

impl AttemptError {
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable(_))
    }

    /// A deterministic failure without an attempt trace (yet).
    pub fn permanent(message: impl Into<String>) -> Self {
        Self::Permanent {
            message: message.into(),
            span_context: None,
        }
    }

    /// The context the settle parents onto: the ferried attempt root,
    /// or nothing before the attempt opens and never on retryable errors.
    pub fn span_context(&self) -> Option<&opentelemetry::trace::SpanContext> {
        match self {
            Self::Permanent { span_context, .. } => span_context.as_ref(),
            Self::Retryable(_) => None,
        }
    }

    /// Attach the attempt root's span context for the settle to parent
    /// onto. A no-op on retryable errors, which never settle.
    pub fn with_span_context(
        self,
        span_context: Option<opentelemetry::trace::SpanContext>,
    ) -> Self {
        match self {
            Self::Permanent { message, .. } => Self::Permanent {
                message,
                span_context,
            },
            other => other,
        }
    }
}

pub trait Responder: Send + Sync + 'static {
    /// `cancel` fires when the hold is lost or the daemon gives up on the
    /// attempt; the drain then discards the answer, so stop early.
    /// `delivery_count` is the SQS `ApproximateReceiveCount` (1 on the
    /// first delivery); `None` off the queue falls back to `retries + 1`.
    fn respond(
        &self,
        envelope: &Envelope,
        delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<Reply, AttemptError>> + Send;
}

impl<T: Responder> Responder for std::sync::Arc<T> {
    fn respond(
        &self,
        envelope: &Envelope,
        delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<Reply, AttemptError>> + Send {
        T::respond(self, envelope, delivery_count, cancel)
    }
}

/// Answers [`STUB_REPLY_TEXT`] after an optional delay.
#[derive(Clone, Debug, Default)]
pub struct StubResponder {
    delay: Duration,
}

impl StubResponder {
    pub fn with_delay(delay: Duration) -> Self {
        Self { delay }
    }
}

impl Responder for StubResponder {
    async fn respond(
        &self,
        _envelope: &Envelope,
        _delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(AttemptError::Retryable("attempt cancelled".into())),
            () = tokio::time::sleep(self.delay) => Ok(Reply::text(STUB_REPLY_TEXT)),
        }
    }
}

/// Real generation with prompt serving and attempt traces (T10): resolves
/// the envelope against the operator ceilings, serves the prompt stack
/// (envelope selection, environment default, bundled fallback), traces the
/// attempt with prompt provenance plus settlement metadata, binds MCP tools
/// for the push, hydrates the summary and exchanges from the store, injects
/// steered turns at the start boundary, runs the idle watchdog under the
/// total deadline, and falls back across the inference policy on retryable
/// failures.
/// With [`GenerationResponder::with_context`] the summary and exchanges
/// hydrate from the store; without it they ride empty.
#[derive(Clone)]
pub struct GenerationResponder {
    generator: crate::generation::Generator,
    config: crate::generation::GenerationConfig,
    prompts: crate::generation::PromptSource,
    tracer: crate::observability::Tracer,
    mcp: Option<std::sync::Arc<crate::generation::mcp::McpHandle>>,
    context: Option<ContextStore>,
    memory: Option<std::sync::Arc<std::sync::Mutex<crate::simulate::SessionMemory>>>,
    steering: Option<crate::steering::SteeringDeps>,
    tasks: Option<crate::task::TaskRegistry>,
    search: Option<SearchState>,
    fetch: Option<FetchState>,
    usage: Option<crate::usage::UsageLedger>,
    plans: Option<PlanDeps>,
}

/// The working-line plan seam: the outlet handle the per-round plan events
/// POST through, plus the operator knob. Without this seam no `report_plan`
/// tool is offered and every round drops through the noop hook.
#[derive(Clone)]
struct PlanDeps {
    outlet: crate::outlet::Outlet,
    enabled: bool,
}

/// The search seam: the operator config a push binds against, plus the HTTP
/// client the providers call through.
#[derive(Clone)]
struct SearchState {
    config: crate::generation::SearchConfig,
    http: reqwest::Client,
}

/// The fetch seam: the operator config a push binds against, plus the HTTP
/// client the guarded engine reads through.
#[derive(Clone)]
struct FetchState {
    config: crate::generation::FetchConfig,
    http: reqwest::Client,
}

impl std::fmt::Debug for GenerationResponder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationResponder")
            .field("generator", &"<openrouter client>")
            .field("config", &self.config)
            .field("mcp", &self.mcp.as_ref().map(|_| "<mcp handle>"))
            .field("context_hydrated", &self.context.is_some())
            .finish()
    }
}

impl GenerationResponder {
    pub fn new(
        generator: crate::generation::Generator,
        config: crate::generation::GenerationConfig,
    ) -> Self {
        Self {
            generator,
            config,
            prompts: crate::generation::PromptSource::bundled(),
            tracer: crate::observability::Tracer::disabled(),
            mcp: None,
            context: None,
            memory: None,
            steering: None,
            tasks: None,
            search: None,
            fetch: None,
            usage: None,
            plans: None,
        }
    }

    /// Serve prompts through `prompts`; without this the bundled bodies
    /// serve.
    pub fn with_prompts(mut self, prompts: crate::generation::PromptSource) -> Self {
        self.prompts = prompts;
        self
    }

    /// Trace attempts through `tracer`; without this attempts run untraced.
    pub fn with_tracer(mut self, tracer: crate::observability::Tracer) -> Self {
        self.tracer = tracer;
        self
    }

    /// Attach the MCP toolset ring: per-push binding plus fresh-connection
    /// call execution. Without it the push proceeds MCP-free.
    pub fn with_mcp(mut self, handle: crate::generation::mcp::McpHandle) -> Self {
        self.mcp = Some(std::sync::Arc::new(handle));
        self
    }

    /// Hydrates the prompt stack from the Agent context store: the stored
    /// summary rides as a system message, the stored turns replay in order,
    /// and the incoming human message stays last — so multi-turn continuity
    /// comes from the store alone.
    pub fn with_context(mut self, context: ContextStore) -> Self {
        self.context = Some(context);
        self
    }

    /// Replays the local session's delivered turns ahead of the incoming
    /// human message: the memory's exchanges ride oldest first, exactly as
    /// the store's would. The session memory bypasses the envelope door
    /// (ADR-0001): envelopes never carry context, so the loopback inlet
    /// injects here. A context store wins when both ride; a session without
    /// either generates from bundled prompts alone.
    pub fn with_memory(
        mut self,
        memory: std::sync::Arc<std::sync::Mutex<crate::simulate::SessionMemory>>,
    ) -> Self {
        self.memory = Some(memory);
        self
    }

    /// Wires the steering start boundary: the attempt drains the push's list
    /// once before the first model call and injects what it read. Without a
    /// seam the attempt generates without steering.
    pub fn with_steering(mut self, deps: crate::steering::SteeringDeps) -> Self {
        self.steering = Some(deps);
        self
    }

    /// Offers the built-in `register_task` tool and executes its calls
    /// against the registry: the first batch registers a long generation,
    /// short ones stay unregistered. Without a seam the tool is not offered.
    pub fn with_tasks(mut self, registry: crate::task::TaskRegistry) -> Self {
        self.tasks = Some(registry);
        self
    }

    /// Binds the `web_search` tool for pushes that ask for it: the ladder,
    /// the content gate, and per-entry capability checks resolve per push.
    /// Without a seam no search tool is offered.
    pub fn with_search(mut self, config: crate::generation::SearchConfig) -> Self {
        self.search = Some(SearchState {
            config,
            http: reqwest::Client::new(),
        });
        self
    }

    /// Binds the `web_fetch` tool for pushes that ask for it: unset fields
    /// follow the bundle default, `off` unbinds. Without a seam no fetch
    /// tool is offered.
    pub fn with_fetch(mut self, config: crate::generation::FetchConfig) -> Self {
        self.fetch = Some(FetchState {
            config,
            http: reqwest::Client::new(),
        });
        self
    }

    /// Records every executed leg on the ledger: the terminal-turn frame
    /// rides, and a frameless leg taints the push total instead of recording
    /// a partial sum. Without a ledger generation still delivers, and the
    /// settled outcome carries no `usage`.
    pub fn with_usage(mut self, usage: crate::usage::UsageLedger) -> Self {
        self.usage = Some(usage);
        self
    }

    /// Reports working-line plan events through `outlet` while a push
    /// generates: every executed tool round POSTs its derived line,
    /// best-effort. `enabled` is the operator knob — `false` drops every
    /// line, and the envelope's `reportPlan: false` drops the push's lines.
    /// Without this seam no `report_plan` tool is offered and every round
    /// drops through the noop hook.
    pub fn with_plans(mut self, outlet: crate::outlet::Outlet, enabled: bool) -> Self {
        self.plans = Some(PlanDeps { outlet, enabled });
        self
    }

    /// Records one executed leg: without a ledger this is a no-op, and the
    /// ledger itself fails open, so recording never fails generation.
    async fn record_step(&self, message_id: &str, step: Option<crate::usage::UsageFrame>) {
        if let Some(ledger) = &self.usage {
            ledger.record_step(message_id, step).await;
        }
    }

    /// Records every billed model step in turn order: the source ledger
    /// sums all inference steps, so a multi-turn loop settles the sum of
    /// its turns, not just the terminal one.
    async fn record_steps(&self, message_id: &str, steps: &[crate::generation::Usage]) {
        for step in steps {
            self.record_step(message_id, usage_frame(step)).await;
        }
    }

    /// The start-boundary drain: everything pending injects, malformed
    /// members skip, an empty set is a silent no-op, and a Redis failure
    /// fails open with one WARN so generation continues unread.
    async fn drain_steering(
        &self,
        envelope: &Envelope,
        session: &mut crate::steering::SteeringSession,
    ) -> Vec<crate::generation::Turn> {
        use crate::generation::Turn;
        let Some(deps) = &self.steering else {
            return Vec::new();
        };
        let read = drain_boundary(&mut deps.redis.clone(), &deps.keys, envelope.message_id()).await;
        session.inject(&read).into_iter().map(Turn::user).collect()
    }
}

/// One steering boundary drain: the push's pending list, or empty on a Redis
/// failure — fail open with one WARN so generation continues unread.
async fn drain_boundary(
    redis: &mut redis::aio::ConnectionManager,
    keys: &crate::keys::Keys,
    message_id: &str,
) -> crate::steering::SteeringRead {
    match crate::steering::drain(redis, keys, message_id).await {
        Ok(read) => read,
        Err(error) => {
            tracing::warn!(%error, message_id, "steer read failed; generation continues unread");
            crate::steering::SteeringRead::default()
        }
    }
}

/// The mid-generation steering boundary: the tool loop drains the push's list
/// after every executed tool round, and what it reads rides the next model
/// request. Ids fold into the attempt's session, so `applied` still reports
/// every steer.
struct MidTurnSteering<'a> {
    redis: redis::aio::ConnectionManager,
    keys: crate::keys::Keys,
    message_id: String,
    session: &'a mut crate::steering::SteeringSession,
    task: Option<crate::task::TaskToolExecutor>,
}

impl crate::generation::BetweenTurns for MidTurnSteering<'_> {
    async fn between_turns(&mut self) -> Vec<crate::generation::Turn> {
        let read = drain_boundary(&mut self.redis, &self.keys, &self.message_id).await;
        // The steer node revises the registered description from the first
        // steered entry at every boundary once a registration landed; a
        // failed commit only warns, generation continues.
        if let (Some(task), Some(first)) = (&self.task, read.entries.first()) {
            task.steer_update(first.text.clone()).await;
        }
        self.session
            .inject(&read)
            .into_iter()
            .map(crate::generation::Turn::user)
            .collect()
    }
}

/// The billed-step frame for one executed leg: the terminal turn's reported
/// tokens ride as one step; a leg that reported no usable frame taints the
/// push total instead of recording a partial sum.
fn usage_frame(usage: &crate::generation::Usage) -> Option<crate::usage::UsageFrame> {
    let (Some(input), Some(output)) = (usage.input_tokens, usage.output_tokens) else {
        return None;
    };
    Some(crate::usage::UsageFrame {
        input_tokens: input as i64,
        output_tokens: output as i64,
        total_tokens: (input as i64).saturating_add(output as i64),
        cost_usd: usage.cost_usd,
        cached_input_tokens: usage.cached_input_tokens.map(|cached| cached as i64),
        cost_estimated: usage.cost_estimated,
    })
}

/// Records every executed call on the attempt trace: one round span per
/// loop iteration, with each call a member span carrying its input, the
/// answered observation, the serving dialect, and shrink/retry telemetry.
/// Failed calls (error observations) end ERROR. Reports carry only the
/// error mark, so failures ride without a status message. The loop owner
/// calls this for every executed call, so the trace shows the turn's tool
/// work even when the attempt later settles failed.
fn record_tool_calls(
    attempt: &crate::observability::Attempt,
    calls: &[crate::generation::ToolCallReport],
) {
    let mut index = 0;
    while index < calls.len() {
        let round_index = calls[index].round_index;
        let end = calls[index..]
            .iter()
            .position(|call| call.round_index != round_index)
            .map(|offset| index + offset)
            .unwrap_or(calls.len());
        let round = attempt.start_tool_round();
        for call in &calls[index..end] {
            attempt.record_tool_observation(call, Some(&round));
        }
        round.end();
        index = end;
    }
}

/// Routes one model-requested call: `register_task` to the task seam,
/// `web_search` and `web_fetch` to the bound rings, everything else to the
/// bound MCP tools. Without a tasks seam the working-lines tool is never
/// offered, so its calls can only arrive from a forged history and are
/// refused; unbound search, fetch, and MCP siblings answer unbound the same
/// way.
#[derive(Clone)]
struct CombinedExecutor {
    task: Option<crate::task::TaskToolExecutor>,
    search: Option<SearchExecutor>,
    fetch: Option<FetchExecutor>,
    mcp: Option<crate::generation::mcp::McpExecutor>,
}

/// One bound `web_search` call: the resolved ladder plus the registry the
/// providers call through. Failures ride error observations, never loop
/// errors, like every other tool.
#[derive(Clone)]
struct SearchExecutor {
    bound: crate::generation::search::BoundSearch,
    registry: crate::generation::search_providers::ProviderRegistry,
    config: crate::generation::SearchConfig,
    cancel: CancellationToken,
}

impl crate::generation::ToolExecutor for SearchExecutor {
    async fn execute(&self, call: &crate::generation::ToolCall) -> crate::generation::ToolOutcome {
        let query = call
            .arguments
            .get("query")
            .and_then(Value::as_str)
            .unwrap_or("");
        let (execution, warnings) = crate::generation::search::execute_search(
            query,
            &self.bound,
            &self.registry,
            &self.config,
            &self.cancel,
        )
        .await;
        crate::generation::search::log_bind_warnings(&warnings);
        let mut outcome = call_outcome_to_tool_outcome(execution.outcome);
        outcome.result_count = execution.result_count;
        outcome.provider = execution.provider;
        outcome.tier = execution.tier;
        outcome.served_mode = execution.served_mode;
        outcome.ask = self.bound.ask.as_ref().map(|ask| {
            crate::generation::search::asked_features(ask)
                .into_iter()
                .map(str::to_owned)
                .collect()
        });
        outcome
    }
}

/// One bound `web_fetch` call: the narrowed methods and clamped limits plus
/// the guarded engine. Transport failures and refusals ride error
/// observations, never loop errors, like every other tool.
#[derive(Clone)]
struct FetchExecutor {
    bound: crate::generation::fetch::BoundFetch,
    config: crate::generation::FetchConfig,
    http: reqwest::Client,
    cancel: CancellationToken,
}

impl crate::generation::ToolExecutor for FetchExecutor {
    async fn execute(&self, call: &crate::generation::ToolCall) -> crate::generation::ToolOutcome {
        let Some(args) = call.arguments.as_object() else {
            return crate::generation::ToolOutcome::error(
                "invalid tool arguments: a web_fetch call names method and url at the call's top level",
            );
        };
        let engine = crate::generation::fetch::GuardedFetch::new(&self.config, &self.http);
        let outcome =
            crate::generation::fetch::execute_fetch_call(args, &self.bound, &engine, &self.cancel)
                .await;
        let mut outcome = call_outcome_to_tool_outcome(outcome);
        // The engine counted the chains behind the observation text; the
        // report carries the counts, never the text.
        outcome.fetch_stats = crate::generation::fetch::FetchEngine::last_stats(&engine);
        outcome
    }
}

/// Bridges the ring outcome into the tool loop: answered text rides as-is,
/// and an `{"error": ...}` observation keeps its error mark so the report
/// stays honest. An expired attempt deadline rides
/// [`ToolOutcome::deadline`] so the loop fails the attempt retryable, like
/// the source `deadlineExceededOutcome`.
fn call_outcome_to_tool_outcome(
    outcome: crate::generation::CallOutcome,
) -> crate::generation::ToolOutcome {
    match outcome {
        crate::generation::CallOutcome::Answered(text) if is_error_observation(&text) => {
            // The ring answered failure as text: the report carries the
            // observation's own error message, like a directly failed call.
            let message = serde_json::from_str::<Value>(&text)
                .ok()
                .and_then(|value| value.get("error")?.as_str().map(str::to_owned))
                .unwrap_or_else(|| "the call answered an error observation".into());
            crate::generation::ToolOutcome {
                text,
                is_error: true,
                deadline_exceeded: false,
                error: Some(message),
                latency_ms: 0,
                result_count: 0,
                provider: None,
                tier: None,
                served_mode: None,
                fetch_stats: None,
                shrink: None,
                ask: None,
            }
        }
        crate::generation::CallOutcome::Answered(text) => crate::generation::ToolOutcome {
            text,
            is_error: false,
            deadline_exceeded: false,
            error: None,
            latency_ms: 0,
            result_count: 0,
            provider: None,
            tier: None,
            served_mode: None,
            fetch_stats: None,
            shrink: None,
            ask: None,
        },
        crate::generation::CallOutcome::DeadlineExceeded => {
            crate::generation::ToolOutcome::deadline("the attempt deadline expired during the call")
        }
    }
}

/// Whether answered text is an error observation: `{"error": ...}` or a
/// structured fetch refusal payload (`{"error": ..., "status": ..., "finalUrl": ...}`).
/// Success shapes never match: search answers ride arrays, fetch answers ride
/// envelopes with `"body"` and no `"error"`.
fn is_error_observation(text: &str) -> bool {
    serde_json::from_str::<Value>(text).is_ok_and(|value| {
        value.as_object().is_some_and(|object| {
            object.get("error").is_some_and(Value::is_string) && !object.contains_key("body")
        })
    })
}

/// Converts one ring definition (`{"type": "function", "function": {...}}`)
/// into the loop's tool shape. The rings author the model-facing contract as
/// MCP wire JSON; the loop offers [`ToolSpec`].
fn tool_spec_from_definition(definition: &Value) -> Option<crate::generation::ToolSpec> {
    let function = definition.get("function")?;
    Some(crate::generation::ToolSpec {
        name: function.get("name")?.as_str()?.to_owned(),
        description: function.get("description")?.as_str()?.to_owned(),
        parameters: function.get("parameters")?.clone(),
    })
}

impl crate::generation::ToolExecutor for CombinedExecutor {
    fn registration_available(&self) -> bool {
        self.task.is_some()
    }

    fn task_accepted(&self) -> bool {
        self.task.as_ref().is_some_and(|task| task.accepted())
    }

    async fn execute(&self, call: &crate::generation::ToolCall) -> crate::generation::ToolOutcome {
        if call.name == crate::task::REGISTER_TASK_TOOL_NAME {
            return match &self.task {
                Some(executor) => executor.execute(call).await,
                None => crate::generation::ToolOutcome::error(
                    "register_task is not bound for this push",
                ),
            };
        }
        // The tool names ride the ring definitions below; a renamed tool
        // would miss both arms and fall to the MCP sibling, which refuses it
        // as unbound. The first-batch registration gate lives in the loop's
        // batch protocol, not here: blocked rounds never dispatch, so this
        // executor only sees calls the batch already cleared.
        if call.name == crate::generation::plan::REPORT_PLAN_TOOL_NAME {
            // The working-line tool never needs the batch gate: blocked
            // rounds never dispatch, so a call reaching here already passed
            // it. The executor never submits anything itself.
            return crate::generation::plan::PlanToolExecutor
                .execute(call)
                .await;
        }
        if call.name == "web_search" {
            return match &self.search {
                Some(executor) => executor.execute(call).await,
                None => {
                    crate::generation::ToolOutcome::error("web_search is not bound for this push")
                }
            };
        }
        if call.name == "web_fetch" {
            return match &self.fetch {
                Some(executor) => executor.execute(call).await,
                None => {
                    crate::generation::ToolOutcome::error("web_fetch is not bound for this push")
                }
            };
        }
        match &self.mcp {
            Some(mcp) if mcp.is_bound(&call.name) => mcp.execute(call).await,
            _ => crate::generation::ToolOutcome::error(format!("unknown tool: {}", call.name)),
        }
    }
}

impl Responder for GenerationResponder {
    async fn respond(
        &self,
        envelope: &Envelope,
        delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        use crate::generation::{Turn, prompts};
        use crate::observability::{InferenceLeg, LegOutcome};

        let resolved = crate::generation::resolve(envelope, &self.config);
        // Every selected leg needs its key up front, like the source agent
        // guard; without one every attempt on that service would 401.
        if let Some(missing) = crate::envelope::missing_route_credential(
            &envelope.inference_policy(),
            self.config.has_openrouter_key.then_some("configured"),
            self.config.has_isoquant_key.then_some("configured"),
        ) {
            return Err(AttemptError::permanent(missing));
        }
        if resolved.routes.is_empty() {
            return Err(AttemptError::permanent("no inference routes"));
        }
        // Source parity: `agent.ts` `gordon` — the SQS delivery count is the
        // attempt number across redeliveries; off the queue it stays
        // `retries + 1`.
        let attempt_index = delivery_count
            .map(u64::from)
            .unwrap_or(envelope.retries() + 1);
        tracing::debug!(
            narrative = "attempt-start",
            message_id = envelope.message_id(),
            agent_id = envelope.agent_id(),
            interface_id = envelope.interface_id(),
            attempt = attempt_index,
            model = resolved.routes[0].model,
            effort = resolved
                .effort
                .as_ref()
                .map(crate::generation::Effort::as_str),
            temperature = resolved.temperature,
            inline_compact_enabled = envelope
                .inline_compact()
                .unwrap_or(self.config.compaction_enabled),
            "generation attempt started"
        );

        // The trace opens before prompt setup so first-chunk latency
        // excludes it; the input is the push the attempt answers.
        let routing = {
            let routing = envelope.provider_routing();
            if routing.is_empty() {
                None
            } else {
                let mut snapshot = serde_json::Map::with_capacity(routing.extra.len() + 2);
                snapshot.insert("order".into(), serde_json::json!(routing.order));
                snapshot.insert(
                    "allowFallbacks".into(),
                    serde_json::json!(routing.allow_fallbacks),
                );
                for (key, value) in &routing.extra {
                    snapshot.insert(key.clone(), value.clone());
                }
                Some(serde_json::Value::Object(snapshot))
            }
        };
        // The intake span the envelope ferried in: without it the
        // attempt root opens a fresh trace.
        let ferry = envelope
            .traceparent()
            .and_then(crate::envelope::parse_traceparent);
        let attachment_summaries = envelope.attachment_summaries();
        let attempt = self
            .tracer
            .begin_attempt(&crate::observability::AttemptStart {
                agent_id: envelope.agent_id(),
                interface_id: envelope.interface_id(),
                agent_name: envelope.agent_name(),
                message_id: envelope.message_id(),
                message_text: envelope.message_text(),
                ambient: envelope.ambient(),
                system_message: envelope.system_message(),
                attachments: attachment_summaries.as_deref(),
                model: &resolved.routes[0].model,
                routing,
                inference: Some(serde_json::json!(resolved.models())),
                attempt: attempt_index,
                parent: ferry.as_ref(),
            });

        // The MCP binding for this push: registry refresh (catalog-backed),
        // inline servers, and the filter chain. Unreachable or refused
        // servers degrade to unbound tools with a WARN; the push proceeds.
        let bound = match &self.mcp {
            Some(handle) => handle.bind_for(envelope).await,
            None => crate::generation::mcp::BoundTools::default(),
        };
        // The search binding for this push: allowlist filtering, ask
        // resolution, the content gate, and per-entry capability checks.
        // Soft-unbinds degrade to no search tool with a WARN; the push
        // proceeds.
        let now_ms = chrono::Utc::now().timestamp_millis();
        let (bound_search, search_warnings) = match &self.search {
            Some(state) => crate::generation::search::bind_search(&state.config, envelope, now_ms),
            None => (None, Vec::new()),
        };
        crate::generation::search::log_bind_warnings(&search_warnings);
        // The fetch binding for this push: `off` unbinds, unset fields follow
        // the bundle default, methods narrow and over-cap limits clamp with a
        // WARN each.
        let (bound_fetch, fetch_warnings) = match &self.fetch {
            Some(state) => crate::generation::fetch::bind_fetch(&state.config, envelope),
            None => (None, Vec::new()),
        };
        crate::generation::search::log_bind_warnings(&fetch_warnings);
        // The working-lines tool rides first so the model registers its
        // first batch before any other work; without the tasks seam it is
        // not offered at all.
        let mut tools = bound.definitions();
        let task = self
            .tasks
            .as_ref()
            .map(|registry| crate::task::TaskToolExecutor::new(registry.clone(), envelope));
        if task.is_some() {
            tools.insert(0, crate::task::register_task_tool_spec());
        }
        // The working-line tool rides beside the other built-ins when the
        // tasks seam is wired and reporting resolves on for the push: the
        // knob wins, and `reportPlan: false` opts the push out.
        let report_plan_opt_out = envelope
            .json()
            .get("reportPlan")
            .and_then(serde_json::Value::as_bool)
            == Some(false);
        if task.is_some()
            && self.plans.as_ref().is_some_and(|plans| plans.enabled)
            && !report_plan_opt_out
        {
            tools.push(crate::generation::plan::report_plan_tool_spec());
        }
        if let Some(bound) = bound_search.as_ref() {
            let definition = crate::generation::search::search_tool_definition(bound.with_content);
            match tool_spec_from_definition(&definition) {
                Some(spec) => tools.push(spec),
                None => tracing::warn!(
                    message_id = envelope.message_id(),
                    "search tool definition unparseable — the push proceeds without web_search"
                ),
            }
        }
        if bound_fetch.is_some() {
            let definition = crate::generation::fetch::fetch_tool_definition();
            match tool_spec_from_definition(&definition) {
                Some(spec) => tools.push(spec),
                None => tracing::warn!(
                    message_id = envelope.message_id(),
                    "fetch tool definition unparseable — the push proceeds without web_fetch"
                ),
            }
        }
        let compaction_routes = self
            .config
            .compaction_inference_routing
            .as_ref()
            .map(|policy| {
                policy
                    .iter()
                    .map(|route| {
                        let settings = crate::envelope::resolve_compaction_route_settings(route);
                        crate::generation::ResolvedRoute {
                            service: route.service,
                            model: route.identifier(),
                            effort: settings.effort,
                            temperature: settings.temperature,
                            max_output_tokens: settings.max_output_tokens,
                        }
                    })
                    .collect()
            });
        let limits = crate::generation::LoopLimits {
            hint_turns: match &self.mcp {
                Some(handle) => resolved
                    .asked
                    .max_turn
                    .unwrap_or(handle.config().tool_max_turns),
                None => resolved.asked.max_turn.unwrap_or(6),
            },
            max_steps: resolved.recursion_steps,
            compaction_enabled: envelope
                .inline_compact()
                .unwrap_or(self.config.compaction_enabled),
            compaction_token_threshold: self.config.compaction_token_threshold,
            compaction_keep_messages: self.config.compaction_keep_messages,
            compaction_summary_target_tokens: self.config.compaction_summary_target_tokens,
            compaction_timeout_ms: self.config.compaction_timeout_ms,
            compaction_routes,
        };
        // The assembled stack. With a store attached, the summary and
        // exchanges hydrate from it; without one the session memory replays
        // when wired, else they ride empty. A store failure is retryable:
        // generating blind would fork the continuity the next push expects.
        let (summary, exchanges) = match &self.context {
            Some(store) => {
                match store
                    .load(envelope.agent_id(), envelope.interface_id())
                    .await
                {
                    Ok(context) => {
                        let exchanges = context
                            .messages
                            .iter()
                            .map(|message| (message.role.as_str().to_owned(), message.text.clone()))
                            .collect::<Vec<_>>();
                        (context.summary, exchanges)
                    }
                    Err(error) => {
                        return Err(AttemptError::Retryable(format!(
                            "context load failed: {error}"
                        )));
                    }
                }
            }
            None => match &self.memory {
                Some(memory) => (
                    String::new(),
                    memory
                        .lock()
                        .expect("the session memory lock holds")
                        .exchanges(),
                ),
                None => (String::new(), Vec::new()),
            },
        };
        let exchange_refs = exchanges
            .iter()
            .map(|(role, text)| (role.as_str(), text.as_str()))
            .collect::<Vec<_>>();
        // The served stack. The header stays fixed for the attempt: ambient is
        // unconditional and mid-array by construction.
        let served = self
            .prompts
            .resolve(
                envelope.agent_name(),
                envelope.prompt_selection().as_ref(),
                envelope.dynamic_prompt(),
            )
            .await;
        let header = prompts::ambient_time_header(chrono::Utc::now());
        let ambient = prompts::ambient_block(&header, envelope.ambient());
        let assembled = prompts::assemble_with_anchors(
            &served.core.body,
            Some(served.persona.body.as_str()),
            Some(served.tools_guide.body.as_str()),
            served
                .dynamic
                .as_ref()
                .filter(|dynamic| !dynamic.body.trim().is_empty())
                .map(|dynamic| dynamic.body.as_str()),
            envelope.system_message(),
            &served.identity.body,
            &summary,
            &exchange_refs,
            &ambient,
            envelope.message_text(),
            !tools.is_empty(),
        );
        let envelope_attachments = envelope.attachments();
        let rendered_user = crate::generation::render_user_content(
            envelope.message_text(),
            envelope_attachments.as_deref(),
        )
        .map_err(|error| AttemptError::Permanent {
            message: error.to_string(),
            span_context: attempt.span_context(),
        })?;
        let mut prompt_parts = Vec::new();
        prompt_parts.push(crate::generation::UserContentPart::Text {
            text: assembled.ambient_part,
        });
        match rendered_user {
            crate::generation::RenderedUserContent::Text(text) => {
                prompt_parts.push(crate::generation::UserContentPart::Text { text });
            }
            crate::generation::RenderedUserContent::Parts(parts) => {
                prompt_parts.extend(parts);
            }
        }
        let cache_anchors = assembled.cache_anchors;
        // Drop the trailing incoming Human message from `messages`: it rides
        // once in `GenSpec.prompt` / `GenSpec.prompt_parts`, while `stack_json`
        // records the complete stack including the ambient reminder and
        // multimodal parts for tracing.
        let mut messages: Vec<Turn> = assembled
            .messages
            .into_iter()
            .map(|message| Turn {
                role: match message.role {
                    prompts::AssembledRole::System => crate::generation::Role::System,
                    prompts::AssembledRole::Human => crate::generation::Role::User,
                    prompts::AssembledRole::Ai => crate::generation::Role::Assistant,
                },
                text: message.text,
            })
            .collect::<Vec<_>>();
        if messages
            .last()
            .is_some_and(|turn| turn.role == crate::generation::Role::User)
        {
            messages.pop();
        }
        let mut session = crate::steering::SteeringSession::default();
        let start_steering = self.drain_steering(envelope, &mut session).await;
        // The mid-generation boundary: after every executed tool round the
        // loop drains the push's list again, so steering posted mid-flight
        // rides the next model request.
        let mut boundary = self.steering.as_ref().map(|deps| MidTurnSteering {
            redis: deps.redis.clone(),
            keys: deps.keys.clone(),
            message_id: envelope.message_id().to_owned(),
            session: &mut session,
            task: task.clone(),
        });
        let mut trace_messages: Vec<Value> = messages
            .iter()
            .map(|message| {
                serde_json::json!({
                    "role": match message.role {
                        crate::generation::Role::System => "system",
                        crate::generation::Role::User => "user",
                        crate::generation::Role::Assistant => "assistant",
                    },
                    "content": message.text,
                })
            })
            .collect();
        let incoming_content = if prompt_parts.is_empty() {
            Value::String(envelope.message_text().to_owned())
        } else {
            Value::Array(
                prompt_parts
                    .iter()
                    .map(crate::generation::UserContentPart::to_wire_json)
                    .collect(),
            )
        };
        trace_messages.push(serde_json::json!({
            "role": "user",
            "content": incoming_content,
        }));
        for steered in &start_steering {
            trace_messages.push(serde_json::json!({
                "role": match steered.role {
                    crate::generation::Role::System => "system",
                    crate::generation::Role::User => "user",
                    crate::generation::Role::Assistant => "assistant",
                },
                "content": steered.text,
            }));
        }
        let stack_json = serde_json::to_string(&trace_messages).unwrap_or_else(|_| "[]".into());
        let session_id = format!("{}:{}", envelope.agent_id(), envelope.interface_id());
        // failed trace; only an asked field set produces them.
        let bounds_json = resolved.bounds.map(|bounds| {
            let mut generation = Map::new();
            generation.insert("totalMs".into(), Value::Number(bounds.total_ms.into()));
            generation.insert("idleMs".into(), Value::Number(bounds.idle_ms.into()));
            if let Some(max_turn) = bounds.max_turn {
                generation.insert("maxTurn".into(), Value::Number(max_turn.into()));
            }
            if let Some(recursion_limit) = bounds.recursion_limit {
                generation.insert(
                    "recursionLimit".into(),
                    Value::Number(recursion_limit.into()),
                );
            }
            Value::Object(generation)
        });
        let provenance = Provenance::from_resolved(&served);

        let deadline = std::time::Instant::now() + resolved.total;
        let mut legs: Vec<InferenceLeg> = Vec::new();
        let mut last_error: Option<AttemptError> = None;
        // Executed tool history rides across fallback legs: a retryable
        // failure carries its answered rounds, and the next route resumes
        // them as messages instead of re-executing. Legs run forward-only,
        // so the working route pins by construction — no earlier route runs
        // twice within the attempt.
        let mut resume: Option<crate::generation::LoopResume> = None;
        // The per-attempt plan reporter: one hook per attempt, or the noop
        // hook when reporting resolves off. `attempt_id` is minted fresh per
        // attempt so retried attempts of one push report apart.
        let plan_reporter = self.plans.as_ref().map(|plans| {
            crate::generation::plan::PlanReporter::new(
                plans.outlet.clone(),
                plans.enabled,
                envelope
                    .json()
                    .get("reportPlan")
                    .and_then(serde_json::Value::as_bool),
                envelope.agent_id(),
                envelope.interface_id(),
                envelope.message_id(),
                uuid::Uuid::new_v4().to_string(),
                envelope.reply_to(),
            )
        });
        let plan_hook: &dyn crate::generation::plan::PlanHook = match &plan_reporter {
            Some(reporter) if reporter.reporting() => reporter,
            _ => &crate::generation::plan::NoopPlanHook,
        };
        let (tool_count, tool_definition_bytes) = crate::generation::tool_definitions_size(&tools)
            .map(|(count, bytes)| (Some(count), Some(bytes)))
            .unwrap_or((None, None));
        for route in &resolved.routes {
            attempt.mark_model_start();
            let leg_start = std::time::Instant::now();
            let mut leg_first_chunk: Option<std::time::Instant> = None;
            let generation_span = attempt.start_generation(&route.model, &stack_json);
            let spec = crate::generation::GenSpec {
                service: route.service,
                model: route.model.clone(),
                messages: messages.clone(),
                prompt: envelope.message_text().to_owned(),
                prompt_parts: prompt_parts.clone(),
                temperature: route.temperature,
                max_output_tokens: route.max_output_tokens,
                effort: route.effort,
                routing: envelope.provider_routing(),
                idle: resolved.idle,
                session_id: Some(session_id.clone()),
                cache_anchors: Some(cache_anchors),
            };
            tracing::debug!(
                narrative = "inference-leg",
                message_id = envelope.message_id(),
                attempt = attempt_index,
                requested_model = route.model,
                tool_count = tool_count,
                tool_definition_bytes = tool_definition_bytes,
                "inference leg started"
            );
            let executor = CombinedExecutor {
                task: task.clone(),
                search: bound_search.clone().and_then(|bound| {
                    self.search.as_ref().map(|state| SearchExecutor {
                        bound,
                        registry: crate::generation::search_providers::provider_registry(
                            &state.config,
                            &state.http,
                        ),
                        config: state.config.clone(),
                        cancel: cancel.clone(),
                    })
                }),
                fetch: bound_fetch.clone().and_then(|bound| {
                    self.fetch.as_ref().map(|state| FetchExecutor {
                        bound,
                        config: state.config.clone(),
                        http: state.http.clone(),
                        cancel: cancel.clone(),
                    })
                }),
                mcp: self.mcp.as_ref().map(|handle| {
                    handle.executor_with_summarizer(
                        bound.clone(),
                        crate::generation::ToolResultSummarizer::new(
                            self.generator.clone(),
                            crate::generation::SummaryRoute {
                                service: route.service,
                                model: route.model.clone(),
                                routing: envelope.provider_routing(),
                                temperature: route.temperature,
                            },
                        ),
                    )
                }),
            };
            let outcome = tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    attempt.abandon();
                    return Err(AttemptError::Retryable("attempt cancelled".into()));
                }
                outcome = tokio::time::timeout_at(
                    deadline.into(),
                    self.generator.generate_with_tools_resumed(
                        crate::generation::GenerateWithToolsParams {
                            spec: &spec,
                            tools: &tools,
                            executor: &executor,
                            limits: limits.clone(),
                            boundary: boundary.as_mut(),
                            hook: plan_hook,
                        },
                        resume.take().or_else(|| {
                            (!start_steering.is_empty()).then(|| {
                                crate::generation::LoopResume::with_steering(&spec, &start_steering)
                            })
                        }),
                        |_| {
                            if leg_first_chunk.is_none() {
                                leg_first_chunk = Some(std::time::Instant::now());
                            }
                            attempt.mark_first_chunk();
                        },
                    ),
                ) => outcome,
            };
            let leg_ttft_ms = leg_first_chunk.map(|at| {
                u64::try_from(at.saturating_duration_since(leg_start).as_millis())
                    .unwrap_or(u64::MAX)
            });
            match outcome {
                Err(_) => {
                    let message = "generation total deadline exceeded";
                    generation_span.finish_failure(message);
                    legs.push(InferenceLeg {
                        requested_service: route.service.as_str().into(),
                        requested_model: route.model.clone(),
                        served_service: None,
                        served_model: None,
                        served_provider: None,
                        request_id: None,
                        generation_id: None,
                        fallback_reason: last_error_message(&last_error),
                        cost_estimated: false,
                        outcome: LegOutcome::FailedRetryable,
                        reason: Some(message.into()),
                        ttft_ms: leg_ttft_ms,
                        input_tokens: None,
                        output_tokens: None,
                        tool_count,
                        tool_definition_bytes,
                    });
                    self.record_step(envelope.message_id(), None).await;
                    attempt.set_steering_applied(session.applied().to_vec(), 0);
                    attempt.set_terminal_outcome(None, None);
                    attempt.settle(provenance.failed(&bounds_json, legs, message));
                    tracing::debug!(
                        narrative = "attempt-outcome",
                        message_id = envelope.message_id(),
                        attempt = attempt_index,
                        outcome = "failed-retryable",
                        "generation attempt settled, retryable failure"
                    );
                    return Err(AttemptError::Retryable(message.into()));
                }
                Ok(Err(error)) if error.is_retryable() => {
                    let message = error.to_string();
                    resume = error.into_resume();
                    if let Some(carried) = resume.as_mut() {
                        // The failed leg's completed steps bill now: the next
                        // leg resumes the history but bills only its own
                        // turns, like the source per-step ledger.
                        self.record_steps(envelope.message_id(), &carried.usage_steps)
                            .await;
                        carried.usage_steps.clear();
                    }
                    tracing::debug!(
                        narrative = "inference-leg",
                        message_id = envelope.message_id(),
                        attempt = attempt_index,
                        requested_model = route.model,
                        tool_count = tool_count,
                        tool_definition_bytes = tool_definition_bytes,
                        outcome = "failed-retryable",
                        reason = %message,
                        "inference leg failed, trying the next route"
                    );
                    legs.push(InferenceLeg {
                        requested_service: route.service.as_str().into(),
                        requested_model: route.model.clone(),
                        served_service: None,
                        served_model: None,
                        served_provider: None,
                        request_id: None,
                        generation_id: None,
                        fallback_reason: last_error_message(&last_error),
                        cost_estimated: false,
                        outcome: LegOutcome::FailedRetryable,
                        reason: Some(message.clone()),
                        ttft_ms: leg_ttft_ms,
                        input_tokens: None,
                        output_tokens: None,
                        tool_count,
                        tool_definition_bytes,
                    });
                    self.record_step(envelope.message_id(), None).await;
                    last_error = Some(AttemptError::Retryable(message));
                }
                Ok(Err(error)) => {
                    let mapped = map_generation_error(*error);
                    let message = mapped.to_string();
                    generation_span.finish_failure(&message);
                    legs.push(InferenceLeg {
                        requested_service: route.service.as_str().into(),
                        requested_model: route.model.clone(),
                        served_service: None,
                        served_model: None,
                        served_provider: None,
                        request_id: None,
                        generation_id: None,
                        fallback_reason: last_error_message(&last_error),
                        cost_estimated: false,
                        outcome: LegOutcome::FailedDeterministic,
                        reason: Some(message.clone()),
                        ttft_ms: leg_ttft_ms,
                        input_tokens: None,
                        output_tokens: None,
                        tool_count,
                        tool_definition_bytes,
                    });
                    self.record_step(envelope.message_id(), None).await;
                    attempt.set_steering_applied(session.applied().to_vec(), 0);
                    attempt.set_terminal_outcome(None, None);
                    attempt.settle(provenance.failed(&bounds_json, legs, &message));
                    tracing::debug!(
                        narrative = "attempt-outcome",
                        message_id = envelope.message_id(),
                        attempt = attempt_index,
                        outcome = "failed-deterministic",
                        "generation attempt settled, deterministic failure"
                    );
                    return Err(mapped);
                }
                Ok(Ok(generated)) => {
                    let reply_text = generated.text.trim().to_owned();
                    if reply_text.is_empty() {
                        let message = "generation response has no usable replyText";
                        generation_span.finish_failure(message);
                        legs.push(InferenceLeg {
                            requested_service: route.service.as_str().into(),
                            requested_model: route.model.clone(),
                            served_service: Some(route.service.as_str().into()),
                            served_model: generated.served_model.clone(),
                            served_provider: generated.upstream_provider.clone(),
                            request_id: generated.request_id.clone(),
                            generation_id: generated.generation_id.clone(),
                            fallback_reason: last_error_message(&last_error),
                            cost_estimated: generated.usage.cost_estimated,
                            outcome: LegOutcome::FailedDeterministic,
                            reason: Some(message.into()),
                            ttft_ms: leg_ttft_ms,
                            input_tokens: generated.usage.input_tokens,
                            output_tokens: generated.usage.output_tokens,
                            tool_count,
                            tool_definition_bytes,
                        });
                        // The steps completed and reported their frames; only
                        // the reply text is missing. The ledger keeps the
                        // billed steps, like the source per-step recording —
                        // the failed callback itself carries no usage.
                        self.record_steps(envelope.message_id(), &generated.usage_steps)
                            .await;
                        record_tool_calls(&attempt, &generated.tool_calls);
                        attempt.set_steering_applied(session.applied().to_vec(), 0);
                        attempt.set_terminal_outcome(generated.generation_id.clone(), None);
                        attempt.settle(provenance.failed(&bounds_json, legs, message));
                        tracing::debug!(
                            narrative = "attempt-outcome",
                            message_id = envelope.message_id(),
                            attempt = attempt_index,
                            outcome = "failed-deterministic",
                            "generation attempt settled, deterministic failure"
                        );
                        return Err(AttemptError::permanent(message)
                            .with_span_context(attempt.span_context()));
                    }
                    generation_span.finish_success(
                        &reply_text,
                        generated.usage.input_tokens,
                        generated.usage.output_tokens,
                        crate::observability::GenerationAttribution {
                            served_model: generated.served_model.as_deref(),
                            served_provider: generated.upstream_provider.as_deref(),
                            request_id: generated.request_id.as_deref(),
                            router_metadata: generated.usage.router_metadata.as_ref(),
                            cost_details: generated.usage.cost_details.as_ref(),
                        },
                    );
                    let served_provider = generated.upstream_provider.clone();
                    legs.push(InferenceLeg {
                        requested_service: route.service.as_str().into(),
                        requested_model: route.model.clone(),
                        served_service: Some(route.service.as_str().into()),
                        served_model: generated.served_model.clone(),
                        served_provider: served_provider.clone(),
                        request_id: generated.request_id.clone(),
                        generation_id: generated.generation_id.clone(),
                        fallback_reason: last_error_message(&last_error),
                        cost_estimated: generated.usage.cost_estimated,
                        outcome: LegOutcome::Completed,
                        reason: None,
                        ttft_ms: leg_ttft_ms,
                        input_tokens: generated.usage.input_tokens,
                        output_tokens: generated.usage.output_tokens,
                        tool_count,
                        tool_definition_bytes,
                    });
                    tracing::debug!(
                        narrative = "inference-leg",
                        message_id = envelope.message_id(),
                        attempt = attempt_index,
                        requested_service = route.service.as_str(),
                        requested_model = route.model,
                        served_service = route.service.as_str(),
                        served_model = generated.served_model.as_deref(),
                        tool_count = tool_count,
                        tool_definition_bytes = tool_definition_bytes,
                        outcome = "completed",
                        "inference leg completed"
                    );
                    self.record_steps(envelope.message_id(), &generated.usage_steps)
                        .await;
                    let mut extra = Map::new();
                    if let Some(bounds) = &bounds_json {
                        extra.insert("generation".into(), bounds.clone());
                    }
                    if envelope.prompt_selection().is_some() {
                        extra.insert(
                            "prompt".into(),
                            serde_json::json!({"name": served.core.name, "version": served.core.version}),
                        );
                    }
                    if let Some(applied) = session.applied_value() {
                        extra.insert("steering".into(), applied);
                    }
                    // The tool report rides the delivered outcome only when
                    // calls ran: per-tool outcomes in turn order with the
                    // result count and the serving dialect the ring named,
                    // the turn count only when nonzero, and the terminal
                    // turn's provider generation id. A tool-free delivery
                    // omits both, like the source reply. Every field is
                    // optional in the callback schema but the known ones, so
                    // the additions never break the outlet contract.
                    if !generated.tool_calls.is_empty() {
                        extra.insert(
                            "tools".into(),
                            Value::Array(
                                generated
                                    .tool_calls
                                    .iter()
                                    .map(|call| {
                                        let mut report = serde_json::Map::with_capacity(8);
                                        report
                                            .insert("tool".into(), Value::from(call.tool.clone()));
                                        if let Some(provider) = call.provider.as_deref() {
                                            report.insert("provider".into(), Value::from(provider));
                                        }
                                        if let Some(tier) = call.tier.as_deref() {
                                            report.insert(
                                                "tier".into(),
                                                Value::Array(
                                                    tier.iter()
                                                        .map(|slug| Value::from(slug.clone()))
                                                        .collect(),
                                                ),
                                            );
                                        }
                                        if let Some(mode) = call.served_mode.as_deref() {
                                            report.insert("servedMode".into(), Value::from(mode));
                                        }
                                        if let Some(fetch) = call.fetch.as_ref() {
                                            report.insert(
                                                "fetch".into(),
                                                serde_json::json!({
                                                    "requests": fetch.chains,
                                                    "ok": fetch.ok,
                                                    "error": fetch.error,
                                                    "bytes": fetch.bytes,
                                                    "statuses": fetch.statuses,
                                                }),
                                            );
                                        }
                                        report.insert(
                                            "latencyMs".into(),
                                            Value::from(call.latency_ms),
                                        );
                                        report.insert(
                                            "resultCount".into(),
                                            Value::from(call.result_count),
                                        );
                                        report.insert("ok".into(), Value::from(call.ok));
                                        if let Some(error) = call.error.as_deref() {
                                            report.insert("error".into(), Value::from(error));
                                        }
                                        Value::Object(report)
                                    })
                                    .collect(),
                            ),
                        );
                    }
                    if generated.tool_turns > 0 {
                        extra.insert("toolTurns".into(), Value::from(generated.tool_turns));
                    }
                    if let Some(generation_id) = generated.generation_id.as_deref() {
                        extra.insert("generationId".into(), Value::from(generation_id));
                    }
                    record_tool_calls(&attempt, &generated.tool_calls);
                    attempt.set_steering_applied(session.applied().to_vec(), 0);
                    attempt.set_terminal_outcome(
                        generated.generation_id.clone(),
                        generated.usage.cost_usd,
                    );
                    attempt.settle(provenance.delivered(&bounds_json, legs, &reply_text));
                    tracing::debug!(
                        narrative = "attempt-outcome",
                        message_id = envelope.message_id(),
                        attempt = attempt_index,
                        outcome = "delivered",
                        prompt_name = served.core.name,
                        prompt_version = served.core.version,
                        prompt_source = served.core.source.as_str(),
                        "generation attempt settled, reply delivered"
                    );
                    return Ok(Reply {
                        reply_text,
                        extra,
                        span_context: attempt.span_context(),
                    });
                }
            }
        }
        // Every route failed retryably: the message stays for visibility
        // expiry, and the attempt still settles so the trace names it.
        let error =
            last_error.unwrap_or_else(|| AttemptError::Retryable("generation failed".into()));
        let message = error.to_string();
        if let Some(resume) = &resume {
            record_tool_calls(&attempt, &resume.tool_calls);
        }
        attempt.set_steering_applied(session.applied().to_vec(), 0);
        attempt.set_terminal_outcome(None, None);
        attempt.settle(provenance.failed(&bounds_json, legs, &message));
        tracing::debug!(
            narrative = "attempt-outcome",
            message_id = envelope.message_id(),
            attempt = attempt_index,
            outcome = "failed-retryable",
            "generation attempt settled, retryable failure"
        );
        Err(error)
    }
}

/// The previous leg's failure message, when this leg runs as its fallback:
/// the source `fallbackReason` rides each leg after the first.
fn last_error_message(last_error: &Option<AttemptError>) -> Option<String> {
    last_error.as_ref().map(ToString::to_string)
}

fn map_generation_error(error: crate::generation::GenError) -> AttemptError {
    use crate::generation::GenError;
    match error {
        GenError::Idle(window) => {
            AttemptError::Retryable(format!("model stream idle for {window:?}"))
        }
        GenError::Provider { message, retryable } if retryable => AttemptError::Retryable(message),
        GenError::Resume { message, .. } => AttemptError::Retryable(message),
        GenError::Provider { message, .. } => AttemptError::permanent(message),
    }
}

/// The settled trace's prompt provenance, read off the served levels. The
/// persona triple rides only when the persona message emitted; the dynamic
/// triple rides whenever the level resolved, with the empty marker when the
/// served body was trimmed-empty and the message never emitted.
struct Provenance {
    prompt: Option<crate::observability::PromptProvenance>,
    identity: Option<crate::observability::PromptProvenance>,
    persona: Option<crate::observability::PromptProvenance>,
    tools_guide: Option<crate::observability::PromptProvenance>,
    dynamic: Option<crate::observability::DynamicProvenance>,
}

impl Provenance {
    fn from_resolved(served: &crate::generation::ResolvedPrompts) -> Self {
        Self {
            prompt: Some(served.core.provenance()),
            identity: Some(served.identity.provenance()),
            persona: if served.persona.body.trim().is_empty() {
                None
            } else {
                Some(served.persona.provenance())
            },
            tools_guide: if served.tools_guide.body.trim().is_empty() {
                None
            } else {
                Some(served.tools_guide.provenance())
            },
            dynamic: served.dynamic.as_ref().map(|dynamic| dynamic.provenance()),
        }
    }

    fn delivered(
        &self,
        bounds: &Option<Value>,
        legs: Vec<crate::observability::InferenceLeg>,
        reply_text: &str,
    ) -> crate::observability::AttemptSettlement {
        crate::observability::AttemptSettlement {
            outcome: crate::observability::SettledOutcome::Delivered {
                reply_text: reply_text.into(),
            },
            prompt: self.prompt.clone(),
            identity: self.identity.clone(),
            persona: self.persona.clone(),
            tools_guide: self.tools_guide.clone(),
            dynamic: self.dynamic.clone(),
            bounds: bounds.clone(),
            legs,
        }
    }

    fn failed(
        &self,
        bounds: &Option<Value>,
        legs: Vec<crate::observability::InferenceLeg>,
        error: &str,
    ) -> crate::observability::AttemptSettlement {
        crate::observability::AttemptSettlement {
            outcome: crate::observability::SettledOutcome::Failed {
                error: error.into(),
            },
            prompt: self.prompt.clone(),
            identity: self.identity.clone(),
            persona: self.persona.clone(),
            tools_guide: self.tools_guide.clone(),
            dynamic: self.dynamic.clone(),
            bounds: bounds.clone(),
            legs,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{SpanId, TraceFlags, TraceId, TraceState};

    fn context() -> opentelemetry::trace::SpanContext {
        opentelemetry::trace::SpanContext::new(
            TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap(),
            SpanId::from_hex("00f067aa0ba902b7").unwrap(),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        )
    }

    #[test]
    fn permanent_failures_ferry_their_span_context_to_settle() {
        let carried = AttemptError::permanent("deterministic").with_span_context(Some(context()));
        let AttemptError::Permanent {
            message,
            span_context,
        } = &carried
        else {
            panic!("permanent stays permanent");
        };
        assert_eq!(message, "deterministic");
        assert_eq!(span_context.as_ref(), Some(&context()));
        // The drain's permanent arm forwards exactly this to settle: a
        // regression to `None` breaks the compaction parenting.
        assert_eq!(carried.span_context(), Some(&context()));
    }

    #[test]
    fn attempts_without_a_trace_ferry_nothing() {
        assert_eq!(AttemptError::permanent("early").span_context(), None);
        assert_eq!(
            AttemptError::Retryable("retry".into()).with_span_context(Some(context())),
            AttemptError::Retryable("retry".into())
        );
    }
}
