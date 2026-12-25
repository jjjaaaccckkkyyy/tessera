//! The generation seam: the drain hands a validated Envelope to a
//! [`Responder`] and settles whatever it answers. The stub answers a fixed
//! canned reply; the real responder wraps `tessera::generation`.

mod settler;
mod tools;

use settler::{Provenance, build_delivered_extra, last_error_message, map_generation_error};
use tools::{
    AgentPromptToolExecutor, AgentPromptToolMode, CombinedExecutor, FetchExecutor, MidTurnSteering,
    SearchExecutor, drain_boundary, record_tool_calls, tool_spec_from_definition, usage_frame,
};

use std::future::Future;
use std::time::Duration;

use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use crate::context::LoadedContext;
use crate::envelope::Envelope;
use crate::outlet::{OutletEmitter, OutletEvent};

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
        context: LoadedContext,
        emitter: OutletEmitter,
        delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<Reply, AttemptError>> + Send;
}

impl<T: Responder> Responder for std::sync::Arc<T> {
    fn respond(
        &self,
        envelope: &Envelope,
        context: LoadedContext,
        emitter: OutletEmitter,
        delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<Reply, AttemptError>> + Send {
        T::respond(self, envelope, context, emitter, delivery_count, cancel)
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
        _context: LoadedContext,
        _emitter: OutletEmitter,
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
/// for the push, uses the Drain-hydrated [`LoadedContext`], injects steered
/// turns at the start boundary, runs the idle watchdog under the total
/// deadline, emits stream events via [`OutletEmitter`], and falls back across
/// the inference policy on retryable failures.
#[derive(Clone)]
pub struct GenerationResponder {
    generator: crate::generation::Generator,
    config: crate::generation::GenerationConfig,
    prompts: crate::generation::PromptSource,
    agent_prompts: Option<crate::agent_prompt::AgentPromptStore>,
    tracer: crate::observability::Tracer,
    mcp: Option<std::sync::Arc<crate::generation::mcp::McpHandle>>,
    steering: Option<crate::steering::SteeringDeps>,
    tasks: Option<crate::task::TaskRegistry>,
    search: Option<SearchState>,
    fetch: Option<FetchState>,
    usage: Option<crate::usage::UsageLedger>,
    durable_usage: Option<crate::usage::DurableUsageStore>,
    report_plan_enabled: bool,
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
            .field("report_plan_enabled", &self.report_plan_enabled)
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
            agent_prompts: None,
            tracer: crate::observability::Tracer::disabled(),
            mcp: None,
            steering: None,
            tasks: None,
            search: None,
            fetch: None,
            usage: None,
            durable_usage: None,
            report_plan_enabled: false,
        }
    }

    /// Serve prompts through `prompts`; without this the bundled bodies
    /// serve.
    pub fn with_prompts(mut self, prompts: crate::generation::PromptSource) -> Self {
        self.prompts = prompts;
        self
    }

    /// Hydrate per-Bot Agent prompts from `store` when an envelope carries
    /// `agentId`. Without this, per-Bot Agent prompt hydration is skipped.
    pub fn with_agent_prompts(mut self, store: crate::agent_prompt::AgentPromptStore) -> Self {
        self.agent_prompts = Some(store);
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

    /// Binds the `web_search` tool per push: unset `search` binds implicitly
    /// when at least one allowed provider is configured, `search.provider: []`
    /// unbinds, and explicit asks resolve the ladder, content gate, and
    /// capability checks. Without a seam no search tool is offered.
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

    /// Persists full durable generation usage records directly on delivery,
    /// preserving `service`, `model`, `reasoning_tokens`, `cost_details`, and
    /// fallback legs even when the Redis ledger is tainted.
    pub fn with_durable_usage(mut self, store: crate::usage::DurableUsageStore) -> Self {
        self.durable_usage = Some(store);
        self
    }

    /// Enables offering the built-in `report_plan` tool when tasks are wired
    /// and the envelope does not opt out. Actual `OutletEvent::Plan` emission
    /// gating lives in `OutletEmitter::emit`.
    pub fn with_plans(mut self, enabled: bool) -> Self {
        self.report_plan_enabled = enabled;
        self
    }

    /// Records one executed leg: without a ledger this is a no-op, and the
    /// ledger itself fails open, so recording never fails generation.
    async fn record_step(&self, generation_id: &str, step: Option<crate::usage::UsageFrame>) {
        if let Some(ledger) = &self.usage {
            ledger.record_step(generation_id, step).await;
        }
    }

    /// Records every billed model step in turn order: the source ledger
    /// sums all inference steps, so a multi-turn loop settles the sum of
    /// its turns, not just the terminal one.
    async fn record_steps(&self, generation_id: &str, steps: &[crate::generation::Usage]) {
        for step in steps {
            self.record_step(generation_id, usage_frame(step)).await;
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
        let read = drain_boundary(
            &mut deps.redis.clone(),
            &deps.keys,
            envelope.generation_id(),
        )
        .await;
        session.inject(&read).into_iter().map(Turn::user).collect()
    }
}

impl Responder for GenerationResponder {
    async fn respond(
        &self,
        envelope: &Envelope,
        context: LoadedContext,
        emitter: OutletEmitter,
        delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        use crate::generation::{Turn, prompts};
        use crate::observability::{InferenceLeg, LegOutcome};

        let system_task = envelope.system_task();
        let is_prompt_gen =
            system_task == Some(tessera_core::types::SystemTask::GenerateAgentPrompt);
        let bg_agent_id = if is_prompt_gen {
            Some(envelope.agent_id().ok_or_else(|| {
                AttemptError::permanent("missing agentId for generate_agent_prompt system task")
            })?)
        } else {
            None
        };
        let bg_store = if is_prompt_gen {
            Some(self.agent_prompts.as_ref().ok_or_else(|| {
                AttemptError::permanent(
                    "agent prompt store not configured for generate_agent_prompt",
                )
            })?)
        } else {
            None
        };

        let resolved = crate::generation::resolve(envelope, &self.config);
        // Every selected leg needs its key up front, like the source agent
        // guard; without one every attempt on that service would 401.
        if let Some(missing) = crate::envelope::missing_route_credential(
            &envelope.inference_policy(),
            self.config.has_openrouter_key.then_some("configured"),
            self.config.has_isoquant_key.then_some("configured"),
        ) {
            if let (Some(store), Some(agent_id)) = (bg_store, bg_agent_id) {
                let _ = clear_bg_failure(store, envelope, agent_id, &missing).await;
            }
            return Err(AttemptError::permanent(missing));
        }
        if resolved.routes.is_empty() {
            if let (Some(store), Some(agent_id)) = (bg_store, bg_agent_id) {
                let _ = clear_bg_failure(store, envelope, agent_id, "no inference routes").await;
            }
            return Err(AttemptError::permanent("no inference routes"));
        }
        let mut bg_saved_revision: Option<std::sync::Arc<std::sync::Mutex<Option<u64>>>> = None;
        let (agent_prompt_body, agent_prompt_provenance, agent_prompt_tool) = if is_prompt_gen {
            let store = bg_store.expect("checked above");
            let agent_id = bg_agent_id.expect("checked above");
            let record = store
                .get(envelope.user_id(), agent_id)
                .await
                .map_err(|err| {
                    log::warn!(
                        error:% = err,
                        user_id = envelope.user_id(),
                        agent_id;
                        "agent prompt load failed — failing attempt retryably for SQS redelivery"
                    );
                    AttemptError::Retryable(format!("agent prompt load failed: {err}"))
                })?;
            let matches_pending = record
                .pending_generation
                .as_ref()
                .is_some_and(|p| p.generation_id == envelope.generation_id());
            if !matches_pending {
                let mut extra = system_task_extra(agent_id);
                extra.insert("superseded".into(), Value::Bool(true));
                return Ok(Reply {
                    reply_text: "Prompt generation superseded.".into(),
                    extra,
                    span_context: None,
                });
            }
            let saved_revision = std::sync::Arc::new(std::sync::Mutex::new(None));
            bg_saved_revision = Some(saved_revision.clone());
            (
                None,
                None,
                Some(AgentPromptToolExecutor {
                    store: store.clone(),
                    owner_id: envelope.user_id().to_owned(),
                    agent_id: agent_id.to_owned(),
                    mode: AgentPromptToolMode::BackgroundGeneration {
                        generation_id: envelope.generation_id().to_owned(),
                        saved_revision,
                    },
                }),
            )
        } else {
            match (envelope.agent_id(), self.agent_prompts.as_ref()) {
                (Some(agent_id), Some(store)) => {
                    let record = store.get(envelope.user_id(), agent_id).await.map_err(|err| {
                        log::warn!(
                            error:% = err,
                            user_id = envelope.user_id(),
                            agent_id;
                            "agent prompt load failed — failing attempt retryably for SQS redelivery"
                        );
                        AttemptError::Retryable(format!("agent prompt load failed: {err}"))
                    })?;
                    match record.status {
                        tessera_core::types::AgentPromptStatus::Set => {
                            if record.body.trim().is_empty() {
                                (None, None, None)
                            } else {
                                let prov = record.origin.map(|origin| {
                                    crate::observability::AgentPromptProvenance::from_body(
                                        origin,
                                        record.revision,
                                        &record.body,
                                    )
                                });
                                (Some(record.body), prov, None)
                            }
                        }
                        tessera_core::types::AgentPromptStatus::Uninitialized => {
                            let generation_active =
                                record.pending_generation.as_ref().is_some_and(|p| {
                                    !p.is_stale(
                                        tessera_core::types::now_epoch_ms(),
                                        tessera_core::types::PROMPT_GENERATION_STALE_MS,
                                    )
                                });
                            if envelope.allow_agent_prompt_setup() && !generation_active {
                                (
                                    Some(prompts::AGENT_PROMPT_SETUP_GUIDANCE.to_owned()),
                                    None,
                                    Some(AgentPromptToolExecutor {
                                        store: store.clone(),
                                        owner_id: envelope.user_id().to_owned(),
                                        agent_id: agent_id.to_owned(),
                                        mode: AgentPromptToolMode::FirstChatSetup,
                                    }),
                                )
                            } else {
                                (None, None, None)
                            }
                        }
                    }
                }
                _ => (None, None, None),
            }
        };
        // Source parity: `agent.ts` `gordon` — the SQS delivery count is the
        // attempt number across redeliveries; off the queue it stays
        // `retries + 1`.
        let attempt_index = delivery_count
            .map(u64::from)
            .unwrap_or(envelope.retries() + 1);
        log::debug!(
            narrative = "attempt-start",
            generation_id = envelope.generation_id(),
            user_id = envelope.user_id(),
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
                .unwrap_or(self.config.compaction_enabled);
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
        let trace_session_id = bg_agent_id
            .map(tessera_core::types::prompt_generation_session_id)
            .unwrap_or_else(|| envelope.session_id().to_owned());
        let attempt = self
            .tracer
            .begin_attempt(&crate::observability::AttemptStart {
                user_id: envelope.user_id(),
                session_id: &trace_session_id,
                interface_id: if is_prompt_gen {
                    tessera_core::types::SYSTEM_INTERFACE_ID
                } else {
                    envelope.interface_id()
                },
                outlet_service: envelope.outlet_service(),
                user_name: envelope.user_name(),
                generation_id: envelope.generation_id(),
                prompt: envelope.prompt(),
                ambient: envelope.ambient(),
                system_message: envelope.system_message(),
                attachments: attachment_summaries.as_deref(),
                model: &resolved.routes[0].model,
                routing,
                inference: Some(serde_json::json!(resolved.models())),
                attempt: attempt_index,
                parent: ferry.as_ref(),
            });

        // Background prompt generation offers only `set_agent_prompt` and skips
        // MCP, search, fetch, `register_task`, and `report_plan`.
        let (bound, bound_search, bound_fetch, task, tools) = if is_prompt_gen {
            (
                crate::generation::mcp::BoundTools::default(),
                None,
                None,
                None,
                vec![tessera_core::tools::set_agent_prompt_tool_spec()],
            )
        } else {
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
                Some(state) => {
                    crate::generation::search::bind_search(&state.config, envelope, now_ms)
                }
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
            if agent_prompt_tool.is_some() {
                tools.push(tessera_core::tools::set_agent_prompt_tool_spec());
            }
            // The working-line tool rides beside the other built-ins when the
            // tasks seam is wired and reporting resolves on for the push: the
            // knob wins, and `reportPlan: false` opts the push out.
            let report_plan_opt_out = envelope
                .json()
                .get("reportPlan")
                .and_then(serde_json::Value::as_bool)
                == Some(false);
            if task.is_some() && self.report_plan_enabled && !report_plan_opt_out {
                tools.push(crate::generation::plan::report_plan_tool_spec());
            }
            if let Some(bound) = bound_search.as_ref() {
                let definition =
                    crate::generation::search::search_tool_definition(bound.with_content);
                match tool_spec_from_definition(&definition) {
                    Some(spec) => tools.push(spec),
                    None => log::warn!(
                        generation_id = envelope.generation_id();
                        "search tool definition unparseable — the push proceeds without web_search"
                    ),
                }
            }
            if bound_fetch.is_some() {
                let definition = crate::generation::fetch::fetch_tool_definition();
                match tool_spec_from_definition(&definition) {
                    Some(spec) => tools.push(spec),
                    None => log::warn!(
                        generation_id = envelope.generation_id();
                        "fetch tool definition unparseable — the push proceeds without web_fetch"
                    ),
                }
            }
            (bound, bound_search, bound_fetch, task, tools)
        };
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
        let served = if is_prompt_gen {
            crate::generation::PromptSource::bundled()
                .resolve(envelope.user_name(), None)
                .await
        } else {
            self.prompts
                .resolve(
                    envelope.user_name(),
                    envelope.system_prompt_template().as_ref(),
                )
                .await
        };
        let envelope_attachments = envelope.attachments();
        let rendered_user = match crate::generation::render_user_content(
            envelope.prompt(),
            envelope_attachments.as_deref(),
        ) {
            Ok(rendered) => rendered,
            Err(error) => {
                let message = error.to_string();
                if let (Some(store), Some(agent_id)) = (bg_store, bg_agent_id) {
                    let _ = clear_bg_failure(store, envelope, agent_id, &message).await;
                }
                return Err(AttemptError::Permanent {
                    message,
                    span_context: attempt.span_context(),
                });
            }
        };
        let (mut messages, prompt_parts, cache_anchors) = if is_prompt_gen {
            let mut msgs = vec![Turn::system(prompts::AGENT_PROMPT_GENERATION_SYSTEM_PROMPT)];
            if let Some(system_message) = envelope
                .system_message()
                .filter(|body| !body.trim().is_empty())
            {
                msgs.push(Turn::system(system_message.to_owned()));
            }
            let parts = match rendered_user {
                crate::generation::RenderedUserContent::Text(text) => {
                    vec![crate::generation::UserContentPart::Text { text }]
                }
                crate::generation::RenderedUserContent::Parts(parts) => parts,
            };
            (msgs, parts, None)
        } else {
            let exchanges = context
                .context
                .messages
                .iter()
                .map(|message| (message.role.as_str().to_owned(), message.text.clone()))
                .collect::<Vec<_>>();
            let summary = context.context.summary;
            let exchange_refs = exchanges
                .iter()
                .map(|(role, text)| (role.as_str(), text.as_str()))
                .collect::<Vec<_>>();
            log::debug!(
                context_messages = exchanges.len(),
                has_summary = !summary.is_empty(),
                tool_count = tools.len(),
                core_name:% = served.core.name,
                core_version = served.core.version;
                "responder context and prompts prepared"
            );
            let header = prompts::ambient_time_header(chrono::Utc::now());
            let ambient = prompts::ambient_block(&header, envelope.ambient());
            let assembled = prompts::assemble_with_anchors(
                &served.core.body,
                Some(served.persona.body.as_str()),
                Some(served.tools_guide.body.as_str()),
                &served.identity.body,
                agent_prompt_body.as_deref(),
                envelope.system_message(),
                &summary,
                &exchange_refs,
                &ambient,
                envelope.prompt(),
                !tools.is_empty(),
            );
            let mut parts = Vec::new();
            parts.push(crate::generation::UserContentPart::Text {
                text: assembled.ambient_part,
            });
            match rendered_user {
                crate::generation::RenderedUserContent::Text(text) => {
                    parts.push(crate::generation::UserContentPart::Text { text });
                }
                crate::generation::RenderedUserContent::Parts(extra_parts) => {
                    parts.extend(extra_parts);
                }
            }
            let mut msgs: Vec<Turn> = assembled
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
            if msgs
                .last()
                .is_some_and(|turn| turn.role == crate::generation::Role::User)
            {
                msgs.pop();
            }
            (msgs, parts, Some(assembled.cache_anchors))
        };
        // Avoid unused mut warning when steering drains into session/resume.
        let _ = &mut messages;
        let mut session = crate::steering::SteeringSession::default();
        let start_steering = self.drain_steering(envelope, &mut session).await;
        // The mid-generation boundary: after every executed tool round the
        // loop drains the push's list again, so steering posted mid-flight
        // rides the next model request.
        let mut boundary = self.steering.as_ref().map(|deps| MidTurnSteering {
            redis: deps.redis.clone(),
            keys: deps.keys.clone(),
            generation_id: envelope.generation_id().to_owned(),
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
            Value::String(envelope.prompt().to_owned())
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
        let session_id = format!("{}:{trace_session_id}", envelope.user_id());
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
        let provenance = Provenance::from_resolved(&served, agent_prompt_provenance);

        let deadline = std::time::Instant::now() + resolved.total;
        let mut legs: Vec<InferenceLeg> = Vec::new();
        let mut attempt_usage_steps: Vec<crate::generation::Usage> = Vec::new();
        let mut last_error: Option<AttemptError> = None;
        // Executed tool history rides across fallback legs: a retryable
        // failure carries its answered rounds, and the next route resumes
        // them as messages instead of re-executing. Legs run forward-only,
        // so the working route pins by construction — no earlier route runs
        // twice within the attempt.
        let mut resume: Option<crate::generation::LoopResume> = None;
        struct ResponderPlanHook<'a> {
            emitter: &'a OutletEmitter,
            plan: Option<&'a crate::generation::plan::PlanReporter>,
        }
        impl crate::generation::plan::PlanHook for ResponderPlanHook<'_> {
            fn on_tool_round(&self, round: &crate::generation::plan::ToolRound<'_>) {
                match self.plan {
                    Some(plan) => plan.on_tool_round(round),
                    None => crate::generation::plan::emit_tool_round(self.emitter, round),
                }
            }
        }
        // `attempt_id` is minted fresh per attempt so retried attempts of one push report apart.
        let plan_reporter = (!is_prompt_gen && self.report_plan_enabled).then(|| {
            crate::generation::plan::PlanReporter::new(
                emitter.clone(),
                envelope.user_id(),
                envelope.interface_id(),
                envelope.generation_id(),
                uuid::Uuid::new_v4().to_string(),
            )
        });
        let responder_hook = ResponderPlanHook {
            emitter: &emitter,
            plan: plan_reporter.as_ref().filter(|r| r.reporting()),
        };
        let plan_hook: &dyn crate::generation::plan::PlanHook = &responder_hook;
        let (tool_count, tool_definition_bytes) = crate::generation::tool_definitions_size(&tools)
            .map(|(count, bytes)| (Some(count), Some(bytes)))
            .unwrap_or((None, None));
        let initial_accepted = task
            .as_ref()
            .is_some_and(crate::generation::TaskGate::task_accepted);
        let hidden_initial_tool = if initial_accepted {
            crate::task::REGISTER_TASK_TOOL_NAME
        } else {
            crate::generation::plan::REPORT_PLAN_TOOL_NAME
        };
        let initial_offered_tools: Vec<crate::generation::ToolSpec> = tools
            .iter()
            .filter(|tool| tool.name != hidden_initial_tool)
            .cloned()
            .collect();
        for route in &resolved.routes {
            attempt.mark_model_start();
            let leg_start = std::time::Instant::now();
            let leg_started_at = std::time::SystemTime::now();
            let mut leg_first_chunk: Option<std::time::Instant> = None;
            let carried_tool_calls = resume
                .as_ref()
                .map(|r| r.tool_calls().to_vec())
                .unwrap_or_default();
            let spec = crate::generation::GenSpec {
                service: route.service,
                model: route.model.clone(),
                messages: messages.clone(),
                prompt: envelope.prompt().to_owned(),
                prompt_parts: prompt_parts.clone(),
                temperature: route.temperature,
                max_output_tokens: route.max_output_tokens,
                effort: route.effort,
                routing: envelope.provider_routing(),
                idle: resolved.idle,
                session_id: Some(session_id.clone()),
                cache_anchors,
            };
            log::debug!(
                narrative = "inference-leg",
                generation_id = envelope.generation_id(),
                attempt = attempt_index,
                requested_model = route.model,
                tool_count = tool_count,
                tool_definition_bytes = tool_definition_bytes;
                "inference leg started"
            );
            let executor = CombinedExecutor {
                task: task.clone(),
                agent_prompt: agent_prompt_tool.clone(),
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
                mcp: (!is_prompt_gen)
                    .then_some(self.mcp.as_ref())
                    .flatten()
                    .map(|handle| {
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
                    tessera_core::log_context::with_fields(
                        [
                            ("attempt", attempt_index.to_string()),
                            ("model", route.model.clone()),
                        ],
                        self.generator.generate_with_tools_resumed(
                            crate::generation::GenerateWithToolsParams {
                                spec: &spec,
                                tools: &tools,
                                executor: &executor,
                                task_gate: task.as_ref().map(|t| t as &dyn crate::generation::TaskGate),
                                limits: limits.clone(),
                                boundary: boundary.as_mut(),
                                hook: plan_hook,
                            },
                            resume.take().or_else(|| {
                                (!start_steering.is_empty()).then(|| {
                                    crate::generation::LoopResume::with_steering(&spec, &start_steering)
                                })
                            }),
                            |delta| {
                                if leg_first_chunk.is_none() {
                                    leg_first_chunk = Some(std::time::Instant::now());
                                }
                                attempt.mark_first_chunk();
                                match delta {
                                    crate::generation::Delta::Text(s) if !s.is_empty() => {
                                        if let Some(task) = task.as_ref() {
                                            task.on_output_started();
                                        }
                                        emitter.emit(OutletEvent::Delta(s.to_owned()));
                                    }
                                    crate::generation::Delta::Reasoning(s) if !s.is_empty() => {
                                        emitter.emit(OutletEvent::Reasoning(s.to_owned()));
                                    }
                                    _ => {}
                                }
                            },
                        ),
                    ),
                ) => outcome,
            };
            let leg_ttft_ms = leg_first_chunk.map(|at| {
                u64::try_from(at.saturating_duration_since(leg_start).as_millis())
                    .unwrap_or(u64::MAX)
            });
            if let Some(task) = task.as_ref() {
                task.flush_retire().await;
            }
            match outcome {
                Err(_) => {
                    let message = "generation total deadline exceeded";
                    attempt
                        .start_generation_at(
                            &route.model,
                            &stack_json,
                            &initial_offered_tools,
                            leg_started_at,
                        )
                        .finish_failure(message);
                    if !carried_tool_calls.is_empty() {
                        record_tool_calls(&attempt, &carried_tool_calls);
                    }
                    legs.push(InferenceLeg {
                        requested_service: route.service.as_str().into(),
                        requested_model: route.model.clone(),
                        served_service: None,
                        served_model: None,
                        served_provider: None,
                        request_id: None,
                        provider_generation_id: None,
                        fallback_reason: last_error_message(&last_error),
                        cost_estimated: false,
                        outcome: LegOutcome::FailedRetryable,
                        reason: Some(message.into()),
                        ttft_ms: leg_ttft_ms,
                        input_tokens: None,
                        output_tokens: None,
                        cached_input_tokens: None,
                        reasoning_tokens: None,
                        cost_usd: None,
                        tool_count,
                        tool_definition_bytes,
                    });
                    self.record_step(envelope.generation_id(), None).await;
                    attempt.set_steering_applied(session.applied().to_vec(), 0);
                    attempt.set_terminal_outcome(None, None);
                    attempt.settle(provenance.failed(&bounds_json, legs, message));
                    log::debug!(
                        narrative = "attempt-outcome",
                        generation_id = envelope.generation_id(),
                        attempt = attempt_index,
                        outcome = "failed-retryable";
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
                        let steps = carried.take_usage_steps();
                        self.record_steps(envelope.generation_id(), &steps).await;
                        attempt_usage_steps.extend(steps);
                        for turn in carried.take_inference_turns() {
                            let input_json = (turn.turn_index == 0).then_some(stack_json.as_str());
                            attempt.record_inference_turn(&turn, input_json);
                        }
                    }
                    log::debug!(
                        narrative = "inference-leg",
                        generation_id = envelope.generation_id(),
                        attempt = attempt_index,
                        requested_model = route.model,
                        tool_count = tool_count,
                        tool_definition_bytes = tool_definition_bytes,
                        outcome = "failed-retryable",
                        reason:% = message;
                        "inference leg failed, trying the next route"
                    );
                    legs.push(InferenceLeg {
                        requested_service: route.service.as_str().into(),
                        requested_model: route.model.clone(),
                        served_service: None,
                        served_model: None,
                        served_provider: None,
                        request_id: None,
                        provider_generation_id: None,
                        fallback_reason: last_error_message(&last_error),
                        cost_estimated: false,
                        outcome: LegOutcome::FailedRetryable,
                        reason: Some(message.clone()),
                        ttft_ms: leg_ttft_ms,
                        input_tokens: None,
                        output_tokens: None,
                        cached_input_tokens: None,
                        reasoning_tokens: None,
                        cost_usd: None,
                        tool_count,
                        tool_definition_bytes,
                    });
                    self.record_step(envelope.generation_id(), None).await;
                    last_error = Some(AttemptError::Retryable(message));
                }
                Ok(Err(error)) => {
                    let mapped = map_generation_error(*error);
                    let message = mapped.to_string();
                    if let (Some(store), Some(agent_id)) = (bg_store, bg_agent_id) {
                        let _ = clear_bg_failure(store, envelope, agent_id, &message).await;
                    }
                    attempt
                        .start_generation_at(
                            &route.model,
                            &stack_json,
                            &initial_offered_tools,
                            leg_started_at,
                        )
                        .finish_failure(&message);
                    if !carried_tool_calls.is_empty() {
                        record_tool_calls(&attempt, &carried_tool_calls);
                    }
                    legs.push(InferenceLeg {
                        requested_service: route.service.as_str().into(),
                        requested_model: route.model.clone(),
                        served_service: None,
                        served_model: None,
                        served_provider: None,
                        request_id: None,
                        provider_generation_id: None,
                        fallback_reason: last_error_message(&last_error),
                        cost_estimated: false,
                        outcome: LegOutcome::FailedDeterministic,
                        reason: Some(message.clone()),
                        ttft_ms: leg_ttft_ms,
                        input_tokens: None,
                        output_tokens: None,
                        cached_input_tokens: None,
                        reasoning_tokens: None,
                        cost_usd: None,
                        tool_count,
                        tool_definition_bytes,
                    });
                    self.record_step(envelope.generation_id(), None).await;
                    attempt.set_steering_applied(session.applied().to_vec(), 0);
                    attempt.set_terminal_outcome(None, None);
                    attempt.settle(provenance.failed(&bounds_json, legs, &message));
                    log::debug!(
                        narrative = "attempt-outcome",
                        generation_id = envelope.generation_id(),
                        attempt = attempt_index,
                        outcome = "failed-deterministic";
                        "generation attempt settled, deterministic failure"
                    );
                    return Err(mapped);
                }
                Ok(Ok(generated)) => {
                    let leg_usage = if generated.usage_steps.is_empty() {
                        generated.usage.clone()
                    } else {
                        crate::generation::Usage::sum_steps(&generated.usage_steps)
                    };
                    let bg_saved_rev = bg_saved_revision
                        .as_ref()
                        .and_then(|slot| *slot.lock().expect("saved_revision lock"));
                    let mut bg_superseded = false;
                    let mut reply_text = generated.text.trim().to_owned();
                    if is_prompt_gen {
                        let store = bg_store.expect("checked above");
                        let agent_id = bg_agent_id.expect("checked above");
                        match bg_saved_rev {
                            Some(rev) => {
                                if reply_text.is_empty() {
                                    reply_text = format!("Saved teammate prompt (rev {rev}).");
                                }
                            }
                            None => {
                                let message = "model finished without calling set_agent_prompt";
                                bg_superseded =
                                    clear_bg_failure(store, envelope, agent_id, message).await;
                                if bg_superseded {
                                    reply_text = "Prompt generation superseded.".into();
                                } else {
                                    if !generated.inference_turns.is_empty() {
                                        for turn in &generated.inference_turns {
                                            let input_json = (turn.turn_index == 0)
                                                .then_some(stack_json.as_str());
                                            attempt.record_inference_turn(turn, input_json);
                                        }
                                    } else {
                                        attempt
                                            .start_generation_at(
                                                &route.model,
                                                &stack_json,
                                                &initial_offered_tools,
                                                leg_started_at,
                                            )
                                            .finish_failure(message);
                                    }
                                    legs.push(InferenceLeg {
                                        requested_service: route.service.as_str().into(),
                                        requested_model: route.model.clone(),
                                        served_service: Some(route.service.as_str().into()),
                                        served_model: generated.served_model.clone(),
                                        served_provider: generated.upstream_provider.clone(),
                                        request_id: generated.request_id.clone(),
                                        provider_generation_id: generated.generation_id.clone(),
                                        fallback_reason: last_error_message(&last_error),
                                        cost_estimated: leg_usage.cost_estimated,
                                        outcome: LegOutcome::FailedDeterministic,
                                        reason: Some(message.into()),
                                        ttft_ms: leg_ttft_ms,
                                        input_tokens: leg_usage.input_tokens,
                                        output_tokens: leg_usage.output_tokens,
                                        cached_input_tokens: leg_usage.cached_input_tokens,
                                        reasoning_tokens: leg_usage.reasoning_tokens,
                                        cost_usd: leg_usage.cost_usd,
                                        tool_count,
                                        tool_definition_bytes,
                                    });
                                    self.record_steps(
                                        envelope.generation_id(),
                                        &generated.usage_steps,
                                    )
                                    .await;
                                    record_tool_calls(&attempt, &generated.tool_calls);
                                    attempt.set_steering_applied(session.applied().to_vec(), 0);
                                    attempt.set_terminal_outcome(
                                        generated.generation_id.clone(),
                                        None,
                                    );
                                    attempt.settle(provenance.failed(&bounds_json, legs, message));
                                    return Err(AttemptError::permanent(message)
                                        .with_span_context(attempt.span_context()));
                                }
                            }
                        }
                    }
                    if reply_text.is_empty() {
                        let message = "generation response has no usable replyText";
                        if !generated.inference_turns.is_empty() {
                            for turn in &generated.inference_turns {
                                let input_json =
                                    (turn.turn_index == 0).then_some(stack_json.as_str());
                                attempt.record_inference_turn(turn, input_json);
                            }
                        } else {
                            attempt
                                .start_generation_at(
                                    &route.model,
                                    &stack_json,
                                    &initial_offered_tools,
                                    leg_started_at,
                                )
                                .finish_failure(message);
                        }
                        legs.push(InferenceLeg {
                            requested_service: route.service.as_str().into(),
                            requested_model: route.model.clone(),
                            served_service: Some(route.service.as_str().into()),
                            served_model: generated.served_model.clone(),
                            served_provider: generated.upstream_provider.clone(),
                            request_id: generated.request_id.clone(),
                            provider_generation_id: generated.generation_id.clone(),
                            fallback_reason: last_error_message(&last_error),
                            cost_estimated: leg_usage.cost_estimated,
                            outcome: LegOutcome::FailedDeterministic,
                            reason: Some(message.into()),
                            ttft_ms: leg_ttft_ms,
                            input_tokens: leg_usage.input_tokens,
                            output_tokens: leg_usage.output_tokens,
                            cached_input_tokens: leg_usage.cached_input_tokens,
                            reasoning_tokens: leg_usage.reasoning_tokens,
                            cost_usd: leg_usage.cost_usd,
                            tool_count,
                            tool_definition_bytes,
                        });
                        // The steps completed and reported their frames; only
                        // the reply text is missing. The ledger keeps the
                        // billed steps, like the source per-step recording —
                        // the failed callback itself carries no usage.
                        self.record_steps(envelope.generation_id(), &generated.usage_steps)
                            .await;
                        record_tool_calls(&attempt, &generated.tool_calls);
                        attempt.set_steering_applied(session.applied().to_vec(), 0);
                        attempt.set_terminal_outcome(generated.generation_id.clone(), None);
                        attempt.settle(provenance.failed(&bounds_json, legs, message));
                        log::debug!(
                            narrative = "attempt-outcome",
                            generation_id = envelope.generation_id(),
                            attempt = attempt_index,
                            outcome = "failed-deterministic";
                            "generation attempt settled, deterministic failure"
                        );
                        return Err(AttemptError::permanent(message)
                            .with_span_context(attempt.span_context()));
                    }
                    if !generated.inference_turns.is_empty() {
                        for turn in &generated.inference_turns {
                            let input_json = (turn.turn_index == 0).then_some(stack_json.as_str());
                            attempt.record_inference_turn(turn, input_json);
                        }
                    } else {
                        attempt
                            .start_generation(&route.model, &stack_json, &initial_offered_tools)
                            .finish_success(
                                &reply_text,
                                leg_usage.input_tokens,
                                leg_usage.output_tokens,
                                crate::observability::GenerationAttribution {
                                    served_model: generated.served_model.as_deref(),
                                    served_provider: generated.upstream_provider.as_deref(),
                                    request_id: generated.request_id.as_deref(),
                                    router_metadata: leg_usage.router_metadata.as_ref(),
                                    cost_details: leg_usage.cost_details.as_ref(),
                                    cached_input_tokens: leg_usage.cached_input_tokens,
                                    reasoning_tokens: leg_usage.reasoning_tokens,
                                    cost_estimated: leg_usage.cost_estimated,
                                },
                            );
                    }
                    let served_provider = generated.upstream_provider.clone();
                    legs.push(InferenceLeg {
                        requested_service: route.service.as_str().into(),
                        requested_model: route.model.clone(),
                        served_service: Some(route.service.as_str().into()),
                        served_model: generated.served_model.clone(),
                        served_provider: served_provider.clone(),
                        request_id: generated.request_id.clone(),
                        provider_generation_id: generated.generation_id.clone(),
                        fallback_reason: last_error_message(&last_error),
                        cost_estimated: leg_usage.cost_estimated,
                        outcome: LegOutcome::Completed,
                        reason: None,
                        ttft_ms: leg_ttft_ms,
                        input_tokens: leg_usage.input_tokens,
                        output_tokens: leg_usage.output_tokens,
                        cached_input_tokens: leg_usage.cached_input_tokens,
                        reasoning_tokens: leg_usage.reasoning_tokens,
                        cost_usd: leg_usage.cost_usd,
                        tool_count,
                        tool_definition_bytes,
                    });
                    log::debug!(
                        narrative = "inference-leg",
                        generation_id = envelope.generation_id(),
                        attempt = attempt_index,
                        requested_service = route.service.as_str(),
                        requested_model = route.model,
                        served_service = route.service.as_str(),
                        served_model = generated.served_model.as_deref(),
                        tool_count = tool_count,
                        tool_definition_bytes = tool_definition_bytes,
                        outcome = "completed";
                        "inference leg completed"
                    );
                    self.record_steps(envelope.generation_id(), &generated.usage_steps)
                        .await;
                    if generated.usage_steps.is_empty() {
                        attempt_usage_steps.push(generated.usage.clone());
                    } else {
                        attempt_usage_steps.extend(generated.usage_steps.iter().cloned());
                    }
                    let attempt_usage = crate::generation::Usage::sum_steps(&attempt_usage_steps);
                    if let Some(durable) = &self.durable_usage {
                        let input_tokens = attempt_usage.input_tokens.unwrap_or(0);
                        let output_tokens = attempt_usage.output_tokens.unwrap_or(0);
                        let cost_usd = attempt_usage
                            .cost_usd
                            .filter(|c| c.is_finite() && *c >= 0.0);
                        let record = tessera_core::types::UsageRecord {
                            user_id: envelope.user_id().to_owned(),
                            session_id: trace_session_id.clone(),
                            generation_id: envelope.generation_id().to_owned(),
                            kind: tessera_core::types::UsageRecordKind::Generation,
                            service: Some(route.service.as_str().to_owned()),
                            model: Some(
                                generated
                                    .served_model
                                    .clone()
                                    .unwrap_or_else(|| route.model.clone()),
                            ),
                            input_tokens,
                            output_tokens,
                            total_tokens: input_tokens.saturating_add(output_tokens),
                            cached_input_tokens: attempt_usage.cached_input_tokens.unwrap_or(0),
                            reasoning_tokens: attempt_usage.reasoning_tokens.unwrap_or(0),
                            cost_nano_usd: crate::usage::cost_usd_to_nano_usd(cost_usd),
                            cost_usd,
                            cost_estimated: attempt_usage.cost_estimated,
                            cost_details: attempt_usage.cost_details.clone(),
                            steps: attempt_usage_steps.len().max(1) as u64,
                            recorded_at_ms: crate::record::now_ms(),
                        };
                        if let Err(error) = durable.put(&record).await {
                            log::warn!(
                                error:%,
                                generation_id = envelope.generation_id();
                                "durable generation usage write failed"
                            );
                        }
                    }
                    let mut extra = build_delivered_extra(
                        envelope,
                        &served,
                        &bounds_json,
                        &session,
                        &generated,
                    );
                    if let Some(agent_id) = bg_agent_id {
                        for (k, v) in system_task_extra(agent_id) {
                            extra.insert(k, v);
                        }
                        if bg_superseded {
                            extra.insert("superseded".into(), Value::Bool(true));
                        } else if let Some(rev) = bg_saved_rev {
                            extra.insert("agentPromptRevision".into(), Value::from(rev));
                        }
                    }
                    record_tool_calls(&attempt, &generated.tool_calls);
                    attempt.set_steering_applied(session.applied().to_vec(), 0);
                    attempt.set_terminal_outcome(
                        generated.generation_id.clone(),
                        attempt_usage.cost_usd,
                    );
                    attempt.settle(provenance.delivered(&bounds_json, legs, &reply_text));
                    log::debug!(
                        narrative = "attempt-outcome",
                        generation_id = envelope.generation_id(),
                        attempt = attempt_index,
                        outcome = "delivered",
                        prompt_name = served.core.name,
                        prompt_version = served.core.version,
                        prompt_source = served.core.source.as_str();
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
            record_tool_calls(&attempt, resume.tool_calls());
        }
        attempt.set_steering_applied(session.applied().to_vec(), 0);
        attempt.set_terminal_outcome(None, None);
        attempt.settle(provenance.failed(&bounds_json, legs, &message));
        log::debug!(
            narrative = "attempt-outcome",
            generation_id = envelope.generation_id(),
            attempt = attempt_index,
            outcome = "failed-retryable";
            "generation attempt settled, retryable failure"
        );
        Err(error)
    }
}

fn system_task_extra(agent_id: &str) -> Map<String, Value> {
    let mut extra = Map::new();
    extra.insert(
        "systemTask".into(),
        Value::String(
            tessera_core::types::SystemTask::GenerateAgentPrompt
                .as_str()
                .to_owned(),
        ),
    );
    extra.insert("agentId".into(), Value::String(agent_id.to_owned()));
    extra
}

async fn clear_bg_failure(
    store: &crate::agent_prompt::AgentPromptStore,
    envelope: &Envelope,
    agent_id: &str,
    err_msg: &str,
) -> bool {
    match store
        .clear_generation_failed(
            envelope.user_id(),
            agent_id,
            envelope.generation_id(),
            err_msg,
            tessera_core::types::now_epoch_ms(),
        )
        .await
    {
        Ok(None) => true,
        Ok(Some(_)) => false,
        Err(store_err) => {
            log::warn!(
                error:% = store_err,
                user_id = envelope.user_id(),
                agent_id,
                generation_id = envelope.generation_id();
                "failed to clear pending prompt generation state"
            );
            false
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
