//! Per-attempt tool executor wiring, mid-turn steering boundary, and usage/tool-call trace helpers.

use serde_json::Value;
use tokio_util::sync::CancellationToken;

/// One steering boundary drain: the push's pending list, or empty on a Redis
/// failure — fail open with one WARN so generation continues unread.
pub(super) async fn drain_boundary(
    redis: &mut redis::aio::ConnectionManager,
    keys: &crate::keys::Keys,
    generation_id: &str,
) -> crate::steering::SteeringRead {
    match crate::steering::drain(redis, keys, generation_id).await {
        Ok(read) => read,
        Err(error) => {
            log::warn!(error:%, generation_id; "steer read failed; generation continues unread");
            crate::steering::SteeringRead::default()
        }
    }
}

/// The mid-generation steering boundary: the tool loop drains the push's list
/// after every executed tool round, and what it reads rides the next model
/// request. Ids fold into the attempt's session, so `applied` still reports
/// every steer.
pub(super) struct MidTurnSteering<'a> {
    pub(super) redis: redis::aio::ConnectionManager,
    pub(super) keys: crate::keys::Keys,
    pub(super) generation_id: String,
    pub(super) session: &'a mut crate::steering::SteeringSession,
    pub(super) task: Option<crate::task::TaskToolExecutor>,
}

impl crate::generation::BetweenTurns for MidTurnSteering<'_> {
    async fn between_turns(&mut self) -> Vec<crate::generation::Turn> {
        let read = drain_boundary(&mut self.redis, &self.keys, &self.generation_id).await;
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
pub(super) fn usage_frame(usage: &crate::generation::Usage) -> Option<crate::usage::UsageFrame> {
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
pub(super) fn record_tool_calls(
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
        let batch = &calls[index..end];
        let tool_names: Vec<&str> = batch.iter().map(|call| call.tool.as_str()).collect();
        let start_time = batch
            .iter()
            .filter_map(|call| call.started_at_ms)
            .min()
            .map(|ms| std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms))
            .unwrap_or_else(std::time::SystemTime::now);
        let end_time = batch
            .iter()
            .filter_map(|call| call.ended_at_ms)
            .max()
            .map(|ms| std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms))
            .unwrap_or_else(std::time::SystemTime::now)
            .max(start_time);
        let round_inputs: Vec<Value> = batch
            .iter()
            .map(|call| {
                let mut entry = serde_json::Map::new();
                entry.insert("tool".into(), Value::String(call.tool.clone()));
                if let Some(call_id) = call.call_id.as_deref() {
                    entry.insert("callId".into(), Value::String(call_id.into()));
                }
                if let Some(raw) = call.input.as_deref() {
                    let parsed = serde_json::from_str::<Value>(raw)
                        .unwrap_or_else(|_| Value::String(raw.into()));
                    entry.insert("arguments".into(), parsed);
                }
                Value::Object(entry)
            })
            .collect();
        let round_outputs: Vec<Value> = batch
            .iter()
            .map(|call| {
                let mut entry = serde_json::Map::new();
                entry.insert("tool".into(), Value::String(call.tool.clone()));
                if let Some(call_id) = call.call_id.as_deref() {
                    entry.insert("callId".into(), Value::String(call_id.into()));
                }
                entry.insert("ok".into(), Value::Bool(call.ok));
                entry.insert("latencyMs".into(), Value::from(call.latency_ms));
                if let Some(error) = call.error.as_deref() {
                    entry.insert("error".into(), Value::String(error.into()));
                }
                entry.insert("output".into(), Value::String(call.output.clone()));
                Value::Object(entry)
            })
            .collect();
        let round_input_json = Value::Array(round_inputs).to_string();
        let round_output_json = Value::Array(round_outputs).to_string();
        let mut round = attempt.start_tool_round_at(round_index, start_time, &tool_names);
        round.set_io(&round_input_json, &round_output_json);
        for call in batch {
            attempt.record_tool_observation(call, Some(&round));
        }
        round.end_at(end_time);
        index = end;
    }
}

/// Routes one model-requested call: `register_task` to the task seam,
/// `set_agent_prompt` to the one-shot setup seam, `web_search` and `web_fetch`
/// to the bound rings, everything else to the bound MCP tools. Without a tasks
/// seam the working-lines tool is never offered, so its calls can only arrive
/// from a forged history and are refused; unbound setup, search, fetch, and MCP
/// siblings answer unbound the same way.
#[derive(Clone)]
pub(super) struct CombinedExecutor {
    pub(super) task: Option<crate::task::TaskToolExecutor>,
    pub(super) agent_prompt: Option<AgentPromptToolExecutor>,
    pub(super) search: Option<SearchExecutor>,
    pub(super) fetch: Option<FetchExecutor>,
    pub(super) mcp: Option<crate::generation::mcp::McpExecutor>,
}

#[derive(Clone)]
pub(super) enum AgentPromptToolMode {
    FirstChatSetup,
    BackgroundGeneration {
        generation_id: String,
        saved_revision: std::sync::Arc<std::sync::Mutex<Option<u64>>>,
    },
}

/// `set_agent_prompt` executor scoped to `(owner_id, agent_id)`.
#[derive(Clone)]
pub(super) struct AgentPromptToolExecutor {
    pub(super) store: crate::agent_prompt::AgentPromptStore,
    pub(super) owner_id: String,
    pub(super) agent_id: String,
    pub(super) mode: AgentPromptToolMode,
}

#[derive(serde::Serialize)]
struct SetAgentPromptSaved<'a> {
    status: &'static str,
    revision: u64,
    note: &'a str,
}

impl crate::generation::ToolExecutor for AgentPromptToolExecutor {
    async fn execute(&self, call: &crate::generation::ToolCall) -> crate::generation::ToolOutcome {
        let prompt = match tessera_core::tools::parse_set_agent_prompt_arguments(&call.arguments) {
            Ok(prompt) => prompt,
            Err(message) => return crate::generation::ToolOutcome::error(message),
        };
        let now_ms = tessera_core::types::now_epoch_ms();
        match &self.mode {
            AgentPromptToolMode::FirstChatSetup => {
                match self
                    .store
                    .set_by_agent(&self.owner_id, &self.agent_id, &prompt, now_ms)
                    .await
                {
                    Ok(record) => {
                        let text = serde_json::to_string(&SetAgentPromptSaved {
                            status: "saved",
                            revision: record.revision,
                            note: tessera_core::tools::SET_AGENT_PROMPT_SAVED_NOTE,
                        })
                        .expect("SetAgentPromptSaved serialization cannot fail");
                        crate::generation::ToolOutcome::ok(text)
                    }
                    Err(
                        crate::agent_prompt::AgentPromptStoreError::BlankBody
                        | crate::agent_prompt::AgentPromptStoreError::TooLarge(_)
                        | crate::agent_prompt::AgentPromptStoreError::GuidanceTooLarge(_),
                    ) => crate::generation::ToolOutcome::error(
                        tessera_core::tools::SET_AGENT_PROMPT_VALIDATION_ERROR,
                    ),
                    Err(
                        crate::agent_prompt::AgentPromptStoreError::AlreadyInitialized
                        | crate::agent_prompt::AgentPromptStoreError::GenerationInProgress(_),
                    ) => crate::generation::ToolOutcome::error(
                        tessera_core::tools::SET_AGENT_PROMPT_ALREADY_INITIALIZED_ERROR,
                    ),
                    Err(crate::agent_prompt::AgentPromptStoreError::GenerationSuperseded) => {
                        crate::generation::ToolOutcome::error(
                            tessera_core::tools::SET_AGENT_PROMPT_SUPERSEDED_ERROR,
                        )
                    }
                    Err(crate::agent_prompt::AgentPromptStoreError::Conflict(err)) => {
                        log::warn!(
                            revision = err.revision,
                            owner_id = self.owner_id,
                            agent_id = self.agent_id;
                            "unexpected conflict saving agent prompt"
                        );
                        crate::generation::ToolOutcome::error(
                            tessera_core::tools::SET_AGENT_PROMPT_ALREADY_INITIALIZED_ERROR,
                        )
                    }
                    Err(
                        crate::agent_prompt::AgentPromptStoreError::Unavailable(err)
                        | crate::agent_prompt::AgentPromptStoreError::Invalid(err),
                    ) => {
                        log::warn!(
                            error:% = err,
                            owner_id = self.owner_id,
                            agent_id = self.agent_id;
                            "transient store error saving agent prompt; failing soft"
                        );
                        crate::generation::ToolOutcome::error(
                            tessera_core::tools::SET_AGENT_PROMPT_UNAVAILABLE_ERROR,
                        )
                    }
                }
            }
            AgentPromptToolMode::BackgroundGeneration {
                generation_id,
                saved_revision,
            } => {
                match self
                    .store
                    .commit_generated(
                        &self.owner_id,
                        &self.agent_id,
                        generation_id,
                        &prompt,
                        now_ms,
                    )
                    .await
                {
                    Ok(record) => {
                        *saved_revision.lock().expect("saved_revision lock") =
                            Some(record.revision);
                        let text = serde_json::to_string(&SetAgentPromptSaved {
                            status: "saved",
                            revision: record.revision,
                            note: tessera_core::tools::SET_AGENT_PROMPT_SAVED_NOTE,
                        })
                        .expect("SetAgentPromptSaved serialization cannot fail");
                        crate::generation::ToolOutcome::ok(text)
                    }
                    Err(crate::agent_prompt::AgentPromptStoreError::GenerationSuperseded) => {
                        crate::generation::ToolOutcome::error(
                            tessera_core::tools::SET_AGENT_PROMPT_SUPERSEDED_ERROR,
                        )
                    }
                    Err(
                        crate::agent_prompt::AgentPromptStoreError::BlankBody
                        | crate::agent_prompt::AgentPromptStoreError::TooLarge(_)
                        | crate::agent_prompt::AgentPromptStoreError::GuidanceTooLarge(_),
                    ) => crate::generation::ToolOutcome::error(
                        tessera_core::tools::SET_AGENT_PROMPT_VALIDATION_ERROR,
                    ),
                    Err(
                        crate::agent_prompt::AgentPromptStoreError::Unavailable(err)
                        | crate::agent_prompt::AgentPromptStoreError::Invalid(err),
                    ) => {
                        log::warn!(
                            error:% = err,
                            owner_id = self.owner_id,
                            agent_id = self.agent_id,
                            generation_id;
                            "transient store error committing generated agent prompt"
                        );
                        crate::generation::ToolOutcome::error(
                            tessera_core::tools::SET_AGENT_PROMPT_UNAVAILABLE_ERROR,
                        )
                    }
                    Err(
                        crate::agent_prompt::AgentPromptStoreError::Conflict(_)
                        | crate::agent_prompt::AgentPromptStoreError::AlreadyInitialized
                        | crate::agent_prompt::AgentPromptStoreError::GenerationInProgress(_),
                    ) => {
                        log::warn!(
                            owner_id = self.owner_id,
                            agent_id = self.agent_id,
                            generation_id;
                            "unexpected state error committing generated agent prompt"
                        );
                        crate::generation::ToolOutcome::error(
                            tessera_core::tools::SET_AGENT_PROMPT_SUPERSEDED_ERROR,
                        )
                    }
                }
            }
        }
    }
}

/// One bound `web_search` call: the resolved ladder plus the registry the
/// providers call through. Failures ride error observations, never loop
/// errors, like every other tool.
#[derive(Clone)]
pub(super) struct SearchExecutor {
    pub(super) bound: crate::generation::search::BoundSearch,
    pub(super) registry: crate::generation::search_providers::ProviderRegistry,
    pub(super) config: crate::generation::SearchConfig,
    pub(super) cancel: CancellationToken,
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
        log::debug!(
            call_id:% = call.id,
            tool = "web_search",
            provider = outcome.provider.as_deref().unwrap_or(""),
            tier:? = outcome.tier,
            result_count = outcome.result_count,
            is_error = outcome.is_error;
            "search tool executed"
        );
        outcome
    }
}

/// One bound `web_fetch` call: the narrowed methods and clamped limits plus
/// the guarded engine. Transport failures and refusals ride error
/// observations, never loop errors, like every other tool.
#[derive(Clone)]
pub(super) struct FetchExecutor {
    pub(super) bound: crate::generation::fetch::BoundFetch,
    pub(super) config: crate::generation::FetchConfig,
    pub(super) http: reqwest::Client,
    pub(super) cancel: CancellationToken,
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
pub(super) fn tool_spec_from_definition(definition: &Value) -> Option<crate::generation::ToolSpec> {
    let function = definition.get("function")?;
    Some(crate::generation::ToolSpec {
        name: function.get("name")?.as_str()?.to_owned(),
        description: function.get("description")?.as_str()?.to_owned(),
        parameters: function.get("parameters")?.clone(),
    })
}

impl crate::generation::ToolExecutor for CombinedExecutor {
    async fn execute(&self, call: &crate::generation::ToolCall) -> crate::generation::ToolOutcome {
        log::debug!(
            call_id:% = call.id,
            tool:% = call.name;
            "dispatching tool call"
        );
        if call.name == crate::task::REGISTER_TASK_TOOL_NAME {
            return match &self.task {
                Some(executor) => executor.execute(call).await,
                None => crate::generation::ToolOutcome::error(
                    "register_task is not bound for this push",
                ),
            };
        }
        if call.name == tessera_core::tools::SET_AGENT_PROMPT_TOOL_NAME {
            return match &self.agent_prompt {
                Some(executor) => executor.execute(call).await,
                None => crate::generation::ToolOutcome::error(
                    "set_agent_prompt is not bound for this push",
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
