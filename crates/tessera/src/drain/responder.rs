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
}

impl Reply {
    pub fn text(reply_text: impl Into<String>) -> Self {
        Self {
            reply_text: reply_text.into(),
            extra: Map::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AttemptError {
    /// Leave the message for visibility expiry; a redelivery tries again.
    #[error("{0}")]
    Retryable(String),
    /// Settle `failed-deterministic` with this error; retrying cannot help.
    #[error("{0}")]
    Permanent(String),
}

impl AttemptError {
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable(_))
    }
}

pub trait Responder: Send + Sync + 'static {
    /// `cancel` fires when the hold is lost or the daemon gives up on the
    /// attempt; the drain then discards the answer, so stop early.
    fn respond(
        &self,
        envelope: &Envelope,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<Reply, AttemptError>> + Send;
}

impl<T: Responder> Responder for std::sync::Arc<T> {
    fn respond(
        &self,
        envelope: &Envelope,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<Reply, AttemptError>> + Send {
        T::respond(self, envelope, cancel)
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
        cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(AttemptError::Retryable("attempt cancelled".into())),
            () = tokio::time::sleep(self.delay) => Ok(Reply::text(STUB_REPLY_TEXT)),
        }
    }
}

/// Real generation: assembles the bundled prompt stack, resolves the
/// envelope against the operator ceilings, binds MCP tools for the push,
/// runs the idle watchdog under the total deadline, and falls back across
/// the inference policy on retryable failures.
/// With [`GenerationResponder::with_context`] the summary and exchanges
/// hydrate from the store; without it they ride empty.
#[derive(Clone)]
pub struct GenerationResponder {
    generator: crate::generation::Generator,
    config: crate::generation::GenerationConfig,
    mcp: Option<std::sync::Arc<crate::generation::mcp::McpHandle>>,
    context: Option<ContextStore>,
    steering: Option<crate::steering::SteeringDeps>,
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
            mcp: None,
            context: None,
            steering: None,
        }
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

    /// Wires the steering start boundary: the attempt drains the push's set
    /// once before the first model call and injects what it read. Without a
    /// seam the attempt generates without steering.
    pub fn with_steering(mut self, deps: crate::steering::SteeringDeps) -> Self {
        self.steering = Some(deps);
        self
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
        let read = match crate::steering::drain(
            &mut deps.redis.clone(),
            &deps.keys,
            envelope.message_id(),
        )
        .await
        {
            Ok(read) => read,
            Err(error) => {
                tracing::warn!(%error, message_id = envelope.message_id(), "steer read failed; generation continues");
                return Vec::new();
            }
        };
        session.inject(&read).into_iter().map(Turn::user).collect()
    }
}

impl Responder for GenerationResponder {
    async fn respond(
        &self,
        envelope: &Envelope,
        cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        use crate::generation::{Turn, prompts};

        let resolved = crate::generation::resolve(envelope, &self.config);
        if !self.config.has_openrouter_key && !resolved.models.is_empty() {
            // Every route is OpenRouter (the envelope schema admits no other
            // service); without a key every attempt would 401.
            return Err(AttemptError::Permanent(
                "OPENROUTER_API_KEY is required by the inference policy".into(),
            ));
        }
        if resolved.models.is_empty() {
            return Err(AttemptError::Permanent("no inference routes".into()));
        }
        if let Some(dynamic) = envelope.dynamic_prompt() {
            tracing::warn!(
                promptName = dynamic,
                miss = "not-found",
                "dynamic prompt '{dynamic}' miss (not-found): prompt serving is off, omitting the level"
            );
        }
        tracing::debug!(
            narrative = "attempt-start",
            message_id = envelope.message_id(),
            agent_id = envelope.agent_id(),
            model = resolved.models[0],
            effort = resolved
                .effort
                .as_ref()
                .map(crate::generation::Effort::as_str),
            temperature = resolved.temperature,
            "generation attempt started"
        );

        // The MCP binding for this push: registry refresh (catalog-backed),
        // inline servers, and the filter chain. Unreachable or refused
        // servers degrade to unbound tools with a WARN; the push proceeds.
        let bound = match &self.mcp {
            Some(handle) => handle.bind_for(envelope).await,
            None => crate::generation::mcp::BoundTools::default(),
        };
        let tools = bound.definitions();
        let max_turns = match &self.mcp {
            Some(handle) => resolved
                .asked
                .max_turn
                .unwrap_or(handle.config().tool_max_turns),
            None => resolved.asked.max_turn.unwrap_or(6),
        };
        // The assembled stack. With a store attached, the summary and
        // exchanges hydrate from it; without one they ride empty. A store
        // failure is retryable: generating blind would fork the continuity
        // the next push expects.
        let (summary, exchanges) = match &self.context {
            None => (String::new(), Vec::new()),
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
        };
        let exchange_refs = exchanges
            .iter()
            .map(|(role, text)| (role.as_str(), text.as_str()))
            .collect::<Vec<_>>();
        let now = chrono::Utc::now();
        let core = prompts::BUNDLED_CORE_TEMPLATE;
        let persona = prompts::BUNDLED_PERSONA_TEMPLATE;
        let identity =
            prompts::render_identity(prompts::BUNDLED_IDENTITY_TEMPLATE, envelope.agent_name());
        let ambient = prompts::ambient_block(now, envelope.ambient());
        let stack = prompts::assemble(
            core,
            Some(persona),
            None,
            &summary,
            &exchange_refs,
            &identity,
            &ambient,
            envelope.message_text(),
            !tools.is_empty(),
        );
        let mut messages: Vec<Turn> = stack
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
        let mut session = crate::steering::SteeringSession::default();
        messages.extend(self.drain_steering(envelope, &mut session).await);

        let deadline = std::time::Instant::now() + resolved.total;
        let mut last_error: Option<AttemptError> = None;
        for (index, model) in resolved.models.iter().enumerate() {
            let spec = crate::generation::GenSpec {
                model: model.clone(),
                messages: messages.clone(),
                prompt: envelope.message_text().to_owned(),
                temperature: resolved.temperature,
                max_output_tokens: resolved.max_output_tokens,
                effort: resolved.effort,
                routing: envelope.provider_routing(),
                idle: resolved.idle,
            };
            tracing::debug!(
                narrative = "inference-leg",
                message_id = envelope.message_id(),
                attempt = index + 1,
                requested_model = model,
                "inference leg started"
            );
            let executor = self
                .mcp
                .as_ref()
                .map(|handle| handle.executor(bound.clone()));
            let outcome = tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    return Err(AttemptError::Retryable("attempt cancelled".into()));
                }
                outcome = tokio::time::timeout_at(
                    deadline.into(),
                    self.generator.generate_with_tools(
                        &spec,
                        &tools,
                        &executor,
                        max_turns,
                        |_| {},
                    ),
                ) => outcome,
            };
            match outcome {
                Err(_) => {
                    let error =
                        AttemptError::Retryable("generation total deadline exceeded".into());
                    tracing::debug!(
                        narrative = "attempt-outcome",
                        message_id = envelope.message_id(),
                        outcome = "failed-retryable",
                        "generation attempt settled, retryable failure"
                    );
                    return Err(error);
                }
                Ok(Err(error)) if error.is_retryable() => {
                    tracing::debug!(
                        narrative = "inference-leg",
                        message_id = envelope.message_id(),
                        attempt = index + 1,
                        requested_model = model,
                        outcome = "failed-retryable",
                        reason = %format!("{error}"),
                        "inference leg failed, trying the next route"
                    );
                    last_error = Some(map_generation_error(error));
                }
                Ok(Err(error)) => {
                    tracing::debug!(
                        narrative = "attempt-outcome",
                        message_id = envelope.message_id(),
                        outcome = "failed-deterministic",
                        "generation attempt settled, deterministic failure"
                    );
                    return Err(map_generation_error(error));
                }
                Ok(Ok(generated)) => {
                    let reply_text = generated.text.trim().to_owned();
                    if reply_text.is_empty() {
                        tracing::debug!(
                            narrative = "attempt-outcome",
                            message_id = envelope.message_id(),
                            outcome = "failed-deterministic",
                            "generation attempt settled, deterministic failure"
                        );
                        return Err(AttemptError::Permanent(
                            "generation response has no usable replyText".into(),
                        ));
                    }
                    let mut extra = Map::new();
                    if let Some(bounds) = resolved.bounds {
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
                        extra.insert("generation".into(), Value::Object(generation));
                    }
                    if let Some(selection) = envelope.prompt_selection() {
                        extra.insert(
                            "prompt".into(),
                            serde_json::json!({"name": selection.name, "version": 0}),
                        );
                    }
                    if let Some(applied) = session.applied_value() {
                        extra.insert("steering".into(), applied);
                    }
                    tracing::debug!(
                        narrative = "attempt-outcome",
                        message_id = envelope.message_id(),
                        outcome = "delivered",
                        "generation attempt settled, reply delivered"
                    );
                    return Ok(Reply { reply_text, extra });
                }
            }
        }
        tracing::debug!(
            narrative = "attempt-outcome",
            message_id = envelope.message_id(),
            outcome = "failed-retryable",
            "generation attempt settled, retryable failure"
        );
        Err(last_error.unwrap_or_else(|| AttemptError::Retryable("generation failed".into())))
    }
}

fn map_generation_error(error: crate::generation::GenError) -> AttemptError {
    use crate::generation::GenError;
    match error {
        GenError::Idle(window) => {
            AttemptError::Retryable(format!("model stream idle for {window:?}"))
        }
        GenError::Provider { message, retryable } if retryable => AttemptError::Retryable(message),
        GenError::Provider { message, .. } => AttemptError::Permanent(message),
    }
}
