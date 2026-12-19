//! Compaction: rewriting stored Agent context into a fresh summary with
//! messages trimmed to the cap (T6).
//!
//! Source parity: `postprocess/postprocess-run.ts` `reflectionMessages`
//! builds the user content as JSON `{mindName, summary, exchanges, message,
//! outcome:{outcome, replyText, error}}`, and `postprocess.ts` `parseHalves`
//! validates the halves independently so a malformed semantic output is
//! never retried. Tessera compacts only (reflection skill candidates are out
//! of scope per the scope decision): the template asks for one raw JSON
//! object `{"summary": "<nonblank>"}`, and the rewrite lands straight back
//! in the store — no sink callback (dropped per ADR-0001/0005).
//!
//! Trigger: after a delivered settle leaves the store over
//! [`crate::context::CONTEXT_MESSAGE_CAP`]. The rewrite drops only the
//! prefix read for the fold ([`crate::context::ContextStore::compact_rewrite`]
//! is atomic Lua), so appends landing mid-compaction are never lost. Writes
//! never trim; only this rewrite trims.

use serde_json::{Map, Value};

use crate::context::{AgentContext, CONTEXT_MESSAGE_CAP, ContextError, ContextStore};
use crate::envelope::Envelope;
use crate::generation::{GenerationConfig, Generator, Turn, resolve};
use crate::outlet::{CallbackBody, Outcome};

/// The prompt name the compaction task serves once prompt serving lands
/// (T10); until then the bundled template below serves.
pub const COMPACTION_PROMPT_NAME: &str = "tessera-compaction";

/// The bundled compaction template: summary-only, Tessera-renamed, no
/// Minds/HelloMinds branding. Mirrors the source reflection template's
/// summary half.
pub const BUNDLED_COMPACTION_TEMPLATE: &str = "Review the settled attempt and return ONLY one raw JSON object, with no Markdown fences or surrounding prose. It must contain \"summary\" and nothing else.\n\n\"summary\" is a non-empty string compacting the prior summary and exchanges through this attempt. Fold the dropped turns into it so the summary alone covers everything the kept messages no longer show. Never restate exchanges verbatim beyond what the fold needs. Keep it within 4000 tokens so the summary plus the assembler's kept recent turns fit approximately 20000 tokens.";

/// How many recent messages a compaction keeps. Under the 200-message cap
/// with headroom, so one delivered pair does not re-trigger a compaction on
/// the next settle.
pub const COMPACTION_RETAIN_MESSAGES: usize = 150;

const _: () = {
    assert!(COMPACTION_RETAIN_MESSAGES < CONTEXT_MESSAGE_CAP);
    assert!(COMPACTION_RETAIN_MESSAGES.is_multiple_of(2));
};

/// What a compaction of one settled attempt produced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compacted {
    /// Nothing to do: a non-delivered outcome, a store at or under the cap,
    /// no routable model, or a skipped inference. The store is untouched.
    Skipped,
    /// The rewrite landed: the fresh summary covers through this attempt and
    /// this many recent messages remain.
    Compacted { kept: u64 },
}

/// The trace detail behind one compaction run: the span outcome plus the
/// model, prompt, usage, and gate that explain it.
#[derive(Clone, Debug)]
struct CompactionDetail {
    outcome: crate::observability::CompactionOutcome,
    model: Option<String>,
    prompt: Option<crate::observability::CompactionPromptMeta>,
    usage: Option<crate::generation::Usage>,
    generation_id: Option<String>,
    gate: Option<String>,
}

impl CompactionDetail {
    fn skipped(gate: &str) -> Self {
        Self {
            outcome: crate::observability::CompactionOutcome::Skipped,
            model: None,
            prompt: None,
            usage: None,
            generation_id: None,
            gate: Some(gate.into()),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CompactionError {
    /// The store could not be reached. The settle already completed, so the
    /// caller logs and leaves the store for the next settle to retry.
    #[error("compaction store unavailable: {0}")]
    Unavailable(String),
}

impl From<ContextError> for CompactionError {
    fn from(error: ContextError) -> Self {
        match error {
            ContextError::Unavailable(detail) => Self::Unavailable(detail),
        }
    }
}

/// Builds the compaction inference messages: the bundled template as the
/// system message, and the attempt as user JSON — the prior summary, the
/// stored exchanges, the incoming human text, and this attempt's outcome
/// echo (`outcome`, `replyText`, `error`), mirroring the source
/// `reflectionMessages` with Tessera renames (`agentName`, no
/// `conversationId`).
pub fn compaction_messages(
    envelope: &Envelope,
    context: &AgentContext,
    body: &CallbackBody,
    prompt_body: &str,
) -> Vec<Turn> {
    let outcome = match body.outcome {
        Outcome::Delivered => "delivered",
        Outcome::FailedDeterministic => "failed-deterministic",
    };
    let mut outcome_object = Map::new();
    outcome_object.insert("outcome".into(), Value::String(outcome.into()));
    if let Some(reply_text) = body.reply_text.as_deref() {
        outcome_object.insert("replyText".into(), Value::String(reply_text.to_owned()));
    }
    if let Some(error) = body.error.as_deref() {
        outcome_object.insert("error".into(), Value::String(error.to_owned()));
    }
    let mut user = Map::new();
    if let Some(agent_name) = envelope.agent_name() {
        user.insert("agentName".into(), Value::String(agent_name.to_owned()));
    }
    user.insert("summary".into(), Value::String(context.summary.clone()));
    user.insert(
        "exchanges".into(),
        Value::Array(
            context
                .messages
                .iter()
                .map(|message| {
                    Value::Object(Map::from_iter([
                        (
                            "role".to_owned(),
                            Value::String(message.role.as_str().to_owned()),
                        ),
                        ("text".to_owned(), Value::String(message.text.clone())),
                    ]))
                })
                .collect(),
        ),
    );
    user.insert(
        "message".into(),
        Value::String(envelope.message_text().to_owned()),
    );
    user.insert("outcome".into(), Value::Object(outcome_object));
    vec![
        Turn::system(prompt_body),
        Turn::user(Value::Object(user).to_string()),
    ]
}

/// Parses one compaction inference output into the fresh summary. Accepts a
/// single fenced block the way the source `parseHalves` does; anything else
/// — non-JSON, a non-object, a missing or blank `summary` — is `None`, and
/// the caller skips the rewrite without retrying.
pub fn parse_summary(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let unfenced = strip_fence(trimmed).unwrap_or(trimmed);
    let parsed: Value = serde_json::from_str(unfenced).ok()?;
    match parsed {
        Value::Object(map) => match map.get("summary") {
            Some(Value::String(summary)) if !summary.trim().is_empty() => Some(summary.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// Strips one surrounding Markdown fence (````` or ````json`), mirroring the
/// source `parseHalves` fence tolerance.
fn strip_fence(trimmed: &str) -> Option<&str> {
    let rest = trimmed.strip_prefix("```")?;
    let rest = rest.strip_prefix("json").unwrap_or(rest);
    let rest = rest
        .strip_prefix('\n')
        .or_else(|| rest.strip_prefix("\r\n"))?;
    let inner = rest.strip_suffix("```")?;
    let inner = inner
        .strip_suffix('\n')
        .or_else(|| inner.strip_suffix("\r\n"))
        .unwrap_or(inner);
    Some(inner.trim_end_matches([' ', '\t']))
}

/// Compaction runner: one non-streamed summarization inference per
/// over-cap settle, rewriting straight back to the store.
#[derive(Clone)]
pub struct Compactor {
    generator: Generator,
    config: GenerationConfig,
    store: ContextStore,
    tracer: crate::observability::Tracer,
}

impl std::fmt::Debug for Compactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Compactor")
            .field("generator", &"<openrouter client>")
            .field("config", &self.config)
            .field("store", &"<context store>")
            .field("tracer", &"<attempt tracer>")
            .finish()
    }
}

impl Compactor {
    pub fn new(generator: Generator, config: GenerationConfig, store: ContextStore) -> Self {
        Self {
            generator,
            config,
            store,
            tracer: crate::observability::Tracer::disabled(),
        }
    }

    /// Traces the compaction onto the settled attempt's root: without this
    /// the rewrite still lands, but no compaction span rides the trace.
    pub fn with_tracer(mut self, tracer: crate::observability::Tracer) -> Self {
        self.tracer = tracer;
        self
    }

    /// Compacts the agent + interface conversation after one settled attempt
    /// when it grew past the cap. Skips (never errors for settle purposes)
    /// on non-delivered outcomes, under-cap stores, missing credentials or
    /// routes, inference failures, and malformed outputs: the next delivered
    /// settle retries while the store is still over cap.
    /// `parent` is the settled attempt's root span context, carried out of
    /// the reply: the outcome writes one compaction span onto the attempt's
    /// trace (`compacted` for a rewrite, `skipped` otherwise). `None`
    /// compacts untraced.
    pub async fn compact_settled(
        &self,
        envelope: &Envelope,
        body: &CallbackBody,
        parent: Option<&opentelemetry::trace::SpanContext>,
    ) -> Result<Compacted, CompactionError> {
        let outcome = self.run(envelope, body).await;
        // The store write failed after the settle completed: the caller logs
        // and the next settle retries, but the sink failure still rides a
        // span, like the source outcome.
        if let Err(error) = &outcome {
            if parent.is_some() {
                self.tracer
                    .write_compaction(crate::observability::CompactionWrite {
                        parent,
                        trace_context: Some(crate::observability::CompactionTraceContext {
                            agent_id: envelope.agent_id().into(),
                            interface_id: envelope.interface_id().into(),
                            message_id: envelope.message_id().into(),
                        }),
                        outcome: crate::observability::CompactionOutcome::SinkFailed,
                        model: None,
                        prompt: None,
                        usage: None,
                        generation_id: None,
                        gate: Some("store-unavailable"),
                    });
            }
            tracing::warn!(%error, "compaction store unavailable");
            return outcome.map(|(compacted, _)| compacted);
        }
        let (compacted, detail) = outcome.expect("checked Err above");
        if parent.is_some() {
            self.tracer
                .write_compaction(crate::observability::CompactionWrite {
                    parent,
                    trace_context: Some(crate::observability::CompactionTraceContext {
                        agent_id: envelope.agent_id().into(),
                        interface_id: envelope.interface_id().into(),
                        message_id: envelope.message_id().into(),
                    }),
                    outcome: detail.outcome,
                    model: detail.model.as_deref(),
                    prompt: detail.prompt.clone(),
                    usage: detail.usage.as_ref(),
                    generation_id: detail.generation_id.as_deref(),
                    gate: detail.gate.as_deref(),
                });
        }
        Ok(compacted)
    }

    /// The settle-triggered rewrite above, without the trace write.
    async fn run(
        &self,
        envelope: &Envelope,
        body: &CallbackBody,
    ) -> Result<(Compacted, CompactionDetail), CompactionError> {
        // The bundled template is the only compaction prompt: it never
        // resolves upstream, so the span marks it a fallback.
        let prompt_meta = crate::observability::CompactionPromptMeta {
            name: "tessera-bundled-compaction".into(),
            version: 0,
            source: crate::observability::PromptSourceKind::Bundled,
            is_fallback: true,
        };
        if body.outcome != Outcome::Delivered {
            return Ok((
                Compacted::Skipped,
                CompactionDetail::skipped("non-delivered-outcome"),
            ));
        }
        let agent_id = envelope.agent_id();
        let interface_id = envelope.interface_id();
        let context = self.store.load(agent_id, interface_id).await?;
        match compact_loaded(
            &self.generator,
            &self.config,
            &context,
            envelope,
            body,
            BUNDLED_COMPACTION_TEMPLATE,
            &prompt_meta,
        )
        .await
        {
            LoadedCompaction::Skipped(skipped) => Ok((
                Compacted::Skipped,
                CompactionDetail {
                    outcome: skipped.outcome,
                    model: skipped.model,
                    prompt: skipped.prompt,
                    usage: skipped.usage,
                    generation_id: skipped.generation_id,
                    gate: skipped.gate,
                },
            )),
            LoadedCompaction::Compacted(loaded) => {
                let read_len = u64::try_from(context.messages.len()).unwrap_or(u64::MAX);
                let retain = u64::try_from(COMPACTION_RETAIN_MESSAGES).unwrap_or(0);
                let drop_first = read_len.saturating_sub(retain);
                match self
                    .store
                    .compact_rewrite(
                        agent_id,
                        interface_id,
                        drop_first,
                        &loaded.summary,
                        context.revision,
                    )
                    .await?
                {
                    crate::context::CompactRewriteOutcome::Missing => {
                        tracing::warn!(
                            "compaction rewrite found no stored value — nothing trimmed"
                        );
                        Ok((
                            Compacted::Skipped,
                            CompactionDetail {
                                outcome: crate::observability::CompactionOutcome::Skipped,
                                model: Some(loaded.model),
                                prompt: Some(prompt_meta),
                                usage: Some(loaded.usage),
                                generation_id: loaded.generation_id,
                                gate: Some("rewrite-missed".into()),
                            },
                        ))
                    }
                    crate::context::CompactRewriteOutcome::StaleRevision => {
                        tracing::warn!(
                            expected_revision = context.revision,
                            "compaction rewrite aborted on stale revision — concurrent compactor won"
                        );
                        Ok((
                            Compacted::Skipped,
                            CompactionDetail {
                                outcome: crate::observability::CompactionOutcome::Skipped,
                                model: Some(loaded.model),
                                prompt: Some(prompt_meta),
                                usage: Some(loaded.usage),
                                generation_id: loaded.generation_id,
                                gate: Some("stale-revision".into()),
                            },
                        ))
                    }
                    crate::context::CompactRewriteOutcome::Rewritten(kept) => {
                        tracing::info!(kept, "compacted Agent context into a fresh summary");
                        Ok((
                            Compacted::Compacted { kept },
                            CompactionDetail {
                                outcome: crate::observability::CompactionOutcome::Compacted,
                                model: Some(loaded.model),
                                prompt: Some(prompt_meta),
                                usage: Some(loaded.usage),
                                generation_id: loaded.generation_id,
                                gate: None,
                            },
                        ))
                    }
                }
            }
        }
    }
}

/// A fresh summary folded from one loaded conversation, before the rewrite.
#[derive(Clone, Debug)]
pub struct LoadedSummary {
    pub summary: String,
    pub usage: crate::generation::Usage,
    pub generation_id: Option<String>,
    pub model: String,
}

/// Why compacting one loaded conversation produced no summary.
#[derive(Clone, Debug)]
pub struct LoadedSkip {
    pub outcome: crate::observability::CompactionOutcome,
    pub model: Option<String>,
    pub prompt: Option<crate::observability::CompactionPromptMeta>,
    pub usage: Option<crate::generation::Usage>,
    pub generation_id: Option<String>,
    pub gate: Option<String>,
}

/// The compaction inference over one loaded conversation: what
/// [`Compactor`] folds, without the load or the rewrite. The postprocess
/// consumer shares it, so the queue path compacts exactly like the settle
/// fast path; only the triggers and the sink delivery differ.
#[derive(Clone, Debug)]
pub enum LoadedCompaction {
    Compacted(LoadedSummary),
    Skipped(LoadedSkip),
}

fn loaded_skip(outcome: crate::observability::CompactionOutcome, gate: &str) -> LoadedCompaction {
    LoadedCompaction::Skipped(LoadedSkip {
        outcome,
        model: None,
        prompt: None,
        usage: None,
        generation_id: None,
        gate: Some(gate.into()),
    })
}

/// Runs the compaction inference over an already-loaded conversation and
/// returns the fresh summary without touching the store; the caller applies
/// the rewrite. Skips (never errors for settle purposes) on non-delivered
/// outcomes, under-cap stores, missing credentials or routes, inference
/// failures, and malformed outputs, with the same gates the settle fast
/// path reports.
pub async fn compact_loaded(
    generator: &Generator,
    config: &GenerationConfig,
    context: &AgentContext,
    envelope: &Envelope,
    body: &CallbackBody,
    prompt_body: &str,
    prompt_meta: &crate::observability::CompactionPromptMeta,
) -> LoadedCompaction {
    use crate::observability::CompactionOutcome;
    if body.outcome != Outcome::Delivered {
        return loaded_skip(CompactionOutcome::Skipped, "non-delivered-outcome");
    }
    if context.messages.len() <= CONTEXT_MESSAGE_CAP {
        return loaded_skip(CompactionOutcome::Skipped, "under-cap");
    }
    let resolved = resolve(envelope, config);
    let compaction_route = config
        .compaction_inference_routing
        .as_ref()
        .and_then(|policy| policy.first())
        .map(|route| {
            let settings = crate::envelope::resolve_compaction_route_settings(route);
            crate::generation::ResolvedRoute {
                service: route.service,
                model: route.identifier(),
                effort: settings.effort,
                temperature: settings.temperature,
                max_output_tokens: settings.max_output_tokens,
            }
        });
    let route_ref = compaction_route
        .as_ref()
        .or_else(|| resolved.routes.first());
    let Some(route) = route_ref else {
        tracing::warn!("compaction skipped: no inference routes, store stays over cap");
        return loaded_skip(CompactionOutcome::Skipped, "no-inference-routes");
    };
    let has_key = match route.service {
        crate::generation::RouteService::OpenRouter => config.has_openrouter_key,
        crate::generation::RouteService::Isoquant => config.has_isoquant_key,
    };
    if !has_key {
        tracing::warn!("compaction skipped: no key for the first route, store stays over cap");
        return loaded_skip(CompactionOutcome::Skipped, "no-key-for-route");
    }
    let model = route.model.clone();
    let messages = compaction_messages(envelope, context, body, prompt_body);
    let prompt = messages
        .last()
        .map(|turn| turn.text.clone())
        .unwrap_or_default();
    let spec = crate::generation::GenSpec {
        service: route.service,
        model: route.model.clone(),
        messages,
        prompt,
        prompt_parts: Vec::new(),
        temperature: route.temperature,
        max_output_tokens: route.max_output_tokens,
        effort: route.effort,
        routing: envelope.provider_routing(),
        idle: resolved.idle,
        session_id: None,
        cache_anchors: None,
    };
    let generated =
        match tokio::time::timeout(resolved.total, generator.generate(&spec, |_| {})).await {
            Err(_) => {
                tracing::warn!("compaction inference timed out — store stays over cap");
                return LoadedCompaction::Skipped(LoadedSkip {
                    outcome: CompactionOutcome::DeadlineExceeded,
                    model: Some(model),
                    prompt: Some(prompt_meta.clone()),
                    usage: None,
                    generation_id: None,
                    gate: Some("inference-timeout".into()),
                });
            }
            Ok(Err(error)) => {
                tracing::warn!(%error, "compaction inference failed — store stays over cap");
                let message = error.to_string();
                return LoadedCompaction::Skipped(LoadedSkip {
                    outcome: CompactionOutcome::InferenceFailed,
                    model: Some(model),
                    prompt: Some(prompt_meta.clone()),
                    usage: None,
                    generation_id: None,
                    gate: Some(message),
                });
            }
            Ok(Ok(generated)) => generated,
        };
    let usage = generated.usage.clone();
    let generation_id = generated.generation_id.clone();
    let Some(summary) = parse_summary(&generated.text) else {
        tracing::warn!("compaction output malformed — store stays over cap");
        return LoadedCompaction::Skipped(LoadedSkip {
            outcome: CompactionOutcome::InferenceFailed,
            model: Some(model),
            prompt: Some(prompt_meta.clone()),
            usage: Some(usage),
            generation_id: None,
            gate: Some("malformed-summary".into()),
        });
    };
    LoadedCompaction::Compacted(LoadedSummary {
        summary,
        usage,
        generation_id,
        model,
    })
}
