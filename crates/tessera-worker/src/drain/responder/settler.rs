//! Attempt settlement helpers: prompt provenance, delivered callback `extra` shaping, and error mapping.

use serde_json::{Map, Value};

use super::AttemptError;

/// The previous leg's failure message, when this leg runs as its fallback:
/// the source `fallbackReason` rides each leg after the first.
pub(super) fn last_error_message(last_error: &Option<AttemptError>) -> Option<String> {
    last_error.as_ref().map(ToString::to_string)
}

pub(super) fn map_generation_error(error: crate::generation::GenError) -> AttemptError {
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
/// persona and tools-guide triples ride only when their messages emitted; the
/// per-Bot Agent prompt triple rides only when a saved non-empty record was
/// injected.
pub(super) struct Provenance {
    prompt: Option<crate::observability::PromptProvenance>,
    identity: Option<crate::observability::PromptProvenance>,
    persona: Option<crate::observability::PromptProvenance>,
    tools_guide: Option<crate::observability::PromptProvenance>,
    agent_prompt: Option<crate::observability::AgentPromptProvenance>,
}

impl Provenance {
    pub(super) fn from_resolved(
        served: &crate::generation::ResolvedPrompts,
        agent_prompt: Option<crate::observability::AgentPromptProvenance>,
    ) -> Self {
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
            agent_prompt,
        }
    }

    pub(super) fn delivered(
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
            agent_prompt: self.agent_prompt.clone(),
            bounds: bounds.clone(),
            legs,
        }
    }

    pub(super) fn failed(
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
            agent_prompt: self.agent_prompt.clone(),
            bounds: bounds.clone(),
            legs,
        }
    }
}

/// Shape the delivered callback `extra` map (bounds, prompt, steering, tool report, toolTurns, providerGenerationId).
pub(super) fn build_delivered_extra(
    envelope: &crate::envelope::Envelope,
    served: &crate::generation::ResolvedPrompts,
    bounds_json: &Option<Value>,
    session: &crate::steering::SteeringSession,
    generated: &crate::generation::GenOutcome,
) -> Map<String, Value> {
    let mut extra = Map::new();
    if let Some(bounds) = bounds_json {
        extra.insert("generation".into(), bounds.clone());
    }
    if envelope.system_prompt_template().is_some() {
        extra.insert(
            "prompt".into(),
            serde_json::json!({"name": served.core.name, "version": served.core.version}),
        );
    }
    if let Some(applied) = session.applied_value() {
        extra.insert("steering".into(), applied);
    }
    if !generated.tool_calls.is_empty() {
        extra.insert(
            "tools".into(),
            Value::Array(
                generated
                    .tool_calls
                    .iter()
                    .map(|call| {
                        let mut report = serde_json::Map::with_capacity(8);
                        report.insert("tool".into(), Value::from(call.tool.clone()));
                        if let Some(provider) = call.provider.as_deref() {
                            report.insert("provider".into(), Value::from(provider));
                        }
                        if let Some(tier) = call.tier.as_deref() {
                            report.insert(
                                "tier".into(),
                                Value::Array(
                                    tier.iter().map(|slug| Value::from(slug.clone())).collect(),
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
                        report.insert("latencyMs".into(), Value::from(call.latency_ms));
                        report.insert("resultCount".into(), Value::from(call.result_count));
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
    if let Some(provider_generation_id) = generated.generation_id.as_deref() {
        extra.insert(
            "providerGenerationId".into(),
            Value::from(provider_generation_id),
        );
    }
    extra
}
