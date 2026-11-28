//! Per-envelope inference resolution (T4): model, effort, temperature, and
//! bounds against operator ceilings.
//!
//! Source parity: `platform/inference.ts` `resolveInferenceSettings` (effort
//! clamps to its ceiling, tokens take the minimum, temperature rides
//! verbatim) and `agent.ts` `clampGeneration` (total clamps to
//! `GENERATION_TOTAL_CEILING_MS` with a WARN, idle only tightens the
//! operator window with a WARN, idle folds under the total, recursion rides
//! the ceiling with a WARN). The effective bounds ride into the callback so
//! it records their effect.

use std::time::Duration;

use crate::envelope::{AskedBounds, Envelope};

use super::Effort;

/// Operator knobs every push resolves against.
#[derive(Clone, Debug)]
pub struct GenerationConfig {
    pub effort_default: Effort,
    pub effort_max: Effort,
    pub max_output_tokens: u64,
    pub temperature: f64,
    /// Silent pushes run this long: `GENERATION_TIMEOUT_MS`, boot-kept under
    /// the ceiling.
    pub timeout_ms: u64,
    /// Idle only ever tightens this window: `GENERATION_IDLE_TIMEOUT_MS`.
    pub idle_timeout_ms: u64,
    /// The widest total window any push may run: `GENERATION_TOTAL_CEILING_MS`.
    pub total_ceiling_ms: u64,
    /// The widest recursion any push may ask for: `GENERATION_RECURSION_LIMIT`,
    /// boot-floored at 17. An over-ask clamps to it with a WARN.
    pub recursion_limit: u64,
    /// Whether an OpenRouter key is configured; without one every OpenRouter
    /// route fails closed before dispatch.
    pub has_openrouter_key: bool,
}

/// The effective per-attempt bounds: what the callback `generation` field
/// carries, and what the total deadline and idle watchdog enforce.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffectiveBounds {
    pub total_ms: u64,
    pub idle_ms: u64,
    pub max_turn: Option<u64>,
    pub recursion_limit: Option<u64>,
}

/// The fixed graph recursion floor: no push runs fewer steps, like the
/// source `GENERATION_RECURSION_FLOOR`.
pub const RECURSION_FLOOR: u64 = 17;

/// One envelope fully resolved: the route fallback order plus the settings
/// each route attempt runs with.
#[derive(Clone, Debug)]
pub struct Resolved {
    /// The loop's hard step bound: the asked-and-bounded recursion limit,
    /// or the floor-raised ceiling when the push asked nothing.
    pub recursion_steps: u64,
    /// Model identifiers in fallback order (`model` or `model:variant`).
    pub models: Vec<String>,
    pub effort: Option<Effort>,
    pub temperature: f64,
    pub max_output_tokens: u64,
    /// The attempt deadline: the effective total from now.
    pub total: Duration,
    /// The stream watchdog window: the effective idle.
    pub idle: Duration,
    /// `Some` only when the envelope carried a `generation` field, matching
    /// the source byte-identical rule.
    pub bounds: Option<EffectiveBounds>,
    /// The raw asked bounds, driving advisory knobs like `maxTurn`.
    pub asked: AskedBounds,
}

/// Resolve one envelope against the operator ceilings. Effort stronger than
/// the ceiling clamps to it with a WARN; output tokens take the minimum with
/// a WARN; temperature rides verbatim, including an explicit zero.
/// Recursion over the ceiling clamps to it with a WARN, and the callback
/// echoes the effective value.
pub fn resolve(envelope: &Envelope, config: &GenerationConfig) -> Resolved {
    let policy = envelope.inference_policy();
    let models = policy
        .iter()
        .map(|route| match &route.variant {
            Some(variant) => format!("{}:{variant}", route.model),
            None => route.model.clone(),
        })
        .collect();

    let effort = match envelope
        .effort()
        .and_then(|word| word.parse::<Effort>().ok())
    {
        None => Some(config.effort_default),
        Some(asked) if asked > config.effort_max => {
            tracing::warn!(
                warning = "effort-ceiling-clamp",
                asked_effort = asked.as_str(),
                ceiling_effort = config.effort_max.as_str(),
                "the push's effort ask clamped to the operator's ceiling"
            );
            Some(config.effort_max)
        }
        Some(asked) => Some(asked),
    };

    let temperature = envelope.temperature().unwrap_or(config.temperature);

    let max_output_tokens = match envelope.max_output_tokens() {
        Some(asked) if asked > config.max_output_tokens => {
            tracing::warn!(
                warning = "max-output-tokens-ceiling-clamp",
                asked = asked,
                ceiling = config.max_output_tokens,
                "the push's output token ask clamped to the operator's ceiling"
            );
            config.max_output_tokens
        }
        Some(asked) => asked,
        None => config.max_output_tokens,
    };

    let asked = envelope.generation_bounds();
    let total_ms = match asked.total_ms {
        Some(total) if total > config.total_ceiling_ms => {
            tracing::warn!(
                warning = "generation-total-clamp",
                asked_total_ms = total,
                effective_total_ms = config.total_ceiling_ms,
                ceiling_ms = config.total_ceiling_ms,
                "generation totalMs clamped to the operator total ceiling"
            );
            config.total_ceiling_ms
        }
        Some(total) => total,
        None => config.timeout_ms,
    };
    let idle_tightened = match asked.idle_ms {
        Some(idle) if idle > config.idle_timeout_ms => {
            tracing::warn!(
                warning = "generation-idle-clamp",
                asked_idle_ms = idle,
                effective_idle_ms = config.idle_timeout_ms,
                operator_idle_ms = config.idle_timeout_ms,
                "generation idleMs clamped TIGHTEN-only to the operator window"
            );
            config.idle_timeout_ms
        }
        Some(idle) => idle,
        None => config.idle_timeout_ms,
    };
    let idle_ms = idle_tightened.min(total_ms);
    let recursion_limit = match asked.recursion_limit {
        Some(asked) if asked > config.recursion_limit => {
            tracing::warn!(
                warning = "generation-recursion-clamp",
                asked_recursion_limit = asked,
                effective_recursion_limit = config.recursion_limit,
                ceiling = config.recursion_limit,
                "generation recursionLimit clamped to the operator recursion ceiling"
            );
            Some(config.recursion_limit)
        }
        Some(asked) if asked < RECURSION_FLOOR => {
            tracing::warn!(
                warning = "generation-recursion-limit-floor",
                asked_recursion_limit = asked,
                effective_recursion_limit = RECURSION_FLOOR,
                recursion_floor = RECURSION_FLOOR,
                "the push recursionLimit was raised to the fixed graph recursion floor"
            );
            Some(RECURSION_FLOOR)
        }
        asked => asked,
    };
    // The loop's hard step bound: the asked-and-bounded value, or the
    // floor-raised ceiling when unasked — like the source, the advisory
    // maxTurn never bounds it.
    let recursion_steps = recursion_limit.unwrap_or(config.recursion_limit.max(RECURSION_FLOOR));
    let bounds = asked.present.then_some(EffectiveBounds {
        total_ms,
        idle_ms,
        max_turn: asked.max_turn,
        recursion_limit,
    });

    Resolved {
        recursion_steps,
        models,
        effort,
        temperature,
        max_output_tokens,
        total: Duration::from_millis(total_ms),
        idle: Duration::from_millis(idle_ms),
        bounds,
        asked,
    }
}
