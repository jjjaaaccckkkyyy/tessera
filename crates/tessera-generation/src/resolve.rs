//! Per-envelope inference resolution (T4): model, effort, temperature, and
//! bounds against operator ceilings.
//!
//! Source parity: `platform/inference.ts` `resolveInferenceSettings` (effort
//! clamps to its ceiling, tokens take the minimum, temperature rides
//! verbatim) and `agent.ts` `clampGeneration` (total clamps to
//! `GENERATION_TOTAL_TIMEOUT_CEILING_MS` with a WARN, idle only tightens the
//! operator window with a WARN, idle folds under the total, recursion rides
//! the ceiling with a WARN). The effective bounds ride into the callback so
//! it records their effect.

use std::time::Duration;

use tessera_core::envelope::{AskedBounds, Envelope, RouteService};

use super::Effort;

/// Operator knobs every push resolves against.
#[derive(Clone, Debug)]
pub struct GenerationConfig {
    pub effort_default: Effort,
    pub effort_max: Effort,
    pub max_output_tokens: u64,
    pub temperature: f64,
    /// Silent pushes run this long: `GENERATION_TOTAL_TIMEOUT_DEFAULT_MS`,
    /// boot-kept under the ceiling.
    pub timeout_ms: u64,
    /// Idle only ever tightens this window:
    /// `GENERATION_STREAM_IDLE_TIMEOUT_MS`.
    pub idle_timeout_ms: u64,
    /// The widest total window any push may run:
    /// `GENERATION_TOTAL_TIMEOUT_CEILING_MS`.
    pub total_ceiling_ms: u64,
    /// The operator ceiling on a push graph-step budget:
    /// `GENERATION_GRAPH_STEP_CEILING`. `None` leaves the runtime default:
    /// over-asks run unclamped and unasked pushes run the floor. An explicit
    /// ceiling under the fixed floor refuses boot; an over-ask clamps to it
    /// with a WARN.
    pub recursion_limit: Option<u64>,
    /// Whether an OpenRouter key is configured; without one every OpenRouter
    /// route fails closed before dispatch.
    pub has_openrouter_key: bool,
    /// Whether an Isoquant key is configured; without one every Isoquant
    /// route fails closed before dispatch.
    pub has_isoquant_key: bool,
    /// In-flight compaction beside tool execution, aligned with postprocess
    /// compaction controls.
    pub compaction_enabled: bool,
    pub compaction_token_threshold: u64,
    pub compaction_keep_messages: usize,
    pub compaction_summary_target_tokens: u64,
    pub compaction_timeout_ms: u64,
    pub compaction_inference_routing: Option<tessera_core::envelope::InferencePolicy>,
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

/// One resolved leg: the service, model identifier (`model` or `model:variant`),
/// and per-route resolved settings (`None` omits the field on the wire).
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedRoute {
    pub service: RouteService,
    pub model: String,
    pub effort: Option<Effort>,
    pub temperature: Option<f64>,
    pub max_output_tokens: Option<u64>,
}

/// One envelope fully resolved: the route fallback order plus the primary
/// route settings and effective bounds.
#[derive(Clone, Debug)]
pub struct Resolved {
    /// The loop's hard step bound: the asked-and-bounded recursion limit,
    /// or the floor-raised ceiling when the push asked nothing.
    pub recursion_steps: u64,
    /// Routes in fallback order; index 0 is tried first.
    pub routes: Vec<ResolvedRoute>,
    pub effort: Option<Effort>,
    pub temperature: Option<f64>,
    pub max_output_tokens: Option<u64>,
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
/// The effective effort without the clamp WARN: explicit asks stronger than
/// the ceiling become the ceiling, like `resolve`. The intake guard reads
/// this so the compatibility check sees what generation will run.
pub fn resolve_effort(asked: Option<Effort>, default: Effort, max: Effort) -> Effort {
    match asked {
        None => default,
        Some(asked) if asked > max => max,
        Some(asked) => asked,
    }
}

impl Resolved {
    /// Model identifiers in fallback order (`model` or `model:variant`),
    /// the trace echo of the resolved routes.
    pub fn models(&self) -> Vec<String> {
        self.routes
            .iter()
            .map(|route| route.model.clone())
            .collect()
    }
}

/// Resolve one envelope against the operator ceilings. Effort stronger than
/// the ceiling clamps to it with a WARN; output tokens take the minimum with
/// a WARN; temperature rides verbatim, including an explicit zero.
/// Recursion over the ceiling clamps to it with a WARN, and the callback
/// echoes the effective value.
pub fn resolve(envelope: &Envelope, config: &GenerationConfig) -> Resolved {
    let asked_effort = envelope
        .effort()
        .and_then(|word| word.parse::<Effort>().ok());
    if let Some(asked) = asked_effort
        && asked > config.effort_max
    {
        log::warn!(
            warning = "effort-ceiling-clamp",
            asked_effort = asked.as_str(),
            ceiling_effort = config.effort_max.as_str();
            "the push's effort ask clamped to the operator's ceiling"
        );
    }
    let asked_max_tokens = envelope.max_output_tokens();
    if let Some(asked) = asked_max_tokens
        && asked > config.max_output_tokens
    {
        log::warn!(
            warning = "max-output-tokens-ceiling-clamp",
            asked = asked,
            ceiling = config.max_output_tokens;
            "the push's output token ask clamped to the operator's ceiling"
        );
    }
    let asked_temperature = envelope.temperature();
    let defaults = tessera_core::envelope::InferenceSettingsDefaults {
        effort_default: config.effort_default,
        effort_max: config.effort_max,
        max_output_tokens: config.max_output_tokens,
        temperature: config.temperature,
    };
    let routes: Vec<ResolvedRoute> = envelope
        .inference_policy()
        .into_iter()
        .map(|route| {
            let settings = tessera_core::envelope::resolve_route_settings(
                &route,
                asked_effort,
                asked_max_tokens,
                asked_temperature,
                defaults,
            );
            ResolvedRoute {
                service: route.service,
                model: route.identifier(),
                effort: settings.effort,
                temperature: settings.temperature,
                max_output_tokens: settings.max_output_tokens,
            }
        })
        .collect();
    let (effort, temperature, max_output_tokens) = match routes.first() {
        Some(primary) => (
            primary.effort,
            primary.temperature,
            primary.max_output_tokens,
        ),
        None => (
            Some(resolve_effort(
                asked_effort,
                config.effort_default,
                config.effort_max,
            )),
            Some(asked_temperature.unwrap_or(config.temperature)),
            Some(asked_max_tokens.map_or(config.max_output_tokens, |v| {
                v.min(config.max_output_tokens)
            })),
        ),
    };
    let asked = envelope.generation_bounds();
    let total_ms = match asked.total_ms {
        Some(total) if total > config.total_ceiling_ms => {
            log::warn!(
                warning = "generation-total-clamp",
                asked_total_ms = total,
                effective_total_ms = config.total_ceiling_ms,
                ceiling_ms = config.total_ceiling_ms;
                "generation totalMs clamped to the operator total ceiling"
            );
            config.total_ceiling_ms
        }
        Some(total) => total,
        None => config.timeout_ms,
    };
    let idle_tightened = match asked.idle_ms {
        Some(idle) if idle > config.idle_timeout_ms => {
            log::warn!(
                warning = "generation-idle-clamp",
                asked_idle_ms = idle,
                effective_idle_ms = config.idle_timeout_ms,
                operator_idle_ms = config.idle_timeout_ms;
                "generation idleMs clamped TIGHTEN-only to the operator window"
            );
            config.idle_timeout_ms
        }
        Some(idle) => idle,
        None => config.idle_timeout_ms,
    };
    let idle_ms = idle_tightened.min(total_ms);
    let recursion_limit = match asked.recursion_limit {
        Some(asked)
            if config
                .recursion_limit
                .is_some_and(|ceiling| asked > ceiling) =>
        {
            let ceiling = config.recursion_limit.expect("guarded by is_some_and");
            log::warn!(
                warning = "generation-recursion-clamp",
                asked_recursion_limit = asked,
                effective_recursion_limit = ceiling,
                ceiling = ceiling;
                "generation recursionLimit clamped to the operator recursion ceiling"
            );
            Some(ceiling)
        }
        Some(asked) if asked < RECURSION_FLOOR => {
            log::warn!(
                warning = "generation-recursion-limit-floor",
                asked_recursion_limit = asked,
                effective_recursion_limit = RECURSION_FLOOR,
                recursion_floor = RECURSION_FLOOR;
                "the push recursionLimit was raised to the fixed graph recursion floor"
            );
            Some(RECURSION_FLOOR)
        }
        asked => asked,
    };
    // The loop's hard step bound: the asked-and-bounded value, or the
    // floor-raised ceiling when unasked (the floor when no ceiling is set) —
    // like the source, the advisory maxTurn never bounds it.
    let recursion_steps = recursion_limit.unwrap_or_else(|| {
        config
            .recursion_limit
            .map(|c| c.max(RECURSION_FLOOR))
            .unwrap_or(RECURSION_FLOOR)
    });
    let bounds = asked.present.then_some(EffectiveBounds {
        total_ms,
        idle_ms,
        max_turn: asked.max_turn,
        recursion_limit,
    });

    log::debug!(
        generation_id:% = envelope.generation_id(),
        agent_id:% = envelope.agent_id(),
        route_count = routes.len(),
        primary_model = routes.first().map(|r| r.model.as_str()).unwrap_or(""),
        total_ms,
        idle_ms,
        recursion_steps;
        "generation policy resolved"
    );
    Resolved {
        routes,
        recursion_steps,
        effort,
        temperature,
        max_output_tokens,
        total: Duration::from_millis(total_ms),
        idle: Duration::from_millis(idle_ms),
        bounds,
        asked,
    }
}
