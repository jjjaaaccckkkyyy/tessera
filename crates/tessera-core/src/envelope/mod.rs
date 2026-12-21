//! The v1 Envelope: ids only (agent, interface, message) plus triage, retry
//! metadata, and optional selections. Validation mirrors the source daemon's
//! `EnvelopeV1` field for field, with Tessera's identity changes (ADR-0001,
//! 0002, 0006, 0007): `agentId` / `agentName?` / `interfaceId` replace the mind
//! and human ids, and a leftover `context` or `conversationId` gets a pointed
//! 400 instead of being stripped.

pub mod attachments;
pub mod prepare;
pub mod schema;

use std::sync::LazyLock;

use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};
use serde_json::{Map, Value, json};

use crate::outlet::{DEFAULT_OUTLET_SERVICE, OutletDescriptor, is_valid_service_slug};
use schema::{
    Issue, Keys, NumCheck, Presence, Schema, Seg, SizeCheck, StrCheck, canonical_numbers,
};

pub use attachments::{
    ATTACHMENT_FILENAME_MAX_CHARS, ATTACHMENT_MAX_COUNT, ATTACHMENT_MAX_RAW_BYTES,
    ATTACHMENT_MAX_TOTAL_RAW_BYTES, ATTACHMENT_TEXT_MAX_RAW_BYTES, AttachmentKind,
    AttachmentSummary, ClassifiedAttachment, EnvelopeAttachment, SUPPORTED_IMAGE_MIME_TYPES,
    SUPPORTED_PDF_MIME_TYPE, classify_attachment, classify_attachment_mime, decode_utf8_attachment,
    decoded_base64_bytes, format_attachment_history_text, format_byte_size, is_bare_lowercase_mime,
    is_canonical_base64, is_text_mime_type, sniff_magic_mime, summarize_attachments,
};
pub use prepare::{
    AgentIdentity, DEFAULT_MCP_INTERFACE_ID, PrepareEnvelopeInput, prepare_envelope,
};
pub const AGENT_ID_MAX: usize = 256;
pub const DEFAULT_SESSION_ID: &str = "default";
pub const SESSION_ID_MAX: usize = AGENT_ID_MAX;
pub const OUTLET_ID_MAX: usize = 256;
pub const ACTOR_ASSERTION_CAP: usize = 8192;
pub const MCP_SERVERS_CAP: usize = 16;
pub const MODEL_VARIANTS: &[&str] = &["nitro", "floor"];
pub const EFFORT_VOCABULARY: &[&str] =
    &["max", "xhigh", "high", "medium", "low", "minimal", "none"];
pub const MCP_PROTOCOL_VERSIONS: &[&str] = &[
    "2026-07-28",
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];

const REMOVED_ROOT_KEYS: [(&str, &str); 9] = [
    ("bundle", "was removed; use fetch.off to opt out of fetch"),
    ("provider", "was removed; use openrouter_provider"),
    ("persona", "was removed; use prompt"),
    (
        "context",
        "was removed; Tessera loads Agent context from its store by agentId + sessionId",
    ),
    (
        "conversationId",
        "was removed; Agent context is keyed by agentId + sessionId",
    ),
    (
        "outletId",
        "was removed; use outlet: { service: \"sse\", target: { outletId } }",
    ),
    (
        "PreferredOutlet",
        "was removed; use outlet: { service, target? }",
    ),
    (
        "preferredOutlet",
        "was removed; use outlet: { service, target? }",
    ),
    (
        "replyTo",
        "was removed; use an operator-registered outlet service via outlet: { service, target? }",
    ),
];

/// Which service a route sends to. OpenRouter routes may carry a `:nitro`
/// /`:floor` variant; Isoquant takes the bare model only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteService {
    OpenRouter,
    Isoquant,
}

impl RouteService {
    pub fn as_str(self) -> &'static str {
        match self {
            RouteService::OpenRouter => "openrouter",
            RouteService::Isoquant => "isoquant",
        }
    }
}

/// Tri-state per-route inference override: absent inherits the daemon/envelope
/// default, `null` omits the parameter on the wire, and a value overrides it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum RouteOverride<T> {
    #[default]
    Inherit,
    Omit,
    Set(T),
}

impl<T: Eq> Eq for RouteOverride<T> {}

/// One route of an inference policy: the service, model, optional OpenRouter
/// variant, and optional per-route inference overrides (`null` omits on wire).
#[derive(Clone, Debug, PartialEq)]
pub struct InferenceRoute {
    pub service: RouteService,
    pub model: String,
    pub variant: Option<String>,
    pub temperature: RouteOverride<f64>,
    pub effort: RouteOverride<String>,
    pub max_output_tokens: RouteOverride<u64>,
}

impl InferenceRoute {
    pub fn openrouter(model: impl Into<String>) -> Self {
        Self {
            service: RouteService::OpenRouter,
            model: model.into(),
            variant: None,
            temperature: RouteOverride::Inherit,
            effort: RouteOverride::Inherit,
            max_output_tokens: RouteOverride::Inherit,
        }
    }

    pub fn isoquant(model: impl Into<String>) -> Self {
        Self {
            service: RouteService::Isoquant,
            model: model.into(),
            variant: None,
            temperature: RouteOverride::Inherit,
            effort: RouteOverride::Inherit,
            max_output_tokens: RouteOverride::Inherit,
        }
    }

    /// `model` or `model:variant`, the identifier a leg is requested under.
    pub fn identifier(&self) -> String {
        match &self.variant {
            Some(variant) => format!("{}:{variant}", self.model),
            None => self.model.clone(),
        }
    }

    pub fn to_value(&self) -> Value {
        let mut route = json!({"service": self.service.as_str(), "model": self.model});
        if let Some(variant) = &self.variant {
            route["variant"] = json!(variant);
        }
        match self.temperature {
            RouteOverride::Inherit => {}
            RouteOverride::Omit => route["temperature"] = Value::Null,
            RouteOverride::Set(v) => route["temperature"] = json!(v),
        }
        match &self.effort {
            RouteOverride::Inherit => {}
            RouteOverride::Omit => route["effort"] = Value::Null,
            RouteOverride::Set(v) => route["effort"] = json!(v),
        }
        match self.max_output_tokens {
            RouteOverride::Inherit => {}
            RouteOverride::Omit => route["maxOutputTokens"] = Value::Null,
            RouteOverride::Set(v) => route["maxOutputTokens"] = json!(v),
        }
        route
    }
}

/// Splits an `OPENROUTER_MODEL`-style `slug[:variant]` identifier: a trailing
/// `:nitro` /`:floor` becomes the route variant, anything else stays in the
/// slug. Source parity: `platform/inference.ts` `parseRoutingIdentifier`.
pub fn parse_routing_identifier(value: &str) -> (String, Option<String>) {
    match MODEL_VARIANTS
        .iter()
        .find(|variant| value.ends_with(&format!(":{variant}")))
    {
        Some(variant) => (
            value[..value.len() - variant.len() - 1].to_owned(),
            Some((*variant).to_owned()),
        ),
        None => (value.to_owned(), None),
    }
}

/// The envelope's `inference` policy as operator routing input: `None` for
/// an absent policy, like the source `openRouterOnly` for a bare slug.
pub fn openrouter_only(value: &str) -> InferencePolicy {
    let (slug, variant) = parse_routing_identifier(value);
    vec![InferenceRoute {
        service: RouteService::OpenRouter,
        model: slug,
        variant,
        temperature: RouteOverride::Inherit,
        effort: RouteOverride::Inherit,
        max_output_tokens: RouteOverride::Inherit,
    }]
}
/// Which Isoquant models take which effort levels. Unlisted models take any
/// effort. Source parity: `platform/inference.ts` `isoquantEffort`.
pub const ISOQUANT_EFFORT: &[(&str, &[&str])] = &[
    ("deepseek-v4.1-flash-1017-fast", &["none", "low", "high"]),
    ("glm-5.3-flash", &["low", "high", "max"]),
];

/// The intake/admission guard: the first leg whose key is missing names its
/// service's variable, like the source `missingRouteCredential`. Every leg
/// needs its key up front; a missing one is a 400/boot refusal, never a
/// silent per-leg skip.
pub fn missing_route_credential(
    policy: &[InferenceRoute],
    openrouter_key: Option<&str>,
    isoquant_key: Option<&str>,
) -> Option<String> {
    let present = |key: Option<&str>| key.is_some_and(|key| !key.trim().is_empty());
    missing_enabled_provider(policy, present(openrouter_key), present(isoquant_key))
}

/// Validates an envelope's inference policy against which upstream providers are
/// enabled on the worker fleet, without requiring the HTTP edge to hold API keys.
pub fn missing_enabled_provider(
    policy: &[InferenceRoute],
    openrouter_enabled: bool,
    isoquant_enabled: bool,
) -> Option<String> {
    for route in policy {
        let enabled = match route.service {
            RouteService::Isoquant => isoquant_enabled,
            RouteService::OpenRouter => openrouter_enabled,
        };
        if !enabled {
            return Some(
                match route.service {
                    RouteService::Isoquant => {
                        "ISOQUANT_API_KEY is required by the inference policy"
                    }
                    RouteService::OpenRouter => {
                        "OPENROUTER_API_KEY is required by the inference policy"
                    }
                }
                .to_owned(),
            );
        }
    }
    None
}

/// Effective per-route inference settings after applying envelope asks, route
/// overrides (`null` omits on wire), and operator defaults/ceilings.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ResolvedInferenceSettings {
    pub effort: Option<crate::effort::Effort>,
    pub max_output_tokens: Option<u64>,
    pub temperature: Option<f64>,
}

/// Operator reply-generation defaults and ceilings for `resolve_route_settings`.
#[derive(Clone, Copy, Debug)]
pub struct InferenceSettingsDefaults {
    pub effort_default: crate::effort::Effort,
    pub effort_max: crate::effort::Effort,
    pub max_output_tokens: u64,
    pub temperature: f64,
}

/// Default compaction inference settings when a compaction route omits a field.
pub const COMPACTION_INFERENCE_DEFAULT_TEMPERATURE: f64 = 0.9;
pub const COMPACTION_INFERENCE_DEFAULT_EFFORT: crate::effort::Effort = crate::effort::Effort::Low;
pub const COMPACTION_INFERENCE_DEFAULT_MAX_OUTPUT_TOKENS: u64 = 8_000;

/// Resolve one reply route against envelope asks and operator defaults/ceilings.
/// Envelope ask > route override (`null` omits) > operator default.
pub fn resolve_route_settings(
    route: &InferenceRoute,
    asked_effort: Option<crate::effort::Effort>,
    asked_max_output_tokens: Option<u64>,
    asked_temperature: Option<f64>,
    defaults: InferenceSettingsDefaults,
) -> ResolvedInferenceSettings {
    let clamp_effort = |v: crate::effort::Effort| {
        if v > defaults.effort_max {
            defaults.effort_max
        } else {
            v
        }
    };
    let effort = match asked_effort {
        Some(asked) => Some(clamp_effort(asked)),
        None => match &route.effort {
            RouteOverride::Omit => None,
            RouteOverride::Set(word) => {
                word.parse::<crate::effort::Effort>().ok().map(clamp_effort)
            }
            RouteOverride::Inherit => Some(defaults.effort_default),
        },
    };
    let max_output_tokens = match asked_max_output_tokens {
        Some(asked) => Some(asked.min(defaults.max_output_tokens)),
        None => match route.max_output_tokens {
            RouteOverride::Omit => None,
            RouteOverride::Set(v) => Some(v.min(defaults.max_output_tokens)),
            RouteOverride::Inherit => Some(defaults.max_output_tokens),
        },
    };
    let temperature = match asked_temperature {
        Some(asked) => Some(asked),
        None => match route.temperature {
            RouteOverride::Omit => None,
            RouteOverride::Set(v) => Some(v),
            RouteOverride::Inherit => Some(defaults.temperature),
        },
    };
    ResolvedInferenceSettings {
        effort,
        max_output_tokens,
        temperature,
    }
}

/// Resolve one compaction route against `COMPACTION_INFERENCE_DEFAULT_*`.
/// Route `null` omits the field on the wire; absent inherits the compaction default.
pub fn resolve_compaction_route_settings(route: &InferenceRoute) -> ResolvedInferenceSettings {
    let temperature = match route.temperature {
        RouteOverride::Omit => None,
        RouteOverride::Set(v) => Some(v),
        RouteOverride::Inherit => Some(COMPACTION_INFERENCE_DEFAULT_TEMPERATURE),
    };
    let effort = match &route.effort {
        RouteOverride::Omit => None,
        RouteOverride::Set(word) => word.parse::<crate::effort::Effort>().ok(),
        RouteOverride::Inherit => Some(COMPACTION_INFERENCE_DEFAULT_EFFORT),
    };
    let max_output_tokens = match route.max_output_tokens {
        RouteOverride::Omit => None,
        RouteOverride::Set(v) => Some(v),
        RouteOverride::Inherit => Some(COMPACTION_INFERENCE_DEFAULT_MAX_OUTPUT_TOKENS),
    };
    ResolvedInferenceSettings {
        effort,
        max_output_tokens,
        temperature,
    }
}

/// Check every selected Isoquant route's effective effort against its supported list.
pub fn incompatible_effort_for(
    policy: &[InferenceRoute],
    effort_for_route: impl Fn(&InferenceRoute) -> Option<crate::effort::Effort>,
) -> Option<String> {
    for route in policy {
        if route.service != RouteService::Isoquant {
            continue;
        }
        let Some(effort) = effort_for_route(route) else {
            continue;
        };
        if let Some((_, supported)) = ISOQUANT_EFFORT
            .iter()
            .find(|(model, _)| *model == route.model)
            && !supported.contains(&effort.as_str())
        {
            return Some(format!(
                "effort: effective effort '{}' is not supported by the selected Isoquant model (use {})",
                effort.as_str(),
                supported.join(", ")
            ));
        }
    }
    None
}

/// Check a uniform effective effort across every Isoquant route in `policy`.
pub fn incompatible_effort(
    policy: &[InferenceRoute],
    effort: crate::effort::Effort,
) -> Option<String> {
    incompatible_effort_for(policy, |_| Some(effort))
}

/// Refuse compaction routes whose resolved `maxOutputTokens` cap sits below
/// `target_tokens` (leaving no room for the summary target).
pub fn compaction_output_budget_issue(
    setting_name: &str,
    policy: &[InferenceRoute],
    target_tokens: u64,
    target_setting_name: &str,
) -> Option<String> {
    for (index, route) in policy.iter().enumerate() {
        if let Some(cap) = resolve_compaction_route_settings(route).max_output_tokens
            && cap < target_tokens
        {
            return Some(format!(
                "{setting_name} route[{index}].maxOutputTokens ({cap}) must be >= {target_setting_name} ({target_tokens})"
            ));
        }
    }
    None
}

/// Routes in fallback order; index 0 is tried first.
pub type InferencePolicy = Vec<InferenceRoute>;

/// Whether the envelope carried a `generation` field, plus each asked bound.
/// The effective bounds derive in `tessera::generation` against the operator
/// ceilings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AskedBounds {
    pub present: bool,
    pub total_ms: Option<u64>,
    pub idle_ms: Option<u64>,
    pub max_turn: Option<u64>,
    pub recursion_limit: Option<u64>,
}
/// One rung of a search provider preference: a single provider, or a merge
/// tier the ring fuses with reciprocal rank fusion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SearchEntry {
    Single(String),
    Tier(Vec<String>),
}

/// The envelope's `content` ask: page bodies riding search results.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchContentAsk {
    pub summaries: bool,
    pub budget_tokens: Option<u64>,
}

/// The envelope's `search` field, when the push carried one. Operator
/// allowlists and capability checks apply at generation bind time (T12).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SearchAsk {
    pub provider: Option<Vec<SearchEntry>>,
    pub content: Option<SearchContentAsk>,
    pub since: Option<String>,
    pub include_domains: Vec<String>,
    pub exclude_domains: Vec<String>,
    pub snippets: bool,
    pub native: Map<String, Value>,
}

/// The envelope's `fetch` field, when the push carried one. Operator method
/// and limit caps apply at generation bind time (T12).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FetchAsk {
    pub off: bool,
    pub methods: Option<Vec<String>>,
    pub timeout_ms: Option<u64>,
    pub max_response_bytes: Option<u64>,
    pub max_hops: Option<u64>,
}

/// The envelope's core prompt selection. Serving is T10's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptSelection {
    pub name: String,
    pub label: Option<String>,
}

/// OpenRouter provider routing preferences; empty means "let OpenRouter pick".
/// `order` and `allow_fallbacks` ride typed; every other accepted
/// `openrouter_provider` key rides `extra` verbatim, so pinning, exclusion,
/// and price prefs reach the wire without per-field plumbing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProviderRouting {
    pub order: Vec<String>,
    pub allow_fallbacks: Option<bool>,
    pub extra: serde_json::Map<String, Value>,
}

impl ProviderRouting {
    pub fn is_empty(&self) -> bool {
        self.order.is_empty() && self.allow_fallbacks.is_none() && self.extra.is_empty()
    }
}

/// A validated, normalized Envelope: unknown keys stripped, `retries`
/// defaulted, and legacy `model` folded into an explicit `inference` policy.
#[derive(Clone, Debug)]
pub struct Envelope {
    json: Value,
}

impl Envelope {
    pub fn json(&self) -> &Value {
        &self.json
    }

    /// The normalized bytes the inlet queues and the size bounds measure.
    pub fn to_json(&self) -> String {
        serde_json::to_string(&self.json).expect("a JSON value serializes")
    }

    fn str_field(&self, key: &str) -> &str {
        self.json[key].as_str().unwrap_or_default()
    }

    /// Primary per-push generation identifier (`generationId`, falling back to
    /// legacy `messageId` during the expand phase).
    pub fn generation_id(&self) -> &str {
        self.json
            .get("generationId")
            .or_else(|| self.json.get("messageId"))
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    /// Temporary legacy accessor; delegates to `messageId` or `generationId`.
    pub fn message_id(&self) -> &str {
        self.json
            .get("messageId")
            .or_else(|| self.json.get("generationId"))
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    pub fn agent_id(&self) -> &str {
        self.str_field("agentId")
    }

    pub fn interface_id(&self) -> &str {
        self.str_field("interfaceId")
    }

    pub fn queued_at(&self) -> &str {
        self.str_field("queuedAt")
    }

    /// Primary caller prompt text (string `prompt`, falling back to legacy
    /// `messageText` during the expand phase).
    pub fn prompt(&self) -> &str {
        self.json
            .get("prompt")
            .and_then(Value::as_str)
            .or_else(|| self.json.get("messageText").and_then(Value::as_str))
            .unwrap_or_default()
    }

    /// Temporary legacy accessor; delegates to `messageText` or string `prompt`.
    pub fn message_text(&self) -> &str {
        self.json
            .get("messageText")
            .and_then(Value::as_str)
            .or_else(|| self.json.get("prompt").and_then(Value::as_str))
            .unwrap_or_default()
    }

    pub fn agent_name(&self) -> Option<&str> {
        self.json.get("agentName").and_then(Value::as_str)
    }

    /// Agent-scoped session identifier stamped onto the normalized envelope,
    /// defaulting to `"default"`.
    pub fn session_id(&self) -> &str {
        self.json
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or(DEFAULT_SESSION_ID)
    }

    /// Parsed `outlet` descriptor stamped onto the normalized envelope.
    pub fn outlet(&self) -> OutletDescriptor {
        self.json
            .get("outlet")
            .and_then(|v| serde_json::from_value::<OutletDescriptor>(v.clone()).ok())
            .unwrap_or_default()
    }

    pub fn outlet_service(&self) -> &str {
        self.json
            .get("outlet")
            .and_then(|v| v.get("service"))
            .and_then(Value::as_str)
            .unwrap_or(DEFAULT_OUTLET_SERVICE)
    }

    pub fn set_outlet(&mut self, outlet: OutletDescriptor) {
        if let Value::Object(map) = &mut self.json {
            map.insert(
                "outlet".into(),
                serde_json::to_value(outlet).expect("OutletDescriptor serializes"),
            );
        }
    }

    /// Stamp a server-provisioned default SSE `outletId` into
    /// `outlet.target.outletId` when `outlet.service == "sse"`.
    pub fn set_sse_outlet_id(&mut self, outlet_id: String) {
        if self.outlet_service() != DEFAULT_OUTLET_SERVICE {
            return;
        }
        let mut outlet = self.outlet();
        outlet
            .target
            .insert("outletId".into(), Value::String(outlet_id));
        self.set_outlet(outlet);
    }

    /// The first field that asserts an actor: `actor`, else the first inline
    /// MCP server opting in with `actor: true`. Only actor-enabled callers may
    /// send either.
    pub fn actor_path(&self) -> Option<String> {
        if self.json.get("actor").is_some() {
            return Some("actor".into());
        }
        let servers = self.json.get("mcp")?.get("servers")?.as_array()?;
        servers
            .iter()
            .position(|entry| entry.get("actor") == Some(&Value::Bool(true)))
            .map(|i| format!("mcp.servers.{i}.actor"))
    }
    /// The W3C trace-context header the push rode in on, when the
    /// producer ferried one: the drain parents the attempt root onto it so
    /// one trace spans intake, generation, and settle.
    pub fn traceparent(&self) -> Option<&str> {
        self.json.get("traceparent").and_then(Value::as_str)
    }

    /// Stamp the intake span's context after validation: the schema strips
    /// unknown keys, so this runs on the normalized envelope.
    pub fn set_traceparent(&mut self, value: String) {
        if let Value::Object(map) = &mut self.json {
            map.insert("traceparent".into(), Value::String(value));
        }
    }

    /// The per-envelope effort ask, when the producer chose one.
    pub fn effort(&self) -> Option<&str> {
        self.json.get("effort").and_then(Value::as_str)
    }

    /// The per-envelope temperature ask, riding verbatim when present.
    pub fn temperature(&self) -> Option<f64> {
        self.json.get("temperature").and_then(Value::as_f64)
    }

    /// Per-push inline compaction override; `None` keeps the daemon default.
    pub fn inline_compact(&self) -> Option<bool> {
        self.json.get("inlineCompact").and_then(Value::as_bool)
    }

    /// The per-envelope output-token ask, when the producer chose one.
    pub fn max_output_tokens(&self) -> Option<u64> {
        self.json.get("maxOutputTokens").and_then(Value::as_u64)
    }

    /// The envelope's redelivery count, defaulting to 0. Attempts are
    /// one-based: the trace attempt index is retries plus one.
    pub fn retries(&self) -> u64 {
        self.json
            .get("retries")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    }

    /// The asked `generation` bounds: whether the envelope carried the field
    /// at all plus each member. The store (T5/T6) owns context; prompts
    /// (T10) own `prompt` serving.
    pub fn generation_bounds(&self) -> AskedBounds {
        match self.json.get("generation") {
            None => AskedBounds::default(),
            Some(bounds) => AskedBounds {
                present: true,
                total_ms: bounds.get("totalMs").and_then(Value::as_u64),
                idle_ms: bounds.get("idleMs").and_then(Value::as_u64),
                max_turn: bounds.get("maxTurn").and_then(Value::as_u64),
                recursion_limit: bounds.get("recursionLimit").and_then(Value::as_u64),
            },
        }
    }
    /// The envelope's `search` selection, when the push carried one.
    pub fn search(&self) -> Option<SearchAsk> {
        let search = self.json.get("search")?;
        let provider = search
            .get("provider")
            .and_then(Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|entry| match entry {
                        Value::String(slug) => Some(SearchEntry::Single(slug.clone())),
                        Value::Array(tier) => {
                            let slugs: Vec<String> = tier
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::to_owned)
                                .collect();
                            if slugs.is_empty() {
                                None
                            } else {
                                Some(SearchEntry::Tier(slugs))
                            }
                        }
                        _ => None,
                    })
                    .collect()
            });
        let content = search.get("content").map(|content| SearchContentAsk {
            summaries: content
                .get("summaries")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            budget_tokens: content.get("budgetTokens").and_then(Value::as_u64),
        });
        let strings = |key: &str| {
            search
                .get(key)
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default()
        };
        Some(SearchAsk {
            provider,
            content,
            since: search
                .get("since")
                .and_then(Value::as_str)
                .map(str::to_owned),
            include_domains: strings("includeDomains"),
            exclude_domains: strings("excludeDomains"),
            snippets: search
                .get("snippets")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            native: search
                .get("native")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default(),
        })
    }

    /// The envelope's `fetch` selection, when the push carried one.
    pub fn fetch(&self) -> Option<FetchAsk> {
        let fetch = self.json.get("fetch")?;
        Some(FetchAsk {
            off: fetch.get("off").and_then(Value::as_bool).unwrap_or(false),
            methods: fetch
                .get("methods")
                .and_then(Value::as_array)
                .map(|methods| {
                    methods
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                }),
            max_hops: fetch.get("maxHops").and_then(Value::as_u64),
            timeout_ms: fetch.get("timeoutMs").and_then(Value::as_u64),
            max_response_bytes: fetch.get("maxResponseBytes").and_then(Value::as_u64),
        })
    }

    /// The inference policy in fallback order: the envelope's own routes, or
    /// the operator default the door folded in at intake.
    pub fn inference_policy(&self) -> InferencePolicy {
        policy_routes(self.json.get("inference").unwrap_or(&Value::Null))
    }

    /// Optional Langfuse system prompt template selector (`systemPromptTemplate`,
    /// falling back to legacy object `prompt` during the expand phase).
    pub fn system_prompt_template(&self) -> Option<PromptSelection> {
        let prompt = self
            .json
            .get("systemPromptTemplate")
            .or_else(|| self.json.get("prompt").filter(|v| v.is_object()))?;
        Some(PromptSelection {
            name: prompt.get("name")?.as_str()?.to_owned(),
            label: prompt
                .get("label")
                .and_then(Value::as_str)
                .map(str::to_owned),
        })
    }

    /// Temporary legacy accessor; delegates to [`Self::system_prompt_template`].
    pub fn prompt_selection(&self) -> Option<PromptSelection> {
        self.system_prompt_template()
    }

    /// The inlet-selected dynamic prompt level, when the producer chose one.
    pub fn dynamic_prompt(&self) -> Option<&str> {
        self.json.get("dynamicPrompt").and_then(Value::as_str)
    }

    /// Caller-authored inline system message, served verbatim as the seventh
    /// system-message level (after dynamic, before identity and summary).
    pub fn system_message(&self) -> Option<&str> {
        self.json.get("systemMessage").and_then(Value::as_str)
    }

    /// The ambient facts the push rode in with, when it carried any.
    pub fn ambient(&self) -> Option<&Value> {
        self.json.get("ambient")
    }

    /// Native attachments carried by the envelope, when present.
    pub fn attachments(&self) -> Option<Vec<EnvelopeAttachment>> {
        self.json
            .get("attachments")
            .and_then(attachments::parse_validated_attachments)
    }

    /// Redaction-safe attachment metadata summaries for logs and Langfuse traces.
    pub fn attachment_summaries(&self) -> Option<Vec<AttachmentSummary>> {
        self.attachments()
            .map(|items| summarize_attachments(&items))
    }

    /// Whether the push asks for working-line plan events: the envelope's
    /// `reportPlan` flag, when it carried one. Absent means the producer
    /// expressed no preference — the operator knob decides.
    pub fn report_plan(&self) -> Option<bool> {
        self.json.get("reportPlan").and_then(Value::as_bool)
    }

    /// OpenRouter routing preferences: the envelope's `openrouter_provider`
    /// object. `order` and `allow_fallbacks` ride typed; every other carried
    /// key rides `extra` verbatim. The envelope schema admits only known
    /// provider keys, so `extra` holds validated prefs, nothing arbitrary.
    pub fn provider_routing(&self) -> ProviderRouting {
        let provider = self.json.get("openrouter_provider");
        ProviderRouting {
            order: provider
                .and_then(|p| p.get("order"))
                .and_then(Value::as_array)
                .map(|order| {
                    order
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default(),
            allow_fallbacks: provider
                .and_then(|p| p.get("allow_fallbacks"))
                .and_then(Value::as_bool),
            extra: provider
                .and_then(Value::as_object)
                .map(|object| {
                    object
                        .iter()
                        .filter(|(key, _)| {
                            key.as_str() != "order" && key.as_str() != "allow_fallbacks"
                        })
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect()
                })
                .unwrap_or_default(),
        }
    }
}

/// One tool name that may source a working-line plan event. The set is
/// closed: the catalog rejects MCP servers that bind the built-in names, so
/// a plan source always names a built-in tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PlanSource {
    #[serde(rename = "register_task")]
    RegisterTask,
    #[serde(rename = "web_search")]
    WebSearch,
    #[serde(rename = "web_fetch")]
    WebFetch,
    #[serde(rename = "report_plan")]
    ReportPlan,
}

impl PlanSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RegisterTask => "register_task",
            Self::WebSearch => "web_search",
            Self::WebFetch => "web_fetch",
            Self::ReportPlan => "report_plan",
        }
    }
}

/// The working-line text bounds: at most 15 words and 1024 UTF-8 bytes.
pub const PLAN_TEXT_MAX_BYTES: usize = 1024;
pub const PLAN_TEXT_MAX_WORDS: usize = 15;

/// The working-lines plan event: the best-effort per-turn status the outlet
/// POSTs to the outcome route while a push generates. Tessera names the push
/// by `agentId` + `interfaceId` (there is no conversation id: context is
/// keyed by agent + interface, ADR-0001); `attemptId` separates retried
/// attempts of one push. The text and source rules mirror the source
/// `PlanEventV1`: at most 15 words and 1024 UTF-8 bytes, one to four unique
/// sources, and `nextIteration` exactly one past `iteration`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanEvent {
    pub v: u8,
    pub event: PlanEventKind,
    pub ephemeral: bool,
    pub agent_id: String,
    pub interface_id: String,
    #[serde(alias = "generationId")]
    pub message_id: String,
    pub attempt_id: String,
    pub iteration: u64,
    pub next_iteration: u64,
    pub emitted_at: String,
    pub text: String,
    pub sources: Vec<PlanSource>,
}

/// The only plan event kind: working-lines. The single-variant enum keeps
/// the wire extensible without admitting anything else today.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlanEventKind {
    WorkingLines,
}

impl PlanEvent {
    /// Per-push generation identifier (temporary accessor during the expand phase).
    pub fn generation_id(&self) -> &str {
        &self.message_id
    }

    /// Builds a plan event, checking the text and source rules. `Err` names
    /// the first violation; the caller skips the POST (best-effort: a bad
    /// line never fails generation).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        agent_id: impl Into<String>,
        interface_id: impl Into<String>,
        message_id: impl Into<String>,
        attempt_id: impl Into<String>,
        iteration: u64,
        emitted_at: impl Into<String>,
        text: String,
        sources: Vec<PlanSource>,
    ) -> Result<Self, String> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Err("text must not be empty".into());
        }
        if trimmed.len() > PLAN_TEXT_MAX_BYTES {
            return Err(format!(
                "text must not exceed {PLAN_TEXT_MAX_BYTES} UTF-8 bytes"
            ));
        }
        if trimmed.split_whitespace().count() > PLAN_TEXT_MAX_WORDS {
            return Err(format!("text must not exceed {PLAN_TEXT_MAX_WORDS} words"));
        }
        if sources.is_empty() || sources.len() > 4 {
            return Err("sources must name one to four tools".into());
        }
        let mut seen = [false; 4];
        for source in &sources {
            let slot = match source {
                PlanSource::RegisterTask => 0,
                PlanSource::WebSearch => 1,
                PlanSource::WebFetch => 2,
                PlanSource::ReportPlan => 3,
            };
            if seen[slot] {
                return Err("sources must be unique".into());
            }
            seen[slot] = true;
        }
        if iteration < 1 {
            return Err("iteration must be positive".into());
        }
        Ok(Self {
            v: 1,
            event: PlanEventKind::WorkingLines,
            ephemeral: true,
            agent_id: agent_id.into(),
            interface_id: interface_id.into(),
            message_id: message_id.into(),
            attempt_id: attempt_id.into(),
            iteration,
            next_iteration: iteration + 1,
            emitted_at: emitted_at.into(),
            text: trimmed.to_owned(),
            sources,
        })
    }
}

/// Validates a parsed request body. `Err` carries the 400 `detail` for the
/// first issue, formatted as `<path>: <message>`.
pub fn validate_envelope(
    wire: &Value,
    default_route: &[InferenceRoute],
) -> Result<Envelope, String> {
    let parsed = if let Some(map) = wire.as_object() {
        let has_gen_id = map.contains_key("generationId");
        let has_msg_id = map.contains_key("messageId");
        let has_str_prompt = map.get("prompt").is_some_and(Value::is_string);
        let has_msg_text = map.contains_key("messageText");
        let has_sys_tmpl = map.contains_key("systemPromptTemplate");
        // Keep the exact static schema for legacy payloads so oracle fixture
        // error details and normalized field order match byte-for-byte.
        if has_gen_id || has_str_prompt || has_sys_tmpl {
            envelope_schema_expanded(
                has_gen_id,
                has_msg_id,
                has_str_prompt,
                has_msg_text,
                map.contains_key("prompt"),
            )
            .run(Some(wire))
        } else {
            ENVELOPE.run(Some(wire))
        }
    } else {
        ENVELOPE.run(Some(wire))
    };
    if let Some(issue) = parsed.issues.first() {
        return Err(issue.detail());
    }
    let Value::Object(mut map) = parsed.value else {
        unreachable!("the envelope schema yields an object")
    };
    let model = map.shift_remove("model");
    if !map.contains_key("inference") {
        let policy = match model {
            Some(model) => vec![InferenceRoute {
                service: RouteService::OpenRouter,
                model: model["slug"].as_str().unwrap_or_default().to_owned(),
                variant: model
                    .get("variant")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                temperature: RouteOverride::Inherit,
                effort: RouteOverride::Inherit,
                max_output_tokens: RouteOverride::Inherit,
            }],
            None => default_route.to_vec(),
        };
        map.insert(
            "inference".into(),
            Value::Array(policy.iter().map(InferenceRoute::to_value).collect()),
        );
    }
    let mut json = Value::Object(map);
    canonical_numbers(&mut json);
    Ok(Envelope { json })
}

/// Parses an inference policy (an operator `INFERENCE_ROUTING` value or a
/// reference default) with the Envelope's own `inference` rules.
pub fn parse_inference_policy(value: &Value) -> Result<InferencePolicy, String> {
    let parsed = INFERENCE.run(Some(value));
    if let Some(issue) = parsed.issues.first() {
        return Err(issue.detail());
    }
    Ok(policy_routes(&parsed.value))
}

fn parse_override<T>(
    route: &Value,
    key: &str,
    parse: impl Fn(&Value) -> Option<T>,
) -> RouteOverride<T> {
    match route.get(key) {
        None => RouteOverride::Inherit,
        Some(Value::Null) => RouteOverride::Omit,
        Some(value) => parse(value).map_or(RouteOverride::Inherit, RouteOverride::Set),
    }
}

fn policy_routes(value: &Value) -> InferencePolicy {
    value
        .as_array()
        .map(|routes| {
            routes
                .iter()
                .map(|route| InferenceRoute {
                    service: match route.get("service").and_then(Value::as_str) {
                        Some("isoquant") => RouteService::Isoquant,
                        _ => RouteService::OpenRouter,
                    },
                    model: route["model"].as_str().unwrap_or_default().to_owned(),
                    variant: route
                        .get("variant")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    temperature: parse_override(route, "temperature", Value::as_f64),
                    effort: parse_override(route, "effort", |v| v.as_str().map(str::to_owned)),
                    max_output_tokens: parse_override(route, "maxOutputTokens", Value::as_u64),
                })
                .collect()
        })
        .unwrap_or_default()
}

/// `https:`, or `http:` to a loopback host (`localhost`, `[::1]`, or
/// `127.x.y.z` with every octet <= 255), parsed as WHATWG URLs.
pub fn https_or_loopback_http(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    match url.scheme() {
        "https" => true,
        "http" => {
            let host = url.host_str().unwrap_or_default();
            if host == "localhost" || host == "[::1]" {
                return true;
            }
            let Some(rest) = host.strip_prefix("127.") else {
                return false;
            };
            let octets: Vec<&str> = rest.split('.').collect();
            octets.len() == 3
                && octets.iter().all(|o| {
                    (1..=3).contains(&o.len())
                        && o.bytes().all(|b| b.is_ascii_digit())
                        && o.parse::<u16>().is_ok_and(|n| n <= 255)
                })
        }
        _ => false,
    }
}

/// zod `z.iso.datetime()`: `YYYY-MM-DDTHH:MM:SS[.fraction]Z`, calendar-valid,
/// no offset, seconds required.
pub fn is_iso_datetime(value: &str) -> bool {
    let b = value.as_bytes();
    let digits = |range: std::ops::Range<usize>| -> Option<u32> {
        let slice = b.get(range)?;
        if !slice.iter().all(u8::is_ascii_digit) {
            return None;
        }
        Some(
            slice
                .iter()
                .fold(0, |acc, d| acc * 10 + u32::from(d - b'0')),
        )
    };
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
    {
        return false;
    }
    let (Some(year), Some(month), Some(day), Some(hour), Some(minute), Some(second)) = (
        digits(0..4),
        digits(5..7),
        digits(8..10),
        digits(11..13),
        digits(14..16),
        digits(17..19),
    ) else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    if day == 0 || day > days || hour > 23 || minute > 59 || second > 59 {
        return false;
    }
    match &b[19..] {
        [b'Z'] => true,
        [b'.', fraction @ .., b'Z'] => {
            !fraction.is_empty() && fraction.iter().all(u8::is_ascii_digit)
        }
        _ => false,
    }
}

/// Parse a W3C trace-context `traceparent`: `version-traceid-spanid-flags`
/// with all-zero trace/span ids and version `ff` refused. Future versions
/// ride their first four fields; trailing fields stay rejected until the
/// spec defines them. The context is remote: it crossed the intake boundary.
pub fn parse_traceparent(value: &str) -> Option<SpanContext> {
    let mut parts = value.split('-');
    let version = parts.next()?;
    let trace_id = parts.next()?;
    let span_id = parts.next()?;
    let flags = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    if version.len() != 2 || version == "ff" || !version.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let trace_id = TraceId::from_hex(trace_id).ok()?;
    let span_id = SpanId::from_hex(span_id).ok()?;
    if trace_id == TraceId::INVALID || span_id == SpanId::INVALID {
        return None;
    }
    let flags = u8::from_str_radix(flags, 16).ok()?;
    Some(SpanContext::new(
        trace_id,
        span_id,
        TraceFlags::new(flags),
        true,
        TraceState::default(),
    ))
}

fn valid_traceparent(value: &str) -> bool {
    parse_traceparent(value).is_some()
}

/// JavaScript `String.prototype.trim` also strips U+FEFF.
fn js_trim(value: &str) -> &str {
    value.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}')
}

fn not_blank(value: &str) -> bool {
    !js_trim(value).is_empty()
}

pub fn dynamic_prompt_name(value: &str) -> bool {
    let mut bytes = value.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_alphanumeric())
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn object_keys(value: Option<&Value>) -> Option<&Map<String, Value>> {
    value.and_then(Value::as_object)
}

fn removed_root_keys(value: Option<&Value>) -> Vec<Issue> {
    let mut issues = Vec::new();
    let Some(map) = object_keys(value) else {
        return issues;
    };
    for (key, message) in REMOVED_ROOT_KEYS {
        if map.contains_key(key) {
            issues.push(Issue::custom(vec![Seg::Key(key.into())], message));
        }
    }
    if map.contains_key("model") && map.contains_key("inference") {
        issues.push(Issue::custom(
            vec![Seg::Key("inference".into())],
            "cannot be combined with legacy model",
        ));
    }
    issues
}

fn removed_model_keys(value: Option<&Value>) -> Vec<Issue> {
    let Some(map) = object_keys(value) else {
        return Vec::new();
    };
    [
        ("providers", "openrouter_provider.order"),
        (
            "quantization",
            "openrouter_provider.quantizations as an array",
        ),
        ("allowFallbacks", "openrouter_provider.allow_fallbacks"),
    ]
    .into_iter()
    .filter(|(field, _)| map.contains_key(*field))
    .map(|(field, replacement)| {
        Issue::custom(
            vec![Seg::Key(field.into())],
            format!("was removed; use top-level {replacement}"),
        )
    })
    .collect()
}

fn removed_max_rounds(value: Option<&Value>) -> Vec<Issue> {
    match object_keys(value) {
        Some(map) if map.contains_key("maxRounds") => vec![Issue::custom(
            vec![Seg::Key("maxRounds".into())],
            "was removed; use generation.maxTurn for the shared advisory turn suggestion",
        )],
        _ => Vec::new(),
    }
}

fn inline_operator_keys(value: Option<&Value>) -> Vec<Issue> {
    let Some(map) = object_keys(value) else {
        return Vec::new();
    };
    ["tokenEnv", "auth"]
        .into_iter()
        .find(|key| map.contains_key(*key))
        .map(|key| {
            vec![Issue::custom(
                vec![Seg::Key(key.into())],
                format!("{key} is an operator-only key on an inline server entry"),
            )]
        })
        .unwrap_or_default()
}

fn legacy_policy_to_routes(value: Value) -> Value {
    let mut routes = vec![value["primary"].clone()];
    if !value["fallback"].is_null() {
        routes.push(value["fallback"].clone());
    }
    Value::Array(routes)
}

fn has_any(map: &Map<String, Value>, keys: &[&str]) -> bool {
    keys.iter().any(|k| map.contains_key(*k))
}

fn ambient_has_fact(map: &Map<String, Value>) -> bool {
    has_any(map, &["timezone", "locale", "location"])
}

fn location_has_member(map: &Map<String, Value>) -> bool {
    has_any(map, &["city", "country", "region", "label"])
}

// Schema builders. Field order is the zod shape order, which decides which
// issue is reported first.

fn s(checks: Vec<StrCheck>) -> Schema {
    Schema::Str(checks)
}

fn non_empty() -> Schema {
    s(vec![StrCheck::Min(1, None)])
}

fn n(checks: Vec<NumCheck>) -> Schema {
    Schema::Num(checks)
}

fn int_min(min: f64) -> Schema {
    n(vec![NumCheck::Int, NumCheck::Min(min)])
}

fn array(item: Schema, checks: Vec<SizeCheck>) -> Schema {
    Schema::Array(Box::new(item), checks)
}

fn req(key: &'static str, schema: Schema) -> (&'static str, Presence, Schema) {
    (key, Presence::Required, schema)
}

fn opt(key: &'static str, schema: Schema) -> (&'static str, Presence, Schema) {
    (key, Presence::Optional, schema)
}

fn strict(shape: Vec<(&'static str, Presence, Schema)>) -> Schema {
    Schema::Object(shape, Keys::Strict, None)
}

fn pre(check: schema::Preprocess, inner: Schema) -> Schema {
    Schema::Pre(check, Box::new(inner))
}

fn route_settings_fields() -> Vec<(&'static str, Presence, Schema)> {
    vec![
        opt(
            "temperature",
            Schema::Union(vec![
                Schema::Null,
                n(vec![NumCheck::Min(0.0), NumCheck::Max(2.0)]),
            ]),
        ),
        opt(
            "effort",
            Schema::Union(vec![Schema::Null, Schema::Enum(EFFORT_VOCABULARY)]),
        ),
        opt(
            "maxOutputTokens",
            Schema::Union(vec![
                Schema::Null,
                n(vec![
                    NumCheck::Int,
                    NumCheck::Min(1.0),
                    NumCheck::Max(9_007_199_254_740_991.0),
                ]),
            ]),
        ),
    ]
}

fn openrouter_route() -> Schema {
    let mut fields = vec![
        req("service", Schema::Literal(json!("openrouter"))),
        req(
            "model",
            s(vec![StrCheck::Custom(
                not_blank,
                "model must not be empty".into(),
            )]),
        ),
        opt("variant", Schema::Enum(MODEL_VARIANTS)),
    ];
    fields.extend(route_settings_fields());
    strict(fields)
}

fn isoquant_model(value: &Map<String, Value>) -> bool {
    value
        .get("model")
        .and_then(Value::as_str)
        .is_none_or(|model| {
            !MODEL_VARIANTS
                .iter()
                .any(|variant| model.trim().ends_with(&format!(":{variant}")))
        })
}

/// Isoquant takes the bare model: OpenRouter's `:nitro` /`:floor` suffixes
/// are rejected here, like the source `isoquantRoute` refine.
fn isoquant_route() -> Schema {
    let mut fields = vec![
        req("service", Schema::Literal(json!("isoquant"))),
        req(
            "model",
            s(vec![StrCheck::Custom(
                not_blank,
                "model must not be empty".into(),
            )]),
        ),
    ];
    fields.extend(route_settings_fields());
    Schema::Object(
        fields,
        Keys::Strict,
        Some((
            isoquant_model,
            "Isoquant does not accept OpenRouter variants",
        )),
    )
}

fn inference_policy() -> Schema {
    let route = || {
        Schema::Discriminated(
            "service",
            vec![
                ("openrouter", openrouter_route()),
                ("isoquant", isoquant_route()),
            ],
        )
    };
    let ordered = Schema::Tuple(vec![route()], Some(Box::new(route())));
    // The two legacy object shapes, like the source: an OpenRouter primary
    // takes no fallback, while an Isoquant primary takes an optional
    // OpenRouter one.
    let legacy_openrouter = Schema::Map(
        Box::new(strict(vec![
            req("primary", openrouter_route()),
            req("fallback", Schema::Null),
        ])),
        legacy_policy_to_routes,
    );
    let legacy_isoquant = Schema::Map(
        Box::new(strict(vec![
            req("primary", isoquant_route()),
            req(
                "fallback",
                Schema::Union(vec![Schema::Null, openrouter_route()]),
            ),
        ])),
        legacy_policy_to_routes,
    );
    let legacy = Schema::Union(vec![legacy_openrouter, legacy_isoquant]);
    Schema::Union(vec![ordered, legacy])
}

fn openrouter_provider() -> Schema {
    let ids = || array(non_empty(), vec![]);
    let nonnegative = || n(vec![NumCheck::Min(0.0)]);
    let sort_by = || Schema::Enum(&["price", "throughput", "latency"]);
    let performance = || {
        Schema::Union(vec![
            nonnegative(),
            strict(vec![
                opt("p50", nonnegative()),
                opt("p75", nonnegative()),
                opt("p90", nonnegative()),
                opt("p99", nonnegative()),
            ]),
        ])
    };
    strict(vec![
        opt("order", ids()),
        opt("only", ids()),
        opt("ignore", ids()),
        opt("quantizations", ids()),
        opt("allow_fallbacks", Schema::Bool),
        opt("require_parameters", Schema::Bool),
        opt("zdr", Schema::Bool),
        opt("enforce_distillable_text", Schema::Bool),
        opt("data_collection", Schema::Enum(&["allow", "deny"])),
        opt(
            "sort",
            Schema::Union(vec![
                sort_by(),
                strict(vec![
                    req("by", sort_by()),
                    opt("partition", Schema::Enum(&["model", "none"])),
                ]),
            ]),
        ),
        opt("preferred_min_throughput", performance()),
        opt("preferred_max_latency", performance()),
        opt(
            "max_price",
            strict(vec![
                opt("prompt", nonnegative()),
                opt("completion", nonnegative()),
                opt("request", nonnegative()),
                opt("image", nonnegative()),
            ]),
        ),
    ])
}

fn search() -> Schema {
    let entry = Schema::Union(vec![
        non_empty(),
        array(non_empty(), vec![SizeCheck::Min(1)]),
    ]);
    pre(
        removed_max_rounds,
        strict(vec![
            opt("provider", array(entry, vec![SizeCheck::Min(1)])),
            opt(
                "content",
                strict(vec![
                    opt("summaries", Schema::Bool),
                    opt("budgetTokens", int_min(1.0)),
                ]),
            ),
            opt("since", s(vec![])),
            opt("includeDomains", array(non_empty(), vec![])),
            opt("excludeDomains", array(non_empty(), vec![])),
            opt("snippets", Schema::Bool),
            opt(
                "native",
                Schema::Record(
                    Box::new(non_empty()),
                    Box::new(Schema::Object(vec![], Keys::Loose, None)),
                ),
            ),
        ]),
    )
}

fn fetch() -> Schema {
    pre(
        removed_max_rounds,
        strict(vec![
            opt("off", Schema::Bool),
            opt("methods", array(non_empty(), vec![SizeCheck::Min(1)])),
            opt("maxHops", int_min(0.0)),
            opt("timeoutMs", int_min(100.0)),
            opt("maxResponseBytes", int_min(1024.0)),
        ]),
    )
}

fn generation_bounds() -> Schema {
    pre(
        removed_max_rounds,
        strict(vec![
            opt("totalMs", int_min(1000.0)),
            opt("idleMs", int_min(1000.0)),
            opt("maxTurn", int_min(1.0)),
            opt("recursionLimit", int_min(1.0)),
        ]),
    )
}

fn mcp() -> Schema {
    let inline = strict(vec![
        req("url", non_empty()),
        opt("protocolVersion", Schema::Enum(MCP_PROTOCOL_VERSIONS)),
        opt(
            "headers",
            Schema::Record(Box::new(non_empty()), Box::new(non_empty())),
        ),
        opt("actor", Schema::Literal(Value::Bool(true))),
    ]);
    let entry = pre(
        inline_operator_keys,
        Schema::Union(vec![non_empty(), inline]),
    );
    pre(
        removed_max_rounds,
        strict(vec![
            opt(
                "servers",
                array(
                    entry,
                    vec![SizeCheck::Min(1), SizeCheck::Max(MCP_SERVERS_CAP)],
                ),
            ),
            opt("tools", array(non_empty(), vec![SizeCheck::Min(1)])),
        ]),
    )
}

fn ambient() -> Schema {
    let location = Schema::Object(
        vec![
            opt("city", non_empty()),
            opt("country", non_empty()),
            opt("region", non_empty()),
            opt("label", non_empty()),
        ],
        Keys::Strict,
        Some((
            location_has_member,
            "must carry at least one member (city, country, region, or label)",
        )),
    );
    Schema::Object(
        vec![
            opt("timezone", non_empty()),
            opt("locale", non_empty()),
            opt("location", location),
        ],
        Keys::Strict,
        Some((
            ambient_has_fact,
            "must carry at least one fact (timezone, locale, or location)",
        )),
    )
}

fn envelope_schema() -> Schema {
    envelope_schema_expanded(false, true, false, true, true)
}

fn envelope_schema_expanded(
    has_gen_id: bool,
    has_msg_id: bool,
    has_str_prompt: bool,
    has_msg_text: bool,
    has_any_prompt_field: bool,
) -> Schema {
    let triage = Schema::Object(
        vec![
            req("confidence", n(vec![])),
            req("gate", n(vec![])),
            req("questions", array(Schema::Unknown, vec![])),
        ],
        Keys::Strip,
        None,
    );
    let outlet = strict(vec![
        req(
            "service",
            s(vec![StrCheck::Custom(
                is_valid_service_slug,
                "must match ^[a-z0-9][a-z0-9_-]{0,63}$".into(),
            )]),
        ),
        (
            "target",
            Presence::Default(json!({})),
            Schema::Object(vec![], Keys::Loose, None),
        ),
    ]);
    let model = pre(
        removed_model_keys,
        strict(vec![
            req(
                "slug",
                s(vec![
                    StrCheck::Min(1, None),
                    StrCheck::Custom(not_blank, "slug must not be empty".into()),
                ]),
            ),
            opt("variant", Schema::Enum(MODEL_VARIANTS)),
        ]),
    );
    let prompt_template = || strict(vec![req("name", non_empty()), opt("label", non_empty())]);
    let dynamic_prompt = s(vec![
        StrCheck::Min(1, Some("must be a non-empty prompt name")),
        StrCheck::Max(128, Some("must be at most 128 characters")),
        StrCheck::Custom(
            dynamic_prompt_name,
            "must start alphanumeric and carry only alphanumerics, dots, underscores, and hyphens"
                .into(),
        ),
    ]);
    let actor = strict(vec![req(
        "assertion",
        s(vec![StrCheck::Custom(
            |a| a.len() <= ACTOR_ASSERTION_CAP,
            format!("assertion must be at most {ACTOR_ASSERTION_CAP} bytes"),
        )]),
    )]);
    let mut shape = vec![
        req("v", Schema::Literal(json!(1))),
        req(
            "agentId",
            s(vec![
                StrCheck::Min(1, None),
                StrCheck::Max(AGENT_ID_MAX, None),
            ]),
        ),
        opt("agentName", non_empty()),
        req("interfaceId", non_empty()),
    ];
    if has_str_prompt {
        if has_msg_text {
            shape.push(opt("messageText", s(vec![])));
        }
        shape.push(req("prompt", s(vec![])));
    } else {
        shape.push(req("messageText", s(vec![])));
    }
    if has_gen_id {
        if has_msg_id {
            shape.push(opt("messageId", non_empty()));
        }
        shape.push(req("generationId", non_empty()));
    } else {
        shape.push(req("messageId", non_empty()));
    }
    shape.extend([
        req("triage", triage),
        ("retries", Presence::Default(json!(0)), int_min(0.0)),
        req(
            "queuedAt",
            s(vec![StrCheck::Custom(
                is_iso_datetime,
                "Invalid ISO datetime".into(),
            )]),
        ),
        opt("reportPlan", Schema::Bool),
        opt("model", model),
        opt("inference", inference_policy()),
        opt("openrouter_provider", openrouter_provider()),
        opt("search", search()),
        opt("fetch", fetch()),
    ]);
    if !has_str_prompt && has_any_prompt_field {
        shape.push(opt("prompt", prompt_template()));
    }
    shape.push(opt("systemPromptTemplate", prompt_template()));
    shape.extend([
        opt("dynamicPrompt", dynamic_prompt),
        opt(
            "systemMessage",
            s(vec![StrCheck::Custom(
                not_blank,
                "must not be empty or whitespace-only".into(),
            )]),
        ),
        opt("generation", generation_bounds()),
        opt("mcp", mcp()),
        opt("actor", actor),
        opt("effort", Schema::Enum(EFFORT_VOCABULARY)),
        opt(
            "traceparent",
            s(vec![StrCheck::Custom(
                valid_traceparent,
                "traceparent must be a W3C trace-context header (00-traceid-spanid-flags)".into(),
            )]),
        ),
        opt(
            "temperature",
            n(vec![NumCheck::Min(0.0), NumCheck::Max(2.0)]),
        ),
        opt(
            "maxOutputTokens",
            n(vec![
                NumCheck::Int,
                NumCheck::Min(1.0),
                NumCheck::Max(9_007_199_254_740_991.0),
            ]),
        ),
        opt("ambient", ambient()),
        opt(
            "attachments",
            pre(attachments::validate_attachments_pre, Schema::Unknown),
        ),
        opt("inlineCompact", Schema::Bool),
        (
            "outlet",
            Presence::Default(json!({
                "service": DEFAULT_OUTLET_SERVICE,
                "target": {},
            })),
            outlet,
        ),
        (
            "sessionId",
            Presence::Default(json!(DEFAULT_SESSION_ID)),
            s(vec![
                StrCheck::Min(1, None),
                StrCheck::Max(SESSION_ID_MAX, None),
                StrCheck::Custom(
                    not_blank,
                    "sessionId must not be empty or whitespace-only".into(),
                ),
            ]),
        ),
    ]);
    pre(removed_root_keys, Schema::Object(shape, Keys::Strip, None))
}

static ENVELOPE: LazyLock<Schema> = LazyLock::new(envelope_schema);
static INFERENCE: LazyLock<Schema> = LazyLock::new(inference_policy);
