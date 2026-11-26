//! Operator configuration. Every knob is a clap flag with an env twin, so the
//! precedence is flag > env > default; `RunConfig::from_args` then applies the
//! boot validations clap cannot express and reports the env name that failed.

use std::fmt;
use std::time::Duration;

use serde_json::Value;

use crate::envelope::{
    InferencePolicy, InferenceRoute, https_or_loopback_http, parse_inference_policy,
};
use crate::keys::DEFAULT_KEY_PREFIX;
use crate::outlet::{CALLBACK_ATTEMPTS_MAX, OutletConfig};
use crate::steering::SteeringKnobs;
use crate::task::task_entry_ttl_floor;

/// Db 24 on the shared dev server; dbs 0..=23 belong to other projects.
pub const DEV_REDIS_URI: &str = "redis://:password@localhost:6382/24";
pub const DEFAULT_OPENROUTER_MODEL: &str = "deepseek/deepseek-v4.1-flash-1017";
pub const DEFAULT_INTAKE_PORT: u16 = 8090;
/// The SQS visibility timeout plus the reclaim margin; a stale budget at or
/// under it would expire envelopes that are still being worked.
pub const STALE_ENVELOPE_FLOOR_MS: u64 = 35_000;
/// Slack between the heartbeat hold's stop and a redelivery's reclaim.
pub const RECLAIM_SAFETY_MARGIN_MS: u64 = 5_000;
pub const CALLBACK_SECRET_MIN: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("missing required configuration: {0}")]
    Missing(String),
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

fn invalid(message: impl Into<String>) -> ConfigError {
    ConfigError::Invalid(message.into())
}

#[derive(Debug, Clone, clap::Args)]
pub struct RunArgs {
    /// Intake keys: a JSON array of `{name, key, actor?}`.
    #[arg(long = "keys-json", env = "INTAKE_KEYS_JSON", hide_env_values = true)]
    pub keys_json: Option<String>,
    /// Intake listen port; 0 asks the kernel for one.
    #[arg(long, env = "INTAKE_PORT", default_value_t = DEFAULT_INTAKE_PORT)]
    pub port: u16,
    /// Request bodies above this size are logged at WARN and still processed.
    #[arg(long, env = "INTAKE_BODY_WARN_BYTES", default_value_t = 1_048_576)]
    pub body_warn_bytes: usize,
    /// How long a committed messageId absorbs retries.
    #[arg(long, env = "INTAKE_SEEN_TTL_SECONDS", default_value_t = 3600)]
    pub seen_ttl_seconds: u64,
    /// Queue depth at which intake answers 503; derived from the drain tier when unset.
    #[arg(long, env = "INTAKE_MAX_BACKLOG")]
    pub max_backlog: Option<u64>,
    #[arg(long, env = "WORKER_CONCURRENCY", default_value_t = 4)]
    pub worker_concurrency: u64,
    #[arg(long, env = "STALE_ENVELOPE_MS", default_value_t = 120_000)]
    pub stale_envelope_ms: u64,
    #[arg(long, env = "SQS_QUEUE_URL")]
    pub sqs_queue_url: Option<String>,
    /// Bucket for envelopes over the SQS inline bound; unset disables the claim-check.
    #[arg(long, env = "SQS_CLAIM_BUCKET")]
    pub sqs_claim_bucket: Option<String>,
    /// Endpoint override for SQS and S3 (LocalStack).
    #[arg(long, env = "SQS_ENDPOINT_URL")]
    pub sqs_endpoint_url: Option<String>,
    #[arg(long, env = "REDIS_URI", default_value = DEV_REDIS_URI, hide_env_values = true)]
    pub redis_uri: String,
    #[arg(long, env = "REDIS_KEY_PREFIX", default_value = DEFAULT_KEY_PREFIX)]
    pub redis_key_prefix: String,
    #[arg(long, env = "OPENROUTER_API_KEY", hide_env_values = true)]
    pub openrouter_api_key: Option<String>,
    /// Endpoint override for the OpenRouter-compatible chat API (tests and
    /// mirrors); defaults to OpenRouter's public endpoint.
    #[arg(long, env = "OPENROUTER_BASE_URL")]
    pub openrouter_base_url: Option<String>,
    /// The default route when neither the envelope nor INFERENCE_ROUTING names one.
    #[arg(long, env = "OPENROUTER_MODEL", default_value = DEFAULT_OPENROUTER_MODEL)]
    pub openrouter_model: String,
    /// The operator default inference policy, as an Envelope `inference` JSON array.
    #[arg(long, env = "INFERENCE_ROUTING")]
    pub inference_routing: Option<String>,
    /// Reasoning effort when the envelope omits `effort` (default high).
    #[arg(long, env = "GENERATION_EFFORT_DEFAULT", default_value = "high")]
    pub generation_effort_default: crate::generation::Effort,
    /// Ceiling on an explicit `effort` ask; stronger asks clamp to it (default max).
    #[arg(long, env = "GENERATION_EFFORT_MAX", default_value = "max")]
    pub generation_effort_max: crate::generation::Effort,
    /// Output-token default and ceiling per model call (default 3500).
    #[arg(long, env = "GENERATION_MAX_OUTPUT_TOKENS", default_value_t = 3500)]
    pub generation_max_output_tokens: u64,
    /// Sampling temperature when the envelope omits it (default 0.9).
    #[arg(long, env = "GENERATION_TEMPERATURE", default_value_t = 0.9)]
    pub generation_temperature: f64,
    /// Absolute backstop over one generation attempt; boot keeps it under
    /// the total ceiling.
    #[arg(long, env = "GENERATION_TIMEOUT_MS", default_value_t = 60_000)]
    pub generation_timeout_ms: u64,
    /// Abort a stalled stream after this silence; envelope `idleMs` can only
    /// tighten it.
    #[arg(long, env = "GENERATION_IDLE_TIMEOUT_MS", default_value_t = 35_000)]
    pub generation_idle_timeout_ms: u64,
    /// Ceiling on an explicit `generation.recursionLimit` ask; over-asks
    /// clamp to it with a WARN (default 17, floor 17).
    #[arg(long, env = "GENERATION_RECURSION_LIMIT", default_value_t = 17)]
    pub generation_recursion_limit: u64,
    /// Per-tool execution timeout for search providers (ms, >=100). A wedged
    /// provider becomes an error observation at this bound.
    #[arg(long, env = "SEARCH_TOOL_TIMEOUT_MS", default_value_t = 15_000)]
    pub search_tool_timeout_ms: u64,
    /// Result count sent to the model; caps a merge tier's fused list and
    /// each flat provider query (>=1).
    #[arg(long, env = "SEARCH_TOP_RESULT_COUNT", default_value_t = 5)]
    pub search_top_result_count: u64,
    /// Comma-separated search provider slugs a push's preference may use
    /// (unset = the implemented set, in order).
    #[arg(long, env = "SEARCH_PROVIDER_ALLOWLIST")]
    pub search_provider_allowlist: Option<String>,
    /// Content ask gate: on admits page bodies riding search results (off
    /// by default; off drops every content ask with one WARN).
    #[arg(long, env = "SEARCH_CONTENT_GATE", default_value = "off")]
    pub search_content_gate: String,
    /// Content token ceiling: a push's budgetTokens composes with this by
    /// minimum (tokens, >=1 when set; unset = unbounded).
    #[arg(long, env = "SEARCH_CONTENT_TOKEN_CEILING")]
    pub search_content_token_ceiling: Option<u64>,
    /// Brave Search subscription token (unset degrades to an error
    /// observation, never a failed generation).
    #[arg(long, env = "BRAVE_API_KEY", hide_env_values = true)]
    pub brave_api_key: Option<String>,
    /// Brave Search API base URL.
    #[arg(long, env = "BRAVE_BASE_URL")]
    pub brave_base_url: Option<String>,
    /// Exa API key (unset degrades to an error observation).
    #[arg(long, env = "EXA_API_KEY", hide_env_values = true)]
    pub exa_api_key: Option<String>,
    /// Exa search API base URL.
    #[arg(long, env = "EXA_BASE_URL")]
    pub exa_base_url: Option<String>,
    /// Firecrawl API key (unset degrades to an error observation).
    #[arg(long, env = "FIRECRAWL_API_KEY", hide_env_values = true)]
    pub firecrawl_api_key: Option<String>,
    /// Firecrawl search API base URL (the search rides /v2).
    #[arg(long, env = "FIRECRAWL_BASE_URL")]
    pub firecrawl_base_url: Option<String>,
    /// Octen API key (unset degrades to an error observation).
    #[arg(long, env = "OCTEN_API_KEY", hide_env_values = true)]
    pub octen_api_key: Option<String>,
    /// Octen search API base URL.
    #[arg(long, env = "OCTEN_BASE_URL")]
    pub octen_base_url: Option<String>,
    /// Comma-separated authorized HTTP verbs over the always-bound GET/HEAD
    /// floor (default POST,PUT,DELETE).
    #[arg(long, env = "FETCH_METHODS")]
    pub fetch_methods: Option<String>,
    /// Bind fetch by default independently of MCP (on by default); off
    /// suppresses implicit fetch while an explicit fetch field still binds.
    #[arg(long, env = "FETCH_BUNDLE_ENABLED", default_value = "on")]
    pub fetch_bundle_enabled: String,
    /// Redirect-hop hard cap; every hop re-resolves and re-validates (>=0).
    #[arg(long, env = "FETCH_MAX_HOPS", default_value_t = 8)]
    pub fetch_max_hops: u64,
    /// Per-request whole-chain HTTP timeout hard cap; must sit strictly
    /// under the search tool timeout (ms, >=100).
    #[arg(long, env = "FETCH_TIMEOUT_MS", default_value_t = 8_000)]
    pub fetch_timeout_ms: u64,
    /// Per-request response byte-cap hard cap (bytes, >=1024).
    #[arg(long, env = "FETCH_MAX_RESPONSE_BYTES", default_value_t = 5_242_880)]
    pub fetch_max_response_bytes: u64,
    /// Comma-separated hostnames the engine denies before the chain runs.
    #[arg(long, env = "FETCH_DOMAIN_BLOCKLIST")]
    pub fetch_domain_blocklist: Option<String>,
    /// Comma-separated hostnames allowlist mode permits (inert while the
    /// mode is off).
    #[arg(long, env = "FETCH_DOMAIN_ALLOWLIST")]
    pub fetch_domain_allowlist: Option<String>,
    /// Allowlist mode: on = only the allowlist's domains are fetchable.
    #[arg(long, env = "FETCH_DOMAIN_ALLOWLIST_MODE", default_value = "off")]
    pub fetch_domain_allowlist_mode: String,
    /// Skip the SSRF checks for hosts the allowlist already bounds (inert
    /// while allowlist mode is off).
    #[arg(
        long,
        env = "FETCH_SKIP_SSRF_CHECK_FOR_ALLOWED_HOSTS",
        default_value = "off"
    )]
    pub fetch_skip_ssrf_check_for_allowed_hosts: String,
    /// The signer seam, reserved: only `none` boots; any other value refuses.
    #[arg(long, env = "FETCH_SIGNER", default_value = "none")]
    pub fetch_signer: String,
    /// The reserved signer's key reference: accepted and inert.
    #[arg(long, env = "FETCH_SIGNER_KEY_REF", hide_env_values = true)]
    pub fetch_signer_key_ref: Option<String>,
    /// The configured Outlet: where outcomes go when an envelope has no replyTo.
    #[arg(long, env = "CALLBACK_URL")]
    pub callback_url: Option<String>,
    /// Keys the outcome Digest proof on the configured Outlet; at least 16 characters.
    #[arg(long, env = "CALLBACK_SECRET", hide_env_values = true)]
    pub callback_secret: Option<String>,
    /// Outlet attempts per outcome (1..=10).
    #[arg(long, env = "CALLBACK_ATTEMPTS", default_value_t = 3)]
    pub callback_attempts: u32,
    /// Per-attempt outlet timeout.
    #[arg(long, env = "CALLBACK_TIMEOUT_MS", default_value_t = 5_000)]
    pub callback_timeout_ms: u64,
    /// Outlet backoff base; attempt n waits base × 2^(n-1) before the next.
    #[arg(long, env = "RETRY_BACKOFF_BASE_MS", default_value_t = 1_000)]
    pub retry_backoff_base_ms: u64,
    /// Best-effort working-line plan POSTs to the outcome route; `off`
    /// overrides every envelope `reportPlan` ask (default `on`; deploy
    /// compatible receivers first).
    #[arg(long, env = "REPORT_PLAN_ENABLED", default_value = "on")]
    pub report_plan_enabled: String,
    /// The Settled-mark TTL: how long steering answers 409 after a settle.
    #[arg(long, env = "STEERING_SETTLED_TTL_SECONDS", default_value_t = 300)]
    pub steering_settled_ttl_seconds: u64,
    /// How long one accepted steer lives on its push's set; every accepted
    /// append refreshes the window.
    #[arg(long, env = "STEERING_TTL_SECONDS", default_value_t = 900)]
    pub steering_ttl_seconds: u64,
    /// The UTF-8 byte bound on one steering text.
    #[arg(long, env = "STEERING_MAX_TEXT_BYTES", default_value_t = 8192)]
    pub steering_max_text_bytes: usize,
    /// The hard ceiling on one generation; it also bounds the heartbeat hold.
    #[arg(long, env = "GENERATION_TOTAL_CEILING_MS", default_value_t = 115_000)]
    pub generation_total_ceiling_ms: u64,
    /// Idle TTL for server-owned Agent context: every delivered append
    /// refreshes it.
    #[arg(long, env = "CONTEXT_IDLE_TTL_SECONDS", default_value_t = 2_592_000)]
    pub context_idle_ttl_seconds: u64,
    /// Redis task admission threshold: only estimates above this register.
    #[arg(long, env = "TASK_REGISTER_MIN_TURNS", default_value_t = 3)]
    pub task_register_min_turns: u64,
    /// Ceiling for model-authored task descriptions, in UTF-8 bytes.
    #[arg(long, env = "TASK_DESCRIPTION_MAX_BYTES", default_value_t = 512)]
    pub task_description_max_bytes: usize,
    /// The task entry's static TTL backstop; floor-clamped at boot to the
    /// generation ceiling plus the settle margin when unset or lower.
    #[arg(long, env = "TASK_ENTRY_TTL_SECONDS")]
    pub task_entry_ttl_seconds: Option<u64>,
    /// Maximum live tasks returned by the intake task list, newest first.
    #[arg(long, env = "TASK_LIST_MAX", default_value_t = 10)]
    pub task_list_max: usize,
    /// How long shutdown waits for in-flight attempts to settle; defaults to
    /// (and may not be below) the heartbeat hold's stop bound.
    #[arg(long, env = "SHUTDOWN_GRACE_MS")]
    pub shutdown_grace_ms: Option<u64>,
    /// Langfuse public key: tracing and prompt serving stay off while the
    /// key pair is absent.
    #[arg(long, env = "LANGFUSE_PUBLIC_KEY", hide_env_values = true)]
    pub langfuse_public_key: Option<String>,
    /// Langfuse secret key: must be set together with the public key.
    #[arg(long, env = "LANGFUSE_SECRET_KEY", hide_env_values = true)]
    pub langfuse_secret_key: Option<String>,
    /// Langfuse instance traces export to and prompts serve from.
    #[arg(long, env = "LANGFUSE_BASE_URL")]
    pub langfuse_base_url: Option<String>,
    /// Environment label attached to exported traces.
    #[arg(long, env = "LANGFUSE_ENVIRONMENT")]
    pub langfuse_environment: Option<String>,
    /// Ambient-facts mask over the whole export: `on` (the default) redacts
    /// trace inputs and ambient blocks to `[masked]`; `off` exports values
    /// verbatim as the operator's explicit choice.
    #[arg(long, env = "LANGFUSE_MASK_AMBIENT", default_value = "on")]
    pub langfuse_mask_ambient: String,
    /// The Langfuse prompt serving the core body; the envelope selection
    /// overrides it per push.
    #[arg(long, env = "LANGFUSE_PROMPT_NAME")]
    pub langfuse_prompt_name: Option<String>,
    /// The Langfuse prompt serving the identity body.
    #[arg(long, env = "LANGFUSE_IDENTITY_PROMPT_NAME")]
    pub langfuse_identity_prompt_name: Option<String>,
    /// The Langfuse prompt serving the persona body; an empty served body
    /// omits the message.
    #[arg(long, env = "LANGFUSE_PERSONA_PROMPT_NAME")]
    pub langfuse_persona_prompt_name: Option<String>,
    /// The Langfuse label every resolution asks for; an envelope selection
    /// label overrides it for the core hop.
    #[arg(long, env = "LANGFUSE_PROMPT_LABEL")]
    pub langfuse_prompt_label: Option<String>,
    /// Hard budget for one Langfuse prompt fetch: boot and cold resolutions
    /// race it, and expiry serves the bundled template — never a boot
    /// refusal, never a stalled reply.
    #[arg(long, env = "PROMPT_FETCH_BUDGET_MS", default_value_t = 5_000)]
    pub prompt_fetch_budget_ms: u64,
    /// The MCP server registry: a strict JSON array of entries
    /// `{id, url, protocolVersion?, headers? | tokenEnv? | auth?, actor?, tools?}`.
    /// Malformed shapes fail boot; stdio shapes name the out-of-scope ruling.
    /// Unset means the empty registry.
    #[arg(long = "mcp-servers-json", env = "MCP_SERVERS_JSON")]
    pub mcp_servers_json: Option<String>,
    /// The envelope-servers kill-switch: `off` closes the per-push inline MCP
    /// extension surface without unregistering anything (default `on`).
    #[arg(long, env = "MCP_ENVELOPE_SERVERS", default_value = "on")]
    pub mcp_envelope_servers: String,
    /// Fixed lifetime of every server's catalog entry, in ms (>= 1000;
    /// unset applies the 21.6M default). Schema freshness under operator
    /// control; server hints never apply.
    #[arg(long, env = "MCP_TOOL_CACHE_TTL_MS")]
    pub mcp_tool_cache_ttl_ms: Option<u64>,
    /// Per-MCP-call bound in ms (>= 100); a wedged call becomes an Error
    /// observation at this bound.
    #[arg(long, env = "MCP_TOOL_TIMEOUT_MS", default_value_t = 30_000)]
    pub mcp_tool_timeout_ms: u64,
    /// Per-call result byte cap (>= 1024); over it an Error observation
    /// names the cap, never a truncation.
    #[arg(long, env = "MCP_TOOL_RESULT_MAX_BYTES", default_value_t = 262_144)]
    pub mcp_tool_result_max_bytes: usize,
    /// Per-tool-definition byte cap (>= 1024); over-cap definitions filter
    /// at registration with a WARN, never reaching the model.
    #[arg(long, env = "MCP_TOOL_DEFINITION_MAX_BYTES", default_value_t = 16_384)]
    pub mcp_tool_definition_max_bytes: usize,
    /// Per-server tool-count cap (>= 1); first-N in tools/list order bind,
    /// the WARN names the trim.
    #[arg(long, env = "MCP_TOOLS_MAX_PER_SERVER", default_value_t = 32)]
    pub mcp_tools_max_per_server: usize,
    /// Per-push bound-tool-count cap across every bound server (>= 1).
    #[arg(long, env = "MCP_TOOLS_MAX_BOUND", default_value_t = 64)]
    pub mcp_tools_max_bound: usize,
    /// Comma-separated hostnames trusted without SSRF address checks.
    #[arg(long, env = "MCP_DOMAIN_ALLOWLIST")]
    pub mcp_domain_allowlist: Option<String>,
    /// `on` admits only allowlisted hosts on MCP connections (default `off`).
    #[arg(long, env = "MCP_DOMAIN_ALLOWLIST_ONLY_MODE", default_value = "off")]
    pub mcp_domain_allowlist_only_mode: String,
    /// `on` trusts an actor-enabled server's exact host without the SSRF
    /// address check; ignored in allowlist-only mode (default `on`).
    #[arg(long, env = "MCP_SKIP_SSRF_CHECK_FOR_ACTOR", default_value = "on")]
    pub mcp_skip_ssrf_check_for_actor: String,
    /// Default cap on tool-loop turns per generation attempt (>= 1).
    #[arg(long, env = "TOOL_MAX_TURNS_DEFAULT", default_value_t = 6)]
    pub tool_max_turns_default: u64,
}

#[derive(Clone, PartialEq, Eq)]
pub struct IntakeKey {
    pub name: String,
    pub key: String,
    /// May send `actor` and inline MCP servers with `actor: true`.
    pub actor: bool,
}

impl fmt::Debug for IntakeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IntakeKey")
            .field("name", &self.name)
            .field("key", &"<redacted>")
            .field("actor", &self.actor)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct IntakeConfig {
    pub port: u16,
    pub keys: Vec<IntakeKey>,
    pub body_warn_bytes: usize,
    pub seen_ttl_seconds: u64,
    pub max_backlog: u64,
}

#[derive(Clone)]
pub struct InferenceConfig {
    pub openrouter_api_key: Option<String>,
    /// Endpoint override for the OpenRouter-compatible chat API.
    pub openrouter_base_url: Option<String>,
    pub default_route: InferencePolicy,
    pub effort_default: crate::generation::Effort,
    pub effort_max: crate::generation::Effort,
    pub max_output_tokens: u64,
    pub temperature: f64,
    pub timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub recursion_limit: u64,
}

impl InferenceConfig {
    /// The per-envelope resolution ceilings for the generation responder.
    pub fn generation_config(&self, total_ceiling_ms: u64) -> crate::generation::GenerationConfig {
        crate::generation::GenerationConfig {
            effort_default: self.effort_default,
            effort_max: self.effort_max,
            max_output_tokens: self.max_output_tokens,
            temperature: self.temperature,
            timeout_ms: self.timeout_ms,
            idle_timeout_ms: self.idle_timeout_ms,
            recursion_limit: self.recursion_limit,
            total_ceiling_ms,
            has_openrouter_key: self
                .openrouter_api_key
                .as_deref()
                .is_some_and(|key| !key.trim().is_empty()),
        }
    }
}

impl fmt::Debug for InferenceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InferenceConfig")
            .field(
                "openrouter_api_key",
                &self.openrouter_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("openrouter_base_url", &self.openrouter_base_url)
            .field("default_route", &self.default_route)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct RedisConfig {
    pub uri: String,
    pub key_prefix: String,
}

#[derive(Clone, Debug)]
pub struct SqsConfig {
    pub queue_url: String,
    pub claim_bucket: Option<String>,
    pub endpoint_url: Option<String>,
}

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub concurrency: u64,
    pub stale_envelope_ms: u64,
    pub settled_ttl_seconds: u64,
    pub generation_total_ceiling_ms: u64,
    /// How long a heartbeat hold keeps beating: the generation ceiling, the
    /// worst outlet ladder, and the reclaim margin.
    pub hold_deadline_ms: u64,
    pub shutdown_grace_ms: u64,
    pub context_idle_ttl_seconds: u64,
    pub task_register_min_turns: u64,
    pub task_description_max_bytes: usize,
    pub task_entry_ttl_seconds: u64,
    pub task_list_max: usize,
}

/// The Langfuse key pair gating tracing and prompt serving. Without both
/// keys every T10 path degrades: no tracer, and the bundled prompts serve.
#[derive(Clone, PartialEq, Eq)]
pub struct LangfuseCredentials {
    pub public_key: String,
    pub secret_key: String,
}

impl fmt::Debug for LangfuseCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LangfuseCredentials")
            .field("public_key", &"<redacted>")
            .field("secret_key", &"<redacted>")
            .finish()
    }
}

/// Operator knobs for attempt traces and prompt serving (T10). Tracing and
/// serving are on only while `credentials` is set; the names, label, and
/// budget still resolve so tests can build serving configs directly.
#[derive(Clone)]
pub struct LangfuseConfig {
    pub credentials: Option<LangfuseCredentials>,
    pub base_url: String,
    pub environment: Option<String>,
    /// The default `on` posture redacts the whole export; `off` exports
    /// ambient values verbatim as the operator's explicit choice.
    pub mask_ambient: bool,
    pub core_name: String,
    pub identity_name: String,
    pub persona_name: String,
    pub prompt_label: String,
    pub fetch_budget: Duration,
}

impl fmt::Debug for LangfuseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LangfuseConfig")
            .field(
                "credentials",
                &self.credentials.as_ref().map(|_| "<redacted>"),
            )
            .field("base_url", &self.base_url)
            .field("environment", &self.environment)
            .field("mask_ambient", &self.mask_ambient)
            .field("core_name", &self.core_name)
            .field("identity_name", &self.identity_name)
            .field("persona_name", &self.persona_name)
            .field("prompt_label", &self.prompt_label)
            .field("fetch_budget", &self.fetch_budget)
            .finish()
    }
}

impl LangfuseConfig {
    /// Tracing is on only with the key pair; prompt serving follows the
    /// same gate.
    pub fn tracing_enabled(&self) -> bool {
        self.credentials.is_some()
    }

    /// An empty config for hermetic seams that build their own exporter.
    pub fn empty() -> Self {
        Self {
            credentials: None,
            base_url: DEFAULT_LANGFUSE_BASE_URL.into(),
            environment: None,
            mask_ambient: true,
            core_name: DEFAULT_CORE_PROMPT_NAME.into(),
            identity_name: DEFAULT_IDENTITY_PROMPT_NAME.into(),
            persona_name: DEFAULT_PERSONA_PROMPT_NAME.into(),
            prompt_label: DEFAULT_PROMPT_LABEL.into(),
            fetch_budget: Duration::from_millis(DEFAULT_FETCH_BUDGET_MS),
        }
    }
}

/// The Langfuse cloud: the default base for the OTel export path and the
/// prompt API. The operator points it at a self-hosted instance instead.
pub const DEFAULT_LANGFUSE_BASE_URL: &str = "https://cloud.langfuse.com";
/// Tessera owns its prompts under its own names so an existing Gordon
/// project keeps serving untouched.
pub const DEFAULT_CORE_PROMPT_NAME: &str = "tessera-core";
pub const DEFAULT_IDENTITY_PROMPT_NAME: &str = "tessera-identity";
pub const DEFAULT_PERSONA_PROMPT_NAME: &str = "tessera-persona";
pub const DEFAULT_PROMPT_LABEL: &str = "production";
pub const DEFAULT_FETCH_BUDGET_MS: u64 = 5_000;

#[derive(Clone, Debug)]
pub struct RunConfig {
    pub intake: IntakeConfig,
    pub redis: RedisConfig,
    pub sqs: SqsConfig,
    pub inference: InferenceConfig,
    pub search: crate::generation::SearchConfig,
    pub fetch: crate::generation::FetchConfig,
    pub outlet: OutletConfig,
    pub worker: WorkerConfig,
    pub langfuse: LangfuseConfig,
    pub mcp: crate::generation::mcp::McpConfig,
    pub steering: SteeringKnobs,
}

fn present(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|v| !v.trim().is_empty())
}

impl RunConfig {
    pub fn from_args(args: &RunArgs) -> Result<Self, ConfigError> {
        let keys = parse_intake_keys("INTAKE_KEYS_JSON", args.keys_json.as_deref())?;
        let queue_url = present(&args.sqs_queue_url)
            .ok_or_else(|| ConfigError::Missing("SQS_QUEUE_URL".into()))?
            .to_owned();
        if !https_or_loopback_http(&queue_url) {
            return Err(invalid(
                "SQS_QUEUE_URL must be https (loopback http allowed)",
            ));
        }
        let claim_bucket = present(&args.sqs_claim_bucket).map(str::to_owned);
        if let Some(bucket) = &claim_bucket
            && !is_bucket_name(bucket)
        {
            return Err(invalid(
                "SQS_CLAIM_BUCKET must be a bucket name, not a URL or path",
            ));
        }
        let endpoint_url = present(&args.sqs_endpoint_url).map(str::to_owned);
        if let Some(endpoint) = &endpoint_url
            && url::Url::parse(endpoint).is_err()
        {
            return Err(invalid("SQS_ENDPOINT_URL must be a URL"));
        }
        if args.seen_ttl_seconds < 1 {
            return Err(invalid("INTAKE_SEEN_TTL_SECONDS must be at least 1"));
        }
        if args.worker_concurrency < 1 {
            return Err(invalid("WORKER_CONCURRENCY must be at least 1"));
        }
        if args.stale_envelope_ms <= STALE_ENVELOPE_FLOOR_MS {
            return Err(invalid(format!(
                "STALE_ENVELOPE_MS must be greater than {STALE_ENVELOPE_FLOOR_MS}"
            )));
        }
        let outlet = parse_outlet(args)?;
        if args.steering_settled_ttl_seconds < 1 {
            return Err(invalid("STEERING_SETTLED_TTL_SECONDS must be at least 1"));
        }
        if args.steering_ttl_seconds < 1 {
            return Err(invalid("STEERING_TTL_SECONDS must be at least 1"));
        }
        if args.steering_max_text_bytes < 1 {
            return Err(invalid("STEERING_MAX_TEXT_BYTES must be at least 1"));
        }
        if args.generation_total_ceiling_ms < 1_000 {
            return Err(invalid("GENERATION_TOTAL_CEILING_MS must be at least 1000"));
        }
        if args.context_idle_ttl_seconds < 1 {
            return Err(invalid("CONTEXT_IDLE_TTL_SECONDS must be at least 1"));
        }
        if args.task_register_min_turns < 1 {
            return Err(invalid("TASK_REGISTER_MIN_TURNS must be at least 1"));
        }
        if args.task_description_max_bytes < 1 {
            return Err(invalid("TASK_DESCRIPTION_MAX_BYTES must be at least 1"));
        }
        if args.task_list_max < 1 {
            return Err(invalid("TASK_LIST_MAX must be at least 1"));
        }
        if args.task_entry_ttl_seconds.is_some_and(|ttl| ttl < 1) {
            return Err(invalid("TASK_ENTRY_TTL_SECONDS must be at least 1"));
        }
        if args.generation_timeout_ms < 1_000 {
            return Err(invalid("GENERATION_TIMEOUT_MS must be at least 1000"));
        }
        if args.generation_timeout_ms >= args.generation_total_ceiling_ms {
            return Err(invalid(format!(
                "GENERATION_TIMEOUT_MS ({}) must be below GENERATION_TOTAL_CEILING_MS ({}) so a silent push settles inside its ceiling",
                args.generation_timeout_ms, args.generation_total_ceiling_ms
            )));
        }
        if args.generation_idle_timeout_ms < 1_000 {
            return Err(invalid("GENERATION_IDLE_TIMEOUT_MS must be at least 1000"));
        }
        if args.generation_recursion_limit < 17 {
            return Err(invalid("GENERATION_RECURSION_LIMIT must be at least 17"));
        }
        if args.generation_max_output_tokens < 1 {
            return Err(invalid("GENERATION_MAX_OUTPUT_TOKENS must be at least 1"));
        }
        if !args.generation_temperature.is_finite()
            || !(0.0..=2.0).contains(&args.generation_temperature)
        {
            return Err(invalid("GENERATION_TEMPERATURE must be between 0 and 2"));
        }
        let search = parse_search_config(args)?;
        let fetch = parse_fetch_config(args, search.tool_timeout_ms)?;
        let hold_deadline_ms = heartbeat_stop_bound_ms(args.generation_total_ceiling_ms, &outlet);
        let shutdown_grace_ms = args.shutdown_grace_ms.unwrap_or(hold_deadline_ms);
        if shutdown_grace_ms < hold_deadline_ms {
            return Err(invalid(format!(
                "SHUTDOWN_GRACE_MS ({shutdown_grace_ms}) must be at least the heartbeat hold's stop bound ({hold_deadline_ms} = GENERATION_TOTAL_CEILING_MS + the worst outlet ladder + {RECLAIM_SAFETY_MARGIN_MS}); a shorter grace cancels attempts that could still settle"
            )));
        }
        let max_backlog = match args.max_backlog {
            Some(0) => return Err(invalid("INTAKE_MAX_BACKLOG must be at least 1")),
            Some(explicit) => explicit,
            None => intake_max_backlog_default(args.worker_concurrency, args.stale_envelope_ms),
        };
        let openrouter_base_url = match present(&args.openrouter_base_url) {
            Some(url) => {
                if url::Url::parse(url).is_err() {
                    return Err(invalid("OPENROUTER_BASE_URL must be a URL"));
                }
                Some(url.to_owned())
            }
            None => None,
        };
        let default_route = match present(&args.inference_routing) {
            Some(raw) => parse_inference_routing(raw)?,
            None => {
                if args.openrouter_model.trim().is_empty() {
                    return Err(invalid("OPENROUTER_MODEL must not be empty"));
                }
                vec![InferenceRoute::openrouter(args.openrouter_model.trim())]
            }
        };
        // Every route is OpenRouter, so boot without a key would only fail
        // per push. Refuse here instead, before serving anything.
        let openrouter_api_key = present(&args.openrouter_api_key).map(str::to_owned);
        if openrouter_api_key.is_none() {
            return Err(ConfigError::Missing(
                "OPENROUTER_API_KEY is required by the inference policy".into(),
            ));
        }
        Ok(Self {
            intake: IntakeConfig {
                port: args.port,
                keys,
                body_warn_bytes: args.body_warn_bytes,
                seen_ttl_seconds: args.seen_ttl_seconds,
                max_backlog,
            },
            redis: RedisConfig {
                uri: args.redis_uri.clone(),
                key_prefix: args.redis_key_prefix.clone(),
            },
            sqs: SqsConfig {
                queue_url,
                claim_bucket,
                endpoint_url,
            },
            inference: InferenceConfig {
                openrouter_api_key,
                openrouter_base_url,
                default_route,
                effort_default: args.generation_effort_default,
                effort_max: args.generation_effort_max,
                max_output_tokens: args.generation_max_output_tokens,
                temperature: args.generation_temperature,
                timeout_ms: args.generation_timeout_ms,
                idle_timeout_ms: args.generation_idle_timeout_ms,
                recursion_limit: args.generation_recursion_limit,
            },
            search,
            fetch,
            outlet,
            langfuse: parse_langfuse(args)?,
            steering: SteeringKnobs {
                ttl_seconds: args.steering_ttl_seconds,
                max_text_bytes: args.steering_max_text_bytes,
            },
            worker: WorkerConfig {
                concurrency: args.worker_concurrency,
                stale_envelope_ms: args.stale_envelope_ms,
                settled_ttl_seconds: args.steering_settled_ttl_seconds,
                generation_total_ceiling_ms: args.generation_total_ceiling_ms,
                hold_deadline_ms,
                shutdown_grace_ms,
                context_idle_ttl_seconds: args.context_idle_ttl_seconds,
                task_register_min_turns: args.task_register_min_turns,
                task_description_max_bytes: args.task_description_max_bytes,
                task_entry_ttl_seconds: task_entry_ttl(args),
                task_list_max: args.task_list_max,
            },
            mcp: parse_mcp(args)?,
        })
    }
}

/// The MCP registry plus knobs. The registry parses strictly (stdio refused,
/// unknown keys rejected, pins validated); the knobs carry operator floors.
fn parse_mcp(args: &RunArgs) -> Result<crate::generation::mcp::McpConfig, ConfigError> {
    use crate::generation::mcp::McpConfig;
    let mut config = McpConfig::from_env(args.mcp_servers_json.as_deref(), &|name| {
        std::env::var(name).ok()
    })
    .map_err(|e| invalid(e.0))?;
    config.envelope_servers = on_off("MCP_ENVELOPE_SERVERS", &args.mcp_envelope_servers)?;
    config.tool_cache_ttl_ms = match args.mcp_tool_cache_ttl_ms {
        Some(ttl) if ttl < 1_000 => {
            return Err(invalid("MCP_TOOL_CACHE_TTL_MS must be at least 1000"));
        }
        Some(ttl) => ttl,
        None => crate::generation::mcp::DEFAULT_TOOL_CACHE_TTL_MS,
    };
    if args.mcp_tool_timeout_ms < 100 {
        return Err(invalid("MCP_TOOL_TIMEOUT_MS must be at least 100"));
    }
    config.tool_timeout_ms = args.mcp_tool_timeout_ms;
    if args.mcp_tool_result_max_bytes < 1024 {
        return Err(invalid("MCP_TOOL_RESULT_MAX_BYTES must be at least 1024"));
    }
    config.tool_result_max_bytes = args.mcp_tool_result_max_bytes;
    if args.mcp_tool_definition_max_bytes < 1024 {
        return Err(invalid(
            "MCP_TOOL_DEFINITION_MAX_BYTES must be at least 1024",
        ));
    }
    config.tool_definition_max_bytes = args.mcp_tool_definition_max_bytes;
    if args.mcp_tools_max_per_server < 1 {
        return Err(invalid("MCP_TOOLS_MAX_PER_SERVER must be at least 1"));
    }
    config.tools_max_per_server = args.mcp_tools_max_per_server;
    if args.mcp_tools_max_bound < 1 {
        return Err(invalid("MCP_TOOLS_MAX_BOUND must be at least 1"));
    }
    config.tools_max_bound = args.mcp_tools_max_bound;
    config.domain_allowlist = args
        .mcp_domain_allowlist
        .as_deref()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|host| !host.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    config.allowlist_only = on_off(
        "MCP_DOMAIN_ALLOWLIST_ONLY_MODE",
        &args.mcp_domain_allowlist_only_mode,
    )?;
    if config.allowlist_only && config.domain_allowlist.is_empty() {
        return Err(invalid(
            "MCP_DOMAIN_ALLOWLIST_ONLY_MODE is on but MCP_DOMAIN_ALLOWLIST is empty — allowlist-only mode needs a non-empty list",
        ));
    }
    config.skip_ssrf_check_for_actor = on_off(
        "MCP_SKIP_SSRF_CHECK_FOR_ACTOR",
        &args.mcp_skip_ssrf_check_for_actor,
    )?;
    if args.tool_max_turns_default < 1 {
        return Err(invalid("TOOL_MAX_TURNS_DEFAULT must be at least 1"));
    }
    config.tool_max_turns = args.tool_max_turns_default;
    Ok(config)
}

fn on_off(option: &str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim() {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err(invalid(format!("{option} must be `on` or `off`"))),
    }
}

/// The task entry TTL: the explicit knob wins when it covers the
/// generation-ceiling floor, else the floor applies so a push never outlives
/// its entry.
fn task_entry_ttl(args: &RunArgs) -> u64 {
    let floor = task_entry_ttl_floor(args.generation_total_ceiling_ms);
    args.task_entry_ttl_seconds
        .map(|explicit| explicit.max(floor))
        .unwrap_or(floor)
}

/// The heartbeat hold's stop bound: the generation ceiling, then the worst
/// outlet ladder, then the reclaim margin.
pub fn heartbeat_stop_bound_ms(generation_total_ceiling_ms: u64, outlet: &OutletConfig) -> u64 {
    let ladder = u64::try_from(outlet.worst_case().as_millis()).unwrap_or(u64::MAX);
    generation_total_ceiling_ms
        .saturating_add(ladder)
        .saturating_add(RECLAIM_SAFETY_MARGIN_MS)
}

fn parse_outlet(args: &RunArgs) -> Result<OutletConfig, ConfigError> {
    let callback_url = present(&args.callback_url)
        .ok_or_else(|| ConfigError::Missing("CALLBACK_URL".into()))?
        .to_owned();
    let parsed = url::Url::parse(&callback_url)
        .map_err(|_| invalid("CALLBACK_URL must be an http(s) URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(invalid("CALLBACK_URL must be an http(s) URL"));
    }
    let callback_secret = args
        .callback_secret
        .clone()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ConfigError::Missing("CALLBACK_SECRET".into()))?;
    if callback_secret.chars().count() < CALLBACK_SECRET_MIN {
        return Err(invalid(format!(
            "CALLBACK_SECRET must be at least {CALLBACK_SECRET_MIN} characters"
        )));
    }
    if !(1..=CALLBACK_ATTEMPTS_MAX).contains(&args.callback_attempts) {
        return Err(invalid(format!(
            "CALLBACK_ATTEMPTS must be between 1 and {CALLBACK_ATTEMPTS_MAX}"
        )));
    }
    if args.callback_timeout_ms < 100 {
        return Err(invalid("CALLBACK_TIMEOUT_MS must be at least 100"));
    }
    if args.retry_backoff_base_ms < 10 {
        return Err(invalid("RETRY_BACKOFF_BASE_MS must be at least 10"));
    }
    Ok(OutletConfig {
        callback_url,
        callback_secret,
        attempts: args.callback_attempts,
        attempt_timeout: Duration::from_millis(args.callback_timeout_ms),
        backoff_base: Duration::from_millis(args.retry_backoff_base_ms),
        report_plan_enabled: on_off("REPORT_PLAN_ENABLED", &args.report_plan_enabled)?,
    })
}

/// Resolve the Langfuse knobs: the key pair gates tracing and serving
/// together, the mask defaults to `on`, and the prompt names and label
/// default while the pair is set. An explicit name or label without the pair
/// refuses boot, like the source.
fn parse_langfuse(args: &RunArgs) -> Result<LangfuseConfig, ConfigError> {
    let public_key = present(&args.langfuse_public_key).map(str::to_owned);
    let secret_key = present(&args.langfuse_secret_key).map(str::to_owned);
    if public_key.is_some() != secret_key.is_some() {
        return Err(invalid(
            "LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY must be set together (tracing stays off while both are absent)",
        ));
    }
    let credentials = match (public_key, secret_key) {
        (Some(public_key), Some(secret_key)) => Some(LangfuseCredentials {
            public_key,
            secret_key,
        }),
        _ => None,
    };
    let base_url = match present(&args.langfuse_base_url) {
        Some(url) => {
            if url::Url::parse(url).is_err() {
                return Err(invalid("LANGFUSE_BASE_URL must be a URL"));
            }
            url.to_owned()
        }
        None => DEFAULT_LANGFUSE_BASE_URL.into(),
    };
    let mask_ambient = match args.langfuse_mask_ambient.as_str() {
        "on" => true,
        "off" => false,
        _ => {
            return Err(invalid("LANGFUSE_MASK_AMBIENT must be on or off"));
        }
    };
    let prompt_name = |raw: &Option<String>,
                       env: &str,
                       fallback: &str|
     -> Result<String, ConfigError> {
        match present(raw) {
            Some(name) => {
                if credentials.is_none() {
                    return Err(invalid(format!(
                        "{env} requires LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY (prompt serving shares the tracing credentials)"
                    )));
                }
                Ok(name.to_owned())
            }
            None => Ok(fallback.to_owned()),
        }
    };
    let core_name = prompt_name(
        &args.langfuse_prompt_name,
        "LANGFUSE_PROMPT_NAME",
        DEFAULT_CORE_PROMPT_NAME,
    )?;
    let identity_name = prompt_name(
        &args.langfuse_identity_prompt_name,
        "LANGFUSE_IDENTITY_PROMPT_NAME",
        DEFAULT_IDENTITY_PROMPT_NAME,
    )?;
    let persona_name = prompt_name(
        &args.langfuse_persona_prompt_name,
        "LANGFUSE_PERSONA_PROMPT_NAME",
        DEFAULT_PERSONA_PROMPT_NAME,
    )?;
    let prompt_label = match present(&args.langfuse_prompt_label) {
        Some(label) => {
            if credentials.is_none() {
                return Err(invalid(
                    "LANGFUSE_PROMPT_LABEL requires LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY (prompt serving shares the tracing credentials)",
                ));
            }
            label.to_owned()
        }
        None => DEFAULT_PROMPT_LABEL.into(),
    };
    if args.prompt_fetch_budget_ms < 100 {
        return Err(invalid("PROMPT_FETCH_BUDGET_MS must be at least 100"));
    }
    Ok(LangfuseConfig {
        credentials,
        base_url,
        environment: present(&args.langfuse_environment).map(str::to_owned),
        mask_ambient,
        core_name,
        identity_name,
        persona_name,
        prompt_label,
        fetch_budget: Duration::from_millis(args.prompt_fetch_budget_ms),
    })
}
/// The search provider base URLs the daemon talks to unless overridden.
pub const DEFAULT_BRAVE_BASE_URL: &str = "https://api.search.brave.com";
pub const DEFAULT_EXA_BASE_URL: &str = "https://api.exa.ai";
pub const DEFAULT_FIRECRAWL_BASE_URL: &str = "https://api.firecrawl.dev";
pub const DEFAULT_OCTEN_BASE_URL: &str = "https://api.octen.ai";

fn parse_on_off(option: &str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim() {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err(invalid(format!("{option} must be 'on' or 'off'"))),
    }
}

/// Comma-separated non-empty identifiers; blank means the default.
fn parse_identifier_list(
    option: &str,
    raw: Option<&str>,
    default: &[&str],
) -> Result<Vec<String>, ConfigError> {
    let raw = raw.map(str::trim).filter(|entry| !entry.is_empty());
    let Some(raw) = raw else {
        return Ok(default.iter().map(|entry| (*entry).to_owned()).collect());
    };
    let mut out = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            return Err(invalid(format!(
                "{option} must be comma-separated non-empty identifiers"
            )));
        }
        out.push(entry.to_owned());
    }
    Ok(out)
}

/// Comma-separated hostnames, normalized for exact match; blank means none.
fn parse_hostname_list(option: &str, raw: Option<&str>) -> Result<Vec<String>, ConfigError> {
    let raw = raw.map(str::trim).filter(|entry| !entry.is_empty());
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for entry in raw.split(',') {
        if entry.trim().is_empty() {
            return Err(invalid(format!(
                "{option} must be comma-separated non-empty hostnames"
            )));
        }
        let normalized = crate::generation::fetch::normalize_hostname(entry);
        if normalized.is_empty() {
            return Err(invalid(format!(
                "{option} entry '{entry}' normalizes to an empty hostname — remove the entry"
            )));
        }
        out.push(normalized);
    }
    Ok(out)
}

fn parse_base_url(option: &str, raw: Option<&str>, default: &str) -> Result<String, ConfigError> {
    let Some(url) = raw.map(str::trim).filter(|entry| !entry.is_empty()) else {
        return Ok(default.to_owned());
    };
    if url::Url::parse(url).is_err() {
        return Err(invalid(format!("{option} must be a URL")));
    }
    Ok(url.to_owned())
}

fn parse_search_config(args: &RunArgs) -> Result<crate::generation::SearchConfig, ConfigError> {
    if args.search_tool_timeout_ms < 100 {
        return Err(invalid("SEARCH_TOOL_TIMEOUT_MS must be at least 100"));
    }
    if args.search_top_result_count < 1 {
        return Err(invalid("SEARCH_TOP_RESULT_COUNT must be at least 1"));
    }
    let provider_allowlist = parse_identifier_list(
        "SEARCH_PROVIDER_ALLOWLIST",
        args.search_provider_allowlist.as_deref(),
        crate::generation::search::IMPLEMENTED_PROVIDERS,
    )?;
    let content_gate = parse_on_off("SEARCH_CONTENT_GATE", &args.search_content_gate)?;
    if args
        .search_content_token_ceiling
        .is_some_and(|ceiling| ceiling < 1)
    {
        return Err(invalid("SEARCH_CONTENT_TOKEN_CEILING must be at least 1"));
    }
    Ok(crate::generation::SearchConfig {
        tool_timeout_ms: args.search_tool_timeout_ms,
        top_result_count: args.search_top_result_count as usize,
        provider_allowlist,
        content_gate,
        content_token_ceiling: args.search_content_token_ceiling,
        brave_api_key: present(&args.brave_api_key).map(str::to_owned),
        brave_base_url: parse_base_url(
            "BRAVE_BASE_URL",
            args.brave_base_url.as_deref(),
            DEFAULT_BRAVE_BASE_URL,
        )?,
        exa_api_key: present(&args.exa_api_key).map(str::to_owned),
        exa_base_url: parse_base_url(
            "EXA_BASE_URL",
            args.exa_base_url.as_deref(),
            DEFAULT_EXA_BASE_URL,
        )?,
        firecrawl_api_key: present(&args.firecrawl_api_key).map(str::to_owned),
        firecrawl_base_url: parse_base_url(
            "FIRECRAWL_BASE_URL",
            args.firecrawl_base_url.as_deref(),
            DEFAULT_FIRECRAWL_BASE_URL,
        )?,
        octen_api_key: present(&args.octen_api_key).map(str::to_owned),
        octen_base_url: parse_base_url(
            "OCTEN_BASE_URL",
            args.octen_base_url.as_deref(),
            DEFAULT_OCTEN_BASE_URL,
        )?,
    })
}

fn parse_fetch_config(
    args: &RunArgs,
    search_tool_timeout_ms: u64,
) -> Result<crate::generation::FetchConfig, ConfigError> {
    let bundle_enabled = parse_on_off("FETCH_BUNDLE_ENABLED", &args.fetch_bundle_enabled)?;
    let methods = parse_identifier_list(
        "FETCH_METHODS",
        args.fetch_methods.as_deref(),
        &["POST", "PUT", "DELETE"],
    )?;
    if args.fetch_timeout_ms < 100 {
        return Err(invalid("FETCH_TIMEOUT_MS must be at least 100"));
    }
    if args.fetch_timeout_ms >= search_tool_timeout_ms {
        return Err(invalid(format!(
            "FETCH_TIMEOUT_MS ({}) must be under SEARCH_TOOL_TIMEOUT_MS ({search_tool_timeout_ms}) — an HTTP timeout lands as the request's own Error observation, never the tool watchdog's cut",
            args.fetch_timeout_ms
        )));
    }
    if args.fetch_max_response_bytes < 1024 {
        return Err(invalid("FETCH_MAX_RESPONSE_BYTES must be at least 1024"));
    }
    if args.fetch_signer != "none" {
        return Err(invalid(format!(
            "FETCH_SIGNER '{}' — reserved, unimplemented in this build (the only value this build accepts is 'none')",
            args.fetch_signer
        )));
    }
    Ok(crate::generation::FetchConfig {
        bundle_enabled,
        methods,
        max_hops: args.fetch_max_hops,
        timeout_ms: args.fetch_timeout_ms,
        max_response_bytes: args.fetch_max_response_bytes,
        domain_blocklist: parse_hostname_list(
            "FETCH_DOMAIN_BLOCKLIST",
            args.fetch_domain_blocklist.as_deref(),
        )?,
        domain_allowlist: parse_hostname_list(
            "FETCH_DOMAIN_ALLOWLIST",
            args.fetch_domain_allowlist.as_deref(),
        )?,
        domain_allowlist_mode: parse_on_off(
            "FETCH_DOMAIN_ALLOWLIST_MODE",
            &args.fetch_domain_allowlist_mode,
        )?,
        skip_ssrf_check_for_allowed_hosts: parse_on_off(
            "FETCH_SKIP_SSRF_CHECK_FOR_ALLOWED_HOSTS",
            &args.fetch_skip_ssrf_check_for_allowed_hosts,
        )?,
        signer: args.fetch_signer.clone(),
        signer_key_ref: present(&args.fetch_signer_key_ref).map(str::to_owned),
    })
}

fn parse_inference_routing(raw: &str) -> Result<InferencePolicy, ConfigError> {
    const WANT: &str = "INFERENCE_ROUTING must be a non-empty JSON array of inference routes";
    let value: Value = serde_json::from_str(raw).map_err(|e| invalid(format!("{WANT} ({e})")))?;
    if !value.is_array() {
        return Err(invalid(WANT));
    }
    parse_inference_policy(&value).map_err(|detail| invalid(format!("{WANT} ({detail})")))
}

/// Half of what the drain tier can work through inside the stale budget at
/// one envelope per 15 s per worker, and never below 1.
pub fn intake_max_backlog_default(worker_concurrency: u64, stale_envelope_ms: u64) -> u64 {
    (worker_concurrency.saturating_mul(stale_envelope_ms) / 15_000 / 2).max(1)
}

/// S3 general-purpose bucket naming: 3..=63 of `a-z0-9.-`, alphanumeric at
/// both ends.
fn is_bucket_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'.' || *b == b'-')
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
}

/// Parses an intake key registry. `option` names the setting in errors.
pub fn parse_intake_keys(option: &str, raw: Option<&str>) -> Result<Vec<IntakeKey>, ConfigError> {
    let raw = raw
        .filter(|r| !r.trim().is_empty())
        .ok_or_else(|| ConfigError::Missing(option.into()))?;
    let value: Value =
        serde_json::from_str(raw).map_err(|_| invalid(format!("{option} is not valid JSON")))?;
    let Value::Array(entries) = value else {
        return Err(invalid(format!(
            "{option} must be a JSON array of key entries"
        )));
    };
    if entries.is_empty() {
        return Err(invalid(format!(
            "{option} must contain at least one key entry"
        )));
    }
    let mut keys: Vec<IntakeKey> = Vec::with_capacity(entries.len());
    for (i, entry) in entries.iter().enumerate() {
        let Value::Object(map) = entry else {
            return Err(invalid(format!("{option}[{i}] must be an object")));
        };
        let unknown: Vec<&str> = map
            .keys()
            .map(String::as_str)
            .filter(|k| !["name", "key", "actor"].contains(k))
            .collect();
        if !unknown.is_empty() {
            return Err(invalid(format!(
                "{option}[{i}] has unknown key(s): {}",
                unknown.join(", ")
            )));
        }
        let text = |field: &str| match map.get(field) {
            Some(Value::String(s)) if !s.is_empty() => Ok(s.clone()),
            _ => Err(invalid(format!(
                "{option}[{i}].{field} must be a non-empty string"
            ))),
        };
        let name = text("name")?;
        let key = text("key")?;
        let actor = match map.get("actor") {
            None => false,
            Some(Value::Bool(actor)) => *actor,
            Some(_) => return Err(invalid(format!("{option}[{i}].actor must be a boolean"))),
        };
        if let Some(j) = keys.iter().position(|k| k.name == name) {
            return Err(invalid(format!(
                "{option}[{i}].name ('{name}') duplicates {option}[{j}].name — key names must be unique"
            )));
        }
        if let Some(j) = keys.iter().position(|k| k.key == key) {
            return Err(invalid(format!(
                "{option}[{i}].key duplicates {option}[{j}].key — key values must be unique"
            )));
        }
        keys.push(IntakeKey { name, key, actor });
    }
    Ok(keys)
}
