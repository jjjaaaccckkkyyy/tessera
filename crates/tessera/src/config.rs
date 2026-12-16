//! Operator configuration. Every knob is a clap flag with an env twin, so the
//! precedence is flag > env > default; `RunConfig::from_args` then applies the
//! boot validations clap cannot express and reports the env name that failed.

use std::fmt;
use std::time::Duration;

use serde_json::Value;

use crate::envelope::{
    InferencePolicy, https_or_loopback_http, missing_route_credential, openrouter_only,
    parse_inference_policy,
};
use crate::generation::{IsoquantModelPricing, IsoquantPricing};
use crate::keys::DEFAULT_KEY_PREFIX;
use crate::outlet::{CALLBACK_ATTEMPTS_MAX, OutletConfig};
use crate::steering::SteeringKnobs;
use crate::task::task_entry_ttl_floor;

/// Db 24 on the shared dev server; dbs 0..=23 belong to other projects.
pub const DEV_REDIS_URI: &str = "redis://:password@localhost:6382/24";
pub const DEFAULT_OPENROUTER_MODEL: &str = "deepseek/deepseek-v4.1-flash-1017";
pub use crate::generation::{DEFAULT_ISOQUANT_BASE_URL, IsoquantConfig, default_isoquant_pricing};

/// Parses `ISOQUANT_PRICING` / `--isoquant-pricing`: a strict JSON object
/// `{ "<model>": { inputUsdPerMillion, outputUsdPerMillion,
/// cachedInputUsdPerMillion? } }` with finite non-negative rates.
pub fn parse_isoquant_pricing(raw: Option<&str>) -> Result<IsoquantPricing, ConfigError> {
    const WANT: &str = "ISOQUANT_PRICING must be a JSON object string";
    let Some(raw) = raw.filter(|raw| !raw.trim().is_empty()) else {
        return Ok(default_isoquant_pricing());
    };
    let value: Value = serde_json::from_str(raw)
        .map_err(|_| invalid(format!("invalid configuration: isoquantPricing ({WANT})")))?;
    let Value::Object(map) = value else {
        return Err(invalid(format!(
            "invalid configuration: isoquantPricing ({WANT})"
        )));
    };
    let mut pricing = default_isoquant_pricing();
    for (model, rates) in &map {
        let fail = || {
            invalid(format!(
                "invalid configuration: isoquantPricing.{model} (ISOQUANT_PRICING / --isoquant-pricing):                  expected {{ inputUsdPerMillion, outputUsdPerMillion, cachedInputUsdPerMillion? }}                  with finite non-negative rates"
            ))
        };
        let Value::Object(rates) = rates else {
            return Err(fail());
        };
        let rate = |name: &str, optional: bool| -> Result<Option<f64>, ConfigError> {
            match rates.get(name) {
                None if optional => Ok(None),
                None => Err(fail()),
                Some(Value::Number(n)) => {
                    let rate = n.as_f64().ok_or_else(fail)?;
                    if !rate.is_finite() || rate < 0.0 {
                        return Err(fail());
                    }
                    Ok(Some(rate))
                }
                Some(_) => Err(fail()),
            }
        };
        let explicit = IsoquantModelPricing {
            input_usd_per_million: rate("inputUsdPerMillion", false)?.unwrap_or_default(),
            output_usd_per_million: rate("outputUsdPerMillion", false)?.unwrap_or_default(),
            cached_input_usd_per_million: rate("cachedInputUsdPerMillion", true)?,
        };
        pricing.insert(model.clone(), explicit);
    }
    Ok(pricing)
}
pub const DEFAULT_INTAKE_PORT: u16 = 8090;
/// How long a committed messageId absorbs retries, and the generation
/// record TTL: every record write refreshes it.
pub const DEFAULT_SEEN_TTL_SECONDS: u64 = 3600;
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
    #[arg(long, env = "MESSAGE_STATE_TTL_SECONDS", default_value_t = DEFAULT_SEEN_TTL_SECONDS)]
    pub message_state_ttl_seconds: u64,
    /// Queue depth at which intake answers 503; derived from the drain tier when unset.
    #[arg(long, env = "INTAKE_QUEUE_DEPTH_LIMIT")]
    pub intake_queue_depth_limit: Option<u64>,
    #[arg(long, env = "GENERATION_CONCURRENCY", default_value_t = 4)]
    pub generation_concurrency: u64,
    #[arg(long, env = "ENVELOPE_MAX_AGE_MS", default_value_t = 120_000)]
    pub envelope_max_age_ms: u64,
    #[arg(long, env = "ENVELOPE_QUEUE_URL")]
    pub envelope_queue_url: Option<String>,
    /// Bucket for envelopes over the SQS inline bound; unset disables the claim-check.
    #[arg(long, env = "S3_CLAIM_CHECK_BUCKET")]
    pub s3_claim_check_bucket: Option<String>,
    /// Endpoint override for SQS and S3 (LocalStack).
    #[arg(long, env = "RUN_SQS_S3_ENDPOINT_URL")]
    pub run_sqs_s3_endpoint_url: Option<String>,
    /// Postprocess queue URL the settle hookup mints one job per settled
    /// attempt onto; unset disables the postprocess feed (the settle never
    /// waits on it either way).
    #[arg(long, env = "POSTPROCESS_QUEUE_URL")]
    pub postprocess_queue_url: Option<String>,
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
    /// The default route when neither the envelope nor GENERATION_INFERENCE_ROUTING names one.
    #[arg(long, env = "OPENROUTER_MODEL", default_value = DEFAULT_OPENROUTER_MODEL)]
    pub openrouter_model: String,
    /// The operator default inference policy, as an Envelope `inference` JSON array.
    #[arg(long, env = "GENERATION_INFERENCE_ROUTING")]
    pub generation_inference_routing: Option<String>,
    /// Isoquant API key, required when an Isoquant route is selected.
    #[arg(long, env = "ISOQUANT_API_KEY", hide_env_values = true)]
    pub isoquant_api_key: Option<String>,
    /// Isoquant Chat Completions base URL.
    #[arg(long, env = "ISOQUANT_BASE_URL", default_value = DEFAULT_ISOQUANT_BASE_URL)]
    pub isoquant_base_url: String,
    /// Isoquant per-model USD rates per million tokens as a strict JSON object
    /// `{ "<model>": { inputUsdPerMillion, outputUsdPerMillion, cachedInputUsdPerMillion? } }`;
    /// explicit entries override the built-in defaults per model.
    #[arg(long, env = "ISOQUANT_PRICING")]
    pub isoquant_pricing: Option<String>,
    /// Reasoning effort when the envelope omits `effort` (default low).
    #[arg(long, env = "GENERATION_EFFORT_DEFAULT")]
    pub generation_effort_default: Option<crate::generation::Effort>,
    /// Ceiling on an explicit `effort` ask; stronger asks clamp to it (default max).
    #[arg(long, env = "GENERATION_EFFORT_MAX")]
    pub generation_effort_max: Option<crate::generation::Effort>,
    /// Output-token default and ceiling per model call (default 4096).
    #[arg(long, env = "GENERATION_MAX_OUTPUT_TOKENS")]
    pub generation_max_output_tokens: Option<u64>,
    /// Sampling temperature when the envelope omits it (default 0.9).
    #[arg(long, env = "GENERATION_TEMPERATURE")]
    pub generation_temperature: Option<f64>,
    /// Legacy input for `--generation-effort-default`; the canonical knob
    /// wins when both are set.
    #[arg(long, env = "OPENROUTER_EFFORT_DEFAULT")]
    pub openrouter_effort_default: Option<crate::generation::Effort>,
    /// Legacy input for `--generation-effort-max`; the canonical knob wins
    /// when both are set.
    #[arg(long, env = "OPENROUTER_EFFORT_MAX")]
    pub openrouter_effort_max: Option<crate::generation::Effort>,
    /// Legacy input for `--generation-max-output-tokens`; the canonical knob
    /// wins when both are set.
    #[arg(long, env = "OPENROUTER_MAX_OUTPUT_TOKENS")]
    pub openrouter_max_output_tokens: Option<u64>,
    /// Legacy input for `--generation-temperature`; the canonical knob wins
    /// when both are set.
    #[arg(long, env = "OPENROUTER_TEMPERATURE")]
    pub openrouter_temperature: Option<f64>,
    /// Absolute backstop over one generation attempt; boot keeps it under
    /// the total ceiling.
    #[arg(
        long,
        env = "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS",
        default_value_t = 60_000
    )]
    pub generation_total_timeout_default_ms: u64,
    /// Abort a stalled stream after this silence; envelope `idleMs` can only
    /// tighten it.
    #[arg(
        long,
        env = "GENERATION_STREAM_IDLE_TIMEOUT_MS",
        default_value_t = 35_000
    )]
    pub generation_stream_idle_timeout_ms: u64,
    /// Operator ceiling on a push graph-step budget; over-asks clamp to it
    /// with a WARN. Unset leaves the runtime default; an explicit value must
    /// cover the fixed floor of 17.
    #[arg(long, env = "GENERATION_GRAPH_STEP_CEILING")]
    pub generation_graph_step_ceiling: Option<u64>,
    /// Per-tool execution timeout for search providers (ms, >=100). A wedged
    /// provider becomes an error observation at this bound.
    #[arg(long, env = "SEARCH_PROVIDER_TIMEOUT_MS", default_value_t = 15_000)]
    pub search_provider_timeout_ms: u64,
    /// Result count sent to the model; caps a merge tier's fused list and
    /// each flat provider query (>=1).
    #[arg(long, env = "SEARCH_MAX_RESULTS", default_value_t = 5)]
    pub search_max_results: u64,
    /// Comma-separated search provider slugs a push's preference may use
    /// (unset = the implemented set, in order).
    #[arg(long, env = "SEARCH_ALLOWED_PROVIDER_ORDER")]
    pub search_allowed_provider_order: Option<String>,
    /// Content ask gate: on admits page bodies riding search results (off
    /// by default; off drops every content ask with one WARN).
    #[arg(long, env = "SEARCH_PAGE_BODIES_ENABLED", default_value = "off")]
    pub search_page_bodies_enabled: String,
    /// Content token ceiling: a push's budgetTokens composes with this by
    /// minimum (tokens, >=1 when set; unset = unbounded).
    #[arg(long, env = "SEARCH_PAGE_BODY_TOKEN_CEILING")]
    pub search_page_body_token_ceiling: Option<u64>,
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
    #[arg(long, env = "FETCH_EXTRA_METHODS")]
    pub fetch_extra_methods: Option<String>,
    /// Bind fetch by default independently of MCP (on by default); off
    /// suppresses implicit fetch while an explicit fetch field still binds.
    #[arg(long, env = "FETCH_IMPLICIT_BINDING_ENABLED", default_value = "on")]
    pub fetch_implicit_binding_enabled: String,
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
    /// Extracted HTML, Markdown, and text responses above this UTF-8 size
    /// shrink with `[truncated]` (SVG capped at 64 KiB) when shrinking is on
    /// (bytes, >=11; default 262144).
    #[arg(long, env = "FETCH_SHRINK_THRESHOLD_BYTES", default_value_t = 262_144)]
    pub fetch_shrink_threshold_bytes: u64,
    /// Comma-separated hostnames the engine denies before the chain runs.
    #[arg(long, env = "FETCH_HOST_BLOCKLIST")]
    pub fetch_host_blocklist: Option<String>,
    /// Comma-separated hostnames allowlist mode permits (inert while the
    /// mode is off).
    #[arg(long, env = "FETCH_HOST_ALLOWLIST")]
    pub fetch_host_allowlist: Option<String>,
    /// Allowlist mode: on = only the allowlist's domains are fetchable.
    #[arg(long, env = "FETCH_HOST_ALLOWLIST_ONLY", default_value = "off")]
    pub fetch_host_allowlist_only: String,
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
    #[arg(long, env = "CALLBACK_RETRY_BACKOFF_BASE_MS", default_value_t = 1_000)]
    pub callback_retry_backoff_base_ms: u64,
    /// Best-effort working-line plan POSTs to the outcome route; `off`
    /// overrides every envelope `reportPlan` ask (default `on`; deploy
    /// compatible receivers first).
    #[arg(long, env = "WORKING_LINE_REPORTING_ENABLED", default_value = "on")]
    pub working_line_reporting_enabled: String,
    /// How long a `settled` record refuses steering, in seconds.
    #[arg(long, env = "STEERING_SETTLED_WINDOW_SECONDS", default_value_t = 300)]
    pub steering_settled_window_seconds: u64,
    /// The UTF-8 byte bound on one steering text.
    #[arg(long, env = "STEERING_MAX_TEXT_BYTES", default_value_t = 8192)]
    pub steering_max_text_bytes: usize,
    /// The hard ceiling on one generation; it also bounds the heartbeat hold.
    #[arg(
        long,
        env = "GENERATION_TOTAL_TIMEOUT_CEILING_MS",
        default_value_t = 115_000
    )]
    pub generation_total_timeout_ceiling_ms: u64,
    /// Idle TTL for server-owned Agent context: every delivered append
    /// refreshes it.
    #[arg(long, env = "CONTEXT_IDLE_TTL_SECONDS", default_value_t = 2_592_000)]
    pub context_idle_ttl_seconds: u64,
    /// Redis task admission threshold: only estimates above this register.
    #[arg(
        long,
        env = "TASK_PERSIST_ESTIMATED_TURNS_THRESHOLD",
        default_value_t = 3
    )]
    pub task_persist_estimated_turns_threshold: u64,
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
    #[arg(long, env = "LANGFUSE_CORE_PROMPT_NAME")]
    pub langfuse_core_prompt_name: Option<String>,
    /// The Langfuse prompt serving the identity body.
    #[arg(long, env = "LANGFUSE_IDENTITY_PROMPT_NAME")]
    pub langfuse_identity_prompt_name: Option<String>,
    /// The Langfuse prompt serving the persona body; an empty served body
    /// omits the message.
    #[arg(long, env = "LANGFUSE_PERSONA_PROMPT_NAME")]
    pub langfuse_persona_prompt_name: Option<String>,
    /// The Langfuse prompt serving the tools-guide body; an empty served
    /// body omits the message.
    #[arg(long, env = "LANGFUSE_TOOLS_GUIDE_PROMPT_NAME")]
    pub langfuse_tools_guide_prompt_name: Option<String>,
    /// The Langfuse label every resolution asks for; an envelope selection
    /// label overrides it for the core hop.
    #[arg(long, env = "LANGFUSE_PROMPT_LABEL")]
    pub langfuse_prompt_label: Option<String>,
    /// Hard budget for one Langfuse prompt fetch: boot and cold resolutions
    /// race it, and expiry serves the bundled template — never a boot
    /// refusal, never a stalled reply.
    #[arg(
        long,
        env = "LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS",
        default_value_t = 5_000
    )]
    pub langfuse_prompt_resolution_budget_ms: u64,
    /// The MCP server registry: a strict JSON array of entries
    /// `{id, url, protocolVersion?, headers? | tokenEnv? | auth?, actor?, tools?, toolShrink?, shrinkDefault?, toolTimeoutsMs?, timeoutDefaultMs?}`.
    /// Malformed shapes fail boot; stdio shapes name the out-of-scope ruling.
    /// Unset means the empty registry.
    #[arg(long = "mcp-server-registry-json", env = "MCP_SERVER_REGISTRY_JSON")]
    pub mcp_server_registry_json: Option<String>,
    /// The envelope-servers kill-switch: `off` closes the per-push inline MCP
    /// extension surface without unregistering anything (default `on`).
    #[arg(long, env = "MCP_INLINE_SERVERS_ENABLED", default_value = "on")]
    pub mcp_inline_servers_enabled: String,
    /// Shrink over-cap MCP tool results per the registry's shrink policies
    /// (`on` by default); `off` keeps the blanket refusal.
    #[arg(long, env = "TOOL_RESULT_SHRINK_ENABLED", default_value = "on")]
    pub tool_result_shrink_enabled: String,
    /// Fixed lifetime of every server's catalog entry, in ms (>= 1000;
    /// unset applies the 21.6M default). Schema freshness under operator
    /// control; server hints never apply.
    #[arg(long, env = "MCP_TOOL_CATALOG_TTL_MS")]
    pub mcp_tool_catalog_ttl_ms: Option<u64>,
    /// Per-MCP-call bound in ms (>= 100); a wedged call becomes an Error
    /// observation at this bound.
    #[arg(long, env = "MCP_OPERATION_TIMEOUT_MS", default_value_t = 30_000)]
    pub mcp_operation_timeout_ms: u64,
    /// Per-call result byte cap (>= 1024); over it an Error observation
    /// names the cap, never a truncation.
    #[arg(
        long,
        env = "MCP_FALLBACK_TOOL_RESULT_MAX_BYTES",
        default_value_t = 262_144
    )]
    pub mcp_fallback_tool_result_max_bytes: usize,
    /// Per-tool-definition byte cap (>= 1024); over-cap definitions filter
    /// at registration with a WARN, never reaching the model.
    #[arg(long, env = "MCP_TOOL_DEFINITION_MAX_BYTES", default_value_t = 16_384)]
    pub mcp_tool_definition_max_bytes: usize,
    /// Per-server tool-count cap (>= 1); first-N in tools/list order bind,
    /// with a registry entry's allowlisted tools kept first, the WARN names
    /// the trim.
    #[arg(long, env = "MCP_TOOLS_MAX_PER_SERVER", default_value_t = 32)]
    pub mcp_tools_max_per_server: usize,
    /// Retired spelling of `--message-state-ttl-seconds`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "seen-ttl-seconds", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_intake_seen_ttl_seconds: Option<String>,
    /// Retired spelling of `--intake-queue-depth-limit`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "max-backlog", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_intake_max_backlog: Option<String>,
    /// Retired spelling of `--generation-concurrency`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "worker-concurrency", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_worker_concurrency: Option<String>,
    /// Retired spelling of `--envelope-max-age-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "stale-envelope-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_stale_envelope_ms: Option<String>,
    /// Retired spelling of `--envelope-queue-url`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "sqs-queue-url", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_sqs_queue_url: Option<String>,
    /// Retired spelling of `--s3-claim-check-bucket`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "sqs-claim-bucket", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_sqs_claim_bucket: Option<String>,
    /// Retired spelling of `--run-sqs-s3-endpoint-url`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "sqs-endpoint-url", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_sqs_endpoint_url: Option<String>,
    /// Retired spelling of `--generation-inference-routing`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "inference-routing", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_inference_routing: Option<String>,
    /// Retired spelling of `--search-provider-timeout-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "search-tool-timeout-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_search_tool_timeout_ms: Option<String>,
    /// Retired spelling of `--search-max-results`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "search-top-result-count", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_search_top_result_count: Option<String>,
    /// Retired spelling of `--search-allowed-provider-order`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "search-provider-allowlist", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_search_provider_allowlist: Option<String>,
    /// Retired spelling of `--search-page-bodies-enabled`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "search-content-gate", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_search_content_gate: Option<String>,
    /// Retired spelling of `--search-page-body-token-ceiling`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "search-content-token-ceiling", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_search_content_token_ceiling: Option<String>,
    /// Retired spelling of `--fetch-extra-methods`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "fetch-methods", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_fetch_methods: Option<String>,
    /// Retired spelling of `--fetch-implicit-binding-enabled`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "fetch-bundle-enabled", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_fetch_bundle_enabled: Option<String>,
    /// Retired spelling of `--fetch-host-allowlist`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "fetch-domain-allowlist", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_fetch_domain_allowlist: Option<String>,
    /// Retired spelling of `--fetch-host-allowlist-only`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "fetch-domain-allowlist-mode", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_fetch_domain_allowlist_mode: Option<String>,
    /// Retired spelling of `--fetch-host-blocklist`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "fetch-domain-blocklist", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_fetch_domain_blocklist: Option<String>,
    /// Retired spelling of `--mcp-server-registry-json`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "mcp-servers-json", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_mcp_servers_json: Option<String>,
    /// Retired spelling of `--mcp-inline-servers-enabled`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "mcp-envelope-servers", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_mcp_envelope_servers: Option<String>,
    /// Retired spelling of `--mcp-operation-timeout-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "mcp-tool-timeout-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_mcp_tool_timeout_ms: Option<String>,
    /// Retired spelling of `--mcp-tool-catalog-ttl-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "mcp-tool-cache-ttl-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_mcp_tool_cache_ttl_ms: Option<String>,
    /// Retired spelling of `--mcp-fallback-tool-result-max-bytes`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "mcp-tool-result-max-bytes", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_mcp_tool_result_max_bytes: Option<String>,
    /// Retired spelling of `--mcp-trusted-hosts`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "mcp-domain-allowlist", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_mcp_domain_allowlist: Option<String>,
    /// Retired spelling of `--mcp-trusted-hosts-only`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "mcp-domain-allowlist-only-mode", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_mcp_domain_allowlist_only_mode: Option<String>,
    /// Retired spelling of `--callback-retry-backoff-base-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "retry-backoff-base-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_retry_backoff_base_ms: Option<String>,
    /// Retired spelling of `--working-line-reporting-enabled`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "report-plan-enabled", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_report_plan_enabled: Option<String>,
    /// Retired spelling of `--steering-settled-window-seconds`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "steering-settled-ttl-seconds", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_steering_settled_ttl_seconds: Option<String>,
    /// Retired spelling of `--task-persist-estimated-turns-threshold`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "task-register-min-turns", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_task_register_min_turns: Option<String>,
    /// Retired spelling of `--generation-total-timeout-default-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "generation-timeout-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_generation_timeout_ms: Option<String>,
    /// Retired spelling of `--generation-total-timeout-ceiling-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "generation-total-ceiling-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_generation_total_ceiling_ms: Option<String>,
    /// Retired spelling of `--generation-stream-idle-timeout-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "generation-idle-timeout-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_generation_idle_timeout_ms: Option<String>,
    /// Retired spelling of `--generation-graph-step-ceiling`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "generation-recursion-limit", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_generation_recursion_limit: Option<String>,
    /// Retired spelling of `--tool-turn-suggestion-default`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "tool-max-turns-default", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_tool_max_turns_default: Option<String>,
    /// Retired spelling of `--inflight-context-compaction-threshold-bytes`;
    /// using it refuses boot with a pointer to the canonical flag.
    #[arg(long = "context-compaction-max-bytes", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_context_compaction_max_bytes: Option<String>,
    /// Retired spelling of `--inline-compact-enabled`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "context-compaction-enabled", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_context_compaction_enabled: Option<String>,
    #[arg(long = "inflight-context-compaction-enabled", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_inflight_context_compaction_enabled: Option<String>,
    #[arg(long = "inflight-context-compaction-threshold-bytes", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_inflight_context_compaction_threshold_bytes: Option<String>,
    #[arg(long = "inflight-context-compaction-token-threshold", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_inflight_context_compaction_token_threshold: Option<String>,
    #[arg(long = "inflight-context-compaction-keep-messages", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_inflight_context_compaction_keep_messages: Option<String>,
    #[arg(long = "inflight-context-compaction-summary-target-tokens", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_inflight_context_compaction_summary_target_tokens: Option<String>,
    #[arg(long = "inflight-context-compaction-timeout-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_inflight_context_compaction_timeout_ms: Option<String>,
    /// with a pointer to the canonical flag.
    #[arg(long = "langfuse-prompt-name", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_langfuse_prompt_name: Option<String>,
    /// Retired spelling of `--langfuse-prompt-resolution-budget-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "prompt-fetch-budget-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_prompt_fetch_budget_ms: Option<String>,
    /// Per-push bound-tool-count cap across every bound server (>= 1).
    #[arg(long, env = "MCP_TOOLS_MAX_BOUND", default_value_t = 64)]
    pub mcp_tools_max_bound: usize,
    /// Comma-separated hostnames trusted without SSRF address checks.
    #[arg(long, env = "MCP_TRUSTED_HOSTS")]
    pub mcp_trusted_hosts: Option<String>,
    /// `on` admits only allowlisted hosts on MCP connections (default `off`).
    #[arg(long, env = "MCP_TRUSTED_HOSTS_ONLY", default_value = "off")]
    pub mcp_trusted_hosts_only: String,
    /// `on` trusts an actor-enabled server's exact host without the SSRF
    /// address check; ignored in allowlist-only mode (default `on`).
    #[arg(long, env = "MCP_SKIP_SSRF_CHECK_FOR_ACTOR", default_value = "on")]
    pub mcp_skip_ssrf_check_for_actor: String,
    /// Default cap on tool-loop turns per generation attempt (>= 1).
    #[arg(long, env = "TOOL_TURN_SUGGESTION_DEFAULT", default_value_t = 6)]
    pub tool_turn_suggestion_default: u64,
    /// Default for in-flight history compaction beside tool execution when
    /// Envelope `inlineCompact` is omitted (`on` or `off`, default `off`).
    #[arg(long, env = "INLINE_COMPACT_ENABLED", default_value = "off")]
    pub inline_compact_enabled: String,
    /// Estimated transcript token threshold above which in-flight compaction
    /// triggers (> n, default 150000, >= 0).
    #[arg(
        long,
        env = "INLINE_COMPACT_TOKEN_THRESHOLD",
        default_value_t = crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD
    )]
    pub inline_compact_token_threshold: u64,
    /// Minimum number of recent non-system messages kept verbatim when
    /// in-flight compaction runs (>= 1, default 20).
    #[arg(
        long,
        env = "INLINE_COMPACT_KEEP_MESSAGES",
        default_value_t = crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES
    )]
    pub inline_compact_keep_messages: usize,
    /// Target summary token budget for inline compaction (>= 1, default 8000).
    #[arg(
        long,
        env = "INLINE_COMPACT_SUMMARY_TARGET_TOKENS",
        default_value_t = crate::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS
    )]
    pub inline_compact_summary_target_tokens: u64,
    /// Per-check timeout for auxiliary in-flight compaction inference
    /// (ms, >= 100, default 30000).
    #[arg(
        long,
        env = "INLINE_COMPACT_TIMEOUT_MS",
        default_value_t = crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS
    )]
    pub inline_compact_timeout_ms: u64,
    /// Optional inline compaction inference routes as a non-empty JSON array;
    /// when unset, reuses reply inference routing with maxOutputTokens 8000.
    #[arg(long, env = "INLINE_COMPACT_INFERENCE_ROUTING")]
    pub inline_compact_inference_routing: Option<String>,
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
    pub isoquant_api_key: Option<String>,
    pub isoquant_base_url: String,
    /// Per-model Isoquant rates, built-in defaults overlaid with the
    /// operator's explicit entries.
    pub isoquant_pricing: IsoquantPricing,
    pub default_route: InferencePolicy,
    pub effort_default: crate::generation::Effort,
    pub effort_max: crate::generation::Effort,
    pub max_output_tokens: u64,
    pub temperature: f64,
    pub timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub recursion_limit: Option<u64>,
    pub inline_compact_enabled: bool,
    pub inline_compact_token_threshold: u64,
    pub inline_compact_keep_messages: usize,
    pub inline_compact_summary_target_tokens: u64,
    pub inline_compact_timeout_ms: u64,
    pub inline_compact_inference_routing: Option<InferencePolicy>,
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
            compaction_enabled: self.inline_compact_enabled,
            compaction_token_threshold: self.inline_compact_token_threshold,
            compaction_keep_messages: self.inline_compact_keep_messages,
            compaction_summary_target_tokens: self.inline_compact_summary_target_tokens,
            compaction_timeout_ms: self.inline_compact_timeout_ms,
            compaction_inference_routing: self.inline_compact_inference_routing.clone(),
            has_openrouter_key: self
                .openrouter_api_key
                .as_deref()
                .is_some_and(|key| !key.trim().is_empty()),
            has_isoquant_key: self
                .isoquant_api_key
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
            .field(
                "isoquant_api_key",
                &self.isoquant_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("isoquant_base_url", &self.isoquant_base_url)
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
/// The settle-time postprocess feed: when `queue_url` is set, every settle
/// mints one job onto it for the `tessera postprocess` consumer; unset
/// leaves the settle exactly as it was.
#[derive(Clone, Debug, Default)]
pub struct PostprocessConfig {
    pub queue_url: Option<String>,
}

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub concurrency: u64,
    pub stale_envelope_ms: u64,
    pub record_ttl_seconds: u64,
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
    pub tools_guide_name: String,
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
            .field("tools_guide_name", &self.tools_guide_name)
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
            tools_guide_name: DEFAULT_TOOLS_GUIDE_PROMPT_NAME.into(),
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
pub const DEFAULT_TOOLS_GUIDE_PROMPT_NAME: &str = "tessera-tools-guide";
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
    pub postprocess: PostprocessConfig,
}

/// Retired setting names refuse boot with a pointer to the canonical
/// name, like the source `renamed-options.ts`: the old names are not aliases.
/// Retired setting names refuse boot with a pointer to the canonical
/// name, like the source `renamed-options.ts`: the old names are not aliases.
fn reject_renamed_environment() -> Result<(), ConfigError> {
    for (set, old, new) in [
        (
            std::env::var_os("INTAKE_SEEN_TTL_SECONDS").is_some(),
            "INTAKE_SEEN_TTL_SECONDS",
            "MESSAGE_STATE_TTL_SECONDS",
        ),
        (
            std::env::var_os("INTAKE_MAX_BACKLOG").is_some(),
            "INTAKE_MAX_BACKLOG",
            "INTAKE_QUEUE_DEPTH_LIMIT",
        ),
        (
            std::env::var_os("WORKER_CONCURRENCY").is_some(),
            "WORKER_CONCURRENCY",
            "GENERATION_CONCURRENCY",
        ),
        (
            std::env::var_os("STALE_ENVELOPE_MS").is_some(),
            "STALE_ENVELOPE_MS",
            "ENVELOPE_MAX_AGE_MS",
        ),
        (
            std::env::var_os("SQS_QUEUE_URL").is_some(),
            "SQS_QUEUE_URL",
            "ENVELOPE_QUEUE_URL",
        ),
        (
            std::env::var_os("SQS_CLAIM_BUCKET").is_some(),
            "SQS_CLAIM_BUCKET",
            "S3_CLAIM_CHECK_BUCKET",
        ),
        (
            std::env::var_os("SQS_ENDPOINT_URL").is_some(),
            "SQS_ENDPOINT_URL",
            "RUN_SQS_S3_ENDPOINT_URL",
        ),
        (
            std::env::var_os("INFERENCE_ROUTING").is_some(),
            "INFERENCE_ROUTING",
            "GENERATION_INFERENCE_ROUTING",
        ),
        (
            std::env::var_os("SEARCH_TOOL_TIMEOUT_MS").is_some(),
            "SEARCH_TOOL_TIMEOUT_MS",
            "SEARCH_PROVIDER_TIMEOUT_MS",
        ),
        (
            std::env::var_os("SEARCH_TOP_RESULT_COUNT").is_some(),
            "SEARCH_TOP_RESULT_COUNT",
            "SEARCH_MAX_RESULTS",
        ),
        (
            std::env::var_os("SEARCH_PROVIDER_ALLOWLIST").is_some(),
            "SEARCH_PROVIDER_ALLOWLIST",
            "SEARCH_ALLOWED_PROVIDER_ORDER",
        ),
        (
            std::env::var_os("SEARCH_CONTENT_GATE").is_some(),
            "SEARCH_CONTENT_GATE",
            "SEARCH_PAGE_BODIES_ENABLED",
        ),
        (
            std::env::var_os("SEARCH_CONTENT_TOKEN_CEILING").is_some(),
            "SEARCH_CONTENT_TOKEN_CEILING",
            "SEARCH_PAGE_BODY_TOKEN_CEILING",
        ),
        (
            std::env::var_os("FETCH_METHODS").is_some(),
            "FETCH_METHODS",
            "FETCH_EXTRA_METHODS",
        ),
        (
            std::env::var_os("FETCH_BUNDLE_ENABLED").is_some(),
            "FETCH_BUNDLE_ENABLED",
            "FETCH_IMPLICIT_BINDING_ENABLED",
        ),
        (
            std::env::var_os("FETCH_DOMAIN_ALLOWLIST").is_some(),
            "FETCH_DOMAIN_ALLOWLIST",
            "FETCH_HOST_ALLOWLIST",
        ),
        (
            std::env::var_os("FETCH_DOMAIN_ALLOWLIST_MODE").is_some(),
            "FETCH_DOMAIN_ALLOWLIST_MODE",
            "FETCH_HOST_ALLOWLIST_ONLY",
        ),
        (
            std::env::var_os("FETCH_DOMAIN_BLOCKLIST").is_some(),
            "FETCH_DOMAIN_BLOCKLIST",
            "FETCH_HOST_BLOCKLIST",
        ),
        (
            std::env::var_os("MCP_SERVERS_JSON").is_some(),
            "MCP_SERVERS_JSON",
            "MCP_SERVER_REGISTRY_JSON",
        ),
        (
            std::env::var_os("MCP_ENVELOPE_SERVERS").is_some(),
            "MCP_ENVELOPE_SERVERS",
            "MCP_INLINE_SERVERS_ENABLED",
        ),
        (
            std::env::var_os("MCP_TOOL_TIMEOUT_MS").is_some(),
            "MCP_TOOL_TIMEOUT_MS",
            "MCP_OPERATION_TIMEOUT_MS",
        ),
        (
            std::env::var_os("MCP_TOOL_CACHE_TTL_MS").is_some(),
            "MCP_TOOL_CACHE_TTL_MS",
            "MCP_TOOL_CATALOG_TTL_MS",
        ),
        (
            std::env::var_os("MCP_TOOL_RESULT_MAX_BYTES").is_some(),
            "MCP_TOOL_RESULT_MAX_BYTES",
            "MCP_FALLBACK_TOOL_RESULT_MAX_BYTES",
        ),
        (
            std::env::var_os("MCP_DOMAIN_ALLOWLIST").is_some(),
            "MCP_DOMAIN_ALLOWLIST",
            "MCP_TRUSTED_HOSTS",
        ),
        (
            std::env::var_os("MCP_DOMAIN_ALLOWLIST_ONLY_MODE").is_some(),
            "MCP_DOMAIN_ALLOWLIST_ONLY_MODE",
            "MCP_TRUSTED_HOSTS_ONLY",
        ),
        (
            std::env::var_os("RETRY_BACKOFF_BASE_MS").is_some(),
            "RETRY_BACKOFF_BASE_MS",
            "CALLBACK_RETRY_BACKOFF_BASE_MS",
        ),
        (
            std::env::var_os("REPORT_PLAN_ENABLED").is_some(),
            "REPORT_PLAN_ENABLED",
            "WORKING_LINE_REPORTING_ENABLED",
        ),
        (
            std::env::var_os("STEERING_SETTLED_TTL_SECONDS").is_some(),
            "STEERING_SETTLED_TTL_SECONDS",
            "STEERING_SETTLED_WINDOW_SECONDS",
        ),
        (
            std::env::var_os("TASK_REGISTER_MIN_TURNS").is_some(),
            "TASK_REGISTER_MIN_TURNS",
            "TASK_PERSIST_ESTIMATED_TURNS_THRESHOLD",
        ),
        (
            std::env::var_os("GENERATION_TIMEOUT_MS").is_some(),
            "GENERATION_TIMEOUT_MS",
            "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS",
        ),
        (
            std::env::var_os("GENERATION_TOTAL_CEILING_MS").is_some(),
            "GENERATION_TOTAL_CEILING_MS",
            "GENERATION_TOTAL_TIMEOUT_CEILING_MS",
        ),
        (
            std::env::var_os("GENERATION_IDLE_TIMEOUT_MS").is_some(),
            "GENERATION_IDLE_TIMEOUT_MS",
            "GENERATION_STREAM_IDLE_TIMEOUT_MS",
        ),
        (
            std::env::var_os("GENERATION_RECURSION_LIMIT").is_some(),
            "GENERATION_RECURSION_LIMIT",
            "GENERATION_GRAPH_STEP_CEILING",
        ),
        (
            std::env::var_os("TOOL_MAX_TURNS_DEFAULT").is_some(),
            "TOOL_MAX_TURNS_DEFAULT",
            "TOOL_TURN_SUGGESTION_DEFAULT",
        ),
        (
            std::env::var_os("LANGFUSE_PROMPT_NAME").is_some(),
            "LANGFUSE_PROMPT_NAME",
            "LANGFUSE_CORE_PROMPT_NAME",
        ),
        (
            std::env::var_os("PROMPT_FETCH_BUDGET_MS").is_some(),
            "PROMPT_FETCH_BUDGET_MS",
            "LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS",
        ),
        (
            std::env::var_os("CONTEXT_COMPACTION_MAX_BYTES").is_some(),
            "CONTEXT_COMPACTION_MAX_BYTES",
            "INLINE_COMPACT_TOKEN_THRESHOLD",
        ),
        (
            std::env::var_os("INFLIGHT_CONTEXT_COMPACTION_ENABLED").is_some(),
            "INFLIGHT_CONTEXT_COMPACTION_ENABLED",
            "INLINE_COMPACT_ENABLED",
        ),
        (
            std::env::var_os("INFLIGHT_CONTEXT_COMPACTION_THRESHOLD_BYTES").is_some(),
            "INFLIGHT_CONTEXT_COMPACTION_THRESHOLD_BYTES",
            "INLINE_COMPACT_TOKEN_THRESHOLD",
        ),
        (
            std::env::var_os("INFLIGHT_CONTEXT_COMPACTION_TOKEN_THRESHOLD").is_some(),
            "INFLIGHT_CONTEXT_COMPACTION_TOKEN_THRESHOLD",
            "INLINE_COMPACT_TOKEN_THRESHOLD",
        ),
        (
            std::env::var_os("INFLIGHT_CONTEXT_COMPACTION_KEEP_MESSAGES").is_some(),
            "INFLIGHT_CONTEXT_COMPACTION_KEEP_MESSAGES",
            "INLINE_COMPACT_KEEP_MESSAGES",
        ),
        (
            std::env::var_os("INFLIGHT_CONTEXT_COMPACTION_SUMMARY_TARGET_TOKENS").is_some(),
            "INFLIGHT_CONTEXT_COMPACTION_SUMMARY_TARGET_TOKENS",
            "INLINE_COMPACT_SUMMARY_TARGET_TOKENS",
        ),
        (
            std::env::var_os("INFLIGHT_CONTEXT_COMPACTION_TIMEOUT_MS").is_some(),
            "INFLIGHT_CONTEXT_COMPACTION_TIMEOUT_MS",
            "INLINE_COMPACT_TIMEOUT_MS",
        ),
    ] {
        if set {
            return Err(invalid(format!("{old} was renamed; use {new} instead")));
        }
    }
    Ok(())
}

/// Retired flag spellings refuse boot with a pointer to the canonical flag.
/// Each retired spelling is a hidden clap stub so the error names the
/// replacement instead of surfacing as an unexpected argument.
fn reject_renamed_flags(args: &RunArgs) -> Result<(), ConfigError> {
    for (sight, old, new) in [
        (
            args.retired_intake_seen_ttl_seconds.is_some(),
            "--seen-ttl-seconds",
            "--message-state-ttl-seconds",
        ),
        (
            args.retired_intake_max_backlog.is_some(),
            "--max-backlog",
            "--intake-queue-depth-limit",
        ),
        (
            args.retired_worker_concurrency.is_some(),
            "--worker-concurrency",
            "--generation-concurrency",
        ),
        (
            args.retired_stale_envelope_ms.is_some(),
            "--stale-envelope-ms",
            "--envelope-max-age-ms",
        ),
        (
            args.retired_sqs_queue_url.is_some(),
            "--sqs-queue-url",
            "--envelope-queue-url",
        ),
        (
            args.retired_sqs_claim_bucket.is_some(),
            "--sqs-claim-bucket",
            "--s3-claim-check-bucket",
        ),
        (
            args.retired_sqs_endpoint_url.is_some(),
            "--sqs-endpoint-url",
            "--run-sqs-s3-endpoint-url",
        ),
        (
            args.retired_inference_routing.is_some(),
            "--inference-routing",
            "--generation-inference-routing",
        ),
        (
            args.retired_search_tool_timeout_ms.is_some(),
            "--search-tool-timeout-ms",
            "--search-provider-timeout-ms",
        ),
        (
            args.retired_search_top_result_count.is_some(),
            "--search-top-result-count",
            "--search-max-results",
        ),
        (
            args.retired_search_provider_allowlist.is_some(),
            "--search-provider-allowlist",
            "--search-allowed-provider-order",
        ),
        (
            args.retired_search_content_gate.is_some(),
            "--search-content-gate",
            "--search-page-bodies-enabled",
        ),
        (
            args.retired_search_content_token_ceiling.is_some(),
            "--search-content-token-ceiling",
            "--search-page-body-token-ceiling",
        ),
        (
            args.retired_fetch_methods.is_some(),
            "--fetch-methods",
            "--fetch-extra-methods",
        ),
        (
            args.retired_fetch_bundle_enabled.is_some(),
            "--fetch-bundle-enabled",
            "--fetch-implicit-binding-enabled",
        ),
        (
            args.retired_fetch_domain_allowlist.is_some(),
            "--fetch-domain-allowlist",
            "--fetch-host-allowlist",
        ),
        (
            args.retired_fetch_domain_allowlist_mode.is_some(),
            "--fetch-domain-allowlist-mode",
            "--fetch-host-allowlist-only",
        ),
        (
            args.retired_fetch_domain_blocklist.is_some(),
            "--fetch-domain-blocklist",
            "--fetch-host-blocklist",
        ),
        (
            args.retired_mcp_servers_json.is_some(),
            "--mcp-servers-json",
            "--mcp-server-registry-json",
        ),
        (
            args.retired_mcp_envelope_servers.is_some(),
            "--mcp-envelope-servers",
            "--mcp-inline-servers-enabled",
        ),
        (
            args.retired_mcp_tool_timeout_ms.is_some(),
            "--mcp-tool-timeout-ms",
            "--mcp-operation-timeout-ms",
        ),
        (
            args.retired_mcp_tool_cache_ttl_ms.is_some(),
            "--mcp-tool-cache-ttl-ms",
            "--mcp-tool-catalog-ttl-ms",
        ),
        (
            args.retired_mcp_tool_result_max_bytes.is_some(),
            "--mcp-tool-result-max-bytes",
            "--mcp-fallback-tool-result-max-bytes",
        ),
        (
            args.retired_mcp_domain_allowlist.is_some(),
            "--mcp-domain-allowlist",
            "--mcp-trusted-hosts",
        ),
        (
            args.retired_mcp_domain_allowlist_only_mode.is_some(),
            "--mcp-domain-allowlist-only-mode",
            "--mcp-trusted-hosts-only",
        ),
        (
            args.retired_retry_backoff_base_ms.is_some(),
            "--retry-backoff-base-ms",
            "--callback-retry-backoff-base-ms",
        ),
        (
            args.retired_report_plan_enabled.is_some(),
            "--report-plan-enabled",
            "--working-line-reporting-enabled",
        ),
        (
            args.retired_steering_settled_ttl_seconds.is_some(),
            "--steering-settled-ttl-seconds",
            "--steering-settled-window-seconds",
        ),
        (
            args.retired_task_register_min_turns.is_some(),
            "--task-register-min-turns",
            "--task-persist-estimated-turns-threshold",
        ),
        (
            args.retired_generation_timeout_ms.is_some(),
            "--generation-timeout-ms",
            "--generation-total-timeout-default-ms",
        ),
        (
            args.retired_generation_total_ceiling_ms.is_some(),
            "--generation-total-ceiling-ms",
            "--generation-total-timeout-ceiling-ms",
        ),
        (
            args.retired_generation_idle_timeout_ms.is_some(),
            "--generation-idle-timeout-ms",
            "--generation-stream-idle-timeout-ms",
        ),
        (
            args.retired_generation_recursion_limit.is_some(),
            "--generation-recursion-limit",
            "--generation-graph-step-ceiling",
        ),
        (
            args.retired_tool_max_turns_default.is_some(),
            "--tool-max-turns-default",
            "--tool-turn-suggestion-default",
        ),
        (
            args.retired_context_compaction_max_bytes.is_some(),
            "--context-compaction-max-bytes",
            "--inline-compact-token-threshold",
        ),
        (
            args.retired_context_compaction_enabled.is_some(),
            "--context-compaction-enabled",
            "--inline-compact-enabled",
        ),
        (
            args.retired_inflight_context_compaction_enabled.is_some(),
            "--inflight-context-compaction-enabled",
            "--inline-compact-enabled",
        ),
        (
            args.retired_inflight_context_compaction_threshold_bytes
                .is_some(),
            "--inflight-context-compaction-threshold-bytes",
            "--inline-compact-token-threshold",
        ),
        (
            args.retired_inflight_context_compaction_token_threshold
                .is_some(),
            "--inflight-context-compaction-token-threshold",
            "--inline-compact-token-threshold",
        ),
        (
            args.retired_inflight_context_compaction_keep_messages
                .is_some(),
            "--inflight-context-compaction-keep-messages",
            "--inline-compact-keep-messages",
        ),
        (
            args.retired_inflight_context_compaction_summary_target_tokens
                .is_some(),
            "--inflight-context-compaction-summary-target-tokens",
            "--inline-compact-summary-target-tokens",
        ),
        (
            args.retired_inflight_context_compaction_timeout_ms
                .is_some(),
            "--inflight-context-compaction-timeout-ms",
            "--inline-compact-timeout-ms",
        ),
        (
            args.retired_langfuse_prompt_name.is_some(),
            "--langfuse-prompt-name",
            "--langfuse-core-prompt-name",
        ),
        (
            args.retired_prompt_fetch_budget_ms.is_some(),
            "--prompt-fetch-budget-ms",
            "--langfuse-prompt-resolution-budget-ms",
        ),
    ] {
        if sight {
            return Err(invalid(format!("{old} was renamed; use {new} instead")));
        }
    }
    Ok(())
}

/// Settings the operator vocabulary removed outright refuse boot with the
/// migration pointer, like the source `parseConfig` guard.
fn reject_retired_settings() -> Result<(), ConfigError> {
    for (setting, replacement) in [
        (
            "SEARCH_MAX_ROUNDS_DEFAULT",
            "use --tool-turn-suggestion-default / TOOL_TURN_SUGGESTION_DEFAULT",
        ),
        (
            "SEARCH_MAX_ROUNDS_HARD_CAP",
            "the hard cap was removed; generation.maxTurn is an advisory suggestion",
        ),
        (
            "REPORT_PLAN_MIN_TURNS",
            "working-lines reporting is estimate-independent; use --working-line-reporting-enabled / WORKING_LINE_REPORTING_ENABLED",
        ),
        (
            "TASK_REGISTER_MIN_ROUNDS",
            "use --task-persist-estimated-turns-threshold / TASK_PERSIST_ESTIMATED_TURNS_THRESHOLD",
        ),
        (
            "TASK_JOIN_ENABLED",
            "remove TASK_JOIN_ENABLED; Redis task registration is always enabled",
        ),
        (
            "MCP_BUNDLE_ENABLED",
            "use --fetch-implicit-binding-enabled / FETCH_IMPLICIT_BINDING_ENABLED",
        ),
    ] {
        if std::env::var_os(setting).is_some() {
            return Err(invalid(format!(
                "unknown retired setting {setting}; {replacement}"
            )));
        }
    }
    Ok(())
}

fn present(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|v| !v.trim().is_empty())
}

impl RunConfig {
    pub fn from_args(args: &RunArgs) -> Result<Self, ConfigError> {
        reject_renamed_environment()?;
        reject_retired_settings()?;
        reject_renamed_flags(args)?;
        let keys = parse_intake_keys("INTAKE_KEYS_JSON", args.keys_json.as_deref())?;
        let queue_url = present(&args.envelope_queue_url)
            .ok_or_else(|| ConfigError::Missing("ENVELOPE_QUEUE_URL".into()))?
            .to_owned();
        if !https_or_loopback_http(&queue_url) {
            return Err(invalid(
                "ENVELOPE_QUEUE_URL must be https (loopback http allowed)",
            ));
        }
        let claim_bucket = present(&args.s3_claim_check_bucket).map(str::to_owned);
        if let Some(bucket) = &claim_bucket
            && !is_bucket_name(bucket)
        {
            return Err(invalid(
                "S3_CLAIM_CHECK_BUCKET must be a bucket name, not a URL or path",
            ));
        }
        let endpoint_url = present(&args.run_sqs_s3_endpoint_url).map(str::to_owned);
        if let Some(endpoint) = &endpoint_url
            && url::Url::parse(endpoint).is_err()
        {
            return Err(invalid("RUN_SQS_S3_ENDPOINT_URL must be a URL"));
        }
        let postprocess_queue_url = present(&args.postprocess_queue_url).map(str::to_owned);
        if let Some(queue) = &postprocess_queue_url
            && !https_or_loopback_http(queue)
        {
            return Err(invalid(
                "POSTPROCESS_QUEUE_URL must be https (loopback http allowed)",
            ));
        }
        if args.message_state_ttl_seconds < 1 {
            return Err(invalid("MESSAGE_STATE_TTL_SECONDS must be at least 1"));
        }
        if args.generation_concurrency < 1 {
            return Err(invalid("GENERATION_CONCURRENCY must be at least 1"));
        }
        if args.envelope_max_age_ms <= STALE_ENVELOPE_FLOOR_MS {
            return Err(invalid(format!(
                "ENVELOPE_MAX_AGE_MS must be greater than {STALE_ENVELOPE_FLOOR_MS}"
            )));
        }
        let outlet = parse_outlet(args)?;
        if args.steering_settled_window_seconds < 1 {
            return Err(invalid(
                "STEERING_SETTLED_WINDOW_SECONDS must be at least 1",
            ));
        }
        if args.steering_max_text_bytes < 1 {
            return Err(invalid("STEERING_MAX_TEXT_BYTES must be at least 1"));
        }
        if args.generation_total_timeout_ceiling_ms < 100 {
            return Err(invalid(
                "GENERATION_TOTAL_TIMEOUT_CEILING_MS must be at least 100",
            ));
        }
        if args.context_idle_ttl_seconds < 1 {
            return Err(invalid("CONTEXT_IDLE_TTL_SECONDS must be at least 1"));
        }
        if args.task_persist_estimated_turns_threshold < 1 {
            return Err(invalid(
                "TASK_PERSIST_ESTIMATED_TURNS_THRESHOLD must be at least 1",
            ));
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
        // Legacy `--openrouter-*` inputs feed the canonical knobs when the
        // canonical flag/env is unset, and name themselves in errors — like
        // the source, the canonical spelling wins when both are set.
        let effort_default_opt = args
            .generation_effort_default
            .or(args.openrouter_effort_default)
            .unwrap_or(crate::generation::Effort::Low);
        let effort_max_opt = args
            .generation_effort_max
            .or(args.openrouter_effort_max)
            .unwrap_or(crate::generation::Effort::Max);
        let (max_output_tokens_opt, max_output_tokens_source) = match (
            args.generation_max_output_tokens,
            args.openrouter_max_output_tokens,
        ) {
            (Some(v), _) => (v, "GENERATION_MAX_OUTPUT_TOKENS"),
            (None, Some(v)) => (v, "OPENROUTER_MAX_OUTPUT_TOKENS"),
            (None, None) => (4096, "GENERATION_MAX_OUTPUT_TOKENS"),
        };
        let (temperature_opt, temperature_source) =
            match (args.generation_temperature, args.openrouter_temperature) {
                (Some(v), _) => (v, "GENERATION_TEMPERATURE"),
                (None, Some(v)) => (v, "OPENROUTER_TEMPERATURE"),
                (None, None) => (0.9, "GENERATION_TEMPERATURE"),
            };
        let generation_total_timeout_default_ms = args.generation_total_timeout_default_ms;
        if generation_total_timeout_default_ms < 100 {
            return Err(invalid(
                "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS must be at least 100",
            ));
        }
        if generation_total_timeout_default_ms >= args.generation_total_timeout_ceiling_ms {
            return Err(invalid(format!(
                "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS ({generation_total_timeout_default_ms}) must be below GENERATION_TOTAL_TIMEOUT_CEILING_MS ({}) so a silent push settles inside its ceiling",
                args.generation_total_timeout_ceiling_ms
            )));
        }
        if args.generation_stream_idle_timeout_ms < 100 {
            return Err(invalid(
                "GENERATION_STREAM_IDLE_TIMEOUT_MS must be at least 100",
            ));
        }
        if let Some(ceiling) = args.generation_graph_step_ceiling
            && ceiling < crate::generation::RECURSION_FLOOR
        {
            return Err(invalid(format!(
                "GENERATION_GRAPH_STEP_CEILING ({ceiling}) must cover the fixed graph recursion floor ({})",
                crate::generation::RECURSION_FLOOR
            )));
        }
        if max_output_tokens_opt < 1 {
            return Err(invalid(format!(
                "{max_output_tokens_source} must be at least 1"
            )));
        }
        if !temperature_opt.is_finite() || !(0.0..=2.0).contains(&temperature_opt) {
            return Err(invalid(format!(
                "{temperature_source} must be between 0 and 2"
            )));
        }

        let search = parse_search_config(args)?;
        let fetch = parse_fetch_config(args, search.tool_timeout_ms)?;
        let hold_deadline_ms =
            heartbeat_stop_bound_ms(args.generation_total_timeout_ceiling_ms, &outlet);
        let shutdown_grace_ms = args.shutdown_grace_ms.unwrap_or(hold_deadline_ms);
        if shutdown_grace_ms < hold_deadline_ms {
            return Err(invalid(format!(
                "SHUTDOWN_GRACE_MS ({shutdown_grace_ms}) must be at least the heartbeat hold's stop bound ({hold_deadline_ms} = GENERATION_TOTAL_TIMEOUT_CEILING_MS + the worst outlet ladder + {RECLAIM_SAFETY_MARGIN_MS}); a shorter grace cancels attempts that could still settle"
            )));
        }
        let max_backlog = match args.intake_queue_depth_limit {
            Some(0) => return Err(invalid("INTAKE_QUEUE_DEPTH_LIMIT must be at least 1")),
            Some(explicit) => explicit,
            None => {
                intake_max_backlog_default(args.generation_concurrency, args.envelope_max_age_ms)
            }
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
        let default_route = match present(&args.generation_inference_routing) {
            Some(raw) => parse_inference_routing(raw)?,
            None => {
                if args.openrouter_model.trim().is_empty() {
                    return Err(invalid("OPENROUTER_MODEL must not be empty"));
                }
                openrouter_only(args.openrouter_model.trim())
            }
        };
        if url::Url::parse(&args.isoquant_base_url).is_err() {
            return Err(invalid("ISOQUANT_BASE_URL must be a URL"));
        }
        let isoquant_pricing = parse_isoquant_pricing(args.isoquant_pricing.as_deref())?;
        // Every default-policy leg needs its key up front: boot without one
        // would only fail per push. Refuse here instead, before serving
        // anything. Per-push policies re-check at intake.
        let openrouter_api_key = present(&args.openrouter_api_key).map(str::to_owned);
        let isoquant_api_key = present(&args.isoquant_api_key).map(str::to_owned);
        if let Some(missing) = missing_route_credential(
            &default_route,
            openrouter_api_key.as_deref(),
            isoquant_api_key.as_deref(),
        ) {
            let flag = if missing.starts_with("ISOQUANT") {
                "isoquantApiKey"
            } else {
                "openrouterApiKey"
            };
            return Err(ConfigError::Missing(format!(
                "missing required configuration: {flag} ({missing})"
            )));
        }
        let reply_defaults = crate::envelope::InferenceSettingsDefaults {
            effort_default: effort_default_opt,
            effort_max: effort_max_opt,
            max_output_tokens: max_output_tokens_opt,
            temperature: temperature_opt,
        };
        if let Some(issue) = crate::envelope::incompatible_effort_for(&default_route, |route| {
            crate::envelope::resolve_route_settings(route, None, None, None, reply_defaults).effort
        }) {
            return Err(invalid(issue));
        }
        let inline_compact_enabled =
            on_off("INLINE_COMPACT_ENABLED", &args.inline_compact_enabled)?;
        if args.inline_compact_keep_messages < 1 {
            return Err(invalid("INLINE_COMPACT_KEEP_MESSAGES must be at least 1"));
        }
        if args.inline_compact_summary_target_tokens < 1 {
            return Err(invalid(
                "INLINE_COMPACT_SUMMARY_TARGET_TOKENS must be at least 1",
            ));
        }
        if args.inline_compact_summary_target_tokens > u64::MAX / crate::generation::BYTES_PER_TOKEN
        {
            return Err(invalid(
                "INLINE_COMPACT_SUMMARY_TARGET_TOKENS exceeds the summary byte ceiling",
            ));
        }
        if args.inline_compact_timeout_ms < 100 {
            return Err(invalid("INLINE_COMPACT_TIMEOUT_MS must be at least 100"));
        }
        let inline_compact_inference_routing = match present(&args.inline_compact_inference_routing)
        {
            Some(raw) => {
                let value: serde_json::Value = serde_json::from_str(raw).map_err(|_| {
                    invalid(
                        "INLINE_COMPACT_INFERENCE_ROUTING must be a non-empty JSON array of inference routes",
                    )
                })?;
                let policy = crate::envelope::parse_inference_policy(&value).map_err(|_| {
                    invalid(
                        "INLINE_COMPACT_INFERENCE_ROUTING must be a non-empty JSON array of inference routes",
                    )
                })?;
                if let Some(missing) = missing_route_credential(
                    &policy,
                    openrouter_api_key.as_deref(),
                    isoquant_api_key.as_deref(),
                ) {
                    let flag = if missing.starts_with("ISOQUANT") {
                        "isoquantApiKey"
                    } else {
                        "openrouterApiKey"
                    };
                    return Err(ConfigError::Missing(format!(
                        "missing required configuration: {flag} ({missing})"
                    )));
                }
                if let Some(issue) = crate::envelope::incompatible_effort_for(&policy, |route| {
                    crate::envelope::resolve_compaction_route_settings(route).effort
                }) {
                    return Err(invalid(issue));
                }
                if let Some(issue) = crate::envelope::compaction_output_budget_issue(
                    "INLINE_COMPACT_INFERENCE_ROUTING",
                    &policy,
                    args.inline_compact_summary_target_tokens,
                    "INLINE_COMPACT_SUMMARY_TARGET_TOKENS",
                ) {
                    return Err(invalid(issue));
                }
                Some(policy)
            }
            None => None,
        };
        Ok(Self {
            intake: IntakeConfig {
                port: args.port,
                keys,
                body_warn_bytes: args.body_warn_bytes,
                seen_ttl_seconds: args.message_state_ttl_seconds,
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
                isoquant_api_key,
                isoquant_base_url: args.isoquant_base_url.clone(),
                isoquant_pricing,
                default_route,
                effort_default: effort_default_opt,
                effort_max: effort_max_opt,
                max_output_tokens: max_output_tokens_opt,
                temperature: temperature_opt,
                timeout_ms: generation_total_timeout_default_ms,
                idle_timeout_ms: args.generation_stream_idle_timeout_ms,
                recursion_limit: args.generation_graph_step_ceiling,
                inline_compact_enabled,
                inline_compact_token_threshold: args.inline_compact_token_threshold,
                inline_compact_keep_messages: args.inline_compact_keep_messages,
                inline_compact_summary_target_tokens: args.inline_compact_summary_target_tokens,
                inline_compact_timeout_ms: args.inline_compact_timeout_ms,
                inline_compact_inference_routing,
            },
            search,
            fetch,
            outlet,
            langfuse: parse_langfuse(args)?,
            steering: SteeringKnobs {
                settled_window_seconds: args.steering_settled_window_seconds,
                record_ttl_seconds: args.message_state_ttl_seconds,
                max_text_bytes: args.steering_max_text_bytes,
            },
            worker: WorkerConfig {
                concurrency: args.generation_concurrency,
                stale_envelope_ms: args.envelope_max_age_ms,
                record_ttl_seconds: args.message_state_ttl_seconds,
                generation_total_ceiling_ms: args.generation_total_timeout_ceiling_ms,
                hold_deadline_ms,
                shutdown_grace_ms,
                context_idle_ttl_seconds: args.context_idle_ttl_seconds,
                task_register_min_turns: args.task_persist_estimated_turns_threshold,
                task_description_max_bytes: args.task_description_max_bytes,
                task_entry_ttl_seconds: task_entry_ttl(args),
                task_list_max: args.task_list_max,
            },
            mcp: parse_mcp(args)?,
            postprocess: PostprocessConfig {
                queue_url: postprocess_queue_url,
            },
        })
    }
}

/// The MCP registry plus knobs. The registry parses strictly (stdio refused,
/// unknown keys rejected, pins validated); the knobs carry operator floors.
fn parse_mcp(args: &RunArgs) -> Result<crate::generation::mcp::McpConfig, ConfigError> {
    use crate::generation::mcp::McpConfig;
    let mut config = McpConfig::from_env(args.mcp_server_registry_json.as_deref(), &|name| {
        std::env::var(name).ok()
    })
    .map_err(|e| invalid(e.0))?;
    config.envelope_servers = on_off(
        "MCP_INLINE_SERVERS_ENABLED",
        &args.mcp_inline_servers_enabled,
    )?;
    config.tool_result_shrink_enabled = parse_on_off(
        "TOOL_RESULT_SHRINK_ENABLED",
        &args.tool_result_shrink_enabled,
    )?;
    config.tool_cache_ttl_ms = match args.mcp_tool_catalog_ttl_ms {
        Some(ttl) if ttl < 1_000 => {
            return Err(invalid("MCP_TOOL_CATALOG_TTL_MS must be at least 1000"));
        }
        Some(ttl) => ttl,
        None => crate::generation::mcp::DEFAULT_TOOL_CACHE_TTL_MS,
    };
    if args.mcp_operation_timeout_ms < 100 {
        return Err(invalid("MCP_OPERATION_TIMEOUT_MS must be at least 100"));
    }
    config.tool_timeout_ms = args.mcp_operation_timeout_ms;
    if args.mcp_fallback_tool_result_max_bytes < 1024 {
        return Err(invalid(
            "MCP_FALLBACK_TOOL_RESULT_MAX_BYTES must be at least 1024",
        ));
    }
    config.tool_result_max_bytes = args.mcp_fallback_tool_result_max_bytes;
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
    if config.tools_max_per_server > config.tools_max_bound {
        return Err(invalid(format!(
            "MCP_TOOLS_MAX_PER_SERVER ({}) must be <= MCP_TOOLS_MAX_BOUND ({})",
            config.tools_max_per_server, config.tools_max_bound
        )));
    }
    config.domain_allowlist = args
        .mcp_trusted_hosts
        .as_deref()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|host| !host.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    config.allowlist_only = on_off("MCP_TRUSTED_HOSTS_ONLY", &args.mcp_trusted_hosts_only)?;
    if config.allowlist_only && config.domain_allowlist.is_empty() {
        return Err(invalid(
            "MCP_TRUSTED_HOSTS_ONLY is on but MCP_TRUSTED_HOSTS is empty — allowlist-only mode needs a non-empty list",
        ));
    }
    config.skip_ssrf_check_for_actor = on_off(
        "MCP_SKIP_SSRF_CHECK_FOR_ACTOR",
        &args.mcp_skip_ssrf_check_for_actor,
    )?;
    if args.tool_turn_suggestion_default < 1 {
        return Err(invalid("TOOL_TURN_SUGGESTION_DEFAULT must be at least 1"));
    }
    config.tool_max_turns = args.tool_turn_suggestion_default;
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
    let floor = task_entry_ttl_floor(args.generation_total_timeout_ceiling_ms);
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
    if args.callback_retry_backoff_base_ms < 10 {
        return Err(invalid(
            "CALLBACK_RETRY_BACKOFF_BASE_MS must be at least 10",
        ));
    }
    Ok(OutletConfig {
        callback_url,
        callback_secret,
        attempts: args.callback_attempts,
        attempt_timeout: Duration::from_millis(args.callback_timeout_ms),
        backoff_base: Duration::from_millis(args.callback_retry_backoff_base_ms),
        report_plan_enabled: on_off(
            "WORKING_LINE_REPORTING_ENABLED",
            &args.working_line_reporting_enabled,
        )?,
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
        &args.langfuse_core_prompt_name,
        "LANGFUSE_CORE_PROMPT_NAME",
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
    let tools_guide_name = prompt_name(
        &args.langfuse_tools_guide_prompt_name,
        "LANGFUSE_TOOLS_GUIDE_PROMPT_NAME",
        DEFAULT_TOOLS_GUIDE_PROMPT_NAME,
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
    if args.langfuse_prompt_resolution_budget_ms < 100 {
        return Err(invalid(
            "LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS must be at least 100",
        ));
    }
    Ok(LangfuseConfig {
        credentials,
        base_url,
        environment: present(&args.langfuse_environment).map(str::to_owned),
        mask_ambient,
        core_name,
        identity_name,
        persona_name,
        tools_guide_name,
        prompt_label,
        fetch_budget: Duration::from_millis(args.langfuse_prompt_resolution_budget_ms),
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
    if args.search_provider_timeout_ms < 100 {
        return Err(invalid("SEARCH_PROVIDER_TIMEOUT_MS must be at least 100"));
    }
    if args.search_max_results < 1 {
        return Err(invalid("SEARCH_MAX_RESULTS must be at least 1"));
    }
    let provider_allowlist = parse_identifier_list(
        "SEARCH_ALLOWED_PROVIDER_ORDER",
        args.search_allowed_provider_order.as_deref(),
        crate::generation::search::IMPLEMENTED_PROVIDERS,
    )?;
    let content_gate = parse_on_off(
        "SEARCH_PAGE_BODIES_ENABLED",
        &args.search_page_bodies_enabled,
    )?;
    if args
        .search_page_body_token_ceiling
        .is_some_and(|ceiling| ceiling < 1)
    {
        return Err(invalid("SEARCH_CONTENT_TOKEN_CEILING must be at least 1"));
    }
    Ok(crate::generation::SearchConfig {
        tool_timeout_ms: args.search_provider_timeout_ms,
        top_result_count: args.search_max_results as usize,
        provider_allowlist,
        content_gate,
        content_token_ceiling: args.search_page_body_token_ceiling,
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
    search_provider_timeout_ms: u64,
) -> Result<crate::generation::FetchConfig, ConfigError> {
    let bundle_enabled = parse_on_off(
        "FETCH_IMPLICIT_BINDING_ENABLED",
        &args.fetch_implicit_binding_enabled,
    )?;
    let methods = parse_identifier_list(
        "FETCH_EXTRA_METHODS",
        args.fetch_extra_methods.as_deref(),
        &["POST", "PUT", "DELETE"],
    )?;
    if args.fetch_timeout_ms < 100 {
        return Err(invalid("FETCH_TIMEOUT_MS must be at least 100"));
    }
    if args.fetch_timeout_ms >= search_provider_timeout_ms {
        return Err(invalid(format!(
            "FETCH_TIMEOUT_MS ({}) must be under SEARCH_PROVIDER_TIMEOUT_MS ({search_provider_timeout_ms}) — an HTTP timeout lands as the request's own Error observation, never the tool watchdog's cut",
            args.fetch_timeout_ms
        )));
    }
    if args.fetch_max_response_bytes < 1024 {
        return Err(invalid("FETCH_MAX_RESPONSE_BYTES must be at least 1024"));
    }
    if args.fetch_shrink_threshold_bytes < 11 {
        return Err(invalid("FETCH_SHRINK_THRESHOLD_BYTES must be at least 11"));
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
        shrink_threshold_bytes: args.fetch_shrink_threshold_bytes,
        domain_blocklist: parse_hostname_list(
            "FETCH_HOST_BLOCKLIST",
            args.fetch_host_blocklist.as_deref(),
        )?,
        domain_allowlist: parse_hostname_list(
            "FETCH_HOST_ALLOWLIST",
            args.fetch_host_allowlist.as_deref(),
        )?,
        domain_allowlist_mode: parse_on_off(
            "FETCH_HOST_ALLOWLIST_ONLY",
            &args.fetch_host_allowlist_only,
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
    const WANT: &str =
        "GENERATION_INFERENCE_ROUTING must be a non-empty JSON array of inference routes";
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
