//! Operator CLI and environment knob definitions (`WorkerArgs`).

use super::{
    DEFAULT_CONTEXT_TABLE_NAME, DEFAULT_ISOQUANT_BASE_URL, DEFAULT_LIVE_PUSH_ALLOWED_HOSTS,
    DEFAULT_OPENROUTER_MODEL, DEFAULT_WORKER_HEALTH_PORT, DEV_REDIS_URI,
};
use crate::keys::DEFAULT_KEY_PREFIX;
use tessera_core::types::DEFAULT_SEEN_TTL_SECONDS;

#[derive(Debug, Clone, clap::Args)]
pub struct WorkerArgs {
    /// Port for the minimal TCP `/healthz` and `/readyz` probe; 0 disables it.
    #[arg(long, env = "WORKER_HEALTH_PORT", default_value_t = DEFAULT_WORKER_HEALTH_PORT)]
    pub health_port: u16,
    /// How long a committed generationId absorbs retries.
    #[arg(long, env = "MESSAGE_STATE_TTL_SECONDS", default_value_t = DEFAULT_SEEN_TTL_SECONDS)]
    pub message_state_ttl_seconds: u64,
    #[arg(long, env = "GENERATION_CONCURRENCY", default_value_t = 4)]
    pub generation_concurrency: u64,
    #[arg(long, env = "ENVELOPE_MAX_AGE_MS", default_value_t = 120_000)]
    pub envelope_max_age_ms: u64,
    #[arg(long, env = "ENVELOPE_QUEUE_URL")]
    pub envelope_queue_url: Option<String>,
    /// Bucket for envelopes over the SQS inline bound; unset disables the claim-check.
    #[arg(long, env = "S3_CLAIM_CHECK_BUCKET")]
    pub s3_claim_check_bucket: Option<String>,
    /// Endpoint override for SQS, S3 and DynamoDB (LocalStack).
    #[arg(long, env = "RUN_SQS_S3_ENDPOINT_URL")]
    pub run_sqs_s3_endpoint_url: Option<String>,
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
    /// Optional configured callback outlet URL; must be set with CALLBACK_SECRET.
    #[arg(long, env = "CALLBACK_URL")]
    pub callback_url: Option<String>,
    /// Optional configured callback outlet secret; must be set with CALLBACK_URL.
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
    /// Best-effort plan events on the registered Outlet; `off` overrides `reportPlan`.
    #[arg(long, env = "WORKING_LINE_REPORTING_ENABLED", default_value = "on")]
    pub working_line_reporting_enabled: String,
    /// Drain timeout for queued intermediate outlet frames before terminal `finish()`.
    #[arg(long, env = "OUTLET_FLUSH_TIMEOUT_MS", default_value_t = 250)]
    pub outlet_flush_timeout_ms: u64,
    /// Bounded FIFO channel capacity per open `OutletStream`.
    #[arg(long, env = "OUTLET_CHANNEL_CAPACITY", default_value_t = 256)]
    pub outlet_channel_capacity: usize,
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
    /// DynamoDB table for Agent context, separate from the auth table.
    #[arg(long, env = "CONTEXT_TABLE", default_value = DEFAULT_CONTEXT_TABLE_NAME)]
    pub context_table: String,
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
    /// Read and write the shared Redis MCP tool catalog cache (`on` by
    /// default); `off` ignores cached entries and runs live `tools/list` on
    /// every push.
    #[arg(long, env = "MCP_TOOL_CATALOG_CACHE_ENABLED", default_value = "on")]
    pub mcp_tool_catalog_cache_enabled: String,
    /// Operator maximum lifetime of every server's catalog entry, in ms
    /// (>= 1000; unset applies the 21.6M default). Server `ttlMs` hints may
    /// shorten this lifetime, never extend it.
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
    /// Retired spelling of `--langfuse-core-prompt-name`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "langfuse-prompt-name", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_langfuse_prompt_name: Option<String>,
    /// Retired spelling of `--langfuse-prompt-resolution-budget-ms`; using it refuses boot
    /// with a pointer to the canonical flag.
    #[arg(long = "prompt-fetch-budget-ms", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_prompt_fetch_budget_ms: Option<String>,
    /// Retired intake-key registry flag; static keys were replaced by `--auth-config-file`.
    #[arg(long = "keys-json", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_keys_json: Option<String>,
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
    /// Shared bearer secret sent on outbound HTTP/2 pushes to `POST /internal/live/push`.
    #[arg(long, env = "LIVE_PUSH_SECRET", hide_env_values = true)]
    pub live_push_secret: Option<String>,
    /// Comma-separated host/IP/CIDR allowlist for outbound HTTP/2 push URLs.
    #[arg(
        long,
        env = "LIVE_PUSH_ALLOWED_HOSTS",
        default_value = DEFAULT_LIVE_PUSH_ALLOWED_HOSTS
    )]
    pub live_push_allowed_hosts: String,
}
