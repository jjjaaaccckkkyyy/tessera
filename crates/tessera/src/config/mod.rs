//! Operator configuration facade re-exporting the role-specific config
//! modules from `tessera-http`, `tessera-mcp-server`, and `tessera-worker`.

pub use tessera_http::config::{
    DEFAULT_AUTH_CONFIG_FILE, DEFAULT_INTAKE_PORT, DEFAULT_KMS_SIGNING_KID, HttpArgs, HttpConfig,
};
pub use tessera_internal_mcp::config::{
    DEFAULT_INTERNAL_MCP_PORT, InternalMcpArgs, InternalMcpConfig,
};
pub use tessera_mcp_server::config::{
    DEFAULT_MCP_PORT, DEFAULT_REDIS_URI, InferenceAdmission, IntakeConfig, McpServerArgs,
    McpServerConfig, intake_max_backlog_default,
};
pub use tessera_sse_gateway::config::{DEFAULT_SSE_PORT, SseGatewayArgs, SseGatewayConfig};
pub use tessera_worker::config::{
    CallbackServiceConfig, ConfigError, DEFAULT_BRAVE_BASE_URL, DEFAULT_CONTEXT_TABLE_NAME,
    DEFAULT_CORE_PROMPT_NAME, DEFAULT_EXA_BASE_URL, DEFAULT_FETCH_BUDGET_MS,
    DEFAULT_FIRECRAWL_BASE_URL, DEFAULT_IDENTITY_PROMPT_NAME, DEFAULT_ISOQUANT_BASE_URL,
    DEFAULT_LANGFUSE_BASE_URL, DEFAULT_OCTEN_BASE_URL, DEFAULT_OPENROUTER_MODEL,
    DEFAULT_PERSONA_PROMPT_NAME, DEFAULT_PROMPT_LABEL, DEFAULT_SEEN_TTL_SECONDS,
    DEFAULT_TOOLS_GUIDE_PROMPT_NAME, DEFAULT_WORKER_HEALTH_PORT, DEV_REDIS_URI, InferenceConfig,
    IsoquantConfig, IsoquantPricing, LangfuseConfig, LangfuseCredentials, RECLAIM_SAFETY_MARGIN_MS,
    RedisConfig, STALE_ENVELOPE_FLOOR_MS, SqsConfig, WorkerArgs, WorkerConfig, WorkerDrainConfig,
    default_isoquant_pricing, heartbeat_stop_bound_ms, parse_isoquant_pricing,
};

/// Projects full worker [`InferenceConfig`] onto the secret-free intake
/// [`InferenceAdmission`] contract (free function to satisfy the orphan rule).
pub fn inference_admission(config: InferenceConfig) -> InferenceAdmission {
    InferenceAdmission {
        default_route: config.default_route,
        openrouter_enabled: config
            .openrouter_api_key
            .as_deref()
            .is_some_and(|key| !key.trim().is_empty()),
        isoquant_enabled: config
            .isoquant_api_key
            .as_deref()
            .is_some_and(|key| !key.trim().is_empty()),
        effort_default: config.effort_default,
        effort_max: config.effort_max,
        max_output_tokens: config.max_output_tokens,
        temperature: config.temperature,
    }
}
