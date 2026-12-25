//! Narrow MCP server CLI and environment configuration.

use std::net::IpAddr;

use tessera_core::effort::Effort;
use tessera_core::envelope::{InferencePolicy, openrouter_only, parse_inference_policy};
use tessera_core::keys::DEFAULT_KEY_PREFIX;
use tessera_core::types::{DEFAULT_OPENROUTER_MODEL, DEFAULT_SEEN_TTL_SECONDS};
use tessera_store::steering::SteeringKnobs;
use tessera_transport::{AllowedPushHosts, PushUrl};

#[derive(Clone, Debug)]
pub struct IntakeConfig {
    pub port: u16,
    pub body_warn_bytes: usize,
    pub seen_ttl_seconds: u64,
    pub max_backlog: u64,
}

/// Secret-free inference admission metadata used at intake.
///
/// Front-end servers never hold upstream LLM API keys; they only check which
/// providers are enabled on the worker fleet and validate effort/token bounds.
#[derive(Clone, Debug)]
pub struct InferenceAdmission {
    pub default_route: InferencePolicy,
    pub openrouter_enabled: bool,
    pub isoquant_enabled: bool,
    pub effort_default: Effort,
    pub effort_max: Effort,
    pub max_output_tokens: u64,
    pub temperature: f64,
}

impl Default for InferenceAdmission {
    fn default() -> Self {
        Self {
            default_route: openrouter_only(DEFAULT_OPENROUTER_MODEL),
            openrouter_enabled: true,
            isoquant_enabled: false,
            effort_default: Effort::Medium,
            effort_max: Effort::High,
            max_output_tokens: 4096,
            temperature: 0.7,
        }
    }
}

pub const DEFAULT_MCP_PORT: u16 = 8091;
pub const DEFAULT_MCP_LIVE_PUSH_PORT: u16 = 8096;
pub const DEFAULT_LIVE_PUSH_ALLOWED_HOSTS: &str = "127.0.0.1,::1,localhost";
pub const DEFAULT_DEV_LIVE_PUSH_SECRET: &str = "tessera-dev-live-push-secret";
pub const DEFAULT_REDIS_URI: &str = "redis://:password@localhost:6382/24";

pub fn intake_max_backlog_default(worker_concurrency: u64, stale_envelope_ms: u64) -> u64 {
    (worker_concurrency.saturating_mul(stale_envelope_ms) / 15_000 / 2).max(1)
}

#[derive(Debug, Clone, clap::Args)]
pub struct McpServerArgs {
    /// Listen port for the inbound MCP Streamable HTTP server.
    #[arg(long, env = "MCP_SERVER_PORT", default_value_t = DEFAULT_MCP_PORT)]
    pub port: u16,
    /// Public URL of this MCP server (advertised as `resource` in RFC 9728 metadata).
    #[arg(long, env = "MCP_PUBLIC_URL", default_value = "http://localhost:8091")]
    pub public_url: String,
    /// Public OAuth 2.1 issuer URL (verified in JWT `iss` and advertised in RFC 9728).
    #[arg(
        long,
        env = "OAUTH_ISSUER_URL",
        default_value = "http://localhost:8090"
    )]
    pub oauth_issuer_url: String,
    /// Expected JWT `aud` value (in addition to `public_url`).
    #[arg(long, env = "OAUTH_AUDIENCE", default_value = "http://localhost:8090")]
    pub oauth_audience: String,
    /// Internal or public JWKS endpoint URL used for stateless Ed25519 verification.
    #[arg(
        long,
        env = "OAUTH_JWKS_URL",
        default_value = "http://localhost:8090/.well-known/jwks.json"
    )]
    pub oauth_jwks_url: String,
    /// Comma-separated allowed Origin headers (loopback origins are allowed by default).
    #[arg(
        long,
        env = "MCP_ALLOWED_ORIGINS",
        default_value = "http://localhost:8090,http://localhost:8091,http://127.0.0.1:8090,http://127.0.0.1:8091"
    )]
    pub allowed_origins: String,
    /// DynamoDB table storing owner agent/message bindings (shared with tessera-http).
    #[arg(long, env = "AUTH_TABLE_NAME", default_value = tessera_auth::DEFAULT_AUTH_TABLE)]
    pub auth_table_name: String,
    #[arg(long, env = "ENVELOPE_QUEUE_URL")]
    pub envelope_queue_url: String,
    #[arg(long, env = "S3_CLAIM_CHECK_BUCKET")]
    pub s3_claim_check_bucket: Option<String>,
    #[arg(long, env = "RUN_SQS_S3_ENDPOINT_URL")]
    pub run_sqs_s3_endpoint_url: Option<String>,
    #[arg(long, env = "REDIS_URI", default_value = DEFAULT_REDIS_URI, hide_env_values = true)]
    pub redis_uri: String,
    #[arg(long, env = "REDIS_KEY_PREFIX", default_value = DEFAULT_KEY_PREFIX)]
    pub redis_key_prefix: String,
    #[arg(long, env = "MESSAGE_STATE_TTL_SECONDS", default_value_t = DEFAULT_SEEN_TTL_SECONDS)]
    pub message_state_ttl_seconds: u64,
    #[arg(long, env = "INTAKE_QUEUE_DEPTH_LIMIT", default_value_t = 100)]
    pub intake_queue_depth_limit: u64,
    #[arg(long, env = "OPENROUTER_MODEL", default_value = DEFAULT_OPENROUTER_MODEL)]
    pub openrouter_model: String,
    #[arg(long, env = "INTAKE_ENABLED_PROVIDERS", default_value = "openrouter")]
    pub enabled_providers: String,
    #[arg(long, env = "TASK_LIST_MAX", default_value_t = 20)]
    pub task_list_max: usize,
    #[arg(long, env = "STEERING_MAX_TEXT_BYTES", default_value_t = 4096)]
    pub steering_max_text_bytes: usize,
    #[arg(long, env = "STEERING_TTL_SECONDS", default_value_t = 300)]
    pub steering_ttl_seconds: u64,
    /// Shared DynamoDB table storing conversation context and workspace metadata.
    #[arg(long, env = "CONTEXT_TABLE", default_value = tessera_store::context::DEFAULT_CONTEXT_TABLE_NAME)]
    pub context_table: String,
    /// Background routine scheduler poll interval in milliseconds.
    #[arg(long, env = "ROUTINE_POLL_INTERVAL_MS", default_value_t = 15_000)]
    pub routine_poll_interval_ms: u64,
    /// Minimum allowed interval (in seconds) for user-created routines.
    #[arg(long, env = "ROUTINE_MIN_INTERVAL_SECS", default_value_t = 60)]
    pub routine_min_interval_secs: u64,
    /// Optional default inference routing JSON array (matches worker `GENERATION_INFERENCE_ROUTING`).
    #[arg(long, env = "GENERATION_INFERENCE_ROUTING")]
    pub generation_inference_routing: Option<String>,
    /// Bind address for the private internal HTTP/2 push listener.
    #[arg(long, env = "LIVE_PUSH_BIND_ADDR", default_value = "127.0.0.1")]
    pub live_push_bind_addr: String,
    /// Listen port for the private internal HTTP/2 push listener (0 selects ephemeral).
    #[arg(long, env = "LIVE_PUSH_PORT", default_value_t = DEFAULT_MCP_LIVE_PUSH_PORT)]
    pub live_push_port: u16,
    /// Optional advertised base URL written into DynamoDB `outlet:sub` routes.
    #[arg(long, env = "LIVE_PUSH_ADVERTISE_URL")]
    pub live_push_advertise_url: Option<String>,
    /// Shared bearer secret protecting `POST /internal/live/push`.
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

#[derive(Clone)]
pub struct McpServerConfig {
    pub port: u16,
    pub public_url: String,
    pub oauth_issuer_url: String,
    pub oauth_audience: String,
    pub oauth_jwks_url: String,
    pub allowed_origins: Vec<String>,
    pub auth_table_name: String,
    pub context_table: String,
    pub routine_poll_interval_ms: u64,
    pub routine_min_interval_secs: u64,
    pub queue_url: String,
    pub claim_bucket: Option<String>,
    pub endpoint_url: Option<String>,
    pub redis_uri: String,
    pub redis_key_prefix: String,
    pub live_push_bind_addr: String,
    pub live_push_port: u16,
    pub live_push_advertise_url: Option<PushUrl>,
    pub live_push_secret: String,
    pub live_push_allowed_hosts: AllowedPushHosts,
    pub intake: IntakeConfig,
    pub inference: InferenceAdmission,
    pub task_list_max: usize,
    pub steering: SteeringKnobs,
}

impl std::fmt::Debug for McpServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpServerConfig")
            .field("port", &self.port)
            .field("public_url", &self.public_url)
            .field("context_table", &self.context_table)
            .field("live_push_bind_addr", &self.live_push_bind_addr)
            .field("live_push_port", &self.live_push_port)
            .field("live_push_secret", &"<redacted>")
            .finish()
    }
}

fn is_loopback_bind(addr: &str) -> bool {
    addr == "localhost" || addr.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

impl McpServerConfig {
    pub fn from_args(args: &McpServerArgs) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !args.envelope_queue_url.trim().is_empty(),
            "ENVELOPE_QUEUE_URL must not be empty"
        );
        let context_table = args.context_table.trim().to_owned();
        anyhow::ensure!(!context_table.is_empty(), "CONTEXT_TABLE must not be empty");
        let mut openrouter_enabled = false;
        let mut isoquant_enabled = false;
        for part in args.enabled_providers.split(',') {
            match part.trim().to_ascii_lowercase().as_str() {
                "" => {}
                "openrouter" => openrouter_enabled = true,
                "isoquant" => isoquant_enabled = true,
                other => anyhow::bail!("unknown provider in INTAKE_ENABLED_PROVIDERS: {other}"),
            }
        }
        let default_route = match args
            .generation_inference_routing
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => {
                let value: serde_json::Value = serde_json::from_str(raw).map_err(|err| {
                    anyhow::anyhow!("invalid GENERATION_INFERENCE_ROUTING JSON: {err}")
                })?;
                parse_inference_policy(&value)
                    .map_err(|err| anyhow::anyhow!("invalid GENERATION_INFERENCE_ROUTING: {err}"))?
            }
            None => openrouter_only(&args.openrouter_model),
        };
        let allowed_origins = args
            .allowed_origins
            .split(',')
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        let live_push_bind_addr = args.live_push_bind_addr.trim().to_owned();
        let live_push_allowed_hosts = AllowedPushHosts::parse_csv(&args.live_push_allowed_hosts)?;
        let live_push_advertise_url = match args
            .live_push_advertise_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => Some(PushUrl::parse(raw, &live_push_allowed_hosts)?),
            None => None,
        };
        let live_push_secret = match args
            .live_push_secret
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(secret) => secret.to_owned(),
            None if is_loopback_bind(&live_push_bind_addr) => {
                DEFAULT_DEV_LIVE_PUSH_SECRET.to_owned()
            }
            None => anyhow::bail!(
                "LIVE_PUSH_SECRET is required when LIVE_PUSH_BIND_ADDR is non-loopback"
            ),
        };
        Ok(Self {
            port: args.port,
            public_url: args.public_url.trim_end_matches('/').to_owned(),
            oauth_issuer_url: args.oauth_issuer_url.trim_end_matches('/').to_owned(),
            oauth_audience: args.oauth_audience.trim_end_matches('/').to_owned(),
            oauth_jwks_url: args.oauth_jwks_url.trim().to_owned(),
            allowed_origins,
            auth_table_name: args.auth_table_name.clone(),
            context_table,
            routine_poll_interval_ms: args.routine_poll_interval_ms.max(100),
            routine_min_interval_secs: args.routine_min_interval_secs.max(1),
            queue_url: args.envelope_queue_url.clone(),
            claim_bucket: args
                .s3_claim_check_bucket
                .clone()
                .filter(|s| !s.trim().is_empty()),
            endpoint_url: args
                .run_sqs_s3_endpoint_url
                .clone()
                .filter(|s| !s.trim().is_empty()),
            redis_uri: args.redis_uri.clone(),
            redis_key_prefix: args.redis_key_prefix.clone(),
            live_push_bind_addr,
            live_push_port: args.live_push_port,
            live_push_advertise_url,
            live_push_secret,
            live_push_allowed_hosts,
            intake: IntakeConfig {
                port: args.port,
                body_warn_bytes: 1_048_576,
                seen_ttl_seconds: args.message_state_ttl_seconds,
                max_backlog: args.intake_queue_depth_limit.max(1),
            },
            inference: InferenceAdmission {
                default_route,
                openrouter_enabled,
                isoquant_enabled,
                effort_default: Effort::Medium,
                effort_max: Effort::High,
                max_output_tokens: 4096,
                temperature: 0.7,
            },
            task_list_max: args.task_list_max.max(1),
            steering: SteeringKnobs {
                max_text_bytes: args.steering_max_text_bytes.max(1),
                settled_window_seconds: args.steering_ttl_seconds.max(60),
                record_ttl_seconds: args.message_state_ttl_seconds,
            },
        })
    }
}
