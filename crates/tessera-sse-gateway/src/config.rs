//! Narrow CLI and environment configuration for `tessera-sse-gateway`.

use std::fmt;
use std::net::IpAddr;
use std::time::Duration;

use tessera_core::keys::DEFAULT_KEY_PREFIX;
use tessera_transport::{AllowedPushHosts, PushUrl};

pub const DEFAULT_CONTEXT_TABLE_NAME: &str = "tessera-context";
pub const DEFAULT_SSE_PORT: u16 = 8094;
pub const DEFAULT_SSE_LIVE_PUSH_PORT: u16 = 8095;
pub const DEFAULT_SSE_MAX_CONNECTIONS: usize = 20_000;
pub const DEFAULT_SSE_DRAIN_WINDOW_MS: u64 = 15_000;
pub const DEFAULT_LIVE_PUSH_ALLOWED_HOSTS: &str = "127.0.0.1,::1,localhost";
pub const DEFAULT_DEV_LIVE_PUSH_SECRET: &str = "tessera-dev-live-push-secret";

#[derive(Debug, Clone, clap::Args)]
pub struct SseGatewayArgs {
    /// Listen port for public SSE routes (`GET /v1/events`, `/v1/outlets/{id}/events`).
    #[arg(long, env = "SSE_GATEWAY_PORT", default_value_t = DEFAULT_SSE_PORT)]
    pub port: u16,
    /// Bind address for public SSE routes.
    #[arg(long, env = "SSE_GATEWAY_BIND_ADDR", default_value = "0.0.0.0")]
    pub bind_addr: String,
    /// Public URL of this SSE gateway (advertised in RFC 9728 metadata).
    #[arg(long, env = "SSE_PUBLIC_URL", default_value = "http://localhost:8094")]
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
    /// JWKS endpoint URL used for stateless ES256 verification.
    #[arg(
        long,
        env = "OAUTH_JWKS_URL",
        default_value = "http://localhost:8090/.well-known/jwks.json"
    )]
    pub oauth_jwks_url: String,
    /// Comma-separated allowed Origin headers (loopback origins allowed by default).
    #[arg(
        long,
        env = "SSE_ALLOWED_ORIGINS",
        default_value = "http://localhost:8090,http://localhost:8091,http://localhost:8094,http://127.0.0.1:8090,http://127.0.0.1:8091,http://127.0.0.1:8094"
    )]
    pub allowed_origins: String,
    /// Shared DynamoDB table storing outlet registrations, replies, and subscriber routes.
    #[arg(
        long,
        env = "CONTEXT_TABLE",
        default_value = DEFAULT_CONTEXT_TABLE_NAME
    )]
    pub context_table: String,
    /// Logical key prefix isolating outlet records inside DynamoDB.
    #[arg(long, env = "REDIS_KEY_PREFIX", default_value = DEFAULT_KEY_PREFIX)]
    pub key_prefix: String,
    /// Optional DynamoDB endpoint override (LocalStack).
    #[arg(long, env = "RUN_SQS_S3_ENDPOINT_URL")]
    pub run_sqs_s3_endpoint_url: Option<String>,
    /// Bind address for the private internal HTTP/2 push listener.
    #[arg(long, env = "LIVE_PUSH_BIND_ADDR", default_value = "127.0.0.1")]
    pub live_push_bind_addr: String,
    /// Listen port for the private internal HTTP/2 push listener (0 selects ephemeral).
    #[arg(long, env = "LIVE_PUSH_PORT", default_value_t = DEFAULT_SSE_LIVE_PUSH_PORT)]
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
    /// Maximum concurrent open SSE connections admitted per gateway replica.
    #[arg(
        long,
        env = "SSE_MAX_CONNECTIONS",
        default_value_t = DEFAULT_SSE_MAX_CONNECTIONS
    )]
    pub max_connections: usize,
    /// Staggered graceful drain window on SIGTERM/SIGINT (ms).
    #[arg(
        long,
        env = "SSE_DRAIN_WINDOW_MS",
        default_value_t = DEFAULT_SSE_DRAIN_WINDOW_MS
    )]
    pub drain_window_ms: u64,
}

#[derive(Clone)]
pub struct SseGatewayConfig {
    pub port: u16,
    pub bind_addr: String,
    pub public_url: String,
    pub oauth_issuer_url: String,
    pub oauth_audience: String,
    pub oauth_jwks_url: String,
    pub allowed_origins: Vec<String>,
    pub context_table: String,
    pub key_prefix: String,
    pub endpoint_url: Option<String>,
    pub live_push_bind_addr: String,
    pub live_push_port: u16,
    pub live_push_advertise_url: Option<PushUrl>,
    pub live_push_secret: String,
    pub live_push_allowed_hosts: AllowedPushHosts,
    pub max_connections: usize,
    pub drain_window: Duration,
}

impl fmt::Debug for SseGatewayConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SseGatewayConfig")
            .field("port", &self.port)
            .field("bind_addr", &self.bind_addr)
            .field("public_url", &self.public_url)
            .field("context_table", &self.context_table)
            .field("live_push_bind_addr", &self.live_push_bind_addr)
            .field("live_push_port", &self.live_push_port)
            .field("live_push_secret", &"<redacted>")
            .field("max_connections", &self.max_connections)
            .field("drain_window", &self.drain_window)
            .finish()
    }
}

fn is_loopback_bind(addr: &str) -> bool {
    addr == "localhost" || addr.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

impl SseGatewayConfig {
    pub fn from_args(args: &SseGatewayArgs) -> anyhow::Result<Self> {
        let context_table = args.context_table.trim().to_owned();
        anyhow::ensure!(!context_table.is_empty(), "CONTEXT_TABLE must not be empty");
        anyhow::ensure!(
            args.max_connections >= 1,
            "SSE_MAX_CONNECTIONS must be at least 1"
        );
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
            None if is_loopback_bind(&args.live_push_bind_addr) => {
                DEFAULT_DEV_LIVE_PUSH_SECRET.to_owned()
            }
            None => anyhow::bail!(
                "LIVE_PUSH_SECRET is required when LIVE_PUSH_BIND_ADDR is non-loopback"
            ),
        };
        let allowed_origins = args
            .allowed_origins
            .split(',')
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        Ok(Self {
            port: args.port,
            bind_addr: args.bind_addr.trim().to_owned(),
            public_url: args.public_url.trim_end_matches('/').to_owned(),
            oauth_issuer_url: args.oauth_issuer_url.trim_end_matches('/').to_owned(),
            oauth_audience: args.oauth_audience.trim_end_matches('/').to_owned(),
            oauth_jwks_url: args.oauth_jwks_url.trim().to_owned(),
            allowed_origins,
            context_table,
            key_prefix: args.key_prefix.clone(),
            endpoint_url: args
                .run_sqs_s3_endpoint_url
                .clone()
                .filter(|s| !s.trim().is_empty()),
            live_push_bind_addr: args.live_push_bind_addr.trim().to_owned(),
            live_push_port: args.live_push_port,
            live_push_advertise_url,
            live_push_secret,
            live_push_allowed_hosts,
            max_connections: args.max_connections,
            drain_window: Duration::from_millis(args.drain_window_ms),
        })
    }
}
