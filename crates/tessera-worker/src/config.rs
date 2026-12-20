//! Narrow worker-only CLI and environment configuration (`WorkerArgs` /
//! `WorkerConfig`). Holds LLM and outbound MCP settings; zero HTTP/OAuth flags.

use std::time::Duration;

use tessera_core::effort::Effort;
use tessera_core::envelope::{InferencePolicy, missing_route_credential, openrouter_only};
use tessera_core::keys::DEFAULT_KEY_PREFIX;
use tessera_core::outlet::{
    OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT, OUTLET_ATTEMPTS_DEFAULT, OUTLET_ATTEMPTS_MAX,
    OUTLET_BACKOFF_BASE_MS_DEFAULT, OUTLET_CHANNEL_CAPACITY_DEFAULT,
    OUTLET_FLUSH_TIMEOUT_MS_DEFAULT, StreamKnobs,
};
use tessera_core::types::{DEFAULT_OPENROUTER_MODEL, DEFAULT_SEEN_TTL_SECONDS, LangfuseConfig};
use tessera_generation::{
    DEFAULT_ISOQUANT_BASE_URL, GenerationConfig, IsoquantConfig, IsoquantPricing,
    default_isoquant_pricing,
};
use tessera_mcp::McpConfig;
use tessera_store::context::DEFAULT_CONTEXT_TABLE_NAME;
use tessera_store::steering::SteeringKnobs;
use tessera_tools::{FetchConfig, SearchConfig};

use crate::drain::{
    DRAIN_ERROR_BACKOFF, DRAIN_LOOPS, DrainKnobs, SQS_HEARTBEAT_INTERVAL, SQS_RECEIVE_WAIT_SECONDS,
    SQS_VISIBILITY_TIMEOUT_SECONDS,
};

pub const DEFAULT_WORKER_HEALTH_PORT: u16 = 8092;
pub const DEFAULT_REDIS_URI: &str = "redis://:password@localhost:6382/24";

#[derive(Debug, Clone, clap::Args)]
pub struct WorkerArgs {
    /// Port for the minimal TCP `/healthz` and `/readyz` probe; 0 disables it.
    #[arg(long, env = "WORKER_HEALTH_PORT", default_value_t = DEFAULT_WORKER_HEALTH_PORT)]
    pub health_port: u16,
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
    #[arg(long, env = "CONTEXT_TABLE_NAME", default_value = DEFAULT_CONTEXT_TABLE_NAME)]
    pub context_table_name: String,
    #[arg(long, env = "GENERATION_CONCURRENCY", default_value_t = 4)]
    pub generation_concurrency: u64,
    #[arg(long, env = "ENVELOPE_MAX_AGE_MS", default_value_t = 120_000)]
    pub envelope_max_age_ms: u64,
    #[arg(long, env = "MESSAGE_STATE_TTL_SECONDS", default_value_t = DEFAULT_SEEN_TTL_SECONDS)]
    pub message_state_ttl_seconds: u64,
    #[arg(long, env = "CONTEXT_IDLE_TTL_SECONDS", default_value_t = 2_592_000)]
    pub context_idle_ttl_seconds: u64,
    #[arg(long, env = "GENERATION_TOTAL_CEILING_MS", default_value_t = 180_000)]
    pub generation_total_ceiling_ms: u64,
    #[arg(long, env = "SHUTDOWN_GRACE_MS", default_value_t = 15_000)]
    pub shutdown_grace_ms: u64,
    #[arg(long, env = "OPENROUTER_API_KEY", hide_env_values = true)]
    pub openrouter_api_key: Option<String>,
    #[arg(long, env = "OPENROUTER_BASE_URL")]
    pub openrouter_base_url: Option<String>,
    #[arg(long, env = "OPENROUTER_MODEL", default_value = DEFAULT_OPENROUTER_MODEL)]
    pub openrouter_model: String,
    #[arg(long, env = "ISOQUANT_API_KEY", hide_env_values = true)]
    pub isoquant_api_key: Option<String>,
    #[arg(long, env = "ISOQUANT_BASE_URL", default_value = DEFAULT_ISOQUANT_BASE_URL)]
    pub isoquant_base_url: String,
    #[arg(long, env = "GENERATION_EFFORT_DEFAULT", default_value = "medium")]
    pub effort_default: String,
    #[arg(long, env = "GENERATION_EFFORT_MAX", default_value = "high")]
    pub effort_max: String,
    #[arg(long, env = "GENERATION_MAX_OUTPUT_TOKENS", default_value_t = 4096)]
    pub max_output_tokens: u64,
    #[arg(long, env = "GENERATION_TEMPERATURE", default_value_t = 0.7)]
    pub temperature: f64,
    #[arg(long, env = "OUTLET_REPORT_PLAN_ENABLED", default_value_t = true)]
    pub report_plan_enabled: bool,
    #[arg(long, env = "OUTLET_ATTEMPTS", default_value_t = OUTLET_ATTEMPTS_DEFAULT)]
    pub outlet_attempts: u32,
    #[arg(long, env = "OUTLET_ATTEMPT_TIMEOUT_MS", default_value_t = OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT)]
    pub outlet_attempt_timeout_ms: u64,
    #[arg(long, env = "OUTLET_BACKOFF_BASE_MS", default_value_t = OUTLET_BACKOFF_BASE_MS_DEFAULT)]
    pub outlet_backoff_base_ms: u64,
    #[arg(long, env = "OUTLET_FLUSH_TIMEOUT_MS", default_value_t = OUTLET_FLUSH_TIMEOUT_MS_DEFAULT)]
    pub outlet_flush_timeout_ms: u64,
    #[arg(long, env = "OUTLET_CHANNEL_CAPACITY", default_value_t = OUTLET_CHANNEL_CAPACITY_DEFAULT)]
    pub outlet_channel_capacity: usize,
    #[arg(long, env = "CALLBACK_URL")]
    pub callback_url: Option<String>,
    #[arg(long, env = "CALLBACK_SECRET", hide_env_values = true)]
    pub callback_secret: Option<String>,
    #[arg(long, env = "TASK_REGISTER_MIN_TURNS", default_value_t = 3)]
    pub task_register_min_turns: u64,
    #[arg(long, env = "TASK_LIST_MAX", default_value_t = 20)]
    pub task_list_max: usize,
    #[arg(long, env = "STEERING_MAX_TEXT_BYTES", default_value_t = 4096)]
    pub steering_max_text_bytes: usize,
    #[arg(long, env = "STEERING_TTL_SECONDS", default_value_t = 300)]
    pub steering_ttl_seconds: u64,
}

#[derive(Clone)]
pub struct CallbackServiceConfig {
    pub url: String,
    pub secret: String,
}

impl std::fmt::Debug for CallbackServiceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackServiceConfig")
            .field("url", &self.url)
            .field("secret", &"<redacted>")
            .finish()
    }
}

#[derive(Clone)]
pub struct WorkerConfig {
    pub health_port: u16,
    pub queue_url: String,
    pub claim_bucket: Option<String>,
    pub endpoint_url: Option<String>,
    pub redis_uri: String,
    pub redis_key_prefix: String,
    pub context_table: String,
    pub drain_knobs: DrainKnobs,
    pub default_route: InferencePolicy,
    pub openrouter_api_key: Option<String>,
    pub openrouter_base_url: Option<String>,
    pub isoquant_api_key: Option<String>,
    pub isoquant_base_url: String,
    pub isoquant_pricing: IsoquantPricing,
    pub generation_config: GenerationConfig,
    pub stream_knobs: StreamKnobs,
    pub callback: Option<CallbackServiceConfig>,
    pub steering: SteeringKnobs,
    pub task_register_min_turns: u64,
    pub task_list_max: usize,
    pub context_idle_ttl_seconds: u64,
    pub fetch: FetchConfig,
    pub search: SearchConfig,
    pub mcp: McpConfig,
    pub langfuse: LangfuseConfig,
}

impl WorkerConfig {
    pub fn from_args(args: &WorkerArgs) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !args.envelope_queue_url.trim().is_empty(),
            "ENVELOPE_QUEUE_URL must not be empty"
        );
        let default_route = openrouter_only(&args.openrouter_model);
        if let Some(missing) = missing_route_credential(
            &default_route,
            args.openrouter_api_key.as_deref(),
            args.isoquant_api_key.as_deref(),
        ) {
            anyhow::bail!("missing required configuration: {missing}");
        }
        let effort_default: Effort = args
            .effort_default
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid GENERATION_EFFORT_DEFAULT"))?;
        let effort_max: Effort = args
            .effort_max
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid GENERATION_EFFORT_MAX"))?;

        anyhow::ensure!(
            (1..=OUTLET_ATTEMPTS_MAX).contains(&args.outlet_attempts),
            "OUTLET_ATTEMPTS must be between 1 and {OUTLET_ATTEMPTS_MAX}"
        );
        anyhow::ensure!(
            args.outlet_attempt_timeout_ms >= 100,
            "OUTLET_ATTEMPT_TIMEOUT_MS must be at least 100"
        );
        anyhow::ensure!(
            args.outlet_backoff_base_ms >= 10,
            "OUTLET_BACKOFF_BASE_MS must be at least 10"
        );
        anyhow::ensure!(
            args.outlet_flush_timeout_ms >= 10,
            "OUTLET_FLUSH_TIMEOUT_MS must be at least 10"
        );
        anyhow::ensure!(
            args.outlet_channel_capacity >= 1,
            "OUTLET_CHANNEL_CAPACITY must be at least 1"
        );
        let stream_knobs = StreamKnobs {
            report_plan_enabled: args.report_plan_enabled,
            attempts: args.outlet_attempts,
            attempt_timeout: Duration::from_millis(args.outlet_attempt_timeout_ms),
            backoff_base: Duration::from_millis(args.outlet_backoff_base_ms),
            flush_timeout: Duration::from_millis(args.outlet_flush_timeout_ms),
            channel_capacity: args.outlet_channel_capacity,
        };
        let callback = match (
            args.callback_url.as_deref(),
            args.callback_secret.as_deref(),
        ) {
            (None, None) => None,
            (Some(url), Some(secret)) => {
                let url = url.trim();
                let secret = secret.trim();
                anyhow::ensure!(
                    reqwest::Url::parse(url).is_ok(),
                    "CALLBACK_URL must be a valid URL"
                );
                anyhow::ensure!(!secret.is_empty(), "CALLBACK_SECRET must not be empty");
                Some(CallbackServiceConfig {
                    url: url.to_owned(),
                    secret: secret.to_owned(),
                })
            }
            _ => anyhow::bail!("CALLBACK_URL and CALLBACK_SECRET must be set together"),
        };

        let drain_knobs = DrainKnobs {
            loops: DRAIN_LOOPS,
            concurrency: usize::try_from(args.generation_concurrency.max(1)).unwrap_or(usize::MAX),
            visibility_seconds: SQS_VISIBILITY_TIMEOUT_SECONDS,
            heartbeat_interval: SQS_HEARTBEAT_INTERVAL,
            hold_deadline: Duration::from_millis(
                args.generation_total_ceiling_ms.saturating_add(30_000),
            ),
            receive_wait_seconds: SQS_RECEIVE_WAIT_SECONDS,
            stale_envelope_ms: args.envelope_max_age_ms,
            record_ttl_seconds: args.message_state_ttl_seconds,
            context_idle_ttl_seconds: args.context_idle_ttl_seconds,
            error_backoff: DRAIN_ERROR_BACKOFF,
            shutdown_grace: Duration::from_millis(args.shutdown_grace_ms),
        };

        let has_openrouter_key = args
            .openrouter_api_key
            .as_deref()
            .is_some_and(|k| !k.trim().is_empty());
        let has_isoquant_key = args
            .isoquant_api_key
            .as_deref()
            .is_some_and(|k| !k.trim().is_empty());
        let generation_config = GenerationConfig {
            effort_default,
            effort_max,
            max_output_tokens: args.max_output_tokens,
            temperature: args.temperature,
            timeout_ms: 90_000,
            idle_timeout_ms: 30_000,
            recursion_limit: Some(25),
            total_ceiling_ms: args.generation_total_ceiling_ms,
            compaction_enabled: true,
            compaction_token_threshold: 100_000,
            compaction_keep_messages: 12,
            compaction_summary_target_tokens: 1_500,
            compaction_timeout_ms: 30_000,
            compaction_inference_routing: None,
            has_openrouter_key,
            has_isoquant_key,
        };

        Ok(Self {
            health_port: args.health_port,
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
            context_table: args.context_table_name.clone(),
            drain_knobs,
            default_route,
            openrouter_api_key: args.openrouter_api_key.clone(),
            openrouter_base_url: args
                .openrouter_base_url
                .clone()
                .filter(|s| !s.trim().is_empty()),
            isoquant_api_key: args.isoquant_api_key.clone(),
            isoquant_base_url: args.isoquant_base_url.clone(),
            isoquant_pricing: default_isoquant_pricing(),
            generation_config,
            stream_knobs,
            callback,
            steering: SteeringKnobs {
                max_text_bytes: args.steering_max_text_bytes.max(1),
                settled_window_seconds: args.steering_ttl_seconds.max(60),
                record_ttl_seconds: args.message_state_ttl_seconds,
            },
            task_register_min_turns: args.task_register_min_turns,
            task_list_max: args.task_list_max.max(1),
            context_idle_ttl_seconds: args.context_idle_ttl_seconds,
            fetch: FetchConfig {
                bundle_enabled: false,
                methods: Vec::new(),
                max_hops: 5,
                timeout_ms: 15_000,
                max_response_bytes: 2 * 1024 * 1024,
                shrink_threshold_bytes: 24 * 1024,
                domain_blocklist: Vec::new(),
                domain_allowlist: Vec::new(),
                domain_allowlist_mode: false,
                skip_ssrf_check_for_allowed_hosts: false,
                signer: "none".to_owned(),
                signer_key_ref: None,
            },
            search: SearchConfig {
                tool_timeout_ms: 15_000,
                top_result_count: 5,
                provider_allowlist: Vec::new(),
                content_gate: false,
                content_token_ceiling: None,
                brave_api_key: None,
                brave_base_url: String::new(),
                exa_api_key: None,
                exa_base_url: String::new(),
                firecrawl_api_key: None,
                firecrawl_base_url: String::new(),
                octen_api_key: None,
                octen_base_url: String::new(),
            },
            mcp: McpConfig::default(),
            langfuse: LangfuseConfig::empty(),
        })
    }

    pub fn isoquant_config(&self) -> Option<IsoquantConfig> {
        self.isoquant_api_key.clone().map(|key| {
            IsoquantConfig::new(key, self.isoquant_base_url.clone())
                .with_pricing(self.isoquant_pricing.clone())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Wrapper {
        #[command(flatten)]
        args: WorkerArgs,
    }

    fn parse(extra: &[&str]) -> anyhow::Result<WorkerConfig> {
        let mut argv = vec![
            "tessera-worker",
            "--envelope-queue-url",
            "https://sqs.us-east-1.amazonaws.com/123/q",
            "--openrouter-api-key",
            "sk-test",
        ];
        argv.extend_from_slice(extra);
        let parsed = Wrapper::try_parse_from(argv)?;
        WorkerConfig::from_args(&parsed.args)
    }

    #[test]
    fn worker_config_parses_outlet_knobs_and_defaults() {
        let defaults = parse(&[]).expect("defaults parse");
        assert!(defaults.stream_knobs.report_plan_enabled);
        assert_eq!(defaults.stream_knobs.attempts, 3);
        assert_eq!(
            defaults.stream_knobs.attempt_timeout,
            Duration::from_millis(5_000)
        );
        assert_eq!(
            defaults.stream_knobs.backoff_base,
            Duration::from_millis(200)
        );
        assert_eq!(
            defaults.stream_knobs.flush_timeout,
            Duration::from_millis(250)
        );
        assert_eq!(defaults.stream_knobs.channel_capacity, 256);
        assert!(defaults.callback.is_none());

        let custom = parse(&[
            "--outlet-attempts",
            "5",
            "--outlet-attempt-timeout-ms",
            "1200",
            "--outlet-backoff-base-ms",
            "50",
            "--outlet-flush-timeout-ms",
            "400",
            "--outlet-channel-capacity",
            "512",
            "--callback-url",
            "http://127.0.0.1:9000/cb",
            "--callback-secret",
            "super-secret-value",
        ])
        .expect("custom parses");
        assert_eq!(custom.stream_knobs.attempts, 5);
        assert_eq!(
            custom.stream_knobs.attempt_timeout,
            Duration::from_millis(1200)
        );
        assert_eq!(custom.stream_knobs.backoff_base, Duration::from_millis(50));
        assert_eq!(
            custom.stream_knobs.flush_timeout,
            Duration::from_millis(400)
        );
        assert_eq!(custom.stream_knobs.channel_capacity, 512);
        let cb = custom.callback.expect("callback set");
        assert_eq!(cb.url, "http://127.0.0.1:9000/cb");
        assert_eq!(cb.secret, "super-secret-value");
        assert!(!format!("{cb:?}").contains("super-secret-value"));
    }

    #[test]
    fn worker_config_rejects_half_configured_callback_and_out_of_range_knobs() {
        assert!(parse(&["--callback-url", "http://127.0.0.1:9000/cb"]).is_err());
        assert!(parse(&["--callback-secret", "secret"]).is_err());
        assert!(parse(&["--callback-url", "not-a-url", "--callback-secret", "s"]).is_err());
        assert!(
            parse(&[
                "--callback-url",
                "http://127.0.0.1:9000/cb",
                "--callback-secret",
                " "
            ])
            .is_err()
        );
        assert!(parse(&["--outlet-attempts", "0"]).is_err());
        assert!(parse(&["--outlet-attempts", "11"]).is_err());
        assert!(parse(&["--outlet-attempt-timeout-ms", "99"]).is_err());
        assert!(parse(&["--outlet-backoff-base-ms", "9"]).is_err());
        assert!(parse(&["--outlet-flush-timeout-ms", "9"]).is_err());
        assert!(parse(&["--outlet-channel-capacity", "0"]).is_err());
    }
}
