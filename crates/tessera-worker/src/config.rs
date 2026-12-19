//! Narrow worker-only CLI and environment configuration (`WorkerArgs` /
//! `WorkerConfig`). Holds LLM and outbound MCP settings; zero HTTP/OAuth flags.

use std::time::Duration;

use tessera_core::effort::Effort;
use tessera_core::envelope::{InferencePolicy, missing_route_credential, openrouter_only};
use tessera_core::keys::DEFAULT_KEY_PREFIX;
use tessera_core::outlet::OutletConfig;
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
    pub outlet: OutletConfig,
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

        let mut outlet = OutletConfig::streaming_default();
        outlet.report_plan_enabled = args.report_plan_enabled;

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
            outlet,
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
