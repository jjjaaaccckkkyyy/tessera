//! HTTP intake server configuration (`HttpArgs`, `HttpConfig`, `IntakeConfig`,
//! and secret-free `InferenceAdmission`).

use std::time::Duration;

use tessera_core::effort::Effort;
use tessera_core::envelope::{InferencePolicy, openrouter_only};
use tessera_core::keys::DEFAULT_KEY_PREFIX;
use tessera_core::outlet::OutletCatalog;
use tessera_core::types::{DEFAULT_OPENROUTER_MODEL, DEFAULT_SEEN_TTL_SECONDS};
use tessera_store::steering::SteeringKnobs;

pub const DEFAULT_INTAKE_PORT: u16 = 8090;
pub const DEFAULT_REDIS_URI: &str = "redis://:password@localhost:6382/24";

#[derive(Clone, Debug)]
pub struct IntakeConfig {
    pub port: u16,
    pub body_warn_bytes: usize,
    pub seen_ttl_seconds: u64,
    pub max_backlog: u64,
}

/// Secret-free inference admission metadata used at HTTP intake.
///
/// The HTTP server never holds upstream LLM API keys; it only checks which
/// providers are enabled on the worker fleet and validates effort/token bounds.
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

#[derive(Debug, Clone, clap::Args)]
pub struct HttpArgs {
    /// Path to the JSON OAuth/auth configuration file.
    #[arg(long, env = "AUTH_CONFIG_FILE")]
    pub auth_config_file: String,
    /// HTTP listen port; 0 asks the kernel for one.
    #[arg(long, env = "INTAKE_PORT", default_value_t = DEFAULT_INTAKE_PORT)]
    pub port: u16,
    /// Request bodies above this size are logged at WARN and still processed.
    #[arg(long, env = "INTAKE_BODY_WARN_BYTES", default_value_t = 1_048_576)]
    pub body_warn_bytes: usize,
    /// How long a committed messageId absorbs retries.
    #[arg(long, env = "MESSAGE_STATE_TTL_SECONDS", default_value_t = DEFAULT_SEEN_TTL_SECONDS)]
    pub message_state_ttl_seconds: u64,
    /// Queue depth at which intake answers 503.
    #[arg(long, env = "INTAKE_QUEUE_DEPTH_LIMIT", default_value_t = 100)]
    pub intake_queue_depth_limit: u64,
    #[arg(long, env = "ENVELOPE_QUEUE_URL")]
    pub envelope_queue_url: String,
    /// Bucket for envelopes over the SQS inline bound; unset disables claim-check.
    #[arg(long, env = "S3_CLAIM_CHECK_BUCKET")]
    pub s3_claim_check_bucket: Option<String>,
    /// Endpoint override for SQS, S3 and DynamoDB (LocalStack).
    #[arg(long, env = "RUN_SQS_S3_ENDPOINT_URL")]
    pub run_sqs_s3_endpoint_url: Option<String>,
    #[arg(long, env = "REDIS_URI", default_value = DEFAULT_REDIS_URI, hide_env_values = true)]
    pub redis_uri: String,
    #[arg(long, env = "REDIS_KEY_PREFIX", default_value = DEFAULT_KEY_PREFIX)]
    pub redis_key_prefix: String,
    /// Default model slug for envelopes that omit `inference`.
    #[arg(long, env = "OPENROUTER_MODEL", default_value = DEFAULT_OPENROUTER_MODEL)]
    pub openrouter_model: String,
    /// Comma-separated list of enabled worker inference providers (`openrouter`, `isoquant`).
    #[arg(long, env = "INTAKE_ENABLED_PROVIDERS", default_value = "openrouter")]
    pub enabled_providers: String,
    #[arg(long, env = "GENERATION_EFFORT_DEFAULT", default_value = "medium")]
    pub effort_default: String,
    #[arg(long, env = "GENERATION_EFFORT_MAX", default_value = "high")]
    pub effort_max: String,
    #[arg(long, env = "GENERATION_MAX_OUTPUT_TOKENS", default_value_t = 4096)]
    pub max_output_tokens: u64,
    #[arg(long, env = "GENERATION_TEMPERATURE", default_value_t = 0.7)]
    pub temperature: f64,
    #[arg(long, env = "TASK_LIST_MAX", default_value_t = 20)]
    pub task_list_max: usize,
    #[arg(long, env = "STEERING_MAX_TEXT_BYTES", default_value_t = 4096)]
    pub steering_max_text_bytes: usize,
    #[arg(long, env = "STEERING_TTL_SECONDS", default_value_t = 3600)]
    pub steering_ttl_seconds: u64,
    /// JSON array declaring additional non-sse outlet services and target key rules.
    #[arg(long, env = "OUTLET_CATALOG_JSON")]
    pub outlet_catalog_json: Option<String>,
}

#[derive(Clone, Debug)]
pub struct HttpConfig {
    pub auth_config_file: String,
    pub intake: IntakeConfig,
    pub inference: InferenceAdmission,
    pub outlet_catalog: OutletCatalog,
    pub queue_url: String,
    pub claim_bucket: Option<String>,
    pub endpoint_url: Option<String>,
    pub redis_uri: String,
    pub redis_key_prefix: String,
    pub task_list_max: usize,
    pub steering: SteeringKnobs,
}

impl HttpConfig {
    pub fn from_args(args: &HttpArgs) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !args.auth_config_file.trim().is_empty(),
            "AUTH_CONFIG_FILE must not be empty"
        );
        anyhow::ensure!(
            !args.envelope_queue_url.trim().is_empty(),
            "ENVELOPE_QUEUE_URL must not be empty"
        );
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
        anyhow::ensure!(
            openrouter_enabled || isoquant_enabled,
            "INTAKE_ENABLED_PROVIDERS must enable at least one provider"
        );
        let effort_default: Effort = args
            .effort_default
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid GENERATION_EFFORT_DEFAULT"))?;
        let effort_max: Effort = args
            .effort_max
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid GENERATION_EFFORT_MAX"))?;
        let outlet_catalog = OutletCatalog::from_json(args.outlet_catalog_json.as_deref())
            .map_err(|err| anyhow::anyhow!("{err}"))?;
        Ok(Self {
            auth_config_file: args.auth_config_file.clone(),
            intake: IntakeConfig {
                port: args.port,
                body_warn_bytes: args.body_warn_bytes,
                seen_ttl_seconds: args.message_state_ttl_seconds,
                max_backlog: args.intake_queue_depth_limit.max(1),
            },
            inference: InferenceAdmission {
                default_route: openrouter_only(&args.openrouter_model),
                openrouter_enabled,
                isoquant_enabled,
                effort_default,
                effort_max,
                max_output_tokens: args.max_output_tokens,
                temperature: args.temperature,
            },
            outlet_catalog,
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
            task_list_max: args.task_list_max.max(1),
            steering: SteeringKnobs {
                max_text_bytes: args.steering_max_text_bytes.max(1),
                settled_window_seconds: args.steering_ttl_seconds.max(60),
                record_ttl_seconds: Duration::from_secs(args.message_state_ttl_seconds).as_secs(),
            },
        })
    }
}
