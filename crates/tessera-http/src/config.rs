//! Standalone OAuth 2.1 / OIDC server configuration (`HttpArgs`, `HttpConfig`)
//! plus shared admission structs (`IntakeConfig`, `InferenceAdmission`) reused
//! by `tessera-mcp-server` and all-in-one `tessera run`.

use tessera_core::effort::Effort;
use tessera_core::envelope::{InferencePolicy, openrouter_only};
use tessera_core::types::DEFAULT_OPENROUTER_MODEL;

pub const DEFAULT_INTAKE_PORT: u16 = 8090;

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

#[derive(Debug, Clone, clap::Args)]
pub struct HttpArgs {
    /// Path to the JSON OAuth/auth configuration file.
    #[arg(long, env = "AUTH_CONFIG_FILE")]
    pub auth_config_file: String,
    /// HTTP listen port; 0 asks the kernel for one.
    #[arg(long, env = "INTAKE_PORT", default_value_t = DEFAULT_INTAKE_PORT)]
    pub port: u16,
    /// Endpoint override for DynamoDB (LocalStack).
    #[arg(long, env = "RUN_SQS_S3_ENDPOINT_URL")]
    pub run_sqs_s3_endpoint_url: Option<String>,
}

#[derive(Clone, Debug)]
pub struct HttpConfig {
    pub auth_config_file: String,
    pub port: u16,
    pub endpoint_url: Option<String>,
}

impl HttpConfig {
    pub fn from_args(args: &HttpArgs) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !args.auth_config_file.trim().is_empty(),
            "AUTH_CONFIG_FILE must not be empty"
        );
        Ok(Self {
            auth_config_file: args.auth_config_file.clone(),
            port: args.port,
            endpoint_url: args
                .run_sqs_s3_endpoint_url
                .clone()
                .filter(|s| !s.trim().is_empty()),
        })
    }
}
