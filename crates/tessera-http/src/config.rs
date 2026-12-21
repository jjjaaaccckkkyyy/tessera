//! Standalone OAuth 2.1 / OIDC server configuration (`HttpArgs`, `HttpConfig`).

pub const DEFAULT_INTAKE_PORT: u16 = 8090;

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
    /// Endpoint override for AWS KMS (LocalStack or mock KMS).
    #[arg(long, env = "KMS_ENDPOINT_URL")]
    pub kms_endpoint_url: Option<String>,
}

#[derive(Clone, Debug)]
pub struct HttpConfig {
    pub auth_config_file: String,
    pub port: u16,
    pub endpoint_url: Option<String>,
    pub kms_endpoint_url: Option<String>,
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
            kms_endpoint_url: args
                .kms_endpoint_url
                .clone()
                .filter(|s| !s.trim().is_empty()),
        })
    }
}
