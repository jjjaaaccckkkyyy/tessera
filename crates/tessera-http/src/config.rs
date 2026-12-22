//! Standalone OAuth 2.1 / OIDC server configuration (`HttpArgs`, `HttpConfig`).

use std::fmt;

use tessera_auth::{AuthConfig, SigningKeyConfig};

pub const DEFAULT_INTAKE_PORT: u16 = 8090;
pub const DEFAULT_AUTH_CONFIG_FILE: &str = "config/auth.json";
pub const DEFAULT_KMS_SIGNING_KID: &str = "kms-active";

#[derive(Clone, clap::Args)]
pub struct HttpArgs {
    /// Path to the JSON OAuth/auth configuration file (clients, TTLs, cookie names, optional signing keys).
    #[arg(
        long,
        env = "AUTH_CONFIG_FILE",
        default_value = DEFAULT_AUTH_CONFIG_FILE
    )]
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
    /// Public browser origin (overrides `origin` in AUTH_CONFIG_FILE).
    #[arg(long, env = "PUBLIC_HTTP_ORIGIN")]
    pub public_http_origin: Option<String>,
    /// WebAuthn Relying Party ID (overrides `rpId` in AUTH_CONFIG_FILE).
    #[arg(long, env = "PUBLIC_RP_ID")]
    pub public_rp_id: Option<String>,
    /// Public OAuth 2.1 / OIDC issuer URL (overrides `issuer` in AUTH_CONFIG_FILE).
    #[arg(long, env = "OAUTH_ISSUER_URL")]
    pub oauth_issuer_url: Option<String>,
    /// Expected JWT `aud` claim (overrides `audience` in AUTH_CONFIG_FILE).
    #[arg(long, env = "OAUTH_AUDIENCE")]
    pub oauth_audience: Option<String>,
    /// DynamoDB auth table name (overrides `table` in AUTH_CONFIG_FILE).
    #[arg(long, env = "AUTH_TABLE_NAME")]
    pub auth_table_name: Option<String>,
    /// Mail bridge HTTP endpoint URL for OTP delivery (overrides `mailUrl` in AUTH_CONFIG_FILE).
    #[arg(long, env = "MAIL_URL")]
    pub mail_url: Option<String>,
    /// Bearer token for the mail bridge (overrides `mailToken` in AUTH_CONFIG_FILE).
    #[arg(long, env = "MAIL_TOKEN")]
    pub mail_token: Option<String>,
    /// Session/CSRF cookie HMAC secret, at least 32 bytes (overrides `cookieSecret` in AUTH_CONFIG_FILE).
    #[arg(long, env = "COOKIE_SECRET")]
    pub cookie_secret: Option<String>,
    /// Active AWS KMS P-256 signing key ID, ARN, or alias (injects an active KMS entry into `signingKeys`).
    #[arg(long, env = "KMS_SIGNING_KEY_ID")]
    pub kms_signing_key_id: Option<String>,
    /// JWK `kid` for the active AWS KMS signing key configured via `--kms-signing-key-id`.
    #[arg(
        long,
        env = "KMS_SIGNING_KID",
        default_value = DEFAULT_KMS_SIGNING_KID
    )]
    pub kms_signing_kid: String,
}

fn redacted_opt(value: &Option<String>) -> Option<&'static str> {
    value.as_ref().map(|_| "[REDACTED]")
}

impl fmt::Debug for HttpArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpArgs")
            .field("auth_config_file", &self.auth_config_file)
            .field("port", &self.port)
            .field("run_sqs_s3_endpoint_url", &self.run_sqs_s3_endpoint_url)
            .field("kms_endpoint_url", &self.kms_endpoint_url)
            .field("public_http_origin", &self.public_http_origin)
            .field("public_rp_id", &self.public_rp_id)
            .field("oauth_issuer_url", &self.oauth_issuer_url)
            .field("oauth_audience", &self.oauth_audience)
            .field("auth_table_name", &self.auth_table_name)
            .field("mail_url", &self.mail_url)
            .field("mail_token", &redacted_opt(&self.mail_token))
            .field("cookie_secret", &redacted_opt(&self.cookie_secret))
            .field("kms_signing_key_id", &self.kms_signing_key_id)
            .field("kms_signing_kid", &self.kms_signing_kid)
            .finish()
    }
}

#[derive(Clone)]
pub struct HttpConfig {
    pub auth_config_file: String,
    pub port: u16,
    pub endpoint_url: Option<String>,
    pub kms_endpoint_url: Option<String>,
    pub public_http_origin: Option<String>,
    pub public_rp_id: Option<String>,
    pub oauth_issuer_url: Option<String>,
    pub oauth_audience: Option<String>,
    pub auth_table_name: Option<String>,
    pub mail_url: Option<String>,
    pub mail_token: Option<String>,
    pub cookie_secret: Option<String>,
    pub kms_signing_key_id: Option<String>,
    pub kms_signing_kid: String,
}

impl fmt::Debug for HttpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpConfig")
            .field("auth_config_file", &self.auth_config_file)
            .field("port", &self.port)
            .field("endpoint_url", &self.endpoint_url)
            .field("kms_endpoint_url", &self.kms_endpoint_url)
            .field("public_http_origin", &self.public_http_origin)
            .field("public_rp_id", &self.public_rp_id)
            .field("oauth_issuer_url", &self.oauth_issuer_url)
            .field("oauth_audience", &self.oauth_audience)
            .field("auth_table_name", &self.auth_table_name)
            .field("mail_url", &self.mail_url)
            .field("mail_token", &redacted_opt(&self.mail_token))
            .field("cookie_secret", &redacted_opt(&self.cookie_secret))
            .field("kms_signing_key_id", &self.kms_signing_key_id)
            .field("kms_signing_kid", &self.kms_signing_kid)
            .finish()
    }
}

fn non_empty(value: &Option<String>) -> Option<String> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

impl HttpConfig {
    pub fn from_args(args: &HttpArgs) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !args.auth_config_file.trim().is_empty(),
            "AUTH_CONFIG_FILE must not be empty"
        );
        let trimmed_kid = args.kms_signing_kid.trim();
        let kms_signing_kid = if trimmed_kid.is_empty() {
            DEFAULT_KMS_SIGNING_KID.to_owned()
        } else {
            trimmed_kid.to_owned()
        };
        Ok(Self {
            auth_config_file: args.auth_config_file.clone(),
            port: args.port,
            endpoint_url: non_empty(&args.run_sqs_s3_endpoint_url),
            kms_endpoint_url: non_empty(&args.kms_endpoint_url),
            public_http_origin: non_empty(&args.public_http_origin),
            public_rp_id: non_empty(&args.public_rp_id),
            oauth_issuer_url: non_empty(&args.oauth_issuer_url),
            oauth_audience: non_empty(&args.oauth_audience),
            auth_table_name: non_empty(&args.auth_table_name),
            mail_url: non_empty(&args.mail_url),
            mail_token: non_empty(&args.mail_token),
            cookie_secret: non_empty(&args.cookie_secret),
            kms_signing_key_id: non_empty(&args.kms_signing_key_id),
            kms_signing_kid,
        })
    }

    /// Merges CLI/env overrides on top of the JSON-loaded `AuthConfig`
    /// (precedence: flag > env > JSON > default).
    pub fn apply_overrides(&self, auth: &mut AuthConfig) {
        if let Some(origin) = &self.public_http_origin {
            auth.origin = origin.clone();
        }
        if let Some(rp_id) = &self.public_rp_id {
            auth.rp_id = rp_id.clone();
        }
        if let Some(issuer) = &self.oauth_issuer_url {
            auth.issuer = Some(issuer.clone());
        }
        if let Some(audience) = &self.oauth_audience {
            auth.audience = Some(audience.clone());
        }
        if let Some(table) = &self.auth_table_name {
            auth.table = table.clone();
        }
        if let Some(mail_url) = &self.mail_url {
            auth.mail_url = mail_url.clone();
        }
        if let Some(mail_token) = &self.mail_token {
            auth.mail_token = mail_token.clone();
        }
        if let Some(cookie_secret) = &self.cookie_secret {
            auth.cookie_secret = cookie_secret.clone();
        }
        if let Some(key_id) = &self.kms_signing_key_id {
            let kid = if self.kms_signing_kid.trim().is_empty() {
                DEFAULT_KMS_SIGNING_KID
            } else {
                self.kms_signing_kid.trim()
            };
            for entry in &mut auth.signing_keys {
                entry.active = false;
            }
            let injected = SigningKeyConfig {
                kid: kid.to_owned(),
                kms_key_id: Some(key_id.clone()),
                private_key_pem: None,
                public_key_pem: None,
                active: true,
            };
            if let Some(existing) = auth.signing_keys.iter_mut().find(|k| k.kid == kid) {
                *existing = injected;
            } else {
                auth.signing_keys.push(injected);
            }
        }
    }
}
