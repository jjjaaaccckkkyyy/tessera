//! Standalone OAuth 2.1 / OIDC server configuration (`HttpArgs`, `HttpConfig`).

use std::fmt;

use tessera_auth::{AuthConfig, GrantType, OAuthClientConfig, SigningKeyConfig};

pub const DEFAULT_INTAKE_PORT: u16 = 8090;
pub const DEFAULT_AUTH_CONFIG_FILE: &str = "config/auth.json";
pub const DEFAULT_KMS_SIGNING_KID: &str = "kms-active";
pub const DEFAULT_INTERNAL_MCP_CLIENT_ID: &str = "tessera-worker";
pub const DEFAULT_INTERNAL_MCP_ALLOWED_SCOPES: &str = "internal:tools";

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
    /// Shared DynamoDB context/workspace table name for agent ownership checks.
    #[arg(
        long,
        env = "CONTEXT_TABLE",
        default_value = tessera_store::context::DEFAULT_CONTEXT_TABLE_NAME
    )]
    pub context_table: String,
    /// Key prefix for items in `CONTEXT_TABLE`.
    #[arg(
        long,
        env = "REDIS_KEY_PREFIX",
        default_value = tessera_core::keys::DEFAULT_KEY_PREFIX
    )]
    pub redis_key_prefix: String,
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
    /// OAuth `client_id` for the env-injected internal MCP delegation client.
    #[arg(
        long,
        env = "INTERNAL_MCP_CLIENT_ID",
        default_value = DEFAULT_INTERNAL_MCP_CLIENT_ID
    )]
    pub internal_mcp_client_id: String,
    /// Ed25519 SPKI public key PEM for the internal MCP delegation client (`private_key_jwt`).
    #[arg(
        long,
        env = "INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM",
        allow_hyphen_values = true
    )]
    pub internal_mcp_client_public_key_pem: Option<String>,
    /// Comma-separated RFC 8707 `resource` URLs allowed for internal MCP delegated tokens.
    #[arg(long, env = "INTERNAL_MCP_ALLOWED_RESOURCES")]
    pub internal_mcp_allowed_resources: Option<String>,
    /// Comma- or space-separated scopes allowed for internal MCP delegated tokens.
    #[arg(
        long,
        env = "INTERNAL_MCP_ALLOWED_SCOPES",
        default_value = DEFAULT_INTERNAL_MCP_ALLOWED_SCOPES
    )]
    pub internal_mcp_allowed_scopes: String,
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
            .field("context_table", &self.context_table)
            .field("redis_key_prefix", &self.redis_key_prefix)
            .field("mail_url", &self.mail_url)
            .field("mail_token", &redacted_opt(&self.mail_token))
            .field("cookie_secret", &redacted_opt(&self.cookie_secret))
            .field("kms_signing_key_id", &self.kms_signing_key_id)
            .field("kms_signing_kid", &self.kms_signing_kid)
            .field("internal_mcp_client_id", &self.internal_mcp_client_id)
            .field(
                "has_internal_mcp_client_public_key",
                &self.internal_mcp_client_public_key_pem.is_some(),
            )
            .field(
                "internal_mcp_allowed_resources",
                &self.internal_mcp_allowed_resources,
            )
            .field(
                "internal_mcp_allowed_scopes",
                &self.internal_mcp_allowed_scopes,
            )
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
    pub context_table: String,
    pub redis_key_prefix: String,
    pub mail_url: Option<String>,
    pub mail_token: Option<String>,
    pub cookie_secret: Option<String>,
    pub kms_signing_key_id: Option<String>,
    pub kms_signing_kid: String,
    pub internal_mcp_client_id: String,
    pub internal_mcp_client_public_key_pem: Option<String>,
    pub internal_mcp_allowed_resources: Vec<String>,
    pub internal_mcp_allowed_scopes: Vec<String>,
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
            .field("context_table", &self.context_table)
            .field("redis_key_prefix", &self.redis_key_prefix)
            .field("mail_url", &self.mail_url)
            .field("mail_token", &redacted_opt(&self.mail_token))
            .field("cookie_secret", &redacted_opt(&self.cookie_secret))
            .field("kms_signing_key_id", &self.kms_signing_key_id)
            .field("kms_signing_kid", &self.kms_signing_kid)
            .field("internal_mcp_client_id", &self.internal_mcp_client_id)
            .field(
                "has_internal_mcp_client_public_key",
                &self.internal_mcp_client_public_key_pem.is_some(),
            )
            .field(
                "internal_mcp_allowed_resources",
                &self.internal_mcp_allowed_resources,
            )
            .field(
                "internal_mcp_allowed_scopes",
                &self.internal_mcp_allowed_scopes,
            )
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
        let internal_mcp_client_public_key_pem =
            non_empty(&args.internal_mcp_client_public_key_pem);
        let internal_mcp_allowed_resources: Vec<String> = args
            .internal_mcp_allowed_resources
            .as_deref()
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let internal_mcp_allowed_scopes: Vec<String> = args
            .internal_mcp_allowed_scopes
            .split(|c: char| c == ',' || c.is_whitespace())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        let internal_mcp_client_id = args.internal_mcp_client_id.trim().to_owned();

        if internal_mcp_client_public_key_pem.is_some() && internal_mcp_allowed_resources.is_empty()
        {
            anyhow::bail!(
                "INTERNAL_MCP_ALLOWED_RESOURCES must be set when INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM is set"
            );
        }
        if internal_mcp_client_public_key_pem.is_none()
            && !internal_mcp_allowed_resources.is_empty()
        {
            anyhow::bail!(
                "INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM must be set when INTERNAL_MCP_ALLOWED_RESOURCES is set"
            );
        }
        if internal_mcp_client_public_key_pem.is_some() && internal_mcp_client_id.is_empty() {
            anyhow::bail!(
                "INTERNAL_MCP_CLIENT_ID must not be empty when internal MCP delegation is configured"
            );
        }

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
            context_table: {
                let t = args.context_table.trim();
                if t.is_empty() {
                    tessera_store::context::DEFAULT_CONTEXT_TABLE_NAME.to_owned()
                } else {
                    t.to_owned()
                }
            },
            redis_key_prefix: args.redis_key_prefix.clone(),
            mail_url: non_empty(&args.mail_url),
            mail_token: non_empty(&args.mail_token),
            cookie_secret: non_empty(&args.cookie_secret),
            kms_signing_key_id: non_empty(&args.kms_signing_key_id),
            kms_signing_kid,
            internal_mcp_client_id,
            internal_mcp_client_public_key_pem,
            internal_mcp_allowed_resources,
            internal_mcp_allowed_scopes,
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
        if let Some(pub_pem) = &self.internal_mcp_client_public_key_pem {
            let injected = OAuthClientConfig {
                client_id: self.internal_mcp_client_id.clone(),
                name: "Internal MCP Delegation Client".to_owned(),
                redirect_uris: Vec::new(),
                allowed_grants: vec![GrantType::TokenExchange],
                allowed_scopes: self.internal_mcp_allowed_scopes.clone(),
                client_auth_public_key_pem: Some(pub_pem.clone()),
                allowed_resources: self.internal_mcp_allowed_resources.clone(),
                delegated_token_ttl_secs: Some(120),
            };
            if let Some(existing) = auth
                .clients
                .iter_mut()
                .find(|c| c.client_id == self.internal_mcp_client_id)
            {
                *existing = injected;
            } else {
                auth.clients.push(injected);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use tessera_auth::{Auth, test_auth_config};

    use super::*;

    fn test_ed25519_public_pem() -> String {
        use ed25519_dalek::pkcs8::EncodePublicKey as _;
        ed25519_dalek::SigningKey::from_bytes(&[0x77; 32])
            .verifying_key()
            .to_public_key_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF)
            .unwrap()
    }

    fn parse_args(extra: &[&str]) -> HttpArgs {
        let mut argv = vec!["tessera-http"];
        argv.extend_from_slice(extra);
        #[derive(Parser)]
        struct Wrapper {
            #[command(flatten)]
            args: HttpArgs,
        }
        Wrapper::try_parse_from(argv).expect("args parse").args
    }

    #[test]
    fn env_override_injects_valid_token_exchange_client() {
        let pub_pem = test_ed25519_public_pem();
        let cfg = HttpConfig::from_args(&parse_args(&[
            "--internal-mcp-client-public-key-pem",
            &pub_pem,
            "--internal-mcp-allowed-resources",
            "http://127.0.0.1:18093/mcp, http://localhost:18093/mcp",
            "--internal-mcp-allowed-scopes",
            "internal:tools",
        ]))
        .expect("valid delegation env");

        let mut auth_cfg = test_auth_config();
        let initial_len = auth_cfg.clients.len();
        cfg.apply_overrides(&mut auth_cfg);
        assert_eq!(auth_cfg.clients.len(), initial_len + 1);
        let client = auth_cfg
            .clients
            .iter()
            .find(|c| c.client_id == DEFAULT_INTERNAL_MCP_CLIENT_ID)
            .expect("injected worker client");
        assert_eq!(client.allowed_grants, vec![GrantType::TokenExchange]);
        assert_eq!(
            client.allowed_resources,
            vec!["http://127.0.0.1:18093/mcp", "http://localhost:18093/mcp"]
        );
        assert!(Auth::memory(auth_cfg).is_ok());
    }

    #[test]
    fn half_configured_delegation_env_fails_closed() {
        let pub_pem = test_ed25519_public_pem();
        assert!(
            HttpConfig::from_args(&parse_args(&[
                "--internal-mcp-client-public-key-pem",
                &pub_pem,
            ]))
            .is_err()
        );
        assert!(
            HttpConfig::from_args(&parse_args(&[
                "--internal-mcp-allowed-resources",
                "http://127.0.0.1:18093/mcp",
            ]))
            .is_err()
        );
    }

    #[test]
    fn unset_delegation_env_leaves_clients_unchanged() {
        let cfg = HttpConfig::from_args(&parse_args(&[])).expect("default args");
        let mut auth_cfg = test_auth_config();
        let initial_len = auth_cfg.clients.len();
        cfg.apply_overrides(&mut auth_cfg);
        assert_eq!(auth_cfg.clients.len(), initial_len);
    }
}
