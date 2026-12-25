//! CLI and environment configuration for `tessera-internal-mcp`.

use anyhow::{Context, Result, bail};
use clap::Args;
use url::Url;

use crate::DEFAULT_REQUIRED_SCOPE;

pub const DEFAULT_INTERNAL_MCP_PORT: u16 = 18093;

#[derive(Clone, Debug, Args)]
pub struct InternalMcpArgs {
    #[arg(long, env = "INTERNAL_MCP_BIND_ADDR", default_value = "0.0.0.0")]
    pub bind_addr: String,

    #[arg(
        long,
        env = "INTERNAL_MCP_PORT",
        default_value_t = DEFAULT_INTERNAL_MCP_PORT
    )]
    pub port: u16,

    #[arg(long, env = "INTERNAL_MCP_PUBLIC_URL")]
    pub public_url: Option<String>,

    #[arg(long, env = "OAUTH_ISSUER_URL")]
    pub oauth_issuer_url: String,

    #[arg(long, env = "OAUTH_JWKS_URL")]
    pub oauth_jwks_url: Option<String>,

    #[arg(
        long,
        env = "INTERNAL_MCP_REQUIRED_SCOPE",
        default_value = DEFAULT_REQUIRED_SCOPE
    )]
    pub required_scope: String,

    #[arg(long, env = "INTERNAL_MCP_ALLOWED_ORIGINS", value_delimiter = ',')]
    pub allowed_origins: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct InternalMcpConfig {
    pub bind_addr: String,
    pub port: u16,
    pub public_url: String,
    pub oauth_issuer_url: String,
    pub oauth_jwks_url: String,
    pub required_scope: String,
    pub allowed_origins: Vec<String>,
}

impl InternalMcpConfig {
    pub fn from_args(args: InternalMcpArgs) -> Result<Self> {
        if args.port == 0 {
            bail!("INTERNAL_MCP_PORT must be > 0");
        }
        let oauth_issuer_url = normalize_http_url(&args.oauth_issuer_url, "OAUTH_ISSUER_URL")?;
        let public_url = match args
            .public_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => normalize_http_url(raw, "INTERNAL_MCP_PUBLIC_URL")?,
            None => format!("http://localhost:{}", args.port),
        };
        let oauth_jwks_url = match args
            .oauth_jwks_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => normalize_http_url(raw, "OAUTH_JWKS_URL")?,
            None => format!("{oauth_issuer_url}/.well-known/jwks.json"),
        };
        let required_scope = args.required_scope.trim().to_owned();
        if required_scope.is_empty() {
            bail!("INTERNAL_MCP_REQUIRED_SCOPE must not be empty");
        }
        let allowed_origins = args
            .allowed_origins
            .into_iter()
            .map(|o| o.trim().trim_end_matches('/').to_owned())
            .filter(|o| !o.is_empty())
            .collect();
        Ok(Self {
            bind_addr: args.bind_addr,
            port: args.port,
            public_url,
            oauth_issuer_url,
            oauth_jwks_url,
            required_scope,
            allowed_origins,
        })
    }

    pub fn audiences(&self) -> Vec<String> {
        let base = self.public_url.trim_end_matches('/');
        vec![base.to_owned(), format!("{base}/mcp")]
    }
}

fn normalize_http_url(raw: &str, name: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let parsed = Url::parse(trimmed).with_context(|| format!("{name} must be a valid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        bail!("{name} must be an http/https URL with a host");
    }
    Ok(trimmed.to_owned())
}
