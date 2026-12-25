//! CLI and environment configuration for `tessera-internal-mcp`.

use std::fmt;

use anyhow::{Context, Result, bail};
use clap::Args;
use url::Url;

use crate::DEFAULT_REQUIRED_SCOPE;
use crate::memory::SurrealConfig;
use crate::memory::surreal::parse_ws_endpoint;

pub const DEFAULT_INTERNAL_MCP_PORT: u16 = 18093;

#[derive(Clone, Args)]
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

    #[arg(long, env = "SURREALDB_URL")]
    pub surrealdb_url: Option<String>,

    #[arg(long, env = "SURREALDB_NS", default_value = "tessera")]
    pub surrealdb_ns: String,

    #[arg(long, env = "SURREALDB_DB", default_value = "memory")]
    pub surrealdb_db: String,

    #[arg(long, env = "SURREALDB_USER", default_value = "root")]
    pub surrealdb_user: String,

    #[arg(long, env = "SURREALDB_PASS", default_value = "root")]
    pub surrealdb_pass: String,
}

impl fmt::Debug for InternalMcpArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InternalMcpArgs")
            .field("bind_addr", &self.bind_addr)
            .field("port", &self.port)
            .field("public_url", &self.public_url)
            .field("oauth_issuer_url", &self.oauth_issuer_url)
            .field("oauth_jwks_url", &self.oauth_jwks_url)
            .field("required_scope", &self.required_scope)
            .field("allowed_origins", &self.allowed_origins)
            .field("surrealdb_url", &self.surrealdb_url)
            .field("surrealdb_ns", &self.surrealdb_ns)
            .field("surrealdb_db", &self.surrealdb_db)
            .field("surrealdb_user", &self.surrealdb_user)
            .field("surrealdb_pass", &"[redacted]")
            .finish()
    }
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
    pub surrealdb: Option<SurrealConfig>,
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
        let surrealdb = match args.surrealdb_url {
            None => None,
            Some(raw) => {
                let url = validate_surrealdb_url(&raw)?;
                let namespace = require_nonempty(&args.surrealdb_ns, "SURREALDB_NS")?;
                let database = require_nonempty(&args.surrealdb_db, "SURREALDB_DB")?;
                let username = require_nonempty(&args.surrealdb_user, "SURREALDB_USER")?;
                if args.surrealdb_pass.trim().is_empty() {
                    bail!("SURREALDB_PASS must not be empty");
                }
                Some(SurrealConfig {
                    url,
                    namespace,
                    database,
                    username,
                    password: args.surrealdb_pass,
                })
            }
        };
        Ok(Self {
            bind_addr: args.bind_addr,
            port: args.port,
            public_url,
            oauth_issuer_url,
            oauth_jwks_url,
            required_scope,
            allowed_origins,
            surrealdb,
        })
    }

    pub fn audiences(&self) -> Vec<String> {
        let base = self.public_url.trim_end_matches('/');
        vec![base.to_owned(), format!("{base}/mcp")]
    }
}

fn require_nonempty(raw: &str, name: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("{name} must not be empty");
    }
    Ok(trimmed.to_owned())
}

fn validate_surrealdb_url(raw: &str) -> Result<String> {
    parse_ws_endpoint(raw).map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(raw.trim().to_owned())
}

fn normalize_http_url(raw: &str, name: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let parsed = Url::parse(trimmed).with_context(|| format!("{name} must be a valid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        bail!("{name} must be an http/https URL with a host");
    }
    Ok(trimmed.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_args() -> InternalMcpArgs {
        InternalMcpArgs {
            bind_addr: "127.0.0.1".to_owned(),
            port: DEFAULT_INTERNAL_MCP_PORT,
            public_url: None,
            oauth_issuer_url: "https://tessera.test".to_owned(),
            oauth_jwks_url: None,
            required_scope: DEFAULT_REQUIRED_SCOPE.to_owned(),
            allowed_origins: Vec::new(),
            surrealdb_url: None,
            surrealdb_ns: "tessera".to_owned(),
            surrealdb_db: "memory".to_owned(),
            surrealdb_user: "root".to_owned(),
            surrealdb_pass: "root".to_owned(),
        }
    }

    #[test]
    fn surrealdb_unset_disables_memory() {
        let cfg = InternalMcpConfig::from_args(base_args()).unwrap();
        assert!(cfg.surrealdb.is_none());
    }

    #[test]
    fn surrealdb_accepts_ws_and_wss_urls() {
        for url in ["ws://127.0.0.1:8000", "wss://surreal.internal:8443/rpc"] {
            let mut args = base_args();
            args.surrealdb_url = Some(url.to_owned());
            args.surrealdb_ns = " custom_ns ".to_owned();
            args.surrealdb_db = " custom_db ".to_owned();
            args.surrealdb_user = " writer ".to_owned();
            args.surrealdb_pass = "s3cr3t".to_owned();
            let cfg = InternalMcpConfig::from_args(args).unwrap();
            let scfg = cfg.surrealdb.expect("surrealdb config present");
            assert_eq!(scfg.url, url);
            assert_eq!(scfg.namespace, "custom_ns");
            assert_eq!(scfg.database, "custom_db");
            assert_eq!(scfg.username, "writer");
            assert_eq!(scfg.password, "s3cr3t");
        }
    }

    #[test]
    fn surrealdb_rejects_explicit_empty_url() {
        for raw in ["", "   "] {
            let mut args = base_args();
            args.surrealdb_url = Some(raw.to_owned());
            let err = InternalMcpConfig::from_args(args).unwrap_err();
            assert!(err.to_string().contains("SURREALDB_URL"), "{err}");
        }
    }

    #[test]
    fn surrealdb_rejects_invalid_url_shapes_without_leaking_secrets() {
        for bad in [
            "http://127.0.0.1:8000",
            "https://127.0.0.1:8000",
            "ws://",
            "ws://user:secret@127.0.0.1:8000",
            "ws://127.0.0.1:8000?token=secret",
            "ws://127.0.0.1:8000#frag",
            "not-a-url",
        ] {
            let mut args = base_args();
            args.surrealdb_url = Some(bad.to_owned());
            let err = InternalMcpConfig::from_args(args).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("SURREALDB_URL"), "{msg}");
            assert!(!msg.contains("secret"), "{msg}");
        }
    }

    #[test]
    fn surrealdb_rejects_empty_required_fields() {
        let cases = [
            ("SURREALDB_NS", 0),
            ("SURREALDB_DB", 1),
            ("SURREALDB_USER", 2),
            ("SURREALDB_PASS", 3),
        ];
        for (env_name, idx) in cases {
            let mut args = base_args();
            args.surrealdb_url = Some("ws://127.0.0.1:8000".to_owned());
            match idx {
                0 => args.surrealdb_ns = "   ".to_owned(),
                1 => args.surrealdb_db = String::new(),
                2 => args.surrealdb_user = " ".to_owned(),
                _ => args.surrealdb_pass = "  ".to_owned(),
            }
            let err = InternalMcpConfig::from_args(args).unwrap_err();
            assert!(err.to_string().contains(env_name), "{err}");
        }
    }

    #[test]
    fn debug_redacts_surrealdb_pass() {
        let mut args = base_args();
        args.surrealdb_url = Some("wss://db.example.com".to_owned());
        args.surrealdb_pass = "top-secret-pw".to_owned();
        let args_dbg = format!("{args:?}");
        assert!(!args_dbg.contains("top-secret-pw"));
        assert!(args_dbg.contains("[redacted]"));

        let cfg = InternalMcpConfig::from_args(args).unwrap();
        let cfg_dbg = format!("{cfg:?}");
        assert!(!cfg_dbg.contains("top-secret-pw"));
        assert!(cfg_dbg.contains("[redacted]"));
    }
}
