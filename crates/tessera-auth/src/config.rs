use std::collections::{HashMap, HashSet};
use std::fmt;

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use url::Url;

pub const PUBLIC_SCOPES: &[&str] = &[
    "openid",
    "prompts:write",
    "tasks:read",
    "steering:write",
    "actor",
    "outlets:write",
    "outlets:read",
];

pub const DEFAULT_SCOPES: &[&str] = &[
    "openid",
    "prompts:write",
    "tasks:read",
    "steering:write",
    "outlets:write",
    "outlets:read",
];

pub const OPENID_SCOPE: &str = "openid";
pub const ACTOR_SCOPE: &str = "actor";
pub const DEFAULT_AUTH_TABLE: &str = "tessera-auth";

const DEFAULT_SESSION_COOKIE_NAME: &str = "tessera_session";
const DEFAULT_CSRF_COOKIE_NAME: &str = "tessera_csrf";
const DEFAULT_ACCESS_TOKEN_TTL_SECS: u64 = 900;
const DEFAULT_ID_TOKEN_TTL_SECS: u64 = 900;
const DEFAULT_REFRESH_TOKEN_TTL_SECS: u64 = 30 * 24 * 60 * 60;
const DEFAULT_AUTH_CODE_TTL_SECS: u64 = 120;
const DEFAULT_DEVICE_CODE_TTL_SECS: u64 = 600;
const DEFAULT_DEVICE_POLL_INTERVAL_SECS: u64 = 5;
const DEFAULT_SESSION_TTL_SECS: u64 = 7 * 24 * 60 * 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrantType {
    AuthorizationCode,
    #[serde(
        rename = "urn:ietf:params:oauth:grant-type:device_code",
        alias = "device_code"
    )]
    DeviceCode,
    RefreshToken,
    #[serde(
        rename = "urn:ietf:params:oauth:grant-type:token-exchange",
        alias = "token_exchange"
    )]
    TokenExchange,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SigningKeyConfig {
    pub kid: String,
    #[serde(default, alias = "private_key_pem")]
    pub private_key_pem: Option<String>,
    #[serde(default, alias = "kms_key_id")]
    pub kms_key_id: Option<String>,
    #[serde(default, alias = "public_key_pem")]
    pub public_key_pem: Option<String>,
    #[serde(default)]
    pub active: bool,
}

impl fmt::Debug for SigningKeyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SigningKeyConfig")
            .field("kid", &self.kid)
            .field(
                "private_key_pem",
                &self.private_key_pem.as_ref().map(|_| "[REDACTED]"),
            )
            .field("kms_key_id", &self.kms_key_id)
            .field("has_public_key", &self.public_key_pem.is_some())
            .field("active", &self.active)
            .finish()
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthClientConfig {
    #[serde(alias = "client_id")]
    pub client_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default, alias = "redirect_uris")]
    pub redirect_uris: Vec<String>,
    #[serde(default = "default_grants", alias = "allowed_grants")]
    pub allowed_grants: Vec<GrantType>,
    #[serde(default = "default_client_scopes", alias = "allowed_scopes")]
    pub allowed_scopes: Vec<String>,
    #[serde(default, alias = "client_auth_public_key_pem")]
    pub client_auth_public_key_pem: Option<String>,
    #[serde(default, alias = "allowed_resources")]
    pub allowed_resources: Vec<String>,
    #[serde(default, alias = "delegated_token_ttl_secs")]
    pub delegated_token_ttl_secs: Option<u64>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthConfig {
    #[serde(default)]
    pub origin: String,
    #[serde(default, alias = "rp_id")]
    pub rp_id: String,
    #[serde(default, alias = "mail_url")]
    pub mail_url: String,
    #[serde(default, alias = "mail_token")]
    pub mail_token: String,
    #[serde(default = "default_table")]
    pub table: String,
    #[serde(default)]
    pub issuer: Option<String>,
    #[serde(default)]
    pub audience: Option<String>,
    #[serde(default, alias = "signing_keys")]
    pub signing_keys: Vec<SigningKeyConfig>,
    #[serde(default, alias = "cookie_secret")]
    pub cookie_secret: String,
    #[serde(default = "default_session_cookie_name", alias = "session_cookie_name")]
    pub session_cookie_name: String,
    #[serde(default = "default_csrf_cookie_name", alias = "csrf_cookie_name")]
    pub csrf_cookie_name: String,
    #[serde(
        default = "default_access_token_ttl_secs",
        alias = "access_token_ttl_secs"
    )]
    pub access_token_ttl_secs: u64,
    #[serde(default = "default_id_token_ttl_secs", alias = "id_token_ttl_secs")]
    pub id_token_ttl_secs: u64,
    #[serde(
        default = "default_refresh_token_ttl_secs",
        alias = "refresh_token_ttl_secs"
    )]
    pub refresh_token_ttl_secs: u64,
    #[serde(default = "default_auth_code_ttl_secs", alias = "auth_code_ttl_secs")]
    pub auth_code_ttl_secs: u64,
    #[serde(
        default = "default_device_code_ttl_secs",
        alias = "device_code_ttl_secs"
    )]
    pub device_code_ttl_secs: u64,
    #[serde(
        default = "default_device_poll_interval_secs",
        alias = "device_poll_interval_secs"
    )]
    pub device_poll_interval_secs: u64,
    #[serde(default = "default_session_ttl_secs", alias = "session_ttl_secs")]
    pub session_ttl_secs: u64,
    #[serde(default)]
    pub clients: Vec<OAuthClientConfig>,
}

impl fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthConfig")
            .field("origin", &self.origin)
            .field("rp_id", &self.rp_id)
            .field("mail_url", &self.mail_url)
            .field("mail_token", &"[REDACTED]")
            .field("table", &self.table)
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("signing_keys", &self.signing_keys)
            .field(
                "cookie_secret",
                if self.cookie_secret.is_empty() {
                    &"[UNSET]"
                } else {
                    &"[REDACTED]"
                },
            )
            .field("session_cookie_name", &self.session_cookie_name)
            .field("csrf_cookie_name", &self.csrf_cookie_name)
            .field("access_token_ttl_secs", &self.access_token_ttl_secs)
            .field("id_token_ttl_secs", &self.id_token_ttl_secs)
            .field("refresh_token_ttl_secs", &self.refresh_token_ttl_secs)
            .field("auth_code_ttl_secs", &self.auth_code_ttl_secs)
            .field("device_code_ttl_secs", &self.device_code_ttl_secs)
            .field("device_poll_interval_secs", &self.device_poll_interval_secs)
            .field("session_ttl_secs", &self.session_ttl_secs)
            .field("clients", &self.clients)
            .finish()
    }
}

fn default_table() -> String {
    DEFAULT_AUTH_TABLE.to_owned()
}

fn default_session_cookie_name() -> String {
    DEFAULT_SESSION_COOKIE_NAME.to_owned()
}

fn default_csrf_cookie_name() -> String {
    DEFAULT_CSRF_COOKIE_NAME.to_owned()
}

fn default_access_token_ttl_secs() -> u64 {
    DEFAULT_ACCESS_TOKEN_TTL_SECS
}

fn default_id_token_ttl_secs() -> u64 {
    DEFAULT_ID_TOKEN_TTL_SECS
}

fn default_refresh_token_ttl_secs() -> u64 {
    DEFAULT_REFRESH_TOKEN_TTL_SECS
}

fn default_auth_code_ttl_secs() -> u64 {
    DEFAULT_AUTH_CODE_TTL_SECS
}

fn default_device_code_ttl_secs() -> u64 {
    DEFAULT_DEVICE_CODE_TTL_SECS
}

fn default_device_poll_interval_secs() -> u64 {
    DEFAULT_DEVICE_POLL_INTERVAL_SECS
}

fn default_session_ttl_secs() -> u64 {
    DEFAULT_SESSION_TTL_SECS
}

fn default_grants() -> Vec<GrantType> {
    vec![GrantType::AuthorizationCode, GrantType::RefreshToken]
}

fn default_client_scopes() -> Vec<String> {
    DEFAULT_SCOPES.iter().map(|s| (*s).to_owned()).collect()
}

#[derive(Clone, Debug)]
pub(crate) struct ValidatedConfig {
    pub origin: String,
    pub secure_cookies: bool,
    pub issuer: String,
    pub audience: String,
    pub session_cookie_name: String,
    pub csrf_cookie_name: String,
    pub cookie_secret: Vec<u8>,
    pub access_token_ttl_secs: u64,
    pub id_token_ttl_secs: u64,
    pub refresh_token_ttl_secs: u64,
    pub auth_code_ttl_secs: u64,
    pub device_code_ttl_secs: u64,
    pub device_poll_interval_secs: u64,
    pub session_ttl_secs: u64,
    pub clients: HashMap<String, OAuthClientConfig>,
}

impl ValidatedConfig {
    pub fn parse(config: &AuthConfig) -> anyhow::Result<Self> {
        let origin = normalize_origin(&config.origin)
            .context("AuthConfig.origin must be a valid http/https origin")?;
        if config.rp_id.trim().is_empty() {
            bail!("AuthConfig.rp_id must not be empty");
        }
        let mail_url = Url::parse(config.mail_url.trim())
            .context("AuthConfig.mail_url must be a valid URL")?;
        if !matches!(mail_url.scheme(), "http" | "https") || mail_url.host_str().is_none() {
            bail!("AuthConfig.mail_url must be an http/https URL with host");
        }
        if config.mail_token.trim().is_empty() {
            bail!("AuthConfig.mail_token must not be empty");
        }
        if config.table.trim().is_empty() {
            bail!("AuthConfig.table must not be empty");
        }

        let issuer = match &config.issuer {
            Some(raw) => normalize_issuer(raw)?,
            None => origin.clone(),
        };
        let audience = match &config.audience {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    bail!("AuthConfig.audience must not be empty");
                }
                trimmed.to_owned()
            }
            None => issuer.clone(),
        };

        if !config.cookie_secret.is_empty() && config.cookie_secret.len() < 32 {
            bail!("AuthConfig.cookie_secret must be at least 32 bytes when set");
        }
        validate_cookie_name(&config.session_cookie_name, "session_cookie_name")?;
        validate_cookie_name(&config.csrf_cookie_name, "csrf_cookie_name")?;
        if config.session_cookie_name == config.csrf_cookie_name {
            bail!("session_cookie_name and csrf_cookie_name must be distinct");
        }

        for (name, val) in [
            ("access_token_ttl_secs", config.access_token_ttl_secs),
            ("id_token_ttl_secs", config.id_token_ttl_secs),
            ("refresh_token_ttl_secs", config.refresh_token_ttl_secs),
            ("auth_code_ttl_secs", config.auth_code_ttl_secs),
            ("device_code_ttl_secs", config.device_code_ttl_secs),
            (
                "device_poll_interval_secs",
                config.device_poll_interval_secs,
            ),
            ("session_ttl_secs", config.session_ttl_secs),
        ] {
            if val == 0 {
                bail!("AuthConfig.{name} must be > 0");
            }
        }

        let mut clients = HashMap::new();
        for client in &config.clients {
            if client.client_id.trim().is_empty() {
                bail!("AuthConfig.clients[].client_id must not be empty");
            }
            if client.client_id == crate::session::BFF_CLIENT_ID {
                bail!("OAuth client_id is reserved for browser sessions");
            }
            if clients.contains_key(&client.client_id) {
                bail!("duplicate OAuth client_id: {}", client.client_id);
            }
            let is_token_exchange = client.allowed_grants.contains(&GrantType::TokenExchange);
            if is_token_exchange {
                let pem = client
                    .client_auth_public_key_pem
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .with_context(|| {
                        format!(
                            "client {} allows token_exchange without clientAuthPublicKeyPem",
                            client.client_id
                        )
                    })?;
                use ed25519_dalek::pkcs8::DecodePublicKey as _;
                ed25519_dalek::VerifyingKey::from_public_key_pem(pem).with_context(|| {
                    format!(
                        "client {} has invalid Ed25519 clientAuthPublicKeyPem",
                        client.client_id
                    )
                })?;
                if client.allowed_resources.is_empty() {
                    bail!(
                        "client {} allows token_exchange without allowedResources",
                        client.client_id
                    );
                }
                for resource in &client.allowed_resources {
                    let parsed = Url::parse(resource.trim()).with_context(|| {
                        format!(
                            "client {} has invalid allowedResources URL {resource:?}",
                            client.client_id
                        )
                    })?;
                    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                        bail!(
                            "client {} allowedResources URL {resource:?} must be http/https with host",
                            client.client_id
                        );
                    }
                }
                if let Some(ttl) = client.delegated_token_ttl_secs
                    && !(30..=300).contains(&ttl)
                {
                    bail!(
                        "client {} delegatedTokenTtlSecs ({ttl}) must be in 30..=300",
                        client.client_id
                    );
                }
            }
            for scope in &client.allowed_scopes {
                let valid = if is_token_exchange {
                    !scope.is_empty() && scope.bytes().all(|b| b.is_ascii_graphic())
                } else {
                    is_public_scope(scope)
                };
                if !valid {
                    bail!(
                        "client {} declares unknown scope {scope:?}",
                        client.client_id
                    );
                }
            }
            if client
                .allowed_grants
                .contains(&GrantType::AuthorizationCode)
                && client.redirect_uris.is_empty()
            {
                bail!(
                    "client {} allows authorization_code without redirect_uris",
                    client.client_id
                );
            }
            for uri in &client.redirect_uris {
                validate_registered_redirect_uri(uri).with_context(|| {
                    format!("invalid redirect_uri for client {}", client.client_id)
                })?;
            }
            clients.insert(client.client_id.clone(), client.clone());
        }

        Ok(Self {
            secure_cookies: origin.starts_with("https://"),
            origin,
            issuer,
            audience,
            session_cookie_name: config.session_cookie_name.clone(),
            csrf_cookie_name: config.csrf_cookie_name.clone(),
            cookie_secret: config.cookie_secret.as_bytes().to_vec(),
            access_token_ttl_secs: config.access_token_ttl_secs,
            id_token_ttl_secs: config.id_token_ttl_secs,
            refresh_token_ttl_secs: config.refresh_token_ttl_secs,
            auth_code_ttl_secs: config.auth_code_ttl_secs,
            device_code_ttl_secs: config.device_code_ttl_secs,
            device_poll_interval_secs: config.device_poll_interval_secs,
            session_ttl_secs: config.session_ttl_secs,
            clients,
        })
    }
}

pub fn normalize_origin(raw: &str) -> anyhow::Result<String> {
    let url = Url::parse(raw.trim())?;
    if !matches!(url.scheme(), "http" | "https") {
        bail!("origin scheme must be http or https");
    }
    if url.host_str().is_none() {
        bail!("origin must include a host");
    }
    if !url.username().is_empty() || url.password().is_some() {
        bail!("origin must not include userinfo");
    }
    if url.query().is_some() || url.fragment().is_some() {
        bail!("origin must not include query or fragment");
    }
    if !matches!(url.path(), "" | "/") {
        bail!("origin must not include a path");
    }
    Ok(url.origin().ascii_serialization())
}

fn normalize_issuer(raw: &str) -> anyhow::Result<String> {
    let url = Url::parse(raw.trim()).context("AuthConfig.issuer must be a valid URL")?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        bail!("AuthConfig.issuer must be an http/https URL with host");
    }
    if url.query().is_some() || url.fragment().is_some() {
        bail!("AuthConfig.issuer must not include query or fragment");
    }
    Ok(raw.trim().trim_end_matches('/').to_owned())
}

fn validate_cookie_name(name: &str, field: &str) -> anyhow::Result<()> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        bail!("AuthConfig.{field} contains invalid cookie name characters");
    }
    Ok(())
}

fn validate_registered_redirect_uri(raw: &str) -> anyhow::Result<()> {
    let url = Url::parse(raw)?;
    if url.fragment().is_some() {
        bail!("redirect_uri must not contain a fragment");
    }
    match url.scheme() {
        "https" => {
            if url.host_str().is_none() {
                bail!("https redirect_uri must have a host");
            }
        }
        "http" => {
            if !is_loopback_host(url.host_str()) {
                bail!("non-loopback http redirect_uri is forbidden by OAuth 2.1");
            }
        }
        "javascript" | "data" | "file" | "vbscript" => {
            bail!("unsafe redirect_uri scheme");
        }
        _ => {}
    }
    Ok(())
}

fn is_loopback_host(host: Option<&str>) -> bool {
    matches!(host, Some("127.0.0.1" | "[::1]" | "::1" | "localhost"))
}

pub(crate) fn redirect_uri_matches(registered: &[String], requested: &str) -> bool {
    let Ok(req_url) = Url::parse(requested) else {
        return false;
    };
    if req_url.fragment().is_some() {
        return false;
    }
    for reg in registered {
        if reg == requested {
            return true;
        }
        let Ok(reg_url) = Url::parse(reg) else {
            continue;
        };
        // RFC 8252 §7.3 allows any port for loopback HTTP redirects when the
        // registered redirect URI omits an explicit port.
        if reg_url.scheme() == "http"
            && req_url.scheme() == "http"
            && matches!(reg_url.host_str(), Some("127.0.0.1" | "[::1]" | "::1"))
            && reg_url.port().is_none()
            && reg_url.host() == req_url.host()
            && reg_url.path() == req_url.path()
            && reg_url.query() == req_url.query()
            && reg_url.username() == req_url.username()
            && reg_url.password() == req_url.password()
        {
            return true;
        }
    }
    false
}

pub fn is_public_scope(scope: &str) -> bool {
    PUBLIC_SCOPES.contains(&scope)
}

pub(crate) fn resolve_requested_scopes(
    client: &OAuthClientConfig,
    raw_scope: Option<&str>,
) -> Result<Vec<String>, &'static str> {
    match raw_scope {
        None => {
            // `actor` is never granted by default when scope is omitted.
            let defaults: Vec<String> = client
                .allowed_scopes
                .iter()
                .filter(|s| s.as_str() != ACTOR_SCOPE && is_public_scope(s))
                .cloned()
                .collect();
            if defaults.is_empty() {
                return Err("client has no default scopes");
            }
            Ok(defaults)
        }
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err("scope parameter must not be empty");
            }
            let mut seen = HashSet::new();
            let mut out = Vec::new();
            for s in trimmed.split_whitespace() {
                if !is_public_scope(s) {
                    return Err("unknown scope requested");
                }
                if !client.allowed_scopes.iter().any(|allowed| allowed == s) {
                    return Err("client is not authorized for requested scope");
                }
                if seen.insert(s.to_owned()) {
                    out.push(s.to_owned());
                }
            }
            Ok(out)
        }
    }
}

pub(crate) fn default_user_scopes() -> Vec<String> {
    DEFAULT_SCOPES.iter().map(|s| (*s).to_owned()).collect()
}
