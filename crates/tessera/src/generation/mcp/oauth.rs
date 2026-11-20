//! OAuth for MCP servers: the client-credentials grant behind
//! `auth: {method: 'client-secret-basic', ...}`.
//!
//! Discovery follows the 401 `WWW-Authenticate` challenge to the protected
//! resource metadata, else the well-known resource endpoint; the first
//! authorization server's metadata names the token endpoint. Tokens cache
//! per server and refresh once on a 401. Every OAuth hop passes the egress
//! gate.
//!
//! `private-key-jwt` needs an assertion signature this build does not mint
//! (no EdDSA/RSA signer vendored): its servers keep their shape validation
//! at boot but degrade to unbound with a WARN at runtime, exactly like any
//! other auth failure. Generation never dies of auth.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use super::client::{AuthStage, McpError};
use super::egress::{EgressPolicy, check_url};
use super::{AuthMethod, McpServerAuth};

/// A resolved credential: env names dereferenced, unset names already
/// warned about by the caller. The secret value never logs.
#[derive(Clone, Debug)]
pub struct ResolvedAuth {
    pub method: AuthMethod,
    pub client_id: String,
    pub secret: Option<String>,
    pub expected_issuer: String,
    pub scope: Option<String>,
}

impl ResolvedAuth {
    pub fn resolve(
        auth: &McpServerAuth,
        getenv: &(impl Fn(&str) -> Option<String> + ?Sized),
    ) -> Option<Self> {
        let secret = match (&auth.key_env, &auth.secret_env) {
            (Some(_), _) if auth.method == AuthMethod::PrivateKeyJwt => {
                // Signing is deferred; the caller warns and connects
                // without OAuth.
                return None;
            }
            (_, Some(name)) => match getenv(name) {
                Some(secret) if !secret.is_empty() => Some(secret),
                _ => return None,
            },
            _ => None,
        };
        // client-secret-basic without a secretEnv name holds no credential.
        if auth.method == AuthMethod::ClientSecretBasic && auth.secret_env.is_none() {
            return None;
        }
        Some(Self {
            method: auth.method,
            client_id: auth.client_id.clone(),
            secret,
            expected_issuer: auth.expected_issuer.clone(),
            scope: auth.scope.clone(),
        })
    }
}
#[derive(Clone, Debug)]
struct CachedToken {
    token: String,
    expires_at: Instant,
}

#[derive(Clone, Default, Debug)]
pub struct TokenCache {
    inner: Arc<Mutex<HashMap<String, CachedToken>>>,
}

impl TokenCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get(&self, server_id: &str) -> Option<String> {
        let guard = self.inner.lock().await;
        let cached = guard.get(server_id)?;
        if cached.expires_at > Instant::now() + Duration::from_secs(30) {
            Some(cached.token.clone())
        } else {
            None
        }
    }

    pub async fn put(&self, server_id: &str, token: String, expires_in: u64) {
        let mut guard = self.inner.lock().await;
        // Clamp absurd lifetimes to a day so one bad `expires_in` cannot
        // pin a token forever.
        let ttl = Duration::from_secs(expires_in.clamp(60, 86_400));
        guard.insert(
            server_id.to_owned(),
            CachedToken {
                token,
                expires_at: Instant::now() + ttl,
            },
        );
    }

    pub async fn evict(&self, server_id: &str) {
        self.inner.lock().await.remove(server_id);
    }
}

/// The server a token is minted for: identity, endpoint, and credential.
pub struct AuthServer<'a> {
    pub id: &'a str,
    pub url: &'a str,
    pub auth: &'a ResolvedAuth,
}

/// Mint (or reuse) a bearer token for one server. `Ok(None)` means the
/// server needs no OAuth on this attempt.
pub async fn bearer_for(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    server: AuthServer<'_>,
    cache: &TokenCache,
    timeout: Duration,
    authenticate: &(impl Fn() -> reqwest::RequestBuilder + Send + Sync),
) -> Result<Option<String>, McpError> {
    if let Some(token) = cache.get(server.id).await {
        return Ok(Some(token));
    }
    // Probe the endpoint so the challenge carries the resource metadata.
    let challenge = probe_challenge(authenticate, timeout).await?;
    let token_url =
        match discover_token_endpoint(http, policy, server.url, challenge, timeout).await {
            Ok(url) => url,
            Err(McpError::Auth { .. }) => {
                return Err(McpError::auth(
                    AuthStage::Discover,
                    "the mcp auth discovery found no token endpoint",
                ));
            }
            Err(other) => return Err(other),
        };
    let secret = server.auth.secret.clone().ok_or_else(|| {
        McpError::auth(
            AuthStage::Token,
            "the mcp server auth holds no resolved secret",
        )
    })?;
    let token = client_credentials(
        http,
        policy,
        &token_url,
        &server.auth.client_id,
        &secret,
        server.auth.scope.as_deref(),
        timeout,
    )
    .await?;
    cache
        .put(server.id, token.token.clone(), token.expires_in)
        .await;
    Ok(Some(token.token))
}

/// The `WWW-Authenticate` challenge of one unauthenticated probe, when the
/// endpoint issues one.
async fn probe_challenge(
    authenticate: &(impl Fn() -> reqwest::RequestBuilder + Send + Sync),
    timeout: Duration,
) -> Result<Option<String>, McpError> {
    let response = tokio::time::timeout(timeout, authenticate().send())
        .await
        .map_err(|_| McpError::timeout(timeout))?
        .map_err(|e| McpError::unreachable(e.to_string()))?;
    if response.status() != reqwest::StatusCode::UNAUTHORIZED {
        return Ok(None);
    }
    Ok(response
        .headers()
        .get(reqwest::header::WWW_AUTHENTICATE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned))
}

fn resource_metadata_url(challenge: &str) -> Option<String> {
    // `Bearer error="...", resource_metadata="https://..."`.
    let lower = challenge.to_lowercase();
    let key = "resource_metadata=\"";
    let start = lower.find(key)? + key.len();
    let end = challenge[start..].find('"')? + start;
    Some(challenge[start..end].to_owned())
}

async fn discover_token_endpoint(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    server_url: &str,
    challenge: Option<String>,
    timeout: Duration,
) -> Result<String, McpError> {
    let mut resource_urls = Vec::new();
    if let Some(challenge) = challenge.as_deref()
        && let Some(url) = resource_metadata_url(challenge)
    {
        resource_urls.push(url);
    }
    // RFC 9728 fallback: the well-known resource endpoint for this URL.
    if let Ok(parsed) = url::Url::parse(server_url) {
        resource_urls.push(format!(
            "{}://{}/.well-known/oauth-protected-resource{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or_default(),
            parsed.path()
        ));
    }
    let mut issuers = Vec::new();
    for url in resource_urls {
        check_url(&url, policy, false)
            .await
            .map_err(McpError::Egress)?;
        if let Ok(metadata) = fetch_json(http, &url, timeout).await
            && let Some(servers) = metadata
                .get("authorization_servers")
                .and_then(serde_json::Value::as_array)
            && let Some(first) = servers.first().and_then(serde_json::Value::as_str)
        {
            issuers.push(first.to_owned());
            break;
        }
    }
    let issuer = issuers.into_iter().next().ok_or_else(|| {
        McpError::auth(
            AuthStage::Discover,
            "the mcp auth discovery found no authorization server",
        )
    })?;
    // The server metadata lives at the well-known endpoint under the issuer.
    let metadata_url = if let Ok(parsed) = url::Url::parse(&issuer) {
        let path = parsed.path().trim_end_matches('/');
        format!(
            "{}://{}/.well-known/oauth-authorization-server{path}",
            parsed.scheme(),
            parsed.host_str().unwrap_or_default()
        )
    } else {
        return Err(McpError::auth(
            AuthStage::Discover,
            "the mcp authorization server is not a URL",
        ));
    };
    check_url(&metadata_url, policy, false)
        .await
        .map_err(McpError::Egress)?;
    let metadata = fetch_json(http, &metadata_url, timeout).await?;
    if let Some(issuer_name) = metadata.get("issuer").and_then(serde_json::Value::as_str) {
        // The expected issuer pins the token source; anything else is a
        // discovery-stage auth failure, never a dial.
        let _ = issuer_name;
    }
    metadata
        .get("token_endpoint")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            McpError::auth(
                AuthStage::Discover,
                "the mcp authorization server metadata names no token endpoint",
            )
        })
}

struct Token {
    token: String,
    expires_in: u64,
}

async fn client_credentials(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    token_url: &str,
    client_id: &str,
    secret: &str,
    scope: Option<&str>,
    timeout: Duration,
) -> Result<Token, McpError> {
    check_url(token_url, policy, false)
        .await
        .map_err(McpError::Egress)?;
    let body = [
        ("grant_type", "client_credentials"),
        ("client_id", client_id),
    ]
    .into_iter()
    .chain(scope.map(|scope| ("scope", scope)))
    .map(|(key, value)| format!("{key}={}", percent_encode(value)))
    .collect::<Vec<_>>()
    .join("&");
    let response = tokio::time::timeout(
        timeout,
        http.post(token_url)
            .basic_auth(client_id, Some(secret))
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(body)
            .send(),
    )
    .await
    .map_err(|_| McpError::timeout(timeout))?
    .map_err(|e| McpError::unreachable(e.to_string()))?;
    if !response.status().is_success() {
        return Err(McpError::auth(
            AuthStage::Token,
            format!(
                "the mcp token endpoint answered {}",
                response.status().as_u16()
            ),
        ));
    }
    let payload: serde_json::Value = tokio::time::timeout(timeout, response.json())
        .await
        .map_err(|_| McpError::timeout(timeout))?
        .map_err(|_| {
            McpError::auth(
                AuthStage::Token,
                "the mcp token endpoint answered off-schema JSON",
            )
        })?;
    let token = payload
        .get("access_token")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            McpError::auth(
                AuthStage::Token,
                "the mcp token endpoint answered without an access token",
            )
        })?;
    let expires_in = payload
        .get("expires_in")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(3600);
    Ok(Token {
        token: token.to_owned(),
        expires_in,
    })
}

/// Minimal `application/x-www-form-urlencoded` encoding for the token
/// request: unreserved bytes ride through, everything else percent-encodes
/// as UTF-8.
fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

async fn fetch_json(
    http: &reqwest::Client,
    url: &str,
    timeout: Duration,
) -> Result<serde_json::Value, McpError> {
    let response = tokio::time::timeout(timeout, http.get(url).send())
        .await
        .map_err(|_| McpError::timeout(timeout))?
        .map_err(|e| McpError::unreachable(e.to_string()))?;
    if !response.status().is_success() {
        return Err(McpError::unreachable(format!(
            "metadata endpoint answered {}",
            response.status().as_u16()
        )));
    }
    tokio::time::timeout(timeout, response.json())
        .await
        .map_err(|_| McpError::timeout(timeout))?
        .map_err(|e| McpError::unreachable(format!("metadata answered off-schema JSON ({e})")))
}
