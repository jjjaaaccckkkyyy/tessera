//! OAuth for MCP servers: the client-credentials grant behind
//! `auth: {method: 'client-secret-basic', ...}`, or a signed client
//! assertion behind `auth: {method: 'private-key-jwt', keyEnv: ...}`.
//!
//! Discovery follows the 401 `WWW-Authenticate` challenge to the protected
//! resource metadata, else the well-known resource endpoint; the first
//! authorization server's metadata names the token endpoint. Tokens cache
//! per server and refresh once on a 401. Every OAuth hop passes the egress
//! gate. Generation never dies of auth: unparseable keys degrade to unbound
//! with a WARN, exactly like any other auth failure.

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
    /// The parsed assertion key for `private-key-jwt`: Ed25519 (EdDSA) or
    /// RSA (RS256) from the `keyEnv` PKCS#8 (or RSA PKCS#1) PEM.
    pub assertion_key: Option<AssertionKey>,
    pub expected_issuer: String,
    pub scope: Option<String>,
    pub delegate_subject: bool,
}

/// A parsed `private-key-jwt` key with the JWT `alg` it mints.
#[derive(Clone, Debug)]
pub struct AssertionKey {
    algorithm: super::KeyAlgorithm,
    key: PrivateKey,
}

impl AssertionKey {
    pub(crate) fn algorithm(&self) -> super::KeyAlgorithm {
        self.algorithm
    }
}

#[derive(Clone, Debug)]
enum PrivateKey {
    Ed25519(ed25519_dalek::SigningKey),
    Rsa(rsa::RsaPrivateKey),
}

impl ResolvedAuth {
    pub fn resolve(
        auth: &McpServerAuth,
        getenv: &(impl Fn(&str) -> Option<String> + ?Sized),
    ) -> Option<Self> {
        let mut assertion_key = None;
        if auth.method == AuthMethod::PrivateKeyJwt {
            let name = auth.key_env.as_ref()?;
            let pem = match getenv(name) {
                Some(pem) if !pem.is_empty() => pem,
                _ => return None,
            };
            assertion_key = Some(
                parse_assertion_key(&pem)
                    .map_err(|detail| {
                        log::warn!(
                            warning = "mcp-keyenv-unsupported",
                            client_id = auth.client_id.as_str();
                            "{detail} — connecting without OAuth (the value never logs)"
                        );
                    })
                    .ok()?,
            );
        }
        let secret = match &auth.secret_env {
            Some(name) => match getenv(name) {
                Some(secret) if !secret.is_empty() => Some(secret),
                _ => return None,
            },
            None => None,
        };
        // client-secret-basic without a secretEnv name holds no credential.
        if auth.method == AuthMethod::ClientSecretBasic && auth.secret_env.is_none() {
            return None;
        }
        Some(Self {
            method: auth.method,
            client_id: auth.client_id.clone(),
            secret,
            assertion_key,
            expected_issuer: auth.expected_issuer.clone(),
            scope: auth.scope.clone(),
            delegate_subject: auth.delegate_subject,
        })
    }
}
#[derive(Clone, Debug)]
struct CachedToken {
    token: String,
    expires_at: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TokenCacheKey {
    pub server_id: String,
    pub subject: Option<String>,
    pub agent_id: Option<String>,
}

#[derive(Clone, Default, Debug)]
pub struct TokenCache {
    inner: Arc<Mutex<HashMap<TokenCacheKey, CachedToken>>>,
}

impl TokenCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get(&self, key: &TokenCacheKey) -> Option<String> {
        let guard = self.inner.lock().await;
        let cached = guard.get(key)?;
        if cached.expires_at > Instant::now() + Duration::from_secs(30) {
            Some(cached.token.clone())
        } else {
            None
        }
    }

    pub async fn put(&self, key: TokenCacheKey, token: String, expires_in: u64) {
        let mut guard = self.inner.lock().await;
        // Clamp absurd lifetimes to a day so one bad `expires_in` cannot
        // pin a token forever.
        let ttl = Duration::from_secs(expires_in.clamp(60, 86_400));
        guard.insert(
            key,
            CachedToken {
                token,
                expires_at: Instant::now() + ttl,
            },
        );
    }

    pub async fn evict(&self, key: &TokenCacheKey) {
        self.inner.lock().await.remove(key);
    }
}

/// The server a token is minted for: identity, endpoint, and credential.
pub struct AuthServer<'a> {
    pub id: &'a str,
    pub url: &'a str,
    pub auth: &'a ResolvedAuth,
    pub subject: Option<&'a str>,
    pub agent_id: Option<&'a str>,
    pub actor_server: bool,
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
    let cache_key = if server.auth.delegate_subject {
        let subject = server
            .subject
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                McpError::auth(AuthStage::Token, "delegated mcp server requires a subject")
            })?;
        let agent_id = server
            .agent_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                McpError::auth(
                    AuthStage::Token,
                    "delegated mcp server requires an agent_id",
                )
            })?;
        TokenCacheKey {
            server_id: server.id.to_owned(),
            subject: Some(subject.to_owned()),
            agent_id: Some(agent_id.to_owned()),
        }
    } else {
        TokenCacheKey {
            server_id: server.id.to_owned(),
            subject: None,
            agent_id: None,
        }
    };
    if let Some(token) = cache.get(&cache_key).await {
        return Ok(Some(token));
    }
    // Probe the endpoint so the challenge carries the resource metadata.
    let challenge = probe_challenge(authenticate, timeout).await?;
    let token_url = match discover_token_endpoint(
        http,
        policy,
        server.url,
        &server.auth.expected_issuer,
        server.actor_server,
        challenge,
        timeout,
    )
    .await
    {
        Ok(url) => url,
        Err(McpError::Auth { stage, message }) => {
            return Err(McpError::auth(stage, message));
        }
        Err(other) => return Err(other),
    };
    let token = match server.auth.method {
        AuthMethod::PrivateKeyJwt => {
            let key = server.auth.assertion_key.as_ref().ok_or_else(|| {
                McpError::auth(
                    AuthStage::Token,
                    "the mcp server auth holds no resolved assertion key",
                )
            })?;
            let assertion = mint_assertion(key, &server.auth.client_id, &token_url)?;
            if server.auth.delegate_subject {
                let subject = cache_key.subject.as_deref().ok_or_else(|| {
                    McpError::auth(AuthStage::Token, "delegated mcp server requires a subject")
                })?;
                let agent_id = cache_key.agent_id.as_deref().ok_or_else(|| {
                    McpError::auth(
                        AuthStage::Token,
                        "delegated mcp server requires an agent_id",
                    )
                })?;
                token_exchange_credentials(
                    http,
                    policy,
                    server.actor_server,
                    &token_url,
                    &server.auth.client_id,
                    &assertion,
                    server.url,
                    subject,
                    agent_id,
                    server.auth.scope.as_deref(),
                    timeout,
                )
                .await?
            } else {
                assertion_credentials(
                    http,
                    policy,
                    server.actor_server,
                    &token_url,
                    &server.auth.client_id,
                    &assertion,
                    server.auth.scope.as_deref(),
                    timeout,
                )
                .await?
            }
        }
        AuthMethod::ClientSecretBasic => {
            let secret = server.auth.secret.clone().ok_or_else(|| {
                McpError::auth(
                    AuthStage::Token,
                    "the mcp server auth holds no resolved secret",
                )
            })?;
            client_credentials(
                http,
                policy,
                server.actor_server,
                &token_url,
                &server.auth.client_id,
                &secret,
                server.auth.scope.as_deref(),
                timeout,
            )
            .await?
        }
    };
    cache
        .put(cache_key, token.token.clone(), token.expires_in)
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
    expected_issuer: &str,
    actor_server: bool,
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
        let origin = parsed.origin().ascii_serialization();
        resource_urls.push(format!(
            "{origin}/.well-known/oauth-protected-resource{}",
            parsed.path()
        ));
        resource_urls.push(format!("{origin}/.well-known/oauth-protected-resource"));
    }
    let mut issuers = Vec::new();
    for url in resource_urls {
        check_url(&url, policy, actor_server)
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
        let origin = parsed.origin().ascii_serialization();
        let path = parsed.path().trim_end_matches('/');
        format!("{origin}/.well-known/oauth-authorization-server{path}")
    } else {
        return Err(McpError::auth(
            AuthStage::Discover,
            "the mcp authorization server is not a URL",
        ));
    };
    check_url(&metadata_url, policy, actor_server)
        .await
        .map_err(McpError::Egress)?;
    let metadata = fetch_json(http, &metadata_url, timeout).await?;
    let expected = expected_issuer.trim_end_matches('/');
    let actual = metadata
        .get("issuer")
        .and_then(serde_json::Value::as_str)
        .map(|s| s.trim_end_matches('/'));
    if actual != Some(expected) {
        return Err(McpError::auth(
            AuthStage::Discover,
            format!(
                "the mcp authorization server issuer '{}' did not match expected issuer '{expected}'",
                actual.unwrap_or("(missing)")
            ),
        ));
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

#[allow(clippy::too_many_arguments)]
async fn client_credentials(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    actor_server: bool,
    token_url: &str,
    client_id: &str,
    secret: &str,
    scope: Option<&str>,
    timeout: Duration,
) -> Result<Token, McpError> {
    check_url(token_url, policy, actor_server)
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
    parse_token_payload(payload_response(response, timeout).await?)
        .map_err(|message| McpError::auth(AuthStage::Token, message))
}

/// Exchange a signed client assertion for a token (RFC 7523): the same
/// client-credentials grant, authenticated by `client_assertion` instead of
/// a secret.
#[allow(clippy::too_many_arguments)]
async fn assertion_credentials(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    actor_server: bool,
    token_url: &str,
    client_id: &str,
    assertion: &str,
    scope: Option<&str>,
    timeout: Duration,
) -> Result<Token, McpError> {
    check_url(token_url, policy, actor_server)
        .await
        .map_err(McpError::Egress)?;
    let body = [
        ("grant_type", "client_credentials"),
        ("client_id", client_id),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", assertion),
    ]
    .into_iter()
    .chain(scope.map(|scope| ("scope", scope)))
    .map(|(key, value)| format!("{key}={}", percent_encode(value)))
    .collect::<Vec<_>>()
    .join("&");
    let response = tokio::time::timeout(
        timeout,
        http.post(token_url)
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
    parse_token_payload(payload_response(response, timeout).await?)
        .map_err(|message| McpError::auth(AuthStage::Token, message))
}

/// Exchange a signed client assertion for a user-bound, resource-scoped
/// delegated token (RFC 8693 + RFC 8707).
#[allow(clippy::too_many_arguments)]
async fn token_exchange_credentials(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    actor_server: bool,
    token_url: &str,
    client_id: &str,
    assertion: &str,
    resource: &str,
    subject: &str,
    agent_id: &str,
    scope: Option<&str>,
    timeout: Duration,
) -> Result<Token, McpError> {
    check_url(token_url, policy, actor_server)
        .await
        .map_err(McpError::Egress)?;
    let body = [
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", client_id),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", assertion),
        ("resource", resource),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", subject),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", agent_id),
    ]
    .into_iter()
    .chain(scope.map(|scope| ("scope", scope)))
    .map(|(key, value)| format!("{key}={}", percent_encode(value)))
    .collect::<Vec<_>>()
    .join("&");
    let response = tokio::time::timeout(
        timeout,
        http.post(token_url)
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
    parse_token_payload(payload_response(response, timeout).await?)
        .map_err(|message| McpError::auth(AuthStage::Token, message))
}

/// Read the token endpoint's JSON body under the timeout.
async fn payload_response(
    response: reqwest::Response,
    timeout: Duration,
) -> Result<serde_json::Value, McpError> {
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
    Ok(payload)
}

fn parse_token_payload(payload: serde_json::Value) -> Result<Token, String> {
    let token = payload
        .get("access_token")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "the mcp token endpoint answered without an access token".to_owned())?;
    let expires_in = payload
        .get("expires_in")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(3600);
    Ok(Token {
        token: token.to_owned(),
        expires_in,
    })
}

/// Parse a `private-key-jwt` PEM: PKCS#8 Ed25519 (EdDSA) or PKCS#8 /
/// PKCS#1 RSA (RS256), the two shapes the reference accepts. Anything else
/// (P-256, secp256k1, encrypted) is refused with the key type named.
pub(crate) fn parse_assertion_key(pem: &str) -> Result<AssertionKey, String> {
    use pkcs8::DecodePrivateKey as _;
    use rsa::pkcs1::DecodeRsaPrivateKey as _;
    let trimmed = pem.trim();
    if let Ok(key) = ed25519_dalek::SigningKey::from_pkcs8_pem(trimmed) {
        return Ok(AssertionKey {
            algorithm: super::KeyAlgorithm::Ed25519,
            key: PrivateKey::Ed25519(key),
        });
    }
    if let Ok(key) = rsa::RsaPrivateKey::from_pkcs8_pem(trimmed)
        .or_else(|_| rsa::RsaPrivateKey::from_pkcs1_pem(trimmed))
    {
        return Ok(AssertionKey {
            algorithm: super::KeyAlgorithm::Rsa,
            key: PrivateKey::Rsa(key),
        });
    }
    Err(format!(
        "unsupported key type (want PKCS#8 Ed25519 or RSA, got {})",
        pem_line_name(trimmed)
    ))
}

fn pem_line_name(pem: &str) -> &str {
    pem.lines().next().unwrap_or("(empty)").trim()
}

/// Mint an RFC 7523 client assertion: `iss`/`sub` name the client, `aud`
/// the token endpoint, five minutes to live. The signature input is ASCII,
/// so bytes never mangle it.
fn mint_assertion(key: &AssertionKey, client_id: &str, audience: &str) -> Result<String, McpError> {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let header = URL_SAFE_NO_PAD
        .encode(serde_json::json!({"alg": key.algorithm.as_str(), "typ": "JWT"}).to_string());
    let claims = URL_SAFE_NO_PAD.encode(
        serde_json::json!({
            "iss": client_id,
            "sub": client_id,
            "aud": audience,
            "jti": uuid::Uuid::new_v4().to_string(),
            "iat": now,
            "exp": now + 300,
            "nbf": now,
        })
        .to_string(),
    );
    let input = format!("{header}.{claims}");
    let signature = match &key.key {
        PrivateKey::Ed25519(signing) => {
            use ed25519_dalek::Signer as _;
            signing.sign(input.as_bytes()).to_bytes().to_vec()
        }
        PrivateKey::Rsa(private) => {
            use rsa::pkcs1v15::SigningKey;
            use rsa::sha2::{Digest as _, Sha256};
            use rsa::signature::Signer as _;
            let digest = Sha256::digest(input.as_bytes());
            use rsa::signature::SignatureEncoding as _;
            SigningKey::<Sha256>::new(private.clone())
                .try_sign(&digest)
                .map(|signature| signature.to_vec())
                .map_err(|error| {
                    McpError::auth(
                        AuthStage::Token,
                        format!("minting the client assertion failed ({error})"),
                    )
                })?
        }
    };
    Ok(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature)))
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) const ED25519_PKCS8: &str = concat!(
        "-----BEGIN PRIVATE KEY-----
",
        "MC4CAQAwBQYDK2VwBCIEIGqGbjGw/L4ClpYteMGNcLO7Y3yxw5doIbD3IxWrNvtO
",
        "-----END PRIVATE KEY-----
",
    );

    pub(crate) const RSA_PKCS8: &str = concat!(
        "-----BEGIN PRIVATE KEY-----
",
        "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQC47WbRLzyOvXTT
",
        "ZjTIsgfZFboxO22IKsaANeEbdEuQBHXrjeYRorXp3Yl2zuEtM+tACAGgTTpXFRBC
",
        "bd4+p9KN7/IFFckBRIFS98gpEqPezKwFH/2j5IUrjBdO74x4vzgPoG8poGOrUudL
",
        "BNUPqZ+dTgEWtwdQzHYjSg88aVWgnX+0gagnqrdAvtvoaHWM92c9INgnQeo4/wIb
",
        "PEwucA6sifZ2FubeNwchn1UL3UOyR1EdGDdm+r08QKp83wp2NOseHbye1BDBt++W
",
        "6zAraKWp4LhSDovJyhHAq37TCs5ZRk4GI3V/cRc3CTTA1QHGZlo6J+9luW8qnwHZ
",
        "GxKcUudfAgMBAAECggEAVO6316BFxFsQMl1RJdHaV+IqOx1Lr4vR0iWsxxKw96qM
",
        "zAxGW9gqi4fzcA0RD1U2mRh0Qr7lagRjDNdwCL/ELOtEcQBx6nKfoM7rb62/dH71
",
        "DH+GWwUEAp2bQOY1UmmkYkzxcSFYVWHEl8hW4JQrmjAuwNN7+SiGo6uKdtj7+kFC
",
        "6/2DThKVSGRAS2csJ3nL5+9FzTyWi+gqhGeR7bxOoNBQ75FNNNMITWNEcDoO4xn2
",
        "mkkqg6cnFOBSkYuvlNq4bFZo09KgTpbTd6zZKEO+yMgqN9f8OV+wKP+p3aEfPckx
",
        "xuFImSbp7c1wPQMPbdDqTHuvgr9vlvSbtr7dah/8FQKBgQDxU0zs4Sh5ILvwWRJ7
",
        "oAyR6tEiNexI9NCzFRAARbFq8mU0qrQFiy+g/OuL1IjtktH4KXvnetYQlidtJslx
",
        "66voXtC5k9ipGI83O2qq1TWOdr+4SDLKIgfpmL/3nhMUREhfyq0vgh26TO55nQdO
",
        "QFHpi07N3pfaYtHvruGrq6WnnQKBgQDELCfj+u/7NPnrjwALVHaf4KsrJtmEOcKj
",
        "gljcTE29S/f6yuUq+Bk8x4UBSlwUUT+oOcrnrCLzO4wVswJaGJ+dcB+w4I38Qq8W
",
        "fxOHcwQJHXD3IARMwOm/eBHPlUEaCIllqAZwkAArXJ1CQcb8qiSU+JIazzMmX0NM
",
        "m/D6x9LAKwKBgFLI8rCoJMw4sIAo7jA+nVFJLmj/+oikgxuL9CtDvTMk6BcDIDJu
",
        "pu4hFWSoijiFj0YEZR7pgpm6CNhm3+AWqqhSLmQbFc4cQLT/yv3DmlW+4tIC4nl4
",
        "5yH5ZpE5Ru5C5lkGHBcaGbyZO424kpMDeZYWVfhFje46zC3e3keX4IH5AoGBAI4H
",
        "jiYQc5mEBIIYuaZ6U5xzVFpcuVVzYElzwRRWpl4sV3EbXwpaMCOCLPj/NmV7YcRR
",
        "e2d6iJ9j+ItpXIWQmFerazZrjkEaopt+C8ygaEaVK0mww4wyi8oVi4eof0by8U9J
",
        "dMggag768dybtQ8PvIai5V1FsLnSdO5NZQ6ciCibAoGBAJEyEhAFrLwozsaiKX8+
",
        "TCYSXOQ3RYJZlXjHtu2hXaRGouY9h1otaW/tSGPcqoQp3TcD4ZBmqMOtW1MIazHU
",
        "0zu/si+w/l11Vm0iDgFs+yrpwb4B+sTEzNZPcciuvdfOwD0VHBHip5m3F/h+il/N
",
        "+vDkap9MfTItgPMfM62EJ1xV
",
        "-----END PRIVATE KEY-----
",
    );

    pub(crate) const RSA_PKCS1: &str = concat!(
        "-----BEGIN RSA PRIVATE KEY-----
",
        "MIIEpAIBAAKCAQEAuO1m0S88jr1002Y0yLIH2RW6MTttiCrGgDXhG3RLkAR1643m
",
        "EaK16d2Jds7hLTPrQAgBoE06VxUQQm3ePqfSje/yBRXJAUSBUvfIKRKj3sysBR/9
",
        "o+SFK4wXTu+MeL84D6BvKaBjq1LnSwTVD6mfnU4BFrcHUMx2I0oPPGlVoJ1/tIGo
",
        "J6q3QL7b6Gh1jPdnPSDYJ0HqOP8CGzxMLnAOrIn2dhbm3jcHIZ9VC91DskdRHRg3
",
        "Zvq9PECqfN8KdjTrHh28ntQQwbfvluswK2ilqeC4Ug6LycoRwKt+0wrOWUZOBiN1
",
        "f3EXNwk0wNUBxmZaOifvZblvKp8B2RsSnFLnXwIDAQABAoIBAFTut9egRcRbEDJd
",
        "USXR2lfiKjsdS6+L0dIlrMcSsPeqjMwMRlvYKouH83ANEQ9VNpkYdEK+5WoEYwzX
",
        "cAi/xCzrRHEAcepyn6DO62+tv3R+9Qx/hlsFBAKdm0DmNVJppGJM8XEhWFVhxJfI
",
        "VuCUK5owLsDTe/kohqOrinbY+/pBQuv9g04SlUhkQEtnLCd5y+fvRc08lovoKoRn
",
        "ke28TqDQUO+RTTTTCE1jRHA6DuMZ9ppJKoOnJxTgUpGLr5TauGxWaNPSoE6W03es
",
        "2ShDvsjIKjfX/DlfsCj/qd2hHz3JMcbhSJkm6e3NcD0DD23Q6kx7r4K/b5b0m7a+
",
        "3Wof/BUCgYEA8VNM7OEoeSC78FkSe6AMkerRIjXsSPTQsxUQAEWxavJlNKq0BYsv
",
        "oPzri9SI7ZLR+Cl753rWEJYnbSbJceur6F7QuZPYqRiPNztqqtU1jna/uEgyyiIH
",
        "6Zi/954TFERIX8qtL4IdukzueZ0HTkBR6YtOzd6X2mLR767hq6ulp50CgYEAxCwn
",
        "4/rv+zT5648AC1R2n+CrKybZhDnCo4JY3ExNvUv3+srlKvgZPMeFAUpcFFE/qDnK
",
        "56wi8zuMFbMCWhifnXAfsOCN/EKvFn8Th3MECR1w9yAETMDpv3gRz5VBGgiJZagG
",
        "cJAAK1ydQkHG/KoklPiSGs8zJl9DTJvw+sfSwCsCgYBSyPKwqCTMOLCAKO4wPp1R
",
        "SS5o//qIpIMbi/QrQ70zJOgXAyAybqbuIRVkqIo4hY9GBGUe6YKZugjYZt/gFqqo
",
        "Ui5kGxXOHEC0/8r9w5pVvuLSAuJ5eOch+WaROUbuQuZZBhwXGhm8mTuNuJKTA3mW
",
        "FlX4RY3uOswt3t5Hl+CB+QKBgQCOB44mEHOZhASCGLmmelOcc1RaXLlVc2BJc8EU
",
        "VqZeLFdxG18KWjAjgiz4/zZle2HEUXtneoifY/iLaVyFkJhXq2s2a45BGqKbfgvM
",
        "oGhGlStJsMOMMovKFYuHqH9G8vFPSXTIIGoO+vHcm7UPD7yGouVdRbC50nTuTWUO
",
        "nIgomwKBgQCRMhIQBay8KM7Goil/PkwmElzkN0WCWZV4x7btoV2kRqLmPYdaLWlv
",
        "7Uhj3KqEKd03A+GQZqjDrVtTCGsx1NM7v7IvsP5ddVZtIg4BbPsq6cG+AfrExMzW
",
        "T3HIrr3XzsA9FRwR4qeZtxf4fopfzfrw5GqfTH0yLYDzHzOthCdcVQ==
",
        "-----END RSA PRIVATE KEY-----
",
    );

    fn getenv(pem: &str) -> impl Fn(&str) -> Option<String> + '_ {
        move |_| Some(pem.to_owned())
    }

    #[test]
    fn ed25519_parses_as_eddsa() {
        let auth = McpServerAuth {
            method: AuthMethod::PrivateKeyJwt,
            client_id: "client-1".into(),
            key_env: Some("KEY".into()),
            secret_env: None,
            expected_issuer: "https://issuer.example".into(),
            scope: Some("mcp".into()),
            delegate_subject: false,
        };
        let resolved = ResolvedAuth::resolve(&auth, &getenv(ED25519_PKCS8)).expect("resolves");
        let key = resolved.assertion_key.expect("holds the key");
        assert_eq!(key.algorithm, super::super::KeyAlgorithm::Ed25519);
    }

    #[test]
    fn rsa_parses_as_rs256_in_both_pem_shapes() {
        for pem in [RSA_PKCS8, RSA_PKCS1] {
            let key = parse_assertion_key(pem).expect("rsa parses");
            assert_eq!(key.algorithm, super::super::KeyAlgorithm::Rsa);
        }
    }

    #[test]
    fn garbage_pem_names_its_shape() {
        let error = parse_assertion_key(
            "-----BEGIN EC PRIVATE KEY-----\nfake\n-----END EC PRIVATE KEY-----",
        )
        .expect_err("P-256 refuses");
        assert!(error.contains("EC PRIVATE KEY"), "{error}");
    }

    #[test]
    fn eddsa_assertion_verifies_and_carries_rfc7523_claims() {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
        use ed25519_dalek::Verifier as _;
        let auth = McpServerAuth {
            method: AuthMethod::PrivateKeyJwt,
            client_id: "client-1".into(),
            key_env: Some("KEY".into()),
            secret_env: None,
            expected_issuer: "https://issuer.example".into(),
            scope: None,
            delegate_subject: false,
        };
        let resolved = ResolvedAuth::resolve(&auth, &getenv(ED25519_PKCS8)).expect("resolves");
        let key = resolved.assertion_key.expect("holds the key");
        let audience = "https://auth.example/token";
        let assertion = mint_assertion(&key, "client-1", audience).expect("mints");
        let mut parts = assertion.split('.');
        let (header, claims, signature) = (
            parts.next().unwrap(),
            parts.next().unwrap(),
            parts.next().unwrap(),
        );
        assert!(parts.next().is_none());
        let header: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).unwrap()).unwrap();
        assert_eq!(header, serde_json::json!({"alg": "EdDSA", "typ": "JWT"}));
        let verifying = ed25519_dalek::VerifyingKey::from(&match &key.key {
            PrivateKey::Ed25519(signing) => signing.clone(),
            PrivateKey::Rsa(_) => unreachable!(),
        });
        let input = &assertion[..assertion.rfind('.').unwrap()];
        verifying
            .verify(
                input.as_bytes(),
                &ed25519_dalek::Signature::from_slice(&URL_SAFE_NO_PAD.decode(signature).unwrap())
                    .unwrap(),
            )
            .expect("the assertion verifies");
        let claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(claims).unwrap()).unwrap();
        assert_eq!(claims["iss"], "client-1");
        assert_eq!(claims["sub"], "client-1");
        assert_eq!(claims["aud"], audience);
        assert!(!claims["jti"].as_str().unwrap().is_empty());
        assert_eq!(
            claims["exp"].as_i64().unwrap() - claims["iat"].as_i64().unwrap(),
            300
        );
    }

    #[test]
    fn rs256_assertion_verifies() {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
        use rsa::sha2::{Digest as _, Sha256};
        let key = parse_assertion_key(RSA_PKCS8).expect("rsa parses");
        let assertion =
            mint_assertion(&key, "client-9", "https://auth.example/token").expect("mints");
        let mut parts = assertion.split('.');
        let (header, _claims, signature) = (
            parts.next().unwrap(),
            parts.next().unwrap(),
            parts.next().unwrap(),
        );
        let header: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).unwrap()).unwrap();
        assert_eq!(header, serde_json::json!({"alg": "RS256", "typ": "JWT"}));
        let input = &assertion[..assertion.rfind('.').unwrap()];
        let digest = Sha256::digest(input.as_bytes());
        let verifying = match &key.key {
            PrivateKey::Rsa(private) => {
                rsa::pkcs1v15::VerifyingKey::<Sha256>::new(private.to_public_key())
            }
            PrivateKey::Ed25519(_) => unreachable!(),
        };
        use rsa::signature::Verifier as _;
        verifying
            .verify(
                &digest,
                &rsa::pkcs1v15::Signature::try_from(
                    URL_SAFE_NO_PAD.decode(signature).unwrap().as_slice(),
                )
                .unwrap(),
            )
            .expect("the assertion verifies");
    }

    #[tokio::test]
    async fn token_cache_isolates_subjects_and_agents_per_server() {
        let cache = TokenCache::new();
        let alice_alpha = TokenCacheKey {
            server_id: "internal".into(),
            subject: Some("user-alice".into()),
            agent_id: Some("bot-alpha".into()),
        };
        let alice_beta = TokenCacheKey {
            server_id: "internal".into(),
            subject: Some("user-alice".into()),
            agent_id: Some("bot-beta".into()),
        };
        let alice_none = TokenCacheKey {
            server_id: "internal".into(),
            subject: Some("user-alice".into()),
            agent_id: None,
        };
        let bob = TokenCacheKey {
            server_id: "internal".into(),
            subject: Some("user-bob".into()),
            agent_id: None,
        };
        let machine = TokenCacheKey {
            server_id: "internal".into(),
            subject: None,
            agent_id: None,
        };
        cache
            .put(alice_alpha.clone(), "tok-alice-alpha".into(), 120)
            .await;
        cache
            .put(alice_beta.clone(), "tok-alice-beta".into(), 120)
            .await;
        cache
            .put(alice_none.clone(), "tok-alice-none".into(), 120)
            .await;
        cache.put(bob.clone(), "tok-bob".into(), 120).await;
        assert_eq!(
            cache.get(&alice_alpha).await.as_deref(),
            Some("tok-alice-alpha")
        );
        assert_eq!(
            cache.get(&alice_beta).await.as_deref(),
            Some("tok-alice-beta")
        );
        assert_eq!(
            cache.get(&alice_none).await.as_deref(),
            Some("tok-alice-none")
        );
        assert_eq!(cache.get(&bob).await.as_deref(), Some("tok-bob"));
        assert_eq!(cache.get(&machine).await, None);
        cache.evict(&alice_alpha).await;
        assert_eq!(cache.get(&alice_alpha).await, None);
        assert_eq!(
            cache.get(&alice_beta).await.as_deref(),
            Some("tok-alice-beta")
        );
        assert_eq!(
            cache.get(&alice_none).await.as_deref(),
            Some("tok-alice-none")
        );
        assert_eq!(cache.get(&bob).await.as_deref(), Some("tok-bob"));
    }
}
