//! Stateless Ed25519 JWT verification for resource servers (such as
//! `tessera-mcp-server`) that hold zero private signing keys and no DynamoDB
//! auth store.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use axum::Router;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::pkcs8::DecodePublicKey;
use ed25519_dalek::{Signature, VerifyingKey};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::Principal;
use crate::keys::now_epoch_secs;

const DEFAULT_JWKS_CACHE_TTL: Duration = Duration::from_secs(300);
const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Deserialize)]
struct JwtHeader {
    alg: String,
    #[serde(default)]
    typ: Option<String>,
    kid: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum AudClaim {
    One(String),
    Many(Vec<String>),
}

impl AudClaim {
    fn matches_any(&self, allowed: &[String]) -> bool {
        match self {
            Self::One(s) => allowed.iter().any(|a| a == s),
            Self::Many(list) => list.iter().any(|s| allowed.iter().any(|a| a == s)),
        }
    }
}

#[derive(Debug, Deserialize)]
struct JwtClaims {
    iss: String,
    aud: AudClaim,
    sub: String,
    client_id: String,
    exp: u64,
    #[serde(default)]
    nbf: Option<u64>,
    #[serde(default)]
    scope: Option<String>,
}

struct CachedKeys {
    keys: HashMap<String, VerifyingKey>,
    fetched_at: Option<Instant>,
}

struct RemoteJwks {
    url: String,
    http: reqwest::Client,
    refresh_lock: Mutex<()>,
}

/// Stateless Ed25519 Bearer JWT verifier backed by static public keys or a
/// remote `/.well-known/jwks.json` endpoint.
#[derive(Clone)]
pub struct JwtVerifier {
    issuer: String,
    audiences: Vec<String>,
    cache: Arc<RwLock<CachedKeys>>,
    remote: Option<Arc<RemoteJwks>>,
}

impl JwtVerifier {
    /// Creates a verifier from static `(kid, public_key_pem)` pairs.
    pub fn from_public_keys(
        issuer: impl Into<String>,
        audiences: Vec<String>,
        keys: &[(String, String)],
    ) -> anyhow::Result<Self> {
        if keys.is_empty() {
            bail!("JwtVerifier requires at least one Ed25519 public key");
        }
        let mut map = HashMap::with_capacity(keys.len());
        for (kid, pem) in keys {
            let vk = VerifyingKey::from_public_key_pem(pem.trim())
                .with_context(|| format!("invalid Ed25519 public key PEM for kid {kid}"))?;
            map.insert(kid.clone(), vk);
        }
        Ok(Self {
            issuer: issuer.into(),
            audiences,
            cache: Arc::new(RwLock::new(CachedKeys {
                keys: map,
                fetched_at: Some(Instant::now()),
            })),
            remote: None,
        })
    }

    /// Creates a verifier from a parsed JWKS JSON document (`{ "keys": [...] }`).
    pub fn from_jwks_value(
        issuer: impl Into<String>,
        audiences: Vec<String>,
        jwks: &Value,
    ) -> anyhow::Result<Self> {
        let map = parse_jwks_keys(jwks)?;
        Ok(Self {
            issuer: issuer.into(),
            audiences,
            cache: Arc::new(RwLock::new(CachedKeys {
                keys: map,
                fetched_at: Some(Instant::now()),
            })),
            remote: None,
        })
    }

    /// Creates a verifier that fetches and caches Ed25519 public keys from a
    /// remote JWKS URL (refreshing on TTL expiry or unknown `kid`).
    pub fn from_jwks_url(
        issuer: impl Into<String>,
        audiences: Vec<String>,
        jwks_url: impl Into<String>,
    ) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .context("build JWKS HTTP client")?;
        Ok(Self {
            issuer: issuer.into(),
            audiences,
            cache: Arc::new(RwLock::new(CachedKeys {
                keys: HashMap::new(),
                fetched_at: None,
            })),
            remote: Some(Arc::new(RemoteJwks {
                url: jwks_url.into(),
                http,
                refresh_lock: Mutex::new(()),
            })),
        })
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn audiences(&self) -> &[String] {
        &self.audiences
    }

    /// Verifies `Authorization: Bearer <jwt>` against cached or remote JWKS keys.
    pub async fn authenticate(&self, headers: &HeaderMap) -> Option<Principal> {
        let Some(token) = extract_bearer(headers) else {
            log::debug!(
                reason = "missing_or_invalid_bearer";
                "jwt verifier rejected"
            );
            return None;
        };
        let Some((header_b64, claims_b64, sig_b64)) = split_jwt(token) else {
            log::debug!(reason = "malformed_jwt"; "jwt verifier rejected");
            return None;
        };
        let Some(header_bytes) = URL_SAFE_NO_PAD.decode(header_b64).ok() else {
            log::debug!(reason = "invalid_header_b64"; "jwt verifier rejected");
            return None;
        };
        let Some(header) = serde_json::from_slice::<JwtHeader>(&header_bytes).ok() else {
            log::debug!(reason = "invalid_header_json"; "jwt verifier rejected");
            return None;
        };
        if header.alg != "EdDSA" {
            log::debug!(reason = "invalid_alg", alg:% = header.alg; "jwt verifier rejected");
            return None;
        }
        if let Some(typ) = header.typ.as_deref()
            && !typ.eq_ignore_ascii_case("at+jwt")
            && !typ.eq_ignore_ascii_case("jwt")
        {
            log::debug!(reason = "invalid_typ", kid:% = header.kid; "jwt verifier rejected");
            return None;
        }

        let Some(vk) = self.resolve_key(&header.kid).await else {
            log::debug!(reason = "unknown_kid", kid:% = header.kid; "jwt verifier rejected");
            return None;
        };
        let Some(sig_bytes) = URL_SAFE_NO_PAD.decode(sig_b64).ok() else {
            log::debug!(reason = "invalid_sig_b64", kid:% = header.kid; "jwt verifier rejected");
            return None;
        };
        let Some(sig) = Signature::from_slice(&sig_bytes).ok() else {
            log::debug!(reason = "invalid_sig_bytes", kid:% = header.kid; "jwt verifier rejected");
            return None;
        };
        let signing_input_len = header_b64.len() + 1 + claims_b64.len();
        let signing_input = token.get(..signing_input_len)?;
        if vk.verify_strict(signing_input.as_bytes(), &sig).is_err() {
            log::debug!(reason = "bad_signature", kid:% = header.kid; "jwt verifier rejected");
            return None;
        }

        let Some(claims_bytes) = URL_SAFE_NO_PAD.decode(claims_b64).ok() else {
            log::debug!(reason = "invalid_claims_b64", kid:% = header.kid; "jwt verifier rejected");
            return None;
        };
        let Some(claims) = serde_json::from_slice::<JwtClaims>(&claims_bytes).ok() else {
            log::debug!(reason = "invalid_claims_json", kid:% = header.kid; "jwt verifier rejected");
            return None;
        };
        let now = now_epoch_secs();
        if claims.iss != self.issuer {
            log::debug!(reason = "issuer_mismatch", kid:% = header.kid; "jwt verifier rejected");
            return None;
        }
        if !claims.aud.matches_any(&self.audiences) {
            log::debug!(reason = "audience_mismatch", kid:% = header.kid; "jwt verifier rejected");
            return None;
        }
        if claims.sub.trim().is_empty() || claims.client_id.trim().is_empty() {
            log::debug!(reason = "empty_principal_claim", kid:% = header.kid; "jwt verifier rejected");
            return None;
        }
        if now >= claims.exp {
            log::debug!(
                reason = "expired",
                kid:% = header.kid,
                subject:% = claims.sub,
                client_id:% = claims.client_id;
                "jwt verifier rejected"
            );
            return None;
        }
        if let Some(nbf) = claims.nbf
            && now < nbf
        {
            log::debug!(
                reason = "not_yet_valid",
                kid:% = header.kid,
                subject:% = claims.sub,
                client_id:% = claims.client_id;
                "jwt verifier rejected"
            );
            return None;
        }

        let scopes: Vec<String> = claims
            .scope
            .as_deref()
            .map(|s| {
                s.split_whitespace()
                    .filter(|item| !item.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();

        log::debug!(
            kid:% = header.kid,
            subject:% = claims.sub,
            client_id:% = claims.client_id,
            scope_count = scopes.len();
            "jwt verifier accepted"
        );
        Some(Principal {
            sub: claims.sub,
            client_id: claims.client_id,
            exp: claims.exp,
            scopes,
        })
    }

    async fn resolve_key(&self, kid: &str) -> Option<VerifyingKey> {
        let needs_refresh = {
            let guard = self.cache.read().expect("jwks cache read lock");
            let fresh = guard
                .fetched_at
                .is_some_and(|ts| ts.elapsed() < DEFAULT_JWKS_CACHE_TTL);
            if fresh && let Some(vk) = guard.keys.get(kid) {
                log::trace!(kid, cache = "hit"; "jwks key resolved");
                return Some(*vk);
            }
            self.remote.is_some()
        };

        if needs_refresh {
            log::debug!(kid, cache = "miss"; "jwks refresh triggered");
            let _ = self.refresh_remote().await;
        }

        let guard = self.cache.read().expect("jwks cache read lock");
        guard.keys.get(kid).copied()
    }

    pub async fn refresh_remote(&self) -> anyhow::Result<()> {
        let Some(remote) = &self.remote else {
            return Ok(());
        };
        let _guard = remote.refresh_lock.lock().await;
        {
            let cache = self.cache.read().expect("jwks cache read lock");
            if let Some(ts) = cache.fetched_at
                && !cache.keys.is_empty()
                && ts.elapsed() < MIN_REFRESH_INTERVAL
            {
                log::debug!(url:% = remote.url; "jwks refresh throttled");
                return Ok(());
            }
        }
        let resp = remote
            .http
            .get(&remote.url)
            .send()
            .await
            .with_context(|| format!("fetch JWKS from {}", remote.url))?;
        if !resp.status().is_success() {
            log::debug!(url:% = remote.url, status:% = resp.status(); "jwks refresh failed");
            bail!(
                "JWKS endpoint {} returned HTTP {}",
                remote.url,
                resp.status()
            );
        }
        let body: Value = resp.json().await.context("parse JWKS JSON")?;
        let keys = parse_jwks_keys(&body)?;
        let key_count = keys.len();
        let mut cache = self.cache.write().expect("jwks cache write lock");
        cache.keys = keys;
        cache.fetched_at = Some(Instant::now());
        log::debug!(url:% = remote.url, key_count; "jwks cache updated");
        Ok(())
    }
}

fn extract_bearer(headers: &HeaderMap) -> Option<&str> {
    let mut credentials = headers.get_all(header::AUTHORIZATION).iter();
    let authz = credentials.next()?;
    if credentials.next().is_some() {
        return None;
    }
    let raw = authz.to_str().ok()?.trim();
    let (scheme, token) = raw.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

fn split_jwt(token: &str) -> Option<(&str, &str, &str)> {
    let mut parts = token.split('.');
    let h = parts.next()?;
    let c = parts.next()?;
    let s = parts.next()?;
    if parts.next().is_some() || h.is_empty() || c.is_empty() || s.is_empty() {
        return None;
    }
    Some((h, c, s))
}

fn parse_jwks_keys(jwks: &Value) -> anyhow::Result<HashMap<String, VerifyingKey>> {
    let entries = jwks
        .get("keys")
        .and_then(Value::as_array)
        .context("JWKS payload missing keys array")?;
    let mut out = HashMap::new();
    for entry in entries {
        if entry.get("kty").and_then(Value::as_str) != Some("OKP") {
            continue;
        }
        if entry.get("crv").and_then(Value::as_str) != Some("Ed25519") {
            continue;
        }
        let Some(kid) = entry.get("kid").and_then(Value::as_str) else {
            continue;
        };
        let Some(x_b64) = entry.get("x").and_then(Value::as_str) else {
            continue;
        };
        let bytes = URL_SAFE_NO_PAD
            .decode(x_b64)
            .with_context(|| format!("invalid base64url x for kid {kid}"))?;
        let raw: [u8; 32] = bytes
            .try_into()
            .map_err(|_| anyhow::anyhow!("Ed25519 key for kid {kid} must be 32 bytes"))?;
        let vk = VerifyingKey::from_bytes(&raw)
            .with_context(|| format!("invalid Ed25519 point for kid {kid}"))?;
        out.insert(kid.to_owned(), vk);
    }
    if out.is_empty() {
        bail!("JWKS contained no usable Ed25519 keys");
    }
    Ok(out)
}

/// Builds an RFC 9728 `WWW-Authenticate` challenge header value pointing
/// clients at the protected resource metadata document.
pub fn www_authenticate_header(resource_metadata_url: &str) -> HeaderValue {
    let escaped = resource_metadata_url
        .replace('\\', "\\\\")
        .replace('"', "\\\"");
    let raw = format!("Bearer resource_metadata=\"{escaped}\"");
    HeaderValue::from_str(&raw).unwrap_or_else(|_| HeaderValue::from_static("Bearer"))
}

/// Builds an Axum route serving RFC 9728 `/.well-known/oauth-protected-resource`.
pub fn protected_resource_metadata_router(
    resource: String,
    authorization_servers: Vec<String>,
    scopes: Vec<String>,
) -> Router {
    let body = Arc::new(json!({
        "resource": resource,
        "authorization_servers": authorization_servers,
        "scopes_supported": scopes,
        "bearer_methods_supported": ["header"],
    }));
    Router::new().route(
        "/.well-known/oauth-protected-resource",
        get(move || {
            let body = Arc::clone(&body);
            async move {
                let resp: Response = (StatusCode::OK, Json((*body).clone())).into_response();
                resp
            }
        }),
    )
}
