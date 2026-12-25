use anyhow::{Context, bail};
use axum::http::{HeaderMap, HeaderValue, header};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use subtle::ConstantTimeEq;
use url::Url;

use crate::Principal;
use crate::config::{ValidatedConfig, default_user_scopes, normalize_origin};
use crate::keys::now_epoch_secs;
use crate::store::{AuthStore, SessionRecord, sha256_hex};

pub const BFF_CLIENT_ID: &str = "bff-session";
pub const CSRF_HEADER_NAME: &str = "x-csrf-token";

pub(crate) fn random_token_b64() -> anyhow::Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("csprng failure: {e}"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn csrf_binding_hash(session_id: &str, csrf_token: &str, cookie_secret: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    if !cookie_secret.is_empty() {
        hasher.update(cookie_secret);
        hasher.update(b":");
    }
    hasher.update(session_id.as_bytes());
    hasher.update(b":");
    hasher.update(csrf_token.as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) async fn issue_bff_session_headers(
    config: &ValidatedConfig,
    store: &AuthStore,
    sub: &str,
) -> anyhow::Result<HeaderMap> {
    let sub = sub.trim();
    if sub.is_empty() {
        bail!("cannot issue session for empty sub");
    }
    let now = now_epoch_secs();
    let expires_at = now.saturating_add(config.session_ttl_secs);
    let session_id = random_token_b64()?;
    let csrf_token = random_token_b64()?;
    let session_hash = sha256_hex(&session_id);
    let csrf_hash = csrf_binding_hash(&session_id, &csrf_token, &config.cookie_secret);

    store
        .put_session(
            &session_hash,
            SessionRecord {
                sub: sub.to_owned(),
                csrf_hash,
                created_at: now,
                expires_at,
            },
        )
        .await?;

    let secure_attr = if config.secure_cookies {
        "; Secure"
    } else {
        ""
    };
    let session_cookie = format!(
        "{name}={val}; Path=/; HttpOnly; SameSite=Lax; Max-Age={ttl}{secure}",
        name = config.session_cookie_name,
        val = session_id,
        ttl = config.session_ttl_secs,
        secure = secure_attr,
    );
    let csrf_cookie = format!(
        "{name}={val}; Path=/; SameSite=Lax; Max-Age={ttl}{secure}",
        name = config.csrf_cookie_name,
        val = csrf_token,
        ttl = config.session_ttl_secs,
        secure = secure_attr,
    );

    let mut headers = HeaderMap::new();
    headers.append(
        header::SET_COOKIE,
        HeaderValue::from_str(&session_cookie).context("invalid session Set-Cookie value")?,
    );
    headers.append(
        header::SET_COOKIE,
        HeaderValue::from_str(&csrf_cookie).context("invalid csrf Set-Cookie value")?,
    );
    Ok(headers)
}

pub(crate) fn clear_bff_session_headers(config: &ValidatedConfig) -> HeaderMap {
    let secure_attr = if config.secure_cookies {
        "; Secure"
    } else {
        ""
    };
    let clear_session = format!(
        "{name}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0{secure}",
        name = config.session_cookie_name,
        secure = secure_attr,
    );
    let clear_csrf = format!(
        "{name}=; Path=/; SameSite=Lax; Max-Age=0{secure}",
        name = config.csrf_cookie_name,
        secure = secure_attr,
    );
    let mut headers = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(&clear_session) {
        headers.append(header::SET_COOKIE, v);
    }
    if let Ok(v) = HeaderValue::from_str(&clear_csrf) {
        headers.append(header::SET_COOKIE, v);
    }
    headers
}

pub(crate) fn extract_cookie(headers: &HeaderMap, target_name: &str) -> Option<String> {
    for value in headers.get_all(header::COOKIE) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for pair in raw.split(';') {
            let trimmed = pair.trim();
            if let Some((name, val)) = trimmed.split_once('=')
                && name.trim() == target_name
            {
                let v = val.trim();
                if !v.is_empty() {
                    return Some(v.to_owned());
                }
            }
        }
    }
    None
}

pub(crate) fn validate_request_origin(headers: &HeaderMap, expected_origin: &str) -> bool {
    if let Some(sfs) = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok()) {
        let sfs = sfs.trim();
        if sfs.eq_ignore_ascii_case("cross-site") || sfs.eq_ignore_ascii_case("same-site") {
            return false;
        }
    }
    if let Some(origin_val) = headers.get(header::ORIGIN) {
        let Ok(raw) = origin_val.to_str() else {
            return false;
        };
        if raw.trim().eq_ignore_ascii_case("null") {
            return false;
        }
        return normalize_origin(raw)
            .map(|norm| norm == expected_origin)
            .unwrap_or(false);
    }
    if let Some(referer_val) = headers.get(header::REFERER) {
        let Ok(raw) = referer_val.to_str() else {
            return false;
        };
        return Url::parse(raw.trim())
            .map(|url| url.origin().ascii_serialization() == expected_origin)
            .unwrap_or(false);
    }
    false
}

pub(crate) async fn authenticate_bff_with_csrf(
    config: &ValidatedConfig,
    store: &AuthStore,
    headers: &HeaderMap,
    now: u64,
) -> Option<(Principal, String)> {
    if !validate_request_origin(headers, &config.origin) {
        log::debug!(reason = "origin_mismatch"; "bff auth rejected");
        return None;
    }
    let Some(session_id) = extract_cookie(headers, &config.session_cookie_name) else {
        log::debug!(reason = "missing_session_cookie"; "bff auth rejected");
        return None;
    };
    let Some(csrf_cookie) = extract_cookie(headers, &config.csrf_cookie_name) else {
        log::debug!(reason = "missing_csrf_cookie"; "bff auth rejected");
        return None;
    };
    let Some(csrf_header) = headers
        .get(CSRF_HEADER_NAME)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        log::debug!(reason = "missing_csrf_header"; "bff auth rejected");
        return None;
    };

    if !bool::from(csrf_cookie.as_bytes().ct_eq(csrf_header.as_bytes())) {
        log::debug!(reason = "csrf_cookie_mismatch"; "bff auth rejected");
        return None;
    }

    let session_hash = sha256_hex(&session_id);
    let Some(session) = store.get_session(&session_hash, now).await.ok().flatten() else {
        log::debug!(reason = "session_missing_or_expired"; "bff auth rejected");
        return None;
    };
    let expected_csrf_hash = csrf_binding_hash(&session_id, csrf_header, &config.cookie_secret);
    if !bool::from(
        expected_csrf_hash
            .as_bytes()
            .ct_eq(session.csrf_hash.as_bytes()),
    ) {
        log::debug!(reason = "csrf_binding_mismatch"; "bff auth rejected");
        return None;
    }

    Some((
        Principal {
            sub: session.sub,
            client_id: BFF_CLIENT_ID.to_owned(),
            exp: session.expires_at,
            scopes: default_user_scopes(),
            act_sub: None,
            agent_id: None,
        },
        session_hash,
    ))
}

pub(crate) async fn authenticate_browser_navigation(
    config: &ValidatedConfig,
    store: &AuthStore,
    headers: &HeaderMap,
    now: u64,
) -> Option<SessionRecord> {
    if let Some(origin_val) = headers.get(header::ORIGIN) {
        let raw = origin_val.to_str().ok()?;
        if normalize_origin(raw).ok().as_deref() != Some(config.origin.as_str()) {
            log::debug!(reason = "origin_mismatch"; "browser nav auth rejected");
            return None;
        }
    }
    let session_id = extract_cookie(headers, &config.session_cookie_name)?;
    let session_hash = sha256_hex(&session_id);
    let session = store.get_session(&session_hash, now).await.ok().flatten();
    if session.is_none() {
        log::debug!(
            reason = "session_missing_or_expired";
            "browser nav auth rejected"
        );
    }
    session
}
