use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{delete, get, post};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use url::Url;

use crate::config::{
    GrantType, OPENID_SCOPE, PUBLIC_SCOPES, ValidatedConfig, redirect_uri_matches,
    resolve_requested_scopes,
};
use crate::identity::IdentityStore;
use crate::keys::{IdTokenSpec, KeyRing, TokenSpec, now_epoch_secs};
use crate::session::{
    authenticate_bff_with_csrf, authenticate_browser_navigation, clear_bff_session_headers,
    extract_cookie, random_token_b64,
};
use crate::store::{
    ApproveDeviceOutcome, AuthCodeRecord, AuthStore, ConsumeAuthCodeOutcome, DeviceCodeRecord,
    DeviceStatus, PollDeviceOutcome, RefreshFamilyRecord, RevokeFamilyOutcome,
    RotateRefreshOutcome, sha256_hex,
};

pub(crate) struct AuthCore {
    pub config: ValidatedConfig,
    pub store: AuthStore,
    pub identity_store: IdentityStore,
    pub keyring: RwLock<KeyRing>,
    pub kms_client: Option<aws_sdk_kms::Client>,
    pub jti_replay: std::sync::Mutex<HashMap<String, u64>>,
    pub agent_ownership: RwLock<Option<Arc<dyn crate::AgentOwnershipChecker>>>,
}

pub(crate) fn oauth_router(core: Arc<AuthCore>) -> Router {
    Router::new()
        .route(
            "/.well-known/oauth-authorization-server",
            get(discovery_metadata),
        )
        .route(
            "/.well-known/openid-configuration",
            get(openid_configuration),
        )
        .route(
            "/.well-known/oauth-protected-resource",
            get(protected_resource_metadata),
        )
        .route("/.well-known/jwks.json", get(jwks))
        .route("/oauth/authorize", get(authorize_get).post(authorize_post))
        .route("/oauth/token", post(token))
        .route("/oauth/device_authorization", post(device_authorization))
        .route("/oauth/device", get(device_page).post(device_verify))
        .route("/oauth/device/verify", post(device_verify))
        .route("/oauth/revoke", post(revoke))
        .route("/oauth/session", get(session_info))
        .route("/oauth/sessions", get(list_sessions))
        .route("/oauth/sessions/revoke-all", post(revoke_all_sessions))
        .route("/oauth/sessions/{family_id}", delete(revoke_session_family))
        .route("/oauth/logout", post(logout))
        .with_state(core)
}

fn no_store_json(status: StatusCode, body: Value) -> Response {
    let mut resp = (status, Json(body)).into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store, max-age=0"),
    );
    headers.insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    resp
}

fn oauth_error(status: StatusCode, code: &str, description: &str) -> Response {
    no_store_json(
        status,
        json!({
            "error": code,
            "error_description": description,
        }),
    )
}

fn redirect_with_params(base: &str, params: &[(&str, &str)]) -> Response {
    let Ok(mut url) = Url::parse(base) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "bad redirect_uri",
        );
    };
    {
        let mut pairs = url.query_pairs_mut();
        for (k, v) in params {
            pairs.append_pair(k, v);
        }
    }
    let mut resp = StatusCode::FOUND.into_response();
    if let Ok(loc) = HeaderValue::from_str(url.as_str()) {
        resp.headers_mut().insert(header::LOCATION, loc);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp.headers_mut()
        .insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    resp.headers_mut().insert(
        HeaderName_REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

#[allow(non_upper_case_globals)]
const HeaderName_REFERRER_POLICY: header::HeaderName =
    header::HeaderName::from_static("referrer-policy");

fn parse_form_body(
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<HashMap<String, String>, (&'static str, &'static str)> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let media_type = ct.split(';').next().unwrap_or("").trim();
    if !media_type.eq_ignore_ascii_case("application/x-www-form-urlencoded") {
        return Err((
            "invalid_request",
            "Content-Type must be application/x-www-form-urlencoded",
        ));
    }
    let mut map = HashMap::new();
    for (k, v) in url::form_urlencoded::parse(body) {
        if map.insert(k.into_owned(), v.into_owned()).is_some() {
            return Err(("invalid_request", "duplicate form parameter"));
        }
    }
    Ok(map)
}

async fn discovery_metadata(State(core): State<Arc<AuthCore>>) -> Response {
    let iss = &core.config.issuer;
    let body = json!({
        "issuer": iss,
        "authorization_endpoint": format!("{iss}/oauth/authorize"),
        "token_endpoint": format!("{iss}/oauth/token"),
        "device_authorization_endpoint": format!("{iss}/oauth/device_authorization"),
        "revocation_endpoint": format!("{iss}/oauth/revoke"),
        "jwks_uri": format!("{iss}/.well-known/jwks.json"),
        "response_types_supported": ["code"],
        "grant_types_supported": [
            "authorization_code",
            "refresh_token",
            "urn:ietf:params:oauth:grant-type:device_code",
            "urn:ietf:params:oauth:grant-type:token-exchange"
        ],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none", "private_key_jwt"],
        "revocation_endpoint_auth_methods_supported": ["none"],
        "authorization_response_iss_parameter_supported": true,
        "scopes_supported": PUBLIC_SCOPES,
    });
    (StatusCode::OK, Json(body)).into_response()
}

async fn openid_configuration(State(core): State<Arc<AuthCore>>) -> Response {
    let iss = &core.config.issuer;
    let body = json!({
        "issuer": iss,
        "authorization_endpoint": format!("{iss}/oauth/authorize"),
        "token_endpoint": format!("{iss}/oauth/token"),
        "device_authorization_endpoint": format!("{iss}/oauth/device_authorization"),
        "revocation_endpoint": format!("{iss}/oauth/revoke"),
        "jwks_uri": format!("{iss}/.well-known/jwks.json"),
        "response_types_supported": ["code"],
        "grant_types_supported": [
            "authorization_code",
            "refresh_token",
            "urn:ietf:params:oauth:grant-type:device_code",
            "urn:ietf:params:oauth:grant-type:token-exchange"
        ],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["ES256"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none", "private_key_jwt"],
        "revocation_endpoint_auth_methods_supported": ["none"],
        "authorization_response_iss_parameter_supported": true,
        "scopes_supported": PUBLIC_SCOPES,
        "claims_supported": [
            "iss",
            "sub",
            "aud",
            "exp",
            "iat",
            "nonce",
            "name",
            "agent_id",
            "agent_name"
        ],
    });
    (StatusCode::OK, Json(body)).into_response()
}

async fn protected_resource_metadata(State(core): State<Arc<AuthCore>>) -> Response {
    let body = json!({
        "resource": core.config.audience,
        "authorization_servers": [core.config.issuer],
        "scopes_supported": PUBLIC_SCOPES,
        "bearer_methods_supported": ["header"],
    });
    (StatusCode::OK, Json(body)).into_response()
}

async fn jwks(State(core): State<Arc<AuthCore>>) -> Response {
    let body = {
        let guard = core.keyring.read().expect("keyring read lock");
        guard.jwks_json()
    };
    let mut resp = (StatusCode::OK, Json(body)).into_response();
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=300"),
    );
    resp
}

#[derive(Debug, Deserialize)]
struct AuthorizeParams {
    #[serde(default)]
    response_type: Option<String>,
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    redirect_uri: Option<String>,
    #[serde(default)]
    code_challenge: Option<String>,
    #[serde(default)]
    code_challenge_method: Option<String>,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    nonce: Option<String>,
}

async fn authorize_get(
    State(core): State<Arc<AuthCore>>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Response {
    let params = match parse_authorize_query(raw_query.as_deref().unwrap_or("")) {
        Ok(p) => p,
        Err((code, desc)) => return oauth_error(StatusCode::BAD_REQUEST, code, desc),
    };
    let now = now_epoch_secs();
    let Some(session) =
        authenticate_browser_navigation(&core.config, &core.store, &headers, now).await
    else {
        let accepts_html = headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|a| a.contains("text/html"));
        if accepts_html {
            let next = match raw_query.as_deref() {
                Some(q) if !q.is_empty() => format!("/oauth/authorize?{q}"),
                _ => "/oauth/authorize".to_owned(),
            };
            let target = format!(
                "{}/login?next={}",
                core.config.origin,
                url::form_urlencoded::byte_serialize(next.as_bytes()).collect::<String>()
            );
            let mut resp = StatusCode::FOUND.into_response();
            if let Ok(loc) = HeaderValue::from_str(&target) {
                resp.headers_mut().insert(header::LOCATION, loc);
            }
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            return resp;
        }
        return oauth_error(
            StatusCode::UNAUTHORIZED,
            "login_required",
            "authenticated BFF session required",
        );
    };
    handle_authorize(&core, &session.sub, params, now).await
}

async fn authorize_post(
    State(core): State<Arc<AuthCore>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let now = now_epoch_secs();
    let Some((principal, _)) =
        authenticate_bff_with_csrf(&core.config, &core.store, &headers, now).await
    else {
        return oauth_error(
            StatusCode::UNAUTHORIZED,
            "login_required",
            "authenticated BFF session with valid Origin and CSRF token required",
        );
    };
    let form = match parse_form_body(&headers, &body) {
        Ok(f) => f,
        Err((code, desc)) => return oauth_error(StatusCode::BAD_REQUEST, code, desc),
    };
    let params = AuthorizeParams {
        response_type: form.get("response_type").cloned(),
        client_id: form.get("client_id").cloned(),
        redirect_uri: form.get("redirect_uri").cloned(),
        code_challenge: form.get("code_challenge").cloned(),
        code_challenge_method: form.get("code_challenge_method").cloned(),
        scope: form.get("scope").cloned(),
        state: form.get("state").cloned(),
        nonce: form.get("nonce").cloned(),
    };
    handle_authorize(&core, &principal.sub, params, now).await
}

fn parse_authorize_query(raw: &str) -> Result<AuthorizeParams, (&'static str, &'static str)> {
    let mut map = HashMap::new();
    for (k, v) in url::form_urlencoded::parse(raw.as_bytes()) {
        if map.insert(k.into_owned(), v.into_owned()).is_some() {
            return Err(("invalid_request", "duplicate query parameter"));
        }
    }
    Ok(AuthorizeParams {
        response_type: map.remove("response_type"),
        client_id: map.remove("client_id"),
        redirect_uri: map.remove("redirect_uri"),
        code_challenge: map.remove("code_challenge"),
        code_challenge_method: map.remove("code_challenge_method"),
        scope: map.remove("scope"),
        state: map.remove("state"),
        nonce: map.remove("nonce"),
    })
}

async fn handle_authorize(
    core: &AuthCore,
    sub: &str,
    params: AuthorizeParams,
    now: u64,
) -> Response {
    // Validate client_id and redirect_uri BEFORE issuing any redirect to
    // prevent open-redirect attacks.
    let Some(client_id) = params.client_id.as_deref().filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing client_id",
        );
    };
    let Some(client) = core.config.clients.get(client_id) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client",
            "unknown client_id",
        );
    };
    let Some(redirect_uri) = params.redirect_uri.as_deref().filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing redirect_uri",
        );
    };
    if !redirect_uri_matches(&client.redirect_uris, redirect_uri) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "redirect_uri is not registered for this client",
        );
    }

    let state_param = params.state.as_deref();
    let error_redirect = |err: &str, desc: &str| -> Response {
        let mut pairs = vec![
            ("error", err),
            ("error_description", desc),
            ("iss", core.config.issuer.as_str()),
        ];
        if let Some(st) = state_param {
            pairs.push(("state", st));
        }
        redirect_with_params(redirect_uri, &pairs)
    };

    if !client
        .allowed_grants
        .contains(&GrantType::AuthorizationCode)
    {
        return error_redirect(
            "unauthorized_client",
            "client is not authorized for authorization_code grant",
        );
    }

    if params.response_type.as_deref() != Some("code") {
        return error_redirect(
            "unsupported_response_type",
            "only response_type=code is supported",
        );
    }

    if params.code_challenge_method.as_deref() != Some("S256") {
        return error_redirect("invalid_request", "code_challenge_method=S256 is required");
    }

    let Some(challenge) = params.code_challenge.as_deref() else {
        return error_redirect("invalid_request", "code_challenge is required");
    };
    if !is_valid_pkce_challenge(challenge) {
        return error_redirect(
            "invalid_request",
            "code_challenge must be 43..=128 base64url characters",
        );
    }

    let scopes = match resolve_requested_scopes(client, params.scope.as_deref()) {
        Ok(s) => s,
        Err(desc) => return error_redirect("invalid_scope", desc),
    };

    let nonce = match params.nonce {
        None => None,
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return error_redirect("invalid_request", "nonce must not be empty");
            }
            Some(trimmed.to_owned())
        }
    };

    let Ok(code) = random_token_b64() else {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "failed to generate authorization code",
        );
    };
    let code_hash = sha256_hex(&code);
    let record = AuthCodeRecord {
        client_id: client.client_id.clone(),
        redirect_uri: redirect_uri.to_owned(),
        code_challenge: challenge.to_owned(),
        sub: sub.to_owned(),
        scopes,
        nonce,
        family_id: uuid::Uuid::new_v4().to_string(),
        used: false,
        expires_at: now.saturating_add(core.config.auth_code_ttl_secs),
    };

    let family_id = record.family_id.clone();
    let scope_count = record.scopes.len();
    if let Err(err) = core.store.put_auth_code(&code_hash, record).await {
        log::warn!(error:% = err; "failed to store authorization code");
        return error_redirect("server_error", "failed to issue authorization code");
    }
    log::debug!(
        client_id:% = client.client_id,
        subject:% = sub,
        family_id:% = family_id,
        scope_count;
        "authorization code issued"
    );

    let mut pairs = vec![
        ("code", code.as_str()),
        ("iss", core.config.issuer.as_str()),
    ];
    if let Some(st) = state_param {
        pairs.push(("state", st));
    }
    redirect_with_params(redirect_uri, &pairs)
}

async fn token(State(core): State<Arc<AuthCore>>, headers: HeaderMap, body: Bytes) -> Response {
    let form = match parse_form_body(&headers, &body) {
        Ok(f) => f,
        Err((code, desc)) => return oauth_error(StatusCode::BAD_REQUEST, code, desc),
    };

    let Some(grant_type) = form.get("grant_type").map(String::as_str) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing grant_type",
        );
    };

    log::debug!(grant_type; "oauth token request");
    match grant_type {
        "authorization_code" => token_authorization_code(&core, &form).await,
        "urn:ietf:params:oauth:grant-type:device_code" => token_device_code(&core, &form).await,
        "refresh_token" => token_refresh(&core, &form).await,
        "urn:ietf:params:oauth:grant-type:token-exchange" => token_exchange(&core, &form).await,
        // `password` and `client_credentials` are intentionally excluded in OAuth 2.1.
        _ => {
            log::debug!(grant_type; "oauth unsupported grant_type rejected");
            oauth_error(
                StatusCode::BAD_REQUEST,
                "unsupported_grant_type",
                "grant_type is not supported",
            )
        }
    }
}

const CLIENT_ASSERTION_TYPE_JWT_BEARER: &str =
    "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
const TOKEN_TYPE_SUBJECT_ID: &str = "urn:tessera:params:oauth:token-type:subject-id";
const TOKEN_TYPE_AGENT_ID: &str = "urn:tessera:params:oauth:token-type:agent-id";
const TOKEN_TYPE_ACCESS_TOKEN: &str = "urn:ietf:params:oauth:token-type:access_token";

#[derive(Deserialize)]
struct ClientAssertionHeader {
    alg: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AssertionAud {
    One(String),
    Many(Vec<String>),
}

impl AssertionAud {
    fn matches_exact(&self, expected: &str) -> bool {
        match self {
            Self::One(s) => s == expected,
            Self::Many(list) => list.len() == 1 && list[0] == expected,
        }
    }
}

#[derive(Deserialize)]
struct ClientAssertionClaims {
    iss: String,
    sub: String,
    aud: AssertionAud,
    jti: String,
    exp: u64,
    #[serde(default)]
    nbf: Option<u64>,
}

fn verify_client_assertion(
    public_key_pem: &str,
    assertion: &str,
    expected_client_id: &str,
    expected_token_endpoint: &str,
    now: u64,
) -> Result<(String, u64), &'static str> {
    use ed25519_dalek::Verifier as _;
    use ed25519_dalek::pkcs8::DecodePublicKey as _;

    let mut parts = assertion.split('.');
    let Some(header_b64) = parts.next() else {
        return Err("malformed client_assertion");
    };
    let Some(claims_b64) = parts.next() else {
        return Err("malformed client_assertion");
    };
    let Some(sig_b64) = parts.next() else {
        return Err("malformed client_assertion");
    };
    if parts.next().is_some()
        || header_b64.is_empty()
        || claims_b64.is_empty()
        || sig_b64.is_empty()
    {
        return Err("malformed client_assertion");
    }

    let header_bytes = URL_SAFE_NO_PAD
        .decode(header_b64)
        .map_err(|_| "invalid client_assertion header encoding")?;
    let header: ClientAssertionHeader = serde_json::from_slice(&header_bytes)
        .map_err(|_| "invalid client_assertion header JSON")?;
    if header.alg != "EdDSA" {
        return Err("client_assertion alg must be EdDSA");
    }

    let vk = ed25519_dalek::VerifyingKey::from_public_key_pem(public_key_pem.trim())
        .map_err(|_| "invalid registered client public key")?;
    let sig_bytes = URL_SAFE_NO_PAD
        .decode(sig_b64)
        .map_err(|_| "invalid client_assertion signature encoding")?;
    let sig_array: [u8; 64] = sig_bytes
        .try_into()
        .map_err(|_| "invalid client_assertion signature length")?;
    let sig = ed25519_dalek::Signature::from_bytes(&sig_array);
    let signing_input_len = header_b64.len() + 1 + claims_b64.len();
    let signing_input = assertion
        .get(..signing_input_len)
        .ok_or("malformed client_assertion")?;
    vk.verify(signing_input.as_bytes(), &sig)
        .map_err(|_| "invalid client_assertion signature")?;

    let claims_bytes = URL_SAFE_NO_PAD
        .decode(claims_b64)
        .map_err(|_| "invalid client_assertion claims encoding")?;
    let claims: ClientAssertionClaims = serde_json::from_slice(&claims_bytes)
        .map_err(|_| "invalid client_assertion claims JSON")?;
    if claims.iss != expected_client_id || claims.sub != expected_client_id {
        return Err("client_assertion iss/sub mismatch");
    }
    if !claims.aud.matches_exact(expected_token_endpoint) {
        return Err("client_assertion aud mismatch");
    }
    let jti = claims.jti.trim();
    if jti.is_empty() {
        return Err("client_assertion missing jti");
    }
    if now >= claims.exp {
        return Err("client_assertion expired");
    }
    if claims.exp > now.saturating_add(600) {
        return Err("client_assertion lifetime exceeds maximum");
    }
    if let Some(nbf) = claims.nbf
        && nbf > now.saturating_add(5)
    {
        return Err("client_assertion not yet valid");
    }
    Ok((jti.to_owned(), claims.exp))
}

async fn token_exchange(core: &AuthCore, form: &HashMap<String, String>) -> Response {
    let Some(client_id) = form.get("client_id").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing client_id",
        );
    };
    let Some(assertion_type) = form.get("client_assertion_type").map(String::as_str) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing client_assertion_type",
        );
    };
    if assertion_type != CLIENT_ASSERTION_TYPE_JWT_BEARER {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client",
            "unsupported client_assertion_type",
        );
    }
    let Some(assertion) = form.get("client_assertion").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client",
            "missing client_assertion",
        );
    };
    let Some(resource) = form
        .get("resource")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing resource",
        );
    };
    let Some(subject_token_type) = form.get("subject_token_type").map(String::as_str) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing subject_token_type",
        );
    };
    if subject_token_type != TOKEN_TYPE_SUBJECT_ID {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "unsupported subject_token_type",
        );
    }
    let Some(subject_token) = form
        .get("subject_token")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing subject_token",
        );
    };
    let Some(actor_token_type) = form.get("actor_token_type").map(String::as_str) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing actor_token_type",
        );
    };
    if actor_token_type != TOKEN_TYPE_AGENT_ID {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "unsupported actor_token_type",
        );
    }
    let Some(raw_agent) = form.get("actor_token").map(String::as_str) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing actor_token",
        );
    };
    let agent_id = raw_agent.trim();
    if agent_id.is_empty() || agent_id.len() > 256 || agent_id.chars().any(char::is_control) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "invalid actor_token",
        );
    }

    let Some(client) = core.config.clients.get(client_id) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client",
            "unknown client_id",
        );
    };
    if !client.allowed_grants.contains(&GrantType::TokenExchange) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "unauthorized_client",
            "client is not authorized for token-exchange grant",
        );
    }
    let Some(public_key_pem) = client.client_auth_public_key_pem.as_deref() else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client",
            "client has no registered public key",
        );
    };

    let now = now_epoch_secs();
    let token_endpoint = format!("{}/oauth/token", core.config.issuer);
    let (jti, exp) =
        match verify_client_assertion(public_key_pem, assertion, client_id, &token_endpoint, now) {
            Ok(parsed) => parsed,
            Err(reason) => {
                log::debug!(client_id:% = client_id, reason; "token-exchange assertion rejected");
                return oauth_error(StatusCode::BAD_REQUEST, "invalid_client", reason);
            }
        };

    {
        let mut seen = core.jti_replay.lock().expect("jti replay lock");
        seen.retain(|_, entry_exp| *entry_exp > now);
        if seen.contains_key(&jti) {
            log::debug!(client_id:% = client_id, reason = "replayed_jti"; "token-exchange assertion rejected");
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_client",
                "replayed client_assertion jti",
            );
        }
        seen.insert(jti, exp);
    }

    if !client.allowed_resources.iter().any(|r| r == resource) {
        log::debug!(client_id:% = client_id, resource; "token-exchange resource rejected");
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_target",
            "resource is not allowed for this client",
        );
    }

    let granted: Vec<String> = match form
        .get("scope")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        None => client.allowed_scopes.clone(),
        Some(raw) => {
            let mut out = Vec::new();
            for item in raw.split_whitespace() {
                if !client.allowed_scopes.iter().any(|s| s == item) {
                    return oauth_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_scope",
                        "requested scope is not allowed for this client",
                    );
                }
                if !out.iter().any(|s| s == item) {
                    out.push(item.to_owned());
                }
            }
            out
        }
    };

    let checker = core
        .agent_ownership
        .read()
        .expect("agent ownership read lock")
        .clone();
    let Some(checker) = checker else {
        log::warn!(
            client_id:% = client_id,
            subject:% = subject_token,
            agent_id:% = agent_id;
            "token-exchange rejected: agent ownership checker not configured"
        );
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "agent ownership verification is not configured",
        );
    };
    match checker.owns_agent(subject_token, agent_id).await {
        Ok(true) => {}
        Ok(false) => {
            log::debug!(
                client_id:% = client_id,
                subject:% = subject_token,
                agent_id:% = agent_id;
                "token-exchange rejected: agent does not belong to subject"
            );
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "access_denied",
                "agent does not belong to subject",
            );
        }
        Err(err) => {
            log::warn!(
                error:% = err,
                client_id:% = client_id,
                subject:% = subject_token,
                agent_id:% = agent_id;
                "token-exchange rejected: agent ownership verification failed"
            );
            return oauth_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "temporarily_unavailable",
                "agent ownership verification unavailable",
            );
        }
    }

    let ttl_secs = client
        .delegated_token_ttl_secs
        .unwrap_or(120)
        .clamp(30, 300);
    let active = core.keyring.read().expect("keyring read lock").active_key();
    let access_token = match active
        .mint_access_token(TokenSpec {
            issuer: &core.config.issuer,
            audience: resource,
            sub: subject_token,
            client_id,
            scopes: &granted,
            ttl_secs,
            now,
            act_sub: Some(client_id),
            agent_id: Some(agent_id),
        })
        .await
    {
        Ok(tok) => tok,
        Err(err) => {
            log::warn!(error:% = err; "failed to sign delegated access token");
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to sign access token",
            );
        }
    };

    log::debug!(
        client_id:% = client_id,
        subject:% = subject_token,
        agent_id:% = agent_id,
        resource,
        scope_count = granted.len();
        "token-exchange delegated token issued"
    );
    no_store_json(
        StatusCode::OK,
        json!({
            "access_token": access_token,
            "issued_token_type": TOKEN_TYPE_ACCESS_TOKEN,
            "token_type": "Bearer",
            "expires_in": ttl_secs,
            "scope": granted.join(" "),
        }),
    )
}

async fn token_authorization_code(core: &AuthCore, form: &HashMap<String, String>) -> Response {
    let Some(code) = form.get("code").filter(|s| !s.is_empty()) else {
        return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", "missing code");
    };
    let Some(client_id) = form.get("client_id").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing client_id",
        );
    };
    let Some(redirect_uri) = form.get("redirect_uri").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing redirect_uri",
        );
    };
    let Some(code_verifier) = form.get("code_verifier").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing code_verifier",
        );
    };
    if !is_valid_pkce_verifier(code_verifier) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            "malformed code_verifier",
        );
    }

    let now = now_epoch_secs();
    let code_hash = sha256_hex(code);
    let record = match core.store.consume_auth_code(&code_hash, now).await {
        Ok(ConsumeAuthCodeOutcome::Consumed(rec)) => rec,
        Ok(ConsumeAuthCodeOutcome::Replay(family_id)) => {
            log::warn!(
                family_id = family_id.as_str();
                "auth-code-replay-detected: revoking token family"
            );
            if let Err(error) = core.store.revoke_family(&family_id).await {
                log::error!(error:%; "replay revocation failed");
                return oauth_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "revocation unavailable",
                );
            }
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_grant",
                "authorization code already used",
            );
        }
        Ok(ConsumeAuthCodeOutcome::MissingOrExpired) => {
            log::debug!(client_id:% = client_id, reason = "auth_code_missing_or_expired"; "token exchange rejected");
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_grant",
                "invalid or expired authorization code",
            );
        }
        Err(err) => {
            log::warn!(error:% = err; "auth code store failure");
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "token exchange failed",
            );
        }
    };

    if record.client_id != *client_id || record.redirect_uri != *redirect_uri {
        log::debug!(client_id:% = client_id, reason = "client_or_redirect_mismatch"; "token exchange rejected");
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            "client_id or redirect_uri mismatch",
        );
    }

    let computed_challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(code_verifier.as_bytes()));
    if !bool::from(
        computed_challenge
            .as_bytes()
            .ct_eq(record.code_challenge.as_bytes()),
    ) {
        log::debug!(client_id:% = client_id, reason = "pkce_mismatch"; "token exchange rejected");
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            "PKCE code_verifier mismatch",
        );
    }

    let include_refresh = core
        .config
        .clients
        .get(client_id)
        .is_some_and(|c| c.allowed_grants.contains(&GrantType::RefreshToken));

    issue_token_pair(
        core,
        &record.sub,
        &record.client_id,
        &record.scopes,
        record.nonce.as_deref(),
        record.family_id,
        include_refresh,
        now,
    )
    .await
}

async fn device_authorization(
    State(core): State<Arc<AuthCore>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let form = match parse_form_body(&headers, &body) {
        Ok(f) => f,
        Err((code, desc)) => return oauth_error(StatusCode::BAD_REQUEST, code, desc),
    };

    let Some(client_id) = form.get("client_id").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing client_id",
        );
    };
    let Some(client) = core.config.clients.get(client_id) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client",
            "unknown client_id",
        );
    };
    if !client.allowed_grants.contains(&GrantType::DeviceCode) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "unauthorized_client",
            "client is not authorized for device_code grant",
        );
    }

    let scopes = match resolve_requested_scopes(client, form.get("scope").map(String::as_str)) {
        Ok(s) => s,
        Err(desc) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_scope", desc),
    };

    let Ok(device_code) = random_token_b64() else {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "failed to generate device_code",
        );
    };
    let Ok((user_code_display, user_code_norm)) = generate_user_code() else {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "failed to generate user_code",
        );
    };

    let now = now_epoch_secs();
    let expires_in = core.config.device_code_ttl_secs;
    let interval = core.config.device_poll_interval_secs;
    let record = DeviceCodeRecord {
        client_id: client.client_id.clone(),
        user_code_norm,
        scopes,
        status: DeviceStatus::Pending,
        sub: None,
        interval,
        last_polled_at: None,
        expires_at: now.saturating_add(expires_in),
    };

    if let Err(err) = core
        .store
        .put_device_code(&sha256_hex(&device_code), record)
        .await
    {
        log::warn!(error:% = err; "failed to store device_code");
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "failed to store device authorization",
        );
    }

    let verification_uri = format!("{}/oauth/device", core.config.origin);
    let verification_uri_complete = format!("{verification_uri}?user_code={user_code_display}");
    no_store_json(
        StatusCode::OK,
        json!({
            "device_code": device_code,
            "user_code": user_code_display,
            "verification_uri": verification_uri,
            "verification_uri_complete": verification_uri_complete,
            "expires_in": expires_in,
            "interval": interval,
        }),
    )
}

async fn device_page(
    State(core): State<Arc<AuthCore>>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
) -> Response {
    let now = now_epoch_secs();
    let session = authenticate_browser_navigation(&core.config, &core.store, &headers, now).await;
    let user_code = query.get("user_code").cloned().unwrap_or_default();
    no_store_json(
        StatusCode::OK,
        json!({
            "authenticated": session.is_some(),
            "sub": session.map(|s| s.sub),
            "user_code": user_code,
            "verify_endpoint": format!("{}/oauth/device/verify", core.config.origin),
        }),
    )
}

#[derive(Deserialize)]
struct DeviceVerifyInput {
    user_code: String,
    #[serde(default = "default_true")]
    approve: bool,
}

fn default_true() -> bool {
    true
}

async fn device_verify(
    State(core): State<Arc<AuthCore>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let now = now_epoch_secs();
    let Some((principal, _)) =
        authenticate_bff_with_csrf(&core.config, &core.store, &headers, now).await
    else {
        return oauth_error(
            StatusCode::UNAUTHORIZED,
            "login_required",
            "authenticated BFF session with valid Origin and CSRF token required",
        );
    };

    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let media_type = ct.split(';').next().unwrap_or("").trim();
    let input: DeviceVerifyInput = if media_type.eq_ignore_ascii_case("application/json") {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(_) => {
                return oauth_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    "invalid JSON device verification payload",
                );
            }
        }
    } else if media_type.eq_ignore_ascii_case("application/x-www-form-urlencoded") {
        let mut map = HashMap::new();
        for (k, v) in url::form_urlencoded::parse(&body) {
            map.insert(k.into_owned(), v.into_owned());
        }
        let Some(user_code) = map.remove("user_code") else {
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "missing user_code",
            );
        };
        let approve = map
            .get("approve")
            .map(|v| !matches!(v.as_str(), "false" | "0" | "deny"))
            .unwrap_or(true);
        DeviceVerifyInput { user_code, approve }
    } else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "Content-Type must be application/json or application/x-www-form-urlencoded",
        );
    };

    let Some(norm) = normalize_user_code(&input.user_code) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "malformed user_code",
        );
    };

    match core
        .store
        .approve_device_code(&norm, &principal.sub, input.approve, now)
        .await
    {
        Ok(ApproveDeviceOutcome::Updated(status)) => no_store_json(
            StatusCode::OK,
            json!({
                "status": if status == DeviceStatus::Approved { "approved" } else { "denied" },
                "sub": principal.sub,
            }),
        ),
        Ok(ApproveDeviceOutcome::NotFoundOrExpired) => oauth_error(
            StatusCode::NOT_FOUND,
            "invalid_grant",
            "unknown, expired, or already-used user_code",
        ),
        Err(err) => {
            log::warn!(error:% = err; "device_verify store failure");
            oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to verify device code",
            )
        }
    }
}

async fn token_device_code(core: &AuthCore, form: &HashMap<String, String>) -> Response {
    let Some(device_code) = form.get("device_code").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing device_code",
        );
    };
    let Some(client_id) = form.get("client_id").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing client_id",
        );
    };

    let now = now_epoch_secs();
    let hash = sha256_hex(device_code);
    match core.store.poll_device_code(&hash, client_id, now).await {
        Ok(PollDeviceOutcome::AuthorizationPending) => {
            log::trace!(client_id:% = client_id, outcome = "authorization_pending"; "device token poll");
            oauth_error(
                StatusCode::BAD_REQUEST,
                "authorization_pending",
                "user has not yet completed authorization",
            )
        }
        Ok(PollDeviceOutcome::SlowDown) => {
            log::debug!(client_id:% = client_id, outcome = "slow_down"; "device token poll");
            oauth_error(
                StatusCode::BAD_REQUEST,
                "slow_down",
                "polling too frequently",
            )
        }
        Ok(PollDeviceOutcome::AccessDenied) => {
            log::debug!(client_id:% = client_id, outcome = "access_denied"; "device token poll");
            oauth_error(
                StatusCode::BAD_REQUEST,
                "access_denied",
                "user denied the device authorization request",
            )
        }
        Ok(PollDeviceOutcome::ExpiredToken) => {
            log::debug!(client_id:% = client_id, outcome = "expired_token"; "device token poll");
            oauth_error(
                StatusCode::BAD_REQUEST,
                "expired_token",
                "device_code has expired",
            )
        }
        Ok(PollDeviceOutcome::InvalidGrant) => {
            log::debug!(client_id:% = client_id, outcome = "invalid_grant"; "device token poll");
            oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_grant",
                "invalid or already-consumed device_code",
            )
        }
        Ok(PollDeviceOutcome::Approved(record)) => {
            let Some(sub) = record.sub else {
                return oauth_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "server_error",
                    "approved device record missing sub",
                );
            };
            let include_refresh = core
                .config
                .clients
                .get(client_id)
                .is_some_and(|c| c.allowed_grants.contains(&GrantType::RefreshToken));
            issue_token_pair(
                core,
                &sub,
                &record.client_id,
                &record.scopes,
                None,
                uuid::Uuid::new_v4().to_string(),
                include_refresh,
                now,
            )
            .await
        }
        Err(err) => {
            log::warn!(error:% = err; "device poll store failure");
            oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "device token polling failed",
            )
        }
    }
}

async fn token_refresh(core: &AuthCore, form: &HashMap<String, String>) -> Response {
    let Some(refresh_token) = form.get("refresh_token").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing refresh_token",
        );
    };
    let Some(client_id) = form.get("client_id").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing client_id",
        );
    };
    let Some(client) = core.config.clients.get(client_id) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client",
            "unknown client_id",
        );
    };
    if !client.allowed_grants.contains(&GrantType::RefreshToken) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "unauthorized_client",
            "client is not authorized for refresh_token grant",
        );
    }

    let Ok(new_refresh) = random_token_b64() else {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "failed to generate refresh token",
        );
    };
    let now = now_epoch_secs();
    let new_expires_at = now.saturating_add(core.config.refresh_token_ttl_secs);
    let old_hash = sha256_hex(refresh_token);
    let new_hash = sha256_hex(&new_refresh);
    let requested_scope = form.get("scope").map(String::as_str);

    match core
        .store
        .rotate_refresh_token(
            &old_hash,
            client_id,
            requested_scope,
            &new_hash,
            new_expires_at,
            now,
        )
        .await
    {
        Ok(RotateRefreshOutcome::Rotated {
            sub,
            effective_scopes,
        }) => {
            let active = core.keyring.read().expect("keyring read lock").active_key();
            let access_token = match active
                .mint_access_token(TokenSpec {
                    issuer: &core.config.issuer,
                    audience: &core.config.audience,
                    sub: &sub,
                    client_id,
                    scopes: &effective_scopes,
                    ttl_secs: core.config.access_token_ttl_secs,
                    now,
                    act_sub: None,
                    agent_id: None,
                })
                .await
            {
                Ok(tok) => tok,
                Err(err) => {
                    log::warn!(error:% = err; "failed to sign access token");
                    return oauth_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "server_error",
                        "failed to sign access token",
                    );
                }
            };
            let id_token = match maybe_mint_id_token(
                core,
                &sub,
                client_id,
                &effective_scopes,
                None,
                now,
            )
            .await
            {
                Ok(tok) => tok,
                Err(resp) => return *resp,
            };
            log::debug!(
                client_id:% = client_id,
                subject:% = sub,
                scope_count = effective_scopes.len();
                "refresh token rotated"
            );
            let mut payload = json!({
                "access_token": access_token,
                "token_type": "Bearer",
                "expires_in": core.config.access_token_ttl_secs,
                "refresh_token": new_refresh,
                "scope": effective_scopes.join(" "),
            });
            if let Some(id_token) = id_token {
                payload["id_token"] = Value::String(id_token);
            }
            no_store_json(StatusCode::OK, payload)
        }
        Ok(RotateRefreshOutcome::InvalidScope) => {
            log::debug!(client_id:% = client_id, reason = "invalid_scope"; "refresh token rejected");
            oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_scope",
                "requested scope exceeds original grant",
            )
        }
        Ok(RotateRefreshOutcome::ReplayRevoked) => {
            log::warn!(
                client_id = client_id.as_str();
                "refresh-token-replay-detected: revoked token family"
            );
            oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_grant",
                "refresh token replay detected; token family revoked",
            )
        }
        Ok(RotateRefreshOutcome::InvalidGrant) => {
            log::debug!(client_id:% = client_id, reason = "invalid_grant"; "refresh token rejected");
            oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_grant",
                "invalid, expired, or revoked refresh_token",
            )
        }
        Err(err) => {
            log::warn!(error:% = err; "refresh token rotation failure");
            oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "refresh rotation failed",
            )
        }
    }
}

async fn maybe_mint_id_token(
    core: &AuthCore,
    sub: &str,
    client_id: &str,
    scopes: &[String],
    nonce: Option<&str>,
    now: u64,
) -> Result<Option<String>, Box<Response>> {
    if !scopes.iter().any(|s| s == OPENID_SCOPE) {
        return Ok(None);
    }
    let display_name = match core.identity_store.get_user_by_sub(sub).await {
        Ok(Some(user)) => user.display_name,
        Ok(None) => None,
        Err(err) => {
            log::warn!(error:% = err; "failed to load user profile for id_token");
            return Err(Box::new(oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to load user profile",
            )));
        }
    };
    let active = core.keyring.read().expect("keyring read lock").active_key();
    let minted = active
        .mint_id_token(IdTokenSpec {
            issuer: &core.config.issuer,
            client_id,
            sub,
            nonce,
            display_name: display_name.as_deref(),
            ttl_secs: core.config.id_token_ttl_secs,
            now,
        })
        .await;
    match minted {
        Ok(tok) => Ok(Some(tok)),
        Err(err) => {
            log::warn!(error:% = err; "failed to sign id_token");
            Err(Box::new(oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to sign id_token",
            )))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn issue_token_pair(
    core: &AuthCore,
    sub: &str,
    client_id: &str,
    scopes: &[String],
    nonce: Option<&str>,
    family_id: String,
    include_refresh: bool,
    now: u64,
) -> Response {
    let active = core.keyring.read().expect("keyring read lock").active_key();
    let access_token = match active
        .mint_access_token(TokenSpec {
            issuer: &core.config.issuer,
            audience: &core.config.audience,
            sub,
            client_id,
            scopes,
            ttl_secs: core.config.access_token_ttl_secs,
            now,
            act_sub: None,
            agent_id: None,
        })
        .await
    {
        Ok(tok) => tok,
        Err(err) => {
            log::warn!(error:% = err; "failed to sign access token");
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to sign access token",
            );
        }
    };

    let id_token = match maybe_mint_id_token(core, sub, client_id, scopes, nonce, now).await {
        Ok(tok) => tok,
        Err(resp) => return *resp,
    };

    let mut payload = json!({
        "access_token": access_token,
        "token_type": "Bearer",
        "expires_in": core.config.access_token_ttl_secs,
        "scope": scopes.join(" "),
    });
    if let Some(id_token) = id_token {
        payload["id_token"] = Value::String(id_token);
    }

    if include_refresh {
        let Ok(refresh_token) = random_token_b64() else {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to generate refresh token",
            );
        };
        let token_hash = sha256_hex(&refresh_token);
        let family = RefreshFamilyRecord {
            family_id,
            sub: sub.to_owned(),
            client_id: client_id.to_owned(),
            scopes: scopes.to_vec(),
            active_token_hash: token_hash.clone(),
            generation: 1,
            created_at: now,
            revoked: false,
            expires_at: now.saturating_add(core.config.refresh_token_ttl_secs),
        };
        if let Err(err) = core.store.create_refresh_family(family, &token_hash).await {
            log::warn!(error:% = err; "failed to store refresh family");
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to persist refresh token",
            );
        }
        payload["refresh_token"] = Value::String(refresh_token);
    }

    no_store_json(StatusCode::OK, payload)
}

async fn revoke(State(core): State<Arc<AuthCore>>, headers: HeaderMap, body: Bytes) -> Response {
    let form = match parse_form_body(&headers, &body) {
        Ok(f) => f,
        Err((code, desc)) => return oauth_error(StatusCode::BAD_REQUEST, code, desc),
    };
    let Some(token) = form.get("token").filter(|s| !s.is_empty()) else {
        return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", "missing token");
    };
    let Some(client_id) = form.get("client_id").filter(|s| !s.is_empty()) else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing client_id",
        );
    };
    if !core.config.clients.contains_key(client_id) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client",
            "unknown client_id",
        );
    }
    let token_hash = sha256_hex(token);
    if let Err(err) = core
        .store
        .revoke_by_refresh_token(&token_hash, client_id)
        .await
    {
        log::warn!(error:% = err; "token revocation store error");
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "revocation failed",
        );
    }
    no_store_json(StatusCode::OK, json!({ "revoked": true }))
}

async fn session_info(State(core): State<Arc<AuthCore>>, headers: HeaderMap) -> Response {
    let now = now_epoch_secs();
    let Some(session) =
        authenticate_browser_navigation(&core.config, &core.store, &headers, now).await
    else {
        return no_store_json(StatusCode::UNAUTHORIZED, json!({ "authenticated": false }));
    };
    no_store_json(
        StatusCode::OK,
        json!({
            "authenticated": true,
            "sub": session.sub,
            "expires_at": session.expires_at,
            "scopes": crate::config::DEFAULT_SCOPES,
        }),
    )
}

async fn list_sessions(State(core): State<Arc<AuthCore>>, headers: HeaderMap) -> Response {
    let now = now_epoch_secs();
    let sub = if headers.contains_key(header::AUTHORIZATION) {
        let Some(principal) = crate::authenticate_request(&core, &headers).await else {
            return oauth_error(
                StatusCode::UNAUTHORIZED,
                "login_required",
                "authenticated BFF session or Bearer token required",
            );
        };
        principal.sub
    } else {
        let Some(session) =
            authenticate_browser_navigation(&core.config, &core.store, &headers, now).await
        else {
            return oauth_error(
                StatusCode::UNAUTHORIZED,
                "login_required",
                "authenticated BFF session or Bearer token required",
            );
        };
        session.sub
    };

    let families = match core.store.list_active_refresh_families(&sub, now).await {
        Ok(f) => f,
        Err(err) => {
            log::warn!(error:% = err; "failed to list active refresh families");
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to list sessions",
            );
        }
    };
    let sessions = match core.store.list_active_session_pks(&sub, now).await {
        Ok(s) => s,
        Err(err) => {
            log::warn!(error:% = err; "failed to list active browser sessions");
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to list sessions",
            );
        }
    };

    let refresh_families: Vec<Value> = families
        .into_iter()
        .map(|f| {
            json!({
                "familyId": f.family_id,
                "clientId": f.client_id,
                "scopes": f.scopes,
                "generation": f.generation,
                "createdAt": f.created_at,
                "expiresAt": f.expires_at,
            })
        })
        .collect();

    no_store_json(
        StatusCode::OK,
        json!({
            "sub": sub,
            "refreshFamilies": refresh_families,
            "activeBrowserSessions": sessions.len(),
        }),
    )
}

async fn revoke_session_family(
    State(core): State<Arc<AuthCore>>,
    Path(family_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let Some(principal) = crate::authenticate_request(&core, &headers).await else {
        return oauth_error(
            StatusCode::UNAUTHORIZED,
            "login_required",
            "authenticated BFF session with valid Origin and CSRF token or Bearer token required",
        );
    };

    match core
        .store
        .revoke_family_for_sub(&family_id, &principal.sub)
        .await
    {
        Ok(RevokeFamilyOutcome::Revoked) => no_store_json(
            StatusCode::OK,
            json!({
                "revoked": true,
                "familyId": family_id,
            }),
        ),
        Ok(RevokeFamilyOutcome::NotFound) => oauth_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "refresh token family not found",
        ),
        Err(err) => {
            log::warn!(error:% = err; "failed to revoke refresh token family");
            oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to revoke refresh token family",
            )
        }
    }
}

async fn revoke_all_sessions(State(core): State<Arc<AuthCore>>, headers: HeaderMap) -> Response {
    let Some(principal) = crate::authenticate_request(&core, &headers).await else {
        return oauth_error(
            StatusCode::UNAUTHORIZED,
            "login_required",
            "authenticated BFF session with valid Origin and CSRF token or Bearer token required",
        );
    };
    let now = now_epoch_secs();
    let current_session_hash = if !headers.contains_key(header::AUTHORIZATION) {
        extract_cookie(&headers, &core.config.session_cookie_name).map(|sid| sha256_hex(&sid))
    } else {
        None
    };

    let outcome = match core
        .store
        .revoke_all_for_sub(&principal.sub, current_session_hash.as_deref(), now)
        .await
    {
        Ok(o) => o,
        Err(err) => {
            log::warn!(error:% = err; "failed to revoke all sessions");
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "failed to revoke sessions",
            );
        }
    };

    let mut resp = no_store_json(
        StatusCode::OK,
        json!({
            "revokedFamilies": outcome.revoked_families,
            "revokedBrowserSessions": outcome.revoked_browser_sessions,
        }),
    );
    if current_session_hash.is_some() {
        let clear_headers = clear_bff_session_headers(&core.config);
        for val in clear_headers.get_all(header::SET_COOKIE) {
            resp.headers_mut().append(header::SET_COOKIE, val.clone());
        }
    }
    resp
}

async fn logout(State(core): State<Arc<AuthCore>>, headers: HeaderMap) -> Response {
    let now = now_epoch_secs();
    let Some((_, session_hash)) =
        authenticate_bff_with_csrf(&core.config, &core.store, &headers, now).await
    else {
        return oauth_error(
            StatusCode::UNAUTHORIZED,
            "login_required",
            "authenticated BFF session with valid Origin and CSRF token required",
        );
    };
    if let Err(error) = core.store.delete_session(&session_hash).await {
        log::error!(error:%; "session deletion failed");
        return oauth_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "logout unavailable",
        );
    }
    let mut resp = no_store_json(StatusCode::OK, json!({ "logged_out": true }));
    let clear_headers = clear_bff_session_headers(&core.config);
    for val in clear_headers.get_all(header::SET_COOKIE) {
        resp.headers_mut().append(header::SET_COOKIE, val.clone());
    }
    resp
}

fn is_valid_pkce_challenge(challenge: &str) -> bool {
    (43..=128).contains(&challenge.len())
        && challenge
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn is_valid_pkce_verifier(verifier: &str) -> bool {
    (43..=128).contains(&verifier.len())
        && verifier
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
}

fn generate_user_code() -> anyhow::Result<(String, String)> {
    const ALPHABET: &[u8] = b"BCDFGHJKLMNPQRSTVWXZ";
    let mut raw = [0u8; 8];
    getrandom::fill(&mut raw).map_err(|e| anyhow::anyhow!("csprng failure: {e}"))?;
    let mut chars = String::with_capacity(8);
    for b in raw {
        let idx = (b as usize) % ALPHABET.len();
        chars.push(ALPHABET[idx] as char);
    }
    let display = format!("{}-{}", &chars[..4], &chars[4..]);
    Ok((display, chars))
}

fn normalize_user_code(raw: &str) -> Option<String> {
    let norm: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if norm.len() == 8 { Some(norm) } else { None }
}
