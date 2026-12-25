use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey};
use p256::pkcs8::EncodePrivateKey;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
#[cfg(feature = "it-dynamodb")]
use tessera_auth::AUTH_SUB_GSI_NAME;
use tessera_auth::{
    ACTOR_SCOPE, Auth, AuthConfig, DEFAULT_SCOPES, PUBLIC_SCOPES, ensure_auth_table, test_auth,
    test_auth_config, test_token,
};
use tower::ServiceExt;

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn gen_pem_from_seed(seed: [u8; 32]) -> String {
    SigningKey::from_bytes(&seed.into())
        .unwrap()
        .to_pkcs8_pem(Default::default())
        .unwrap()
        .to_string()
}

fn pkce_pair(verifier: &str) -> (String, String) {
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    (verifier.to_owned(), challenge)
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    headers: HeaderMap,
    body: Body,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .body(body)
        .unwrap();
    *req.headers_mut() = headers;
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let resp_headers = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    (status, resp_headers, bytes.to_vec())
}

async fn json_body(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("valid JSON response body")
}

fn form_body(pairs: &[(&str, &str)]) -> (HeaderMap, Body) {
    let encoded: String = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    (h, Body::from(encoded))
}

fn extract_cookies_from_set_cookie(headers: &HeaderMap) -> HashMap<String, String> {
    let mut cookies = HashMap::new();
    for val in headers.get_all(header::SET_COOKIE) {
        let raw = val.to_str().unwrap();
        let first_pair = raw.split(';').next().unwrap().trim();
        if let Some((k, v)) = first_pair.split_once('=') {
            cookies.insert(k.to_owned(), v.to_owned());
        }
    }
    cookies
}

fn bff_headers(set_cookie_headers: &HeaderMap, origin: &str) -> HeaderMap {
    let cookies = extract_cookies_from_set_cookie(set_cookie_headers);
    let sess = cookies.get("tessera_session").unwrap();
    let csrf = cookies.get("tessera_csrf").unwrap();
    let mut h = HeaderMap::new();
    h.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("tessera_session={sess}; tessera_csrf={csrf}")).unwrap(),
    );
    h.insert("x-csrf-token", HeaderValue::from_str(csrf).unwrap());
    h.insert(header::ORIGIN, HeaderValue::from_str(origin).unwrap());
    h
}

struct CustomJwt<'a> {
    seed: [u8; 32],
    alg: &'a str,
    kid: Option<&'a str>,
    iss: &'a str,
    aud: &'a str,
    sub: &'a str,
    client_id: &'a str,
    exp: u64,
    nbf: Option<u64>,
    scope: &'a str,
}

fn mint_custom_jwt(spec: CustomJwt<'_>) -> String {
    let mut header_obj = json!({ "alg": spec.alg, "typ": "at+jwt" });
    if let Some(k) = spec.kid {
        header_obj["kid"] = Value::String(k.to_owned());
    }
    let mut claims_obj = json!({
        "iss": spec.iss,
        "aud": spec.aud,
        "sub": spec.sub,
        "client_id": spec.client_id,
        "exp": spec.exp,
        "scope": spec.scope,
    });
    if let Some(n) = spec.nbf {
        claims_obj["nbf"] = json!(n);
    }
    let h_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header_obj).unwrap());
    let c_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims_obj).unwrap());
    let input = format!("{h_b64}.{c_b64}");
    let sig_b64 = if spec.alg == "none" {
        String::new()
    } else {
        let sk = SigningKey::from_bytes(&spec.seed.into()).unwrap();
        let sig: Signature = sk.sign(input.as_bytes());
        URL_SAFE_NO_PAD.encode(sig.to_bytes())
    };
    format!("{input}.{sig_b64}")
}

#[tokio::test]
async fn test_support_token_verifies_in_test_auth() {
    let auth = test_auth();
    let token = test_token("user-123", "tessera-cli", "prompts:write tasks:read");
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    let principal = auth.authenticate(&headers).await.expect("valid test token");
    assert_eq!(principal.sub, "user-123");
    assert_eq!(principal.client_id, "tessera-cli");
    assert!(principal.has_scope("prompts:write"));
    assert!(principal.has_scope("tasks:read"));
    headers.append(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer other"),
    );
    assert!(auth.authenticate(&headers).await.is_none());
    assert!(!principal.has_scope("actor"));
}

#[test]
fn oauth_clients_cannot_share_the_bff_owner_namespace() {
    let mut config = test_auth_config();
    config.clients[0].client_id = "bff-session".into();
    assert!(Auth::memory(config).is_err());
}

#[tokio::test]
async fn discovery_and_jwks_advertise_oauth21_surface() {
    let auth = test_auth();
    let app = auth.router();

    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/.well-known/oauth-authorization-server",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let meta = json_body(&bytes).await;
    assert_eq!(meta["issuer"], "https://tessera.test");
    assert_eq!(meta["code_challenge_methods_supported"], json!(["S256"]));
    let grants = meta["grant_types_supported"].as_array().unwrap();
    assert!(grants.contains(&json!("authorization_code")));
    assert!(grants.contains(&json!("refresh_token")));
    assert!(grants.contains(&json!("urn:ietf:params:oauth:grant-type:device_code")));
    assert!(!grants.contains(&json!("password")));
    assert!(!grants.contains(&json!("client_credentials")));
    assert_eq!(meta["scopes_supported"], json!(PUBLIC_SCOPES));
    assert_eq!(meta["authorization_response_iss_parameter_supported"], true);

    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/.well-known/oauth-protected-resource",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pr = json_body(&bytes).await;
    assert_eq!(pr["authorization_servers"], json!(["https://tessera.test"]));

    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/.well-known/jwks.json",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let jwks = json_body(&bytes).await;
    let keys = jwks["keys"].as_array().unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0]["kty"], "EC");
    assert_eq!(keys[0]["crv"], "P-256");
    assert_eq!(keys[0]["alg"], "ES256");
    assert_eq!(keys[0]["kid"], "test-key-1");
    assert_eq!(
        URL_SAFE_NO_PAD
            .decode(keys[0]["x"].as_str().unwrap())
            .unwrap()
            .len(),
        32
    );
    assert_eq!(
        URL_SAFE_NO_PAD
            .decode(keys[0]["y"].as_str().unwrap())
            .unwrap()
            .len(),
        32
    );
}

#[test]
fn config_redacts_secrets_in_debug_and_validates_invariants() {
    let raw_json = json!({
        "origin": "https://auth.tessera.example/",
        "rpId": "auth.tessera.example",
        "mailUrl": "https://mail.tessera.example/send",
        "mailToken": "super-secret-mail-bearer-999",
        "table": "tessera-auth-prod",
        "cookieSecret": "0123456789abcdef0123456789abcdef",
        "signingKeys": [
            {
                "kid": "k1",
                "privateKeyPem": gen_pem_from_seed([0x11; 32]),
                "active": true
            }
        ],
        "clients": [
            {
                "clientId": "web",
                "redirectUris": ["https://auth.tessera.example/cb"],
                "allowedGrants": ["authorization_code", "refresh_token"],
                "allowedScopes": ["prompts:write", "tasks:read"]
            }
        ]
    });

    let cfg: AuthConfig = serde_json::from_value(raw_json).expect("deserialize AuthConfig");
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("super-secret-mail-bearer-999"));
    assert!(!dbg.contains("BEGIN PRIVATE KEY"));
    assert!(!dbg.contains("0123456789abcdef0123456789abcdef"));
    assert!(dbg.contains("[REDACTED]"));

    assert!(Auth::memory(cfg.clone()).is_ok());

    let mut bad_redirect = cfg.clone();
    bad_redirect.clients[0].redirect_uris = vec!["http://evil.example/cb".to_owned()];
    assert!(Auth::memory(bad_redirect).is_err());

    let mut bad_scope = cfg.clone();
    bad_scope.clients[0].allowed_scopes = vec!["admin:root".to_owned()];
    assert!(Auth::memory(bad_scope).is_err());

    let mut empty_keys = cfg;
    empty_keys.signing_keys.clear();
    assert!(Auth::memory(empty_keys).is_err());
}

#[tokio::test]
async fn pkce_authorization_code_flow_and_abuse_cases() {
    let auth = test_auth();
    let app = auth.router();
    let session_headers = auth.issue_session("user-alice").await.unwrap();
    let cookies = extract_cookies_from_set_cookie(&session_headers);
    let sess_cookie = format!("tessera_session={}", cookies["tessera_session"]);

    let (verifier, challenge) = pkce_pair("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk");

    // 1. Unauthenticated /oauth/authorize fails closed (401 JSON or 302 login for HTML).
    let authz_path = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-cli&redirect_uri={}&code_challenge={challenge}&code_challenge_method=S256&state=xyz",
        url::form_urlencoded::byte_serialize(b"http://127.0.0.1:49152/callback")
            .collect::<String>()
    );
    let (status, _, _) = send(
        &app,
        Method::GET,
        &authz_path,
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let mut html_headers = HeaderMap::new();
    html_headers.insert(header::ACCEPT, HeaderValue::from_static("text/html"));
    let (status, resp_h, _) =
        send(&app, Method::GET, &authz_path, html_headers, Body::empty()).await;
    assert_eq!(status, StatusCode::FOUND);
    assert!(
        resp_h
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("https://tessera.test/login?next=")
    );

    // 2. Open redirect / unknown redirect_uri returns 400 directly, never 302.
    let mut authed_get = HeaderMap::new();
    authed_get.insert(header::COOKIE, HeaderValue::from_str(&sess_cookie).unwrap());
    let evil_path = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-cli&redirect_uri=https://evil.example/steal&code_challenge={challenge}&code_challenge_method=S256"
    );
    let (status, resp_h, _) = send(
        &app,
        Method::GET,
        &evil_path,
        authed_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(resp_h.get(header::LOCATION).is_none());

    // 3. Reject PKCE plain downgrade via error redirect.
    let plain_path = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-cli&redirect_uri={}&code_challenge={challenge}&code_challenge_method=plain&state=s1",
        url::form_urlencoded::byte_serialize(b"http://127.0.0.1:49152/callback")
            .collect::<String>()
    );
    let (status, resp_h, _) = send(
        &app,
        Method::GET,
        &plain_path,
        authed_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::FOUND);
    let loc = resp_h.get(header::LOCATION).unwrap().to_str().unwrap();
    assert!(loc.contains("error=invalid_request"));
    assert!(loc.contains("state=s1"));
    assert!(loc.contains("iss=https%3A%2F%2Ftessera.test"));

    // 4. Reject actor scope for client without actor allowance.
    let actor_web_path = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-web&redirect_uri={}&code_challenge={challenge}&code_challenge_method=S256&scope=prompts:write%20actor",
        url::form_urlencoded::byte_serialize(b"https://tessera.test/callback").collect::<String>()
    );
    let (status, resp_h, _) = send(
        &app,
        Method::GET,
        &actor_web_path,
        authed_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::FOUND);
    assert!(
        resp_h
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("error=invalid_scope")
    );

    // 5. Happy path with omitted scope -> defaults exclude `actor`.
    let (status, resp_h, _) = send(
        &app,
        Method::GET,
        &authz_path,
        authed_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::FOUND);
    let loc = resp_h.get(header::LOCATION).unwrap().to_str().unwrap();
    let parsed = url::Url::parse(loc).unwrap();
    let qp: HashMap<_, _> = parsed.query_pairs().into_owned().collect();
    assert_eq!(qp.get("state").map(String::as_str), Some("xyz"));
    assert_eq!(
        qp.get("iss").map(String::as_str),
        Some("https://tessera.test")
    );
    let code = qp.get("code").unwrap().clone();

    // 6. Exchange with wrong redirect_uri port fails and consumes/invalidates the code.
    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("client_id", "tessera-cli"),
        ("redirect_uri", "http://127.0.0.1:9999/callback"),
        ("code_verifier", &verifier),
    ]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Re-issue a fresh code and exchange properly.
    let (status, resp_h, _) = send(
        &app,
        Method::GET,
        &authz_path,
        authed_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::FOUND);
    let code2 = url::Url::parse(resp_h.get(header::LOCATION).unwrap().to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "code")
        .unwrap()
        .1
        .into_owned();

    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code2),
        ("client_id", "tessera-cli"),
        ("redirect_uri", "http://127.0.0.1:49152/callback"),
        ("code_verifier", &verifier),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let tok = json_body(&bytes).await;
    let access_token = tok["access_token"].as_str().unwrap();
    let refresh_token = tok["refresh_token"].as_str().unwrap().to_owned();

    let mut bearer = HeaderMap::new();
    bearer.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {access_token}")).unwrap(),
    );
    let principal = auth.authenticate(&bearer).await.unwrap();
    assert_eq!(principal.sub, "user-alice");
    assert_eq!(principal.client_id, "tessera-cli");
    assert!(principal.has_scope("prompts:write"));
    assert!(!principal.has_scope(ACTOR_SCOPE));

    // 7. Auth code replay fails AND revokes the issued refresh token family.
    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code2),
        ("client_id", "tessera-cli"),
        ("redirect_uri", "http://127.0.0.1:49152/callback"),
        ("code_verifier", &verifier),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_grant");

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &refresh_token),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_grant");

    // 8. Explicit actor scope works when allowed client requests it.
    let actor_cli_path = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-cli&redirect_uri={}&code_challenge={challenge}&code_challenge_method=S256&scope=prompts:write%20actor",
        url::form_urlencoded::byte_serialize(b"http://127.0.0.1:49152/callback")
            .collect::<String>()
    );
    let (status, resp_h, _) = send(
        &app,
        Method::GET,
        &actor_cli_path,
        authed_get,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::FOUND);
    let code_actor = url::Url::parse(resp_h.get(header::LOCATION).unwrap().to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "code")
        .unwrap()
        .1
        .into_owned();
    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code_actor),
        ("client_id", "tessera-cli"),
        ("redirect_uri", "http://127.0.0.1:49152/callback"),
        ("code_verifier", &verifier),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let tok = json_body(&bytes).await;
    let mut bearer = HeaderMap::new();
    bearer.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {}", tok["access_token"].as_str().unwrap()))
            .unwrap(),
    );
    let p_actor = auth.authenticate(&bearer).await.unwrap();
    assert!(p_actor.has_scope("actor"));
    assert!(p_actor.has_scope("prompts:write"));
    assert!(!p_actor.has_scope("tasks:read"));
}

#[tokio::test]
async fn device_authorization_grant_flow_and_abuse_cases() {
    let mut cfg = test_auth_config();
    cfg.device_poll_interval_secs = 5;
    let auth = Auth::memory(cfg).unwrap();
    let app = auth.router();

    // 1. Start device authorization.
    let (h, b) = form_body(&[
        ("client_id", "tessera-cli"),
        ("scope", "prompts:write tasks:read"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/device_authorization", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let dev = json_body(&bytes).await;
    let device_code = dev["device_code"].as_str().unwrap().to_owned();
    let user_code = dev["user_code"].as_str().unwrap().to_owned();
    assert_eq!(dev["interval"], 5);

    // 2. First poll -> authorization_pending; immediate second poll -> slow_down.
    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", &device_code),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "authorization_pending");

    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", &device_code),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "slow_down");

    // 3. Unauthenticated or CSRF-less verification fails.
    let mut no_auth_json = HeaderMap::new();
    no_auth_json.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let (status, _, _) = send(
        &app,
        Method::POST,
        "/oauth/device/verify",
        no_auth_json,
        Body::from(json!({ "user_code": user_code }).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 4. Logged-in user approves using normalized lowercase code without hyphen.
    let session_headers = auth.issue_session("user-bob").await.unwrap();
    let mut verify_headers = bff_headers(&session_headers, "https://tessera.test");
    verify_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let norm_input = user_code.replace('-', "").to_ascii_lowercase();
    let (status, _, bytes) = send(
        &app,
        Method::POST,
        "/oauth/device/verify",
        verify_headers.clone(),
        Body::from(json!({ "user_code": norm_input }).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json_body(&bytes).await["status"], "approved");

    // Second approval with same user_code fails.
    let (status, _, _) = send(
        &app,
        Method::POST,
        "/oauth/device/verify",
        verify_headers,
        Body::from(json!({ "user_code": user_code }).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 5. Wrong client_id poll fails.
    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", &device_code),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 6. Real client_id poll succeeds once, then subsequent poll fails.
    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", &device_code),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let tok = json_body(&bytes).await;
    let mut bearer = HeaderMap::new();
    bearer.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {}", tok["access_token"].as_str().unwrap()))
            .unwrap(),
    );
    let p = auth.authenticate(&bearer).await.unwrap();
    assert_eq!(p.sub, "user-bob");
    assert!(p.has_scope("prompts:write"));
    assert!(p.has_scope("tasks:read"));

    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", &device_code),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_grant");

    // 7. Denial path yields access_denied.
    let (h, b) = form_body(&[("client_id", "tessera-cli")]);
    let (_, _, bytes) = send(&app, Method::POST, "/oauth/device_authorization", h, b).await;
    let dev2 = json_body(&bytes).await;
    let mut deny_headers = bff_headers(&session_headers, "https://tessera.test");
    deny_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let (status, _, _) = send(
        &app,
        Method::POST,
        "/oauth/device/verify",
        deny_headers,
        Body::from(
            json!({ "user_code": dev2["user_code"].as_str().unwrap(), "approve": false })
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", dev2["device_code"].as_str().unwrap()),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "access_denied");
}

#[tokio::test]
async fn refresh_rotation_scope_narrowing_and_replay_family_revocation() {
    let auth = test_auth();
    let app = auth.router();
    let session_headers = auth.issue_session("user-carol").await.unwrap();
    let cookies = extract_cookies_from_set_cookie(&session_headers);
    let mut authed = HeaderMap::new();
    authed.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("tessera_session={}", cookies["tessera_session"])).unwrap(),
    );

    let (verifier, challenge) = pkce_pair("verifier-for-refresh-rotation-test-0123456789abcdef");
    let authz = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-web&redirect_uri={}&code_challenge={challenge}&code_challenge_method=S256&scope=prompts:write%20tasks:read",
        url::form_urlencoded::byte_serialize(b"https://tessera.test/callback").collect::<String>()
    );
    let (_, resp_h, _) = send(&app, Method::GET, &authz, authed, Body::empty()).await;
    let code = url::Url::parse(resp_h.get(header::LOCATION).unwrap().to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "code")
        .unwrap()
        .1
        .into_owned();

    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_verifier", &verifier),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let r1 = json_body(&bytes).await["refresh_token"]
        .as_str()
        .unwrap()
        .to_owned();

    // Scope escalation attempt fails without consuming r1.
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &r1),
        ("client_id", "tessera-web"),
        ("scope", "prompts:write actor"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_scope");

    // Narrowing scope succeeds and rotates r1 -> r2.
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &r1),
        ("client_id", "tessera-web"),
        ("scope", "tasks:read"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let tok2 = json_body(&bytes).await;
    let r2 = tok2["refresh_token"].as_str().unwrap().to_owned();
    assert_ne!(r1, r2);
    assert_eq!(tok2["scope"], "tasks:read");

    // Replay old r1 -> revokes entire family!
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &r1),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_grant");

    // Legitimate r2 is now revoked too!
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &r2),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_grant");
}

#[tokio::test]
async fn rejects_password_and_client_credentials_grants() {
    let auth = test_auth();
    let app = auth.router();

    for grant in ["password", "client_credentials", "implicit"] {
        let (h, b) = form_body(&[("grant_type", grant), ("client_id", "tessera-cli")]);
        let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json_body(&bytes).await["error"], "unsupported_grant_type");
    }
}

#[tokio::test]
async fn stateless_p256_jwt_verification_and_key_rotation_no_db() {
    // Point DynamoDB client to an unreachable local port (1) to prove Bearer
    // JWT verification never touches DynamoDB.
    let sdk_cfg = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
            "test", "test", None, None, "test",
        ))
        .endpoint_url("http://127.0.0.1:1")
        .load()
        .await;
    let ddb = aws_sdk_dynamodb::Client::new(&sdk_cfg);

    let cfg = test_auth_config();
    let auth = Auth::new(cfg, ddb).expect("sync Auth::new");
    let app = auth.router();

    let now = now_secs();
    let t1 = test_token("user-jwt", "tessera-cli", "prompts:write");
    let mut h1 = HeaderMap::new();
    h1.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {t1}")).unwrap(),
    );
    let p1 = auth.authenticate(&h1).await.expect("stateless verify t1");
    assert_eq!(p1.sub, "user-jwt");

    // Reject alg=none, wrong kid, wrong iss, wrong aud, expired, future nbf.
    let base = || CustomJwt {
        seed: [0x42; 32],
        alg: "ES256",
        kid: Some("test-key-1"),
        iss: "https://tessera.test",
        aud: "https://tessera.test",
        sub: "u",
        client_id: "c",
        exp: now + 60,
        nbf: None,
        scope: "prompts:write",
    };
    let bad_tokens = [
        mint_custom_jwt(CustomJwt {
            alg: "none",
            ..base()
        }),
        mint_custom_jwt(CustomJwt {
            alg: "HS256",
            ..base()
        }),
        mint_custom_jwt(CustomJwt {
            kid: None,
            ..base()
        }),
        mint_custom_jwt(CustomJwt {
            kid: Some("unknown-kid"),
            ..base()
        }),
        mint_custom_jwt(CustomJwt {
            iss: "https://evil.test",
            ..base()
        }),
        mint_custom_jwt(CustomJwt {
            aud: "https://other-aud.test",
            ..base()
        }),
        mint_custom_jwt(CustomJwt {
            exp: now - 1,
            ..base()
        }),
        mint_custom_jwt(CustomJwt {
            exp: now + 600,
            nbf: Some(now + 120),
            ..base()
        }),
    ];

    for bad in bad_tokens {
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {bad}")).unwrap(),
        );
        assert!(auth.authenticate(&h).await.is_none());
    }

    // Rotate signing key to key-2.
    let key2_pem = gen_pem_from_seed([0x77; 32]);
    auth.rotate_signing_key("key-2", &key2_pem).unwrap();
    assert_eq!(auth.active_kid(), "key-2");

    let t2 = mint_custom_jwt(CustomJwt {
        seed: [0x77; 32],
        alg: "ES256",
        kid: Some("key-2"),
        iss: "https://tessera.test",
        aud: "https://tessera.test",
        sub: "user-k2",
        client_id: "tessera-cli",
        exp: now + 300,
        nbf: None,
        scope: "tasks:read",
    });
    let mut h2 = HeaderMap::new();
    h2.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {t2}")).unwrap(),
    );

    // During rotation, both t1 and t2 verify and JWKS exposes both kids.
    assert!(auth.authenticate(&h1).await.is_some());
    assert!(auth.authenticate(&h2).await.is_some());
    let (_, _, bytes) = send(
        &app,
        Method::GET,
        "/.well-known/jwks.json",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    let jwks = json_body(&bytes).await;
    let kids: Vec<&str> = jwks["keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k["kid"].as_str().unwrap())
        .collect();
    assert_eq!(kids, vec!["test-key-1", "key-2"]);

    // Retire key-1: t1 stops verifying immediately, t2 still verifies.
    auth.retire_verifying_key("test-key-1").unwrap();
    assert!(auth.authenticate(&h1).await.is_none());
    assert!(auth.authenticate(&h2).await.is_some());
}

#[tokio::test]
async fn bff_cookie_session_csrf_origin_and_no_privilege_escalation() {
    let auth = test_auth();
    let app = auth.router();
    let set_cookies = auth.issue_session("user-bff").await.unwrap();

    let raw_set_cookies: Vec<String> = set_cookies
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap().to_owned())
        .collect();
    assert_eq!(raw_set_cookies.len(), 2);
    let sess_line = raw_set_cookies
        .iter()
        .find(|s| s.starts_with("tessera_session="))
        .unwrap();
    assert!(sess_line.contains("HttpOnly"));
    assert!(sess_line.contains("SameSite=Lax"));
    assert!(sess_line.contains("Secure"));
    let csrf_line = raw_set_cookies
        .iter()
        .find(|s| s.starts_with("tessera_csrf="))
        .unwrap();
    assert!(!csrf_line.contains("HttpOnly"));
    assert!(csrf_line.contains("SameSite=Lax"));

    // Valid BFF headers authenticate with default scopes (never `actor`).
    let good = bff_headers(&set_cookies, "https://tessera.test");
    let principal = auth.authenticate(&good).await.expect("valid BFF auth");
    assert_eq!(principal.sub, "user-bff");
    for s in DEFAULT_SCOPES {
        assert!(principal.has_scope(s));
    }
    assert!(!principal.has_scope(ACTOR_SCOPE));

    // Referer fallback works when Origin omitted, unless Sec-Fetch-Site is cross-site.
    let mut referer_only = good.clone();
    referer_only.remove(header::ORIGIN);
    referer_only.insert(
        header::REFERER,
        HeaderValue::from_static("https://tessera.test/app"),
    );
    assert!(auth.authenticate(&referer_only).await.is_some());

    let mut cross_site = referer_only.clone();
    cross_site.insert("sec-fetch-site", HeaderValue::from_static("cross-site"));
    assert!(auth.authenticate(&cross_site).await.is_none());

    // Missing Origin + Referer rejected.
    let mut no_origin = good.clone();
    no_origin.remove(header::ORIGIN);
    assert!(auth.authenticate(&no_origin).await.is_none());

    // Wrong Origin rejected.
    let mut evil_origin = good.clone();
    evil_origin.insert(
        header::ORIGIN,
        HeaderValue::from_static("https://evil.test"),
    );
    assert!(auth.authenticate(&evil_origin).await.is_none());

    // Missing or mismatched X-CSRF-Token rejected.
    let mut missing_csrf = good.clone();
    missing_csrf.remove("x-csrf-token");
    assert!(auth.authenticate(&missing_csrf).await.is_none());

    let mut wrong_csrf = good.clone();
    wrong_csrf.insert("x-csrf-token", HeaderValue::from_static("forged-token"));
    assert!(auth.authenticate(&wrong_csrf).await.is_none());

    // Cookie-tossed forged CSRF cookie + matching header rejected by server-side binding!
    let cookies = extract_cookies_from_set_cookie(&set_cookies);
    let mut tossed = HeaderMap::new();
    tossed.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!(
            "tessera_session={}; tessera_csrf=attacker-csrf",
            cookies["tessera_session"]
        ))
        .unwrap(),
    );
    tossed.insert("x-csrf-token", HeaderValue::from_static("attacker-csrf"));
    tossed.insert(
        header::ORIGIN,
        HeaderValue::from_static("https://tessera.test"),
    );
    assert!(auth.authenticate(&tossed).await.is_none());

    // Bad Bearer alongside valid BFF cookies must fail closed (no fallback).
    let mut confused = good.clone();
    confused.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer invalid.jwt.token"),
    );
    assert!(auth.authenticate(&confused).await.is_none());

    // Logout revokes session.
    let (status, clear_h, _) = send(
        &app,
        Method::POST,
        "/oauth/logout",
        good.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let cleared = extract_cookies_from_set_cookie(&clear_h);
    assert_eq!(cleared.get("tessera_session").map(String::as_str), Some(""));
    assert!(auth.authenticate(&good).await.is_none());
}

#[tokio::test]
async fn session_info_post_authorize_revoke_and_concurrent_races() {
    let auth = test_auth();
    let app = auth.router();

    // Unauthenticated /oauth/session returns 401.
    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/oauth/session",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(json_body(&bytes).await["authenticated"], false);

    let set_cookies = auth.issue_session("user-race").await.unwrap();
    let cookies = extract_cookies_from_set_cookie(&set_cookies);
    let mut sess_get = HeaderMap::new();
    sess_get.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("tessera_session={}", cookies["tessera_session"])).unwrap(),
    );
    let (status, _, bytes) =
        send(&app, Method::GET, "/oauth/session", sess_get, Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    let info = json_body(&bytes).await;
    assert_eq!(info["authenticated"], true);
    assert_eq!(info["sub"], "user-race");
    assert!(!info["scopes"].as_array().unwrap().contains(&json!("actor")));

    // POST /oauth/authorize rejects missing CSRF/Origin and accepts valid BFF headers.
    let (verifier, challenge) = pkce_pair("concurrent-race-verifier-0123456789abcdef012345");
    let (mut bad_h, bad_b) = form_body(&[
        ("response_type", "code"),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_challenge", &challenge),
        ("code_challenge_method", "S256"),
    ]);
    bad_h.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("tessera_session={}", cookies["tessera_session"])).unwrap(),
    );
    let (status, _, _) = send(&app, Method::POST, "/oauth/authorize", bad_h, bad_b).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (mut post_h, post_b) = form_body(&[
        ("response_type", "code"),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_challenge", &challenge),
        ("code_challenge_method", "S256"),
    ]);
    for (k, v) in bff_headers(&set_cookies, "https://tessera.test") {
        if let Some(name) = k {
            post_h.insert(name, v);
        }
    }
    let (status, resp_h, _) = send(&app, Method::POST, "/oauth/authorize", post_h, post_b).await;
    assert_eq!(status, StatusCode::FOUND);
    let code = url::Url::parse(resp_h.get(header::LOCATION).unwrap().to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "code")
        .unwrap()
        .1
        .into_owned();

    // Concurrent auth code exchange: exactly one wins, second fails with invalid_grant and revokes family.
    let (h1, b1) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_verifier", &verifier),
    ]);
    let (h2, b2) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_verifier", &verifier),
    ]);
    let (r1, r2) = tokio::join!(
        send(&app, Method::POST, "/oauth/token", h1, b1),
        send(&app, Method::POST, "/oauth/token", h2, b2),
    );
    let ok_count = [r1.0, r2.0]
        .into_iter()
        .filter(|s| *s == StatusCode::OK)
        .count();
    assert_eq!(ok_count, 1);

    // Concurrent device code poll after approval: exactly one wins.
    let (h, b) = form_body(&[("client_id", "tessera-cli")]);
    let (_, _, dev_bytes) = send(&app, Method::POST, "/oauth/device_authorization", h, b).await;
    let dev = json_body(&dev_bytes).await;
    let mut vh = bff_headers(&set_cookies, "https://tessera.test");
    vh.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let (status, _, _) = send(
        &app,
        Method::POST,
        "/oauth/device/verify",
        vh,
        Body::from(json!({ "user_code": dev["user_code"].as_str().unwrap() }).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (dh1, db1) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", dev["device_code"].as_str().unwrap()),
        ("client_id", "tessera-cli"),
    ]);
    let (dh2, db2) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", dev["device_code"].as_str().unwrap()),
        ("client_id", "tessera-cli"),
    ]);
    let (dr1, dr2) = tokio::join!(
        send(&app, Method::POST, "/oauth/token", dh1, db1),
        send(&app, Method::POST, "/oauth/token", dh2, db2),
    );
    let dev_ok = [dr1, dr2]
        .into_iter()
        .filter(|(s, _, _)| *s == StatusCode::OK)
        .collect::<Vec<_>>();
    assert_eq!(dev_ok.len(), 1);
    let refresh_tok = json_body(&dev_ok[0].2).await["refresh_token"]
        .as_str()
        .unwrap()
        .to_owned();

    // POST /oauth/revoke revokes the refresh token family.
    let (rh, rb) = form_body(&[("token", &refresh_tok), ("client_id", "tessera-cli")]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/revoke", rh, rb).await;
    assert_eq!(status, StatusCode::OK);

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &refresh_tok),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_grant");
}

async fn issue_refresh_family_via_pkce(
    app: &Router,
    session_headers: &HeaderMap,
    client_id: &str,
    redirect_uri: &str,
    verifier: &str,
) -> (String, String) {
    let cookies = extract_cookies_from_set_cookie(session_headers);
    let mut authed = HeaderMap::new();
    authed.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("tessera_session={}", cookies["tessera_session"])).unwrap(),
    );
    let (_, challenge) = pkce_pair(verifier);
    let authz = format!(
        "/oauth/authorize?response_type=code&client_id={client_id}&redirect_uri={}&code_challenge={challenge}&code_challenge_method=S256",
        url::form_urlencoded::byte_serialize(redirect_uri.as_bytes()).collect::<String>()
    );
    let (status, resp_h, _) = send(app, Method::GET, &authz, authed, Body::empty()).await;
    assert_eq!(status, StatusCode::FOUND);
    let code = url::Url::parse(resp_h.get(header::LOCATION).unwrap().to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "code")
        .unwrap()
        .1
        .into_owned();
    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("client_id", client_id),
        ("redirect_uri", redirect_uri),
        ("code_verifier", verifier),
    ]);
    let (status, _, bytes) = send(app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let tok = json_body(&bytes).await;
    (
        tok["access_token"].as_str().unwrap().to_owned(),
        tok["refresh_token"].as_str().unwrap().to_owned(),
    )
}

#[tokio::test]
async fn per_user_sessions_list_revoke_and_revoke_all_hermetic() {
    let auth = test_auth();
    let app = auth.router();

    // Unauthenticated GET /oauth/sessions returns 401.
    let (status, _, _) = send(
        &app,
        Method::GET,
        "/oauth/sessions",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Alice & Bob each get 2 BFF sessions and 2 refresh families.
    let alice_s1 = auth.issue_session("user-alice").await.unwrap();
    let alice_s2 = auth.issue_session("user-alice").await.unwrap();
    let bob_s1 = auth.issue_session("user-bob").await.unwrap();
    let bob_s2 = auth.issue_session("user-bob").await.unwrap();

    let (alice_access1, alice_r1) = issue_refresh_family_via_pkce(
        &app,
        &alice_s1,
        "tessera-web",
        "https://tessera.test/callback",
        "alice-verifier-one-0123456789abcdefghijklmnopqrstuvwxyz",
    )
    .await;
    let (_alice_access2, alice_r2) = issue_refresh_family_via_pkce(
        &app,
        &alice_s2,
        "tessera-cli",
        "http://127.0.0.1:49152/callback",
        "alice-verifier-two-0123456789abcdefghijklmnopqrstuvwxyz",
    )
    .await;
    let (bob_access1, bob_r1) = issue_refresh_family_via_pkce(
        &app,
        &bob_s1,
        "tessera-web",
        "https://tessera.test/callback",
        "bob-verifier-one-0123456789abcdefghijklmnopqrstuvwxyz",
    )
    .await;
    let (_bob_access2, bob_r2) = issue_refresh_family_via_pkce(
        &app,
        &bob_s2,
        "tessera-cli",
        "http://127.0.0.1:49153/callback",
        "bob-verifier-two-0123456789abcdefghijklmnopqrstuvwxyz",
    )
    .await;

    // GET /oauth/sessions works with BFF cookie (no CSRF needed for GET).
    let alice_cookies = extract_cookies_from_set_cookie(&alice_s1);
    let mut alice_get = HeaderMap::new();
    alice_get.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!(
            "tessera_session={}",
            alice_cookies["tessera_session"]
        ))
        .unwrap(),
    );
    let (status, resp_h, bytes) = send(
        &app,
        Method::GET,
        "/oauth/sessions",
        alice_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        resp_h
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("no-store")
    );
    let raw_text = String::from_utf8(bytes.clone()).unwrap();
    assert!(!raw_text.contains("active_token_hash"));
    assert!(!raw_text.contains("activeTokenHash"));
    assert!(!raw_text.contains("csrf_hash"));
    assert!(!raw_text.contains("csrfHash"));
    assert!(!raw_text.contains("session_hash"));
    assert!(!raw_text.contains(&alice_r1));
    assert!(!raw_text.contains(&alice_r2));

    let alice_listing = json_body(&bytes).await;
    assert_eq!(alice_listing["sub"], "user-alice");
    assert_eq!(alice_listing["activeBrowserSessions"], 2);
    let alice_fams = alice_listing["refreshFamilies"].as_array().unwrap();
    assert_eq!(alice_fams.len(), 2);
    for fam in alice_fams {
        assert!(fam["createdAt"].as_u64().unwrap() > 0);
        assert!(fam["expiresAt"].as_u64().unwrap() >= fam["createdAt"].as_u64().unwrap());
        assert_eq!(fam["generation"], 1);
    }

    // Invalid Bearer alongside valid BFF cookie fails closed (no fallback).
    let mut bad_bearer_with_cookie = alice_get.clone();
    bad_bearer_with_cookie.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer not-a-real-jwt"),
    );
    let (status, _, _) = send(
        &app,
        Method::GET,
        "/oauth/sessions",
        bad_bearer_with_cookie,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // GET /oauth/sessions works with Bearer JWT for both Alice and Bob.
    let mut alice_bearer = HeaderMap::new();
    alice_bearer.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {alice_access1}")).unwrap(),
    );
    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/oauth/sessions",
        alice_bearer.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json_body(&bytes).await, alice_listing);

    let mut bob_bearer = HeaderMap::new();
    bob_bearer.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {bob_access1}")).unwrap(),
    );
    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/oauth/sessions",
        bob_bearer.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let bob_listing = json_body(&bytes).await;
    assert_eq!(bob_listing["sub"], "user-bob");
    assert_eq!(bob_listing["activeBrowserSessions"], 2);
    assert_eq!(bob_listing["refreshFamilies"].as_array().unwrap().len(), 2);

    let alice_web_fam = alice_fams
        .iter()
        .find(|f| f["clientId"] == "tessera-web")
        .unwrap()["familyId"]
        .as_str()
        .unwrap()
        .to_owned();
    let alice_cli_fam = alice_fams
        .iter()
        .find(|f| f["clientId"] == "tessera-cli")
        .unwrap()["familyId"]
        .as_str()
        .unwrap()
        .to_owned();

    // DELETE requires CSRF with BFF cookie.
    let (status, _, _) = send(
        &app,
        Method::DELETE,
        &format!("/oauth/sessions/{alice_web_fam}"),
        alice_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Bob attempting to delete Alice's family gets 404.
    let (status, _, bytes) = send(
        &app,
        Method::DELETE,
        &format!("/oauth/sessions/{alice_web_fam}"),
        bff_headers(&bob_s1, "https://tessera.test"),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(json_body(&bytes).await["error"], "not_found");

    // Alice revokes her web family -> 200, idempotent on repeat delete.
    let alice_bff = bff_headers(&alice_s1, "https://tessera.test");
    let (status, _, bytes) = send(
        &app,
        Method::DELETE,
        &format!("/oauth/sessions/{alice_web_fam}"),
        alice_bff.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let del_body = json_body(&bytes).await;
    assert_eq!(del_body["revoked"], true);
    assert_eq!(del_body["familyId"], alice_web_fam);

    let (status, _, bytes) = send(
        &app,
        Method::DELETE,
        &format!("/oauth/sessions/{alice_web_fam}"),
        alice_bff.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json_body(&bytes).await["revoked"], true);

    // Alice's revoked web refresh token fails with invalid_grant.
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &alice_r1),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_grant");

    // Alice's other (cli) family still rotates.
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &alice_r2),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let alice_r2_next = json_body(&bytes).await["refresh_token"]
        .as_str()
        .unwrap()
        .to_owned();

    // Alice listing now shows only her CLI family.
    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/oauth/sessions",
        alice_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let alice_after_del = json_body(&bytes).await;
    let remaining = alice_after_del["refreshFamilies"].as_array().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["familyId"], alice_cli_fam);
    assert_eq!(remaining[0]["generation"], 2);

    // POST /oauth/sessions/revoke-all requires CSRF with BFF cookie.
    let (status, _, _) = send(
        &app,
        Method::POST,
        "/oauth/sessions/revoke-all",
        alice_get.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Alice calls revoke-all with BFF headers -> revokes remaining family & both sessions, clears cookies.
    let (status, clear_h, bytes) = send(
        &app,
        Method::POST,
        "/oauth/sessions/revoke-all",
        alice_bff,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let revoked_all = json_body(&bytes).await;
    assert_eq!(revoked_all["revokedFamilies"], 1);
    assert_eq!(revoked_all["revokedBrowserSessions"], 2);
    let cleared = extract_cookies_from_set_cookie(&clear_h);
    assert_eq!(cleared.get("tessera_session").map(String::as_str), Some(""));
    assert_eq!(cleared.get("tessera_csrf").map(String::as_str), Some(""));

    // Both of Alice's BFF sessions and her remaining refresh token are dead.
    let (status, _, _) = send(
        &app,
        Method::GET,
        "/oauth/session",
        alice_get,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let alice2_cookies = extract_cookies_from_set_cookie(&alice_s2);
    let mut alice2_get = HeaderMap::new();
    alice2_get.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!(
            "tessera_session={}",
            alice2_cookies["tessera_session"]
        ))
        .unwrap(),
    );
    let (status, _, _) = send(
        &app,
        Method::GET,
        "/oauth/session",
        alice2_get,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &alice_r2_next),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_grant");

    // Bob's BFF sessions and both refresh tokens remain valid.
    let bob_cookies = extract_cookies_from_set_cookie(&bob_s1);
    let mut bob_get = HeaderMap::new();
    bob_get.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!(
            "tessera_session={}",
            bob_cookies["tessera_session"]
        ))
        .unwrap(),
    );
    let (status, _, _) = send(&app, Method::GET, "/oauth/session", bob_get, Body::empty()).await;
    assert_eq!(status, StatusCode::OK);

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &bob_r1),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &bob_r2),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);

    // Bearer revoke-all works without emitting clearing cookies.
    let (status, resp_h, bytes) = send(
        &app,
        Method::POST,
        "/oauth/sessions/revoke-all",
        bob_bearer,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(resp_h.get(header::SET_COOKIE).is_none());
    let bob_revoked = json_body(&bytes).await;
    assert_eq!(bob_revoked["revokedFamilies"], 2);
    assert_eq!(bob_revoked["revokedBrowserSessions"], 2);
}

#[tokio::test]
#[cfg(feature = "it-dynamodb")]
async fn live_dynamodb_sub_pk_index_upgrade_list_and_revoke() {
    use aws_sdk_dynamodb::types::{
        AttributeDefinition, AttributeValue, BillingMode, IndexStatus, KeySchemaElement, KeyType,
        ScalarAttributeType,
    };

    let endpoint = std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
        .or_else(|_| std::env::var("TEST_SQS_ENDPOINT_URL"))
        .expect("TEST_DYNAMODB_ENDPOINT_URL or TEST_SQS_ENDPOINT_URL");
    let sdk_cfg = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
            "test", "test", None, None, "it",
        ))
        .endpoint_url(endpoint)
        .load()
        .await;
    let client = aws_sdk_dynamodb::Client::new(&sdk_cfg);
    let table = format!("tessera-auth-gsi-it-{}", uuid::Uuid::new_v4().simple());

    // Create a legacy table WITHOUT sub-pk-index and seed a legacy refresh family missing created_at.
    client
        .create_table()
        .table_name(&table)
        .billing_mode(BillingMode::PayPerRequest)
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();

    let future_exp = now_secs() + 3600;
    client
        .put_item()
        .table_name(&table)
        .item(
            "pk",
            AttributeValue::S("refresh_family#legacy-alice".to_owned()),
        )
        .item("family_id", AttributeValue::S("legacy-alice".to_owned()))
        .item("sub", AttributeValue::S("user-alice".to_owned()))
        .item("client_id", AttributeValue::S("tessera-web".to_owned()))
        .item("scopes", AttributeValue::S("tasks:read".to_owned()))
        .item(
            "active_token_hash",
            AttributeValue::S("legacy-hash".to_owned()),
        )
        .item("generation", AttributeValue::N("1".to_owned()))
        .item("revoked", AttributeValue::Bool(false))
        .item("expires_at", AttributeValue::N(future_exp.to_string()))
        .send()
        .await
        .unwrap();

    // ensure_auth_table must upgrade the existing table and wait until sub-pk-index is ACTIVE.
    ensure_auth_table(&client, &table).await.unwrap();
    // Calling a second time is idempotent.
    ensure_auth_table(&client, &table).await.unwrap();

    let desc = client
        .describe_table()
        .table_name(&table)
        .send()
        .await
        .unwrap();
    let gsi = desc
        .table()
        .unwrap()
        .global_secondary_indexes()
        .iter()
        .find(|g| g.index_name() == Some(AUTH_SUB_GSI_NAME))
        .expect("sub-pk-index should exist after upgrade");
    assert_eq!(gsi.index_status(), Some(&IndexStatus::Active));

    // Verify direct Query on sub-pk-index sees the legacy item.
    let q = client
        .query()
        .table_name(&table)
        .index_name(AUTH_SUB_GSI_NAME)
        .key_condition_expression("#sub = :sub AND begins_with(pk, :prefix)")
        .expression_attribute_names("#sub", "sub")
        .expression_attribute_values(":sub", AttributeValue::S("user-alice".to_owned()))
        .expression_attribute_values(":prefix", AttributeValue::S("refresh_family#".to_owned()))
        .send()
        .await
        .unwrap();
    assert_eq!(q.items().len(), 1);

    let mut cfg = test_auth_config();
    cfg.table = table.clone();
    let auth = Auth::new(cfg, client.clone()).unwrap();
    let app = auth.router();

    let alice_s1 = auth.issue_session("user-alice").await.unwrap();
    let bob_s1 = auth.issue_session("user-bob").await.unwrap();

    let (alice_access, alice_r1) = issue_refresh_family_via_pkce(
        &app,
        &alice_s1,
        "tessera-web",
        "https://tessera.test/callback",
        "ddb-alice-verifier-0123456789abcdefghijklmnopqrstuvwxyz",
    )
    .await;
    let (_bob_access, bob_r1) = issue_refresh_family_via_pkce(
        &app,
        &bob_s1,
        "tessera-web",
        "https://tessera.test/callback",
        "ddb-bob-verifier-0123456789abcdefghijklmnopqrstuvwxyz",
    )
    .await;

    let mut alice_bearer = HeaderMap::new();
    alice_bearer.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {alice_access}")).unwrap(),
    );
    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/oauth/sessions",
        alice_bearer,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listing = json_body(&bytes).await;
    let fams = listing["refreshFamilies"].as_array().unwrap();
    assert_eq!(fams.len(), 2);
    assert_eq!(listing["activeBrowserSessions"], 1);
    let legacy = fams
        .iter()
        .find(|f| f["familyId"] == "legacy-alice")
        .unwrap();
    assert_eq!(legacy["createdAt"], 0);
    let fresh_fam_id = fams
        .iter()
        .find(|f| f["familyId"] != "legacy-alice")
        .unwrap()["familyId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        fams.iter().find(|f| f["familyId"] == fresh_fam_id).unwrap()["createdAt"]
            .as_u64()
            .unwrap()
            > 0
    );

    // Cross-user revoke returns 404.
    let (status, _, _) = send(
        &app,
        Method::DELETE,
        &format!("/oauth/sessions/{fresh_fam_id}"),
        bff_headers(&bob_s1, "https://tessera.test"),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Owner revoke returns 200 and invalidates refresh token.
    let alice_bff = bff_headers(&alice_s1, "https://tessera.test");
    let (status, _, _) = send(
        &app,
        Method::DELETE,
        &format!("/oauth/sessions/{fresh_fam_id}"),
        alice_bff.clone(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &alice_r1),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // revoke-all revokes legacy family + Alice's BFF session while Bob stays valid.
    let (status, _, bytes) = send(
        &app,
        Method::POST,
        "/oauth/sessions/revoke-all",
        alice_bff,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let out = json_body(&bytes).await;
    assert_eq!(out["revokedFamilies"], 1);
    assert_eq!(out["revokedBrowserSessions"], 1);

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &bob_r1),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);

    let _ = client.delete_table().table_name(&table).send().await;
}

#[tokio::test]
#[cfg_attr(not(feature = "it-dynamodb"), ignore = "requires DynamoDB")]
async fn live_dynamodb_pkce_device_refresh_replay_and_session() {
    let endpoint = std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
        .or_else(|_| std::env::var("TEST_SQS_ENDPOINT_URL"))
        .expect("TEST_DYNAMODB_ENDPOINT_URL or TEST_SQS_ENDPOINT_URL");
    let sdk_cfg = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
            "test", "test", None, None, "it",
        ))
        .endpoint_url(endpoint)
        .load()
        .await;
    let client = aws_sdk_dynamodb::Client::new(&sdk_cfg);
    let table = format!("tessera-auth-it-{}", uuid::Uuid::new_v4().simple());
    ensure_auth_table(&client, &table).await.unwrap();

    let mut cfg = test_auth_config();
    cfg.table = table.clone();
    let auth = Auth::new(cfg, client.clone()).unwrap();
    let app = auth.router();

    let session_headers = auth.issue_session("user-ddb").await.unwrap();
    let good = bff_headers(&session_headers, "https://tessera.test");
    assert_eq!(auth.authenticate(&good).await.unwrap().sub, "user-ddb");

    // PKCE + refresh rotation + replay against real DynamoDB.
    let cookies = extract_cookies_from_set_cookie(&session_headers);
    let mut authed = HeaderMap::new();
    authed.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("tessera_session={}", cookies["tessera_session"])).unwrap(),
    );
    let (verifier, challenge) = pkce_pair("ddb-live-pkce-verifier-0123456789abcdef012345");
    let authz = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-web&redirect_uri={}&code_challenge={challenge}&code_challenge_method=S256",
        url::form_urlencoded::byte_serialize(b"https://tessera.test/callback").collect::<String>()
    );
    let (status, resp_h, _) = send(&app, Method::GET, &authz, authed, Body::empty()).await;
    assert_eq!(status, StatusCode::FOUND);
    let code = url::Url::parse(resp_h.get(header::LOCATION).unwrap().to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "code")
        .unwrap()
        .1
        .into_owned();

    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_verifier", &verifier),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let r1 = json_body(&bytes).await["refresh_token"]
        .as_str()
        .unwrap()
        .to_owned();

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &r1),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let r2 = json_body(&bytes).await["refresh_token"]
        .as_str()
        .unwrap()
        .to_owned();

    // Replay r1 -> revokes family -> r2 also fails.
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &r1),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &r2),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, _) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let _ = client.delete_table().table_name(&table).send().await;
}

fn sign_ed25519_assertion(
    seed: [u8; 32],
    client_id: &str,
    aud: &str,
    jti: &str,
    exp: u64,
) -> String {
    use ed25519_dalek::Signer as _;
    let sk = ed25519_dalek::SigningKey::from_bytes(&seed);
    let header_b64 = URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&json!({ "alg": "EdDSA", "typ": "JWT" })).unwrap());
    let claims_b64 = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({
            "iss": client_id,
            "sub": client_id,
            "aud": aud,
            "jti": jti,
            "iat": exp.saturating_sub(60),
            "exp": exp,
        }))
        .unwrap(),
    );
    let input = format!("{header_b64}.{claims_b64}");
    let sig = sk.sign(input.as_bytes());
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.to_bytes()))
}

fn ed25519_public_pem(seed: [u8; 32]) -> String {
    use ed25519_dalek::pkcs8::EncodePublicKey as _;
    let sk = ed25519_dalek::SigningKey::from_bytes(&seed);
    sk.verifying_key()
        .to_public_key_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF)
        .unwrap()
}

#[tokio::test]
async fn token_exchange_issues_audience_scoped_delegated_jwt_and_rejects_violations() {
    const WORKER_SEED: [u8; 32] = [0x11; 32];
    const WRONG_SEED: [u8; 32] = [0x22; 32];
    const RESOURCE: &str = "http://127.0.0.1:18093/mcp";

    let mut cfg = test_auth_config();
    cfg.clients.push(tessera_auth::OAuthClientConfig {
        client_id: "tessera-worker".to_owned(),
        name: "Tessera Worker".to_owned(),
        redirect_uris: Vec::new(),
        allowed_grants: vec![tessera_auth::GrantType::TokenExchange],
        allowed_scopes: vec!["internal:tools".to_owned()],
        client_auth_public_key_pem: Some(ed25519_public_pem(WORKER_SEED)),
        allowed_resources: vec![RESOURCE.to_owned()],
        delegated_token_ttl_secs: Some(90),
    });

    let unconfigured_auth = Auth::memory(cfg.clone()).unwrap();
    let auth = Auth::memory(cfg)
        .unwrap()
        .with_agent_ownership_checker(std::sync::Arc::new(
            tessera_auth::StaticAgentOwnershipChecker::new([
                ("user-alice", "bot-alpha"),
                ("user-bob", "bot-bob"),
            ]),
        ));
    let issuer = auth.issuer().to_owned();
    let token_endpoint = format!("{issuer}/oauth/token");
    let app = auth.router();
    let jwks = auth.jwks_json();
    let verifier = tessera_auth::JwtVerifier::from_jwks_value(
        issuer.clone(),
        vec![RESOURCE.to_owned()],
        &jwks,
    )
    .unwrap();

    // Unconfigured ownership checker fails closed with 500 server_error.
    let a_unconf = sign_ed25519_assertion(
        WORKER_SEED,
        "tessera-worker",
        &token_endpoint,
        "jti-unconfigured",
        now_secs() + 120,
    );
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &a_unconf),
        ("resource", RESOURCE),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
        ("scope", "internal:tools"),
    ]);
    let (status, _, bytes) = send(
        &unconfigured_auth.router(),
        Method::POST,
        "/oauth/token",
        h,
        b,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(json_body(&bytes).await["error"], "server_error");

    // Failing ownership checker fails closed with 503 temporarily_unavailable.
    struct FailingChecker;
    impl tessera_auth::AgentOwnershipChecker for FailingChecker {
        fn owns_agent<'a>(
            &'a self,
            _user_id: &'a str,
            _agent_id: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<bool>> + Send + 'a>>
        {
            Box::pin(async { Err(anyhow::anyhow!("ddb unavailable")) })
        }
    }
    let failing_auth =
        unconfigured_auth.with_agent_ownership_checker(std::sync::Arc::new(FailingChecker));
    let a_fail = sign_ed25519_assertion(
        WORKER_SEED,
        "tessera-worker",
        &token_endpoint,
        "jti-checker-err",
        now_secs() + 120,
    );
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &a_fail),
        ("resource", RESOURCE),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
        ("scope", "internal:tools"),
    ]);
    let (status, _, bytes) = send(&failing_auth.router(), Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_body(&bytes).await["error"], "temporarily_unavailable");

    // Valid token exchange with owned (user_id, agent_id).
    let assertion = sign_ed25519_assertion(
        WORKER_SEED,
        "tessera-worker",
        &token_endpoint,
        "jti-valid-1",
        now_secs() + 120,
    );
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &assertion),
        ("resource", RESOURCE),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
        ("scope", "internal:tools"),
    ]);
    let (status, resp_headers, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        resp_headers
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store, max-age=0")
    );
    let payload = json_body(&bytes).await;
    assert_eq!(payload["token_type"], "Bearer");
    assert_eq!(payload["expires_in"], 90);
    assert_eq!(payload["scope"], "internal:tools");
    let delegated = payload["access_token"].as_str().unwrap();

    let mut authz = HeaderMap::new();
    authz.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {delegated}")).unwrap(),
    );
    let principal = verifier
        .authenticate(&authz)
        .await
        .expect("valid delegated jwt");
    assert_eq!(principal.sub, "user-alice");
    assert_eq!(principal.client_id, "tessera-worker");
    assert_eq!(principal.act_sub.as_deref(), Some("tessera-worker"));
    assert_eq!(principal.agent_id.as_deref(), Some("bot-alpha"));
    assert_eq!(principal.scopes, vec!["internal:tools"]);

    // Cross-user and nonexistent agent ownership rejections -> 400 access_denied.
    for (jti, agent_id) in [
        ("jti-cross-owner", "bot-bob"),
        ("jti-unknown-agent", "bot-unknown"),
    ] {
        let a_owned = sign_ed25519_assertion(
            WORKER_SEED,
            "tessera-worker",
            &token_endpoint,
            jti,
            now_secs() + 120,
        );
        let (h, b) = form_body(&[
            (
                "grant_type",
                "urn:ietf:params:oauth:grant-type:token-exchange",
            ),
            ("client_id", "tessera-worker"),
            (
                "client_assertion_type",
                "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
            ),
            ("client_assertion", &a_owned),
            ("resource", RESOURCE),
            (
                "subject_token_type",
                "urn:tessera:params:oauth:token-type:subject-id",
            ),
            ("subject_token", "user-alice"),
            (
                "actor_token_type",
                "urn:tessera:params:oauth:token-type:agent-id",
            ),
            ("actor_token", agent_id),
            ("scope", "internal:tools"),
        ]);
        let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "case {jti}");
        assert_eq!(
            json_body(&bytes).await["error"],
            "access_denied",
            "case {jti}"
        );
    }

    // Missing or invalid actor_token / actor_token_type combinations -> 400 invalid_request.
    let invalid_actor_cases: &[(&str, &[(&str, &str)])] = &[
        ("jti-missing-both", &[]),
        ("jti-actor-no-type", &[("actor_token", "bot-alpha")]),
        (
            "jti-type-no-actor",
            &[(
                "actor_token_type",
                "urn:tessera:params:oauth:token-type:agent-id",
            )],
        ),
        (
            "jti-wrong-actor-type",
            &[
                ("actor_token_type", "urn:example:wrong"),
                ("actor_token", "bot-alpha"),
            ],
        ),
        (
            "jti-blank-actor",
            &[
                (
                    "actor_token_type",
                    "urn:tessera:params:oauth:token-type:agent-id",
                ),
                ("actor_token", "   "),
            ],
        ),
        (
            "jti-ctrl-actor",
            &[
                (
                    "actor_token_type",
                    "urn:tessera:params:oauth:token-type:agent-id",
                ),
                ("actor_token", "bot-\nalpha"),
            ],
        ),
    ];
    for (jti, extra) in invalid_actor_cases {
        let a_bad = sign_ed25519_assertion(
            WORKER_SEED,
            "tessera-worker",
            &token_endpoint,
            jti,
            now_secs() + 120,
        );
        let mut pairs = vec![
            (
                "grant_type",
                "urn:ietf:params:oauth:grant-type:token-exchange",
            ),
            ("client_id", "tessera-worker"),
            (
                "client_assertion_type",
                "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
            ),
            ("client_assertion", a_bad.as_str()),
            ("resource", RESOURCE),
            (
                "subject_token_type",
                "urn:tessera:params:oauth:token-type:subject-id",
            ),
            ("subject_token", "user-alice"),
        ];
        pairs.extend_from_slice(extra);
        let (h, b) = form_body(&pairs);
        let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "case {jti}");
        assert_eq!(
            json_body(&bytes).await["error"],
            "invalid_request",
            "case {jti}"
        );
    }

    // Replay same jti -> rejected.
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &assertion),
        ("resource", RESOURCE),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_client");

    // Unlisted resource -> invalid_target.
    let a2 = sign_ed25519_assertion(
        WORKER_SEED,
        "tessera-worker",
        &token_endpoint,
        "jti-bad-resource",
        now_secs() + 120,
    );
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &a2),
        ("resource", "http://evil.example/mcp"),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_target");

    // Unlisted scope -> invalid_scope.
    let a3 = sign_ed25519_assertion(
        WORKER_SEED,
        "tessera-worker",
        &token_endpoint,
        "jti-bad-scope",
        now_secs() + 120,
    );
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &a3),
        ("resource", RESOURCE),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
        ("scope", "admin:all"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_scope");

    // Wrong Ed25519 signing key -> invalid_client.
    let a4 = sign_ed25519_assertion(
        WRONG_SEED,
        "tessera-worker",
        &token_endpoint,
        "jti-wrong-key",
        now_secs() + 120,
    );
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &a4),
        ("resource", RESOURCE),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_client");

    // Wrong assertion aud -> invalid_client.
    let a5 = sign_ed25519_assertion(
        WORKER_SEED,
        "tessera-worker",
        "https://wrong-aud.test/oauth/token",
        "jti-wrong-aud",
        now_secs() + 120,
    );
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &a5),
        ("resource", RESOURCE),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_client");

    // Expired assertion -> invalid_client.
    let a6 = sign_ed25519_assertion(
        WORKER_SEED,
        "tessera-worker",
        &token_endpoint,
        "jti-expired",
        now_secs().saturating_sub(10),
    );
    let (h, b) = form_body(&[
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange",
        ),
        ("client_id", "tessera-worker"),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", &a6),
        ("resource", RESOURCE),
        (
            "subject_token_type",
            "urn:tessera:params:oauth:token-type:subject-id",
        ),
        ("subject_token", "user-alice"),
        (
            "actor_token_type",
            "urn:tessera:params:oauth:token-type:agent-id",
        ),
        ("actor_token", "bot-alpha"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json_body(&bytes).await["error"], "invalid_client");

    // Discovery lists token-exchange and private_key_jwt.
    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/.well-known/oauth-authorization-server",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let meta = json_body(&bytes).await;
    assert!(
        meta["grant_types_supported"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "urn:ietf:params:oauth:grant-type:token-exchange")
    );
    assert!(
        meta["token_endpoint_auth_methods_supported"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "private_key_jwt")
    );
}
