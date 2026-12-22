#![cfg(feature = "test-support")]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey as P256SigningKey};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tessera_auth::{
    Auth, AuthConfig, DEFAULT_SCOPES, ID_TOKEN_HEADER, JwtVerifier, PUBLIC_SCOPES,
    test_auth_config, test_expired_id_token, test_id_token, test_token,
};
use tower::ServiceExt;

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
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

async fn send_json(
    app: &Router,
    method: Method,
    uri: &str,
    mut headers: HeaderMap,
    body: Value,
) -> (StatusCode, HeaderMap, Value) {
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let (status, resp_headers, bytes) =
        send(app, method, uri, headers, Body::from(body.to_string())).await;
    (status, resp_headers, json_body(&bytes).await)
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

fn extract_cookies(headers: &HeaderMap) -> HashMap<String, String> {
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
    let cookies = extract_cookies(set_cookie_headers);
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

fn decode_jwt_parts(token: &str) -> (Value, Value) {
    let parts: Vec<&str> = token.split('.').collect();
    assert_eq!(parts.len(), 3, "JWT must have 3 segments");
    let h: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[0]).unwrap()).unwrap();
    let c: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
    (h, c)
}

fn sign_custom_jwt(seed: [u8; 32], header_obj: Value, claims_obj: Value, alg_none: bool) -> String {
    let h_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header_obj).unwrap());
    let c_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims_obj).unwrap());
    let input = format!("{h_b64}.{c_b64}");
    let sig_b64 = if alg_none {
        String::new()
    } else {
        let sk = P256SigningKey::from_bytes(&seed.into()).unwrap();
        let sig: Signature = sk.sign(input.as_bytes());
        URL_SAFE_NO_PAD.encode(sig.to_bytes())
    };
    format!("{input}.{sig_b64}")
}

async fn spawn_mail_server() -> (String, Arc<Mutex<Vec<Value>>>) {
    let captured: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let state = captured.clone();
    let app = Router::new().route(
        "/send",
        axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
            let state = state.clone();
            async move {
                state.lock().unwrap().push(body);
                StatusCode::ACCEPTED
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/send"), captured)
}

fn build_soft_passkey_registration(
    options: &Value,
    origin: &str,
    rp_id: &str,
    cred_id: &[u8],
) -> Value {
    let challenge_b64 = options["publicKey"]["challenge"].as_str().unwrap();
    let client_data = json!({
        "type": "webauthn.create",
        "challenge": challenge_b64,
        "origin": origin,
        "crossOrigin": false,
    });
    let client_data_bytes = serde_json::to_vec(&client_data).unwrap();

    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).unwrap();
    let signing_key = P256SigningKey::from_bytes(&seed.into()).unwrap();
    let point = signing_key.verifying_key().to_encoded_point(false);
    let x = point.x().unwrap().as_slice().to_vec();
    let y = point.y().unwrap().as_slice().to_vec();

    let cose_key = ciborium::Value::Map(vec![
        (
            ciborium::Value::Integer(1.into()),
            ciborium::Value::Integer(2.into()),
        ),
        (
            ciborium::Value::Integer(3.into()),
            ciborium::Value::Integer((-7).into()),
        ),
        (
            ciborium::Value::Integer((-1).into()),
            ciborium::Value::Integer(1.into()),
        ),
        (
            ciborium::Value::Integer((-2).into()),
            ciborium::Value::Bytes(x),
        ),
        (
            ciborium::Value::Integer((-3).into()),
            ciborium::Value::Bytes(y),
        ),
    ]);
    let mut cose_bytes = Vec::new();
    ciborium::into_writer(&cose_key, &mut cose_bytes).unwrap();

    let rp_id_hash = Sha256::digest(rp_id.as_bytes());
    let mut auth_data = Vec::new();
    auth_data.extend_from_slice(&rp_id_hash);
    auth_data.push(0x45);
    auth_data.extend_from_slice(&0u32.to_be_bytes());
    auth_data.extend_from_slice(&[0u8; 16]);
    auth_data.extend_from_slice(&u16::try_from(cred_id.len()).unwrap().to_be_bytes());
    auth_data.extend_from_slice(cred_id);
    auth_data.extend_from_slice(&cose_bytes);

    let att_obj = ciborium::Value::Map(vec![
        (
            ciborium::Value::Text("fmt".to_owned()),
            ciborium::Value::Text("none".to_owned()),
        ),
        (
            ciborium::Value::Text("attStmt".to_owned()),
            ciborium::Value::Map(vec![]),
        ),
        (
            ciborium::Value::Text("authData".to_owned()),
            ciborium::Value::Bytes(auth_data),
        ),
    ]);
    let mut att_bytes = Vec::new();
    ciborium::into_writer(&att_obj, &mut att_bytes).unwrap();

    let cred_b64 = URL_SAFE_NO_PAD.encode(cred_id);
    json!({
        "id": cred_b64,
        "rawId": cred_b64,
        "type": "public-key",
        "response": {
            "attestationObject": URL_SAFE_NO_PAD.encode(&att_bytes),
            "clientDataJSON": URL_SAFE_NO_PAD.encode(&client_data_bytes),
            "transports": ["internal"],
        },
        "clientExtensionResults": {},
    })
}

async fn enroll_via_otp(
    app: &Router,
    mails: &Arc<Mutex<Vec<Value>>>,
    email: &str,
) -> (String, String, HeaderMap) {
    let (status, _, start) = send_json(
        app,
        Method::POST,
        "/identity/otp/start",
        HeaderMap::new(),
        json!({ "email": email }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let challenge_id = start["challengeId"].as_str().unwrap().to_owned();
    let code = mails
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|m| m["to"] == email)
        .unwrap()["code"]
        .as_str()
        .unwrap()
        .to_owned();
    let (status, headers, verify) = send_json(
        app,
        Method::POST,
        "/identity/otp/verify",
        HeaderMap::new(),
        json!({ "challengeId": challenge_id, "code": code }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    (
        verify["sub"].as_str().unwrap().to_owned(),
        verify["enrollmentToken"].as_str().unwrap().to_owned(),
        headers,
    )
}

#[tokio::test]
async fn openid_configuration_and_scopes_advertise_oidc_surface() {
    assert!(PUBLIC_SCOPES.contains(&"openid"));
    assert!(PUBLIC_SCOPES.contains(&"prompts:write"));
    assert!(!PUBLIC_SCOPES.contains(&"envelopes:write"));
    assert!(!PUBLIC_SCOPES.contains(&"agents:write"));
    assert!(DEFAULT_SCOPES.contains(&"openid"));
    assert!(DEFAULT_SCOPES.contains(&"prompts:write"));
    assert!(!DEFAULT_SCOPES.contains(&"envelopes:write"));
    assert!(!DEFAULT_SCOPES.contains(&"agents:write"));

    let mut cfg = test_auth_config();
    assert_eq!(cfg.id_token_ttl_secs, 900);
    cfg.id_token_ttl_secs = 0;
    assert!(Auth::memory(cfg).is_err());

    let auth = Auth::memory(test_auth_config()).unwrap();
    let app = auth.router();
    let (status, _, bytes) = send(
        &app,
        Method::GET,
        "/.well-known/openid-configuration",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let meta = json_body(&bytes).await;
    assert_eq!(meta["issuer"], "https://tessera.test");
    assert_eq!(
        meta["authorization_endpoint"],
        "https://tessera.test/oauth/authorize"
    );
    assert_eq!(meta["token_endpoint"], "https://tessera.test/oauth/token");
    assert_eq!(
        meta["device_authorization_endpoint"],
        "https://tessera.test/oauth/device_authorization"
    );
    assert_eq!(
        meta["jwks_uri"],
        "https://tessera.test/.well-known/jwks.json"
    );
    assert_eq!(
        meta["id_token_signing_alg_values_supported"],
        json!(["ES256"])
    );
    assert_eq!(meta["subject_types_supported"], json!(["public"]));
    assert_eq!(meta["scopes_supported"], json!(PUBLIC_SCOPES));
    let claims = meta["claims_supported"].as_array().unwrap();
    for expected in [
        "iss",
        "sub",
        "aud",
        "exp",
        "iat",
        "nonce",
        "name",
        "agent_id",
        "agent_name",
    ] {
        assert!(
            claims.contains(&json!(expected)),
            "missing claim {expected}"
        );
    }
}

#[tokio::test]
async fn id_token_ttl_defaults_to_900_from_json_and_configures_exp() {
    let raw = json!({
        "origin": "https://tessera.test",
        "rpId": "tessera.test",
        "mailUrl": "https://mail.tessera.test/send",
        "mailToken": "test-mail-token",
        "signingKeys": test_auth_config().signing_keys.iter().map(|k| json!({
            "kid": k.kid,
            "privateKeyPem": k.private_key_pem,
            "active": k.active,
        })).collect::<Vec<_>>(),
    });
    let cfg: AuthConfig = serde_json::from_value(raw).unwrap();
    assert_eq!(cfg.id_token_ttl_secs, 900);

    let mut custom = test_auth_config();
    custom.id_token_ttl_secs = 300;
    let auth = Auth::memory(custom).unwrap();
    let app = auth.router();
    let sess = auth.issue_session("user-ttl").await.unwrap();
    let cookies = extract_cookies(&sess);
    let mut authed = HeaderMap::new();
    authed.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("tessera_session={}", cookies["tessera_session"])).unwrap(),
    );
    let (verifier, challenge) = pkce_pair("ttl-verifier-0123456789abcdefghijklmnopqrstuvwxyz");
    let path = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-web&redirect_uri={}&code_challenge={challenge}&code_challenge_method=S256&scope=openid%20prompts:write",
        url::form_urlencoded::byte_serialize(b"https://tessera.test/callback").collect::<String>()
    );
    let (status, resp_h, _) = send(&app, Method::GET, &path, authed, Body::empty()).await;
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
    let tok = json_body(&bytes).await;
    let (_, claims) = decode_jwt_parts(tok["id_token"].as_str().unwrap());
    assert_eq!(
        claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap(),
        300
    );
}

#[tokio::test]
async fn id_token_minting_across_all_grants_and_omission_without_openid() {
    let (mail_url, mails) = spawn_mail_server().await;
    let mut cfg = test_auth_config();
    cfg.mail_url = mail_url;
    let auth = Auth::memory(cfg).unwrap();
    let app = auth.router();
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer(),
        vec![auth.audience().to_owned()],
        &auth.jwks_json(),
    )
    .unwrap();

    let (alice_sub, _enroll, set_cookies) = enroll_via_otp(&app, &mails, "alice@example.com").await;
    let cookies = extract_cookies(&set_cookies);
    let mut authed_get = HeaderMap::new();
    authed_get.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("tessera_session={}", cookies["tessera_session"])).unwrap(),
    );

    // 1. Authorization code WITH openid + nonce, no displayName set -> omits name/agent_name (never email)
    let (pkce_v, pkce_c) = pkce_pair("oidc-auth-code-verifier-0123456789abcdefghijklm");
    let authz_openid = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-web&redirect_uri={}&code_challenge={pkce_c}&code_challenge_method=S256&scope=openid%20prompts:write&nonce=n-abc-123",
        url::form_urlencoded::byte_serialize(b"https://tessera.test/callback").collect::<String>()
    );
    let (status, resp_h, _) = send(
        &app,
        Method::GET,
        &authz_openid,
        authed_get.clone(),
        Body::empty(),
    )
    .await;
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
        ("code_verifier", &pkce_v),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let tok = json_body(&bytes).await;
    let access_token = tok["access_token"].as_str().unwrap();
    let refresh_token = tok["refresh_token"].as_str().unwrap().to_owned();
    let id_token = tok["id_token"].as_str().expect("id_token must be present");

    let (hdr, claims) = decode_jwt_parts(id_token);
    assert_eq!(hdr["alg"], "ES256");
    assert_eq!(hdr["typ"], "JWT");
    assert_eq!(hdr["kid"], auth.active_kid());
    assert_eq!(claims["iss"], "https://tessera.test");
    assert_eq!(claims["aud"], "tessera-web");
    assert_eq!(claims["sub"], alice_sub);
    assert_eq!(claims["agent_id"], alice_sub);
    assert_eq!(claims["nonce"], "n-abc-123");
    assert!(claims.get("name").is_none());
    assert!(claims.get("agent_name").is_none());
    assert!(claims.get("email").is_none());

    let mut both = HeaderMap::new();
    both.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {access_token}")).unwrap(),
    );
    both.insert(ID_TOKEN_HEADER, HeaderValue::from_str(id_token).unwrap());
    let ident = verifier.authenticate_identity(&both).await.unwrap();
    assert_eq!(ident.agent_id, alice_sub);
    assert_eq!(ident.agent_name, None);
    assert_eq!(
        ident.effective_exp(),
        ident.principal.exp.min(claims["exp"].as_u64().unwrap())
    );

    // 2. Authorization code via POST also persists nonce
    let (mut post_h, post_b) = form_body(&[
        ("response_type", "code"),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_challenge", &pkce_c),
        ("code_challenge_method", "S256"),
        ("scope", "openid prompts:write"),
        ("nonce", "post-nonce-456"),
    ]);
    for (k, v) in bff_headers(&set_cookies, "https://tessera.test") {
        if let Some(name) = k {
            post_h.insert(name, v);
        }
    }
    let (status, resp_h, _) = send(&app, Method::POST, "/oauth/authorize", post_h, post_b).await;
    assert_eq!(status, StatusCode::FOUND);
    let post_code = url::Url::parse(resp_h.get(header::LOCATION).unwrap().to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "code")
        .unwrap()
        .1
        .into_owned();
    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &post_code),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_verifier", &pkce_v),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let (_, post_claims) = decode_jwt_parts(json_body(&bytes).await["id_token"].as_str().unwrap());
    assert_eq!(post_claims["nonce"], "post-nonce-456");

    // 3. Authorization code WITHOUT openid -> omits id_token
    let authz_no_openid = format!(
        "/oauth/authorize?response_type=code&client_id=tessera-web&redirect_uri={}&code_challenge={pkce_c}&code_challenge_method=S256&scope=prompts:write",
        url::form_urlencoded::byte_serialize(b"https://tessera.test/callback").collect::<String>()
    );
    let (status, resp_h, _) = send(
        &app,
        Method::GET,
        &authz_no_openid,
        authed_get,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::FOUND);
    let code_no = url::Url::parse(resp_h.get(header::LOCATION).unwrap().to_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "code")
        .unwrap()
        .1
        .into_owned();
    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code_no),
        ("client_id", "tessera-web"),
        ("redirect_uri", "https://tessera.test/callback"),
        ("code_verifier", &pkce_v),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    assert!(json_body(&bytes).await.get("id_token").is_none());

    // 4. Update profile displayName via Bearer token -> refresh_token mints updated name & agent_name
    let mut bearer_only = HeaderMap::new();
    bearer_only.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {access_token}")).unwrap(),
    );
    let (status, _, profile) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        bearer_only,
        json!({ "displayName": "  Alice Lovelace  " }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(profile["sub"], alice_sub);
    assert_eq!(profile["email"], "alice@example.com");
    assert_eq!(profile["displayName"], "Alice Lovelace");

    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &refresh_token),
        ("client_id", "tessera-web"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let r_tok = json_body(&bytes).await;
    let r2 = r_tok["refresh_token"].as_str().unwrap().to_owned();
    let r_id = r_tok["id_token"].as_str().expect("refreshed id_token");
    let (_, r_claims) = decode_jwt_parts(r_id);
    assert_eq!(r_claims["name"], "Alice Lovelace");
    assert_eq!(r_claims["agent_name"], "Alice Lovelace");
    assert_eq!(r_claims["agent_id"], alice_sub);
    assert!(r_claims.get("nonce").is_none());

    // 5. Refresh narrowing scope to exclude openid omits id_token
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &r2),
        ("client_id", "tessera-web"),
        ("scope", "prompts:write"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    assert!(json_body(&bytes).await.get("id_token").is_none());

    // 6. Clear displayName via BFF session + CSRF
    let (status, _, cleared) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        bff_headers(&set_cookies, "https://tessera.test"),
        json!({ "displayName": null }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cleared["displayName"], Value::Null);

    // 7. Device code flow WITH openid returns id_token; WITHOUT openid omits it
    let (h, b) = form_body(&[
        ("client_id", "tessera-cli"),
        ("scope", "openid prompts:write"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/device_authorization", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let dev = json_body(&bytes).await;
    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/oauth/device/verify",
        bff_headers(&set_cookies, "https://tessera.test"),
        json!({ "user_code": dev["user_code"].as_str().unwrap() }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", dev["device_code"].as_str().unwrap()),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    let dev_tok = json_body(&bytes).await;
    let dev_id = dev_tok["id_token"].as_str().expect("device id_token");
    let (_, dev_claims) = decode_jwt_parts(dev_id);
    assert_eq!(dev_claims["aud"], "tessera-cli");
    assert_eq!(dev_claims["sub"], alice_sub);
    assert_eq!(dev_claims["agent_id"], alice_sub);
    assert!(dev_claims.get("name").is_none());
    assert!(dev_claims.get("agent_name").is_none());

    let (h, b) = form_body(&[("client_id", "tessera-cli"), ("scope", "prompts:write")]);
    let (_, _, bytes) = send(&app, Method::POST, "/oauth/device_authorization", h, b).await;
    let dev2 = json_body(&bytes).await;
    let (_, _, _) = send_json(
        &app,
        Method::POST,
        "/oauth/device/verify",
        bff_headers(&set_cookies, "https://tessera.test"),
        json!({ "user_code": dev2["user_code"].as_str().unwrap() }),
    )
    .await;
    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", dev2["device_code"].as_str().unwrap()),
        ("client_id", "tessera-cli"),
    ]);
    let (status, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(status, StatusCode::OK);
    assert!(json_body(&bytes).await.get("id_token").is_none());
}

#[tokio::test]
async fn passkey_registration_commits_display_name_only_on_success() {
    let (mail_url, mails) = spawn_mail_server().await;
    let mut cfg = test_auth_config();
    cfg.mail_url = mail_url;
    let auth = Auth::memory(cfg).unwrap();
    let app = auth.router();

    let (sub, enroll, set_cookies) = enroll_via_otp(&app, &mails, "bob@example.com").await;

    // Invalid explicit displayName values must be rejected with 400 rather than ignored
    let overlong = "a".repeat(129);
    for bad_name in ["", "   ", overlong.as_str()] {
        let (status, _, body) = send_json(
            &app,
            Method::POST,
            "/identity/passkey/register/start",
            HeaderMap::new(),
            json!({ "enrollmentToken": enroll, "displayName": bad_name }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "displayName={bad_name:?}");
        assert_eq!(body["error"], "invalid_display_name");
    }

    // Start registration with displayName "Mallory", then fail attestation (wrong origin)
    let (status, _, start_bad) = send_json(
        &app,
        Method::POST,
        "/identity/passkey/register/start",
        HeaderMap::new(),
        json!({ "enrollmentToken": enroll, "displayName": "Mallory" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let bad_cred = build_soft_passkey_registration(
        &start_bad["options"],
        "https://evil.example",
        "tessera.test",
        b"cred-bad",
    );
    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/identity/passkey/register/finish",
        HeaderMap::new(),
        json!({ "challengeId": start_bad["challengeId"], "credential": bad_cred }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Confirm displayName was NOT persisted by the failed registration
    let (status, _, start_good) = send_json(
        &app,
        Method::POST,
        "/identity/passkey/register/start",
        HeaderMap::new(),
        json!({ "enrollmentToken": enroll }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let good_cred = build_soft_passkey_registration(
        &start_good["options"],
        "https://tessera.test",
        "tessera.test",
        b"cred-good",
    );
    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/identity/passkey/register/finish",
        HeaderMap::new(),
        json!({ "challengeId": start_good["challengeId"], "credential": good_cred }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (h, b) = form_body(&[("client_id", "tessera-cli"), ("scope", "openid")]);
    let (_, _, bytes) = send(&app, Method::POST, "/oauth/device_authorization", h, b).await;
    let dev = json_body(&bytes).await;
    let _ = send_json(
        &app,
        Method::POST,
        "/oauth/device/verify",
        bff_headers(&set_cookies, "https://tessera.test"),
        json!({ "user_code": dev["user_code"].as_str().unwrap() }),
    )
    .await;
    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", dev["device_code"].as_str().unwrap()),
        ("client_id", "tessera-cli"),
    ]);
    let (_, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    let (_, claims) = decode_jwt_parts(json_body(&bytes).await["id_token"].as_str().unwrap());
    assert!(
        claims.get("name").is_none(),
        "failed registration must not persist displayName"
    );
    assert!(claims.get("agent_name").is_none());

    // Now test a successful registration WITH displayName "Bob Builder"
    let (sub2, enroll2, cookies2) = enroll_via_otp(&app, &mails, "bob2@example.com").await;
    let (status, _, start_named) = send_json(
        &app,
        Method::POST,
        "/identity/passkey/register/start",
        HeaderMap::new(),
        json!({ "enrollmentToken": enroll2, "displayName": "  Bob Builder  " }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let named_cred = build_soft_passkey_registration(
        &start_named["options"],
        "https://tessera.test",
        "tessera.test",
        b"cred-bob2",
    );
    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/identity/passkey/register/finish",
        HeaderMap::new(),
        json!({ "challengeId": start_named["challengeId"], "credential": named_cred }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (h, b) = form_body(&[("client_id", "tessera-cli"), ("scope", "openid")]);
    let (_, _, bytes) = send(&app, Method::POST, "/oauth/device_authorization", h, b).await;
    let dev2 = json_body(&bytes).await;
    let _ = send_json(
        &app,
        Method::POST,
        "/oauth/device/verify",
        bff_headers(&cookies2, "https://tessera.test"),
        json!({ "user_code": dev2["user_code"].as_str().unwrap() }),
    )
    .await;
    let (h, b) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", dev2["device_code"].as_str().unwrap()),
        ("client_id", "tessera-cli"),
    ]);
    let (_, _, bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    let (_, claims2) = decode_jwt_parts(json_body(&bytes).await["id_token"].as_str().unwrap());
    assert_eq!(claims2["sub"], sub2);
    assert_eq!(claims2["name"], "Bob Builder");
    assert_eq!(claims2["agent_name"], "Bob Builder");
    assert_ne!(sub, sub2);
}

#[tokio::test]
async fn profile_patch_rejections() {
    let (mail_url, mails) = spawn_mail_server().await;
    let mut cfg = test_auth_config();
    cfg.mail_url = mail_url;
    let auth = Auth::memory(cfg).unwrap();
    let app = auth.router();

    let (sub, _enroll, set_cookies) = enroll_via_otp(&app, &mails, "carol@example.com").await;
    let bearer_tok = test_token(&sub, "tessera-cli", "prompts:write");
    let mut bearer = HeaderMap::new();
    bearer.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {bearer_tok}")).unwrap(),
    );

    // Unauthenticated -> 401
    let (status, _, _) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        HeaderMap::new(),
        json!({ "displayName": "Carol" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // BFF without CSRF -> 401
    let mut no_csrf = bff_headers(&set_cookies, "https://tessera.test");
    no_csrf.remove("x-csrf-token");
    let (status, _, _) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        no_csrf,
        json!({ "displayName": "Carol" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Missing displayName -> 400
    let (status, _, _) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        bearer.clone(),
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Empty / whitespace displayName -> 400
    for bad in ["", "   "] {
        let (status, _, _) = send_json(
            &app,
            Method::PATCH,
            "/identity/profile",
            bearer.clone(),
            json!({ "displayName": bad }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    // 128 chars succeeds, 129 chars fails
    let ok_128 = "a".repeat(128);
    let (status, _, body) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        bearer.clone(),
        json!({ "displayName": ok_128 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["displayName"], ok_128);

    let too_long = "a".repeat(129);
    let (status, _, _) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        bearer.clone(),
        json!({ "displayName": too_long }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Unknown field -> 400
    let (status, _, _) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        bearer,
        json!({ "displayName": "Carol", "extra": 1 }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Unknown user -> 404
    let ghost_tok = test_token("ghost-sub", "tessera-cli", "prompts:write");
    let mut ghost_h = HeaderMap::new();
    ghost_h.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {ghost_tok}")).unwrap(),
    );
    let (status, _, _) = send_json(
        &app,
        Method::PATCH,
        "/identity/profile",
        ghost_h,
        json!({ "displayName": "Ghost" }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn jwt_verifier_authenticate_identity_enforces_binding_and_rejects_confusion() {
    let auth = Auth::memory(test_auth_config()).unwrap();
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer(),
        vec![auth.audience().to_owned()],
        &auth.jwks_json(),
    )
    .unwrap();
    let now = now_secs();
    let access = test_token("user-1", "tessera-cli", "openid prompts:write");
    let valid_id = test_id_token("user-1", "tessera-cli", Some("Ada"), Some("nonce-1"));
    let expired_id = test_expired_id_token("user-1", "tessera-cli");

    let make_headers = |acc: &str, id: Option<&str>| {
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {acc}")).unwrap(),
        );
        if let Some(tok) = id {
            h.insert(ID_TOKEN_HEADER, HeaderValue::from_str(tok).unwrap());
        }
        h
    };

    // Valid pair succeeds and computes min(access.exp, id.exp)
    let ok = verifier
        .authenticate_identity(&make_headers(&access, Some(&valid_id)))
        .await
        .expect("valid dual token pair");
    assert_eq!(ok.agent_id, "user-1");
    assert_eq!(ok.agent_name.as_deref(), Some("Ada"));
    assert_eq!(ok.principal.sub, "user-1");
    assert_eq!(ok.principal.client_id, "tessera-cli");
    assert_eq!(ok.effective_exp(), ok.principal.exp.min(ok.id_token_exp));

    // Absent typ is accepted when claims match
    let no_typ_id = sign_custom_jwt(
        [0x42; 32],
        json!({ "alg": "ES256", "kid": "test-key-1" }),
        json!({
            "iss": "https://tessera.test",
            "aud": "tessera-cli",
            "sub": "user-1",
            "agent_id": "user-1",
            "iat": now,
            "exp": now + 120,
        }),
        false,
    );
    let ok_no_typ = verifier
        .authenticate_identity(&make_headers(&access, Some(&no_typ_id)))
        .await
        .expect("absent typ allowed");
    assert_eq!(ok_no_typ.effective_exp(), now + 120);
    assert_eq!(ok_no_typ.agent_name, None);

    // Missing or duplicate X-Id-Token rejected
    assert!(
        verifier
            .authenticate_identity(&make_headers(&access, None))
            .await
            .is_none()
    );
    let mut dup = make_headers(&access, Some(&valid_id));
    dup.append(ID_TOKEN_HEADER, HeaderValue::from_str(&valid_id).unwrap());
    assert!(verifier.authenticate_identity(&dup).await.is_none());

    // Expired id_token rejected
    assert!(
        verifier
            .authenticate_identity(&make_headers(&access, Some(&expired_id)))
            .await
            .is_none()
    );

    // Access token replayed as X-Id-Token (typ: at+jwt) rejected
    assert!(
        verifier
            .authenticate_identity(&make_headers(&access, Some(&access)))
            .await
            .is_none()
    );

    let base_claims =
        |iss: &str, aud: Value, sub: &str, agent_id: &str, exp: u64, nbf: Option<u64>| {
            let mut obj = json!({
                "iss": iss,
                "aud": aud,
                "sub": sub,
                "agent_id": agent_id,
                "iat": now,
                "exp": exp,
            });
            if let Some(n) = nbf {
                obj["nbf"] = json!(n);
            }
            obj
        };

    let rejected_ids = vec![
        // malformed
        "not-a-jwt".to_owned(),
        // alg=none
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "none", "typ": "JWT", "kid": "test-key-1" }),
            base_claims(
                "https://tessera.test",
                json!("tessera-cli"),
                "user-1",
                "user-1",
                now + 60,
                None,
            ),
            true,
        ),
        // wrong typ (at+jwt) even with matching claims
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "ES256", "typ": "at+jwt", "kid": "test-key-1" }),
            base_claims(
                "https://tessera.test",
                json!("tessera-cli"),
                "user-1",
                "user-1",
                now + 60,
                None,
            ),
            false,
        ),
        // wrong signature seed
        sign_custom_jwt(
            [0x99; 32],
            json!({ "alg": "ES256", "typ": "JWT", "kid": "test-key-1" }),
            base_claims(
                "https://tessera.test",
                json!("tessera-cli"),
                "user-1",
                "user-1",
                now + 60,
                None,
            ),
            false,
        ),
        // unknown kid
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "ES256", "typ": "JWT", "kid": "unknown-kid" }),
            base_claims(
                "https://tessera.test",
                json!("tessera-cli"),
                "user-1",
                "user-1",
                now + 60,
                None,
            ),
            false,
        ),
        // issuer mismatch
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "ES256", "typ": "JWT", "kid": "test-key-1" }),
            base_claims(
                "https://evil.test",
                json!("tessera-cli"),
                "user-1",
                "user-1",
                now + 60,
                None,
            ),
            false,
        ),
        // sub mismatch
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "ES256", "typ": "JWT", "kid": "test-key-1" }),
            base_claims(
                "https://tessera.test",
                json!("tessera-cli"),
                "user-2",
                "user-2",
                now + 60,
                None,
            ),
            false,
        ),
        // aud mismatch
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "ES256", "typ": "JWT", "kid": "test-key-1" }),
            base_claims(
                "https://tessera.test",
                json!("tessera-web"),
                "user-1",
                "user-1",
                now + 60,
                None,
            ),
            false,
        ),
        // multi-audience array rejected
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "ES256", "typ": "JWT", "kid": "test-key-1" }),
            base_claims(
                "https://tessera.test",
                json!(["tessera-cli", "other"]),
                "user-1",
                "user-1",
                now + 60,
                None,
            ),
            false,
        ),
        // agent_id != sub rejected
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "ES256", "typ": "JWT", "kid": "test-key-1" }),
            base_claims(
                "https://tessera.test",
                json!("tessera-cli"),
                "user-1",
                "user-evil",
                now + 60,
                None,
            ),
            false,
        ),
        // future nbf rejected
        sign_custom_jwt(
            [0x42; 32],
            json!({ "alg": "ES256", "typ": "JWT", "kid": "test-key-1" }),
            base_claims(
                "https://tessera.test",
                json!("tessera-cli"),
                "user-1",
                "user-1",
                now + 600,
                Some(now + 120),
            ),
            false,
        ),
    ];

    for (idx, bad) in rejected_ids.iter().enumerate() {
        assert!(
            verifier
                .authenticate_identity(&make_headers(&access, Some(bad)))
                .await
                .is_none(),
            "rejection case {idx} unexpectedly succeeded"
        );
    }
}
