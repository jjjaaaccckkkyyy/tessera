#![cfg(feature = "test-support")]

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use p256::ecdsa::signature::{Signer, Verifier};
use p256::ecdsa::{Signature, SigningKey};
use p256::pkcs8::{EncodePrivateKey, EncodePublicKey};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tessera_auth::{
    Auth, AuthConfig, ID_TOKEN_HEADER, JwtVerifier, SigningKeyConfig, test_auth_config,
};
use tokio::net::TcpListener;
use tower::ServiceExt;

#[derive(Clone)]
struct MockKmsKey {
    signing_key: SigningKey,
    key_usage: String,
    signing_algorithms: Vec<String>,
    key_spec: String,
    public_key_der: Vec<u8>,
}

impl MockKmsKey {
    fn p256(seed: [u8; 32]) -> Self {
        let signing_key = SigningKey::from_bytes(&seed.into()).expect("valid P-256 test seed");
        let public_key_der = signing_key
            .verifying_key()
            .to_public_key_der()
            .expect("encode P-256 SPKI DER")
            .as_bytes()
            .to_vec();
        Self {
            signing_key,
            key_usage: "SIGN_VERIFY".to_owned(),
            signing_algorithms: vec!["ECDSA_SHA_256".to_owned()],
            key_spec: "ECC_NIST_P256".to_owned(),
            public_key_der,
        }
    }
}

#[derive(Clone, Default)]
struct MockKmsState {
    keys: Arc<RwLock<HashMap<String, MockKmsKey>>>,
    get_public_key_calls: Arc<AtomicUsize>,
    sign_calls: Arc<AtomicUsize>,
    fail_sign: Arc<AtomicBool>,
}

impl MockKmsState {
    fn insert_key(&self, key_id: impl Into<String>, key: MockKmsKey) {
        self.keys.write().unwrap().insert(key_id.into(), key);
    }

    fn get_public_key_calls(&self) -> usize {
        self.get_public_key_calls.load(Ordering::SeqCst)
    }

    fn sign_calls(&self) -> usize {
        self.sign_calls.load(Ordering::SeqCst)
    }

    fn set_fail_sign(&self, fail: bool) {
        self.fail_sign.store(fail, Ordering::SeqCst);
    }
}

fn kms_json_resp(status: StatusCode, payload: Value) -> Response {
    let mut resp = (status, serde_json::to_vec(&payload).unwrap()).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-amz-json-1.1"),
    );
    resp
}

async fn handle_kms(
    State(state): State<MockKmsState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let target = headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let req: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            return kms_json_resp(
                StatusCode::BAD_REQUEST,
                json!({
                    "__type": "SerializationException",
                    "message": format!("invalid JSON: {err}"),
                }),
            );
        }
    };

    match target {
        "TrentService.GetPublicKey" => {
            state.get_public_key_calls.fetch_add(1, Ordering::SeqCst);
            let Some(key_id) = req.get("KeyId").and_then(Value::as_str) else {
                return kms_json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "__type": "InvalidParameterException", "message": "missing KeyId" }),
                );
            };
            let key = { state.keys.read().unwrap().get(key_id).cloned() };
            let Some(key) = key else {
                return kms_json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "__type": "NotFoundException", "message": format!("unknown key {key_id}") }),
                );
            };
            kms_json_resp(
                StatusCode::OK,
                json!({
                    "KeyId": key_id,
                    "PublicKey": STANDARD.encode(&key.public_key_der),
                    "KeySpec": key.key_spec,
                    "KeyUsage": key.key_usage,
                    "SigningAlgorithms": key.signing_algorithms,
                }),
            )
        }
        "TrentService.Sign" => {
            state.sign_calls.fetch_add(1, Ordering::SeqCst);
            if state.fail_sign.load(Ordering::SeqCst) {
                return kms_json_resp(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({
                        "__type": "KMSInternalException",
                        "message": "simulated KMS Sign outage",
                    }),
                );
            }
            let Some(key_id) = req.get("KeyId").and_then(Value::as_str) else {
                return kms_json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "__type": "InvalidParameterException", "message": "missing KeyId" }),
                );
            };
            if req.get("MessageType").and_then(Value::as_str) != Some("RAW") {
                return kms_json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "__type": "ValidationException", "message": "MessageType must be RAW" }),
                );
            }
            if req.get("SigningAlgorithm").and_then(Value::as_str) != Some("ECDSA_SHA_256") {
                return kms_json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "__type": "ValidationException", "message": "SigningAlgorithm must be ECDSA_SHA_256" }),
                );
            }
            let Some(msg_b64) = req.get("Message").and_then(Value::as_str) else {
                return kms_json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "__type": "InvalidParameterException", "message": "missing Message" }),
                );
            };
            let msg = match STANDARD.decode(msg_b64) {
                Ok(m) => m,
                Err(_) => {
                    return kms_json_resp(
                        StatusCode::BAD_REQUEST,
                        json!({ "__type": "ValidationException", "message": "invalid Message base64" }),
                    );
                }
            };
            let key = { state.keys.read().unwrap().get(key_id).cloned() };
            let Some(key) = key else {
                return kms_json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "__type": "NotFoundException", "message": format!("unknown key {key_id}") }),
                );
            };
            let sig: Signature = key.signing_key.sign(&msg);
            kms_json_resp(
                StatusCode::OK,
                json!({
                    "KeyId": key_id,
                    "Signature": STANDARD.encode(sig.to_der().as_bytes()),
                    "SigningAlgorithm": "ECDSA_SHA_256",
                }),
            )
        }
        _ => kms_json_resp(
            StatusCode::BAD_REQUEST,
            json!({
                "__type": "UnknownOperationException",
                "message": format!("unsupported target: {target}"),
            }),
        ),
    }
}

async fn start_mock_kms(state: MockKmsState) -> (aws_sdk_kms::Client, tokio::task::JoinHandle<()>) {
    let app = Router::new().route("/", post(handle_kms)).with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let creds = aws_sdk_kms::config::Credentials::new("test", "test", None, None, "test");
    let sdk_cfg = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(creds)
        .endpoint_url(format!("http://{addr}"))
        .load()
        .await;
    let client = aws_sdk_kms::Client::new(&sdk_cfg);
    (client, handle)
}

fn kms_auth_config(kid: &str, kms_key_id: &str, public_key_pem: Option<String>) -> AuthConfig {
    let mut cfg = test_auth_config();
    cfg.signing_keys = vec![SigningKeyConfig {
        kid: kid.to_owned(),
        private_key_pem: None,
        kms_key_id: Some(kms_key_id.to_owned()),
        public_key_pem,
        active: true,
    }];
    cfg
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

fn decode_jwt_parts(jwt: &str) -> (String, Value, Value, String) {
    let parts: Vec<&str> = jwt.split('.').collect();
    assert_eq!(parts.len(), 3, "JWT must have 3 dot-separated parts");
    let signing_input = format!("{}.{}", parts[0], parts[1]);
    let header_json: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[0]).unwrap()).unwrap();
    let claims_json: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
    (signing_input, header_json, claims_json, parts[2].to_owned())
}

fn dual_headers(access_token: &str, id_token: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {access_token}")).unwrap(),
    );
    h.insert(ID_TOKEN_HEADER, HeaderValue::from_str(id_token).unwrap());
    h
}

fn bearer_headers(access_token: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {access_token}")).unwrap(),
    );
    h
}

async fn pkce_exchange(
    auth: &Auth,
    app: &Router,
    sub: &str,
    client_id: &str,
    redirect_uri: &str,
    scope: &str,
    nonce: Option<&str>,
) -> (StatusCode, Value) {
    let set_cookie = auth.issue_session(sub).await.unwrap();
    let (verifier, challenge) = pkce_pair("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk");
    let mut auth_uri = format!(
        "/oauth/authorize?response_type=code&client_id={}&redirect_uri={}&code_challenge={}&code_challenge_method=S256&scope={}&state=st1",
        url::form_urlencoded::byte_serialize(client_id.as_bytes()).collect::<String>(),
        url::form_urlencoded::byte_serialize(redirect_uri.as_bytes()).collect::<String>(),
        challenge,
        url::form_urlencoded::byte_serialize(scope.as_bytes()).collect::<String>(),
    );
    if let Some(n) = nonce {
        auth_uri.push_str(&format!("&nonce={n}"));
    }
    let (status, resp_headers, _) = send(
        app,
        Method::GET,
        &auth_uri,
        bff_headers(&set_cookie, auth.origin()),
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::FOUND);
    let loc = resp_headers
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap();
    let loc_url = url::Url::parse(loc).unwrap();
    let code = loc_url
        .query_pairs()
        .find(|(k, _)| k == "code")
        .map(|(_, v)| v.into_owned())
        .expect("redirect must include code");

    let (h, b) = form_body(&[
        ("grant_type", "authorization_code"),
        ("code", &code),
        ("client_id", client_id),
        ("redirect_uri", redirect_uri),
        ("code_verifier", &verifier),
    ]);
    let (tok_status, _, tok_bytes) = send(app, Method::POST, "/oauth/token", h, b).await;
    let tok_json: Value = serde_json::from_slice(&tok_bytes).unwrap();
    (tok_status, tok_json)
}

#[tokio::test]
async fn kms_and_bare_key_jwks_are_byte_identical_and_tokens_cross_verify() {
    let seed = [0x42; 32];
    let key_id = "arn:aws:kms:us-east-1:123456789012:key/p256-test-1";
    let state = MockKmsState::default();
    state.insert_key(key_id, MockKmsKey::p256(seed));
    let (kms_client, server) = start_mock_kms(state.clone()).await;

    let bare_auth = Auth::memory(test_auth_config()).unwrap();
    let kms_auth = Auth::memory_with_kms(kms_auth_config("test-key-1", key_id, None), kms_client)
        .await
        .unwrap();

    assert_eq!(state.get_public_key_calls(), 1);
    assert_eq!(state.sign_calls(), 0);
    assert_eq!(kms_auth.jwks_json(), bare_auth.jwks_json());

    let bare_app = bare_auth.router();
    let kms_app = kms_auth.router();

    let (bare_jwks_status, _, bare_jwks_body) = send(
        &bare_app,
        Method::GET,
        "/.well-known/jwks.json",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    let (kms_jwks_status, _, kms_jwks_body) = send(
        &kms_app,
        Method::GET,
        "/.well-known/jwks.json",
        HeaderMap::new(),
        Body::empty(),
    )
    .await;
    assert_eq!(bare_jwks_status, StatusCode::OK);
    assert_eq!(kms_jwks_status, StatusCode::OK);
    assert_eq!(kms_jwks_body, bare_jwks_body);

    let (bare_status, bare_tok) = pkce_exchange(
        &bare_auth,
        &bare_app,
        "user-parity",
        "tessera-cli",
        "http://127.0.0.1/callback",
        "openid prompts:write tasks:read",
        Some("nonce-123"),
    )
    .await;
    assert_eq!(bare_status, StatusCode::OK);

    let (kms_status, kms_tok) = pkce_exchange(
        &kms_auth,
        &kms_app,
        "user-parity",
        "tessera-cli",
        "http://127.0.0.1/callback",
        "openid prompts:write tasks:read",
        Some("nonce-123"),
    )
    .await;
    assert_eq!(kms_status, StatusCode::OK);
    assert_eq!(state.sign_calls(), 2);

    let local_sk = SigningKey::from_bytes(&seed.into()).unwrap();
    let local_vk = *local_sk.verifying_key();
    for field in ["access_token", "id_token"] {
        let kms_jwt = kms_tok[field].as_str().unwrap();
        let bare_jwt = bare_tok[field].as_str().unwrap();

        let (kms_input, kms_header, kms_claims, kms_sig_b64) = decode_jwt_parts(kms_jwt);
        let (_, bare_header, bare_claims, _) = decode_jwt_parts(bare_jwt);

        let sig_bytes = URL_SAFE_NO_PAD
            .decode(&kms_sig_b64)
            .expect("valid base64url signature");
        assert_eq!(
            sig_bytes.len(),
            64,
            "{field} ES256 signature must be 64-byte raw r||s"
        );
        let sig = Signature::from_slice(&sig_bytes).expect("valid 64-byte P-256 signature");
        assert!(
            local_vk.verify(kms_input.as_bytes(), &sig).is_ok(),
            "{field} KMS signature must verify with local bare P-256 key"
        );
        assert_eq!(kms_header, bare_header, "{field} header mismatch");
        assert_eq!(kms_header["alg"], "ES256");
        assert_eq!(kms_header["kid"], "test-key-1");

        let kms_keys: BTreeSet<&str> = kms_claims
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let bare_keys: BTreeSet<&str> = bare_claims
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(kms_keys, bare_keys, "{field} claim keys mismatch");
    }

    let kms_access = kms_tok["access_token"].as_str().unwrap();
    let kms_id = kms_tok["id_token"].as_str().unwrap();
    let bare_access = bare_tok["access_token"].as_str().unwrap();
    let bare_id = bare_tok["id_token"].as_str().unwrap();

    let bare_verifier = JwtVerifier::from_jwks_value(
        bare_auth.issuer(),
        vec![bare_auth.audience().to_owned()],
        &bare_auth.jwks_json(),
    )
    .unwrap();
    let kms_verifier = JwtVerifier::from_jwks_value(
        kms_auth.issuer(),
        vec![kms_auth.audience().to_owned()],
        &kms_auth.jwks_json(),
    )
    .unwrap();

    // Cross-verify KMS tokens everywhere.
    assert!(
        kms_auth
            .authenticate(&bearer_headers(kms_access))
            .await
            .is_some()
    );
    assert!(
        bare_auth
            .authenticate(&bearer_headers(kms_access))
            .await
            .is_some()
    );
    assert!(
        bare_verifier
            .authenticate_identity(&dual_headers(kms_access, kms_id))
            .await
            .is_some()
    );
    assert!(
        kms_verifier
            .authenticate_identity(&dual_headers(kms_access, kms_id))
            .await
            .is_some()
    );

    // Cross-verify bare-key tokens everywhere.
    assert!(
        bare_auth
            .authenticate(&bearer_headers(bare_access))
            .await
            .is_some()
    );
    assert!(
        kms_auth
            .authenticate(&bearer_headers(bare_access))
            .await
            .is_some()
    );
    assert!(
        bare_verifier
            .authenticate_identity(&dual_headers(bare_access, bare_id))
            .await
            .is_some()
    );
    assert!(
        kms_verifier
            .authenticate_identity(&dual_headers(bare_access, bare_id))
            .await
            .is_some()
    );

    // Verification is strictly stateless: zero additional KMS calls.
    assert_eq!(state.get_public_key_calls(), 1);
    assert_eq!(state.sign_calls(), 2);

    server.abort();
}

async fn spawn_mail_server() -> (String, Arc<Mutex<Vec<Value>>>) {
    let captured: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let state = captured.clone();
    let app = Router::new().route(
        "/send",
        post(move |axum::Json(body): axum::Json<Value>| {
            let state = state.clone();
            async move {
                state.lock().unwrap().push(body);
                StatusCode::ACCEPTED
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/send"), captured)
}

async fn enroll_via_otp(
    app: &Router,
    mails: &Arc<Mutex<Vec<Value>>>,
    email: &str,
) -> (String, HeaderMap) {
    let mut start_headers = HeaderMap::new();
    start_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let (status, _, start_bytes) = send(
        app,
        Method::POST,
        "/identity/otp/start",
        start_headers,
        Body::from(serde_json::to_vec(&json!({ "email": email })).unwrap()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let start: Value = serde_json::from_slice(&start_bytes).unwrap();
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
    let mut verify_headers = HeaderMap::new();
    verify_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let (status, headers, verify_bytes) = send(
        app,
        Method::POST,
        "/identity/otp/verify",
        verify_headers,
        Body::from(
            serde_json::to_vec(&json!({ "challengeId": challenge_id, "code": code })).unwrap(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let verify: Value = serde_json::from_slice(&verify_bytes).unwrap();
    (verify["sub"].as_str().unwrap().to_owned(), headers)
}

#[tokio::test]
async fn kms_oauth_refresh_device_profile_and_live_rotation() {
    let seed1 = [0x42; 32];
    let seed2 = [0x77; 32];
    let key1_id = "arn:aws:kms:us-east-1:123456789012:key/p256-key-1";
    let key2_id = "arn:aws:kms:us-east-1:123456789012:key/p256-key-2";

    let state = MockKmsState::default();
    state.insert_key(key1_id, MockKmsKey::p256(seed1));
    state.insert_key(key2_id, MockKmsKey::p256(seed2));
    let (kms_client, server) = start_mock_kms(state.clone()).await;

    let (mail_url, mails) = spawn_mail_server().await;
    let bare_auth = Auth::memory(test_auth_config()).unwrap();
    let mut kms_cfg = kms_auth_config("test-key-1", key1_id, None);
    kms_cfg.mail_url = mail_url;
    let kms_auth = Auth::memory_with_kms(kms_cfg, kms_client).await.unwrap();
    let app = kms_auth.router();

    // Enroll a real user via OTP and update displayName via PATCH /identity/profile
    // so agent_name appears in KMS-signed id_tokens.
    let (sub, session) = enroll_via_otp(&app, &mails, "kms-agent@example.com").await;
    let mut profile_headers = bff_headers(&session, kms_auth.origin());
    profile_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let (prof_status, _, _) = send(
        &app,
        Method::PATCH,
        "/identity/profile",
        profile_headers,
        Body::from(r#"{"displayName":"Tessera KMS Agent"}"#),
    )
    .await;
    assert_eq!(prof_status, StatusCode::OK);

    // PKCE exchange.
    let (pkce_status, tok1) = pkce_exchange(
        &kms_auth,
        &app,
        &sub,
        "tessera-cli",
        "http://127.0.0.1/callback",
        "openid prompts:write tasks:read",
        Some("n1"),
    )
    .await;
    assert_eq!(pkce_status, StatusCode::OK);
    let access1 = tok1["access_token"].as_str().unwrap().to_owned();
    let id1 = tok1["id_token"].as_str().unwrap().to_owned();
    let refresh1 = tok1["refresh_token"].as_str().unwrap().to_owned();

    let verifier = JwtVerifier::from_jwks_value(
        kms_auth.issuer(),
        vec![kms_auth.audience().to_owned()],
        &kms_auth.jwks_json(),
    )
    .unwrap();
    let ident1 = verifier
        .authenticate_identity(&dual_headers(&access1, &id1))
        .await
        .expect("PKCE KMS identity should verify");
    assert_eq!(ident1.agent_id, sub);
    assert_eq!(ident1.agent_name.as_deref(), Some("Tessera KMS Agent"));

    // Refresh rotation.
    let (h, b) = form_body(&[
        ("grant_type", "refresh_token"),
        ("refresh_token", &refresh1),
        ("client_id", "tessera-cli"),
        ("scope", "openid tasks:read"),
    ]);
    let (ref_status, _, ref_bytes) = send(&app, Method::POST, "/oauth/token", h, b).await;
    assert_eq!(ref_status, StatusCode::OK);
    let ref_tok: Value = serde_json::from_slice(&ref_bytes).unwrap();
    let ref_ident = verifier
        .authenticate_identity(&dual_headers(
            ref_tok["access_token"].as_str().unwrap(),
            ref_tok["id_token"].as_str().unwrap(),
        ))
        .await
        .expect("refreshed KMS identity should verify");
    assert_eq!(ref_ident.agent_name.as_deref(), Some("Tessera KMS Agent"));

    // Device authorization grant.
    let (dh, db) = form_body(&[("client_id", "tessera-cli"), ("scope", "openid tasks:read")]);
    let (dev_status, _, dev_bytes) =
        send(&app, Method::POST, "/oauth/device_authorization", dh, db).await;
    assert_eq!(dev_status, StatusCode::OK);
    let dev_json: Value = serde_json::from_slice(&dev_bytes).unwrap();
    let device_code = dev_json["device_code"].as_str().unwrap();
    let user_code = dev_json["user_code"].as_str().unwrap();

    let mut vh = bff_headers(&session, kms_auth.origin());
    vh.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let (v_status, _, _) = send(
        &app,
        Method::POST,
        "/oauth/device/verify",
        vh,
        Body::from(
            serde_json::to_vec(&json!({ "user_code": user_code, "approve": true })).unwrap(),
        ),
    )
    .await;
    assert_eq!(v_status, StatusCode::OK);

    let (ph, pb) = form_body(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ("device_code", device_code),
        ("client_id", "tessera-cli"),
    ]);
    let (poll_status, _, poll_bytes) = send(&app, Method::POST, "/oauth/token", ph, pb).await;
    assert_eq!(poll_status, StatusCode::OK);
    let poll_tok: Value = serde_json::from_slice(&poll_bytes).unwrap();
    let dev_ident = verifier
        .authenticate_identity(&dual_headers(
            poll_tok["access_token"].as_str().unwrap(),
            poll_tok["id_token"].as_str().unwrap(),
        ))
        .await
        .expect("device KMS identity should verify");
    assert_eq!(dev_ident.agent_name.as_deref(), Some("Tessera KMS Agent"));

    // Live rotation to key-2.
    let key2_pem = gen_pem_from_seed(seed2);
    bare_auth.rotate_signing_key("key-2", &key2_pem).unwrap();
    kms_auth
        .rotate_kms_signing_key("key-2", key2_id)
        .await
        .unwrap();
    assert_eq!(kms_auth.active_kid(), "key-2");
    assert_eq!(
        serde_json::to_vec(&kms_auth.jwks_json()).unwrap(),
        serde_json::to_vec(&bare_auth.jwks_json()).unwrap()
    );

    let (pkce2_status, tok2) = pkce_exchange(
        &kms_auth,
        &app,
        &sub,
        "tessera-cli",
        "http://127.0.0.1/callback",
        "openid tasks:read",
        None,
    )
    .await;
    assert_eq!(pkce2_status, StatusCode::OK);
    let access2 = tok2["access_token"].as_str().unwrap();
    let id2 = tok2["id_token"].as_str().unwrap();
    let (_, access2_hdr, _, _) = decode_jwt_parts(access2);
    let (_, id2_hdr, _, _) = decode_jwt_parts(id2);
    assert_eq!(access2_hdr["kid"], "key-2");
    assert_eq!(id2_hdr["kid"], "key-2");

    // Both old and new tokens verify during rotation.
    assert!(
        kms_auth
            .authenticate(&bearer_headers(&access1))
            .await
            .is_some()
    );
    assert!(
        kms_auth
            .authenticate(&bearer_headers(access2))
            .await
            .is_some()
    );

    // Retire test-key-1: old tokens stop verifying, key-2 tokens still verify.
    kms_auth.retire_verifying_key("test-key-1").unwrap();
    assert!(
        kms_auth
            .authenticate(&bearer_headers(&access1))
            .await
            .is_none()
    );
    assert!(
        kms_auth
            .authenticate(&bearer_headers(access2))
            .await
            .is_some()
    );

    server.abort();
}

#[tokio::test]
async fn kms_config_boundary_validation_and_error_handling() {
    let seed = [0x42; 32];
    let other_seed = [0x99; 32];
    let valid_key_id = "kms-valid-p256";
    let encrypt_key_id = "kms-encrypt-only";
    let wrong_alg_key_id = "kms-ed25519";

    let state = MockKmsState::default();
    state.insert_key(valid_key_id, MockKmsKey::p256(seed));
    state.insert_key(
        encrypt_key_id,
        MockKmsKey {
            key_usage: "ENCRYPT_DECRYPT".to_owned(),
            ..MockKmsKey::p256(seed)
        },
    );
    state.insert_key(
        wrong_alg_key_id,
        MockKmsKey {
            key_spec: "ECC_NIST_EDWARDS25519".to_owned(),
            signing_algorithms: vec!["ED25519_SHA_512".to_owned()],
            ..MockKmsKey::p256(seed)
        },
    );
    let (kms_client, server) = start_mock_kms(state.clone()).await;

    // 1. Both kmsKeyId and privateKeyPem rejected.
    let mut both_cfg = test_auth_config();
    both_cfg.signing_keys = vec![SigningKeyConfig {
        kid: "both".to_owned(),
        private_key_pem: Some(gen_pem_from_seed(seed)),
        kms_key_id: Some(valid_key_id.to_owned()),
        public_key_pem: None,
        active: true,
    }];
    let err = Auth::memory_with_kms(both_cfg, kms_client.clone())
        .await
        .err()
        .expect("both kmsKeyId and privateKeyPem must fail")
        .to_string();
    assert!(
        err.contains("cannot set both kmsKeyId and privateKeyPem"),
        "unexpected error: {err}"
    );

    // 2. Empty/whitespace kmsKeyId rejected.
    let err = Auth::memory_with_kms(kms_auth_config("empty", "   \t ", None), kms_client.clone())
        .await
        .err()
        .expect("whitespace kmsKeyId must fail")
        .to_string();
    assert!(
        err.contains("kmsKeyId must not be empty"),
        "unexpected: {err}"
    );

    // 3. kmsKeyId on Auth::memory (no KMS client) rejected.
    let err = Auth::memory(kms_auth_config("no-kms", valid_key_id, None))
        .err()
        .expect("kmsKeyId without KMS client must fail")
        .to_string();
    assert!(
        err.contains("Auth::new_with_kms") || err.contains("Auth::memory_with_kms"),
        "unexpected error: {err}"
    );

    // 4. Non-SIGN_VERIFY usage rejected.
    assert!(
        Auth::memory_with_kms(
            kms_auth_config("enc", encrypt_key_id, None),
            kms_client.clone(),
        )
        .await
        .is_err()
    );

    // 5. Key lacking ECDSA_SHA_256 rejected.
    assert!(
        Auth::memory_with_kms(
            kms_auth_config("ed25519", wrong_alg_key_id, None),
            kms_client.clone(),
        )
        .await
        .is_err()
    );

    // 6. Mismatched publicKeyPem rejected.
    let wrong_pub_pem = SigningKey::from_bytes(&other_seed.into())
        .unwrap()
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    assert!(
        Auth::memory_with_kms(
            kms_auth_config("mismatch", valid_key_id, Some(wrong_pub_pem)),
            kms_client.clone(),
        )
        .await
        .is_err()
    );

    // 7. Bare-key config passed to Auth::memory_with_kms makes 0 KMS calls.
    let calls_before = state.get_public_key_calls();
    let _bare_via_with_kms = Auth::memory_with_kms(test_auth_config(), kms_client.clone())
        .await
        .unwrap();
    assert_eq!(state.get_public_key_calls(), calls_before);

    // 8. KMS Sign outage returns 500 server_error on /oauth/token without panicking.
    let kms_auth = Auth::memory_with_kms(
        kms_auth_config("outage-key", valid_key_id, None),
        kms_client,
    )
    .await
    .unwrap();
    let app = kms_auth.router();
    state.set_fail_sign(true);
    let (status, body) = pkce_exchange(
        &kms_auth,
        &app,
        "user-outage",
        "tessera-cli",
        "http://127.0.0.1/callback",
        "openid tasks:read",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["error"], "server_error");

    server.abort();
}

#[tokio::test]
#[cfg_attr(
    not(feature = "it-dynamodb"),
    ignore = "requires LocalStack KMS + DynamoDB"
)]
async fn live_localstack_kms_p256_signing_and_jwks() {
    use aws_sdk_kms::types::{KeySpec, KeyUsageType};
    use tessera_auth::ensure_auth_table;

    let endpoint = std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
        .expect("TEST_DYNAMODB_ENDPOINT_URL must be set for it-dynamodb");
    let sdk_cfg = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
            "test", "test", None, None, "it",
        ))
        .endpoint_url(endpoint)
        .load()
        .await;
    let ddb_client = aws_sdk_dynamodb::Client::new(&sdk_cfg);
    let kms_client = aws_sdk_kms::Client::new(&sdk_cfg);

    let table = format!("tessera-auth-kms-it-{}", uuid::Uuid::new_v4().simple());
    ensure_auth_table(&ddb_client, &table).await.unwrap();

    let created = kms_client
        .create_key()
        .description("tessera live LocalStack P-256 test key")
        .key_spec(KeySpec::EccNistP256)
        .key_usage(KeyUsageType::SignVerify)
        .send()
        .await
        .expect("create ECC_NIST_P256 KMS key in LocalStack");
    let kms_key_id = created
        .key_metadata()
        .expect("KMS key metadata")
        .key_id()
        .to_owned();

    let mut cfg = kms_auth_config("localstack-p256-1", &kms_key_id, None);
    cfg.table = table.clone();
    let auth = Auth::new_with_kms(cfg, ddb_client.clone(), kms_client.clone())
        .await
        .expect("Auth::new_with_kms with LocalStack P-256 key");
    let app = auth.router();

    let (status, jwks_bytes) = {
        let (s, _, b) = send(
            &app,
            Method::GET,
            "/.well-known/jwks.json",
            HeaderMap::new(),
            Body::empty(),
        )
        .await;
        (s, b)
    };
    assert_eq!(status, StatusCode::OK);
    let jwks: Value = serde_json::from_slice(&jwks_bytes).unwrap();
    let key = &jwks["keys"][0];
    assert_eq!(key["kty"], "EC");
    assert_eq!(key["crv"], "P-256");
    assert_eq!(key["alg"], "ES256");
    assert_eq!(key["kid"], "localstack-p256-1");

    let (tok_status, tok) = pkce_exchange(
        &auth,
        &app,
        "user-localstack-kms",
        "tessera-cli",
        "http://127.0.0.1/callback",
        "openid prompts:write tasks:read",
        Some("nonce-ls"),
    )
    .await;
    assert_eq!(tok_status, StatusCode::OK);

    let access = tok["access_token"].as_str().unwrap();
    let id = tok["id_token"].as_str().unwrap();

    for (field, jwt) in [("access_token", access), ("id_token", id)] {
        let (_, hdr, _, sig_b64) = decode_jwt_parts(jwt);
        assert_eq!(hdr["alg"], "ES256", "{field} alg must be ES256");
        assert_eq!(hdr["kid"], "localstack-p256-1");
        let sig_bytes = URL_SAFE_NO_PAD
            .decode(&sig_b64)
            .expect("valid base64url signature");
        assert_eq!(
            sig_bytes.len(),
            64,
            "{field} ES256 signature must be raw 64 bytes"
        );
    }

    let principal = auth
        .authenticate(&bearer_headers(access))
        .await
        .expect("Auth::authenticate should accept LocalStack KMS token");
    assert_eq!(principal.sub, "user-localstack-kms");

    let verifier =
        JwtVerifier::from_jwks_value(auth.issuer(), vec![auth.audience().to_owned()], &jwks)
            .unwrap();
    let identity = verifier
        .authenticate_identity(&dual_headers(access, id))
        .await
        .expect("JwtVerifier should accept LocalStack KMS tokens");
    assert_eq!(identity.agent_id, "user-localstack-kms");

    let _ = ddb_client.delete_table().table_name(&table).send().await;
    let _ = kms_client
        .schedule_key_deletion()
        .key_id(&kms_key_id)
        .pending_window_in_days(7)
        .send()
        .await;
}
