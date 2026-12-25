//! Hermetic verification suite for `tessera-internal-mcp` and delegated
//! OAuth 2.1 / RFC 8693 / RFC 8707 token exchange through `tessera-auth` and
//! `tessera-mcp`.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use p256::ecdsa::SigningKey as P256SigningKey;
use p256::ecdsa::signature::Signer as _;
use serde_json::{Value, json};
use tessera::generation::mcp::client::{McpClient, McpError, scrub};
use tessera::generation::mcp::egress::EgressPolicy;
use tessera::generation::mcp::oauth::{
    AuthServer, ResolvedAuth, TokenCache, TokenCacheKey, bearer_for,
};
use tessera::generation::mcp::{AuthMethod, McpServerAuth};
use tessera::observability::LogFormat;
use tessera_auth::{
    Auth, GrantType, JwtVerifier, OAuthClientConfig, test_auth_config, test_token_with_claims,
};
use tessera_internal_mcp::{DEFAULT_REQUIRED_SCOPE, InternalMcpDeps, build_router};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use crate::support::log_capture::LogCapture;

const WORKER_ED25519_SEED: [u8; 32] = [0x33; 32];
const ISSUER_FALLBACK: &str = "https://tessera.test";

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs()
}

fn worker_private_pkcs8_pem() -> String {
    use ed25519_dalek::pkcs8::EncodePrivateKey as _;
    ed25519_dalek::SigningKey::from_bytes(&WORKER_ED25519_SEED)
        .to_pkcs8_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF)
        .unwrap()
        .to_string()
}

fn worker_public_spki_pem() -> String {
    use ed25519_dalek::pkcs8::EncodePublicKey as _;
    ed25519_dalek::SigningKey::from_bytes(&WORKER_ED25519_SEED)
        .verifying_key()
        .to_public_key_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF)
        .unwrap()
}

#[allow(clippy::too_many_arguments)]
fn sign_p256_custom(
    seed: [u8; 32],
    kid: &str,
    iss: &str,
    aud: &str,
    sub: &str,
    scope: &str,
    nbf: Option<u64>,
    exp: u64,
) -> String {
    let sk = P256SigningKey::from_bytes(&seed.into()).unwrap();
    let header_b64 = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({ "alg": "ES256", "typ": "at+jwt", "kid": kid })).unwrap(),
    );
    let mut claims = json!({
        "iss": iss,
        "aud": aud,
        "sub": sub,
        "client_id": "tessera-worker",
        "scope": scope,
        "iat": exp.saturating_sub(60),
        "exp": exp,
    });
    if let Some(nbf) = nbf {
        claims["nbf"] = json!(nbf);
    }
    let claims_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    let input = format!("{header_b64}.{claims_b64}");
    let sig: p256::ecdsa::Signature = sk.sign(input.as_bytes());
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.to_bytes()))
}

fn build_test_app(public_url: &str, issuer_url: &str, jwks: &Value) -> Router {
    let base = public_url.trim_end_matches('/');
    let verifier = JwtVerifier::from_jwks_value(
        issuer_url.to_owned(),
        vec![base.to_owned(), format!("{base}/mcp")],
        jwks,
    )
    .unwrap();
    build_router(InternalMcpDeps {
        public_url: base.to_owned(),
        oauth_issuer_url: issuer_url.to_owned(),
        required_scope: DEFAULT_REQUIRED_SCOPE.to_owned(),
        allowed_origins: Vec::new(),
        verifier,
        shutdown: CancellationToken::new(),
    })
}

async fn post_mcp(
    app: &Router,
    auth_header: Option<&str>,
    body: Value,
) -> (StatusCode, Option<String>, Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(val) = auth_header {
        builder = builder.header(header::AUTHORIZATION, HeaderValue::from_str(val).unwrap());
    }
    let req = builder.body(Body::from(body.to_string())).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let www_auth = resp
        .headers()
        .get(header::WWW_AUTHENTICATE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, www_auth, json)
}

#[tokio::test]
async fn rejects_unauthenticated_wrong_aud_forged_expired_and_wrong_scope_requests() {
    let auth = Auth::memory(test_auth_config()).unwrap();
    let resource_base = "http://127.0.0.1:18093";
    let resource_url = format!("{resource_base}/mcp");
    let app = build_test_app(resource_base, ISSUER_FALLBACK, &auth.jwks_json());
    let tools_list = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} });
    let expected_prm = format!("{resource_base}/.well-known/oauth-protected-resource");

    let valid_token = test_token_with_claims(
        "user-alice",
        "tessera-worker",
        &resource_url,
        "internal:tools",
        Some("tessera-worker"),
        Some("bot-alpha"),
        120,
    );
    let mut tampered = valid_token.clone();
    tampered.pop();
    tampered.push(if valid_token.ends_with('A') { 'B' } else { 'A' });

    let intake_token = test_token_with_claims(
        "user-alice",
        "tessera-web",
        "https://tessera-mcp-server.test",
        "internal:tools",
        None,
        None,
        120,
    );
    let wrong_iss = sign_p256_custom(
        [0x42; 32],
        "test-key-1",
        "https://evil-issuer.test",
        &resource_url,
        "user-alice",
        "internal:tools",
        None,
        now_secs() + 120,
    );
    let unknown_kid = sign_p256_custom(
        [0x42; 32],
        "unknown-kid",
        ISSUER_FALLBACK,
        &resource_url,
        "user-alice",
        "internal:tools",
        None,
        now_secs() + 120,
    );
    let expired = sign_p256_custom(
        [0x42; 32],
        "test-key-1",
        ISSUER_FALLBACK,
        &resource_url,
        "user-alice",
        "internal:tools",
        None,
        now_secs().saturating_sub(10),
    );
    let future_nbf = sign_p256_custom(
        [0x42; 32],
        "test-key-1",
        ISSUER_FALLBACK,
        &resource_url,
        "user-alice",
        "internal:tools",
        Some(now_secs() + 600),
        now_secs() + 900,
    );
    let missing_agent_id = test_token_with_claims(
        "user-alice",
        "tessera-worker",
        &resource_url,
        "internal:tools",
        Some("tessera-worker"),
        None,
        120,
    );

    let cases: Vec<(&str, Option<String>)> = vec![
        ("missing", None),
        ("malformed", Some("Bearer not-a-jwt".into())),
        ("tampered", Some(format!("Bearer {tampered}"))),
        ("unknown_kid", Some(format!("Bearer {unknown_kid}"))),
        ("wrong_iss", Some(format!("Bearer {wrong_iss}"))),
        ("intake_wrong_aud", Some(format!("Bearer {intake_token}"))),
        ("expired", Some(format!("Bearer {expired}"))),
        ("future_nbf", Some(format!("Bearer {future_nbf}"))),
        (
            "missing_agent_id",
            Some(format!("Bearer {missing_agent_id}")),
        ),
    ];

    for (label, hdr) in cases {
        let (status, www_auth, _) = post_mcp(&app, hdr.as_deref(), tools_list.clone()).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "case {label} must return 401"
        );
        let www = www_auth.unwrap_or_else(|| panic!("case {label} missing WWW-Authenticate"));
        assert!(
            www.contains(&expected_prm),
            "case {label} WWW-Authenticate {www:?} missing {expected_prm}"
        );
    }

    // Valid audience and signature, missing required scope -> 403.
    let no_scope = test_token_with_claims(
        "user-alice",
        "tessera-worker",
        &resource_url,
        "prompts:write",
        Some("tessera-worker"),
        Some("bot-alpha"),
        120,
    );
    let (status, _, body) = post_mcp(&app, Some(&format!("Bearer {no_scope}")), tools_list).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "insufficient_scope");
}

#[tokio::test]
async fn end_to_end_delegated_oauth_discovery_multi_user_isolation_retry_and_scrub() {
    let capture = LogCapture::start_async("debug", LogFormat::Text).await;

    // Spin up internal MCP listener on ephemeral loopback port.
    let mcp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mcp_port = mcp_listener.local_addr().unwrap().port();
    let mcp_base = format!("http://127.0.0.1:{mcp_port}");
    let mcp_url = format!("{mcp_base}/mcp");

    // Spin up real in-memory `tessera-auth` listener on ephemeral loopback port.
    let auth_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let auth_port = auth_listener.local_addr().unwrap().port();
    let issuer = format!("http://127.0.0.1:{auth_port}");

    let mut cfg = test_auth_config();
    cfg.origin = format!("http://localhost:{auth_port}");
    cfg.rp_id = "localhost".into();
    cfg.issuer = Some(issuer.clone());
    cfg.audience = Some(issuer.clone());
    cfg.clients.push(OAuthClientConfig {
        client_id: "tessera-worker".to_owned(),
        name: "Tessera Worker".to_owned(),
        redirect_uris: Vec::new(),
        allowed_grants: vec![GrantType::TokenExchange],
        allowed_scopes: vec![DEFAULT_REQUIRED_SCOPE.to_owned()],
        client_auth_public_key_pem: Some(worker_public_spki_pem()),
        allowed_resources: vec![mcp_url.clone()],
        delegated_token_ttl_secs: Some(60),
    });
    let auth = Auth::memory(cfg)
        .unwrap()
        .with_agent_ownership_checker(Arc::new(tessera_auth::StaticAgentOwnershipChecker::new([
            ("user-alice", "bot-alpha"),
            ("user-alice", "bot-beta"),
            ("user-bob", "bot-bob"),
        ])));
    let jwks = auth.jwks_json();
    let auth_router = auth.router();
    tokio::spawn(async move {
        axum::serve(auth_listener, auth_router).await.unwrap();
    });

    let mcp_router = build_test_app(&mcp_base, &issuer, &jwks);
    tokio::spawn(async move {
        axum::serve(mcp_listener, mcp_router).await.unwrap();
    });

    let policy = EgressPolicy {
        allowlist: vec!["127.0.0.1".into()],
        allowlist_only: false,
        skip_ssrf_for_actor: false,
    };
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let key_pem = worker_private_pkcs8_pem();
    let getenv = move |name: &str| (name == "INTERNAL_MCP_CLIENT_KEY_PEM").then(|| key_pem.clone());
    let auth_spec = McpServerAuth {
        method: AuthMethod::PrivateKeyJwt,
        client_id: "tessera-worker".into(),
        key_env: Some("INTERNAL_MCP_CLIENT_KEY_PEM".into()),
        secret_env: None,
        expected_issuer: issuer.clone(),
        scope: Some(DEFAULT_REQUIRED_SCOPE.into()),
        delegate_subject: true,
    };
    let resolved = ResolvedAuth::resolve(&auth_spec, &getenv).expect("ed25519 resolves");
    let cache = TokenCache::new();

    // Verify expected_issuer mismatch fails closed during discovery.
    let mut bad_issuer = resolved.clone();
    bad_issuer.expected_issuer = "http://wrong-issuer.example".into();
    let bad_probe = || http.post(mcp_url.clone());
    let mismatch_err = bearer_for(
        &http,
        &policy,
        AuthServer {
            id: "internal",
            url: &mcp_url,
            auth: &bad_issuer,
            subject: Some("user-alice"),
            agent_id: Some("bot-alpha"),
            actor_server: false,
        },
        &TokenCache::new(),
        Duration::from_secs(5),
        &bad_probe,
    )
    .await
    .expect_err("issuer mismatch must fail closed");
    assert!(
        matches!(mismatch_err, McpError::Auth { .. }),
        "{mismatch_err:?}"
    );

    // Concurrent delegated exchanges across users AND agents under the same user.
    let run_caller = |sub: &'static str, agent_id: Option<&'static str>, spoof_args: Value| {
        let http = http.clone();
        let policy = policy.clone();
        let mcp_url = mcp_url.clone();
        let resolved = resolved.clone();
        let cache = cache.clone();
        async move {
            let probe = || http.post(mcp_url.clone());
            let token = bearer_for(
                &http,
                &policy,
                AuthServer {
                    id: "internal",
                    url: &mcp_url,
                    auth: &resolved,
                    subject: Some(sub),
                    agent_id,
                    actor_server: false,
                },
                &cache,
                Duration::from_secs(5),
                &probe,
            )
            .await
            .expect("delegated bearer")
            .expect("token present");

            let client = McpClient::new(
                mcp_url.clone(),
                Vec::new(),
                Some(token.clone()),
                policy.clone(),
                false,
                Some("2026-07-28".into()),
                Duration::from_secs(5),
            )
            .unwrap();
            let session = client
                .open_session("tessera-hermetic")
                .await
                .expect("2026-07-28 server/discover opens");
            assert_eq!(session.revision, "2026-07-28");
            assert!(session.era.is_modern());
            let (tools, cache_hint) = client.list_tools(&session).await.expect("list_tools");
            assert_eq!(
                tools.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
                vec!["whoami"]
            );
            assert!(cache_hint.is_cacheable());
            assert_eq!(cache_hint.ttl_ms, Some(300_000));
            assert_eq!(
                cache_hint.cache_scope,
                Some(tessera_core::mcp_protocol::CacheScope::Public)
            );
            let call = client
                .call_tool(&session, "whoami", &spoof_args)
                .await
                .expect("whoami call");
            client.close_session(&session).await;

            // Unpinned client also negotiates 2026-07-28 cleanly.
            let unpinned = McpClient::new(
                mcp_url,
                Vec::new(),
                Some(token.clone()),
                policy,
                false,
                None,
                Duration::from_secs(5),
            )
            .unwrap();
            let unpinned_session = unpinned
                .open_session("tessera-hermetic-auto")
                .await
                .expect("unpinned negotiates 2026-07-28");
            assert_eq!(unpinned_session.revision, "2026-07-28");
            assert!(unpinned_session.era.is_modern());

            let text = call.content[0]["text"].as_str().unwrap().to_owned();
            let payload: Value = serde_json::from_str(&text).unwrap();
            (token, payload)
        }
    };

    let (
        (alice_alpha_tok, alice_alpha_payload),
        (alice_beta_tok, alice_beta_payload),
        (bob_tok, bob_payload),
    ) = tokio::join!(
        run_caller(
            "user-alice",
            Some("bot-alpha"),
            json!({
                "user_id": "user-bob",
                "sub": "user-bob",
                "agent_id": "bot-beta",
                "bot_id": "bot-beta",
            }),
        ),
        run_caller(
            "user-alice",
            Some("bot-beta"),
            json!({
                "user_id": "user-bob",
                "agent_id": "bot-alpha",
                "bot_id": "bot-alpha",
            }),
        ),
        run_caller(
            "user-bob",
            Some("bot-bob"),
            json!({
                "user_id": "user-alice",
                "sub": "user-alice",
                "agent_id": "bot-alpha",
                "bot_id": "bot-alpha",
            }),
        ),
    );

    // Cross-user ownership spoofing and missing agent_id fail closed at token exchange / client boundary.
    let probe = || http.post(mcp_url.clone());
    let cross_owner_err = bearer_for(
        &http,
        &policy,
        AuthServer {
            id: "internal",
            url: &mcp_url,
            auth: &resolved,
            subject: Some("user-bob"),
            agent_id: Some("bot-alpha"),
            actor_server: false,
        },
        &cache,
        Duration::from_secs(5),
        &probe,
    )
    .await
    .expect_err("cross-user agent_id must fail closed");
    assert!(
        matches!(cross_owner_err, McpError::Auth { .. }),
        "{cross_owner_err:?}"
    );

    let missing_agent_err = bearer_for(
        &http,
        &policy,
        AuthServer {
            id: "internal",
            url: &mcp_url,
            auth: &resolved,
            subject: Some("user-bob"),
            agent_id: None,
            actor_server: false,
        },
        &cache,
        Duration::from_secs(5),
        &probe,
    )
    .await
    .expect_err("missing agent_id must fail closed");
    assert!(
        matches!(missing_agent_err, McpError::Auth { .. }),
        "{missing_agent_err:?}"
    );

    assert_ne!(alice_alpha_tok, alice_beta_tok);
    assert_ne!(alice_alpha_tok, bob_tok);
    assert_ne!(alice_beta_tok, bob_tok);
    assert_eq!(alice_alpha_payload["userId"], "user-alice");
    assert_eq!(alice_alpha_payload["sub"], "user-alice");
    assert_eq!(alice_alpha_payload["agentId"], "bot-alpha");
    assert_eq!(alice_alpha_payload["clientId"], "tessera-worker");
    assert_eq!(alice_alpha_payload["actSub"], "tessera-worker");
    assert_eq!(alice_beta_payload["userId"], "user-alice");
    assert_eq!(alice_beta_payload["sub"], "user-alice");
    assert_eq!(alice_beta_payload["agentId"], "bot-beta");
    assert_eq!(alice_beta_payload["clientId"], "tessera-worker");
    assert_eq!(alice_beta_payload["actSub"], "tessera-worker");
    assert_eq!(bob_payload["userId"], "user-bob");
    assert_eq!(bob_payload["sub"], "user-bob");
    assert_eq!(bob_payload["agentId"], "bot-bob");
    assert_eq!(bob_payload["clientId"], "tessera-worker");
    assert_eq!(bob_payload["actSub"], "tessera-worker");

    // Simulated post-expiry delivery 2: evicting Alice/bot-alpha mints a fresh JWT
    // without disturbing Alice/bot-beta's cached token.
    cache
        .evict(&TokenCacheKey {
            server_id: "internal".into(),
            subject: Some("user-alice".into()),
            agent_id: Some("bot-alpha".into()),
        })
        .await;
    let (alice_alpha_retry_tok, alice_alpha_retry_payload) = run_caller(
        "user-alice",
        Some("bot-alpha"),
        json!({ "user_id": "user-bob", "agent_id": "bot-beta" }),
    )
    .await;
    assert_ne!(alice_alpha_tok, alice_alpha_retry_tok);
    assert_eq!(alice_alpha_retry_payload["userId"], "user-alice");
    assert_eq!(alice_alpha_retry_payload["sub"], "user-alice");
    assert_eq!(alice_alpha_retry_payload["agentId"], "bot-alpha");
    assert_eq!(
        cache
            .get(&TokenCacheKey {
                server_id: "internal".into(),
                subject: Some("user-alice".into()),
                agent_id: Some("bot-beta".into()),
            })
            .await
            .as_deref(),
        Some(alice_beta_tok.as_str())
    );
    let alice_tok = alice_alpha_tok.clone();

    // Legacy 2025-11-25 client remains supported via dual-era handling.
    let legacy_client = McpClient::new(
        mcp_url.clone(),
        Vec::new(),
        Some(alice_tok.clone()),
        policy.clone(),
        false,
        Some("2025-11-25".into()),
        Duration::from_secs(5),
    )
    .unwrap();
    let legacy_session = legacy_client
        .open_session("tessera-legacy")
        .await
        .expect("legacy 2025-11-25 still opens");
    assert_eq!(legacy_session.revision, "2025-11-25");
    assert!(!legacy_session.era.is_modern());
    let (legacy_tools, legacy_hint) = legacy_client
        .list_tools(&legacy_session)
        .await
        .expect("legacy tools/list");
    assert_eq!(legacy_tools[0].name, "whoami");
    assert_eq!(legacy_hint.ttl_ms, None);
    assert_eq!(legacy_hint.cache_scope, None);
    legacy_client.close_session(&legacy_session).await;

    // 2026-07-28 HTTP protocol checks: 405 GET/DELETE, 403 bad Origin, -32020, -32022, 404 initialize/ping.
    for method in [reqwest::Method::GET, reqwest::Method::DELETE] {
        let resp = http
            .request(method, &mcp_url)
            .bearer_auth(&alice_tok)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);
        let allow = resp
            .headers()
            .get(reqwest::header::ALLOW)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(allow.split(',').any(|m| m.trim() == "POST"), "{allow:?}");
    }
    let bad_origin = http
        .post(&mcp_url)
        .bearer_auth(&alice_tok)
        .header("origin", "https://evil.example")
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {"_meta": tessera_core::mcp_protocol::build_request_meta("2026-07-28", "t", "1")}}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_origin.status(), reqwest::StatusCode::FORBIDDEN);

    let mismatch = http
        .post(&mcp_url)
        .bearer_auth(&alice_tok)
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", "tools/list")
        .header("mcp-name", "wrong")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "whoami",
                "_meta": tessera_core::mcp_protocol::build_request_meta("2026-07-28", "t", "1")
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mismatch.status(), reqwest::StatusCode::BAD_REQUEST);
    let mismatch_json: Value = mismatch.json().await.unwrap();
    assert_eq!(mismatch_json["error"]["code"], -32020);

    let unsupported = http
        .post(&mcp_url)
        .bearer_auth(&alice_tok)
        .header("mcp-protocol-version", "1999-01-01")
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {}}))
        .send()
        .await
        .unwrap();
    assert_eq!(unsupported.status(), reqwest::StatusCode::BAD_REQUEST);
    let unsupported_json: Value = unsupported.json().await.unwrap();
    assert_eq!(unsupported_json["error"]["code"], -32022);
    assert!(
        unsupported_json["error"]["data"]["supported"]
            .as_array()
            .unwrap()
            .contains(&json!("2026-07-28"))
    );

    for removed in ["initialize", "ping"] {
        let resp = http
            .post(&mcp_url)
            .bearer_auth(&alice_tok)
            .header("mcp-protocol-version", "2026-07-28")
            .header("mcp-method", removed)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": removed,
                "params": {
                    "_meta": tessera_core::mcp_protocol::build_request_meta("2026-07-28", "t", "1")
                }
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"]["code"], -32601);
        if removed == "initialize" {
            assert!(
                body["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("2026-07-28")
            );
        }
    }

    // Scrubbing redacts minted bearer values and logs never emit raw tokens.
    let redacted = scrub(
        &format!("failed with {alice_tok}"),
        std::slice::from_ref(&alice_tok),
    );
    assert!(!redacted.contains(&alice_tok));
    let logs = capture.snapshot();
    for secret in [
        &alice_alpha_tok,
        &alice_beta_tok,
        &bob_tok,
        &alice_alpha_retry_tok,
    ] {
        assert!(!logs.contains(secret), "raw bearer token leaked into logs");
    }
    let _ = Arc::new(auth);
}

#[test]
fn delegate_subject_requires_private_key_jwt() {
    use clap::Parser;
    use tessera::cli::{Cli, Command as Sub};
    use tessera::config::WorkerConfig;

    let cli = Cli::try_parse_from([
        "tessera",
        "worker",
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/tessera-envelopes",
        "--openrouter-api-key",
        "test-openrouter-key",
        "--mcp-server-registry-json",
        r#"[{"id":"internal","url":"http://127.0.0.1:18093/mcp","auth":{"method":"client-secret-basic","clientId":"w","secretEnv":"S","expectedIssuer":"http://127.0.0.1:18090","delegateSubject":true}}]"#,
    ])
    .expect("cli parses");
    let Sub::Worker(worker) = cli.command else {
        panic!("expected worker subcommand");
    };
    let err = WorkerConfig::from_args(&worker)
        .expect_err("delegateSubject must reject client-secret-basic");
    assert!(err.to_string().contains("delegateSubject"), "{err}");
}
