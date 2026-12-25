use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::StreamExt;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey};
use p256::pkcs8::EncodePublicKey;
use serde_json::{Value, json};
use tessera_auth::{JwtVerifier, test_auth, test_expired_id_token, test_id_token, test_token};
use tessera_sse_gateway::{SseGatewayDeps, build_router};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const READ_SCOPES: &str = "openid outlets:read";
const ISSUER: &str = "https://tessera.test";
const SSE_PUBLIC_URL: &str = "https://sse.tessera.test";
const TEST_KID: &str = "sse-test-key";
const TEST_SEED: [u8; 32] = [0x55; 32];

fn now_epoch_secs() -> u64 {
    chrono::Utc::now().timestamp().max(0) as u64
}

fn sign_jwt(header_json: &Value, claims_json: &Value) -> String {
    let sk = SigningKey::from_bytes(&TEST_SEED.into()).unwrap();
    let h = URL_SAFE_NO_PAD.encode(serde_json::to_vec(header_json).unwrap());
    let c = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims_json).unwrap());
    let input = format!("{h}.{c}");
    let sig: Signature = sk.sign(input.as_bytes());
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.to_bytes()))
}

fn custom_verifier() -> JwtVerifier {
    let sk = SigningKey::from_bytes(&TEST_SEED.into()).unwrap();
    let pk_pem = sk
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    JwtVerifier::from_public_keys(
        ISSUER,
        vec![ISSUER.to_owned(), SSE_PUBLIC_URL.to_owned()],
        &[(TEST_KID.to_owned(), pk_pem)],
    )
    .unwrap()
}

fn mint_access(sub: &str, client_id: &str, scopes: &str, exp: u64) -> String {
    sign_jwt(
        &json!({"alg": "ES256", "typ": "at+jwt", "kid": TEST_KID}),
        &json!({
            "iss": ISSUER,
            "aud": ISSUER,
            "sub": sub,
            "client_id": client_id,
            "scope": scopes,
            "exp": exp,
        }),
    )
}

fn mint_id(sub: &str, aud: &str, user_id: &str, exp: u64) -> String {
    sign_jwt(
        &json!({"alg": "ES256", "typ": "JWT", "kid": TEST_KID}),
        &json!({
            "iss": ISSUER,
            "aud": aud,
            "sub": sub,
            "user_id": user_id,
            "exp": exp,
        }),
    )
}

struct ReadCounterLogger {
    counts: Mutex<HashMap<String, usize>>,
}

impl log::Log for ReadCounterLogger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Trace
    }

    fn log(&self, record: &log::Record<'_>) {
        if record.args().to_string() != "outlet stream read" {
            return;
        }
        let Some(outlet_id) = record.key_values().get("outlet_id".into()) else {
            return;
        };
        *self
            .counts
            .lock()
            .unwrap()
            .entry(outlet_id.to_string())
            .or_default() += 1;
    }

    fn flush(&self) {}
}

fn install_read_counter() -> &'static ReadCounterLogger {
    static INSTALLED: std::sync::OnceLock<&'static ReadCounterLogger> = std::sync::OnceLock::new();
    INSTALLED.get_or_init(|| {
        let logger: &'static ReadCounterLogger = Box::leak(Box::new(ReadCounterLogger {
            counts: Mutex::new(HashMap::new()),
        }));
        let _ = log::set_logger(logger);
        log::set_max_level(log::LevelFilter::Trace);
        logger
    })
}

fn outlet_read_count(logger: &ReadCounterLogger, outlet_id: &str) -> usize {
    logger
        .counts
        .lock()
        .unwrap()
        .get(outlet_id)
        .copied()
        .unwrap_or(0)
}

fn setup(max_connections: usize, drain_window: Duration) -> (Router, Streams, CancellationToken) {
    let auth = test_auth();
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer().to_owned(),
        vec![auth.audience().to_owned()],
        &auth.jwks_json(),
    )
    .unwrap();
    let streams = Streams::memory();
    let shutdown = CancellationToken::new();
    let app = build_router(SseGatewayDeps {
        public_url: auth.origin().to_owned(),
        oauth_issuer_url: auth.issuer().to_owned(),
        allowed_origins: vec![auth.origin().to_owned()],
        verifier,
        streams: streams.clone(),
        max_connections,
        drain_window,
        shutdown: shutdown.clone(),
    });
    (app, streams, shutdown)
}

#[tokio::test]
async fn auth_scope_origin_and_cors_enforced() {
    let (app, _streams, _shutdown) = setup(10, Duration::ZERO);

    let unauth = app
        .clone()
        .oneshot(Request::get("/v1/events").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    assert!(unauth.headers().contains_key(header::WWW_AUTHENTICATE));

    let no_scope = test_token("alice", "cli", "openid prompts:write");
    let id_tok = test_id_token("alice", "cli", Some("Alice"), None);
    let forbidden = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {no_scope}"))
                .header("x-id-token", &id_tok)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    let read_tok = test_token("alice", "cli", READ_SCOPES);
    let bad_origin = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {read_tok}"))
                .header("x-id-token", &id_tok)
                .header(header::ORIGIN, "https://evil.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_origin.status(), StatusCode::FORBIDDEN);

    let preflight = app
        .oneshot(
            Request::options("/v1/events")
                .header(header::ORIGIN, "http://localhost:5173")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        preflight.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
        "http://localhost:5173"
    );
}

#[tokio::test]
async fn canonical_and_explicit_sse_replay_live_deltas_and_cross_user_isolation() {
    let (app, streams, shutdown) = setup(10, Duration::ZERO);
    let alice_tok = test_token("alice", "cli", READ_SCOPES);
    let alice_id = test_id_token("alice", "cli", Some("Alice"), None);
    let bob_tok = test_token("bob", "cli", READ_SCOPES);
    let bob_id = test_id_token("bob", "cli", Some("Bob"), None);

    let outlet = streams
        .ensure_for_user("alice", "alice", "cli")
        .await
        .unwrap();
    let first_id = streams
        .publish(
            &outlet,
            "alice",
            "g1",
            "reply",
            &json!({"generationId": "g1", "outcome": "delivered", "replyText": "first"}),
        )
        .await
        .unwrap();

    // Cross-user access on explicit outlet returns 403.
    let cross = app
        .clone()
        .oneshot(
            Request::get(format!("/v1/outlets/{outlet}/events"))
                .header(header::AUTHORIZATION, format!("Bearer {bob_tok}"))
                .header("x-id-token", &bob_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross.status(), StatusCode::FORBIDDEN);

    // Connect with Last-Event-ID = first_id so g1 is skipped and live delta + g2 reply stream.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {alice_tok}"))
                .header("x-id-token", &alice_id)
                .header("last-event-id", &first_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-outlet-id"], outlet);

    let mut body = resp.into_body().into_data_stream();
    streams
        .publish_delta(&outlet, "alice", "g2", "delta", "chunk-1 ")
        .await
        .unwrap();
    let delta_chunk = tokio::time::timeout(Duration::from_secs(2), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        std::str::from_utf8(&delta_chunk)
            .unwrap()
            .contains("chunk-1 ")
    );

    streams
        .publish(
            &outlet,
            "alice",
            "g2",
            "reply",
            &json!({"generationId": "g2", "outcome": "delivered", "replyText": "second"}),
        )
        .await
        .unwrap();
    let reply_chunk = tokio::time::timeout(Duration::from_secs(2), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let reply_text = std::str::from_utf8(&reply_chunk).unwrap();
    assert!(reply_text.contains("\"replyText\":\"second\""));
    assert!(!reply_text.contains("\"replyText\":\"first\""));

    shutdown.cancel();
}

#[tokio::test]
async fn admission_cap_returns_503_with_retry_after_and_recovers() {
    let (app, _streams, shutdown) = setup(1, Duration::ZERO);
    let alice_tok = test_token("alice", "cli", READ_SCOPES);
    let alice_id = test_id_token("alice", "cli", Some("Alice"), None);

    let first = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {alice_tok}"))
                .header("x-id-token", &alice_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);

    let saturated = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {alice_tok}"))
                .header("x-id-token", &alice_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(saturated.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(saturated.headers().contains_key(header::RETRY_AFTER));

    // Dropping the first SSE stream releases the semaphore permit.
    drop(first);
    tokio::task::yield_now().await;
    let recovered = app
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {alice_tok}"))
                .header("x-id-token", &alice_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(recovered.status(), StatusCode::OK);
    shutdown.cancel();
}

#[tokio::test]
async fn readyz_flips_503_and_staggered_drain_emits_retry_and_closes() {
    let (app, streams, shutdown) = setup(10, Duration::from_millis(120));
    let alice_tok = test_token("alice", "cli", READ_SCOPES);
    let alice_id = test_id_token("alice", "cli", Some("Alice"), None);
    let outlet = streams
        .ensure_for_user("alice", "alice", "cli")
        .await
        .unwrap();

    let ready_ok = app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ready_ok.status(), StatusCode::OK);

    let sse = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {alice_tok}"))
                .header("x-id-token", &alice_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse.status(), StatusCode::OK);
    let mut body = sse.into_body().into_data_stream();

    // Ensure stream is parked waiting on live events.
    tokio::time::sleep(Duration::from_millis(10)).await;
    shutdown.cancel();

    // Publish immediately on drain; in-flight events must still flush when delay permits.
    streams
        .publish_delta(&outlet, "alice", "g-drain", "delta", "drain-ok")
        .await
        .unwrap();

    let ready_draining = app
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ready_draining.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = to_bytes(ready_draining.into_body(), 1024).await.unwrap();
    assert!(std::str::from_utf8(&bytes).unwrap().contains("draining"));

    let mut collected = String::new();
    while let Ok(Some(Ok(frame))) = tokio::time::timeout(Duration::from_secs(1), body.next()).await
    {
        collected.push_str(std::str::from_utf8(&frame).unwrap());
    }
    assert!(
        collected.contains("retry:"),
        "expected retry directive, got: {collected}"
    );
    // Stream must be cleanly closed after emitting retry:.
    let ended = tokio::time::timeout(Duration::from_millis(100), body.next()).await;
    assert!(
        matches!(ended, Ok(None)),
        "expected clean close after drain"
    );
}

#[tokio::test]
async fn drain_forwards_deltas_during_jitter_window_before_closing() {
    let (app, streams, shutdown) = setup(10, Duration::from_secs(5));
    let alice_tok = test_token("alice-drain", "cli", READ_SCOPES);
    let alice_id = test_id_token("alice-drain", "cli", Some("Alice"), None);
    let outlet = streams
        .ensure_for_user("alice-drain", "alice-drain", "cli")
        .await
        .unwrap();

    let sse = app
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {alice_tok}"))
                .header("x-id-token", &alice_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse.status(), StatusCode::OK);
    let mut body = sse.into_body().into_data_stream();

    tokio::time::sleep(Duration::from_millis(10)).await;
    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(5)).await;
    streams
        .publish_delta(&outlet, "alice-drain", "g-drain", "delta", "still-live")
        .await
        .unwrap();

    let frame = tokio::time::timeout(Duration::from_secs(1), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(&frame).unwrap();
    assert!(
        text.contains("still-live") || text.contains("retry:"),
        "unexpected frame during drain: {text}"
    );
}

#[tokio::test]
async fn mismatched_user_id_same_subject_and_client_is_forbidden() {
    let (app, streams, _shutdown) = setup(10, Duration::ZERO);
    let mismatched_outlet = streams
        .register("other-agent", "alice", "cli")
        .await
        .unwrap();
    let read_tok = test_token("alice", "cli", READ_SCOPES);
    let alice_id = test_id_token("alice", "cli", None, None);

    let probe = app
        .oneshot(
            Request::get(format!("/v1/outlets/{mismatched_outlet}/events"))
                .header(header::AUTHORIZATION, format!("Bearer {read_tok}"))
                .header("x-id-token", &alice_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(probe.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn sse_streams_close_cleanly_at_effective_exp() {
    let streams = Streams::memory();
    let shutdown = CancellationToken::new();
    let app = build_router(SseGatewayDeps {
        public_url: SSE_PUBLIC_URL.to_owned(),
        oauth_issuer_url: ISSUER.to_owned(),
        allowed_origins: vec![ISSUER.to_owned()],
        verifier: custom_verifier(),
        streams,
        max_connections: 10,
        drain_window: Duration::ZERO,
        shutdown,
    });

    let now = now_epoch_secs();
    let long_access = mint_access("alice", "mcp-client", READ_SCOPES, now + 300);
    let short_id = mint_id("alice", "mcp-client", "alice", now + 2);
    let resp = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {long_access}"))
                .header("x-id-token", &short_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let outlet_id = resp.headers()["x-outlet-id"].to_str().unwrap().to_owned();
    let mut body = resp.into_body().into_data_stream();
    let ended = tokio::time::timeout(Duration::from_secs(4), body.next()).await;
    assert!(
        matches!(ended, Ok(None)),
        "expected /v1/events to close cleanly at id_token.exp, got: {ended:?}"
    );

    let now = now_epoch_secs();
    let short_access = mint_access("alice", "mcp-client", READ_SCOPES, now + 2);
    let long_id = mint_id("alice", "mcp-client", "alice", now + 300);
    let resp2 = app
        .oneshot(
            Request::get(format!("/v1/outlets/{outlet_id}/events"))
                .header(header::AUTHORIZATION, format!("Bearer {short_access}"))
                .header("x-id-token", &long_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    let mut body2 = resp2.into_body().into_data_stream();
    let ended2 = tokio::time::timeout(Duration::from_secs(4), body2.next()).await;
    assert!(
        matches!(ended2, Ok(None)),
        "expected /v1/outlets/{{id}}/events to close cleanly at access_token.exp, got: {ended2:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn live_sse_endpoints_replay_history_skip_idle_polls_and_wake_on_publish() {
    let logger = install_read_counter();
    let (app, streams, _shutdown) = setup(10, Duration::ZERO);
    let read_access = test_token("alice-idle", "cli", READ_SCOPES);
    let id_tok = test_id_token("alice-idle", "cli", Some("Alice"), None);

    let canon_outlet = streams
        .ensure_for_user("alice-idle", "alice-idle", "cli")
        .await
        .unwrap();
    let explicit_outlet = streams
        .register("alice-idle", "alice-idle", "cli")
        .await
        .unwrap();
    streams
        .publish(
            &canon_outlet,
            "alice-idle",
            "gen-pre-1",
            "reply",
            &json!({"generationId": "gen-pre-1", "outcome": "delivered", "replyText": "pre-canon"}),
        )
        .await
        .unwrap();
    streams
        .publish(
            &explicit_outlet,
            "alice-idle",
            "gen-pre-2",
            "reply",
            &json!({"generationId": "gen-pre-2", "outcome": "delivered", "replyText": "pre-explicit"}),
        )
        .await
        .unwrap();

    for (path, outlet_id, expected_pre, wake_gen) in [
        (
            "/v1/events".to_owned(),
            canon_outlet,
            "pre-canon",
            "gen-wake-1",
        ),
        (
            format!("/v1/outlets/{explicit_outlet}/events"),
            explicit_outlet,
            "pre-explicit",
            "gen-wake-2",
        ),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::get(&path)
                    .header(header::AUTHORIZATION, format!("Bearer {read_access}"))
                    .header("x-id-token", &id_tok)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let mut body = resp.into_body().into_data_stream();

        let chunk = body.next().await.unwrap().unwrap();
        let text = std::str::from_utf8(&chunk).unwrap();
        assert!(
            text.contains(expected_pre),
            "{path}: expected initial replay {expected_pre}, got: {text}"
        );

        let mut next_fut = std::pin::pin!(body.next());
        tokio::select! {
            _ = &mut next_fut => panic!("{path}: unexpected SSE item before idle"),
            _ = tokio::time::sleep(Duration::from_millis(1)) => {}
        }
        let reads_before_idle = outlet_read_count(logger, &outlet_id);
        assert!(
            reads_before_idle >= 1,
            "{path}: expected at least one initial Streams::read before idle (log format guard)"
        );
        for _ in 0..3 {
            tokio::select! {
                _ = &mut next_fut => panic!("{path}: unexpected SSE item while idle"),
                _ = tokio::time::sleep(Duration::from_secs(4)) => {}
            }
        }
        let reads_after_idle = outlet_read_count(logger, &outlet_id);
        assert_eq!(
            reads_after_idle, reads_before_idle,
            "{path}: healthy live SSE must not execute periodic idle Streams::read polls"
        );

        streams
            .publish_delta(&outlet_id, "alice-idle", wake_gen, "delta", "hi ")
            .await
            .unwrap();
        let delta_chunk = next_fut.await.unwrap().unwrap();
        assert!(
            std::str::from_utf8(&delta_chunk).unwrap().contains("hi "),
            "{path}: expected immediate live delta"
        );

        streams
            .publish(
                &outlet_id,
                "alice-idle",
                wake_gen,
                "reply",
                &json!({"generationId": wake_gen, "outcome": "delivered", "replyText": "woken"}),
            )
            .await
            .unwrap();
        let reply_chunk = body.next().await.unwrap().unwrap();
        assert!(
            std::str::from_utf8(&reply_chunk)
                .unwrap()
                .contains("\"replyText\":\"woken\""),
            "{path}: expected immediate DurableWake reply delivery"
        );
    }
}

#[tokio::test]
async fn expired_id_token_is_rejected() {
    let (app, _streams, _shutdown) = setup(10, Duration::ZERO);
    let alice_tok = test_token("alice", "cli", READ_SCOPES);
    let expired_id = test_expired_id_token("alice", "cli");
    let resp = app
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {alice_tok}"))
                .header("x-id-token", &expired_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}
