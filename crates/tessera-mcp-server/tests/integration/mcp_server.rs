use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::StreamExt;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey};
use p256::pkcs8::EncodePublicKey;
use serde_json::{Value, json};
use tessera_auth::{
    Auth, JwtVerifier, test_auth, test_expired_id_token, test_id_token, test_token,
};
use tessera_core::tools::EstimateSource;
use tessera_mcp_server::config::InferenceAdmission;
use tessera_mcp_server::intake::{Inlet, InletOutcome, Owners, Push};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_store::task::{TaskError, TaskListItem, TaskLister};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCOPES: &str = "openid prompts:write outlets:write outlets:read tasks:read steering:write";
const ISSUER: &str = "https://tessera.test";
const MCP_PUBLIC_URL: &str = "https://mcp.tessera.test";
const TEST_KID: &str = "mcp-test-key";
const TEST_SEED: [u8; 32] = [0x77; 32];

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
        vec![ISSUER.to_owned(), MCP_PUBLIC_URL.to_owned()],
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

fn mint_id(
    iss: &str,
    sub: &str,
    aud: &str,
    user_id: &str,
    user_name: Option<&str>,
    exp: u64,
    typ: &str,
) -> String {
    let mut claims = json!({
        "iss": iss,
        "aud": aud,
        "sub": sub,
        "user_id": user_id,
        "exp": exp,
    });
    if let Some(name) = user_name {
        claims["user_name"] = json!(name);
    }
    sign_jwt(
        &json!({"alg": "ES256", "typ": typ, "kid": TEST_KID}),
        &claims,
    )
}

/// Simulates a worker publishing live deltas, plan progress, and durable reply
/// carrying `generationId` to the target SSE outlet.
#[derive(Clone)]
struct WorkerSimInlet {
    streams: Streams,
    captured: Arc<Mutex<Vec<Value>>>,
    emit_plan: bool,
    delay: Duration,
}

impl WorkerSimInlet {
    fn new(streams: Streams) -> Self {
        Self {
            streams,
            captured: Arc::new(Mutex::new(Vec::new())),
            emit_plan: true,
            delay: Duration::from_millis(15),
        }
    }
}

impl Inlet for WorkerSimInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, push: Push) -> InletOutcome {
        let wire: Value = serde_json::from_str(&push.envelope_json).unwrap();
        assert_eq!(wire["outlet"]["service"], "sse");
        assert!(wire.get("outletId").is_none());
        let outlet_id = wire["outlet"]["target"]["outletId"]
            .as_str()
            .unwrap()
            .to_owned();
        let user_id = wire["userId"].as_str().unwrap().to_owned();
        let interface_id = wire["interfaceId"].as_str().unwrap().to_owned();
        let generation_id = wire["generationId"].as_str().unwrap().to_owned();
        self.captured.lock().unwrap().push(wire);

        let streams = self.streams.clone();
        let emit_plan = self.emit_plan;
        let delay = self.delay;
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = streams
                .publish_delta(&outlet_id, &user_id, &generation_id, "delta", "chunk-1 ")
                .await;
            if emit_plan {
                let _ = streams
                    .publish_delta(
                        &outlet_id,
                        &user_id,
                        &generation_id,
                        "plan",
                        "thinking step",
                    )
                    .await;
            }
            let _ = streams
                .publish_delta(&outlet_id, &user_id, &generation_id, "delta", "chunk-2")
                .await;
            let _ = streams
                .publish(
                    &outlet_id,
                    &user_id,
                    &generation_id,
                    "reply",
                    &json!({
                        "v": 1,
                        "userId": user_id,
                        "interfaceId": interface_id,
                        "generationId": generation_id,
                        "outcome": "delivered",
                        "replyText": "chunk-1 chunk-2"
                    }),
                )
                .await;
        });
        InletOutcome::Accepted {
            promote_failed: false,
        }
    }
}

struct RecordingTaskLister {
    seen_agent_ids: Arc<Mutex<Vec<String>>>,
}

impl TaskLister for RecordingTaskLister {
    fn list_live(
        &self,
        user_id: String,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<TaskListItem>, TaskError>> + Send + '_>,
    > {
        let seen = Arc::clone(&self.seen_agent_ids);
        Box::pin(async move {
            seen.lock().unwrap().push(user_id.clone());
            Ok(vec![TaskListItem {
                generation_id: "gen-task-1".into(),
                interface_id: "mcp".into(),
                user_name: Some("Ada".into()),
                description: format!("task for {user_id}"),
                estimated_turns: 4,
                estimate_source: EstimateSource::Model,
                registered_at: "2026-12-21T00:00:00Z".into(),
                latest_steer: None,
                steers: 0,
            }])
        })
    }
}

fn default_verifier(auth: &Auth) -> JwtVerifier {
    JwtVerifier::from_jwks_value(
        auth.issuer().to_owned(),
        vec![auth.audience().to_owned(), MCP_PUBLIC_URL.into()],
        &auth.jwks_json(),
    )
    .unwrap()
}

fn make_deps<I: Inlet>(
    verifier: JwtVerifier,
    owners: Owners,
    streams: Streams,
    inlet: I,
    inference: InferenceAdmission,
    tasks: Option<(Arc<dyn TaskLister>, usize)>,
) -> McpServerDeps<I> {
    McpServerDeps {
        public_url: MCP_PUBLIC_URL.into(),
        oauth_issuer_url: ISSUER.into(),
        allowed_origins: vec![ISSUER.into()],
        verifier,
        owners,
        streams,
        inlet,
        inference,
        tasks,
        steering: None,
        readiness: None,
        shutdown: CancellationToken::new(),
    }
}

fn setup() -> (Router, Streams, Owners, Arc<Mutex<Vec<Value>>>, Auth) {
    let auth = test_auth();
    let streams = Streams::memory();
    let owners = Owners::memory();
    let inlet = WorkerSimInlet::new(streams.clone());
    let captured = Arc::clone(&inlet.captured);
    let router = build_router(make_deps(
        default_verifier(&auth),
        Owners::memory(),
        streams.clone(),
        inlet,
        InferenceAdmission::default(),
        None,
    ));
    (router, streams, owners, captured, auth)
}

async fn body_json(resp: Response) -> Value {
    let bytes = to_bytes(resp.into_body(), 128 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn assert_unauthorized_with_www_auth(resp: &Response, label: &str) {
    assert_eq!(
        resp.status(),
        StatusCode::UNAUTHORIZED,
        "{label}: expected 401, got {}",
        resp.status()
    );
    let www = resp
        .headers()
        .get(header::WWW_AUTHENTICATE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        www.contains(
            "resource_metadata=\"https://mcp.tessera.test/.well-known/oauth-protected-resource\""
        ),
        "{label}: unexpected WWW-Authenticate: {www}"
    );
}

#[tokio::test]
async fn dual_token_rejection_matrix_applies_to_mcp_and_sse_routes() {
    let auth = test_auth();
    let streams = Streams::memory();
    let app = build_router(make_deps(
        custom_verifier(),
        Owners::memory(),
        streams.clone(),
        WorkerSimInlet::new(streams),
        InferenceAdmission::default(),
        None,
    ));
    let exp = now_epoch_secs() + 300;
    let valid_access = mint_access("alice", "mcp-client", SCOPES, exp);
    let other_access_same_sub = mint_access("alice", "other-client", SCOPES, exp);
    let bff_cookies = auth.issue_session("alice").await.unwrap();
    let session_cookie = bff_cookies
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap().to_owned())
        .collect::<Vec<_>>()
        .join("; ");

    struct AuthCase {
        label: &'static str,
        authz: Option<String>,
        id_tok: Option<String>,
        cookie: Option<String>,
    }

    let cases = vec![
        AuthCase {
            label: "missing auth",
            authz: None,
            id_tok: None,
            cookie: None,
        },
        AuthCase {
            label: "missing X-Id-Token",
            authz: Some(format!("Bearer {valid_access}")),
            id_tok: None,
            cookie: None,
        },
        AuthCase {
            label: "malformed X-Id-Token",
            authz: Some(format!("Bearer {valid_access}")),
            id_tok: Some("not-a-jwt".into()),
            cookie: None,
        },
        AuthCase {
            label: "expired X-Id-Token",
            authz: Some(format!("Bearer {valid_access}")),
            id_tok: Some(mint_id(
                ISSUER,
                "alice",
                "mcp-client",
                "alice",
                None,
                now_epoch_secs().saturating_sub(10),
                "JWT",
            )),
            cookie: None,
        },
        AuthCase {
            label: "access token typ at+jwt used as X-Id-Token",
            authz: Some(format!("Bearer {valid_access}")),
            id_tok: Some(valid_access.clone()),
            cookie: None,
        },
        AuthCase {
            label: "mismatched sub on X-Id-Token",
            authz: Some(format!("Bearer {valid_access}")),
            id_tok: Some(mint_id(
                ISSUER,
                "bob",
                "mcp-client",
                "bob",
                None,
                exp,
                "JWT",
            )),
            cookie: None,
        },
        AuthCase {
            label: "mismatched aud on X-Id-Token",
            authz: Some(format!("Bearer {other_access_same_sub}")),
            id_tok: Some(mint_id(
                ISSUER,
                "alice",
                "mcp-client",
                "alice",
                None,
                exp,
                "JWT",
            )),
            cookie: None,
        },
        AuthCase {
            label: "wrong issuer on X-Id-Token",
            authz: Some(format!("Bearer {valid_access}")),
            id_tok: Some(mint_id(
                "https://evil.test",
                "alice",
                "mcp-client",
                "alice",
                None,
                exp,
                "JWT",
            )),
            cookie: None,
        },
        AuthCase {
            label: "mismatched user_id on X-Id-Token",
            authz: Some(format!("Bearer {valid_access}")),
            id_tok: Some(mint_id(
                ISSUER,
                "alice",
                "mcp-client",
                "bob",
                None,
                exp,
                "JWT",
            )),
            cookie: None,
        },
        AuthCase {
            label: "BFF cookies alone rejected",
            authz: None,
            id_tok: None,
            cookie: Some(session_cookie),
        },
    ];

    for AuthCase {
        label,
        authz,
        id_tok,
        cookie,
    } in cases
    {
        let routes = [
            Request::post("/mcp")
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":1,"method":"ping"}).to_string(),
                ))
                .unwrap(),
            Request::get("/v1/events").body(Body::empty()).unwrap(),
            Request::get("/v1/outlets/some-outlet/events")
                .body(Body::empty())
                .unwrap(),
        ];
        for mut req in routes {
            let uri = req.uri().path().to_owned();
            if let Some(a) = &authz {
                req.headers_mut()
                    .insert(header::AUTHORIZATION, a.parse().unwrap());
            }
            if let Some(t) = &id_tok {
                req.headers_mut().insert("x-id-token", t.parse().unwrap());
            }
            if let Some(c) = &cookie {
                req.headers_mut().insert(header::COOKIE, c.parse().unwrap());
            }
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_unauthorized_with_www_auth(&resp, &format!("{label} on {uri}"));
        }
    }

    // Also verify `test_expired_id_token` helper rejects against `test_auth()` verifier.
    let (default_app, _, _, _, _) = setup();
    let expired_resp = default_app
        .oneshot(
            Request::get("/v1/events")
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", test_token("alice", "mcp-client", SCOPES)),
                )
                .header("x-id-token", test_expired_id_token("alice", "mcp-client"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_unauthorized_with_www_auth(&expired_resp, "test_expired_id_token");
}

#[tokio::test]
async fn create_agent_and_agent_events_route_are_removed() {
    let (app, _streams, _owners, _captured, _auth) = setup();
    let access = test_token("alice", "mcp-client", SCOPES);
    let id_tok = test_id_token("alice", "mcp-client", Some("Alice"), None);

    // tools/list contains exactly send_prompt, steer_generation, list_tasks.
    let list = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list.status(), StatusCode::OK);
    let list_json = body_json(list).await;
    let names: Vec<&str> = list_json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["send_prompt", "steer_generation", "list_tasks"]);

    // Calling create_agent fails with method/param error -32602.
    let call_create = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": { "name": "create_agent", "arguments": {} }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(call_create.status(), StatusCode::OK);
    let err_json = body_json(call_create).await;
    assert_eq!(err_json["error"]["code"], -32602);

    // Old GET /v1/agents/{user_id}/events route returns 404.
    let old_route = app
        .oneshot(
            Request::get("/v1/agents/alice/events")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(old_route.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn mcp_oauth_discovery_origin_guard_bola_and_send_prompt_streaming() {
    let (app, streams, _owners, captured, auth) = setup();
    let access_a = test_token("alice", "mcp-client", SCOPES);
    let id_a = test_id_token("alice", "mcp-client", Some("Alice"), None);
    let access_b = test_token("bob", "mcp-client", SCOPES);
    let id_b = test_id_token("bob", "mcp-client", Some("Bob"), None);
    let no_outlets_scope = test_token("alice", "mcp-client", "openid prompts:write");

    // RFC 9728 Protected Resource Metadata.
    let prm = app
        .clone()
        .oneshot(
            Request::get("/.well-known/oauth-protected-resource")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prm.status(), StatusCode::OK);
    let prm_json = body_json(prm).await;
    assert_eq!(prm_json["resource"], MCP_PUBLIC_URL);
    assert_eq!(prm_json["authorization_servers"][0], ISSUER);

    // Untrusted Origin rejected with 403.
    let bad_origin = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("origin", "https://evil.example")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":1,"method":"ping"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_origin.status(), StatusCode::FORBIDDEN);

    // Stateless initialize: negotiates protocol version, disables subscribe, emits no session id.
    let init = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": { "protocolVersion": "2025-11-25" }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(init.status(), StatusCode::OK);
    assert!(init.headers().get("mcp-session-id").is_none());
    assert_eq!(
        init.headers()
            .get("mcp-protocol-version")
            .and_then(|v| v.to_str().ok()),
        Some("2025-11-25")
    );
    let init_json = body_json(init).await;
    assert_eq!(
        init_json["result"]["capabilities"]["resources"]["subscribe"],
        false
    );

    // GET /mcp and DELETE /mcp return 405 Method Not Allowed with Allow: POST.
    for req in [
        Request::get("/mcp")
            .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
            .header("x-id-token", &id_a)
            .body(Body::empty())
            .unwrap(),
        Request::delete("/mcp")
            .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
            .header("x-id-token", &id_a)
            .body(Body::empty())
            .unwrap(),
    ] {
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
        let allow = resp
            .headers()
            .get(header::ALLOW)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            allow.split(',').any(|m| m.trim() == "POST"),
            "expected Allow header containing POST, got: {allow:?}"
        );
    }

    // Stream send_prompt with Accept: text/event-stream and optional knobs (no session header).
    let streamed = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .header("accept", "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "Hello Tessera!",
                                "generationId": "gen-stream-1",
                                "sessionId": "thread-42",
                                "interfaceId": "web",
                                "reportPlan": true,
                                "effort": "low",
                                "maxOutputTokens": 512,
                                "temperature": 0.0
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(streamed.status(), StatusCode::OK);
    let mut sse = streamed.into_body().into_data_stream();
    let mut collected = String::new();
    while let Ok(Some(Ok(chunk))) = tokio::time::timeout(Duration::from_secs(2), sse.next()).await {
        collected.push_str(std::str::from_utf8(&chunk).unwrap());
        if collected.contains("\"replyText\":\"chunk-1 chunk-2\"") {
            break;
        }
    }
    assert!(
        collected.contains("notifications/progress")
            && collected.contains("\"progressToken\":\"gen-stream-1\"")
            && collected.contains("chunk-1 "),
        "expected progress notification with generationId, got: {collected}"
    );
    assert!(
        collected.contains("\"generationId\":\"gen-stream-1\"")
            && collected.contains("\"replyText\":\"chunk-1 chunk-2\""),
        "expected terminal reply with generationId, got: {collected}"
    );

    // Verify prepared SQS envelope carries identity from X-Id-Token + new field names + knobs.
    {
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 1);
        let env = &cap[0];
        assert_eq!(env["userId"], "alice");
        assert_eq!(env["userName"], "Alice");
        assert_eq!(env["generationId"], "gen-stream-1");
        assert_eq!(env["prompt"], "Hello Tessera!");
        assert!(env.get("messageId").is_none());
        assert!(env.get("messageText").is_none());
        assert!(env.get("agentId").is_none());
        assert!(env.get("allowAgentPromptSetup").is_none());
        assert_eq!(env["sessionId"], "thread-42");
        assert_eq!(env["interfaceId"], "web");
        assert_eq!(env["reportPlan"], true);
        assert_eq!(env["effort"], "low");
        assert_eq!(env["maxOutputTokens"], 512);
        assert_eq!(env["temperature"], 0.0);
        assert_eq!(env["outlet"]["service"], "sse");
    }

    // Stateless resources/list resolves Alice's canonical outlet from shared Streams.
    let list_resp = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":3,"method":"resources/list"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_json = body_json(list_resp).await;
    let uri = list_json["result"]["resources"][0]["uri"]
        .as_str()
        .expect("expected canonical outlet resource URI")
        .to_owned();
    assert!(
        uri.starts_with("tessera://outlets/"),
        "unexpected resource URI: {uri}"
    );

    // Stateless resources/read returns recorded events for Alice's outlet.
    let read_resp = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "resources/read",
                        "params": { "uri": uri }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_resp.status(), StatusCode::OK);
    let read_json = body_json(read_resp).await;
    let events_text = read_json["result"]["contents"][0]["text"]
        .as_str()
        .expect("expected resources/read JSON text");
    assert!(
        events_text.contains("gen-stream-1") && events_text.contains("chunk-1 chunk-2"),
        "expected recorded reply in resources/read, got: {events_text}"
    );

    // resources/list without outlets:read scope returns 403.
    let list_forbidden = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {no_outlets_scope}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":5,"method":"resources/list"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_forbidden.status(), StatusCode::FORBIDDEN);

    // Bob cannot read Alice's outlet resource.
    let read_forbidden = app
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_b}"))
                .header("x-id-token", &id_b)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 6,
                        "method": "resources/read",
                        "params": { "uri": uri }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_forbidden.status(), StatusCode::FORBIDDEN);

    // Second independent replica over shared Streams serves Alice without initialize,
    // even when a stale Mcp-Session-Id header is sent.
    let replica_inlet = WorkerSimInlet::new(streams.clone());
    let replica_captured = Arc::clone(&replica_inlet.captured);
    let replica_b = build_router(make_deps(
        default_verifier(&auth),
        Owners::memory(),
        streams,
        replica_inlet,
        InferenceAdmission::default(),
        None,
    ));

    let r_call = replica_b
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .header("mcp-session-id", "stale-session-from-replica-a")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 7,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "Hello replica B!",
                                "generationId": "gen-replica-b"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_call.status(), StatusCode::OK);
    let r_call_json = body_json(r_call).await;
    assert_eq!(
        r_call_json["result"]["structuredContent"]["generationId"],
        "gen-replica-b"
    );
    assert_eq!(replica_captured.lock().unwrap().len(), 1);

    let r_list = replica_b
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .header("mcp-session-id", "stale-session-from-replica-a")
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":8,"method":"resources/list"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_list.status(), StatusCode::OK);
    let r_list_json = body_json(r_list).await;
    assert_eq!(r_list_json["result"]["resources"][0]["uri"], uri);

    let r_read = replica_b
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .header("mcp-session-id", "stale-session-from-replica-a")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 9,
                        "method": "resources/read",
                        "params": { "uri": uri }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_read.status(), StatusCode::OK);
    let r_read_json = body_json(r_read).await;
    let r_events = r_read_json["result"]["contents"][0]["text"]
        .as_str()
        .expect("expected replica B resources/read JSON text");
    assert!(
        r_events.contains("gen-stream-1") && r_events.contains("gen-replica-b"),
        "expected both generations in replica B resources/read, got: {r_events}"
    );
}

#[tokio::test]
async fn send_prompt_rejects_identity_spoofing_missing_scope_and_invalid_admission() {
    let (app, _streams, _owners, captured, _auth) = setup();
    let access = test_token("alice", "mcp-client", SCOPES);
    let id_tok = test_id_token("alice", "mcp-client", Some("Alice Lovelace"), None);
    let no_prompt_scope = test_token("alice", "mcp-client", "openid outlets:read");

    // Missing prompts:write scope -> 403.
    let forbidden = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {no_prompt_scope}"))
                .header("x-id-token", &id_tok)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": { "name": "send_prompt", "arguments": { "prompt": "hi" } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    // Caller-supplied userId and userName rejected.
    for spoof in [
        json!({ "prompt": "hi", "userId": "bob" }),
        json!({ "prompt": "hi", "userName": "Mallory" }),
        json!({ "prompt": "   " }),
        json!({ "prompt": "hi", "sessionId": "   " }),
        json!({
            "prompt": "hi",
            "inference": [{ "service": "isoquant", "model": "glm-5.3-flash" }]
        }),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(header::AUTHORIZATION, format!("Bearer {access}"))
                    .header("x-id-token", &id_tok)
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "method": "tools/call",
                            "params": { "name": "send_prompt", "arguments": spoof }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(
            body["result"]["isError"], true,
            "expected error for {spoof}"
        );
    }

    // Incompatible Isoquant effort is rejected when isoquant is enabled.
    let auth = test_auth();
    let streams = Streams::memory();
    let isoquant_app = build_router(make_deps(
        default_verifier(&auth),
        Owners::memory(),
        streams.clone(),
        WorkerSimInlet::new(streams),
        InferenceAdmission {
            openrouter_enabled: true,
            isoquant_enabled: true,
            ..InferenceAdmission::default()
        },
        None,
    ));
    let bad_effort = isoquant_app
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "hi",
                                "inference": [{ "service": "isoquant", "model": "glm-5.3-flash" }],
                                "effort": "medium"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let bad_effort_json = body_json(bad_effort).await;
    assert_eq!(bad_effort_json["result"]["isError"], true);
    assert!(
        bad_effort_json["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("effort"),
        "expected effort error: {bad_effort_json}"
    );

    assert!(captured.lock().unwrap().is_empty());
}

#[tokio::test]
async fn steer_generation_enforces_ownership_and_list_tasks_uses_verified_agent() {
    let auth = test_auth();
    let streams = Streams::memory();
    let owners = Owners::memory();
    let seen_agents = Arc::new(Mutex::new(Vec::new()));
    let lister = Arc::new(RecordingTaskLister {
        seen_agent_ids: Arc::clone(&seen_agents),
    });
    let app = build_router(make_deps(
        default_verifier(&auth),
        owners,
        streams.clone(),
        WorkerSimInlet::new(streams),
        InferenceAdmission::default(),
        Some((lister, 10)),
    ));
    let access_a = test_token("alice", "mcp-client", SCOPES);
    let id_a = test_id_token("alice", "mcp-client", Some("Alice"), None);
    let access_b = test_token("bob", "mcp-client", SCOPES);
    let id_b = test_id_token("bob", "mcp-client", Some("Bob"), None);

    // Alice sends a prompt with generationId "gen-own-1" (binds generation ownership).
    let send = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "hi",
                                "generationId": "gen-own-1",
                                "waitForReply": false
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(send.status(), StatusCode::OK);
    let send_json = body_json(send).await;
    assert_eq!(
        send_json["result"]["structuredContent"]["generationId"],
        "gen-own-1"
    );

    // Bob cannot steal Alice's generationId on send_prompt.
    let hijack_gen = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_b}"))
                .header("x-id-token", &id_b)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "hijack",
                                "generationId": "gen-own-1",
                                "waitForReply": false
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hijack_gen.status(), StatusCode::FORBIDDEN);

    // Bob cannot steer Alice's generationId -> 403.
    let bob_steer = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_b}"))
                .header("x-id-token", &id_b)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "steer_generation",
                            "arguments": {
                                "generationId": "gen-own-1",
                                "text": "nope"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bob_steer.status(), StatusCode::FORBIDDEN);

    // Alice passes ownership check on her own generationId (503 because steering backend is unset in hermetic test).
    let alice_steer = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": {
                            "name": "steer_generation",
                            "arguments": {
                                "generationId": "gen-own-1",
                                "text": "add detail"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(alice_steer.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Missing steering:write scope -> 403.
    let no_steer_scope = test_token("alice", "mcp-client", "openid prompts:write");
    let steer_forbidden = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {no_steer_scope}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 5,
                        "method": "tools/call",
                        "params": {
                            "name": "steer_generation",
                            "arguments": { "generationId": "gen-own-1", "text": "hi" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(steer_forbidden.status(), StatusCode::FORBIDDEN);

    // list_tasks rejects caller-supplied userId.
    let bad_tasks = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 6,
                        "method": "tools/call",
                        "params": {
                            "name": "list_tasks",
                            "arguments": { "userId": "bob" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let bad_tasks_json = body_json(bad_tasks).await;
    assert_eq!(bad_tasks_json["result"]["isError"], true);

    // list_tasks with no arguments queries strictly for verified user_id ("alice").
    let tasks = app
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access_a}"))
                .header("x-id-token", &id_a)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 7,
                        "method": "tools/call",
                        "params": { "name": "list_tasks", "arguments": {} }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tasks.status(), StatusCode::OK);
    let tasks_json = body_json(tasks).await;
    assert_eq!(
        tasks_json["result"]["structuredContent"]["tasks"][0]["description"],
        "task for alice"
    );
    assert_eq!(*seen_agents.lock().unwrap(), vec!["alice"]);
}

#[tokio::test]
async fn canonical_events_receives_send_prompt_replies_and_replays_last_event_id() {
    let (app, streams, _owners, _captured, _auth) = setup();
    // Only outlets:read is required for GET /v1/events (not outlets:write).
    let read_only_access = test_token("alice", "mcp-client", "openid outlets:read");
    let full_access = test_token("alice", "mcp-client", SCOPES);
    let id_tok = test_id_token("alice", "mcp-client", Some("Alice"), None);

    let sse_resp = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {read_only_access}"))
                .header("x-id-token", &id_tok)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let outlet_id = sse_resp.headers()["x-outlet-id"]
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        outlet_id,
        streams
            .ensure_for_user("alice", "alice", "mcp-client")
            .await
            .unwrap()
    );

    // Trigger send_prompt WITHOUT passing outletId.
    let send = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {full_access}"))
                .header("x-id-token", &id_tok)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "canonical stream test",
                                "generationId": "gen-canon-1",
                                "waitForReply": false
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let send_json = body_json(send).await;
    assert_eq!(
        send_json["result"]["structuredContent"]["outletId"],
        outlet_id
    );
    assert_eq!(
        send_json["result"]["structuredContent"]["eventsUrl"],
        "/v1/events"
    );

    let mut sse = sse_resp.into_body().into_data_stream();
    let mut collected = String::new();
    while let Ok(Some(Ok(chunk))) = tokio::time::timeout(Duration::from_secs(2), sse.next()).await {
        collected.push_str(std::str::from_utf8(&chunk).unwrap());
        if collected.contains("\"replyText\":\"chunk-1 chunk-2\"") {
            break;
        }
    }
    assert!(
        collected.contains("\"generationId\":\"gen-canon-1\"")
            && collected.contains("chunk-1 ")
            && collected.contains("thinking step")
            && collected.contains("chunk-1 chunk-2"),
        "expected delta, plan, and reply on GET /v1/events, got: {collected}"
    );

    // Publish a second generation reply, then reconnect with Last-Event-ID of the first durable reply.
    // The ephemeral plan event must not be persisted or replayed.
    let first_events = streams.read(&outlet_id, "0-0").await.unwrap();
    assert_eq!(first_events.len(), 1);
    assert_eq!(first_events[0].kind, "reply");
    let first_reply_id = first_events[0].id.clone();
    streams
        .publish(
            &outlet_id,
            "alice",
            "gen-canon-2",
            "reply",
            &json!({"generationId": "gen-canon-2", "outcome": "delivered", "replyText": "second"}),
        )
        .await
        .unwrap();

    let replay_resp = app
        .clone()
        .oneshot(
            Request::get("/v1/events")
                .header(header::AUTHORIZATION, format!("Bearer {read_only_access}"))
                .header("x-id-token", &id_tok)
                .header("last-event-id", &first_reply_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay_resp.status(), StatusCode::OK);
    let mut replay_stream = replay_resp.into_body().into_data_stream();
    let mut replayed = String::new();
    while let Ok(Some(Ok(chunk))) =
        tokio::time::timeout(Duration::from_millis(500), replay_stream.next()).await
    {
        replayed.push_str(std::str::from_utf8(&chunk).unwrap());
        if replayed.contains("gen-canon-2") {
            break;
        }
    }
    assert!(
        !replayed.contains("thinking step") && !replayed.contains("gen-canon-1"),
        "Last-Event-ID replay must skip ephemeral plans and earlier replies, got: {replayed}"
    );
    assert!(
        replayed.contains("gen-canon-2"),
        "expected replay of gen-canon-2 reply, got: {replayed}"
    );

    // Explicit GET /v1/outlets/{outlet_id}/events rejects another user with 403.
    let bob_access = test_token("bob", "mcp-client", "openid outlets:read");
    let bob_id = test_id_token("bob", "mcp-client", Some("Bob"), None);
    let bob_probe = app
        .clone()
        .oneshot(
            Request::get(format!("/v1/outlets/{outlet_id}/events"))
                .header(header::AUTHORIZATION, format!("Bearer {bob_access}"))
                .header("x-id-token", &bob_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bob_probe.status(), StatusCode::FORBIDDEN);

    // Explicit outletId owned by Alice works and returns /v1/outlets/{outlet_id}/events.
    let custom_outlet = streams
        .register("alice", "alice", "mcp-client")
        .await
        .unwrap();
    let bob_outlet = streams.register("bob", "bob", "mcp-client").await.unwrap();
    let bob_outlet_err = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {full_access}"))
                .header("x-id-token", &id_tok)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "wrong outlet",
                                "outletId": bob_outlet,
                                "waitForReply": false
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bob_outlet_err.status(), StatusCode::FORBIDDEN);

    let explicit_send = app
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {full_access}"))
                .header("x-id-token", &id_tok)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "explicit outlet",
                                "outletId": custom_outlet,
                                "waitForReply": false
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(explicit_send.status(), StatusCode::OK);
    let explicit_json = body_json(explicit_send).await;
    assert_eq!(
        explicit_json["result"]["structuredContent"]["outletId"],
        custom_outlet
    );
    assert_eq!(
        explicit_json["result"]["structuredContent"]["eventsUrl"],
        format!("/v1/outlets/{custom_outlet}/events")
    );
}

#[tokio::test]
async fn send_prompt_omits_agent_name_when_id_token_has_none_and_outlet_checks_agent_id() {
    let (app, streams, _owners, captured, _auth) = setup();
    let access = test_token("alice", "mcp-client", SCOPES);
    let id_no_name = test_id_token("alice", "mcp-client", None, None);

    let send = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_no_name)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "no display name",
                                "waitForReply": false
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(send.status(), StatusCode::OK);
    {
        let cap = captured.lock().unwrap();
        assert_eq!(cap.len(), 1);
        assert_eq!(cap[0]["userId"], "alice");
        assert!(cap[0].get("userName").is_none());
    }

    // Same (sub, client_id) but different registered user_id must be rejected on explicit outlet route.
    let mismatched_agent_outlet = streams
        .register("other-agent", "alice", "mcp-client")
        .await
        .unwrap();
    let read_access = test_token("alice", "mcp-client", "openid outlets:read");
    let probe = app
        .oneshot(
            Request::get(format!("/v1/outlets/{mismatched_agent_outlet}/events"))
                .header(header::AUTHORIZATION, format!("Bearer {read_access}"))
                .header("x-id-token", &id_no_name)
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
    let app = build_router(make_deps(
        custom_verifier(),
        Owners::memory(),
        streams.clone(),
        WorkerSimInlet::new(streams.clone()),
        InferenceAdmission::default(),
        None,
    ));

    // Case 1: id_token expires before access_token.
    let now = now_epoch_secs();
    let long_access = mint_access("alice", "mcp-client", "openid outlets:read", now + 300);
    let short_id = mint_id(ISSUER, "alice", "mcp-client", "alice", None, now + 2, "JWT");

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

    // Case 2: access_token expires before id_token on explicit /v1/outlets/{id}/events.
    let now = now_epoch_secs();
    let short_access = mint_access("alice", "mcp-client", "openid outlets:read", now + 2);
    let long_id = mint_id(
        ISSUER,
        "alice",
        "mcp-client",
        "alice",
        None,
        now + 300,
        "JWT",
    );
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

pub(crate) struct ReadCounterLogger {
    counts: Mutex<std::collections::HashMap<String, usize>>,
    subscribe_counts: Mutex<std::collections::HashMap<String, usize>>,
}

impl log::Log for ReadCounterLogger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Trace
    }

    fn log(&self, record: &log::Record<'_>) {
        let msg = record.args().to_string();
        let target = if msg == "outlet stream read" {
            &self.counts
        } else if msg == "outlet subscribed" {
            &self.subscribe_counts
        } else {
            return;
        };
        let Some(outlet_id) = record.key_values().get("outlet_id".into()) else {
            return;
        };
        *target
            .lock()
            .unwrap()
            .entry(outlet_id.to_string())
            .or_default() += 1;
    }

    fn flush(&self) {}
}

pub(crate) fn install_read_counter() -> &'static ReadCounterLogger {
    static INSTALLED: std::sync::OnceLock<&'static ReadCounterLogger> = std::sync::OnceLock::new();
    INSTALLED.get_or_init(|| {
        let logger: &'static ReadCounterLogger = Box::leak(Box::new(ReadCounterLogger {
            counts: Mutex::new(std::collections::HashMap::new()),
            subscribe_counts: Mutex::new(std::collections::HashMap::new()),
        }));
        let _ = log::set_logger(logger);
        log::set_max_level(log::LevelFilter::Trace);
        logger
    })
}

pub(crate) fn outlet_read_count(logger: &ReadCounterLogger, outlet_id: &str) -> usize {
    logger
        .counts
        .lock()
        .unwrap()
        .get(outlet_id)
        .copied()
        .unwrap_or(0)
}

fn outlet_subscribe_count(logger: &ReadCounterLogger, outlet_id: &str) -> usize {
    logger
        .subscribe_counts
        .lock()
        .unwrap()
        .get(outlet_id)
        .copied()
        .unwrap_or(0)
}

#[derive(Clone)]
struct SilentInlet;

impl Inlet for SilentInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, _push: Push) -> InletOutcome {
        InletOutcome::Accepted {
            promote_failed: false,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn live_sse_endpoints_replay_history_skip_idle_polls_and_wake_on_publish() {
    let logger = install_read_counter();
    let (app, streams, _owners, _captured, _auth) = setup();
    let read_access = test_token("alice-idle", "mcp-client", "openid outlets:read");
    let id_tok = test_id_token("alice-idle", "mcp-client", Some("Alice"), None);

    // Pre-populate both canonical and explicit outlets.
    let canon_outlet = streams
        .ensure_for_user("alice-idle", "alice-idle", "mcp-client")
        .await
        .unwrap();
    let explicit_outlet = streams
        .register("alice-idle", "alice-idle", "mcp-client")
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

        // Pre-existing durable event replays immediately without waiting for a wake.
        let chunk = body.next().await.unwrap().unwrap();
        let text = std::str::from_utf8(&chunk).unwrap();
        assert!(
            text.contains(expected_pre),
            "{path}: expected initial replay {expected_pre}, got: {text}"
        );

        // Drive the stream through its empty drain into the idle wait, then advance past 2x the old 5s poll timer.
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

        // Publish a live delta and a durable reply while parked; both must arrive immediately.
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

#[tokio::test(start_paused = true)]
async fn send_prompt_wait_for_reply_skips_idle_polls_while_live() {
    let logger = install_read_counter();
    let auth = test_auth();
    let streams = Streams::memory();
    let app = build_router(make_deps(
        default_verifier(&auth),
        Owners::memory(),
        streams.clone(),
        SilentInlet,
        InferenceAdmission::default(),
        None,
    ));

    // Mode 1: SSE waitForReply=true.
    let sse_access = test_token("alice-sp-sse", "mcp-client", SCOPES);
    let sse_id = test_id_token("alice-sp-sse", "mcp-client", Some("Alice"), None);
    let sse_outlet = streams
        .ensure_for_user("alice-sp-sse", "alice-sp-sse", "mcp-client")
        .await
        .unwrap();
    let sse_resp = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {sse_access}"))
                .header(header::ACCEPT, "text/event-stream")
                .header("x-id-token", &sse_id)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "wait sse",
                                "generationId": "gen-sp-sse",
                                "waitForReply": true
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let mut sse_body = sse_resp.into_body().into_data_stream();
    let reads_before = {
        let mut sse_next = std::pin::pin!(sse_body.next());
        // Let the stream perform its initial read and park on sub.recv().
        tokio::task::yield_now().await;
        tokio::select! {
            _ = &mut sse_next => panic!("send_prompt SSE emitted unexpectedly before publish"),
            _ = tokio::time::sleep(Duration::from_millis(1)) => {}
        }
        let reads_before = outlet_read_count(logger, &sse_outlet);
        assert!(
            reads_before >= 1,
            "send_prompt SSE: expected at least one initial Streams::read before idle (log format guard)"
        );
        tokio::select! {
            _ = &mut sse_next => panic!("send_prompt SSE emitted unexpectedly while idle"),
            _ = tokio::time::sleep(Duration::from_secs(6)) => {}
        }
        assert_eq!(
            outlet_read_count(logger, &sse_outlet),
            reads_before,
            "send_prompt SSE must not execute periodic idle Streams::read polls while live"
        );
        reads_before
    };
    // 50 consecutive ephemeral deltas must trigger zero additional Streams::read calls.
    for i in 0..50 {
        streams
            .publish_delta(
                &sse_outlet,
                "alice-sp-sse",
                "gen-sp-sse",
                "delta",
                &format!("c{i} "),
            )
            .await
            .unwrap();
        let chunk = sse_body.next().await.unwrap().unwrap();
        assert!(
            std::str::from_utf8(&chunk)
                .unwrap()
                .contains(&format!("c{i} ")),
            "expected streamed progress delta c{i}"
        );
    }
    assert_eq!(
        outlet_read_count(logger, &sse_outlet),
        reads_before,
        "send_prompt SSE must not call Streams::read on ephemeral deltas"
    );
    let sse_next = std::pin::pin!(sse_body.next());
    streams
        .publish(
            &sse_outlet,
            "alice-sp-sse",
            "gen-sp-sse",
            "reply",
            &json!({"generationId": "gen-sp-sse", "outcome": "delivered", "replyText": "sse-ok"}),
        )
        .await
        .unwrap();
    let sse_chunk = sse_next.await.unwrap().unwrap();
    assert!(
        std::str::from_utf8(&sse_chunk).unwrap().contains("sse-ok"),
        "expected immediate SSE reply after DurableWake"
    );

    // Mode 2: synchronous JSON waitForReply=true.
    let json_access = test_token("alice-sp-json", "mcp-client", SCOPES);
    let json_id = test_id_token("alice-sp-json", "mcp-client", Some("Alice"), None);
    let json_outlet = streams
        .ensure_for_user("alice-sp-json", "alice-sp-json", "mcp-client")
        .await
        .unwrap();
    let json_app = app.clone();
    let mut json_task = tokio::spawn(async move {
        json_app
            .oneshot(
                Request::post("/mcp")
                    .header(header::AUTHORIZATION, format!("Bearer {json_access}"))
                    .header(header::ACCEPT, "application/json")
                    .header("x-id-token", &json_id)
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 11,
                            "method": "tools/call",
                            "params": {
                                "name": "send_prompt",
                                "arguments": {
                                    "prompt": "wait json",
                                    "generationId": "gen-sp-json",
                                    "waitForReply": true
                                }
                            }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
    });
    tokio::task::yield_now().await;
    tokio::select! {
        _ = &mut json_task => panic!("send_prompt JSON returned unexpectedly before publish"),
        _ = tokio::time::sleep(Duration::from_millis(1)) => {}
    }
    let json_reads_before = outlet_read_count(logger, &json_outlet);
    assert!(
        json_reads_before >= 1,
        "send_prompt JSON: expected at least one initial Streams::read before idle (log format guard)"
    );
    tokio::select! {
        _ = &mut json_task => panic!("send_prompt JSON returned unexpectedly while idle"),
        _ = tokio::time::sleep(Duration::from_secs(6)) => {}
    }
    assert_eq!(
        outlet_read_count(logger, &json_outlet),
        json_reads_before,
        "send_prompt JSON must not execute periodic idle Streams::read polls while live"
    );
    for i in 0..50 {
        streams
            .publish_delta(
                &json_outlet,
                "alice-sp-json",
                "gen-sp-json",
                "delta",
                &format!("j{i}"),
            )
            .await
            .unwrap();
    }
    tokio::task::yield_now().await;
    tokio::select! {
        _ = &mut json_task => panic!("send_prompt JSON returned unexpectedly on deltas"),
        _ = tokio::time::sleep(Duration::from_millis(5)) => {}
    }
    assert_eq!(
        outlet_read_count(logger, &json_outlet),
        json_reads_before,
        "send_prompt JSON must not call Streams::read on ephemeral deltas"
    );
    streams
        .publish(
            &json_outlet,
            "alice-sp-json",
            "gen-sp-json",
            "reply",
            &json!({"generationId": "gen-sp-json", "outcome": "delivered", "replyText": "json-ok"}),
        )
        .await
        .unwrap();
    let json_resp = json_task.await.unwrap();
    let json_val = body_json(json_resp).await;
    assert_eq!(
        json_val["result"]["structuredContent"]["replyText"],
        "json-ok"
    );

    // Mode 3: waitForReply=false must not subscribe to the live outlet stream.
    let async_access = test_token("alice-sp-async", "mcp-client", SCOPES);
    let async_id = test_id_token("alice-sp-async", "mcp-client", Some("Alice"), None);
    let async_outlet = streams
        .ensure_for_user("alice-sp-async", "alice-sp-async", "mcp-client")
        .await
        .unwrap();
    let subs_before = outlet_subscribe_count(logger, &async_outlet);
    let async_resp = app
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {async_access}"))
                .header(header::ACCEPT, "application/json")
                .header("x-id-token", &async_id)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 12,
                        "method": "tools/call",
                        "params": {
                            "name": "send_prompt",
                            "arguments": {
                                "prompt": "fire and forget",
                                "generationId": "gen-sp-async",
                                "waitForReply": false
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(async_resp.status(), StatusCode::OK);
    assert_eq!(
        outlet_subscribe_count(logger, &async_outlet),
        subs_before,
        "send_prompt with waitForReply=false must not open a live subscription"
    );
}

#[tokio::test]
async fn mcp_2026_07_28_stateless_discover_headers_cache_hints_and_cors() {
    use tessera_core::mcp_protocol::build_request_meta;
    let (app, _streams, _owners, _captured, _auth) = setup();
    let access = test_token("alice-modern", "mcp-client", SCOPES);
    let id_tok = test_id_token("alice-modern", "mcp-client", Some("Alice"), None);
    let meta = build_request_meta("2026-07-28", "test-client", "1.0.0");

    // CORS preflight allows Mcp-Method and Mcp-Name.
    let preflight = app
        .clone()
        .oneshot(
            Request::builder()
                .method(axum::http::Method::OPTIONS)
                .uri("/mcp")
                .header(header::ORIGIN, "http://localhost:5173")
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    let allow_headers = preflight
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    assert!(allow_headers.contains("mcp-method"), "{allow_headers}");
    assert!(allow_headers.contains("mcp-name"), "{allow_headers}");

    // server/discover returns supportedVersions, capabilities, resultType, cache hints, serverInfo.
    let discover = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "server/discover")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "d1",
                        "method": "server/discover",
                        "params": { "_meta": meta }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(discover.status(), StatusCode::OK);
    assert_eq!(
        discover
            .headers()
            .get("mcp-protocol-version")
            .and_then(|v| v.to_str().ok()),
        Some("2026-07-28")
    );
    let disc_json = body_json(discover).await;
    assert_eq!(disc_json["result"]["resultType"], "complete");
    assert_eq!(disc_json["result"]["cacheScope"], "public");
    assert_eq!(disc_json["result"]["ttlMs"], 300_000);
    assert!(
        disc_json["result"]["supportedVersions"]
            .as_array()
            .unwrap()
            .contains(&json!("2026-07-28"))
    );
    assert_eq!(
        disc_json["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "tessera-mcp-server"
    );

    // tools/list returns public cacheable resultType.
    let list_tools = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "tools/list")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "t1",
                        "method": "tools/list",
                        "params": { "_meta": meta }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_tools.status(), StatusCode::OK);
    let tools_json = body_json(list_tools).await;
    assert_eq!(tools_json["result"]["resultType"], "complete");
    assert_eq!(tools_json["result"]["cacheScope"], "public");
    assert_eq!(tools_json["result"]["ttlMs"], 300_000);

    // resources/list and resources/read return private, ttlMs: 0.
    let res_list = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "resources/list")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "r1",
                        "method": "resources/list",
                        "params": { "_meta": meta }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_list.status(), StatusCode::OK);
    let res_list_json = body_json(res_list).await;
    assert_eq!(res_list_json["result"]["resultType"], "complete");
    assert_eq!(res_list_json["result"]["cacheScope"], "private");
    assert_eq!(res_list_json["result"]["ttlMs"], 0);
    let uri = res_list_json["result"]["resources"][0]["uri"]
        .as_str()
        .unwrap()
        .to_owned();

    let res_read = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "resources/read")
                .header("mcp-name", &uri)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "r2",
                        "method": "resources/read",
                        "params": { "uri": uri, "_meta": meta }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_read.status(), StatusCode::OK);
    let res_read_json = body_json(res_read).await;
    assert_eq!(res_read_json["result"]["resultType"], "complete");
    assert_eq!(res_read_json["result"]["cacheScope"], "private");
    assert_eq!(res_read_json["result"]["ttlMs"], 0);

    // tools/call with valid Mcp-Method + Mcp-Name returns resultType: "complete".
    let call = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "tools/call")
                .header("mcp-name", "list_tasks")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "c1",
                        "method": "tools/call",
                        "params": { "name": "list_tasks", "arguments": {}, "_meta": meta }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(call.status(), StatusCode::OK);
    let call_json = body_json(call).await;
    assert_eq!(call_json["result"]["resultType"], "complete");

    // Header mismatch returns 400 + -32020.
    let mismatch = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "tools/call")
                .header("mcp-name", "other")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "m1",
                        "method": "tools/call",
                        "params": { "name": "list_tasks", "arguments": {}, "_meta": meta }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);
    let mismatch_json = body_json(mismatch).await;
    assert_eq!(mismatch_json["error"]["code"], -32020);

    // Unsupported version returns 400 + -32022.
    let bad_ver = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .header("mcp-protocol-version", "1999-01-01")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": "v1", "method": "server/discover", "params": {} })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_ver.status(), StatusCode::BAD_REQUEST);
    let bad_ver_json = body_json(bad_ver).await;
    assert_eq!(bad_ver_json["error"]["code"], -32022);

    // initialize under 2026-07-28 returns 404 + -32601 naming supported versions.
    let init_modern = app
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", &id_tok)
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "initialize")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "i1",
                        "method": "initialize",
                        "params": { "protocolVersion": "2026-07-28", "_meta": meta }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(init_modern.status(), StatusCode::NOT_FOUND);
    let init_modern_json = body_json(init_modern).await;
    assert_eq!(init_modern_json["error"]["code"], -32601);
    assert!(
        init_modern_json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("2026-07-28")
    );
}
