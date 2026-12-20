use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use futures::StreamExt;
use serde_json::{Value, json};
use tessera_auth::{JwtVerifier, test_auth, test_token};
use tessera_http::config::InferenceAdmission;
use tessera_http::intake::{Inlet, InletOutcome, Owners, Push};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCOPES: &str =
    "agents:write outlets:write outlets:read envelopes:write tasks:read steering:write";

/// Simulates the separated worker publishing live deltas + durable reply to Redis/memory streams.
struct WorkerSimInlet {
    streams: Streams,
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
        let agent_id = push.agent_id.clone();
        let message_id = push.message_id.clone();
        let streams = self.streams.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let _ = streams
                .publish_delta(&outlet_id, &agent_id, &message_id, "delta", "chunk-1 ")
                .await;
            let _ = streams
                .publish_delta(&outlet_id, &agent_id, &message_id, "delta", "chunk-2")
                .await;
            let _ = streams
                .publish(
                    &outlet_id,
                    &agent_id,
                    &message_id,
                    "reply",
                    &json!({
                        "v": 1,
                        "agentId": agent_id,
                        "interfaceId": "mcp",
                        "messageId": message_id,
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

fn setup() -> (Router, Streams, CancellationToken) {
    let auth = test_auth();
    // Resource server holds ONLY public JWKS, zero private signing keys.
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer().to_owned(),
        vec![
            auth.audience().to_owned(),
            "https://mcp.tessera.test".into(),
        ],
        &auth.jwks_json(),
    )
    .unwrap();
    let streams = Streams::memory();
    let shutdown = CancellationToken::new();
    let router = build_router(McpServerDeps {
        public_url: "https://mcp.tessera.test".into(),
        oauth_issuer_url: auth.issuer().to_owned(),
        allowed_origins: vec!["https://tessera.test".into()],
        verifier,
        owners: Owners::memory(),
        streams: streams.clone(),
        inlet: WorkerSimInlet {
            streams: streams.clone(),
        },
        inference: InferenceAdmission::default(),
        tasks: None,
        steering: None,
        readiness: None,
        shutdown: shutdown.clone(),
    });
    (router, streams, shutdown)
}

async fn body_json(resp: Response) -> Value {
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn mcp_oauth_discovery_origin_guard_bola_and_streaming_agent_tool() {
    let (app, _streams, _shutdown) = setup();
    let user_a = test_token("alice", "mcp-client", SCOPES);
    let user_b = test_token("bob", "mcp-client", SCOPES);

    // 1. Unauthenticated /mcp returns 401 with RFC 9728 WWW-Authenticate challenge.
    let unauth = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":1,"method":"ping"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    let www = unauth.headers()[header::WWW_AUTHENTICATE].to_str().unwrap();
    assert!(
        www.contains(
            "resource_metadata=\"https://mcp.tessera.test/.well-known/oauth-protected-resource\""
        ),
        "unexpected WWW-Authenticate: {www}"
    );

    // 2. RFC 9728 Protected Resource Metadata advertises issuer and resource.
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
    assert_eq!(prm_json["resource"], "https://mcp.tessera.test");
    assert_eq!(prm_json["authorization_servers"][0], "https://tessera.test");

    // 3. Untrusted Origin rejected with 403 (DNS rebinding guard).
    let bad_origin = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("origin", "https://evil.example")
                .header("authorization", format!("Bearer {user_a}"))
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":1,"method":"ping"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_origin.status(), StatusCode::FORBIDDEN);

    // 4. Initialize session as User A.
    let init = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("authorization", format!("Bearer {user_a}"))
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
    let session_id = init.headers()["mcp-session-id"]
        .to_str()
        .unwrap()
        .to_owned();

    // 5. User B cannot hijack User A's MCP session (BOLA -> 403).
    let hijack = app
        .clone()
        .oneshot(
            Request::get("/mcp")
                .header("authorization", format!("Bearer {user_b}"))
                .header("mcp-session-id", &session_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hijack.status(), StatusCode::FORBIDDEN);

    // 6. Call `create_agent` then `send_message` with `Accept: text/event-stream` and verify live delta progress + terminal reply!
    let created = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("authorization", format!("Bearer {user_a}"))
                .header("mcp-session-id", &session_id)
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
    assert_eq!(created.status(), StatusCode::OK);
    let created_json = body_json(created).await;
    let agent_id = created_json["result"]["structuredContent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let streamed = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("authorization", format!("Bearer {user_a}"))
                .header("mcp-session-id", &session_id)
                .header("accept", "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "send_message",
                            "arguments": {
                                "agentId": agent_id,
                                "message": "Hello agent!"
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
        collected.contains("notifications/progress") && collected.contains("chunk-1 "),
        "expected live delta progress notification in SSE stream, got: {collected}"
    );
    assert!(
        collected.contains("\"replyText\":\"chunk-1 chunk-2\""),
        "expected terminal JSON-RPC reply in SSE stream, got: {collected}"
    );

    // 7. GET /mcp with Last-Event-ID replays session notifications cleanly.
    let get_sse = app
        .clone()
        .oneshot(
            Request::get("/mcp")
                .header("authorization", format!("Bearer {user_a}"))
                .header("mcp-session-id", &session_id)
                .header("last-event-id", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_sse.status(), StatusCode::OK);
    let mut get_stream = get_sse.into_body().into_data_stream();
    let replayed = tokio::time::timeout(Duration::from_secs(1), get_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let replayed_text = std::str::from_utf8(&replayed).unwrap();
    assert!(
        replayed_text.contains("id: 2"),
        "expected replay from seq 2, got: {replayed_text}"
    );

    // 8. DELETE /mcp terminates session.
    let del = app
        .clone()
        .oneshot(
            Request::delete("/mcp")
                .header("authorization", format!("Bearer {user_a}"))
                .header("mcp-session-id", &session_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn mcp_send_message_stamps_outlet_descriptor_and_session_id() {
    use std::sync::{Arc, Mutex};

    struct CapturingInlet {
        streams: Streams,
        captured: Arc<Mutex<Vec<Value>>>,
    }
    impl Inlet for CapturingInlet {
        fn claim_check_enabled(&self) -> bool {
            false
        }
        async fn push(&self, push: Push) -> InletOutcome {
            let wire: Value = serde_json::from_str(&push.envelope_json).unwrap();
            let outlet_id = wire["outlet"]["target"]["outletId"]
                .as_str()
                .unwrap()
                .to_owned();
            self.captured.lock().unwrap().push(wire);
            let _ = self
                .streams
                .publish(
                    &outlet_id,
                    &push.agent_id,
                    &push.message_id,
                    "reply",
                    &json!({
                        "v": 1,
                        "agentId": push.agent_id,
                        "interfaceId": push.interface_id,
                        "messageId": push.message_id,
                        "outcome": "delivered",
                        "replyText": "ok"
                    }),
                )
                .await;
            InletOutcome::Accepted {
                promote_failed: false,
            }
        }
    }

    let auth = test_auth();
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer().to_owned(),
        vec![
            auth.audience().to_owned(),
            "https://mcp.tessera.test".into(),
        ],
        &auth.jwks_json(),
    )
    .unwrap();
    let streams = Streams::memory();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let app = build_router(McpServerDeps {
        public_url: "https://mcp.tessera.test".into(),
        oauth_issuer_url: auth.issuer().to_owned(),
        allowed_origins: vec!["https://tessera.test".into()],
        verifier,
        owners: Owners::memory(),
        streams: streams.clone(),
        inlet: CapturingInlet {
            streams,
            captured: Arc::clone(&captured),
        },
        inference: InferenceAdmission::default(),
        tasks: None,
        steering: None,
        readiness: None,
        shutdown: CancellationToken::new(),
    });
    let user = test_token("alice", "mcp-client", SCOPES);

    // tools/list advertises optional sessionId on send_message.
    let list = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("authorization", format!("Bearer {user}"))
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let list_json = body_json(list).await;
    let send_tool = list_json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "send_message")
        .unwrap();
    assert!(
        send_tool["inputSchema"]["properties"]["sessionId"].is_object(),
        "expected sessionId in send_message inputSchema: {send_tool}"
    );

    // Explicit sessionId is stamped onto submitted envelope.
    let explicit = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("authorization", format!("Bearer {user}"))
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "send_message",
                            "arguments": {
                                "message": "hello session",
                                "sessionId": "mcp-thread-7"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(explicit.status(), StatusCode::OK);
    let explicit_json = body_json(explicit).await;
    assert_eq!(explicit_json["result"]["isError"], false);

    // Omitting sessionId defaults to "default".
    let defaulted = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("authorization", format!("Bearer {user}"))
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "send_message",
                            "arguments": {
                                "message": "hello default"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(defaulted.status(), StatusCode::OK);
    let defaulted_json = body_json(defaulted).await;
    assert_eq!(defaulted_json["result"]["isError"], false);

    // Blank sessionId is rejected.
    let blank = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("authorization", format!("Bearer {user}"))
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": {
                            "name": "send_message",
                            "arguments": {
                                "message": "hello blank",
                                "sessionId": "   "
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let blank_json = body_json(blank).await;
    assert_eq!(blank_json["result"]["isError"], true);

    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0]["outlet"]["service"], "sse");
    assert!(captured[0]["outlet"]["target"]["outletId"].is_string());
    assert!(captured[0].get("outletId").is_none());
    assert_eq!(captured[0]["sessionId"], "mcp-thread-7");

    assert_eq!(captured[1]["outlet"]["service"], "sse");
    assert!(captured[1]["outlet"]["target"]["outletId"].is_string());
    assert!(captured[1].get("outletId").is_none());
    assert_eq!(captured[1]["sessionId"], "default");
}
