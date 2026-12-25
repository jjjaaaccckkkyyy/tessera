//! Canonical per-agent SSE (`GET /v1/events`), generation ownership binding
//! across `(sub, client_id)`, cursor replay, and shutdown semantics through
//! `tessera-mcp-server`.

use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use clap::Parser;
use futures::StreamExt;
use serde_json::{Value, json};
use tessera::cli::{Cli, Command};
use tessera::config::{WorkerConfig, inference_admission};
use tessera::intake::{Inlet, InletOutcome, Owners, Push};
use tessera_auth::{JwtVerifier, test_auth, test_id_token, test_token};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_sse_gateway::{SseGatewayDeps, build_router as build_sse_router};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCOPES: &str = "openid prompts:write outlets:write outlets:read tasks:read steering:write";

struct Queue;

impl Inlet for Queue {
    fn claim_check_enabled(&self) -> bool {
        false
    }
    async fn push(&self, push: Push) -> InletOutcome {
        let wire: Value = serde_json::from_str(&push.envelope_json).unwrap();
        assert_eq!(wire["outlet"]["service"], "sse");
        assert!(wire["outlet"]["target"]["outletId"].is_string());
        assert!(wire.get("outletId").is_none());
        assert!(wire.get("replyTo").is_none());
        assert_eq!(wire["sessionId"], "default");
        InletOutcome::Accepted {
            promote_failed: false,
        }
    }
}

fn setup() -> (Router, Router, Streams, CancellationToken) {
    let cli = Cli::parse_from([
        "tessera",
        "worker",
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/envelopes",
        "--openrouter-api-key",
        "test",
    ]);
    let Command::Worker(args) = cli.command else {
        panic!("expected worker subcommand");
    };
    let config = WorkerConfig::from_args(&args).unwrap();
    let streams = Streams::memory();
    let shutdown = CancellationToken::new();
    let auth = test_auth();
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer().to_owned(),
        vec![auth.audience().to_owned()],
        &auth.jwks_json(),
    )
    .unwrap();
    let mcp_app = build_router(McpServerDeps {
        public_url: auth.origin().to_owned(),
        oauth_issuer_url: auth.issuer().to_owned(),
        allowed_origins: vec![auth.origin().to_owned()],
        verifier: verifier.clone(),
        owners: Owners::memory(),
        streams: streams.clone(),
        inlet: Queue,
        inference: inference_admission(config.inference),
        tasks: None,
        steering: None,
        readiness: None,
        shutdown: shutdown.clone(),
    });
    let sse_app = build_sse_router(SseGatewayDeps {
        public_url: auth.origin().to_owned(),
        oauth_issuer_url: auth.issuer().to_owned(),
        allowed_origins: vec![auth.origin().to_owned()],
        verifier,
        streams: streams.clone(),
        max_connections: 64,
        drain_window: Duration::ZERO,
        shutdown: shutdown.clone(),
    });
    (mcp_app, sse_app, streams, shutdown)
}

async fn call_tool(
    app: &Router,
    access: &str,
    id_token: &str,
    name: &str,
    arguments: Value,
) -> Response {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": name, "arguments": arguments }
    });
    app.clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {access}"))
                .header("x-id-token", id_token)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn mcp_enforces_subject_and_client_ownership_on_generation_and_outlets() {
    let (mcp_app, sse_app, _, _) = setup();
    let owner_access = test_token("one", "tessera-web", SCOPES);
    let owner_id = test_id_token("one", "tessera-web", Some("Owner"), None);

    // Owner submits generation "sample" via send_prompt.
    let resp = call_tool(
        &mcp_app,
        &owner_access,
        &owner_id,
        "send_prompt",
        json!({
            "prompt": "hello",
            "generationId": "sample",
            "waitForReply": false
        }),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 16_384).await.unwrap();
    let rpc: Value = serde_json::from_slice(&bytes).unwrap();
    let payload: Value =
        serde_json::from_str(rpc["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["generationId"], "sample");
    assert_eq!(payload["eventsUrl"], "/v1/events");
    let outlet_id = payload["outletId"].as_str().unwrap().to_owned();
    let outlet_events = format!("/v1/outlets/{outlet_id}/events");

    // Different subject OR different client cannot hijack generationId or read owner's outlet.
    for (sub, client) in [("two", "tessera-web"), ("one", "tessera-cli")] {
        let other_access = test_token(sub, client, SCOPES);
        let other_id = test_id_token(sub, client, Some("Other"), None);
        let hijack = call_tool(
            &mcp_app,
            &other_access,
            &other_id,
            "send_prompt",
            json!({
                "prompt": "hijack",
                "generationId": "sample",
                "waitForReply": false
            }),
        )
        .await;
        assert_eq!(hijack.status(), StatusCode::FORBIDDEN, "{sub}/{client}");

        let steer = call_tool(
            &mcp_app,
            &other_access,
            &other_id,
            "steer_generation",
            json!({ "generationId": "sample", "text": "no" }),
        )
        .await;
        assert_eq!(steer.status(), StatusCode::FORBIDDEN, "{sub}/{client}");

        let outlet_resp = sse_app
            .clone()
            .oneshot(
                Request::get(&outlet_events)
                    .header(header::AUTHORIZATION, format!("Bearer {other_access}"))
                    .header("x-id-token", &other_id)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            outlet_resp.status(),
            StatusCode::FORBIDDEN,
            "{sub}/{client}"
        );
    }

    // Limited scope cannot read outlets or send prompts.
    let limited_access = test_token("one", "tessera-web", "openid tasks:read");
    assert_eq!(
        sse_app
            .clone()
            .oneshot(
                Request::get("/v1/events")
                    .header(header::AUTHORIZATION, format!("Bearer {limited_access}"))
                    .header("x-id-token", &owner_id)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call_tool(
            &mcp_app,
            &limited_access,
            &owner_id,
            "send_prompt",
            json!({ "prompt": "hello", "waitForReply": false }),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn canonical_events_replays_only_new_events_and_shutdown_closes_stream() {
    let (_mcp_app, sse_app, streams, shutdown) = setup();
    let access = test_token("one", "tessera-web", SCOPES);
    let id_token = test_id_token("one", "tessera-web", Some("One"), None);
    let outlet_id = streams
        .ensure_for_user("one", "one", "tessera-web")
        .await
        .unwrap();

    let open = |cursor: &str| {
        let req = Request::get("/v1/events")
            .header(header::AUTHORIZATION, format!("Bearer {access}"))
            .header("x-id-token", &id_token)
            .header("last-event-id", cursor)
            .body(Body::empty())
            .unwrap();
        sse_app.clone().oneshot(req)
    };
    assert_eq!(open("bad").await.unwrap().status(), StatusCode::BAD_REQUEST);

    let first_resp = open("0-0").await.unwrap();
    assert_eq!(first_resp.status(), StatusCode::OK);
    assert_eq!(
        first_resp.headers()["x-outlet-id"].to_str().unwrap(),
        outlet_id
    );
    let mut first = first_resp.into_body().into_data_stream();

    let reply = streams
        .publish(
            &outlet_id,
            "one",
            "sample",
            "reply",
            &json!({"generationId": "sample", "outcome": "delivered", "replyText": "working"}),
        )
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(2), first.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        std::str::from_utf8(&frame)
            .unwrap()
            .contains(&format!("id: {reply}"))
    );
    drop(first);

    let id = streams
        .publish(
            &outlet_id,
            "one",
            "sample-2",
            "reply",
            &json!({"generationId": "sample-2", "replyText": "ready"}),
        )
        .await
        .unwrap();
    let mut resumed = open(&reply).await.unwrap().into_body().into_data_stream();
    let frame = tokio::time::timeout(Duration::from_secs(2), resumed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(&frame).unwrap();
    assert!(
        text.contains(&format!("id: {id}"))
            && text.contains("event: reply")
            && text.contains("ready")
    );

    shutdown.cancel();
    let drain_frame = tokio::time::timeout(Duration::from_secs(1), resumed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let drain_text = std::str::from_utf8(&drain_frame).unwrap();
    assert!(
        drain_text.contains("retry:"),
        "expected graceful drain retry frame, got: {drain_text}"
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(1), resumed.next())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn no_shared_key_or_query_token_can_open_an_outlet() {
    let (_mcp_app, sse_app, _, _) = setup();
    let req = Request::get("/v1/events?access_token=bad")
        .header("x-api-key", "retired")
        .body(Body::empty())
        .unwrap();
    let response = sse_app.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(response.headers()["connection"], "close");
}
