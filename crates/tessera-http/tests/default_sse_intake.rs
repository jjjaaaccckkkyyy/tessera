use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use futures::StreamExt;
use serde_json::{Value, json};
use tessera_auth::{test_auth, test_token};
use tessera_http::config::{InferenceAdmission, IntakeConfig};
use tessera_http::intake::{Access, Door, Inlet, InletOutcome, Push};
use tessera_transport::Streams;
use tower::ServiceExt;

const SCOPES: &str =
    "agents:write outlets:write outlets:read envelopes:write tasks:read steering:write";

struct RecordingInlet {
    seen: Mutex<HashSet<String>>,
    pushed: Mutex<Vec<Value>>,
}

impl RecordingInlet {
    fn new() -> Self {
        Self {
            seen: Mutex::new(HashSet::new()),
            pushed: Mutex::new(Vec::new()),
        }
    }
}

impl Inlet for RecordingInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, push: Push) -> InletOutcome {
        let wire: Value = serde_json::from_str(&push.envelope_json).unwrap();
        assert!(
            wire["outletId"].as_str().is_some_and(|s| !s.is_empty()),
            "every queued envelope must carry a resolved outletId"
        );
        let mut seen = self.seen.lock().unwrap();
        if !seen.insert(push.message_id) {
            return InletOutcome::Duplicate;
        }
        self.pushed.lock().unwrap().push(wire);
        InletOutcome::Accepted {
            promote_failed: false,
        }
    }
}

fn setup() -> (Door<RecordingInlet>, Streams) {
    let streams = Streams::memory();
    let door = Door::new(
        IntakeConfig {
            port: 0,
            body_warn_bytes: 1_048_576,
            seen_ttl_seconds: 3600,
            max_backlog: 100,
        },
        InferenceAdmission::default(),
        RecordingInlet::new(),
        Access::memory(test_auth(), streams.clone()),
    );
    (door, streams)
}

async fn send(
    app: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    accept: Option<&str>,
    body: Option<Value>,
) -> Response {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    if let Some(accept) = accept {
        builder = builder.header("accept", accept);
    }
    let req_body = match body {
        Some(v) => Body::from(v.to_string()),
        None => Body::empty(),
    };
    app.clone()
        .oneshot(builder.body(req_body).unwrap())
        .await
        .unwrap()
}

async fn body_json(resp: Response) -> Value {
    let bytes = to_bytes(resp.into_body(), 16_384).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn prompt_defaults_to_idempotent_sse_outlet_and_streams_live_deltas_plus_reply() {
    let (door, streams) = setup();
    let app = door.router();
    let owner = test_token("user-a", "tessera-web", SCOPES);
    let other = test_token("user-b", "tessera-web", SCOPES);

    // Health and readiness probes respond 200 without auth.
    assert_eq!(
        send(&app, "GET", "/healthz", None, None, None)
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        send(&app, "GET", "/readyz", None, None, None)
            .await
            .status(),
        StatusCode::OK
    );

    // 401 advertises RFC 9728 protected resource metadata.
    let unauth = send(
        &app,
        "POST",
        "/v1/prompts",
        None,
        None,
        Some(json!({"prompt":"hi"})),
    )
    .await;
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    let www = unauth.headers()[header::WWW_AUTHENTICATE].to_str().unwrap();
    assert!(
        www.contains(
            "resource_metadata=\"https://tessera.test/.well-known/oauth-protected-resource\""
        ),
        "unexpected WWW-Authenticate: {www}"
    );

    // Create agent and submit a prompt with NO explicit outletId -> defaults to SSE on same server.
    let agent_resp = send(
        &app,
        "POST",
        "/v1/agents",
        Some(&owner),
        None,
        Some(json!({})),
    )
    .await;
    assert_eq!(agent_resp.status(), StatusCode::CREATED);
    let agent_id = body_json(agent_resp).await["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let prompt_req = json!({
        "agentId": agent_id,
        "messageId": "msg-retry-1",
        "prompt": "Summarize status"
    });
    let first = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&owner),
        None,
        Some(prompt_req.clone()),
    )
    .await;
    assert_eq!(first.status(), StatusCode::ACCEPTED);
    let first_body = body_json(first).await;
    assert_eq!(first_body["duplicate"], false);
    assert_eq!(first_body["outlet"]["kind"], "sse");
    let outlet_id = first_body["outletId"].as_str().unwrap().to_owned();
    let events_url = first_body["outlet"]["events"].as_str().unwrap().to_owned();
    assert_eq!(events_url, format!("/v1/outlets/{outlet_id}/events"));

    // Duplicate retry returns the exact same outletId and events URL.
    let retry = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&owner),
        None,
        Some(prompt_req),
    )
    .await;
    assert_eq!(retry.status(), StatusCode::ACCEPTED);
    let retry_body = body_json(retry).await;
    assert_eq!(retry_body["duplicate"], true);
    assert_eq!(retry_body["outletId"], outlet_id);
    assert_eq!(retry_body["outlet"]["events"], events_url);

    // Cross-owner BOLA on that SSE stream fails closed with 403.
    assert_eq!(
        send(&app, "GET", &events_url, Some(&other), None, None)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    // Open SSE stream, receive live ephemeral delta + durable terminal reply without polling delay.
    let sse = send(&app, "GET", &events_url, Some(&owner), None, None).await;
    assert_eq!(sse.status(), StatusCode::OK);
    let mut stream = sse.into_body().into_data_stream();

    streams
        .publish_delta(&outlet_id, &agent_id, "msg-retry-1", "delta", "Hello ")
        .await
        .unwrap();
    let delta_chunk = tokio::time::timeout(Duration::from_secs(1), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let delta_text = std::str::from_utf8(&delta_chunk).unwrap();
    assert!(delta_text.contains("event: delta"), "got: {delta_text}");
    assert!(delta_text.contains("Hello "), "got: {delta_text}");
    assert!(
        !delta_text.contains("\nid:"),
        "ephemeral deltas must not advance Last-Event-ID"
    );

    let reply_id = streams
        .publish(
            &outlet_id,
            &agent_id,
            "msg-retry-1",
            "reply",
            &json!({"outcome": "delivered", "replyText": "Hello world"}),
        )
        .await
        .unwrap();
    let reply_chunk = tokio::time::timeout(Duration::from_secs(1), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let reply_text = std::str::from_utf8(&reply_chunk).unwrap();
    assert!(
        reply_text.contains(&format!("id: {reply_id}")),
        "got: {reply_text}"
    );
    assert!(reply_text.contains("event: reply"), "got: {reply_text}");
    assert!(reply_text.contains("Hello world"), "got: {reply_text}");
}

#[tokio::test]
async fn prompt_with_accept_sse_streams_directly_and_exposes_outlet_headers() {
    let (door, streams) = setup();
    let app = door.router();
    let owner = test_token("user-a", "tessera-web", SCOPES);

    let resp = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&owner),
        Some("text/event-stream"),
        Some(json!({"prompt": "Stream right back", "messageId": "inline-sse-1"})),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let outlet_id = resp.headers()["x-outlet-id"].to_str().unwrap().to_owned();
    let agent_id = resp.headers()["x-agent-id"].to_str().unwrap().to_owned();
    assert_eq!(
        resp.headers()[header::LOCATION].to_str().unwrap(),
        format!("/v1/outlets/{outlet_id}/events")
    );

    let mut stream = resp.into_body().into_data_stream();
    streams
        .publish(
            &outlet_id,
            &agent_id,
            "inline-sse-1",
            "reply",
            &json!({"outcome": "delivered", "replyText": "streamed directly"}),
        )
        .await
        .unwrap();
    let chunk = tokio::time::timeout(Duration::from_secs(1), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(&chunk).unwrap();
    assert!(text.contains("event: reply") && text.contains("streamed directly"));
}
