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
        assert_eq!(wire["outlet"]["service"], "sse");
        assert!(
            wire["outlet"]["target"]["outletId"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
            "every queued sse envelope must carry a resolved outlet.target.outletId: {wire}"
        );
        assert!(
            wire.get("outletId").is_none(),
            "legacy top-level outletId must not appear on normalized envelopes: {wire}"
        );
        assert!(
            wire["sessionId"].as_str().is_some_and(|s| !s.is_empty()),
            "every queued envelope must carry a stamped sessionId: {wire}"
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
    assert_eq!(first_body["messageId"], "msg-retry-1");
    assert_eq!(first_body["agentId"], agent_id);
    assert!(
        first_body.get("outletId").is_none(),
        "202 response must drop top-level outletId: {first_body}"
    );
    assert_eq!(first_body["outlet"]["service"], "sse");
    let outlet_id = first_body["outlet"]["target"]["outletId"]
        .as_str()
        .unwrap()
        .to_owned();
    let events_url = first_body["outlet"]["events"].as_str().unwrap().to_owned();
    assert_eq!(events_url, format!("/v1/outlets/{outlet_id}/events"));

    // Duplicate retry returns the exact same outlet descriptor and events URL.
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
    assert!(retry_body.get("outletId").is_none());
    assert_eq!(retry_body["outlet"]["service"], "sse");
    assert_eq!(retry_body["outlet"]["target"]["outletId"], outlet_id);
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

#[tokio::test]
async fn custom_catalog_service_admission_406_ownership_and_session_id() {
    use tessera_core::outlet::OutletCatalog;

    let catalog = OutletCatalog::from_json(Some(
        r#"[{"service":"push","requiredTargetKeys":["channel"],"optionalTargetKeys":["thread"]}]"#,
    ))
    .unwrap();
    let streams = Streams::memory();

    #[derive(Default)]
    struct AnyInlet {
        seen: Mutex<HashSet<String>>,
        pushed: Mutex<Vec<Value>>,
    }
    impl Inlet for AnyInlet {
        fn claim_check_enabled(&self) -> bool {
            false
        }
        async fn push(&self, push: Push) -> InletOutcome {
            let wire: Value = serde_json::from_str(&push.envelope_json).unwrap();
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

    let door = Door::new(
        IntakeConfig {
            port: 0,
            body_warn_bytes: 1_048_576,
            seen_ttl_seconds: 3600,
            max_backlog: 100,
        },
        InferenceAdmission::default(),
        AnyInlet::default(),
        Access::memory(test_auth(), streams.clone()),
    )
    .with_outlet_catalog(catalog);
    let app = door.router();
    let owner = test_token("user-a", "tessera-web", SCOPES);
    let other = test_token("user-b", "tessera-web", SCOPES);

    let agent_resp = send(
        &app,
        "POST",
        "/v1/agents",
        Some(&owner),
        None,
        Some(json!({})),
    )
    .await;
    let agent_id = body_json(agent_resp).await["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Unknown service -> 400 before touching ownership or inlet.
    let unknown = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&owner),
        None,
        Some(json!({
            "agentId": agent_id,
            "prompt": "hi",
            "outlet": { "service": "webhook", "target": {} }
        })),
    )
    .await;
    assert_eq!(unknown.status(), StatusCode::BAD_REQUEST);
    let unknown_body = body_json(unknown).await;
    assert!(
        unknown_body["detail"]
            .as_str()
            .unwrap()
            .starts_with("outlet.service:"),
        "{unknown_body}"
    );

    // Known non-sse service with missing required target key -> 400.
    let missing_target = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&owner),
        None,
        Some(json!({
            "agentId": agent_id,
            "prompt": "hi",
            "outlet": { "service": "push", "target": {} }
        })),
    )
    .await;
    assert_eq!(missing_target.status(), StatusCode::BAD_REQUEST);
    let missing_body = body_json(missing_target).await;
    assert!(
        missing_body["detail"]
            .as_str()
            .unwrap()
            .starts_with("outlet.target.channel:"),
        "{missing_body}"
    );

    // Unknown key under `outlet` rejected on POST /v1/prompts.
    let bad_outlet_key = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&owner),
        None,
        Some(json!({
            "agentId": agent_id,
            "prompt": "hi",
            "outlet": { "service": "sse", "kind": "sse" }
        })),
    )
    .await;
    assert_eq!(bad_outlet_key.status(), StatusCode::BAD_REQUEST);

    // Removed legacy keys rejected on POST /v1/prompts with 400.
    for (k, v) in [
        ("outletId", json!("out-1")),
        ("PreferredOutlet", json!({"kind": "sse"})),
        (
            "replyTo",
            json!({"url": "https://example.test", "secret": "x".repeat(16)}),
        ),
    ] {
        let mut req = json!({"agentId": agent_id, "prompt": "hi"});
        req[k] = v;
        let resp = send(&app, "POST", "/v1/prompts", Some(&owner), None, Some(req)).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "key {k}");
    }

    // Accept: text/event-stream + non-sse service -> 406 Not Acceptable BEFORE ownership/inlet.
    let not_acceptable = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&other),
        Some("text/event-stream"),
        Some(json!({
            "agentId": agent_id,
            "prompt": "hi",
            "outlet": { "service": "push", "target": { "channel": "alerts" } }
        })),
    )
    .await;
    assert_eq!(not_acceptable.status(), StatusCode::NOT_ACCEPTABLE);

    // Valid non-sse service enforces owns_agent -> 403 for non-owner.
    let forbidden_agent = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&other),
        None,
        Some(json!({
            "agentId": agent_id,
            "messageId": "push-msg-1",
            "prompt": "hi",
            "outlet": { "service": "push", "target": { "channel": "alerts" } }
        })),
    )
    .await;
    assert_eq!(forbidden_agent.status(), StatusCode::FORBIDDEN);

    // Valid non-sse service succeeds with 202 JSON (no top-level outletId, no events URL).
    let accepted = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&owner),
        None,
        Some(json!({
            "agentId": agent_id,
            "messageId": "push-msg-1",
            "sessionId": "session-alpha",
            "prompt": "hi",
            "outlet": { "service": "push", "target": { "channel": "alerts" } }
        })),
    )
    .await;
    assert_eq!(accepted.status(), StatusCode::ACCEPTED);
    let accepted_body = body_json(accepted).await;
    assert_eq!(
        accepted_body,
        json!({
            "duplicate": false,
            "messageId": "push-msg-1",
            "agentId": agent_id,
            "outlet": {
                "service": "push",
                "target": { "channel": "alerts" }
            }
        })
    );

    // Non-owner reusing push-msg-1 on their own agent fails bind_message -> 403.
    let other_agent_resp = send(
        &app,
        "POST",
        "/v1/agents",
        Some(&other),
        None,
        Some(json!({})),
    )
    .await;
    let other_agent_id = body_json(other_agent_resp).await["agentId"]
        .as_str()
        .unwrap()
        .to_owned();
    let hijack_msg = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&other),
        None,
        Some(json!({
            "agentId": other_agent_id,
            "messageId": "push-msg-1",
            "prompt": "hijack",
            "outlet": { "service": "push", "target": { "channel": "alerts" } }
        })),
    )
    .await;
    assert_eq!(hijack_msg.status(), StatusCode::FORBIDDEN);

    // Explicit SSE target on POST /v1/prompts works when owned.
    let outlet_resp = send(
        &app,
        "POST",
        "/v1/outlets",
        Some(&owner),
        None,
        Some(json!({"agentId": agent_id})),
    )
    .await;
    assert_eq!(outlet_resp.status(), StatusCode::CREATED);
    let explicit_outlet_id = body_json(outlet_resp).await["outletId"]
        .as_str()
        .unwrap()
        .to_owned();
    let explicit_sse = send(
        &app,
        "POST",
        "/v1/prompts",
        Some(&owner),
        None,
        Some(json!({
            "agentId": agent_id,
            "messageId": "explicit-sse-prompt",
            "sessionId": "session-beta",
            "prompt": "hi",
            "outlet": { "service": "sse", "target": { "outletId": explicit_outlet_id } }
        })),
    )
    .await;
    assert_eq!(explicit_sse.status(), StatusCode::ACCEPTED);
    let explicit_body = body_json(explicit_sse).await;
    assert_eq!(explicit_body["outlet"]["service"], "sse");
    assert_eq!(
        explicit_body["outlet"]["target"]["outletId"],
        explicit_outlet_id
    );
    assert_eq!(
        explicit_body["outlet"]["events"],
        format!("/v1/outlets/{explicit_outlet_id}/events")
    );

    // Blank / overlong sessionId rejected with 400.
    for bad_sid in ["   ".to_owned(), "x".repeat(257)] {
        let resp = send(
            &app,
            "POST",
            "/v1/prompts",
            Some(&owner),
            None,
            Some(json!({
                "agentId": agent_id,
                "sessionId": bad_sid,
                "prompt": "hi"
            })),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }
}

#[test]
fn http_config_parses_outlet_catalog_json_and_fails_on_invalid_or_url_keys() {
    use clap::Parser;
    use tessera_http::config::{HttpArgs, HttpConfig};

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        args: HttpArgs,
    }

    let ok_cli = TestCli::parse_from([
        "tessera-http",
        "--auth-config-file",
        "auth.json",
        "--envelope-queue-url",
        "https://sqs.example/queue",
        "--outlet-catalog-json",
        r#"[{"service":"push","requiredTargetKeys":["channel"]}]"#,
    ]);
    let cfg = HttpConfig::from_args(&ok_cli.args).unwrap();
    assert!(cfg.outlet_catalog.contains("sse"));
    assert!(cfg.outlet_catalog.contains("push"));

    let bad_cli = TestCli::parse_from([
        "tessera-http",
        "--auth-config-file",
        "auth.json",
        "--envelope-queue-url",
        "https://sqs.example/queue",
        "--outlet-catalog-json",
        r#"[{"service":"push","requiredTargetKeys":["url"]}]"#,
    ]);
    assert!(HttpConfig::from_args(&bad_cli.args).is_err());

    let empty_cli = TestCli::parse_from([
        "tessera-http",
        "--auth-config-file",
        "auth.json",
        "--envelope-queue-url",
        "https://sqs.example/queue",
        "--outlet-catalog-json",
        "   ",
    ]);
    assert!(HttpConfig::from_args(&empty_cli.args).is_err());
}
