use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use axum::response::Response;
use clap::Parser;
use futures::StreamExt;
use serde_json::{Value, json};
use tessera::cli::{Cli, Command};
use tessera::config::RunConfig;
use tessera::intake::{Access, Door, Inlet, InletOutcome, Push};
use tessera_auth::{test_auth, test_token};
use tessera_transport::Streams;
use tower::ServiceExt;

const SCOPES: &str =
    "agents:write outlets:write outlets:read envelopes:write tasks:read steering:write";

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

fn setup() -> (Door<Queue>, Streams) {
    let cli = Cli::parse_from([
        "tessera",
        "run",
        "--auth-config-file",
        "unused.json",
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/envelopes",
        "--openrouter-api-key",
        "test",
    ]);
    let Command::Run(args) = cli.command;
    let config = RunConfig::from_args(&args).unwrap();
    let streams = Streams::memory();
    (
        Door::new(
            config.intake,
            config.inference,
            Queue,
            Access::memory(test_auth(), streams.clone()),
        ),
        streams,
    )
}

async fn request(app: &Router, method: &str, uri: &str, token: &str, body: Value) -> Response {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .body(Body::from(body.to_string()))
        .unwrap();
    app.clone().oneshot(request).await.unwrap()
}

async fn create(app: &Router, uri: &str, token: &str, body: Value) -> Value {
    let response = request(app, "POST", uri, token, body).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap()
}

async fn register(app: &Router, token: &str) -> (String, String, String) {
    let agent = create(app, "/v1/agents", token, json!({})).await;
    let outlet = create(app, "/v1/outlets", token, agent.clone()).await;
    (
        agent["agentId"].as_str().unwrap().into(),
        outlet["outletId"].as_str().unwrap().into(),
        outlet["events"].as_str().unwrap().into(),
    )
}

fn envelope(agent: &str, outlet: &str) -> Value {
    json!({"v":1,"agentId":agent,"outlet":{"service":"sse","target":{"outletId":outlet}},"interfaceId":"web","messageId":"sample",
        "messageText":"hello","queuedAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "triage":{"confidence":1,"gate":0.5,"questions":[]}})
}

#[tokio::test]
async fn routes_check_both_subject_and_client_and_bind_message_ids_before_push() {
    let (door, _) = setup();
    let app = door.router();
    let owner = test_token("one", "tessera-web", SCOPES);
    let (agent, outlet, path) = register(&app, &owner).await;
    let wire = envelope(&agent, &outlet);
    let tasks = format!("/v1/tasks/{agent}");
    let steering = "/v1/envelopes/sample/steering";
    assert_eq!(
        request(&app, "POST", "/v1/envelopes", &owner, wire.clone())
            .await
            .status(),
        202
    );
    assert_eq!(
        request(&app, "GET", &tasks, &owner, Value::Null)
            .await
            .status(),
        200
    );
    for other in [
        test_token("two", "tessera-web", SCOPES),
        test_token("one", "tessera-cli", SCOPES),
    ] {
        let (other_agent, other_outlet, _) = register(&app, &other).await;
        for (method, uri, body) in [
            ("POST", "/v1/outlets", json!({"agentId":agent})),
            ("GET", &path, Value::Null),
            ("GET", &tasks, Value::Null),
            ("POST", steering, json!({})),
            ("POST", "/v1/envelopes", wire.clone()),
            ("POST", "/v1/envelopes", envelope(&other_agent, &outlet)),
            (
                "POST",
                "/v1/envelopes",
                envelope(&other_agent, &other_outlet),
            ),
        ] {
            assert_eq!(
                request(&app, method, uri, &other, body).await.status(),
                403,
                "{method} {uri}"
            );
        }
    }
    let limited = test_token("one", "tessera-web", "tasks:read");
    assert_eq!(
        request(&app, "GET", &path, &limited, Value::Null)
            .await
            .status(),
        403
    );
    assert_eq!(
        request(&app, "POST", "/v1/envelopes", &limited, wire.clone())
            .await
            .status(),
        403
    );
    // Omitting `outlet` now defaults to an idempotently provisioned SSE outlet
    // on the same HTTP server.
    let mut no_outlet = wire.clone();
    no_outlet["messageId"] = json!("default-sse-msg");
    no_outlet.as_object_mut().unwrap().remove("outlet");
    let default_resp = request(&app, "POST", "/v1/envelopes", &owner, no_outlet.clone()).await;
    assert_eq!(default_resp.status(), 202);
    let default_body: Value =
        serde_json::from_slice(&to_bytes(default_resp.into_body(), 4096).await.unwrap()).unwrap();
    assert!(default_body.get("outletId").is_none());
    assert_eq!(default_body["outlet"]["service"], "sse");
    let provisioned_outlet = default_body["outlet"]["target"]["outletId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        default_body["outlet"]["events"],
        format!("/v1/outlets/{provisioned_outlet}/events")
    );
    let retry_resp = request(&app, "POST", "/v1/envelopes", &owner, no_outlet).await;
    assert_eq!(retry_resp.status(), 202);
    let retry_body: Value =
        serde_json::from_slice(&to_bytes(retry_resp.into_body(), 4096).await.unwrap()).unwrap();
    assert!(retry_body.get("outletId").is_none());
    assert_eq!(
        retry_body["outlet"]["target"]["outletId"],
        provisioned_outlet
    );
    let mut callback = wire.clone();
    callback["replyTo"] = json!({"url":"https://example.test/cb","secret":"x".repeat(16)});
    assert_eq!(
        request(&app, "POST", "/v1/envelopes", &owner, callback)
            .await
            .status(),
        400
    );
    let mut legacy_outlet_id = wire.clone();
    legacy_outlet_id["outletId"] = json!(outlet);
    assert_eq!(
        request(&app, "POST", "/v1/envelopes", &owner, legacy_outlet_id)
            .await
            .status(),
        400
    );
    let mut legacy_pref = wire;
    legacy_pref["PreferredOutlet"] = json!({"kind":"sse"});
    assert_eq!(
        request(&app, "POST", "/v1/envelopes", &owner, legacy_pref)
            .await
            .status(),
        400
    );
}

#[tokio::test]
async fn disconnect_replays_only_new_events_and_draining_closes_the_stream() {
    let (door, streams) = setup();
    let app = door.router();
    let token = test_token("one", "tessera-web", SCOPES);
    let (agent, outlet, path) = register(&app, &token).await;
    let open = |cursor: &str| {
        let req = Request::get(&path)
            .header("authorization", format!("Bearer {token}"))
            .header("last-event-id", cursor)
            .body(Body::empty())
            .unwrap();
        app.clone().oneshot(req)
    };
    assert_eq!(open("bad").await.unwrap().status(), 400);
    let mut first = open("0-0").await.unwrap().into_body().into_data_stream();
    let plan = streams
        .publish(
            &outlet,
            &agent,
            "sample",
            "plan",
            &json!({"text":"working"}),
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
            .contains(&format!("id: {plan}"))
    );
    drop(first);
    let id = streams
        .publish(
            &outlet,
            &agent,
            "sample",
            "reply",
            &json!({"replyText":"ready"}),
        )
        .await
        .unwrap();
    let mut resumed = open(&plan).await.unwrap().into_body().into_data_stream();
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
    door.start_draining();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), resumed.next())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(open(&id).await.unwrap().status(), 503);
}

#[tokio::test]
async fn no_shared_key_or_query_token_can_open_an_outlet() {
    let (door, _) = setup();
    let app = door.router();
    let req = Request::post("/v1/outlets")
        .header("x-api-key", "retired")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), 401);
    assert_eq!(response.headers()["connection"], "close");
    assert_eq!(
        request(
            &app,
            "GET",
            "/v1/outlets/abc/events?access_token=bad",
            "bad",
            Value::Null
        )
        .await
        .status(),
        404
    );
}
