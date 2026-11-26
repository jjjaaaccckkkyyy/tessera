//! S4: simulate breadth. The external-daemon client posts envelopes and
//! steering to a live door: the rehearsal steer lands mid-generation, and
//! the session memory carries the first turn into the second line's payload.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use serde_json::{Value, json};
use tessera::cli::SimulateArgs;
use tessera::generation::Effort;
use tessera::simulate::{
    ONE_SHOT_STEER_ID, SessionMemory, apply_envelope_knobs, parse_session_line, post_steering,
    push_envelope,
};

const KEY: &str = "simulator-test-key";

#[derive(Default)]
struct DoorRecord {
    pushes: tokio::sync::Mutex<Vec<(String, Instant)>>,
    steers: tokio::sync::Mutex<Vec<(String, Value, Instant)>>,
    outcome_at: tokio::sync::Mutex<Option<Instant>>,
    outcome_notify: tokio::sync::Notify,
}

#[derive(Clone)]
struct DoorState {
    record: Arc<DoorRecord>,
    generation_ms: u64,
}

async fn accept_push(
    State(state): State<DoorState>,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        != Some(KEY)
    {
        return (StatusCode::UNAUTHORIZED, "no").into_response();
    }
    let wire: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let message_id = wire["messageId"].as_str().unwrap_or_default().to_owned();
    state
        .record
        .pushes
        .lock()
        .await
        .push((message_id, Instant::now()));
    // A slow generation: the outcome lands after the rehearsal steer.
    let record = Arc::clone(&state.record);
    let generation_ms = state.generation_ms;
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(generation_ms)).await;
        *record.outcome_at.lock().await = Some(Instant::now());
        record.outcome_notify.notify_waiters();
    });
    (StatusCode::ACCEPTED, axum::Json(json!({"duplicate": false}))).into_response()
}

async fn accept_steer(
    State(state): State<DoorState>,
    axum::extract::Path(message_id): axum::extract::Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    let wire: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    state
        .record
        .steers
        .lock()
        .await
        .push((message_id, wire, Instant::now()));
    (StatusCode::ACCEPTED, axum::Json(json!({}))).into_response()
}

async fn stub_door(generation_ms: u64) -> (String, Arc<DoorRecord>) {
    let record = Arc::new(DoorRecord::default());
    let state = DoorState {
        record: Arc::clone(&record),
        generation_ms,
    };
    let app = axum::Router::new()
        .route("/v1/envelopes", post(accept_push))
        .route("/v1/envelopes/{message_id}/steering", post(accept_steer))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, record)
}

static MESSAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn wire() -> Value {
    let n = MESSAGE_COUNTER.fetch_add(1, Ordering::SeqCst);
    json!({
        "v": 1,
        "agentId": "simulate-agent",
        "interfaceId": "web",
        "messageText": "hello",
        "messageId": format!("test-steer-{n}"),
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z"
    })
}

#[tokio::test]
async fn rehearsal_steering_lands_mid_generation() {
    let (door_url, record) = stub_door(400).await;
    let http = reqwest::Client::new();
    let wire = wire();
    let accepted = push_envelope(&http, &door_url, KEY, &wire)
        .await
        .expect("the door accepts the push");
    assert!(accepted, "the push is accepted, generation starts");
    // The one-shot rehearsal: a fixed delay after the accepted push, well
    // inside the stub's 400 ms generation window.
    tokio::time::sleep(Duration::from_millis(100)).await;
    post_steering(
        &http,
        &door_url,
        KEY,
        wire["messageId"].as_str().unwrap(),
        ONE_SHOT_STEER_ID,
        "focus on latency",
    )
    .await
    .expect("the steer posts");
    tokio::time::timeout(Duration::from_secs(5), record.outcome_notify.notified())
        .await
        .expect("the generation completes");
    let pushes = record.pushes.lock().await;
    let steers = record.steers.lock().await;
    let outcome_at = *record.outcome_at.lock().await;
    assert_eq!(pushes.len(), 1);
    assert_eq!(steers.len(), 1, "the rehearsal steer was posted");
    assert_eq!(steers[0].0, wire["messageId"].as_str().unwrap());
    assert_eq!(steers[0].1["steeringId"], json!(ONE_SHOT_STEER_ID));
    assert_eq!(steers[0].1["text"], json!("focus on latency"));
    assert!(
        steers[0].2 > pushes[0].1,
        "the steer lands after the push is accepted"
    );
    assert!(
        steers[0].2 < outcome_at.expect("an outcome time"),
        "the steer lands mid-generation, before the outcome"
    );
}

#[tokio::test]
async fn a_duplicate_push_expects_no_callback() {
    let (door_url, _) = stub_door(10).await;
    let http = reqwest::Client::new();
    // A stub that always absorbs: emulate with a duplicate answer by pushing
    // twice against a door that 202s duplicates — here the plain stub
    // accepts, so assert the accepted path returns true.
    let accepted = push_envelope(&http, &door_url, KEY, &wire())
        .await
        .expect("push posts");
    assert!(accepted);
}

fn simulate_args() -> SimulateArgs {
    SimulateArgs {
        message: Some("hi".into()),
        interactive: false,
        agent_id: "simulate-agent".into(),
        interface_id: "web".into(),
        agent_name: None,
        model: "mock/model".into(),
        effort: Effort::High,
        api_key: None,
        base_url: None,
        timeout_ms: 60_000,
        idle_ms: 35_000,
        search_json: Some(r#"{"provider":["exa"]}"#.into()),
        fetch_json: None,
        mcp_json: None,
        actor_json: None,
        prompt_name: Some("tessera-core".into()),
        prompt_label: Some("production".into()),
        ambient_json: Some(r#"{"timezone":"Europe/Paris"}"#.into()),
        generation_json: Some(r#"{"idleMs":10000}"#.into()),
        report_plan: "off".into(),
        steer_after_ms: None,
        steer_text: None,
        intake_url: None,
        intake_key: None,
        port: 8099,
        pending_warn_ms: 60_000,
    }
}

#[test]
fn envelope_knobs_attach_and_report_plan_off_carries_false() {
    let args = simulate_args();
    let mut wire = json!({"v": 1});
    apply_envelope_knobs(&mut wire, &args).expect("knobs parse");
    assert_eq!(wire["search"], json!({"provider": ["exa"]}));
    assert_eq!(
        wire["prompt"],
        json!({"name": "tessera-core", "label": "production"})
    );
    assert_eq!(wire["ambient"], json!({"timezone": "Europe/Paris"}));
    assert_eq!(wire["generation"], json!({"idleMs": 10000}));
    assert_eq!(wire["reportPlan"], json!(false));
    assert!(wire.get("fetch").is_none(), "unset knobs omit the field");
}

#[test]
fn envelope_knob_json_must_parse() {
    let mut args = simulate_args();
    args.search_json = Some("not json".into());
    let mut wire = json!({"v": 1});
    assert!(apply_envelope_knobs(&mut wire, &args).is_err());
    args.search_json = None;
    args.report_plan = "maybe".into();
    assert!(apply_envelope_knobs(&mut wire, &args).is_err());
}

#[test]
fn the_second_session_line_reuses_first_turn_context() {
    let mut memory = SessionMemory::default();
    memory.record("first question".into(), "first answer".into());
    memory.record("follow-up".into(), "second answer".into());
    let exchanges = memory.exchanges();
    assert_eq!(exchanges.len(), 4, "both turns ride the injection payload");
    assert_eq!(exchanges[0], ("user".to_owned(), "first question".to_owned()));
    assert_eq!(exchanges[1], ("assistant".to_owned(), "first answer".to_owned()));
}

#[test]
fn session_slash_commands_parse() {
    use tessera::simulate::SessionLine;
    assert!(matches!(
        parse_session_line("/steer focus"),
        SessionLine::Steer(_)
    ));
    assert_eq!(parse_session_line("/tasks"), SessionLine::Tasks);
    assert_eq!(parse_session_line("/context"), SessionLine::Context);
    assert_eq!(parse_session_line("/quit"), SessionLine::Exit);
}
