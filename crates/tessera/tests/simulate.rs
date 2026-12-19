//! S4: simulate breadth. The external-daemon client posts envelopes and
//! steering to a live door: the rehearsal steer lands mid-generation, and
//! the session memory carries the first turn into the second line's payload.

mod support;

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::response::sse::{Event, Sse};
use axum::routing::{get, post};
use clap::Parser as _;
use serde_json::{Value, json};
use tessera::cli::{Cli, Command, SimulateArgs};
use tessera::generation::Effort;
use tessera::simulate::{
    ONE_SHOT_STEER_ID, SessionMemory, apply_envelope_knobs, parse_session_line, post_steering,
    prepare_run, push_envelope,
};

const TOKEN: &str = "simulator-oauth-test-token";
const OUTLET_ID: &str = "outlet-test-1";

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
}

fn authorize(headers: &HeaderMap) -> bool {
    bearer_token(headers) == Some(TOKEN)
}

#[derive(Default)]
struct DoorRecord {
    outlets: tokio::sync::Mutex<Vec<Value>>,
    pushes: tokio::sync::Mutex<Vec<(String, Value, Instant)>>,
    steers: tokio::sync::Mutex<Vec<(String, Value, Instant)>>,
    sse_connects: tokio::sync::Mutex<Vec<(Option<String>, String)>>,
    outcome_at: tokio::sync::Mutex<Option<Instant>>,
    outcome_notify: tokio::sync::Notify,
    sse_events: tokio::sync::Mutex<Vec<(String, String, Value)>>,
    sse_notify: tokio::sync::Notify,
}

#[derive(Clone)]
struct DoorState {
    record: Arc<DoorRecord>,
    generation_ms: u64,
    drop_after_first_plan: bool,
}

async fn accept_outlet(
    State(state): State<DoorState>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if !authorize(&headers) {
        return (StatusCode::UNAUTHORIZED, "no").into_response();
    }
    let wire: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    state.record.outlets.lock().await.push(wire);
    (
        StatusCode::CREATED,
        axum::Json(json!({
            "outletId": OUTLET_ID,
            "events": format!("/v1/outlets/{OUTLET_ID}/events"),
        })),
    )
        .into_response()
}

async fn accept_push(
    State(state): State<DoorState>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if !authorize(&headers) {
        return (StatusCode::UNAUTHORIZED, "no").into_response();
    }
    let wire: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let message_id = wire["messageId"].as_str().unwrap_or_default().to_owned();
    let agent_id = wire["agentId"]
        .as_str()
        .unwrap_or("simulate-agent")
        .to_owned();
    let interface_id = wire["interfaceId"].as_str().unwrap_or("web").to_owned();
    state
        .record
        .pushes
        .lock()
        .await
        .push((message_id.clone(), wire, Instant::now()));
    // A slow generation: emit a working-line plan event first, then settle
    // after the rehearsal steer window.
    let record = Arc::clone(&state.record);
    let generation_ms = state.generation_ms;
    tokio::spawn(async move {
        let plan = json!({
            "v": 1,
            "event": "working-lines",
            "ephemeral": true,
            "agentId": agent_id,
            "interfaceId": interface_id,
            "messageId": message_id,
            "attemptId": "att-1",
            "iteration": 1,
            "nextIteration": 2,
            "emittedAt": "2026-11-20T00:00:00.000Z",
            "text": "working through step one",
            "sources": ["report_plan"],
        });
        record.sse_events.lock().await.push((
            "1700000000000-0".to_owned(),
            "plan".to_owned(),
            plan,
        ));
        record.sse_notify.notify_waiters();

        tokio::time::sleep(Duration::from_millis(generation_ms)).await;
        let reply = json!({
            "v": 1,
            "agentId": agent_id,
            "interfaceId": interface_id,
            "messageId": message_id,
            "outcome": "delivered",
            "replyText": "Hello from SSE",
        });
        record.sse_events.lock().await.push((
            "1700000000001-0".to_owned(),
            "reply".to_owned(),
            reply,
        ));
        *record.outcome_at.lock().await = Some(Instant::now());
        record.outcome_notify.notify_waiters();
        record.sse_notify.notify_waiters();
    });
    (
        StatusCode::ACCEPTED,
        axum::Json(json!({"duplicate": false})),
    )
        .into_response()
}

async fn accept_steer(
    State(state): State<DoorState>,
    headers: HeaderMap,
    axum::extract::Path(message_id): axum::extract::Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    if !authorize(&headers) {
        return (StatusCode::UNAUTHORIZED, "no").into_response();
    }
    let wire: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    state
        .record
        .steers
        .lock()
        .await
        .push((message_id, wire, Instant::now()));
    (StatusCode::ACCEPTED, axum::Json(json!({}))).into_response()
}

async fn stream_outlet_events(
    State(state): State<DoorState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    axum::extract::Path(outlet_id): axum::extract::Path<String>,
) -> impl IntoResponse {
    if !authorize(&headers) {
        return (StatusCode::UNAUTHORIZED, "no").into_response();
    }
    if outlet_id != OUTLET_ID {
        return (StatusCode::NOT_FOUND, "unknown outlet").into_response();
    }
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    state
        .record
        .sse_connects
        .lock()
        .await
        .push((last_event_id.clone(), uri.to_string()));

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(16);
    let record = Arc::clone(&state.record);
    let drop_first = state.drop_after_first_plan && last_event_id.is_none();
    tokio::spawn(async move {
        let mut cursor = last_event_id;
        loop {
            let batch: Vec<(String, String, Value)> = {
                let events = record.sse_events.lock().await;
                events
                    .iter()
                    .filter(|(id, _, _)| cursor.as_deref().is_none_or(|c| id.as_str() > c))
                    .cloned()
                    .collect()
            };
            for (id, kind, payload) in batch {
                cursor = Some(id.clone());
                let ev = Event::default()
                    .id(&id)
                    .event(&kind)
                    .data(payload.to_string());
                if tx.send(Ok(ev)).await.is_err() {
                    return;
                }
                if drop_first && kind == "plan" {
                    return;
                }
            }
            record.sse_notify.notified().await;
        }
    });
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Sse::new(stream).into_response()
}

async fn stub_door(generation_ms: u64, drop_after_first_plan: bool) -> (String, Arc<DoorRecord>) {
    let record = Arc::new(DoorRecord::default());
    let state = DoorState {
        record: Arc::clone(&record),
        generation_ms,
        drop_after_first_plan,
    };
    let app = axum::Router::new()
        .route("/v1/outlets", post(accept_outlet))
        .route("/v1/outlets/{outlet_id}/events", get(stream_outlet_events))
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
        "outletId": OUTLET_ID,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z"
    })
}

#[tokio::test]
async fn rehearsal_steering_lands_mid_generation() {
    let (door_url, record) = stub_door(400, false).await;
    let http = reqwest::Client::new();
    let wire = wire();
    let accepted = push_envelope(&http, &door_url, TOKEN, &wire)
        .await
        .expect("the door accepts the push");
    assert!(accepted, "the push is accepted, generation starts");
    // The one-shot rehearsal: a fixed delay after the accepted push, well
    // inside the stub's 400 ms generation window.
    tokio::time::sleep(Duration::from_millis(100)).await;
    post_steering(
        &http,
        &door_url,
        TOKEN,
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
        steers[0].2 > pushes[0].2,
        "the steer lands after the push is accepted"
    );
    assert!(
        steers[0].2 < outcome_at.expect("an outcome time"),
        "the steer lands mid-generation, before the outcome"
    );
}

#[tokio::test]
async fn external_mode_registers_outlet_streams_sse_and_rehearses_steering() {
    let (door_url, record) = stub_door(300, false).await;
    let mut args = simulate_args();
    args.message = Some("hello external".into());
    args.agent_id = "existing-owned-agent".into();
    args.intake_url = Some(door_url);
    args.access_token = Some(TOKEN.into());
    args.steer_after_ms = Some(80);
    args.steer_text = Some("keep it short".into());
    args.search_json = None;
    args.prompt_name = None;
    args.prompt_label = None;
    args.ambient_json = None;
    args.generation_json = None;
    args.pending_warn_ms = 0;

    tessera::simulate::run(args)
        .await
        .expect("external SSE run completes");

    let outlets = record.outlets.lock().await;
    assert_eq!(outlets.len(), 1);
    assert_eq!(outlets[0], json!({"agentId": "existing-owned-agent"}));

    let pushes = record.pushes.lock().await;
    assert_eq!(pushes.len(), 1);
    assert_eq!(pushes[0].1["outletId"], json!(OUTLET_ID));
    assert!(
        pushes[0].1.get("replyTo").is_none(),
        "external envelopes must carry no replyTo: {}",
        pushes[0].1
    );

    let steers = record.steers.lock().await;
    assert_eq!(steers.len(), 1);
    assert_eq!(steers[0].1["text"], json!("keep it short"));
}

#[tokio::test]
async fn external_sse_reconnects_with_last_event_id_and_keeps_secrets_out_of_urls() {
    let (door_url, record) = stub_door(100, true).await;
    let mut args = simulate_args();
    args.message = Some("reconnect please".into());
    args.intake_url = Some(door_url);
    args.access_token = Some(TOKEN.into());
    args.search_json = None;
    args.prompt_name = None;
    args.prompt_label = None;
    args.ambient_json = None;
    args.generation_json = None;
    args.pending_warn_ms = 0;

    tessera::simulate::run(args)
        .await
        .expect("external SSE reconnect delivers");

    let connects = record.sse_connects.lock().await;
    assert!(connects.len() >= 2, "expected SSE reconnect: {connects:?}");
    assert_eq!(connects[0].0, None);
    assert_eq!(connects[1].0.as_deref(), Some("1700000000000-0"));
    for (_, uri) in connects.iter() {
        assert!(!uri.contains('?'), "no query secret in URL: {uri}");
        assert!(!uri.contains(TOKEN), "no token in URL: {uri}");
    }
}

#[tokio::test]
async fn external_mode_rejects_bad_token_without_leaking_secret() {
    let (door_url, _) = stub_door(50, false).await;
    let mut args = simulate_args();
    let bad_token = "secret-bad-token-xyz";
    args.message = Some("hi".into());
    args.intake_url = Some(door_url);
    args.access_token = Some(bad_token.into());
    args.pending_warn_ms = 0;

    let err = tessera::simulate::run(args)
        .await
        .expect_err("unauthorized token fails")
        .to_string();
    assert!(err.contains("401"), "{err}");
    assert!(!err.contains(bad_token), "token leaked in error: {err}");
}

/// A stub door that absorbs every push as a duplicate: 202 with
/// `duplicate: true` and no outcome ever follows.
async fn stub_absorbing_door() -> String {
    let app = axum::Router::new()
        .route(
            "/v1/outlets",
            post(|headers: HeaderMap| async move {
                if !authorize(&headers) {
                    return StatusCode::UNAUTHORIZED.into_response();
                }
                (
                    StatusCode::CREATED,
                    axum::Json(json!({
                        "outletId": OUTLET_ID,
                        "events": format!("/v1/outlets/{OUTLET_ID}/events"),
                    })),
                )
                    .into_response()
            }),
        )
        .route(
            "/v1/outlets/{outlet_id}/events",
            get(|headers: HeaderMap| async move {
                if !authorize(&headers) {
                    return StatusCode::UNAUTHORIZED.into_response();
                }
                let stream = futures::stream::pending::<Result<Event, Infallible>>();
                Sse::new(stream).into_response()
            }),
        )
        .route(
            "/v1/envelopes",
            post(|headers: HeaderMap| async move {
                if !authorize(&headers) {
                    return StatusCode::UNAUTHORIZED.into_response();
                }
                (StatusCode::ACCEPTED, axum::Json(json!({"duplicate": true}))).into_response()
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

#[tokio::test]
async fn a_duplicate_push_exits_zero_with_no_callback() {
    let door_url = stub_absorbing_door().await;
    let http = reqwest::Client::new();
    // The door absorbs: no event follows, and the push reports absorbed.
    let accepted = push_envelope(&http, &door_url, TOKEN, &wire())
        .await
        .expect("push posts");
    assert!(!accepted, "the absorbed push reports no generation");
    // One-shot against the absorbing door exits 0: duplicates are not
    // failures, like the source simulator, and external mode needs no
    // local OPENROUTER_API_KEY.
    let mut args = simulate_args();
    args.message = Some("hi again".into());
    args.intake_url = Some(door_url);
    args.access_token = Some(TOKEN.into());
    tessera::simulate::run(args)
        .await
        .expect("a duplicate push exits 0");
}

#[tokio::test]
async fn a_duplicate_push_expects_no_callback() {
    let (door_url, _) = stub_door(10, false).await;
    let http = reqwest::Client::new();
    let accepted = push_envelope(&http, &door_url, TOKEN, &wire())
        .await
        .expect("push posts");
    assert!(accepted);
}

#[test]
fn access_token_parses_and_retired_flags_refuse_launch() {
    let cli = Cli::try_parse_from([
        "tessera",
        "simulate",
        "--message",
        "hi",
        "--intake-url",
        "http://127.0.0.1:8090",
        "--access-token",
        "tok-123",
    ])
    .expect("canonical flags parse");
    let Command::Simulate(args) = cli.command else {
        panic!("not simulate");
    };
    assert_eq!(args.access_token.as_deref(), Some("tok-123"));
    assert!(prepare_run(&args).is_ok());

    let cli = Cli::try_parse_from([
        "tessera",
        "simulate",
        "--message",
        "hi",
        "--intake-url",
        "http://127.0.0.1:8090",
        "--intake-key",
        "old-key",
    ])
    .expect("hidden retired flag parses into stub");
    let Command::Simulate(args) = cli.command else {
        panic!("not simulate");
    };
    let err = prepare_run(&args).err().unwrap().to_string();
    assert!(err.contains("--intake-key"), "{err}");
    assert!(!err.contains("old-key"), "{err}");

    let cli = Cli::try_parse_from(["tessera", "simulate", "--message", "hi", "--port", "8099"])
        .expect("hidden retired port parses into stub");
    let Command::Simulate(args) = cli.command else {
        panic!("not simulate");
    };
    let err = prepare_run(&args).err().unwrap().to_string();
    assert!(err.contains("--port"), "{err}");
}

fn simulate_args() -> SimulateArgs {
    SimulateArgs {
        message: Some("hi".into()),
        interactive: false,
        agent_id: "simulate-agent".into(),
        interface_id: "web".into(),
        agent_name: None,
        model: "mock/model".into(),
        effort: Some(Effort::High),
        temperature: Some(0.9),
        max_output_tokens: Some(3500),
        api_key: None,
        base_url: None,
        timeout_ms: 60_000,
        idle_ms: 35_000,
        search_json: Some(r#"{"provider":["exa"]}"#.into()),
        fetch_json: None,
        fetch_off: false,
        dynamic_prompt: None,
        system_message: None,
        inference_json: None,
        mcp_json: None,
        actor_json: None,
        prompt_name: Some("tessera-core".into()),
        prompt_label: Some("production".into()),
        ambient_json: Some(r#"{"timezone":"Europe/Paris"}"#.into()),
        generation_json: Some(r#"{"idleMs":10000}"#.into()),
        report_plan: "off".into(),
        inline_compact: None,
        files: Vec::new(),
        steer_after_ms: None,
        steer_text: None,
        intake_url: None,
        access_token: None,
        retired_intake_key: None,
        retired_port: None,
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
fn inline_compact_knob_and_slash_command_parse() {
    use tessera::simulate::{
        CompactCommandMode, SessionLine, inline_compact_notice, parse_session_line,
    };
    let mut args = simulate_args();
    args.inline_compact = Some("on".into());
    let mut wire = json!({"v": 1});
    apply_envelope_knobs(&mut wire, &args).expect("inline-compact on parses");
    assert_eq!(wire["inlineCompact"], json!(true));

    args.inline_compact = Some("off".into());
    let mut wire = json!({"v": 1});
    apply_envelope_knobs(&mut wire, &args).expect("inline-compact off parses");
    assert_eq!(wire["inlineCompact"], json!(false));

    assert_eq!(
        parse_session_line("/compact"),
        SessionLine::Compact(CompactCommandMode::Toggle)
    );
    assert_eq!(
        parse_session_line("/compact on"),
        SessionLine::Compact(CompactCommandMode::Set(true))
    );
    assert_eq!(
        parse_session_line("/compact off"),
        SessionLine::Compact(CompactCommandMode::Set(false))
    );
    assert_eq!(
        parse_session_line("/compact default"),
        SessionLine::Compact(CompactCommandMode::Default)
    );
    assert!(inline_compact_notice(Some(true)).contains("inlineCompact: true"));
    assert!(inline_compact_notice(Some(false)).contains("inlineCompact: false"));
    assert!(inline_compact_notice(None).contains("omitted"));
}

#[test]
fn system_message_flag_attaches_verbatim_and_rejects_blank() {
    let mut args = simulate_args();
    args.system_message = Some("  Be concise.  ".into());
    let mut wire = json!({"v": 1});
    apply_envelope_knobs(&mut wire, &args).expect("non-blank system-message parses");
    assert_eq!(wire["systemMessage"], json!("  Be concise.  "));

    args.system_message = Some("   ".into());
    let mut wire = json!({"v": 1});
    assert!(apply_envelope_knobs(&mut wire, &args).is_err());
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
fn envelope_knobs_attach_fetch_off_dynamic_prompt_and_inference() {
    let mut args = simulate_args();
    args.fetch_off = true;
    args.dynamic_prompt = Some("short-form".into());
    args.inference_json = Some(r#"[{"service":"openrouter","model":"mock/direct"}]"#.into());
    let mut wire = json!({"v": 1});
    apply_envelope_knobs(&mut wire, &args).expect("knobs parse");
    assert_eq!(wire["fetch"], json!({"off": true}));
    assert_eq!(wire["dynamicPrompt"], json!("short-form"));
    assert_eq!(
        wire["inference"],
        json!([{"service": "openrouter", "model": "mock/direct"}])
    );
}

#[test]
fn envelope_knobs_merge_fetch_off_and_reject_bad_inference() {
    let mut args = simulate_args();
    args.fetch_off = true;
    args.fetch_json = Some(r#"{"methods":["POST"]}"#.into());
    let mut wire = json!({"v": 1});
    apply_envelope_knobs(&mut wire, &args).expect("off overlays the ring");
    assert_eq!(wire["fetch"], json!({"methods": ["POST"], "off": true}));
    let mut args = simulate_args();
    args.inference_json = Some("not json".into());
    assert!(apply_envelope_knobs(&mut wire, &args).is_err());
}

#[test]
fn the_second_session_line_reuses_first_turn_context() {
    let mut memory = SessionMemory::default();
    memory.record("first question".into(), "first answer".into());
    memory.record("follow-up".into(), "second answer".into());
    let exchanges = memory.exchanges();
    assert_eq!(exchanges.len(), 4, "both turns ride the injection payload");
    assert_eq!(
        exchanges[0],
        ("user".to_owned(), "first question".to_owned())
    );
    assert_eq!(
        exchanges[1],
        ("assistant".to_owned(), "first answer".to_owned())
    );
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

fn memory_wire(message_id: &str, text: &str) -> Value {
    json!({
        "v": 1,
        "agentId": "simulate-agent",
        "interfaceId": "web",
        "messageText": text,
        "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": "mock/text"}],
    })
}

fn memory_responder(
    base_url: &str,
    memory: Arc<Mutex<SessionMemory>>,
) -> tessera::drain::GenerationResponder {
    tessera::drain::GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        tessera::generation::GenerationConfig {
            effort_default: Effort::High,
            effort_max: Effort::Max,
            max_output_tokens: 3500,
            temperature: 0.9,
            timeout_ms: 60_000,
            idle_timeout_ms: 35_000,
            total_ceiling_ms: 115_000,
            recursion_limit: Some(17),
            compaction_enabled: false,
            compaction_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
            compaction_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
            compaction_summary_target_tokens:
                tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
            compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
            compaction_inference_routing: None,
            has_openrouter_key: true,
            has_isoquant_key: true,
        },
    )
    .with_memory(memory)
}
fn request_texts(body: &Value) -> Vec<String> {
    body["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|message| match &message["content"] {
            Value::String(text) => Some(text.clone()),
            Value::Array(parts) => Some(
                parts
                    .iter()
                    .filter_map(|part| part["text"].as_str())
                    .collect::<Vec<_>>()
                    .join(""),
            ),
            _ => None,
        })
        .collect()
}

/// T3: the second session line reuses the first turn's context. The memory
/// seam injects the recorded exchanges oldest first, so the mock sees the
/// first turn replayed ahead of the follow-up.
#[tokio::test]
async fn the_second_attempt_replays_the_first_turn() {
    use support::mock_openai;
    use tessera::drain::Responder;
    use tessera::envelope::{InferenceRoute, validate_envelope};
    use tokio_util::sync::CancellationToken;

    let server = mock_openai::start().await;
    let memory = Arc::new(Mutex::new(SessionMemory::default()));
    let responder = memory_responder(&server.base_url, Arc::clone(&memory));
    let first = responder
        .respond(
            &validate_envelope(
                &memory_wire("m-mem-1", "first question"),
                &[InferenceRoute::openrouter("operator/default")],
            )
            .unwrap(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the first line delivers");
    assert_eq!(first.reply_text, "Hello world");
    // The session loop records every delivered turn into the shared memory.
    memory
        .lock()
        .unwrap()
        .record("first question".into(), first.reply_text.clone());
    responder
        .respond(
            &validate_envelope(
                &memory_wire("m-mem-2", "follow-up"),
                &[InferenceRoute::openrouter("operator/default")],
            )
            .unwrap(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the second line delivers");
    let bodies = server.recorded.bodies().await;
    assert_eq!(bodies.len(), 2, "one model request per session line");
    let first_texts = request_texts(&bodies[0]);
    assert!(
        !first_texts.iter().any(|text| text.contains("Hello world")),
        "nothing replays before the first turn delivers: {first_texts:?}"
    );
    let second_texts = request_texts(&bodies[1]);
    assert!(
        second_texts
            .iter()
            .any(|text| text.contains("first question")),
        "the first turn's human text replays: {second_texts:?}"
    );
    assert!(
        second_texts.iter().any(|text| text.contains("Hello world")),
        "the first turn's reply replays: {second_texts:?}"
    );
}

/// One-shot exit status through the real intake with a loopback outlet:
/// delivery resolves `Ok` (the binary exits 0), a blown inference leg
/// resolves `Err` (the binary exits nonzero). Both legs run hermetic
/// against the mock OpenAI server, so no ring knob rides the wire.
fn hermetic_args(mock: &crate::support::mock_openai::MockServer, model: &str) -> SimulateArgs {
    let mut args = simulate_args();
    args.message = Some("hi".into());
    args.interactive = false;
    args.model = model.into();
    args.api_key = Some("test-key".into());
    args.base_url = Some(mock.base_url.clone());
    args.search_json = None;
    args.prompt_name = None;
    args.prompt_label = None;
    args.ambient_json = None;
    args.generation_json = None;
    args.timeout_ms = 20_000;
    args.idle_ms = 5_000;
    args.pending_warn_ms = 0;
    args
}

#[tokio::test]
async fn one_shot_exits_zero_on_delivery_and_nonzero_on_failure() {
    let mock = crate::support::mock_openai::start().await;
    tessera::simulate::run(hermetic_args(&mock, "mock/model"))
        .await
        .expect("delivery resolves Ok: the binary exits 0");
    let bodies = mock.recorded.bodies().await;
    assert!(
        !bodies.is_empty(),
        "the generation leg reached the mock model"
    );
    let mock = crate::support::mock_openai::start().await;
    assert!(
        tessera::simulate::run(hermetic_args(&mock, "mock/http-500"))
            .await
            .is_err(),
        "a blown inference leg resolves Err: the binary exits nonzero"
    );
}
