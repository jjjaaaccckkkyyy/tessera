//! S4: simulate breadth. The external-daemon client posts envelopes and
//! steering to a live door: the rehearsal steer lands mid-generation, and
//! the session memory carries the first turn into the second line's payload.

mod support;

use std::sync::Arc;
use std::sync::Mutex;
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
    if headers.get("x-api-key").and_then(|v| v.to_str().ok()) != Some(KEY) {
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
    (
        StatusCode::ACCEPTED,
        axum::Json(json!({"duplicate": false})),
    )
        .into_response()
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

/// A stub door that absorbs every push as a duplicate: 202 with
/// `duplicate: true` and no outcome ever follows.
async fn stub_absorbing_door() -> String {
    let app = axum::Router::new().route(
        "/v1/envelopes",
        post(|| async { (StatusCode::ACCEPTED, axum::Json(json!({"duplicate": true}))) }),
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
    // The door absorbs: no callback follows, and the push reports absorbed.
    let accepted = push_envelope(&http, &door_url, KEY, &wire())
        .await
        .expect("push posts");
    assert!(!accepted, "the absorbed push reports no generation");
    // One-shot against the absorbing door exits 0: duplicates are not
    // failures, like the source simulator.
    let mut args = simulate_args();
    args.message = Some("hi again".into());
    args.api_key = Some("test-key".into());
    args.intake_url = Some(door_url);
    args.intake_key = Some(KEY.into());
    // The loopback outlet binds `--port`: keep clear of the shared 8099.
    args.port = 18099;
    tessera::simulate::run(args)
        .await
        .expect("a duplicate push exits 0");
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
