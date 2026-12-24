//! End-to-end hermetic tests for one-shot `set_agent_prompt` setup, bootstrap
//! guidance injection, tool hiding, provenance omission/emission, validation,
//! `AlreadyInitialized` race, and transient store fail-soft behavior.

use crate::support;

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use bytes::Bytes;
use opentelemetry::Value as Attr;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SpanData, SpanExporter},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tessera::agent_prompt::AgentPromptStore;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::GenerationConfig;
use tessera::generation::prompts::AGENT_PROMPT_SETUP_GUIDANCE;
use tessera::observability::Tracer;
use tessera_core::tools::{
    SET_AGENT_PROMPT_ALREADY_INITIALIZED_ERROR, SET_AGENT_PROMPT_TOOL_NAME,
    SET_AGENT_PROMPT_UNAVAILABLE_ERROR,
};
use tessera_core::types::{AGENT_PROMPT_MAX_BYTES, AgentPromptOrigin, AgentPromptStatus};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
struct MemoryExporter {
    spans: Arc<Mutex<Vec<SpanData>>>,
}

impl MemoryExporter {
    fn roots(&self, name: &str) -> Vec<SpanData> {
        self.spans
            .lock()
            .unwrap()
            .iter()
            .filter(|span| span.name == name)
            .cloned()
            .collect()
    }
}

impl SpanExporter for MemoryExporter {
    async fn export(&self, mut batch: Vec<SpanData>) -> OTelSdkResult {
        self.spans.lock().unwrap().append(&mut batch);
        Ok(())
    }
}

fn attr(span: &SpanData, key: &str) -> Option<Attr> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.clone())
}

fn own_meta(span: &SpanData, key: &str) -> Value {
    let name = format!("langfuse.observation.metadata.{key}");
    let found =
        attr(span, &name).unwrap_or_else(|| panic!("observation metadata {key} is present"));
    let Attr::String(encoded) = found else {
        panic!("observation metadata {key} rides JSON-encoded");
    };
    serde_json::from_str(encoded.as_str()).unwrap()
}

fn config() -> GenerationConfig {
    support::generation_config()
}

fn sse(payload: &Value) -> Bytes {
    Bytes::from(format!("data: {payload}\n\n"))
}

fn chunk(delta: Value, finish: Option<&str>) -> Bytes {
    sse(&json!({
        "id": "gen-mock-setup",
        "object": "chat.completion.chunk",
        "created": 1_763_600_000,
        "model": "mock",
        "provider": "MockProvider",
        "choices": [{ "index": 0, "delta": delta, "finish_reason": finish }]
    }))
}

fn usage() -> Bytes {
    sse(&json!({
        "id": "gen-mock-setup",
        "object": "chat.completion.chunk",
        "created": 1_763_600_000,
        "model": "mock",
        "provider": "MockProvider",
        "choices": [],
        "usage": { "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15, "cost": 0.0001 }
    }))
}

fn stream_frames(frames: Vec<Bytes>) -> Response {
    let stream = futures::stream::iter(frames.into_iter().map(Ok::<_, Infallible>));
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/event-stream")],
        Body::from_stream(stream),
    )
        .into_response()
}

fn text_reply(text: &str) -> Response {
    stream_frames(vec![
        chunk(json!({ "role": "assistant", "content": text }), None),
        chunk(json!({}), Some("stop")),
        usage(),
        Bytes::from_static(b"data: [DONE]\n\n"),
    ])
}

fn tool_call_reply(call_id: &str, name: &str, args: &Value) -> Response {
    stream_frames(vec![
        chunk(
            json!({
                "role": "assistant",
                "tool_calls": [{
                    "index": 0,
                    "id": call_id,
                    "type": "function",
                    "function": { "name": name, "arguments": args.to_string() }
                }]
            }),
            None,
        ),
        chunk(json!({}), Some("tool_calls")),
        usage(),
        Bytes::from_static(b"data: [DONE]\n\n"),
    ])
}

type ScriptFn = Arc<dyn Fn(usize, &Value) -> Response + Send + Sync>;

#[derive(Clone)]
struct MockLlmState {
    requests: Arc<Mutex<Vec<Value>>>,
    script: ScriptFn,
}

async fn start_scripted_llm(script: ScriptFn) -> (String, Arc<Mutex<Vec<Value>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let state = MockLlmState {
        requests: requests.clone(),
        script,
    };
    let app = Router::new()
        .route(
            "/chat/completions",
            post(
                |State(state): State<MockLlmState>, Json(body): Json<Value>| async move {
                    let idx = {
                        let mut guard = state.requests.lock().unwrap();
                        let i = guard.len();
                        guard.push(body.clone());
                        i
                    };
                    (state.script)(idx, &body)
                },
            ),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), requests)
}

#[derive(Clone, Copy)]
enum DdbUpdateMode {
    ConditionalCheckFailed,
    InternalServerError,
}

async fn start_mock_ddb(mode: DdbUpdateMode) -> AgentPromptStore {
    let app = Router::new().route(
        "/",
        post(move |headers: HeaderMap, _body: Bytes| async move {
            let target = headers
                .get("x-amz-target")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if target.ends_with(".GetItem") {
                return (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/x-amz-json-1.0")],
                    "{}".to_owned(),
                )
                    .into_response();
            }
            if target.ends_with(".UpdateItem") {
                return match mode {
                    DdbUpdateMode::ConditionalCheckFailed => (
                        StatusCode::BAD_REQUEST,
                        [(header::CONTENT_TYPE, "application/x-amz-json-1.0")],
                        json!({
                            "__type": "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                            "message": "The conditional request failed"
                        })
                        .to_string(),
                    )
                        .into_response(),
                    DdbUpdateMode::InternalServerError => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(header::CONTENT_TYPE, "application/x-amz-json-1.0")],
                        json!({
                            "__type": "com.amazonaws.dynamodb.v20120810#InternalServerError",
                            "message": "transient failure"
                        })
                        .to_string(),
                    )
                        .into_response(),
                };
            }
            (StatusCode::BAD_REQUEST, "unexpected target").into_response()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let creds = aws_sdk_dynamodb::config::Credentials::new("test", "test", None, None, "test");
    let ddb_cfg = aws_sdk_dynamodb::Config::builder()
        .behavior_version_latest()
        .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
        .credentials_provider(creds)
        .endpoint_url(format!("http://{addr}"))
        .retry_config(aws_sdk_dynamodb::config::retry::RetryConfig::disabled())
        .build();
    AgentPromptStore::dynamodb(
        aws_sdk_dynamodb::Client::from_conf(ddb_cfg),
        "test-context",
        tessera::keys::Keys::with_prefix("t86-ddb:"),
    )
}

fn offered_tool_names(req: &Value) -> Vec<String> {
    req.get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|t| t["function"]["name"].as_str().map(str::to_owned))
        .collect()
}

fn content_text(msg: &Value) -> String {
    match &msg["content"] {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| p["text"].as_str())
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

#[tokio::test]
async fn armed_turn_injects_guidance_exposes_tool_saves_hides_next_round_and_activates_next_turn() {
    let saved_body = "You are Atlas, a concise research analyst. Cite sources clearly.";
    let script: ScriptFn = Arc::new(move |idx, _body| match idx {
        0 => tool_call_reply(
            "call_setup_1",
            SET_AGENT_PROMPT_TOOL_NAME,
            &json!({ "prompt": saved_body }),
        ),
        1 => text_reply("Saved your setup and here is the answer."),
        _ => text_reply("Next turn reply."),
    });
    let (base_url, requests) = start_scripted_llm(script).await;
    let store = AgentPromptStore::memory(tessera::keys::Keys::with_prefix("t86-e2e:"));
    let exporter_turn1 = MemoryExporter::default();

    let wire1 = json!({
        "v": 1,
        "agentId": "owner-1",
        "agentName": "Atlas",
        "interfaceId": "web",
        "botId": "bot-atlas",
        "allowAgentPromptSetup": true,
        "systemMessage": "You are Atlas (@atlas).\n\nRole: Concise research analyst.",
        "prompt": "Compare Q3 revenue trends",
        "generationId": "m-t86-turn1",
        "queuedAt": "2026-12-24T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": "anthropic/claude-sonnet-4.5"}],
    });
    let env1 =
        validate_envelope(&wire1, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    let ctx1 = tessera::context::LoadedContext {
        context: tessera::context::AgentContext {
            summary: "PRIOR SUMMARY".into(),
            messages: vec![],
            ..Default::default()
        },
        ..Default::default()
    };

    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(base_url.clone()),
        ),
        config(),
    )
    .with_tracer(Tracer::with_exporter(exporter_turn1.clone(), true, None))
    .with_agent_prompts(store.clone())
    .respond(
        &env1,
        ctx1,
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("turn 1 delivers");

    // Verify turn 1 record saved as Agent rev 1.
    let stored = store.get("owner-1", "bot-atlas").await.unwrap();
    assert_eq!(stored.status, AgentPromptStatus::Set);
    assert_eq!(stored.origin, Some(AgentPromptOrigin::Agent));
    assert_eq!(stored.revision, 1);
    assert_eq!(stored.body, saved_body);

    // Verify turn 1 trace omits AgentPromptProvenance (guidance was transient).
    let roots1 = exporter_turn1.roots("tessera.generation");
    assert_eq!(roots1.len(), 1);
    for key in [
        "agentPromptOrigin",
        "agentPromptRevision",
        "agentPromptSha256",
    ] {
        assert!(
            attr(&roots1[0], &format!("langfuse.observation.metadata.{key}")).is_none(),
            "{key} must be omitted while transient guidance is active"
        );
    }

    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2, "turn 1 makes two model calls");

    // Round 1 wire assertions: prompt order, breakpoint 2, tool offered.
    let msgs0 = reqs[0]["messages"].as_array().unwrap();
    // 0: core, 1: persona, 2: tools_guide, 3: identity, 4: guidance (agent_prompt slot), 5: systemMessage, 6: summary, 7: user
    assert_eq!(content_text(&msgs0[4]), AGENT_PROMPT_SETUP_GUIDANCE);
    assert_eq!(
        msgs0[4]["content"].as_array().unwrap().last().unwrap()["cache_control"],
        json!({"type": "ephemeral"})
    );
    assert!(content_text(&msgs0[5]).contains("Role: Concise research analyst."));
    assert_eq!(content_text(&msgs0[6]), "PRIOR SUMMARY");
    assert!(offered_tool_names(&reqs[0]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));

    // Round 2 wire assertions: exact JSON payload, tool hidden, system prompt unchanged, tool_turns still 0.
    assert!(
        !offered_tool_names(&reqs[1]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
        "set_agent_prompt must be hidden after save"
    );
    let msgs1 = reqs[1]["messages"].as_array().unwrap();
    assert_eq!(
        content_text(&msgs1[4]),
        AGENT_PROMPT_SETUP_GUIDANCE,
        "current turn system prompt must not mutate after save"
    );
    // When `set_agent_prompt` was the only offered tool and is now hidden,
    // Rig flattens the prior tool round into plain assistant/user text so
    // providers never receive `role: "tool"` without a `tools` array.
    let tool_msg = msgs1
        .iter()
        .find(|m| {
            m["role"] == "tool"
                || (m["role"] == "user"
                    && content_text(m).starts_with("[tool set_agent_prompt result] "))
        })
        .expect("tool result message present");
    let tool_text = content_text(tool_msg);
    let tool_json = tool_text
        .strip_prefix("[tool set_agent_prompt result] ")
        .unwrap_or(&tool_text);
    assert_eq!(
        tool_json,
        r#"{"status":"saved","revision":1,"note":"Prompt saved and will apply starting on the next turn."}"#
    );

    // Turn 2: saved prompt hydrates, guidance and tool absent, AgentPromptProvenance emitted.
    let exporter_turn2 = MemoryExporter::default();
    let wire2 = json!({
        "v": 1,
        "agentId": "owner-1",
        "agentName": "Atlas",
        "interfaceId": "web",
        "botId": "bot-atlas",
        "allowAgentPromptSetup": true,
        "systemMessage": "You are Atlas (@atlas).\n\nRole: Concise research analyst.",
        "prompt": "Follow up question",
        "generationId": "m-t86-turn2",
        "queuedAt": "2026-12-24T00:01:00.000Z",
        "inference": [{"service": "openrouter", "model": "anthropic/claude-sonnet-4.5"}],
    });
    let env2 =
        validate_envelope(&wire2, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_tracer(Tracer::with_exporter(exporter_turn2.clone(), true, None))
    .with_agent_prompts(store)
    .respond(
        &env2,
        tessera::context::LoadedContext::default(),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("turn 2 delivers");

    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 3);
    let msgs2 = reqs[2]["messages"].as_array().unwrap();
    assert_eq!(content_text(&msgs2[4]), saved_body);
    assert!(
        !msgs2
            .iter()
            .any(|m| content_text(m).contains(AGENT_PROMPT_SETUP_GUIDANCE))
    );
    assert!(
        !offered_tool_names(&reqs[2]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
        "turn 2 must not offer set_agent_prompt once saved"
    );

    let roots2 = exporter_turn2.roots("tessera.generation");
    assert_eq!(roots2.len(), 1);
    let expected_sha = hex::encode(Sha256::digest(saved_body.as_bytes()))[..16].to_owned();
    assert_eq!(own_meta(&roots2[0], "agentPromptOrigin"), json!("agent"));
    assert_eq!(own_meta(&roots2[0], "agentPromptRevision"), json!(1));
    assert_eq!(
        own_meta(&roots2[0], "agentPromptSha256"),
        json!(expected_sha)
    );
}

#[tokio::test]
async fn unarmed_turns_omit_guidance_and_tool() {
    let script: ScriptFn = Arc::new(|_, _| text_reply("ok"));
    let (base_url, requests) = start_scripted_llm(script).await;
    let store = AgentPromptStore::memory(tessera::keys::Keys::with_prefix("t86-unarmed:"));
    store
        .set_by_user("owner-1", "bot-set", "Saved prompt", 0, 1)
        .await
        .unwrap();
    store
        .set_by_user("owner-1", "bot-blank", "", 0, 2)
        .await
        .unwrap();

    let cases = vec![
        json!({
            "v": 1, "agentId": "owner-1", "interfaceId": "web",
            "allowAgentPromptSetup": true,
            "prompt": "hi", "generationId": "m-t86-u1",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        json!({
            "v": 1, "agentId": "owner-1", "interfaceId": "web",
            "botId": "bot-uninit", "allowAgentPromptSetup": false,
            "prompt": "hi", "generationId": "m-t86-u2",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        json!({
            "v": 1, "agentId": "owner-1", "interfaceId": "web",
            "botId": "bot-set", "allowAgentPromptSetup": true,
            "prompt": "hi", "generationId": "m-t86-u3",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        json!({
            "v": 1, "agentId": "owner-1", "interfaceId": "web",
            "botId": "bot-blank", "allowAgentPromptSetup": true,
            "prompt": "hi", "generationId": "m-t86-u4",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
    ];

    for wire in cases {
        let env =
            validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap();
        GenerationResponder::new(
            tessera::generation::Generator::openrouter(
                tessera::generation::OpenRouterConfig::new("sk-or-test")
                    .with_base_url(base_url.clone()),
            ),
            config(),
        )
        .with_agent_prompts(store.clone())
        .respond(
            &env,
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("unarmed turn delivers");
    }

    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 4);
    for (idx, req) in reqs.iter().enumerate() {
        assert!(
            !offered_tool_names(req).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
            "case {idx}: set_agent_prompt must not be offered"
        );
        let msgs = req["messages"].as_array().unwrap();
        assert!(
            !msgs
                .iter()
                .any(|m| content_text(m).contains(AGENT_PROMPT_SETUP_GUIDANCE)),
            "case {idx}: guidance must not be injected"
        );
    }
}

#[tokio::test]
async fn validation_error_returns_contract_text_and_keeps_tool_offered() {
    let too_large = "x".repeat(AGENT_PROMPT_MAX_BYTES + 1);
    let script: ScriptFn = Arc::new(move |idx, _body| match idx {
        0 => tool_call_reply(
            "call_blank",
            SET_AGENT_PROMPT_TOOL_NAME,
            &json!({ "prompt": "   " }),
        ),
        1 => tool_call_reply(
            "call_big",
            SET_AGENT_PROMPT_TOOL_NAME,
            &json!({ "prompt": too_large }),
        ),
        _ => text_reply("Done."),
    });
    let (base_url, requests) = start_scripted_llm(script).await;
    let store = AgentPromptStore::memory(tessera::keys::Keys::with_prefix("t86-val:"));
    let env = validate_envelope(
        &json!({
            "v": 1, "agentId": "owner-1", "interfaceId": "web",
            "botId": "bot-val", "allowAgentPromptSetup": true,
            "prompt": "hi", "generationId": "m-t86-val",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        &[InferenceRoute::openrouter("operator/default")],
    )
    .unwrap();

    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_agent_prompts(store.clone())
    .respond(
        &env,
        tessera::context::LoadedContext::default(),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("turn delivers");

    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 3);
    assert!(offered_tool_names(&reqs[1]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));
    assert!(offered_tool_names(&reqs[2]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));
    let tool_msgs: Vec<String> = reqs[2]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "tool")
        .map(content_text)
        .collect();
    assert_eq!(tool_msgs.len(), 2);
    for msg in tool_msgs {
        let parsed: Value = serde_json::from_str(&msg).unwrap();
        let err = parsed["error"].as_str().unwrap();
        assert!(
            err.contains("non-empty")
                && err.contains("16384 UTF-8 bytes")
                && err.contains("~3000 tokens"),
            "unexpected validation error: {err}"
        );
    }
    assert_eq!(
        store.get("owner-1", "bot-val").await.unwrap().status,
        AgentPromptStatus::Uninitialized
    );
}

#[tokio::test]
async fn already_initialized_race_returns_exact_error_and_hides_tool() {
    let script: ScriptFn = Arc::new(|idx, _body| match idx {
        0 => tool_call_reply(
            "call_race",
            SET_AGENT_PROMPT_TOOL_NAME,
            &json!({ "prompt": "Race prompt" }),
        ),
        _ => text_reply("Continuing normally."),
    });
    let (base_url, requests) = start_scripted_llm(script).await;
    let store = start_mock_ddb(DdbUpdateMode::ConditionalCheckFailed).await;
    let env = validate_envelope(
        &json!({
            "v": 1, "agentId": "owner-1", "interfaceId": "web",
            "botId": "bot-race", "allowAgentPromptSetup": true,
            "prompt": "hi", "generationId": "m-t86-race",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        &[InferenceRoute::openrouter("operator/default")],
    )
    .unwrap();

    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_agent_prompts(store)
    .respond(
        &env,
        tessera::context::LoadedContext::default(),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("race turn delivers");

    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2);
    assert!(
        !offered_tool_names(&reqs[1]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
        "set_agent_prompt must be hidden after AlreadyInitialized"
    );
    // When `set_agent_prompt` was the only offered tool and is now hidden,
    // Rig flattens the prior tool round into plain assistant/user text.
    let tool_msg = reqs[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| {
            m["role"] == "tool"
                || (m["role"] == "user"
                    && content_text(m).starts_with("[tool set_agent_prompt result] "))
        })
        .expect("tool result message present");
    let tool_text = content_text(tool_msg);
    let tool_json = tool_text
        .strip_prefix("[tool set_agent_prompt result] ")
        .unwrap_or(&tool_text);
    let parsed: Value = serde_json::from_str(tool_json).unwrap();
    assert_eq!(
        parsed,
        json!({ "error": SET_AGENT_PROMPT_ALREADY_INITIALIZED_ERROR })
    );
}

#[tokio::test]
async fn transient_store_error_fails_soft_and_keeps_setup_armed() {
    let script: ScriptFn = Arc::new(|idx, _body| match idx {
        0 => tool_call_reply(
            "call_err",
            SET_AGENT_PROMPT_TOOL_NAME,
            &json!({ "prompt": "Draft prompt" }),
        ),
        _ => text_reply("Answered normally despite store error."),
    });
    let (base_url, requests) = start_scripted_llm(script).await;
    let store = start_mock_ddb(DdbUpdateMode::InternalServerError).await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_agent_prompts(store);

    for gen_id in ["m-t86-tmp-1", "m-t86-tmp-2"] {
        let env = validate_envelope(
            &json!({
                "v": 1, "agentId": "owner-1", "interfaceId": "web",
                "botId": "bot-tmp", "allowAgentPromptSetup": true,
                "prompt": "hi", "generationId": gen_id,
                "queuedAt": "2026-12-24T00:00:00.000Z",
                "inference": [{"service": "openrouter", "model": "mock/ok"}],
            }),
            &[InferenceRoute::openrouter("operator/default")],
        )
        .unwrap();
        responder
            .respond(
                &env,
                tessera::context::LoadedContext::default(),
                support::test_stream(false).await.emitter(),
                None,
                CancellationToken::new(),
            )
            .await
            .expect("transient store error must fail soft");
    }

    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 3, "turn 1 makes 2 calls; turn 2 stays armed");
    assert!(
        offered_tool_names(&reqs[1]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
        "transient error must not hide set_agent_prompt on next round"
    );
    let tool_msg = reqs[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool")
        .unwrap();
    let parsed: Value = serde_json::from_str(&content_text(tool_msg)).unwrap();
    assert_eq!(
        parsed,
        json!({ "error": SET_AGENT_PROMPT_UNAVAILABLE_ERROR })
    );

    assert!(
        offered_tool_names(&reqs[2]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
        "setup stays armed for the next turn after transient error"
    );
    assert!(
        reqs[2]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| content_text(m).contains(AGENT_PROMPT_SETUP_GUIDANCE))
    );
}
