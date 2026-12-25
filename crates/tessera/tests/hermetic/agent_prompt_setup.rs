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
        "userId": "owner-1",
        "userName": "Atlas",
        "interfaceId": "web",
        "agentId": "bot-atlas",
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

    let stored = store.get("owner-1", "bot-atlas").await.unwrap();
    assert_eq!(stored.status, AgentPromptStatus::Set);
    assert_eq!(stored.origin, Some(AgentPromptOrigin::Agent));
    assert_eq!(stored.revision, 1);
    assert_eq!(stored.body, saved_body);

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

    let msgs0 = reqs[0]["messages"].as_array().unwrap();
    assert_eq!(content_text(&msgs0[4]), AGENT_PROMPT_SETUP_GUIDANCE);
    assert_eq!(
        msgs0[4]["content"].as_array().unwrap().last().unwrap()["cache_control"],
        json!({"type": "ephemeral"})
    );
    assert!(content_text(&msgs0[5]).contains("Role: Concise research analyst."));
    assert_eq!(content_text(&msgs0[6]), "PRIOR SUMMARY");
    assert!(offered_tool_names(&reqs[0]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));

    assert!(
        !offered_tool_names(&reqs[1]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()),
        "set_agent_prompt must be hidden after save"
    );
    let turns1 = exporter_turn1.roots(tessera::observability::INFERENCE_SPAN_NAME);
    assert_eq!(turns1.len(), 2, "turn 1 records two inference spans");
    assert_eq!(
        attr(&turns1[0], "langfuse.observation.metadata.availableTools"),
        Some(Attr::String(
            serde_json::to_string(&json!(["set_agent_prompt"]))
                .unwrap()
                .into()
        ))
    );
    assert_eq!(
        attr(&turns1[0], "langfuse.observation.metadata.toolCount"),
        Some(Attr::String("1".into()))
    );
    assert!(attr(&turns1[0], "gen_ai.tool.definitions").is_some());
    assert_eq!(
        attr(&turns1[1], "langfuse.observation.metadata.availableTools"),
        Some(Attr::String("[]".into()))
    );
    assert_eq!(
        attr(&turns1[1], "langfuse.observation.metadata.toolCount"),
        Some(Attr::String("0".into()))
    );
    assert!(attr(&turns1[1], "gen_ai.tool.definitions").is_none());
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

    let exporter_turn2 = MemoryExporter::default();
    let wire2 = json!({
        "v": 1,
        "userId": "owner-1",
        "userName": "Atlas",
        "interfaceId": "web",
        "agentId": "bot-atlas",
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
            "v": 1, "userId": "owner-1", "interfaceId": "web",
            "allowAgentPromptSetup": true,
            "prompt": "hi", "generationId": "m-t86-u1",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        json!({
            "v": 1, "userId": "owner-1", "interfaceId": "web",
            "agentId": "bot-uninit", "allowAgentPromptSetup": false,
            "prompt": "hi", "generationId": "m-t86-u2",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        json!({
            "v": 1, "userId": "owner-1", "interfaceId": "web",
            "agentId": "bot-set", "allowAgentPromptSetup": true,
            "prompt": "hi", "generationId": "m-t86-u3",
            "queuedAt": "2026-12-24T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        json!({
            "v": 1, "userId": "owner-1", "interfaceId": "web",
            "agentId": "bot-blank", "allowAgentPromptSetup": true,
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
            "v": 1, "userId": "owner-1", "interfaceId": "web",
            "agentId": "bot-val", "allowAgentPromptSetup": true,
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
            "v": 1, "userId": "owner-1", "interfaceId": "web",
            "agentId": "bot-race", "allowAgentPromptSetup": true,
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
                "v": 1, "userId": "owner-1", "interfaceId": "web",
                "agentId": "bot-tmp", "allowAgentPromptSetup": true,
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

// ---------------------------------------------------------------------------
// Background system-session prompt generation (`systemTask: generate_agent_prompt`)
// ---------------------------------------------------------------------------

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tessera::context::{ContextError, ContextKey, ContextLoader, ContextStore, LoadedContext};
use tessera::drain::{DrainKnobs, DrainParts, start};
use tessera::generation::prompts::AGENT_PROMPT_GENERATION_SYSTEM_PROMPT;
use tessera::outlet::{
    BoxFuture, CallbackBody, Outcome, OutletCapabilities, OutletError, OutletEvent, OutletRegistry,
    OutletService, OutletSink, OutletTarget, StreamKnobs, StreamOpen, TerminalReceipt,
};
use tessera::sqs::SqsFabric;
use tessera::steering::{SteeringDeps, SteeringKnobs};
use tessera_core::types::{
    PROMPT_GENERATION_STALE_MS, SYSTEM_INTERFACE_ID, now_epoch_ms, prompt_generation_session_id,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

struct CountingLoader {
    loads: AtomicUsize,
}

impl CountingLoader {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            loads: AtomicUsize::new(0),
        })
    }
}

impl ContextLoader for CountingLoader {
    fn load<'a>(
        &'a self,
        key: &'a ContextKey,
    ) -> BoxFuture<'a, Result<LoadedContext, ContextError>> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        let key = key.clone();
        Box::pin(async move { Ok(LoadedContext::empty(key)) })
    }
}

struct FakeSqsServer {
    endpoint: String,
    done: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl FakeSqsServer {
    async fn start_with_envelope(envelope: &Value) -> Self {
        let pending = Arc::new(Mutex::new(Some(envelope.to_string())));
        let done = Arc::new(tokio::sync::Notify::new());
        let done_bg = Arc::clone(&done);
        let app = Router::new().route(
            "/",
            post(move |headers: HeaderMap, _body: Bytes| {
                let pending = Arc::clone(&pending);
                let done = Arc::clone(&done_bg);
                async move {
                    let target = headers
                        .get("x-amz-target")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if target.ends_with(".ReceiveMessage") {
                        let msg = pending.lock().unwrap().take();
                        let body = match msg {
                            Some(m) => json!({
                                "Messages": [{
                                    "MessageId": "msg-1",
                                    "ReceiptHandle": "rcpt-1",
                                    "Body": m,
                                    "Attributes": {
                                        "SentTimestamp": now_epoch_ms().to_string(),
                                        "ApproximateReceiveCount": "1"
                                    }
                                }]
                            }),
                            None => json!({ "Messages": [] }),
                        };
                        return (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/x-amz-json-1.0")],
                            body.to_string(),
                        );
                    }
                    if target.ends_with(".DeleteMessage") {
                        done.notify_waiters();
                    }
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/x-amz-json-1.0")],
                        "{}".to_owned(),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            endpoint: format!("http://{addr}"),
            done,
            task,
        }
    }

    async fn fabric(&self) -> SqsFabric {
        let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .endpoint_url(&self.endpoint)
            .region(aws_config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_sqs::config::Credentials::new(
                "test", "test", None, None, "static",
            ))
            .load()
            .await;
        SqsFabric::new(&sdk, &format!("{}/000000000000/test-q", self.endpoint))
    }
}

struct CaptureOutlet {
    bodies: Arc<Mutex<Vec<CallbackBody>>>,
}

impl OutletService for CaptureOutlet {
    fn name(&self) -> &str {
        "capture"
    }

    fn capabilities(&self) -> OutletCapabilities {
        OutletCapabilities {
            settle_on_exhausted: false,
        }
    }

    fn validate_target(&self, _target: &OutletTarget) -> Result<(), OutletError> {
        Ok(())
    }

    fn open_sink<'a>(
        &'a self,
        _open: &'a StreamOpen,
    ) -> BoxFuture<'a, Result<Box<dyn OutletSink>, OutletError>> {
        let bodies = Arc::clone(&self.bodies);
        Box::pin(async move { Ok(Box::new(CaptureSink { bodies }) as Box<dyn OutletSink>) })
    }
}

struct CaptureSink {
    bodies: Arc<Mutex<Vec<CallbackBody>>>,
}

impl OutletSink for CaptureSink {
    fn send<'a>(&'a mut self, _event: OutletEvent) -> BoxFuture<'a, Result<(), OutletError>> {
        Box::pin(async { Ok(()) })
    }

    fn finish<'a>(
        &'a mut self,
        body: &'a CallbackBody,
    ) -> BoxFuture<'a, Result<TerminalReceipt, OutletError>> {
        let body = body.clone();
        self.bodies.lock().unwrap().push(body.clone());
        Box::pin(async move {
            Ok(TerminalReceipt {
                canonical: Some(body),
                external_id: Some("evt-1".into()),
                dropped_events: 0,
                terminal_attempts: 1,
            })
        })
    }

    fn abort(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

async fn read_resp_cmd<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Option<Vec<String>> {
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).await.ok()?;
        if n == 0 {
            return None;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            continue;
        }
        if let Some(count_str) = trimmed.strip_prefix('*') {
            let count: usize = count_str.parse().ok()?;
            let mut args = Vec::with_capacity(count);
            for _ in 0..count {
                let mut len_line = String::new();
                reader.read_line(&mut len_line).await.ok()?;
                let len: usize = len_line
                    .trim_end_matches(['\r', '\n'])
                    .strip_prefix('$')?
                    .parse()
                    .ok()?;
                let mut buf = vec![0u8; len + 2];
                reader.read_exact(&mut buf).await.ok()?;
                args.push(String::from_utf8_lossy(&buf[..len]).into_owned());
            }
            return Some(args);
        }
        return Some(trimmed.split_whitespace().map(str::to_owned).collect());
    }
}

fn resp_bulk_opt(val: Option<&str>) -> String {
    match val {
        Some(s) => format!("${}\r\n{}\r\n", s.len(), s),
        None => "$-1\r\n".to_owned(),
    }
}

async fn start_fake_redis_with_steering() -> (
    redis::aio::ConnectionManager,
    Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state: Arc<Mutex<HashMap<String, HashMap<String, String>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let state_bg = Arc::clone(&state);
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let state = Arc::clone(&state_bg);
            tokio::spawn(async move {
                let (read_half, mut write_half) = stream.into_split();
                let mut reader = BufReader::new(read_half);
                let mut in_multi = false;
                let mut queued: Vec<Vec<String>> = Vec::new();
                while let Some(cmd) = read_resp_cmd(&mut reader).await {
                    let op = cmd[0].to_ascii_uppercase();
                    if in_multi && op != "EXEC" && op != "DISCARD" {
                        queued.push(cmd);
                        let _ = write_half.write_all(b"+QUEUED\r\n").await;
                        continue;
                    }
                    let reply = match op.as_str() {
                        "HELLO" => "-ERR unknown command 'HELLO'\r\n".to_owned(),
                        "CLIENT" | "PING" => "+OK\r\n".to_owned(),
                        "MULTI" => {
                            in_multi = true;
                            queued.clear();
                            "+OK\r\n".to_owned()
                        }
                        "DISCARD" => {
                            in_multi = false;
                            queued.clear();
                            "+OK\r\n".to_owned()
                        }
                        "EXEC" => {
                            in_multi = false;
                            let batch = std::mem::take(&mut queued);
                            let mut out = format!("*{}\r\n", batch.len());
                            for c in batch {
                                out.push_str(&exec_fake_cmd(&state, &c));
                            }
                            out
                        }
                        _ => exec_fake_cmd(&state, &cmd),
                    };
                    if write_half.write_all(reply.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    let client = redis::Client::open(format!("redis://{addr}/")).unwrap();
    let con = redis::aio::ConnectionManager::new(client).await.unwrap();
    (con, state, task)
}

fn exec_fake_cmd(
    state: &Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
    cmd: &[String],
) -> String {
    let op = cmd[0].to_ascii_uppercase();
    let mut map = state.lock().unwrap();
    match op.as_str() {
        "HMGET" => {
            let hash = map.get(&cmd[1]);
            let mut out = format!("*{}\r\n", cmd.len() - 2);
            for field in &cmd[2..] {
                out.push_str(&resp_bulk_opt(
                    hash.and_then(|h| h.get(field).map(String::as_str)),
                ));
            }
            out
        }
        "HDEL" => {
            let Some(hash) = map.get_mut(&cmd[1]) else {
                return ":0\r\n".to_owned();
            };
            let mut removed = 0i64;
            for field in &cmd[2..] {
                if hash.remove(field).is_some() {
                    removed += 1;
                }
            }
            format!(":{removed}\r\n")
        }
        "HSET" => {
            let hash = map.entry(cmd[1].clone()).or_default();
            let mut added = 0i64;
            for pair in cmd[2..].chunks(2) {
                if pair.len() == 2 && hash.insert(pair[0].clone(), pair[1].clone()).is_none() {
                    added += 1;
                }
            }
            format!(":{added}\r\n")
        }
        "HSETNX" => {
            let hash = map.entry(cmd[1].clone()).or_default();
            if hash.contains_key(&cmd[2]) {
                ":0\r\n".to_owned()
            } else {
                hash.insert(cmd[2].clone(), cmd[3].clone());
                ":1\r\n".to_owned()
            }
        }
        "SREM" => ":0\r\n".to_owned(),
        "DEL" => {
            if map.remove(&cmd[1]).is_some() {
                ":1\r\n".to_owned()
            } else {
                ":0\r\n".to_owned()
            }
        }
        "EXPIRE" => ":1\r\n".to_owned(),
        "GET" => resp_bulk_opt(None),
        _ => "+OK\r\n".to_owned(),
    }
}

fn drain_knobs() -> DrainKnobs {
    DrainKnobs {
        loops: 1,
        concurrency: 1,
        visibility_seconds: 30,
        heartbeat_interval: Duration::from_secs(10),
        hold_deadline: Duration::from_secs(10),
        receive_wait_seconds: 1,
        stale_envelope_ms: 300_000,
        record_ttl_seconds: 3600,
        context_idle_ttl_seconds: 3600,
        error_backoff: Duration::from_millis(50),
        shutdown_grace: Duration::from_secs(5),
    }
}

fn capture_outlet_registry() -> (OutletRegistry, Arc<Mutex<Vec<CallbackBody>>>) {
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let mut registry = OutletRegistry::new(StreamKnobs {
        report_plan_enabled: true,
        attempts: 2,
        attempt_timeout: Duration::from_secs(5),
        backoff_base: Duration::from_millis(5),
        flush_timeout: Duration::from_millis(50),
        channel_capacity: 64,
    });
    registry.register(Arc::new(CaptureOutlet {
        bodies: Arc::clone(&bodies),
    }));
    (registry, bodies)
}

fn bg_envelope(gen_id: &str, agent_id: &str) -> Value {
    json!({
        "v": 1,
        "userId": "owner-1",
        "userName": "Nova",
        "interfaceId": SYSTEM_INTERFACE_ID,
        "sessionId": prompt_generation_session_id(agent_id),
        "agentId": agent_id,
        "allowAgentPromptSetup": false,
        "systemTask": "generate_agent_prompt",
        "systemMessage": "Name: Nova\nHandle: @nova\nRole: Security reviewer",
        "prompt": "Previous prompt: old body\n\nSteering: prioritize threat modeling.",
        "generationId": gen_id,
        "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        "inference": [{"service": "openrouter", "model": "mock/ok"}],
        "outlet": {"service": "capture", "target": {}},
    })
}

#[tokio::test]
async fn background_generation_commits_prompt_sets_extra_skips_chat_stack_and_writes_no_context() {
    let generated_prompt = "You are Nova, a security reviewer focused on threat modeling.";
    let script: ScriptFn = Arc::new(move |idx, _body| match idx {
        0 => tool_call_reply(
            "call_bg_1",
            SET_AGENT_PROMPT_TOOL_NAME,
            &json!({ "prompt": generated_prompt }),
        ),
        // Blank final reply should be replaced by concise fallback confirmation.
        _ => text_reply("   "),
    });
    let (base_url, requests) = start_scripted_llm(script).await;
    let keys = tessera::keys::Keys::with_prefix("bg-ok:");
    let store = AgentPromptStore::memory(keys.clone());
    store
        .set_by_user("owner-1", "bot-bg", "old body", 0, 1_000)
        .await
        .unwrap();
    store
        .start_generation(
            "owner-1",
            "bot-bg",
            1,
            "m-bg-ok",
            Some("prioritize threat modeling"),
            now_epoch_ms(),
            PROMPT_GENERATION_STALE_MS,
        )
        .await
        .unwrap();

    let (redis, _redis_state, redis_task) = start_fake_redis_with_steering().await;
    let exporter = MemoryExporter::default();
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_tracer(Tracer::with_exporter(exporter.clone(), true, None))
    .with_agent_prompts(store.clone())
    .with_plans(true);

    let env_json = bg_envelope("m-bg-ok", "bot-bg");
    let sqs = FakeSqsServer::start_with_envelope(&env_json).await;
    let fabric = sqs.fabric().await;
    let loader = CountingLoader::new();
    let context = ContextStore::memory(keys.clone(), 3600);
    let (outlet_registry, bodies) = capture_outlet_registry();

    let handle = start(
        DrainParts {
            context_loader: loader.clone(),
            context: context.clone(),
            redis,
            keys: keys.clone(),
            fabric,
            outlet_registry: Arc::new(outlet_registry),
            responder,
            default_route: vec![InferenceRoute::openrouter("operator/default")],
            store: None,
            usage: None,
            durable_usage: None,
            compactor: None,
        },
        drain_knobs(),
    );
    tokio::time::timeout(Duration::from_secs(5), sqs.done.notified())
        .await
        .expect("drain deletes SQS message");
    handle.shutdown().await;
    sqs.task.abort();
    redis_task.abort();

    // Prompt store updated and pending cleared.
    let stored = store.get("owner-1", "bot-bg").await.unwrap();
    assert_eq!(stored.status, AgentPromptStatus::Set);
    assert_eq!(stored.origin, Some(AgentPromptOrigin::Agent));
    assert_eq!(stored.revision, 2);
    assert_eq!(stored.body, generated_prompt);
    assert_eq!(stored.pending_generation, None);
    assert_eq!(stored.last_generation_error, None);

    // Zero ContextStore reads or writes for system tasks.
    assert_eq!(loader.loads.load(Ordering::SeqCst), 0);
    assert!(
        context
            .load(&ContextKey::new(
                "owner-1",
                prompt_generation_session_id("bot-bg")
            ))
            .await
            .unwrap()
            .context
            .messages
            .is_empty()
    );

    // Callback body carries systemTask, agentId, agentPromptRevision and fallback text.
    let settled = bodies.lock().unwrap().clone();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].outcome, Outcome::Delivered);
    assert_eq!(
        settled[0].reply_text.as_deref(),
        Some("Saved teammate prompt (rev 2).")
    );
    assert_eq!(
        settled[0].extra.get("systemTask"),
        Some(&json!("generate_agent_prompt"))
    );
    assert_eq!(settled[0].extra.get("agentId"), Some(&json!("bot-bg")));
    assert_eq!(settled[0].extra.get("agentPromptRevision"), Some(&json!(2)));

    // Only `set_agent_prompt` offered; lean prompt stack omits chat core/persona/tools_guide/ambient.
    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2);
    assert_eq!(
        offered_tool_names(&reqs[0]),
        vec![SET_AGENT_PROMPT_TOOL_NAME.to_owned()]
    );
    let msgs0 = reqs[0]["messages"].as_array().unwrap();
    assert_eq!(msgs0[0]["role"], "system");
    assert_eq!(
        content_text(&msgs0[0]),
        AGENT_PROMPT_GENERATION_SYSTEM_PROMPT
    );
    assert_eq!(msgs0[1]["role"], "system");
    assert!(content_text(&msgs0[1]).contains("Role: Security reviewer"));
    assert_eq!(msgs0[2]["role"], "user");
    assert!(content_text(&msgs0[2]).contains("prioritize threat modeling"));
    assert!(
        !msgs0
            .iter()
            .any(|m| content_text(m).contains("type=\"ambient\"")),
        "system task must not inject ambient reminder"
    );
    assert!(
        !msgs0
            .iter()
            .any(|m| content_text(m).contains("Who you are")),
        "system task must not inject chat core/persona prompts"
    );

    // Attempt trace carries sys:prompt-gen:{agent_id} and system interfaceId.
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(
        attr(&roots[0], "session.id"),
        Some(Attr::String(
            format!("owner-1:{}", prompt_generation_session_id("bot-bg")).into()
        ))
    );
    assert_eq!(
        attr(&roots[0], "langfuse.trace.metadata.interfaceId"),
        Some(Attr::String(
            serde_json::to_string(SYSTEM_INTERFACE_ID).unwrap().into()
        ))
    );
}

#[tokio::test]
async fn background_generation_without_tool_call_clears_pending_records_error_and_fails_deterministically()
 {
    let script: ScriptFn = Arc::new(|_, _| text_reply("I forgot to call the tool."));
    let (base_url, requests) = start_scripted_llm(script).await;
    let keys = tessera::keys::Keys::with_prefix("bg-notool:");
    let store = AgentPromptStore::memory(keys.clone());
    store
        .start_generation(
            "owner-1",
            "bot-no-tool",
            0,
            "m-bg-notool",
            None,
            now_epoch_ms(),
            PROMPT_GENERATION_STALE_MS,
        )
        .await
        .unwrap();

    let (redis, _redis_state, redis_task) = start_fake_redis_with_steering().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_agent_prompts(store.clone());

    let env_json = bg_envelope("m-bg-notool", "bot-no-tool");
    let sqs = FakeSqsServer::start_with_envelope(&env_json).await;
    let fabric = sqs.fabric().await;
    let loader = CountingLoader::new();
    let context = ContextStore::memory(keys.clone(), 3600);
    let (outlet_registry, bodies) = capture_outlet_registry();

    let handle = start(
        DrainParts {
            context_loader: loader.clone(),
            context: context.clone(),
            redis,
            keys: keys.clone(),
            fabric,
            outlet_registry: Arc::new(outlet_registry),
            responder,
            default_route: vec![InferenceRoute::openrouter("operator/default")],
            store: None,
            usage: None,
            durable_usage: None,
            compactor: None,
        },
        drain_knobs(),
    );
    tokio::time::timeout(Duration::from_secs(5), sqs.done.notified())
        .await
        .expect("drain deletes SQS message");
    handle.shutdown().await;
    sqs.task.abort();
    redis_task.abort();

    assert_eq!(requests.lock().unwrap().len(), 1);
    assert_eq!(loader.loads.load(Ordering::SeqCst), 0);
    assert!(
        context
            .load(&ContextKey::new(
                "owner-1",
                prompt_generation_session_id("bot-no-tool")
            ))
            .await
            .unwrap()
            .context
            .messages
            .is_empty()
    );

    let stored = store.get("owner-1", "bot-no-tool").await.unwrap();
    assert_eq!(stored.pending_generation, None);
    assert_eq!(
        stored.last_generation_error.as_deref(),
        Some("model finished without calling set_agent_prompt")
    );

    let settled = bodies.lock().unwrap().clone();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].outcome, Outcome::FailedDeterministic);
    assert_eq!(
        settled[0].error.as_deref(),
        Some("model finished without calling set_agent_prompt")
    );
    assert_eq!(
        settled[0].extra.get("systemTask"),
        Some(&json!("generate_agent_prompt"))
    );
    assert_eq!(settled[0].extra.get("agentId"), Some(&json!("bot-no-tool")));
}

#[tokio::test]
async fn background_generation_superseded_short_circuits_without_llm_call() {
    let script: ScriptFn = Arc::new(|_, _| panic!("LLM must not be called when superseded"));
    let (base_url, requests) = start_scripted_llm(script).await;
    let store = AgentPromptStore::memory(tessera::keys::Keys::with_prefix("bg-sup:"));
    store
        .set_by_user("owner-1", "bot-sup", "manual winner", 0, 1_000)
        .await
        .unwrap();

    let env = validate_envelope(
        &bg_envelope("m-bg-stale", "bot-sup"),
        &[InferenceRoute::openrouter("operator/default")],
    )
    .unwrap();
    let reply = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_agent_prompts(store.clone())
    .respond(
        &env,
        LoadedContext::empty(ContextKey::new("owner-1", "sys:prompt-gen:bot-sup")),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("superseded run delivers cleanly");

    assert_eq!(requests.lock().unwrap().len(), 0);
    assert_eq!(reply.reply_text, "Prompt generation superseded.");
    assert_eq!(
        reply.extra.get("systemTask"),
        Some(&json!("generate_agent_prompt"))
    );
    assert_eq!(reply.extra.get("agentId"), Some(&json!("bot-sup")));
    assert_eq!(reply.extra.get("superseded"), Some(&json!(true)));
    assert_eq!(
        store.get("owner-1", "bot-sup").await.unwrap().body,
        "manual winner"
    );
}

#[tokio::test]
async fn background_generation_superseded_mid_turn_returns_superseded_without_error() {
    let store = AgentPromptStore::memory(tessera::keys::Keys::with_prefix("bg-mid-sup:"));
    store
        .start_generation(
            "owner-1",
            "bot-mid-sup",
            0,
            "m-bg-mid",
            None,
            now_epoch_ms(),
            PROMPT_GENERATION_STALE_MS,
        )
        .await
        .unwrap();
    let store_in_script = store.clone();
    let script: ScriptFn = Arc::new(move |_, _| {
        // Simulate a concurrent manual save winning mid-flight.
        let store_clone = store_in_script.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                store_clone
                    .set_by_user("owner-1", "bot-mid-sup", "manual mid-turn", 0, 2_000)
                    .await
                    .unwrap();
            });
        })
        .join()
        .unwrap();
        text_reply("No tool call.")
    });
    let (base_url, _requests) = start_scripted_llm(script).await;
    let env = validate_envelope(
        &bg_envelope("m-bg-mid", "bot-mid-sup"),
        &[InferenceRoute::openrouter("operator/default")],
    )
    .unwrap();
    let reply = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_agent_prompts(store.clone())
    .respond(
        &env,
        LoadedContext::empty(ContextKey::new("owner-1", "sys:prompt-gen:bot-mid-sup")),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("mid-turn superseded run delivers superseded instead of failed");

    assert_eq!(reply.extra.get("superseded"), Some(&json!(true)));
    let stored = store.get("owner-1", "bot-mid-sup").await.unwrap();
    assert_eq!(stored.body, "manual mid-turn");
    assert_eq!(stored.last_generation_error, None);
}

#[tokio::test]
async fn direct_chat_does_not_arm_setup_while_fresh_generation_is_pending() {
    let script: ScriptFn = Arc::new(|_, _| text_reply("ok"));
    let (base_url, requests) = start_scripted_llm(script).await;
    let store = AgentPromptStore::memory(tessera::keys::Keys::with_prefix("bg-guard:"));
    let now = now_epoch_ms();
    store
        .start_generation(
            "owner-1",
            "bot-fresh",
            0,
            "m-fresh",
            None,
            now,
            PROMPT_GENERATION_STALE_MS,
        )
        .await
        .unwrap();
    store
        .start_generation(
            "owner-1",
            "bot-stale",
            0,
            "m-stale",
            None,
            now.saturating_sub(PROMPT_GENERATION_STALE_MS + 1_000),
            PROMPT_GENERATION_STALE_MS,
        )
        .await
        .unwrap();

    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_agent_prompts(store);

    for (gen_id, agent_id) in [("m-chat-fresh", "bot-fresh"), ("m-chat-stale", "bot-stale")] {
        let env = validate_envelope(
            &json!({
                "v": 1, "userId": "owner-1", "interfaceId": "web",
                "agentId": agent_id, "allowAgentPromptSetup": true,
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
                LoadedContext::default(),
                support::test_stream(false).await.emitter(),
                None,
                CancellationToken::new(),
            )
            .await
            .expect("chat turn delivers");
    }

    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2);
    // Fresh pending generation keeps direct-chat setup unarmed.
    assert!(!offered_tool_names(&reqs[0]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));
    assert!(
        !reqs[0]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| content_text(m).contains(AGENT_PROMPT_SETUP_GUIDANCE))
    );
    // Stale pending generation lets direct-chat setup arm again.
    assert!(offered_tool_names(&reqs[1]).contains(&SET_AGENT_PROMPT_TOOL_NAME.to_owned()));
    assert!(
        reqs[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| content_text(m).contains(AGENT_PROMPT_SETUP_GUIDANCE))
    );
}

#[tokio::test]
async fn background_generation_injects_mid_flight_steering() {
    let keys = tessera::keys::Keys::with_prefix("bg-steer:");
    let (redis, redis_state, redis_task) = start_fake_redis_with_steering().await;
    let gen_id = "m-bg-steer";
    let record_key = keys.generation_record(gen_id);
    let redis_state_in_script = Arc::clone(&redis_state);

    let script: ScriptFn = Arc::new(move |idx, _body| match idx {
        // Trigger a validation error so the tool loop executes a second round after steering drains.
        0 => {
            let entry = json!({
                "steeringId": "steer-1",
                "text": "Make it extra concise."
            })
            .to_string();
            redis_state_in_script
                .lock()
                .unwrap()
                .entry(record_key.clone())
                .or_default()
                .insert("steeringJson".into(), json!([entry]).to_string());
            tool_call_reply(
                "call_bg_bad",
                SET_AGENT_PROMPT_TOOL_NAME,
                &json!({ "prompt": "   " }),
            )
        }
        1 => tool_call_reply(
            "call_bg_good",
            SET_AGENT_PROMPT_TOOL_NAME,
            &json!({ "prompt": "You are Nova. Be extra concise." }),
        ),
        _ => text_reply("Done."),
    });
    let (base_url, requests) = start_scripted_llm(script).await;
    let store = AgentPromptStore::memory(keys.clone());
    store
        .start_generation(
            "owner-1",
            "bot-steer",
            0,
            gen_id,
            None,
            now_epoch_ms(),
            PROMPT_GENERATION_STALE_MS,
        )
        .await
        .unwrap();

    let env = validate_envelope(
        &bg_envelope(gen_id, "bot-steer"),
        &[InferenceRoute::openrouter("operator/default")],
    )
    .unwrap();
    let reply = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
    .with_agent_prompts(store.clone())
    .with_steering(SteeringDeps {
        redis,
        keys,
        knobs: SteeringKnobs::default(),
    })
    .respond(
        &env,
        LoadedContext::empty(ContextKey::new("owner-1", "sys:prompt-gen:bot-steer")),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("steered generation delivers");
    redis_task.abort();

    let reqs = requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 3);
    let msgs1 = reqs[1]["messages"].as_array().unwrap();
    assert!(
        msgs1
            .iter()
            .any(|m| content_text(m).contains("[caller steering] Make it extra concise.")),
        "mid-flight steering must inject before next model request: {msgs1:?}"
    );
    assert_eq!(
        reply.extra.get("steering"),
        Some(&json!({"applied": ["steer-1"]}))
    );
    assert_eq!(
        store.get("owner-1", "bot-steer").await.unwrap().body,
        "You are Nova. Be extra concise."
    );
}
