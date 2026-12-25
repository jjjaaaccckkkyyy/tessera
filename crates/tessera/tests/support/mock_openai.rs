//! A hermetic OpenAI-compatible chat-completions server. It records every
//! request and answers by the requested model id:
//!
//! - `mock/silent`: one reasoning delta, then holds the connection open.
//! - `mock/keepalive`: one text delta, then SSE keepalive comments forever.
//! - `mock/empty-frames`: one text delta, then empty-delta data frames forever.
//! - `mock/tool-call-frames`: one tool call with arguments streamed in fragments.
//! - `mock/trickle`: text deltas spaced 150 ms apart with keepalive comments
//!   between them, then a normal finish.
//! - `mock/http-500`, `mock/http-400`: an error status instead of a stream.
//! - anything else: reasoning "Let me think.", text "Hello world", usage, `[DONE]`.

#![allow(dead_code)]

use std::{convert::Infallible, net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::Mutex;

pub const KEEPALIVE: &[u8] = b": OPENROUTER PROCESSING\n\n";

#[derive(Clone, Default)]
pub struct Recorded(Arc<Mutex<Vec<(HeaderMap, Value)>>>);

impl Recorded {
    pub async fn bodies(&self) -> Vec<Value> {
        self.0.lock().await.iter().map(|(_, b)| b.clone()).collect()
    }

    pub async fn last(&self) -> (HeaderMap, Value) {
        self.0
            .lock()
            .await
            .last()
            .cloned()
            .expect("a request was recorded")
    }
}

pub struct MockServer {
    pub base_url: String,
    pub recorded: Recorded,
}

pub async fn start() -> MockServer {
    super::init_test_logging();
    let recorded = Recorded::default();
    let app = Router::new()
        .route("/chat/completions", post(chat))
        .route("/page", get(page))
        .with_state(recorded.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    MockServer {
        base_url: format!("http://{addr}"),
        recorded,
    }
}

/// A stable fetch target the mock serves itself: the fetch-then-answer
/// model points `web_fetch` here, so the outlet report pins real chain
/// telemetry without an external page.
async fn page() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain")],
        "the mock page body",
    )
}

fn chunk(delta: Value, finish: Option<&str>) -> Bytes {
    sse(&json!({
        "id": "gen-mock-1",
        "object": "chat.completion.chunk",
        "created": 1_763_600_000,
        "model": "mock",
        "provider": "MockProvider",
        "choices": [{ "index": 0, "delta": delta, "finish_reason": finish }]
    }))
}

fn usage() -> Bytes {
    sse(&json!({
        "id": "gen-mock-1",
        "object": "chat.completion.chunk",
        "created": 1_763_600_000,
        "model": "mock",
        "provider": "MockProvider",
        "choices": [],
        "usage": {
            "prompt_tokens": 42, "completion_tokens": 7, "total_tokens": 49,
            "completion_tokens_details": { "reasoning_tokens": 3 },
            "cost": 0.000123
        }
    }))
}

/// A usage frame with no provider cost: Isoquant legs estimate from the
/// operator pricing and mark the step estimated.
fn usage_without_cost() -> Bytes {
    sse(&json!({
        "id": "gen-mock-1",
        "object": "chat.completion.chunk",
        "created": 1_763_600_000,
        "model": "mock",
        "provider": "MockProvider",
        "choices": [],
        "usage": {
            "prompt_tokens": 42, "completion_tokens": 7, "total_tokens": 49,
            "completion_tokens_details": { "reasoning_tokens": 3 }
        }
    }))
}

fn sse(v: &Value) -> Bytes {
    Bytes::from(format!("data: {v}\n\n"))
}

fn text(t: &str) -> Bytes {
    chunk(json!({ "content": t }), None)
}

/// One complete text turn plus finish and usage frames, for canned semantic
/// outputs (compaction summaries).
fn sse_text(t: &str) -> Response {
    sse_string(t.to_owned())
}

/// Owned variant: the stream outlives the call.
fn sse_string(t: String) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        Body::from_stream(async_stream::stream! {
            yield Ok::<Bytes, Infallible>(text(&t));
            for f in finish() {
                yield Ok(f);
            }
        }),
    )
        .into_response()
}

fn finish() -> Vec<Bytes> {
    vec![
        chunk(json!({}), Some("stop")),
        usage(),
        Bytes::from_static(b"data: [DONE]\n\n"),
    ]
}

async fn chat(
    State(rec): State<Recorded>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    // The self-fetch model builds its page URL from the Host the test
    // reached, before the headers move into the recording.
    let host = headers
        .get("host")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("127.0.0.1:9")
        .to_owned();
    rec.0.lock().await.push((headers, body.clone()));
    let model = body["model"].as_str().unwrap_or_default().to_owned();
    match model.as_str() {
        "mock/http-500" => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "upstream exploded").into_response();
        }
        "mock/http-400" => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": {"message": "bad request", "code": 400}})),
            )
                .into_response();
        }
        "mock/compact-malformed" => {
            return sse_text("the story so far, in plain prose with no JSON envelope");
        }
        "mock/compact" => {
            return sse_text(
                r#"{"summary": "the folded story so far: bridges, then more bridges"}"#,
            );
        }
        _ => {}
    }
    if model == "mock/flaky-search" {
        // A fallback probe: the first request emits a `web_search` call, every
        // later request for this model fails retryably.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return (StatusCode::INTERNAL_SERVER_ERROR, "upstream exploded").into_response();
        }
        let arguments =
            serde_json::json!({ "query": "recent Mars sample return news" }).to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "web_search", "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/history-aware" {
        // Answers text only when the request already carries executed tool
        // history; otherwise emits a fresh `web_search` call. A fallback leg
        // that resumes history answers at once; a leg restarted from scratch
        // re-executes the search.
        let has_tool_history = rec.0.lock().await.iter().any(|(_, body)| {
            body.get("messages")
                .and_then(|messages| messages.as_array())
                .is_some_and(|messages| {
                    messages.iter().any(|message| {
                        message.get("role").and_then(|role| role.as_str()) == Some("tool")
                    })
                })
        });
        if has_tool_history {
            return sse_text("Recovered with history.");
        }
        let arguments =
            serde_json::json!({ "query": "recent Mars sample return news" }).to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "web_search", "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/calls-twice-then-answer" {
        // Two tool rounds in miniature: the first two requests each emit one
        // `lookup` call, every later request answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 2 {
            return sse_text("Done twice.");
        }
        let call_id = format!("call_{seen}");
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": call_id,
                        "type": "function",
                        "function": {"name": "lookup", "arguments": "{}"},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/mcp-report-then-answer" {
        // An MCP-only round in miniature: the first request pairs a bound
        // working tool with an explicit `report_plan` line, every later
        // request answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Reported and done.");
        }
        let work = serde_json::json!({"input": "triage"}).to_string();
        let line = serde_json::json!({"text": "triaging the inbox now"}).to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "mcp_widget", "arguments": work},
                    }, {
                        "index": 1,
                        "id": "call_2",
                        "type": "function",
                        "function": {"name": "report_plan", "arguments": line},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }

    if model == "mock/report-then-answer" {
        // A working-line round in miniature: the first request emits a
        // `report_plan` call, every later request answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Reported and done.");
        }
        let arguments = serde_json::json!({ "text": "triaging the inbox now" }).to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "report_plan", "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/cached" {
        // A cached turn: the usage frame reports cached input tokens, which
        // the ledger must carry into the settled total.
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({"role":"assistant","content":"served from cache"}), None));
                yield Ok(chunk(json!({}), Some("stop")));
                yield Ok(sse(&json!({
                    "id": "gen-mock-1",
                    "object": "chat.completion.chunk",
                    "created": 1_763_600_000,
                    "model": "mock",
                    "provider": "MockProvider",
                    "choices": [],
                    "usage": {
                        "prompt_tokens": 42, "completion_tokens": 7, "total_tokens": 49,
                        "prompt_tokens_details": {"cached_tokens": 17},
                        "completion_tokens_details": {"reasoning_tokens": 3},
                        "cost": 0.000123
                    }
                })));
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/two-calls-then-answer" {
        // A two-call batch in miniature: the first request emits two `lookup`
        // calls, every later request answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Both lookups done.");
        }
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": "{}"},
                    }, {
                        "index": 1,
                        "id": "call_2",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": "{}"},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/length" {
        let frames = vec![
            text("Incomplete summary"),
            chunk(json!({}), Some("length")),
            usage(),
            Bytes::from_static(b"data: [DONE]\n\n"),
        ];
        return (
            [(header::CONTENT_TYPE, "text/event-stream")],
            Body::from_stream(futures::stream::iter(
                frames.into_iter().map(Ok::<_, Infallible>),
            )),
        )
            .into_response();
    }
    if model == "mock/length-with-calls" {
        // A terminal turn in miniature: truncated text plus a tool call, cut
        // off with finish `length`. The loop must answer the text and run
        // none of the calls.
        let arguments = serde_json::json!({ "lookup": "x" }).to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(text("Partial answer, cut short"));
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("length")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/register-then-answer" {
        // A first batch in miniature: the first request registers the
        // working line and searches in one batch, every later request
        // answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Done, everything triaged.");
        }
        let arguments = serde_json::json!({
            "description": "triage the inbox, then report back",
            "estimatedTurns": 6,
        })
        .to_string();
        let search = serde_json::json!({
            "query": "recent Mars sample return news",
        })
        .to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "register_task", "arguments": arguments},
                    }, {
                        "index": 1,
                        "id": "call_2",
                        "type": "function",
                        "function": {"name": "web_search", "arguments": search},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/search-then-answer" {
        // A search push in miniature: the first request emits a `web_search`
        // call, every later request answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Searched and done.");
        }
        let arguments = serde_json::json!({
            "query": "recent Mars sample return news",
        })
        .to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "web_search", "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/fetch-then-answer" {
        // A fetch push in miniature: the first request emits a `web_fetch`
        // call, every later request answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Fetched and done.");
        }
        let arguments = serde_json::json!({
            "method": "GET",
            "url": "http://127.0.0.1:9/unreachable",
            "workingLines": "read the page",
        })
        .to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "web_fetch", "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/fetch-self-then-answer" {
        // Like `mock/fetch-then-answer`, but the fetched URL is this same
        // mock server, so the call succeeds and the report pins the chain
        // counts, bytes, and status.
        let arguments = serde_json::json!({
            "method": "GET",
            "url": format!("http://{host}/page"),
            "workingLines": "read the page",
        })
        .to_string();
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Fetched and done.");
        }
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "web_fetch", "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/register-and-search-then-answer" {
        // A first batch in miniature: the first request registers the working
        // line and searches in one batch, every later request answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Registered, searched, and done.");
        }
        let registration = serde_json::json!({
            "description": "triage the inbox, then report back",
            "estimatedTurns": 6,
        })
        .to_string();
        let search = serde_json::json!({
            "query": "recent Mars sample return news",
        })
        .to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "register_task", "arguments": registration},
                    }, {
                        "index": 1,
                        "id": "call_2",
                        "type": "function",
                        "function": {"name": "web_search", "arguments": search},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }
    if model == "mock/steer-then-answer" {
        // A mid-generation steering probe: the first turn holds its tool
        // call briefly so the test can steer while it is in flight, then
        // every later turn answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Steered and done.");
        }
        let arguments = serde_json::json!({
            "description": "triage the inbox, then report back",
            "estimatedTurns": 6,
        })
        .to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                // The in-flight window the test steers through: far above
                // poll latency, far below the idle watchdog.
                tokio::time::sleep(Duration::from_secs(1)).await;
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "register_task", "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }

    if model == "mock/gate-probe" {
        // First-batch gate coverage in one run: request one carries a
        // registration plus substantive work, request two re-registers
        // after acceptance, request three works unregistered-accepted,
        // later requests answer text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 3 {
            return sse_text("Gated and done.");
        }
        let registration = serde_json::json!({
            "description": "triage the inbox, then report back",
            "estimatedTurns": 6,
        })
        .to_string();
        let search = serde_json::json!({
            "query": "recent Mars sample return news",
        })
        .to_string();
        let batch = if seen == 1 {
            vec![
                ("call_1", "register_task", registration),
                ("call_2", "web_search", search),
            ]
        } else if seen == 2 {
            vec![("call_3", "register_task", registration)]
        } else {
            vec![("call_4", "web_search", search.clone())]
        };
        let calls: Vec<serde_json::Value> = batch
            .into_iter()
            .enumerate()
            .map(|(index, (id, name, arguments))| {
                json!({
                    "index": index,
                    "id": id,
                    "type": "function",
                    "function": {"name": name, "arguments": arguments},
                })
            })
            .collect();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": calls,
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }

    if model == "mock/register-only-then-tool-then-answer" {
        // Turn 1 emits a lone register_task; Turn 2 calls web_search;
        // Turn 3 answers text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 2 {
            return sse_text("Registered then searched.");
        }
        let (name, arguments) = if seen == 1 {
            (
                "register_task",
                serde_json::json!({
                    "description": "triage the inbox, then report back",
                    "estimatedTurns": 6,
                })
                .to_string(),
            )
        } else {
            (
                "web_search",
                serde_json::json!({"query": "recent Mars sample return news"}).to_string(),
            )
        };
        let call_id = if seen == 1 { "call_1" } else { "call_2" };
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": call_id,
                        "type": "function",
                        "function": {"name": name, "arguments": arguments},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }

    if model == "mock/register-search-hold-then-answer" {
        // G6 in miniature: request one registers the working line and
        // searches in one batch, holding the batch in flight; later
        // requests answer text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Searched and revised.");
        }
        let registration = serde_json::json!({
            "description": "triage the inbox, then report back",
            "estimatedTurns": 6,
        })
        .to_string();
        let search = serde_json::json!({
            "query": "recent Mars sample return news",
        })
        .to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                // The in-flight window the test steers through: far above
                // poll latency, far below the idle watchdog.
                tokio::time::sleep(Duration::from_secs(1)).await;
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "register_task", "arguments": registration},
                    }, {
                        "index": 1,
                        "id": "call_2",
                        "type": "function",
                        "function": {"name": "web_search", "arguments": search},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }

    if model == "mock/register-only-then-answer" || model == "mock/register-only-empty-then-answer"
    {
        // Registration-only coverage: the first request carries a lone
        // valid registration, with or without answer text. Both variants
        // continue with tools still bound on the second request and then
        // answer text.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Recovered and done.");
        }
        let registration = serde_json::json!({
            "description": "triage the inbox, then report back",
            "estimatedTurns": 6,
        })
        .to_string();
        let text = if model == "mock/register-only-then-answer" {
            "Registering first."
        } else {
            ""
        };
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "content": text,
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "register_task", "arguments": registration},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }

    if model == "mock/no-cost" {
        // The default text stream with a costless usage frame, for Isoquant
        // cost-estimation coverage.
        let stream = async_stream::stream! {
            let mut frames = vec![
                Bytes::from_static(KEEPALIVE),
                chunk(json!({"role":"assistant","content":"","reasoning":"Let me "}), None),
                chunk(json!({"content":"","reasoning":"think."}), None),
                text("Hello"),
                text(" world"),
            ];
            frames.extend([chunk(json!({}), Some("stop")), usage_without_cost(), Bytes::from_static(b"data: [DONE]\n\n")]);
            for f in frames {
                tokio::time::sleep(Duration::from_millis(5)).await;
                yield Ok::<Bytes, Infallible>(f);
            }
        };
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(stream),
        )
            .into_response();
    }

    if model == "mock/reason-call-then-answer" {
        // An Isoquant-shaped round: the first request pairs reasoning with
        // a `lookup` call, every later request answers text. The second
        // request must replay the reasoning as `reasoning_content`.
        let seen = rec
            .0
            .lock()
            .await
            .iter()
            .filter(|(_, body)| body["model"] == model)
            .count();
        if seen > 1 {
            return sse_text("Reasoned and done.");
        }
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({"role":"assistant","content":"","reasoning":"Let me think."}), None));
                yield Ok::<Bytes, Infallible>(chunk(json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": "{}"},
                    }],
                }), None));
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }

    if model == "mock/empty-reply" {
        // A completed turn with no usable text: usage only, then done.
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(async_stream::stream! {
                yield Ok::<Bytes, Infallible>(chunk(json!({}), Some("stop")));
                yield Ok(usage());
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }),
        )
            .into_response();
    }

    let stream = async_stream::stream! {
        match model.as_str() {
            "mock/silent" => {
                yield Ok::<Bytes, Infallible>(chunk(json!({"role":"assistant","content":"","reasoning":"hmm"}), None));
                tokio::time::sleep(Duration::from_secs(3600)).await;
            }
            "mock/keepalive" => {
                yield Ok(text("Hel"));
                loop {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    yield Ok(Bytes::from_static(KEEPALIVE));
                }
            }
            "mock/empty-frames" => {
                yield Ok(text("Hel"));
                loop {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    yield Ok(chunk(json!({}), None));
                }
            }
            "mock/tool-call-frames" => {
                yield Ok(chunk(json!({"tool_calls": [{
                    "index": 0, "id": "call_1", "type": "function",
                    "function": {"name": "lookup", "arguments": ""}
                }]}), None));
                for fragment in [r#"{"query":""#, "a", "b", "c", "d", "e", r#""}"#] {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let call = json!({"index": 0, "function": {"arguments": fragment}});
                    yield Ok(chunk(json!({"tool_calls": [call]}), None));
                }
                yield Ok(chunk(json!({}), Some("tool_calls")));
                yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
            }
            "mock/trickle" => {
                for t in ["a", "b", "c", "d", "e", "f", "g", "h"] {
                    yield Ok(text(t));
                    for _ in 0..3 {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        yield Ok(Bytes::from_static(KEEPALIVE));
                    }
                }
                for f in finish() {
                    yield Ok(f);
                }
            }
            _ => {
                let mut frames = vec![
                    Bytes::from_static(KEEPALIVE),
                    chunk(json!({"role":"assistant","content":"","reasoning":"Let me "}), None),
                    chunk(json!({"content":"","reasoning":"think."}), None),
                    text("Hello"),
                    text(" world"),
                ];
                frames.extend(finish());
                for f in frames {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    yield Ok(f);
                }
            }
        }
    };
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        Body::from_stream(stream),
    )
        .into_response()
}
