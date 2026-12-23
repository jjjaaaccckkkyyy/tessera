//! L1: fallback legs resume executed tool history instead of restarting
//! from the original messages. Hermetic: the mock model stands in for
//! OpenRouter, a stub HTTP server stands in for Brave; the production path
//! is the real `GenerationResponder` with the real tool loop and search ring.

use crate::support;

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use axum::{Json, Router, routing::get};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use support::mock_openai;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::{Effort, GenerationConfig};

fn config() -> GenerationConfig {
    GenerationConfig {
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
    }
}

fn envelope(wire: Value) -> tessera::envelope::Envelope {
    validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap()
}

/// A stub Brave endpoint: counts snippet-search hits and answers one hit, so
/// the test observes exactly how many times the ring executed.
async fn start_brave_stub(hits: Arc<AtomicUsize>) -> String {
    let app = Router::new().route(
        "/res/v1/web/search",
        get(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                Json(json!({
                    "web": {"results": [{
                        "url": "https://example.com/mars",
                        "title": "Mars news",
                        "description": "fresh sample-return news",
                    }]}
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn search_config(brave_base_url: String) -> tessera::generation::SearchConfig {
    tessera::generation::SearchConfig {
        tool_timeout_ms: 5_000,
        top_result_count: 5,
        provider_allowlist: vec!["brave".into()],
        content_gate: false,
        content_token_ceiling: None,
        brave_api_key: Some("brave-key".into()),
        brave_base_url,
        exa_api_key: None,
        exa_base_url: "https://api.exa.ai".into(),
        firecrawl_api_key: None,
        firecrawl_base_url: "https://api.firecrawl.dev".into(),
        octen_api_key: None,
        octen_base_url: "https://api.octen.ai".into(),
    }
}

#[tokio::test]
async fn a_retryable_failure_mid_loop_resumes_history_on_the_next_route() {
    let server = mock_openai::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let brave_base_url = start_brave_stub(hits.clone()).await;
    let wire = json!({
        "v": 1, "agentId": "agent-l1", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "what is new on Mars", "generationId": "m-fallback",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [
            {"service": "openrouter", "model": "mock/flaky-search"},
            {"service": "openrouter", "model": "mock/history-aware"},
        ],
        "search": {"provider": ["brave"]},
    });
    let reply = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_search(search_config(brave_base_url))
    .respond(
        &envelope(wire),
        tessera::context::LoadedContext::default(),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("the fallback leg delivers");
    assert_eq!(reply.reply_text, "Recovered with history.");
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "the executed search runs once: the fallback leg resumes its result instead of re-executing"
    );
    let bodies = server.recorded.bodies().await;
    let aware = bodies
        .iter()
        .find(|body| body["model"] == "mock/history-aware")
        .expect("the fallback route ran");
    assert!(
        aware["messages"]
            .as_array()
            .is_some_and(|messages| { messages.iter().any(|message| message["role"] == "tool") }),
        "the fallback leg sees the prior tool round: {aware}"
    );
    let tools = reply.extra.get("tools").expect("executed calls report");
    assert_eq!(tools.as_array().map(Vec::len), Some(1));
    let report = &tools[0];
    assert_eq!(report.get("tool"), Some(&json!("web_search")));
    assert_eq!(report.get("ok"), Some(&json!(true)));
    assert!(
        report
            .get("latencyMs")
            .is_some_and(|latency| latency.is_u64()),
        "the carried report names the executed call with its latency: {reply:?}"
    );
}
