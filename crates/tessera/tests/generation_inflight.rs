//! In-flight compaction at the loop seam: an over-threshold transcript
//! compacts older rounds mid-turn. Hermetic: the mock model stands in for
//! OpenRouter. The pure prefix/validity tables live as unit tests in
//! `tessera::generation::inflight`.

mod support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use support::mock_openai;
use tessera::generation::{
    BetweenTurns, Effort, GenSpec, Generator, OpenRouterConfig, ProviderRouting, RouteService,
    ToolCall, ToolExecutor, ToolOutcome, ToolSpec, inflight::COMPACTION_MARKER,
};

fn generator(base_url: String) -> Generator {
    Generator::openrouter(OpenRouterConfig::new("sk-or-test").with_base_url(base_url))
}

fn spec(model: &str) -> GenSpec {
    GenSpec {
        service: RouteService::OpenRouter,
        model: model.into(),
        messages: vec![],
        prompt: "go".into(),
        prompt_parts: Vec::new(),
        temperature: Some(0.9),
        max_output_tokens: Some(3500),
        effort: Some(Effort::High),
        routing: ProviderRouting::default(),
        idle: Duration::from_secs(35),
        session_id: None,
        cache_anchors: None,
    }
}

struct Counting {
    count: Arc<AtomicUsize>,
}

impl ToolExecutor for Counting {
    async fn execute(&self, call: &ToolCall) -> ToolOutcome {
        self.count.fetch_add(1, Ordering::SeqCst);
        ToolOutcome::ok(format!("ran:{}", call.name))
    }
}

struct NoBoundary;

impl BetweenTurns for NoBoundary {
    async fn between_turns(&mut self) -> Vec<tessera::generation::Turn> {
        Vec::new()
    }
}

/// Two answered rounds over a tiny threshold compact the first round: the
/// summary request runs beside tool execution, and the next loop request
/// carries the marker instead of the replayed round.
#[tokio::test]
async fn an_over_threshold_transcript_compacts_older_rounds_mid_loop() {
    let server = mock_openai::start().await;
    let count = Arc::new(AtomicUsize::new(0));
    let outcome = generator(server.base_url.clone())
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/calls-twice-then-answer"),
                tools: &[ToolSpec {
                    name: "lookup".into(),
                    description: "look things up".into(),
                    parameters: serde_json::json!({"type": "object"}),
                }],
                executor: &Counting {
                    count: count.clone(),
                },
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,
                    max_steps: 17,
                    compaction_enabled: true,
                    compaction_token_threshold: 1,
                    compaction_keep_messages: 2,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },
                boundary: None::<&mut NoBoundary>,
                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.text, "Done twice.");
    assert_eq!(count.load(Ordering::SeqCst), 2, "both rounds executed");

    let bodies: Vec<serde_json::Value> = server.recorded.bodies().await;
    // Request 1 calls, request 2 calls, the summary request runs, then the
    // terminal request carries the compacted history.
    assert!(bodies.len() >= 4, "summary request rides along: {bodies:?}");
    let last = bodies.last().expect("a terminal request ran");
    let carried = serde_json::to_string(&last["messages"]).unwrap();
    assert!(
        carried.contains(COMPACTION_MARKER.trim()),
        "the terminal request carries the summary: {carried}"
    );
    assert!(
        !carried.contains("call_1"),
        "the compacted round leaves the request: {carried}"
    );
    assert!(
        carried.contains("call_2"),
        "the active round still replays: {carried}"
    );
}

/// Compaction off leaves the replayed rounds untouched.
#[tokio::test]
async fn a_gated_check_leaves_history_untouched() {
    let server = mock_openai::start().await;
    let count = Arc::new(AtomicUsize::new(0));
    generator(server.base_url.clone())
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/calls-twice-then-answer"),
                tools: &[ToolSpec {
                    name: "lookup".into(),
                    description: "look things up".into(),
                    parameters: serde_json::json!({"type": "object"}),
                }],
                executor: &Counting {
                    count: count.clone(),
                },
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,
                    max_steps: 17,
                    compaction_enabled: false,
                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },
                boundary: None::<&mut NoBoundary>,
                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop delivers");
    let bodies: Vec<serde_json::Value> = server.recorded.bodies().await;
    assert_eq!(bodies.len(), 3, "no summary request runs: {bodies:?}");
    let carried = serde_json::to_string(&bodies.last().unwrap()["messages"]).unwrap();
    assert!(carried.contains("call_1"), "both rounds replay: {carried}");
}
