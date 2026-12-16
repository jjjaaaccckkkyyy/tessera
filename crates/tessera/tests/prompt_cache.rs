//! L1/L2: OpenRouter prefix prompt caching (`cache_control` breakpoints),
//! OpenRouter `session_id` sticky routing (omitted on Isoquant), and chunked
//! Simulator session context eviction (`CONTEXT_EVICTION_CHUNK = 40`).
//! Hermetic: runs against local mock OpenAI/Isoquant servers; no external services.

mod support;

use serde_json::json;
use support::mock_openai;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::{
    Effort, GenerationConfig, Generator, IsoquantConfig, OpenRouterConfig, PromptCacheAnchors,
    RouteService, apply_prompt_cache_breakpoints, supports_explicit_cache_control,
};
use tessera::simulate::{CONTEXT_EVICTION_CHUNK, SessionMemory};
use tokio_util::sync::CancellationToken;

fn config() -> GenerationConfig {
    GenerationConfig {
        effort_default: Effort::High,
        effort_max: Effort::Max,
        max_output_tokens: 3500,
        temperature: 0.9,
        timeout_ms: 10_000,
        idle_timeout_ms: 5_000,
        total_ceiling_ms: 30_000,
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

#[test]
fn supports_explicit_cache_control_matches_allowlist_and_service_gate() {
    let cases = [
        (
            RouteService::OpenRouter,
            "anthropic/claude-sonnet-4.5",
            true,
        ),
        (RouteService::OpenRouter, "anthropic/claude-opus-4.8", true),
        (RouteService::OpenRouter, "qwen/qwen3-coder-plus", true),
        (RouteService::OpenRouter, "qwen/qwen3.6-plus", true),
        (RouteService::OpenRouter, "openai/gpt-5.6", true),
        (RouteService::OpenRouter, "openai/gpt-5.10", true),
        (RouteService::OpenRouter, "openai/gpt-6", true),
        (RouteService::OpenRouter, "openai/gpt-6.1", true),
        (
            RouteService::OpenRouter,
            "deepseek/deepseek-v4.1-flash-1017",
            false,
        ),
        (
            RouteService::OpenRouter,
            "minimax/minimax-m3.1-flash",
            false,
        ),
        (RouteService::OpenRouter, "qwen/qwen3.5-plus-02-15", false),
        (RouteService::OpenRouter, "openai/gpt-5.2", false),
        (RouteService::OpenRouter, "openai/gpt-5.5", false),
        (RouteService::Isoquant, "anthropic/claude-sonnet-4.5", false),
        (RouteService::Isoquant, "qwen/qwen3-coder-plus", false),
        (RouteService::Isoquant, "openai/gpt-5.6", false),
        (RouteService::Isoquant, "glm-5.3-flash", false),
    ];
    for (service, model, expected) in cases {
        assert_eq!(
            supports_explicit_cache_control(service, model),
            expected,
            "{service:?} {model}"
        );
    }
}

#[test]
fn apply_prompt_cache_breakpoints_marks_global_mind_history_end_and_last_tool() {
    let mut messages = vec![
        json!({"role": "system", "content": "core"}),
        json!({"role": "system", "content": "tools guide"}),
        json!({"role": "system", "content": "dynamic"}),
        json!({"role": "system", "content": "identity"}),
        json!({"role": "user", "content": "prior human"}),
        json!({"role": "assistant", "content": "prior ai"}),
        json!({
            "role": "user",
            "content": [
                {"type": "text", "text": r#"<system-reminder type="ambient">Current time (UTC): 2026-12-16T10:00Z.</system-reminder>"#},
                {"type": "text", "text": "hello"}
            ]
        }),
        json!({"role": "assistant", "content": ""}),
        json!({"role": "tool", "content": "first result"}),
        json!({"role": "assistant", "content": ""}),
        json!({"role": "tool", "content": "second result"}),
        json!({"role": "user", "content": r#"<system-reminder type="runtime-turn-hint">Completed tool turns: 2. Suggested total: 6.</system-reminder>"#}),
    ];
    apply_prompt_cache_breakpoints(
        &mut messages,
        RouteService::OpenRouter,
        "anthropic/claude-sonnet-4.5",
        Some(PromptCacheAnchors {
            global_system_idx: Some(1),
            mind_system_idx: Some(3),
            current_turn_idx: Some(6),
        }),
    );

    // Untouched
    assert_eq!(messages[0]["content"], "core");
    assert_eq!(messages[2]["content"], "dynamic");
    assert_eq!(messages[4]["content"], "prior human");
    assert_eq!(messages[8]["content"], "first result");
    assert!(
        messages[11]["content"].is_string(),
        "transient hint never cached"
    );

    // Breakpoints attached to indices 1 (global), 3 (mind), 5 (history end), 10 (last tool)
    for idx in [1, 3, 5, 10] {
        let parts = messages[idx]["content"]
            .as_array()
            .expect("converted to array");
        assert_eq!(
            parts.last().unwrap()["cache_control"],
            json!({"type": "ephemeral"}),
            "breakpoint missing at idx {idx}"
        );
    }
}

#[tokio::test]
async fn wire_attaches_cache_control_and_session_id_only_when_route_supports_them() {
    let server = mock_openai::start().await;
    let generator = Generator::openrouter(
        OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
    )
    .with_isoquant(IsoquantConfig::new("sk-iq-test", server.base_url.clone()));
    let responder = GenerationResponder::new(generator, config());

    let make_env = |route: InferenceRoute| {
        validate_envelope(
            &json!({
                "v": 1,
                "agentId": "agent-cache",
                "interfaceId": "web",
                "messageText": "hi",
                "messageId": "m-cache-1",
                "triage": {"confidence": 1, "gate": 0.5, "questions": []},
                "queuedAt": "2026-12-16T10:00:00.000Z"
            }),
            &[route],
        )
        .unwrap()
    };

    // 1. OpenRouter Anthropic -> cache_control + session_id
    responder
        .respond(
            &make_env(InferenceRoute::openrouter("anthropic/claude-sonnet-4.5")),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("anthropic succeeds");
    let (_, anthropic_body) = server.recorded.last().await;
    assert_eq!(anthropic_body["session_id"], "agent-cache:web");
    assert!(
        anthropic_body.to_string().contains("\"cache_control\""),
        "anthropic leg should carry cache_control"
    );

    // 2. OpenRouter DeepSeek -> session_id, NO cache_control
    responder
        .respond(
            &make_env(InferenceRoute::openrouter(
                "deepseek/deepseek-v4.1-flash-1017",
            )),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("deepseek succeeds");
    let (_, deepseek_body) = server.recorded.last().await;
    assert_eq!(deepseek_body["session_id"], "agent-cache:web");
    assert!(
        !deepseek_body.to_string().contains("\"cache_control\""),
        "deepseek leg must not carry explicit cache_control"
    );

    // 3. Isoquant -> NEITHER session_id NOR cache_control
    responder
        .respond(
            &make_env(InferenceRoute::isoquant("glm-5.3-flash")),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("isoquant succeeds");
    let (_, iq_body) = server.recorded.last().await;
    assert!(
        iq_body.get("session_id").is_none(),
        "isoquant leg must not carry OpenRouter session_id"
    );
    assert!(
        !iq_body.to_string().contains("\"cache_control\""),
        "isoquant leg must not carry OpenRouter cache_control"
    );
}

#[test]
fn simulator_session_memory_evicts_in_chunks_of_40_messages() {
    assert_eq!(CONTEXT_EVICTION_CHUNK, 40);
    let mut mem = SessionMemory::default();
    for i in 0..100 {
        mem.record(format!("u{i}"), format!("a{i}"));
    }
    assert_eq!(mem.len(), 100);
    assert_eq!(mem.exchanges()[0].1, "u0");

    // Turn 101 pushes past CONTEXT_MESSAGE_CAP (200) -> drops 40 messages (20 turns)
    mem.record("u100".into(), "a100".into());
    assert_eq!(mem.len(), 81);
    assert_eq!(mem.exchanges()[0].1, "u20");

    // Next 19 turns keep the exact same head ("u20") for prefix cache stability!
    for i in 101..120 {
        mem.record(format!("u{i}"), format!("a{i}"));
    }
    assert_eq!(mem.len(), 100);
    assert_eq!(mem.exchanges()[0].1, "u20");
}
