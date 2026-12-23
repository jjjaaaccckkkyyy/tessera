//! T8: the production responder records every executed leg on the usage
//! ledger, so a delivered outcome can carry its settled total. Hermetic:
//! the memory ledger stands in for Redis; the production path is the real
//! `GenerationResponder` against the mock model.

use crate::support;

use serde_json::{Value, json};
use support::mock_openai;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::{Effort, GenerationConfig};
use tessera::usage::{UsageLedger, UsageTotal};
use tokio_util::sync::CancellationToken;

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

fn base(generation_id: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-t8", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "hello there", "generationId": generation_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
    })
}

#[tokio::test]
async fn a_delivered_turn_records_its_billed_step_on_the_production_path() {
    let server = mock_openai::start().await;
    let ledger = UsageLedger::memory();
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_usage(ledger.clone());
    let reply = responder
        .respond(
            &envelope(base("m-usage")),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");
    assert_eq!(
        ledger.read_total("m-usage").await,
        Some(UsageTotal {
            input_tokens: 42,
            output_tokens: 7,
            total_tokens: 49,
            cost_usd: Some(123_000.0 / 1_000_000_000.0),
            cached_input_tokens: None,
            cost_estimated: None,
        }),
        "the executed leg recorded its terminal-turn frame"
    );
}

#[tokio::test]
async fn without_a_ledger_nothing_records_and_generation_still_delivers() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    );
    let reply = responder
        .respond(
            &envelope(base("m-no-ledger")),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");
    assert!(
        !reply.extra.contains_key("usage"),
        "the responder never fabricates a usage field: {reply:?}"
    );
}

fn failing(generation_id: &str, model: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-t8", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "hello there", "generationId": generation_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": model}],
    })
}

/// U5: the empty-reply failure is post-hoc — the step completed and
/// reported its frame, so the ledger keeps the billed step. The failed
/// callback itself carries no usage; only delivered outcomes do.
#[tokio::test]
async fn a_completed_step_bills_despite_the_post_hoc_failure() {
    let server = mock_openai::start().await;
    let ledger = UsageLedger::memory();
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_usage(ledger.clone());
    let Err(error) = responder
        .respond(
            &envelope(failing("m-empty", "mock/empty-reply")),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
    else {
        panic!("an empty reply fails the attempt");
    };
    assert!(
        !error.is_retryable(),
        "an empty reply is deterministic: {error:?}"
    );
    assert_eq!(
        ledger.read_total("m-empty").await,
        Some(UsageTotal {
            input_tokens: 42,
            output_tokens: 7,
            total_tokens: 49,
            cost_usd: Some(123_000.0 / 1_000_000_000.0),
            cached_input_tokens: None,
            cost_estimated: None,
        }),
        "the completed step billed before the post-hoc failure"
    );
}

/// U5: a mid-attempt fallback counts its failed leg as missing. The 500 leg
/// records no frame and the fallback leg records its own; with one missing
/// step the presence rule omits the total, so the delivered outcome carries
/// the surviving leg's tokens nowhere.
#[tokio::test]
async fn a_mid_attempt_fallback_counts_its_failed_leg_as_missing() {
    let server = mock_openai::start().await;
    let ledger = UsageLedger::memory();
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_usage(ledger.clone());
    let wire = json!({
        "v": 1, "agentId": "agent-t8", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "hello there", "generationId": "m-fallback",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": "mock/http-500"}, {"service": "openrouter", "model": "mock/direct"}]
    });
    let reply = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the fallback leg delivers");
    assert_eq!(reply.reply_text, "Hello world");
    assert_eq!(
        ledger.read_total("m-fallback").await,
        None,
        "the failed leg counts as missing, so the total stays omitted"
    );
    assert!(
        !reply.extra.contains_key("usage"),
        "a missing step keeps usage off the delivered callback: {reply:?}"
    );
}

/// L6: provider-cached input tokens ride the terminal-turn frame into the
/// ledger, so the settled callback total names them.
#[tokio::test]
async fn cached_tokens_reach_the_settled_total_on_the_production_path() {
    let server = mock_openai::start().await;
    let ledger = UsageLedger::memory();
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_usage(ledger.clone());
    let reply = responder
        .respond(
            &envelope(failing("m-cached", "mock/cached")),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "served from cache");
    assert_eq!(
        ledger.read_total("m-cached").await,
        Some(UsageTotal {
            input_tokens: 42,
            output_tokens: 7,
            total_tokens: 49,
            cost_usd: Some(123_000.0 / 1_000_000_000.0),
            cached_input_tokens: Some(17),
            cost_estimated: None,
        }),
        "cached tokens ride the frame into the settled total"
    );
}

/// U5b: every model step bills, so a two-turn loop settles the sum of both
/// turns, not just the terminal one.
#[tokio::test]
async fn a_two_turn_loop_settles_the_sum_of_both_steps() {
    let server = mock_openai::start().await;
    let ledger = UsageLedger::memory();
    let mut wire = base("m-multiturn");
    wire["inference"] = json!([{"service": "openrouter", "model": "mock/search-then-answer"}]);
    wire["search"] = json!({"provider": ["brave"]});
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_usage(ledger.clone())
    .with_search(tessera::generation::SearchConfig {
        tool_timeout_ms: 1_000,
        top_result_count: 5,
        provider_allowlist: vec!["brave".into()],
        content_gate: false,
        content_token_ceiling: None,
        brave_api_key: None,
        brave_base_url: "http://127.0.0.1:1".into(),
        exa_api_key: None,
        exa_base_url: "https://api.exa.ai".into(),
        firecrawl_api_key: None,
        firecrawl_base_url: "https://api.firecrawl.dev".into(),
        octen_api_key: None,
        octen_base_url: "https://api.octen.ai".into(),
    });
    let reply = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the loop delivers");
    assert_eq!(reply.reply_text, "Searched and done.");
    assert_eq!(
        ledger.read_total("m-multiturn").await,
        Some(UsageTotal {
            input_tokens: 84,
            output_tokens: 14,
            total_tokens: 98,
            cost_usd: Some(246_000.0 / 1_000_000_000.0),
            cached_input_tokens: None,
            cost_estimated: None,
        }),
        "both model steps bill into the settled total"
    );
}
