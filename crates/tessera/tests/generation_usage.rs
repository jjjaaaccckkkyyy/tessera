//! T8: the production responder records every executed leg on the usage
//! ledger, so a delivered outcome can carry its settled total. Hermetic:
//! the memory ledger stands in for Redis; the production path is the real
//! `GenerationResponder` against the mock model.

mod support;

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
        recursion_limit: 17,
        has_openrouter_key: true,
    }
}

fn envelope(wire: Value) -> tessera::envelope::Envelope {
    validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap()
}

fn base(message_id: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-t8", "agentName": "Atlas", "interfaceId": "web",
        "messageText": "hello there", "messageId": message_id,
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
        .respond(&envelope(base("m-usage")), CancellationToken::new())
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
        .respond(&envelope(base("m-no-ledger")), CancellationToken::new())
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");
    assert!(
        !reply.extra.contains_key("usage"),
        "the responder never fabricates a usage field: {reply:?}"
    );
}

fn failing(message_id: &str, model: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-t8", "agentName": "Atlas", "interfaceId": "web",
        "messageText": "hello there", "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": model}],
    })
}

/// U5: a failed leg is a step that reported no frame, so its tokens stay out
/// of the ledger. The empty reply carries usage frames on the wire, but the
/// generation failed; recording its token fields would let a total with no
/// reply behind it slip onto a delivered callback.
#[tokio::test]
async fn a_frameless_failed_leg_counts_as_missing_not_billed() {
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
        None,
        "the failed leg stays unreportable instead of billing its wire frames"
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
        "messageText": "hello there", "messageId": "m-fallback",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": "mock/http-500"}, {"service": "openrouter", "model": "mock/direct"}]
    });
    let reply = responder
        .respond(&envelope(wire), CancellationToken::new())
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
