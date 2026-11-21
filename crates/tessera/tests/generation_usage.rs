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
