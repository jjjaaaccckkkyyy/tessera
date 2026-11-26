//! U2: delivered callbacks carry the tool report — the per-tool outcomes,
//! the tool turn count, and the provider generation id — on the production
//! path. Hermetic: the mock model stands in for OpenRouter.

mod support;

use serde_json::{Value, json};
use support::mock_openai;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::{Effort, GenerationConfig};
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

fn base(message_id: &str, model: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-u2", "agentName": "Atlas", "interfaceId": "web",
        "messageText": "triage everything", "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": model}],
    })
}

fn responder(base_url: &str) -> GenerationResponder {
    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        config(),
    )
}

fn keyless_search() -> tessera::generation::SearchConfig {
    tessera::generation::SearchConfig {
        tool_timeout_ms: 1_000,
        top_result_count: 5,
        provider_allowlist: vec!["brave".into()],
        content_gate: false,
        content_token_ceiling: None,
        brave_api_key: None,
        brave_base_url: "https://api.search.brave.com".into(),
        exa_api_key: None,
        exa_base_url: "https://api.exa.ai".into(),
        firecrawl_api_key: None,
        firecrawl_base_url: "https://api.firecrawl.dev".into(),
        octen_api_key: None,
        octen_base_url: "https://api.octen.ai".into(),
    }
}

#[tokio::test]
async fn a_delivered_tool_turn_carries_the_tool_report() {
    let server = mock_openai::start().await;
    // Keyless search: the web_search call executes through the bound ring
    // and rides an error observation (no key, no network), then the model
    // answers.
    let mut wire = base("m-tools", "mock/search-then-answer");
    wire["search"] = json!({"provider": ["brave"]});
    let reply = responder(&server.base_url)
        .with_search(keyless_search())
        .respond(&envelope(wire), CancellationToken::new())
        .await
        .expect("the tool turn delivers");
    assert_eq!(reply.reply_text, "Searched and done.");
    assert_eq!(
        reply.extra.get("tools"),
        Some(&json!([{"name": "web_search", "ok": false}])),
        "per-tool outcomes ride the delivered outcome: {:?}",
        reply.extra
    );
    assert_eq!(
        reply.extra.get("toolTurns"),
        Some(&json!(1)),
        "the tool turn count rides the delivered outcome: {:?}",
        reply.extra
    );
    assert_eq!(
        reply.extra.get("generationId"),
        Some(&json!("gen-mock-1")),
        "the provider generation id rides the delivered outcome: {:?}",
        reply.extra
    );
}

#[tokio::test]
async fn a_tool_free_delivery_carries_an_empty_report() {
    let server = mock_openai::start().await;
    let reply = responder(&server.base_url)
        .respond(
            &envelope(base("m-plain", "mock/text")),
            CancellationToken::new(),
        )
        .await
        .expect("a plain turn delivers");
    assert_eq!(reply.reply_text, "Hello world");
    assert_eq!(reply.extra.get("tools"), Some(&json!([])));
    assert_eq!(reply.extra.get("toolTurns"), Some(&json!(0)));
    assert_eq!(reply.extra.get("generationId"), Some(&json!("gen-mock-1")));
}

/// A scripted tool that always succeeds, so the loop-level report covers
/// the success path without any service.
struct AlwaysOk;

impl tessera::generation::ToolExecutor for AlwaysOk {
    async fn execute(
        &self,
        call: &tessera::generation::ToolCall,
    ) -> tessera::generation::ToolOutcome {
        tessera::generation::ToolOutcome::ok(format!("ran {}", call.name))
    }
}

/// A boundary that never injects, so the loop-level report runs bare.
struct NoBoundary;

impl tessera::generation::BetweenTurns for NoBoundary {
    async fn between_turns(&mut self) -> Vec<tessera::generation::Turn> {
        Vec::new()
    }
}

#[tokio::test]
async fn a_successful_call_reports_ok_with_its_turn_and_generation() {
    use tessera::generation::Generator;
    let server = mock_openai::start().await;
    let generator = Generator::openrouter(
        tessera::generation::OpenRouterConfig::new("sk-or-test")
            .with_base_url(server.base_url.clone()),
    );
    let spec = tessera::generation::GenSpec {
        model: "mock/register-then-answer".into(),
        messages: vec![],
        prompt: "triage everything".into(),
        temperature: 0.9,
        max_output_tokens: 3500,
        effort: None,
        routing: tessera::generation::ProviderRouting::default(),
        idle: std::time::Duration::from_secs(35),
    };
    let tools = vec![tessera::generation::ToolSpec {
        name: "register_task".into(),
        description: "register".into(),
        parameters: json!({"type": "object"}),
    }];
    let outcome = generator
        .generate_with_tools(
            &spec,
            &tools,
            &AlwaysOk,
            6,
            None::<&mut NoBoundary>,
            &tessera::generation::plan::NoopPlanHook,
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.text, "Done, everything triaged.");
    assert_eq!(outcome.tool_turns, 1);
    assert_eq!(
        outcome.tool_calls,
        vec![tessera::generation::ToolCallReport {
            name: "register_task".into(),
            is_error: false,
        }]
    );
    assert_eq!(outcome.generation_id.as_deref(), Some("gen-mock-1"));
}

/// Plan route: a `report_plan` round executes through the working-line tool
/// and its derived line POSTs to the outcome route mid-generation, on the
/// production path (real responder, real loop, real hook).
#[tokio::test]
async fn a_report_plan_round_posts_its_line_mid_generation() {
    use std::time::Duration;
    use support::outlet_receiver::OutletReceiver;

    let server = mock_openai::start().await;
    let receiver = OutletReceiver::start("plan-secret-0123456789").await;
    let reply = responder(&server.base_url)
        .with_plans(
            tessera::outlet::Outlet::new(tessera::outlet::OutletConfig {
                callback_url: receiver.url(),
                callback_secret: receiver.secret().to_owned(),
                attempts: 1,
                attempt_timeout: Duration::from_millis(2_000),
                backoff_base: Duration::from_millis(10),
                report_plan_enabled: true,
            }),
            true,
        )
        .respond(
            &envelope(base("m-plan", "mock/report-then-answer")),
            CancellationToken::new(),
        )
        .await
        .expect("the report round delivers");
    assert_eq!(reply.reply_text, "Reported and done.");
    assert_eq!(
        reply.extra.get("tools"),
        Some(&json!([{"name": "report_plan", "ok": true}])),
        "the working-line call executes and reports ok: {reply:?}"
    );
    let got = receiver.wait_for(1, Duration::from_secs(5)).await;
    assert_eq!(got.len(), 1, "one best-effort plan POST");
    assert!(
        got[0].verified,
        "the plan POST carries a valid Digest proof"
    );
    assert_eq!(
        got[0].body,
        json!({
            "v": 1,
            "event": "working-lines",
            "ephemeral": true,
            "agentId": "agent-u2",
            "interfaceId": "web",
            "messageId": "m-plan",
            "attemptId": got[0].body["attemptId"],
            "iteration": 1,
            "nextIteration": 2,
            "emittedAt": got[0].body["emittedAt"],
            "text": "triaging the inbox now",
            "sources": ["report_plan"],
        }),
        "the derived line rides the plan event"
    );
}

/// T2: the operator knob wins — with reporting disabled the working-line
/// tool still executes and reports ok, but no plan line POSTs.
#[tokio::test]
async fn a_disabled_knob_suppresses_plans() {
    use std::time::Duration;
    use support::outlet_receiver::OutletReceiver;

    let server = mock_openai::start().await;
    let receiver = OutletReceiver::start("plan-secret-0123456789").await;
    let reply = responder(&server.base_url)
        .with_plans(
            tessera::outlet::Outlet::new(tessera::outlet::OutletConfig {
                callback_url: receiver.url(),
                callback_secret: receiver.secret().to_owned(),
                attempts: 1,
                attempt_timeout: Duration::from_millis(2_000),
                backoff_base: Duration::from_millis(10),
                report_plan_enabled: true,
            }),
            false,
        )
        .respond(
            &envelope(base("m-plan-off", "mock/report-then-answer")),
            CancellationToken::new(),
        )
        .await
        .expect("the report round delivers");
    assert_eq!(reply.reply_text, "Reported and done.");
    assert_eq!(
        reply.extra.get("tools"),
        Some(&json!([{"name": "report_plan", "ok": true}])),
        "the working-line call still executes: {reply:?}"
    );
    let got = receiver.settle_quietly(Duration::from_millis(500)).await;
    assert!(
        got.is_empty(),
        "knob-off drops every plan line, got {} POST(s)",
        got.len()
    );
}

/// T2 audit row: knob-on plus an envelope `reportPlan: false` still opts
/// the push out — the tool executes, but no plan line POSTs.
#[tokio::test]
async fn an_envelope_opt_out_suppresses_plans_when_the_knob_is_on() {
    use std::time::Duration;
    use support::outlet_receiver::OutletReceiver;

    let server = mock_openai::start().await;
    let receiver = OutletReceiver::start("plan-secret-0123456789").await;
    let mut wire = base("m-plan-opt-out", "mock/report-then-answer");
    wire["reportPlan"] = json!(false);
    let reply = responder(&server.base_url)
        .with_plans(
            tessera::outlet::Outlet::new(tessera::outlet::OutletConfig {
                callback_url: receiver.url(),
                callback_secret: receiver.secret().to_owned(),
                attempts: 1,
                attempt_timeout: Duration::from_millis(2_000),
                backoff_base: Duration::from_millis(10),
                report_plan_enabled: true,
            }),
            true,
        )
        .respond(&envelope(wire), CancellationToken::new())
        .await
        .expect("the report round delivers");
    assert_eq!(reply.reply_text, "Reported and done.");
    let got = receiver.settle_quietly(Duration::from_millis(500)).await;
    assert!(
        got.is_empty(),
        "an opted-out push posts no plan line, got {} POST(s)",
        got.len()
    );
}
