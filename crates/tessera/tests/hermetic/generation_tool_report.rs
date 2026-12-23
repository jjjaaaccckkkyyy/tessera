//! U2: delivered callbacks carry the tool report — the per-tool outcomes,
//! the tool turn count, and the provider generation id — on the production
//! path. Hermetic: the mock model stands in for OpenRouter.

use crate::support;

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

fn base(generation_id: &str, model: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-u2", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "triage everything", "generationId": generation_id,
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
    let stream = support::test_stream(false).await;
    let reply = responder(&server.base_url)
        .with_search(keyless_search())
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the tool turn delivers");
    assert_eq!(reply.reply_text, "Searched and done.");
    let tools = reply.extra.get("tools").expect("calls ran, so tools ride");
    assert_eq!(tools.as_array().map(Vec::len), Some(1));
    let report = &tools[0];
    assert_eq!(report.get("tool"), Some(&json!("web_search")));
    assert_eq!(report.get("ok"), Some(&json!(false)));
    assert!(
        report.get("error").is_some_and(|error| error.is_string()),
        "the failed call carries its raw error: {:?}",
        reply.extra
    );
    assert!(
        report
            .get("latencyMs")
            .is_some_and(|latency| latency.is_u64()),
        "the failed call carries its latency: {:?}",
        reply.extra
    );
    assert_eq!(
        report.get("resultCount"),
        Some(&json!(0)),
        "a failed search counts no results: {:?}",
        reply.extra
    );
    assert_eq!(
        report.get("provider"),
        Some(&json!("brave")),
        "the serving provider rides the report: {:?}",
        reply.extra
    );
    assert_eq!(
        report.get("tier"),
        Some(&json!(["brave"])),
        "the ladder rung rides the report: {:?}",
        reply.extra
    );
    assert_eq!(
        reply.extra.get("toolTurns"),
        Some(&json!(1)),
        "the tool turn count rides the delivered outcome: {:?}",
        reply.extra
    );
    assert_eq!(
        reply.extra.get("providerGenerationId"),
        Some(&json!("gen-mock-1")),
        "the provider generation id rides the delivered outcome: {:?}",
        reply.extra
    );
}

#[tokio::test]
async fn a_delivered_fetch_carries_the_fetch_dialect() {
    let server = mock_openai::start().await;
    let stream = support::test_stream(false).await;
    let mut wire = base("m-fetch", "mock/fetch-self-then-answer");
    wire["fetch"] = json!({});
    let reply = responder(&server.base_url)
        .with_fetch(tessera::generation::FetchConfig {
            bundle_enabled: true,
            methods: vec!["GET".into()],
            max_hops: 3,
            timeout_ms: 8_000,
            max_response_bytes: 65_536,
            shrink_threshold_bytes: 262_144,
            domain_blocklist: vec![],
            // The mock serves the page on loopback; the SSRF chain itself
            // is pinned elsewhere.
            domain_allowlist: vec!["127.0.0.1".into()],
            domain_allowlist_mode: true,
            skip_ssrf_check_for_allowed_hosts: true,
            signer: "none".into(),
            signer_key_ref: None,
        })
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the fetch turn delivers");
    assert_eq!(reply.reply_text, "Fetched and done.");
    let tools = reply.extra.get("tools").expect("the fetch call ran");
    assert_eq!(tools.as_array().map(Vec::len), Some(1));
    let report = &tools[0];
    assert_eq!(report.get("tool"), Some(&json!("web_fetch")));
    assert_eq!(report.get("ok"), Some(&json!(true)));
    assert_eq!(
        report.get("fetch"),
        Some(&json!({
            "requests": 1,
            "ok": 1,
            "error": 0,
            "bytes": 18,
            "statuses": {"200": 1},
        })),
        "the chain dialect rides the report: {:?}",
        reply.extra
    );
    assert_eq!(
        report.get("provider"),
        None,
        "fetch names no provider: {:?}",
        report
    );
}

#[tokio::test]
async fn a_tool_free_delivery_omits_the_tool_report() {
    let server = mock_openai::start().await;
    let stream = support::test_stream(false).await;
    let reply = responder(&server.base_url)
        .respond(
            &envelope(base("m-plain", "mock/text")),
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("a plain turn delivers");
    assert_eq!(reply.reply_text, "Hello world");
    assert_eq!(reply.extra.get("tools"), None);
    assert_eq!(reply.extra.get("toolTurns"), None);
    assert_eq!(
        reply.extra.get("providerGenerationId"),
        Some(&json!("gen-mock-1"))
    );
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
        service: tessera::generation::RouteService::OpenRouter,
        model: "mock/register-then-answer".into(),
        messages: vec![],
        prompt: "triage everything".into(),
        prompt_parts: Vec::new(),
        temperature: Some(0.9),
        max_output_tokens: Some(3500),
        effort: None,
        routing: tessera::generation::ProviderRouting::default(),
        idle: std::time::Duration::from_secs(35),
        session_id: None,
        cache_anchors: None,
    };
    let tools = vec![tessera::generation::ToolSpec {
        name: "register_task".into(),
        description: "register".into(),
        parameters: json!({"type": "object"}),
    }];
    let outcome = generator
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec,
                tools: &tools,
                executor: &AlwaysOk,
                task_gate: None,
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
    assert_eq!(outcome.text, "Done, everything triaged.");
    assert_eq!(
        outcome.tool_turns, 0,
        "the skipped registration-only batch counts no turn"
    );
    assert_eq!(
        outcome
            .tool_calls
            .iter()
            .map(|call| (call.tool.as_str(), call.ok, call.error.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("register_task", true, None),
            (
                "web_search",
                false,
                Some("unknown tool: web_search".to_owned()),
            ),
        ],
        "the lone batch sketches per-call observations, never executes"
    );
    assert_eq!(outcome.generation_id.as_deref(), Some("gen-mock-1"));
}

/// Plan gate: without the tasks seam no estimate backs the round, so an
/// explicit `report_plan` call sketches skipped and the hook posts no line —
async fn plan_callback_stream(
    url: &str,
    secret: &str,
    knob_enabled: bool,
    envelope_report_plan: Option<bool>,
) -> tessera::outlet::OutletStream {
    use std::sync::Arc;
    use std::time::Duration;
    let mut registry = tessera::outlet::OutletRegistry::new(tessera::outlet::StreamKnobs {
        report_plan_enabled: knob_enabled,
        attempts: 1,
        attempt_timeout: Duration::from_millis(2_000),
        backoff_base: Duration::from_millis(10),
        ..tessera::outlet::StreamKnobs::default()
    });
    registry.register(Arc::new(tessera::outlet::CallbackService::new(
        url, secret, true,
    )));
    registry
        .open_stream(
            tessera::outlet::StreamOpen {
                agent_id: "agent-1".into(),
                session_id: "web".into(),
                interface_id: "web".into(),
                attempt_id: "attempt-1".into(),
                target: tessera::outlet::OutletTarget::callback(),
                envelope_report_plan,
            },
            CancellationToken::new(),
        )
        .await
        .expect("callback stream opens")
}

/// on the production path (real responder, real loop, real hook).
#[tokio::test]
async fn an_unbacked_report_plan_round_skips_and_posts_nothing() {
    use std::time::Duration;
    use support::outlet_receiver::OutletReceiver;

    let server = mock_openai::start().await;
    let receiver = OutletReceiver::start("plan-secret-0123456789").await;
    let env = envelope(base("m-plan", "mock/report-then-answer"));
    let stream =
        plan_callback_stream(&receiver.url(), receiver.secret(), true, env.report_plan()).await;
    let reply = responder(&server.base_url)
        .with_plans(true)
        .respond(
            &env,
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the report round delivers");
    assert_eq!(reply.reply_text, "Reported and done.");
    let tools = reply.extra.get("tools").expect("report_plan ran");
    assert_eq!(tools.as_array().map(Vec::len), Some(1));
    assert_eq!(
        tools[0].get("tool"),
        Some(&json!("report_plan")),
        "the working-line call still runs: {reply:?}"
    );
    assert_eq!(tools[0].get("ok"), Some(&json!(true)));
    assert!(
        tools[0]
            .get("latencyMs")
            .is_some_and(|latency| latency.is_u64()),
        "the skipped call still reports its latency: {reply:?}"
    );
    let got = receiver.settle_quietly(Duration::from_millis(500)).await;
    assert!(
        got.is_empty(),
        "no estimate backs the round, so no line posts: got {} POST(s)",
        got.len()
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
    let env = envelope(base("m-plan-off", "mock/report-then-answer"));
    let stream =
        plan_callback_stream(&receiver.url(), receiver.secret(), false, env.report_plan()).await;
    let reply = responder(&server.base_url)
        .with_plans(false)
        .respond(
            &env,
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the report round delivers");
    assert_eq!(reply.reply_text, "Reported and done.");
    let tools = reply.extra.get("tools").expect("report_plan ran");
    assert_eq!(tools.as_array().map(Vec::len), Some(1));
    assert_eq!(tools[0].get("tool"), Some(&json!("report_plan")));
    assert_eq!(
        tools[0].get("ok"),
        Some(&json!(true)),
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
    let env = envelope(wire);
    let stream =
        plan_callback_stream(&receiver.url(), receiver.secret(), true, env.report_plan()).await;
    let reply = responder(&server.base_url)
        .with_plans(true)
        .respond(
            &env,
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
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
