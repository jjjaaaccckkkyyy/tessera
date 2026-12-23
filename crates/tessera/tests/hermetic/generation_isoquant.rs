//! I2: Isoquant legs ride the same OpenAI-compatible driver at the Isoquant
//! base URL, with per-leg fallback, served-model attribution, and priced
//! cost estimation. Hermetic: the mock model stands in for both services.

use crate::support;

use std::time::Duration;

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use support::mock_openai;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, RouteService, validate_envelope};
use tessera::generation::{
    BetweenTurns, Effort, GenSpec, GenerationConfig, Generator, IsoquantConfig, OpenRouterConfig,
    ProviderRouting, ResolvedRoute, ToolCall, ToolExecutor, ToolOutcome, ToolSpec, Turn,
    default_isoquant_pricing, estimate_cost,
};

fn isoquant_generator(base_url: &str) -> Generator {
    Generator::openrouter(OpenRouterConfig::new("sk-or-test").with_base_url(base_url.to_owned()))
        .with_isoquant(IsoquantConfig::new("sk-iq-test", base_url.to_owned()))
}

fn spec(model: &str) -> GenSpec {
    GenSpec {
        service: RouteService::Isoquant,
        model: model.into(),
        messages: vec![Turn::system("You are Tessera.")],
        prompt: "how are you?".into(),
        prompt_parts: Vec::new(),
        temperature: Some(0.9),
        max_output_tokens: Some(3500),
        effort: Some(Effort::High),
        routing: ProviderRouting::default(),
        idle: Duration::from_secs(5),
        session_id: None,
        cache_anchors: None,
    }
}

#[test]
fn estimate_cost_prices_fresh_and_cached_input_plus_output() {
    let pricing = default_isoquant_pricing();
    // (42 fresh * 0.07 + 7 * 0.15) / 1e6, the glm-5.3-flash book rates.
    let cost = estimate_cost(&pricing, "glm-5.3-flash", 42, 0, 7).expect("listed model prices");
    assert!((cost - 0.00000399).abs() < 1e-12, "{cost}");
    // 17 cached tokens ride the cached rate, 25 fresh ride input.
    let cost = estimate_cost(&pricing, "glm-5.3-flash", 42, 17, 7).expect("cached prices");
    let want = (25.0 * 0.07 + 17.0 * 0.025 + 7.0 * 0.15) / 1_000_000.0;
    assert!((cost - want).abs() < 1e-15, "{cost}");
    assert_eq!(estimate_cost(&pricing, "unlisted-model", 42, 0, 7), None);
    let mut override_pricing = pricing.clone();
    override_pricing.insert(
        "glm-5.3-flash".into(),
        tessera::generation::IsoquantModelPricing {
            input_usd_per_million: 1.0,
            output_usd_per_million: 2.0,
            cached_input_usd_per_million: None,
        },
    );
    // No cached rate falls back to the input rate.
    let cost =
        estimate_cost(&override_pricing, "glm-5.3-flash", 10, 4, 1).expect("override prices");
    assert!(
        (cost - (10.0 * 1.0 + 1.0 * 2.0) / 1_000_000.0).abs() < 1e-15,
        "{cost}"
    );
}

#[test]
fn cost_details_break_down_measured_and_estimated_spend() {
    use tessera::generation::CostDetails;
    // A provider-reported total rides alone, like the source measuredCost.
    let measured = CostDetails::measured(0.000123).expect("finite totals price");
    assert_eq!(
        Value::Object(measured.to_json()),
        json!({"total": 0.000123})
    );
    assert_eq!(CostDetails::measured(f64::NAN), None);
    assert_eq!(CostDetails::measured(-1.0), None);
    // The glm-5.3-flash book rates split fresh input, output, and cache
    // reads; the total is the billed sum.
    let pricing = default_isoquant_pricing();
    let details = tessera::generation::estimate_cost_details(&pricing, "glm-5.3-flash", 42, 7, 10)
        .expect("listed models price");
    let want_input = 35.0 * 0.07 / 1_000_000.0;
    let want_output = 10.0 * 0.15 / 1_000_000.0;
    let want_cache = 7.0 * 0.025 / 1_000_000.0;
    assert!((details.total.unwrap() - (want_input + want_output + want_cache)).abs() < 1e-15);
    assert_eq!(
        Value::Object(details.to_json()),
        json!({"total": details.total, "input": want_input, "output": want_output, "input_cache_read": want_cache})
    );
    // No cache reads omits the member instead of zero-filling it.
    let nocache = tessera::generation::estimate_cost_details(&pricing, "glm-5.3-flash", 42, 0, 10)
        .expect("listed models price");
    assert_eq!(nocache.input_cache_read, None);
    assert!(!nocache.to_json().contains_key("input_cache_read"));
    // Unlisted models and impossible cache counts report nothing.
    assert_eq!(
        tessera::generation::estimate_cost_details(&pricing, "unlisted", 42, 0, 10),
        None
    );
    assert_eq!(
        tessera::generation::estimate_cost_details(&pricing, "glm-5.3-flash", 42, 43, 10),
        None,
        "cached above input fails closed, like the source negative-fresh guard"
    );
}

#[tokio::test]
async fn isoquant_leg_posts_to_its_base_url_with_max_tokens() {
    let server = mock_openai::start().await;
    let outcome = isoquant_generator(&server.base_url)
        .generate(&spec("glm-5.3-flash"), |_| {})
        .await
        .expect("the isoquant leg answers");
    assert_eq!(outcome.text, "Hello world");
    assert_eq!(outcome.reasoning, "Let me think.");
    let (headers, body) = server.recorded.last().await;
    assert_eq!(
        headers.get("isoquant-zdr").and_then(|v| v.to_str().ok()),
        Some("required")
    );
    assert_eq!(body["model"], "glm-5.3-flash");
    assert_eq!(body["max_tokens"], 3500);
    assert_eq!(body["reasoning_effort"], "high");
    assert!(body.get("reasoning").is_none(), "{body}");
    assert!(body.get("max_completion_tokens").is_none(), "{body}");
    // Served-model attribution rides the wire `model` field on both services.
    assert_eq!(outcome.served_model.as_deref(), Some("mock"));
    assert_eq!(outcome.upstream_provider.as_deref(), None);
    // The provider reported cost, so nothing is estimated.
    assert_eq!(outcome.usage.cost_usd, Some(0.000123));
    assert!(!outcome.usage.cost_estimated);
}

#[tokio::test]
async fn isoquant_leg_estimates_costless_usage_and_marks_it_estimated() {
    let server = mock_openai::start().await;
    let generator = Generator::openrouter(
        OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
    )
    .with_isoquant(
        IsoquantConfig::new("sk-iq-test", server.base_url.clone()).with_pricing(
            [(
                "mock/no-cost".to_owned(),
                tessera::generation::IsoquantModelPricing {
                    input_usd_per_million: 0.07,
                    output_usd_per_million: 0.15,
                    cached_input_usd_per_million: Some(0.025),
                },
            )]
            .into_iter()
            .collect(),
        ),
    );
    let outcome = generator
        .generate(&spec("mock/no-cost"), |_| {})
        .await
        .expect("the costless leg answers");
    assert_eq!(outcome.usage.input_tokens, Some(42));
    assert_eq!(outcome.usage.output_tokens, Some(7));
    let want = (42.0 * 0.07 + 7.0 * 0.15) / 1_000_000.0;
    assert!((outcome.usage.cost_usd.unwrap() - want).abs() < 1e-15);
    assert!(
        outcome.usage.cost_estimated,
        "a priced estimate marks the step estimated"
    );
}

#[tokio::test]
async fn isoquant_leg_without_config_fails_retryable_instead_of_panicking() {
    let generator = Generator::openrouter(OpenRouterConfig::new("sk-or-test"));
    let error = generator
        .generate(&spec("glm-5.3-flash"), |_| {})
        .await
        .expect_err("no IsoquantConfig serves no Isoquant leg");
    assert!(
        error.is_retryable(),
        "the missing config falls back to the next route: {error}"
    );
}

#[tokio::test]
async fn missing_isoquant_config_falls_back_to_the_openrouter_route() {
    let server = mock_openai::start().await;
    let wire = json!({
        "v": 1, "agentId": "agent-i2", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "hello", "generationId": "m-iq-no-config",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [
            {"service": "isoquant", "model": "glm-5.3-flash"},
            {"service": "openrouter", "model": "glm-5.3-flash"},
        ],
    });
    let envelope =
        validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    // The key gate passes (keys are configured); only the generator wiring
    // lacks Isoquant, so the first leg fails closed and the second delivers.
    let reply = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .respond(
        &envelope,
        tessera::context::LoadedContext::default(),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("the openrouter fallback delivers");
    assert_eq!(reply.reply_text, "Hello world");
    let bodies = server.recorded.bodies().await;
    let models: Vec<&str> = bodies
        .iter()
        .filter_map(|body| body.get("model").and_then(Value::as_str))
        .collect();
    assert_eq!(
        models,
        vec!["glm-5.3-flash"],
        "the unservable isoquant leg dispatches nothing: {models:?}"
    );
}

struct Lookup;
impl ToolExecutor for Lookup {
    async fn execute(&self, _call: &ToolCall) -> ToolOutcome {
        ToolOutcome::ok(r#"{"result":"done"}"#)
    }
}

#[tokio::test]
async fn isoquant_leg_replays_reasoning_as_reasoning_content() {
    let server = mock_openai::start().await;
    let request = spec("mock/reason-call-then-answer");
    let outcome = isoquant_generator(&server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &request,
                tools: &[ToolSpec {
                    name: "lookup".into(),
                    description: "look things up".into(),
                    parameters: json!({"type": "object"}),
                }],
                executor: &Lookup,
                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 4,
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
        .expect("the tool loop answers");
    assert_eq!(outcome.text, "Reasoned and done.");
    let bodies = server.recorded.bodies().await;
    assert_eq!(bodies.len(), 2, "one tool round, then the answer");
    let replayed: Vec<&str> = bodies[1]["messages"]
        .as_array()
        .expect("turn two carries history")
        .iter()
        .filter(|message| message["role"] == "assistant")
        .filter_map(|message| message.get("reasoning_content"))
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(
        replayed,
        vec!["Let me think."],
        "the prior turn's reasoning replays under reasoning_content"
    );
    // OpenRouter legs keep history text-only: no reasoning field leaks.
    // A fresh mock keeps the per-model seen count at one tool round.
    let open_server = mock_openai::start().await;
    let openrouter = Generator::openrouter(
        OpenRouterConfig::new("sk-or-test").with_base_url(open_server.base_url.clone()),
    );
    let mut open_spec = spec("mock/reason-call-then-answer");
    open_spec.service = RouteService::OpenRouter;
    openrouter
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &open_spec,
                tools: &[ToolSpec {
                    name: "lookup".into(),
                    description: "look things up".into(),
                    parameters: json!({"type": "object"}),
                }],
                executor: &Lookup,
                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 4,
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
        .expect("the openrouter loop answers");
    let bodies = open_server.recorded.bodies().await;
    let openrouter_second = bodies
        .iter()
        .filter(|body| body["model"] == "mock/reason-call-then-answer")
        .nth(1)
        .expect("the openrouter rerun posts its own second turn");
    assert!(
        openrouter_second["messages"]
            .as_array()
            .is_some_and(|messages| messages
                .iter()
                .all(|message| message.get("reasoning_content").is_none())),
        "openrouter history stays text-only: {openrouter_second}"
    );
}

struct NoBoundary;
impl BetweenTurns for NoBoundary {
    async fn between_turns(&mut self) -> Vec<Turn> {
        Vec::new()
    }
}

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

#[test]
fn resolve_orders_routes_across_services() {
    let wire = json!({
        "v": 1, "agentId": "agent-i2", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "hello", "generationId": "m-iq-order",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [
            {"service": "isoquant", "model": "glm-5.3-flash"},
            {"service": "openrouter", "model": "a", "variant": "nitro"},
        ],
    });
    let envelope =
        validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    let resolved = tessera::generation::resolve(&envelope, &config());
    assert_eq!(
        resolved.routes,
        vec![
            ResolvedRoute {
                service: RouteService::Isoquant,
                model: "glm-5.3-flash".into(),
                effort: Some(Effort::High),
                temperature: Some(0.9),
                max_output_tokens: Some(3500),
            },
            ResolvedRoute {
                service: RouteService::OpenRouter,
                model: "a:nitro".into(),
                effort: Some(Effort::High),
                temperature: Some(0.9),
                max_output_tokens: Some(3500),
            },
        ]
    );
    assert_eq!(resolved.models(), vec!["glm-5.3-flash", "a:nitro"]);
}

#[tokio::test]
async fn a_failed_openrouter_leg_falls_back_to_the_isoquant_route() {
    let server = mock_openai::start().await;
    let wire = json!({
        "v": 1, "agentId": "agent-i2", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "hello", "generationId": "m-iq-fallback",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [
            {"service": "openrouter", "model": "mock/http-500"},
            {"service": "isoquant", "model": "glm-5.3-flash"},
        ],
    });
    let envelope =
        validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    let stream = support::test_stream(false).await;
    let reply = GenerationResponder::new(isoquant_generator(&server.base_url), config())
        .respond(
            &envelope,
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the isoquant fallback delivers");
    assert_eq!(reply.reply_text, "Hello world");
    let bodies = server.recorded.bodies().await;
    let models: Vec<&str> = bodies
        .iter()
        .filter_map(|body| body.get("model").and_then(Value::as_str))
        .collect();
    assert_eq!(models, vec!["mock/http-500", "glm-5.3-flash"]);
}
