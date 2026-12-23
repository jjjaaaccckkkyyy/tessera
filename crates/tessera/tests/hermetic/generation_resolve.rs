//! T4: per-envelope resolution against operator ceilings, and the drain
//! responder that turns a validated envelope into a model reply.
//! Failing first: `resolve`, `GenerationConfig`, `GenerationResponder`.

use crate::support;

use std::time::Duration;

use serde_json::{Value, json};
use support::mock_openai;
use tessera::drain::{AttemptError, GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::{Effort, GenerationConfig, resolve};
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
        "v": 1, "agentId": "agent-t4", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "hello there", "generationId": generation_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
    })
}

fn with(wire: Value, key: &str, value: Value) -> Value {
    let mut wire = wire;
    wire[key] = value;
    wire
}

#[test]
fn silent_pushes_run_the_operator_defaults() {
    let resolved = resolve(&envelope(base("m-defaults")), &config());
    assert_eq!(resolved.models(), vec!["operator/default"]);
    assert_eq!(resolved.effort, Some(Effort::High));
    assert_eq!(resolved.temperature, Some(0.9));
    assert_eq!(resolved.max_output_tokens, Some(3500));
    assert_eq!(resolved.total, Duration::from_millis(60_000));
    assert_eq!(resolved.idle, Duration::from_millis(35_000));
    assert_eq!(resolved.bounds, None, "no generation field, no bounds echo");
}

#[test]
fn explicit_low_effort_is_honored_under_an_open_ceiling() {
    let wire = with(base("m-low"), "effort", json!("low"));
    assert_eq!(
        resolve(&envelope(wire), &config()).effort,
        Some(Effort::Low)
    );
}

#[test]
fn a_tightened_max_clamps_effort() {
    let tight = GenerationConfig {
        effort_max: Effort::High,
        ..config()
    };
    let wire = with(base("m-max"), "effort", json!("max"));
    assert_eq!(resolve(&envelope(wire), &tight).effort, Some(Effort::High));
}

#[test]
fn an_explicit_zero_temperature_survives() {
    let wire = with(base("m-zero"), "temperature", json!(0.0));
    assert_eq!(resolve(&envelope(wire), &config()).temperature, Some(0.0));
}

#[test]
fn output_tokens_take_the_minimum() {
    let wire = with(base("m-tok"), "maxOutputTokens", json!(1200));
    assert_eq!(
        resolve(&envelope(wire), &config()).max_output_tokens,
        Some(1200)
    );
    let wire = with(base("m-tok-big"), "maxOutputTokens", json!(9000));
    assert_eq!(
        resolve(&envelope(wire), &config()).max_output_tokens,
        Some(3500)
    );
}

#[test]
fn total_clamps_to_the_ceiling_and_idle_only_tightens() {
    let wire = with(
        base("m-bounds"),
        "generation",
        json!({"totalMs": 200_000, "idleMs": 60_000}),
    );
    let resolved = resolve(&envelope(wire), &config());
    let bounds = resolved.bounds.expect("the push carried generation");
    assert_eq!(bounds.total_ms, 115_000);
    assert_eq!(
        bounds.idle_ms, 35_000,
        "a wider idle ask clamps to the window"
    );
    assert_eq!(resolved.total, Duration::from_millis(115_000));
    assert_eq!(resolved.idle, Duration::from_millis(35_000));
}

#[test]
fn bounds_inside_the_ceiling_ride_exactly_and_idle_folds_under_total() {
    let wire = with(
        base("m-exact"),
        "generation",
        json!({"totalMs": 20_000, "idleMs": 30_000, "maxTurn": 4, "recursionLimit": 20}),
    );
    let mut ceiling = config();
    ceiling.recursion_limit = Some(50);
    let resolved = resolve(&envelope(wire), &ceiling);
    let bounds = resolved.bounds.expect("the push carried generation");
    assert_eq!(bounds.total_ms, 20_000);
    assert_eq!(bounds.idle_ms, 20_000, "idle folds under the push total");
    assert_eq!(bounds.max_turn, Some(4));
    assert_eq!(bounds.recursion_limit, Some(20));
    assert_eq!(resolved.recursion_steps, 20);
}

#[test]
fn a_sub_floor_recursion_ask_rises_to_the_floor() {
    let wire = with(
        base("m-recursion-floor"),
        "generation",
        json!({"totalMs": 20_000, "idleMs": 20_000, "recursionLimit": 12}),
    );
    let resolved = resolve(&envelope(wire), &config());
    let bounds = resolved.bounds.expect("the push carried generation");
    assert_eq!(
        bounds.recursion_limit,
        Some(17),
        "a below-floor ask rises to the fixed graph floor"
    );
    assert_eq!(resolved.recursion_steps, 17);
}

#[test]
fn an_unasked_recursion_limit_runs_the_floor_raised_ceiling() {
    let resolved = resolve(&envelope(base("m-recursion-unasked")), &config());
    assert_eq!(resolved.bounds, None, "no generation field, no bounds echo");
    assert_eq!(
        resolved.recursion_steps, 17,
        "unasked runs the floor-raised operator ceiling as its step bound"
    );
}

#[test]
fn an_unset_graph_step_ceiling_leaves_over_asks_unclamped() {
    let wire = with(
        base("m-recursion-unset"),
        "generation",
        json!({"totalMs": 20_000, "idleMs": 20_000, "recursionLimit": 50}),
    );
    let mut ceiling = config();
    ceiling.recursion_limit = None;
    let resolved = resolve(&envelope(wire), &ceiling);
    let bounds = resolved.bounds.expect("the push carried generation");
    assert_eq!(
        bounds.recursion_limit,
        Some(50),
        "with no operator ceiling the over-ask runs as asked"
    );
    assert_eq!(resolved.recursion_steps, 50);
}

/// U7: an over-ceiling recursionLimit clamps to the operator ceiling and the
/// callback echoes the effective value, not the raw ask.
#[test]
fn over_recursion_ask_clamps_and_echoes_the_effective_value() {
    let wire = with(
        base("m-recursion-clamp"),
        "generation",
        json!({"totalMs": 20_000, "idleMs": 20_000, "recursionLimit": 50}),
    );
    let resolved = resolve(&envelope(wire), &config());
    let bounds = resolved.bounds.expect("the push carried generation");
    assert_eq!(
        bounds.recursion_limit,
        Some(17),
        "an over-ask clamps to the operator recursion ceiling"
    );
    assert_eq!(
        resolved.asked.recursion_limit,
        Some(50),
        "the raw ask rides alongside for advisory knobs"
    );
}

/// U7: the delivered callback echoes the clamped recursionLimit, not the ask.
#[tokio::test]
async fn a_clamped_recursion_ask_delivers_the_ceiling_value() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    );
    let wire = with(
        base("m-recursion-callback"),
        "generation",
        json!({"totalMs": 20_000, "idleMs": 20_000, "recursionLimit": 50}),
    );
    let wire = with(
        wire,
        "inference",
        json!([{"service": "openrouter", "model": "mock/text"}]),
    );
    let reply = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("a clamped recursion ask still delivers");
    assert_eq!(
        reply
            .extra
            .get("generation")
            .and_then(|generation| generation.get("recursionLimit")),
        Some(&json!(17)),
        "the callback echoes the effective recursion limit: {:?}",
        reply.extra
    );
}

#[test]
fn the_first_inference_route_wins_with_its_variant() {
    let wire = with(
        base("m-model"),
        "inference",
        json!([
            {"service": "openrouter", "model": "anthropic/claude-sonnet-4.5", "variant": "nitro"},
            {"service": "openrouter", "model": "openai/gpt-5.5"},
        ]),
    );
    let resolved = resolve(&envelope(wire), &config());
    assert_eq!(
        resolved.models(),
        vec!["anthropic/claude-sonnet-4.5:nitro", "openai/gpt-5.5"]
    );
}

#[tokio::test]
async fn drained_envelope_generates_a_model_reply_end_to_end() {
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
            &envelope(base("m-e2e")),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");
    assert!(reply.extra.get("generation").is_none());
    assert!(reply.extra.get("prompt").is_none());

    let (_, body) = server.recorded.last().await;
    let roles: Vec<&str> = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        vec!["system", "system", "system", "system", "user"],
        "core, persona, tools guide, identity, then the incoming message with ambient reminder"
    );
    assert!(first_text(&body, 0).starts_with("## Who you are\n"));
    // The bundled persona and tools guide ride verbatim after the core;
    // identity follows the dynamic level.
    assert!(first_text(&body, 1).starts_with("## Who you are\n"));
    assert_eq!(
        first_text(&body, 2),
        tessera::generation::prompts::BUNDLED_TOOLS_GUIDE_TEMPLATE
    );
    assert_eq!(
        first_text(&body, 3),
        "You are Atlas, an agent working for the person messaging you."
    );
    let user_parts = body["messages"][4]["content"]
        .as_array()
        .expect("incoming user message carries ambient reminder + text parts");
    let ambient_part = user_parts[0]["text"].as_str().unwrap();
    assert!(
        ambient_part.starts_with(r#"<system-reminder type="ambient">Current time (UTC): "#)
            && ambient_part.ends_with("</system-reminder>"),
        "ambient is unconditional on the Human message: {ambient_part}"
    );
    assert_eq!(body["session_id"], "agent-t4:default");
    assert_eq!(body["temperature"], 0.9);
    assert_eq!(body["max_tokens"], 3500);
    assert_eq!(body["reasoning"], json!({"effort": "high"}));
    assert_eq!(body["model"], "operator/default");
}

#[tokio::test]
async fn per_envelope_overrides_reach_the_request_within_ceilings() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    );
    let wire = with(base("m-override"), "effort", json!("low"));
    let wire = with(wire, "temperature", json!(0.0));
    let wire = with(wire, "maxOutputTokens", json!(1200));
    let wire = with(
        wire,
        "generation",
        json!({"totalMs": 20_000, "idleMs": 10_000}),
    );
    let wire = with(
        wire,
        "inference",
        json!([{"service": "openrouter", "model": "openai/gpt-5.5"}]),
    );
    let wire = with(
        wire,
        "openrouter_provider",
        json!({"order": ["openai"], "allow_fallbacks": false}),
    );
    let wire = with(
        wire,
        "systemPromptTemplate",
        json!({"name": "tessera-core"}),
    );
    let reply = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");
    assert_eq!(
        reply.extra["generation"],
        json!({"totalMs": 20_000, "idleMs": 10_000}),
        "effective bounds ride the delivered callback"
    );
    assert_eq!(
        reply.extra["prompt"],
        json!({"name": "tessera-core", "version": 0}),
        "the prompt selection rides the callback until T10 serves versions"
    );

    let (_, body) = server.recorded.last().await;
    assert_eq!(body["model"], "openai/gpt-5.5");
    assert_eq!(body["temperature"], 0.0);
    assert_eq!(body["max_tokens"], 1200);
    assert_eq!(body["reasoning"], json!({"effort": "low"}));
    assert_eq!(
        body["provider"],
        json!({"order": ["openai"], "allow_fallbacks": false})
    );
}

/// U6: every accepted provider pref rides the wire verbatim — pinning,
/// exclusion, and price/privacy prefs, not just order and fallbacks.
#[tokio::test]
async fn every_accepted_provider_pref_reaches_the_wire_verbatim() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    );
    let prefs = json!({
        "order": ["openai"],
        "allow_fallbacks": false,
        "only": ["openai"],
        "ignore": ["deepseek"],
        "quantizations": ["fp8"],
        "require_parameters": true,
        "zdr": true,
        "enforce_distillable_text": true,
        "data_collection": "deny",
        "sort": {"by": "throughput", "partition": "model"},
        "preferred_min_throughput": {"p50": 20, "p90": 10},
        "preferred_max_latency": 1.5,
        "max_price": {"prompt": 2, "completion": 8, "request": 0.001, "image": 0.05}
    });
    let wire = with(base("m-prefs"), "openrouter_provider", prefs.clone());
    responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("a pref-pinned push generates");

    let (_, body) = server.recorded.last().await;
    assert_eq!(
        body["provider"], prefs,
        "pinning, exclusion, and price prefs ride the provider object"
    );
}

#[tokio::test]
async fn a_clamped_ask_still_generates_with_the_ceiling_value() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        GenerationConfig {
            effort_max: Effort::Low,
            max_output_tokens: 100,
            ..config()
        },
    );
    let wire = with(base("m-clamp"), "effort", json!("max"));
    let wire = with(wire, "maxOutputTokens", json!(9000));
    responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("a clamped ask still generates");
    let (_, body) = server.recorded.last().await;
    assert_eq!(body["reasoning"], json!({"effort": "low"}));
    assert_eq!(body["max_tokens"], 100);
}

#[tokio::test]
async fn a_silent_stream_settles_retryable_for_redelivery() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        GenerationConfig {
            idle_timeout_ms: 300,
            ..config()
        },
    );
    let wire = with(
        base("m-silent"),
        "inference",
        json!([{"service": "openrouter", "model": "mock/silent"}]),
    );
    let err = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect_err("a silent stream must abort");
    assert!(matches!(err, AttemptError::Retryable(_)), "{err:?}");
}

#[tokio::test]
async fn the_total_deadline_is_retryable_even_when_the_stream_would_not_idle() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        GenerationConfig {
            timeout_ms: 500,
            idle_timeout_ms: 60_000,
            ..config()
        },
    );
    let wire = with(
        base("m-deadline"),
        "inference",
        json!([{"service": "openrouter", "model": "mock/silent"}]),
    );
    let stream = support::test_stream(false).await;
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        responder.respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        ),
    )
    .await
    .expect("the deadline fires long before the test timeout")
    .expect_err("the total deadline must abort");
    assert!(matches!(err, AttemptError::Retryable(_)), "{err:?}");
}

#[tokio::test]
async fn a_retryable_route_falls_back_and_a_permanent_one_does_not() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    );
    let wire = with(
        base("m-fallback"),
        "inference",
        json!([
            {"service": "openrouter", "model": "mock/http-500"},
            {"service": "openrouter", "model": "mock/text"},
        ]),
    );
    let reply = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the next route serves after a retryable failure");
    assert_eq!(reply.reply_text, "Hello world");
    assert_eq!(server.recorded.bodies().await.len(), 2);

    let wire = with(
        base("m-permanent"),
        "inference",
        json!([
            {"service": "openrouter", "model": "mock/http-400"},
            {"service": "openrouter", "model": "mock/text"},
        ]),
    );
    let before = server.recorded.bodies().await.len();
    let err = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect_err("a permanent failure never falls back");
    assert!(matches!(err, AttemptError::Permanent { .. }), "{err:?}");
    assert_eq!(server.recorded.bodies().await.len(), before + 1);
}

#[tokio::test]
async fn an_empty_reply_is_permanent() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    );
    let wire = with(
        base("m-empty"),
        "inference",
        json!([{"service": "openrouter", "model": "mock/empty-reply"}]),
    );
    let err = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect_err("an empty reply is permanent");
    assert!(matches!(err, AttemptError::Permanent { .. }), "{err:?}");
}

#[tokio::test]
async fn a_missing_credential_fails_closed_before_dispatch() {
    let server = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        GenerationConfig {
            has_openrouter_key: false,
            has_isoquant_key: false,
            ..config()
        },
    );
    let err = responder
        .respond(
            &envelope(base("m-nokey")),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect_err("no key means no dispatch");
    assert!(matches!(err, AttemptError::Permanent { .. }), "{err:?}");
    assert!(server.recorded.bodies().await.is_empty());
}

#[tokio::test]
async fn tool_failures_continue_as_error_observations() {
    // A failed tool call feeds `{"error":"..."}` back to the model and the
    // turn continues: the observation is ordinary content that never fails
    // generation. The tool loop (T11/T12) owns the turns; this pins the seam.
    use tessera::generation::{GenSpec, Generator, OpenRouterConfig, Turn};
    let server = mock_openai::start().await;
    let observation = tessera::generation::error_observation("search timed out after 15000 ms");
    assert_eq!(
        serde_json::from_str::<Value>(&observation).unwrap(),
        json!({"error": "search timed out after 15000 ms"})
    );
    let generator = Generator::openrouter(
        OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
    );
    let out = generator
        .generate(
            &GenSpec {
                service: tessera::generation::RouteService::OpenRouter,
                model: "mock/text".into(),
                messages: vec![
                    Turn::system("You are Tessera."),
                    Turn::user("look something up"),
                    Turn::assistant(format!("tool result: {observation}")),
                ],
                prompt: "what did the search say?".into(),
                prompt_parts: Vec::new(),
                temperature: Some(0.9),
                max_output_tokens: Some(3500),
                effort: None,
                routing: Default::default(),
                idle: Duration::from_secs(5),
                session_id: None,
                cache_anchors: None,
            },
            |_| {},
        )
        .await
        .expect("an observation in the past never fails the turn");
    assert_eq!(out.text, "Hello world");
}

/// Message content is either a string or an array of `{type: "text", text}` parts.
fn first_text(body: &Value, index: usize) -> String {
    match &body["messages"][index]["content"] {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts.iter().filter_map(|p| p["text"].as_str()).collect(),
        other => panic!("unexpected content shape: {other}"),
    }
}
