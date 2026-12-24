//! T1: the responder's trace calls on the production path. A delivered
//! attempt with an executed tool round records one tool observation per
//! call, stages the steering ids and the terminal spend, and settles them
//! onto the root span. Hermetic: the mock model stands in for OpenRouter.

use crate::support;

use std::sync::{Arc, Mutex};

use opentelemetry::Value as Attr;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SpanData, SpanExporter},
};
use serde_json::{Value, json};
use support::mock_openai;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::GenerationConfig;
use tessera::observability::Tracer;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
struct MemoryExporter {
    spans: Arc<Mutex<Vec<SpanData>>>,
}

impl MemoryExporter {
    fn roots(&self, name: &str) -> Vec<SpanData> {
        self.spans
            .lock()
            .unwrap()
            .iter()
            .filter(|span| span.name == name)
            .cloned()
            .collect()
    }
}

impl SpanExporter for MemoryExporter {
    async fn export(&self, mut batch: Vec<SpanData>) -> OTelSdkResult {
        self.spans.lock().unwrap().append(&mut batch);
        Ok(())
    }
}

fn attr(span: &SpanData, key: &str) -> Option<Attr> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.clone())
}

fn own_meta(span: &SpanData, key: &str) -> Value {
    let name = format!("langfuse.observation.metadata.{key}");
    let found =
        attr(span, &name).unwrap_or_else(|| panic!("observation metadata {key} is present"));
    let Attr::String(encoded) = found else {
        panic!("observation metadata {key} rides JSON-encoded");
    };
    serde_json::from_str(encoded.as_str()).unwrap()
}

fn config() -> GenerationConfig {
    crate::support::generation_config()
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
async fn a_delivered_attempt_traces_its_tool_round_and_terminal_spend() {
    let server = mock_openai::start().await;
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let wire = json!({
        "v": 1, "agentId": "agent-t1", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "triage everything", "generationId": "m-t1-tools",
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": "mock/search-then-answer"}],
        "search": {"provider": ["brave"]},
    });
    let envelope =
        validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_tracer(tracer)
    .with_search(keyless_search())
    .respond(
        &envelope,
        tessera::context::LoadedContext::default(),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("the tool turn delivers");
    // The mock's terminal usage frame carries the billed spend.
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1, "one root span per attempt");
    let turns = exporter.roots(tessera::observability::INFERENCE_SPAN_NAME);
    assert_eq!(
        turns.len(),
        2,
        "one inference span per model turn in a tool loop"
    );
    for (idx, turn) in turns.iter().enumerate() {
        assert_eq!(
            turn.parent_span_id,
            roots[0].span_context.span_id(),
            "turn spans parent onto the attempt root"
        );
        assert_eq!(own_meta(turn, "turnIndex"), json!(idx));
        assert!(turn.start_time <= turn.end_time);
        assert!(
            attr(turn, "langfuse.observation.cost_details").is_some(),
            "turn {idx} carries cost_details"
        );
        assert!(
            attr(turn, "langfuse.observation.input").is_some(),
            "turn {idx} carries input"
        );
        assert!(
            attr(turn, "langfuse.observation.output").is_some(),
            "turn {idx} carries output"
        );
    }
    let Attr::String(turn0_out) = attr(&turns[0], "langfuse.observation.output").unwrap() else {
        panic!("turn 0 output is JSON string");
    };
    let turn0_out_json: Value = serde_json::from_str(turn0_out.as_str()).unwrap();
    assert_eq!(turn0_out_json["role"], "assistant");
    assert_eq!(
        turn0_out_json["tool_calls"][0]["function"]["name"],
        "web_search"
    );
    let Attr::String(turn1_in) = attr(&turns[1], "langfuse.observation.input").unwrap() else {
        panic!("turn 1 input is JSON string");
    };
    let turn1_in_json: Value = serde_json::from_str(turn1_in.as_str()).unwrap();
    assert!(
        turn1_in_json
            .as_array()
            .unwrap()
            .iter()
            .any(|msg| msg["role"] == "tool" && msg["name"] == "web_search"),
        "turn 1 input carries the tool result from turn 0: {turn1_in_json}"
    );
    let tools = exporter.roots(tessera::observability::TOOL_SPAN_NAME);
    assert_eq!(tools.len(), 1, "one observation span per executed call");
    assert_eq!(
        tools[0].span_context.trace_id(),
        roots[0].span_context.trace_id(),
        "tool observations parent onto the attempt trace"
    );
    let rounds = exporter.roots(tessera::observability::TOOL_ROUND_SPAN_NAME);
    assert_eq!(rounds.len(), 1, "one round span per executed batch");
    assert_eq!(
        rounds[0].parent_span_id,
        roots[0].span_context.span_id(),
        "rounds parent onto the attempt root"
    );
    assert_eq!(own_meta(&rounds[0], "roundIndex"), json!(0));
    assert_eq!(own_meta(&rounds[0], "toolCount"), json!(1));
    assert_eq!(own_meta(&rounds[0], "tools"), json!(["web_search"]));
    let Attr::String(round_in) = attr(&rounds[0], "langfuse.observation.input").unwrap() else {
        panic!("round input present");
    };
    let round_in_json: Value = serde_json::from_str(round_in.as_str()).unwrap();
    assert_eq!(round_in_json[0]["tool"], "web_search");
    let Attr::String(round_out) = attr(&rounds[0], "langfuse.observation.output").unwrap() else {
        panic!("round output present");
    };
    let round_out_json: Value = serde_json::from_str(round_out.as_str()).unwrap();
    assert_eq!(round_out_json[0]["tool"], "web_search");
    assert!(rounds[0].start_time <= rounds[0].end_time);
    assert_eq!(
        tools[0].parent_span_id,
        rounds[0].span_context.span_id(),
        "tool observations parent onto their round"
    );
    assert_eq!(own_meta(&tools[0], "tool"), json!("web_search"));
    assert_eq!(
        attr(&tools[0], "gen_ai.tool.name"),
        Some(Attr::String("web_search".into()))
    );
    assert!(attr(&tools[0], "gen_ai.tool.call.id").is_some());
    assert!(attr(&tools[0], "gen_ai.tool.call.arguments").is_some());
    assert!(attr(&tools[0], "gen_ai.tool.call.result").is_some());
    assert!(tools[0].start_time <= tools[0].end_time);
    assert_eq!(
        attr(&tools[0], "langfuse.observation.level"),
        Some(Attr::String("ERROR".into())),
        "the keyless search rides an error observation"
    );
    assert_eq!(
        own_meta(&roots[0], "providerGenerationId"),
        json!("gen-mock-1")
    );
    let root_cost = own_meta(&roots[0], "costUsd").as_f64().unwrap();
    assert!(
        (root_cost - 0.000246).abs() < 1e-9,
        "root costUsd sums both model turns, got {root_cost}"
    );
    assert!(
        attr(&roots[0], "langfuse.observation.metadata.steeringApplied").is_none(),
        "no steering without applied ids"
    );
    let legs = own_meta(&roots[0], "inferenceLegs");
    let leg0 = &legs.as_array().unwrap()[0];
    assert_eq!(leg0["toolCount"], json!(1));
    assert!(
        leg0["toolDefinitionBytes"].as_u64().unwrap_or(0) > 50,
        "toolDefinitionBytes should carry the positive serialized tool definition size: {leg0}"
    );
}

#[tokio::test]
async fn a_tool_free_attempt_omits_tool_count_and_definition_bytes_on_legs() {
    let server = mock_openai::start().await;
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let wire = json!({
        "v": 1,
        "agentId": "agent-no-tools",
        "interfaceId": "web",
        "prompt": "just say hello",
        "generationId": "msg-no-tools-1",
        "queuedAt": "2026-11-20T12:00:00.000Z"
    });
    let envelope =
        validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_tracer(tracer)
    .respond(
        &envelope,
        tessera::context::LoadedContext::default(),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("tool-free attempt delivers");
    let roots = exporter.roots("tessera.generation");
    let legs = own_meta(&roots[0], "inferenceLegs");
    let leg0 = &legs.as_array().unwrap()[0];
    assert!(
        leg0.get("toolCount").is_none(),
        "toolCount must be omitted on tool-free calls: {leg0}"
    );
    assert!(
        leg0.get("toolDefinitionBytes").is_none(),
        "toolDefinitionBytes must be omitted on tool-free calls: {leg0}"
    );
}

#[tokio::test]
async fn fallback_leg_preserves_monotonic_turn_indices_and_durable_usage() {
    let server = mock_openai::start().await;
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let keys = tessera::keys::Keys::with_prefix("test:");
    let durable = tessera::usage::DurableUsageStore::memory(keys);
    let wire = json!({
        "v": 1,
        "agentId": "agent-fallback-cost",
        "interfaceId": "web",
        "prompt": "find mars news",
        "generationId": "m-fallback-cost",
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [
            {"service": "openrouter", "model": "mock/flaky-search"},
            {"service": "openrouter", "model": "mock/ok"}
        ],
        "search": {"provider": ["brave"]}
    });
    let envelope =
        validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_tracer(tracer)
    .with_search(keyless_search())
    .with_usage(tessera::usage::UsageLedger::memory())
    .with_durable_usage(durable.clone())
    .respond(
        &envelope,
        tessera::context::LoadedContext::default(),
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("fallback route delivers");

    let turns = exporter.roots(tessera::observability::INFERENCE_SPAN_NAME);
    assert_eq!(
        turns.len(),
        2,
        "one span for failed leg turn 0 and one for resumed turn 1"
    );
    let mut indices: Vec<u64> = turns
        .iter()
        .map(|span| own_meta(span, "turnIndex").as_u64().unwrap())
        .collect();
    indices.sort();
    assert_eq!(
        indices,
        vec![0, 1],
        "turnIndex stays monotonic across fallback legs"
    );

    for turn in &turns {
        assert_eq!(own_meta(turn, "requestedService"), json!("openrouter"));
        assert!(
            attr(turn, "langfuse.observation.input").is_some(),
            "turn {:?} carries input",
            own_meta(turn, "turnIndex")
        );
        assert!(
            attr(turn, "langfuse.observation.output").is_some(),
            "turn {:?} carries output",
            own_meta(turn, "turnIndex")
        );
    }
    let resumed_turn = turns
        .iter()
        .find(|t| own_meta(t, "turnIndex") == json!(1))
        .expect("resumed turn 1 present");
    let Attr::String(resumed_in) = attr(resumed_turn, "langfuse.observation.input").unwrap() else {
        panic!("resumed turn input is string");
    };
    let resumed_in_json: Value = serde_json::from_str(resumed_in.as_str()).unwrap();
    assert!(
        resumed_in_json
            .as_array()
            .unwrap()
            .iter()
            .any(|msg| msg["role"] == "tool" && msg["name"] == "web_search"),
        "resumed turn 1 input carries tool result from leg 1: {resumed_in_json}"
    );

    let saved = durable
        .get(
            "agent-fallback-cost",
            "m-fallback-cost",
            tessera_core::types::UsageRecordKind::Generation,
        )
        .await
        .unwrap()
        .expect("durable UsageRecord persists even when Redis ledger is tainted by fallback");
    assert_eq!(saved.service.as_deref(), Some("openrouter"));
    assert_eq!(saved.steps, 2);
    let cost = saved.cost_usd.expect("summed costUsd present");
    assert!(
        (cost - 0.000246).abs() < 1e-9,
        "durable cost sums both legs, got {cost}"
    );
    assert_eq!(saved.cost_nano_usd, Some(246_000));
}
