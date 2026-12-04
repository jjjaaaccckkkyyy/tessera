//! T1: the responder's trace calls on the production path. A delivered
//! attempt with an executed tool round records one tool observation per
//! call, stages the steering ids and the terminal spend, and settles them
//! onto the root span. Hermetic: the mock model stands in for OpenRouter.

mod support;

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
use tessera::generation::{Effort, GenerationConfig};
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
        compaction_threshold_bytes: 0,
        has_openrouter_key: true,
        has_isoquant_key: true,
    }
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
        "messageText": "triage everything", "messageId": "m-t1-tools",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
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
    .respond(&envelope, None, CancellationToken::new())
    .await
    .expect("the tool turn delivers");
    // The mock's terminal usage frame carries the billed spend.
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1, "one root span per attempt");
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
    assert_eq!(
        tools[0].parent_span_id,
        rounds[0].span_context.span_id(),
        "tool observations parent onto their round"
    );
    assert_eq!(own_meta(&tools[0], "tool"), json!("web_search"));
    assert_eq!(
        attr(&tools[0], "langfuse.observation.level"),
        Some(Attr::String("ERROR".into())),
        "the keyless search rides an error observation"
    );
    assert_eq!(own_meta(&roots[0], "generationId"), json!("gen-mock-1"));
    assert_eq!(own_meta(&roots[0], "costUsd"), json!(0.000123));
    assert!(
        attr(&roots[0], "langfuse.observation.metadata.steeringApplied").is_none(),
        "no steering without applied ids"
    );
}
