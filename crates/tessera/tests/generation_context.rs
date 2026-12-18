//! T6 hermetic: the compaction contract (template, output parsing, outcome
//! echo) and the hydration seam (unreachable store fails retryable, never
//! blind).

mod support;

use std::sync::{Arc, Mutex};

use opentelemetry::Value as Attr;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SpanData, SpanExporter},
};
use std::time::Duration;

use serde_json::{Map, Value, json};
use tessera::compaction::{
    BUNDLED_COMPACTION_TEMPLATE, COMPACTION_RETAIN_MESSAGES, Compacted, Compactor,
    compaction_messages, parse_summary,
};
use tessera::context::{AgentContext, ContextMessage, ContextRole, ContextStore};
use tessera::drain::{AttemptError, GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::{Effort, GenerationConfig};
use tessera::keys::Keys;
use tessera::observability::{AttemptSettlement, AttemptStart, SettledOutcome, Tracer};
use tessera::outlet::CallbackBody;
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

fn base(message_id: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-t6", "agentName": "Atlas", "interfaceId": "web",
        "messageText": "and then?", "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
    })
}

fn context() -> AgentContext {
    AgentContext {
        summary: "talked about bridges".into(),
        messages: vec![
            ContextMessage {
                role: ContextRole::Human,
                text: "tell me about bridges".into(),
            },
            ContextMessage {
                role: ContextRole::Ai,
                text: "bridges span things".into(),
            },
        ],
    }
}

#[test]
fn the_bundled_template_demands_only_a_raw_json_summary() {
    assert!(
        BUNDLED_COMPACTION_TEMPLATE.contains("ONLY one raw JSON object"),
        "no Markdown fences or surrounding prose"
    );
    assert!(
        BUNDLED_COMPACTION_TEMPLATE.contains(r#""summary""#),
        "the summary half is the whole contract"
    );
    assert!(
        !BUNDLED_COMPACTION_TEMPLATE
            .to_lowercase()
            .contains("candidate"),
        "compaction is summary-only; skill candidates are out of scope"
    );
    assert!(
        BUNDLED_COMPACTION_TEMPLATE.contains("4000"),
        "the fold aims at 4000 tokens so summary plus kept turns fit the budget"
    );
}

#[test]
fn the_retain_count_keeps_whole_pairs_with_headroom() {
    // The cap relationship is enforced at compile time in the module; here
    // only the observable value: 150 recent turns survive a compaction.
    assert_eq!(COMPACTION_RETAIN_MESSAGES, 150);
}

#[test]
fn well_formed_outputs_fold_into_a_summary() {
    assert_eq!(
        parse_summary(r#"{"summary": "bridges, then tunnels"}"#).as_deref(),
        Some("bridges, then tunnels")
    );
    assert_eq!(
        parse_summary("  \n{\"summary\": \"padded\"}  \n").as_deref(),
        Some("padded"),
        "surrounding whitespace is tolerated"
    );
    assert_eq!(
        parse_summary("```json\n{\"summary\": \"fenced\"}\n```").as_deref(),
        Some("fenced"),
        "one fenced block is tolerated the way the source halves were"
    );
}

#[test]
fn malformed_outputs_are_never_retried() {
    for raw in [
        "the story so far, in plain prose",
        "",
        "   ",
        "```json\n{\"summary\": \"unterminated\"}\n",
        "[1, 2]",
        "null",
        "{}",
        r#"{"summary": ""}"#,
        r#"{"summary": "   "}"#,
        r#"{"candidates": [], "summary": 42}"#,
        r#"{"summary": ["not", "a", "string"]}"#,
    ] {
        assert_eq!(parse_summary(raw), None, "rejected without retry: {raw:?}");
    }
}

#[test]
fn the_compaction_input_echoes_this_attempts_outcome() {
    let envelope = envelope(base("m-outcome"));
    let body = CallbackBody::delivered(&envelope, "bridges indeed".into(), Map::new());
    let messages = compaction_messages(&envelope, &context(), &body, BUNDLED_COMPACTION_TEMPLATE);
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].text, BUNDLED_COMPACTION_TEMPLATE);
    let user: Value = serde_json::from_str(&messages[1].text).unwrap();
    assert_eq!(user["agentName"], "Atlas");
    assert_eq!(user["summary"], "talked about bridges");
    assert_eq!(
        user["exchanges"],
        json!([
            {"role": "human", "text": "tell me about bridges"},
            {"role": "ai", "text": "bridges span things"},
        ])
    );
    assert_eq!(user["message"], "and then?");
    assert_eq!(
        user["outcome"],
        json!({"outcome": "delivered", "replyText": "bridges indeed"}),
        "the fold sees what this attempt did; absent fields stay absent"
    );
    assert!(user["outcome"].get("error").is_none());
}

#[test]
fn a_failed_attempt_echoes_its_error_without_a_reply() {
    let envelope = envelope(base("m-failed"));
    let body = CallbackBody::failed(&envelope, "deterministic boom");
    let messages = compaction_messages(&envelope, &context(), &body, BUNDLED_COMPACTION_TEMPLATE);
    let user: Value = serde_json::from_str(&messages[1].text).unwrap();
    assert_eq!(
        user["outcome"],
        json!({"outcome": "failed-deterministic", "error": "deterministic boom"})
    );
    assert!(user["outcome"].get("replyText").is_none());
}

#[test]
fn an_anonymous_agent_omits_the_name_line() {
    let mut wire = base("m-anon");
    wire.as_object_mut().unwrap().remove("agentName");
    let envelope = envelope(wire);
    let body = CallbackBody::delivered(&envelope, "hi".into(), Map::new());
    let messages = compaction_messages(&envelope, &AgentContext::empty(), &body, "template");
    let user: Value = serde_json::from_str(&messages[1].text).unwrap();
    assert!(user.get("agentName").is_none());
    assert_eq!(user["exchanges"], json!([]));
}

#[test]
fn empty_replies_are_not_usable_summaries() {
    assert_eq!(parse_summary(""), None);
}

fn unreachable_store() -> ContextStore {
    let client = redis::Client::open("redis://127.0.0.1:1/").expect("a client always builds");
    let manager = client
        .get_connection_manager_lazy(
            redis::aio::ConnectionManagerConfig::new()
                .set_number_of_retries(0)
                .set_connection_timeout(Some(Duration::from_millis(200))),
        )
        .expect("lazy builds without connecting");
    ContextStore::new(manager, Keys::with_prefix("tessera-test:"), 60)
}

#[tokio::test]
async fn an_unreachable_store_fails_retryable_never_blind() {
    let server = support::mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_context(unreachable_store());
    let err = responder
        .respond(&envelope(base("m-blind")), None, CancellationToken::new())
        .await
        .expect_err("no store, no generation");
    assert!(
        matches!(err, AttemptError::Retryable(_)),
        "the message stays for redelivery: {err:?}"
    );
    assert!(
        server.recorded.bodies().await.is_empty(),
        "nothing generated without continuity"
    );
}

#[tokio::test]
async fn without_a_store_the_stack_keeps_its_shape() {
    // T4's role-shape rows pin this; one row here guards the additive
    // `with_context` default from the T6 side.
    let server = support::mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    );
    responder
        .respond(&envelope(base("m-shape")), None, CancellationToken::new())
        .await
        .expect("generation succeeds");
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
}

#[test]
fn non_delivered_outcomes_compact_to_a_skip() {
    // The compactor needs no network for this row: a failed outcome never
    // touches the store, so even an unreachable store skips cleanly.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let server = support::mock_openai::start().await;
        let compactor = Compactor::new(
            tessera::generation::Generator::openrouter(
                tessera::generation::OpenRouterConfig::new("sk-or-test")
                    .with_base_url(server.base_url.clone()),
            ),
            config(),
            unreachable_store(),
        );
        let envelope = envelope(base("m-skip"));
        let body = CallbackBody::failed(&envelope, "stale-envelope-dropped");
        assert_eq!(
            compactor
                .compact_settled(&envelope, &body, None)
                .await
                .unwrap(),
            Compacted::Skipped
        );
        assert!(server.recorded.bodies().await.is_empty());
    });
}

/// The hermetic exporter seam: one root plus compaction outcomes per attempt.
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

fn trace_attr(span: &SpanData, key: &str) -> Option<Attr> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.clone())
}

fn trace_meta(span: &SpanData, key: &str) -> serde_json::Value {
    let name = format!("langfuse.observation.metadata.{key}");
    let found =
        trace_attr(span, &name).unwrap_or_else(|| panic!("observation metadata {key} is present"));
    let Attr::String(encoded) = found else {
        panic!("observation metadata {key} rides JSON-encoded");
    };
    serde_json::from_str(encoded.as_str()).unwrap()
}

/// T2: a skipped compaction still writes its outcome span, parented onto the
/// settled attempt's trace.
#[test]
fn a_skipped_compaction_writes_its_outcome_span() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let server = support::mock_openai::start().await;
        let exporter = MemoryExporter::default();
        let tracer = Tracer::with_exporter(exporter.clone(), true, None);
        let compactor = Compactor::new(
            tessera::generation::Generator::openrouter(
                tessera::generation::OpenRouterConfig::new("sk-or-test")
                    .with_base_url(server.base_url.clone()),
            ),
            config(),
            unreachable_store(),
        )
        .with_tracer(tracer.clone());
        let attempt = tracer.begin_attempt(&AttemptStart {
            agent_id: "agent-t6",
            interface_id: "web",
            agent_name: Some("Atlas"),
            message_id: "m-skip-span",
            message_text: "and then?",
            ambient: None,
            system_message: None,
            attachments: None,
            model: "mock/compact",
            routing: None,
            inference: Some(serde_json::json!(["mock/compact"])),
            attempt: 1,
            parent: None,
        });
        let parent = attempt
            .span_context()
            .expect("an attempt carries its span context");
        attempt.settle(AttemptSettlement {
            outcome: SettledOutcome::Failed {
                error: "stale-envelope-dropped".into(),
            },
            prompt: None,
            identity: None,
            persona: None,
            tools_guide: None,
            dynamic: None,
            bounds: None,
            legs: vec![],
        });
        let envelope = envelope(base("m-skip-span"));
        let body = CallbackBody::failed(&envelope, "stale-envelope-dropped");
        assert_eq!(
            compactor
                .compact_settled(&envelope, &body, Some(&parent))
                .await
                .unwrap(),
            Compacted::Skipped
        );
        tracer.flush();
        let roots = exporter.roots("tessera.generation");
        assert_eq!(roots.len(), 1);
        let spans = exporter.roots(tessera::observability::COMPACTION_SPAN_NAME);
        assert_eq!(spans.len(), 1, "one compaction span per write");
        assert_eq!(
            spans[0].span_context.trace_id(),
            roots[0].span_context.trace_id(),
            "the compaction span rides the attempt trace"
        );
        assert_eq!(
            spans[0].parent_span_id,
            roots[0].span_context.span_id(),
            "the compaction span parents onto the attempt root"
        );
        assert_eq!(
            trace_meta(&spans[0], "outcome"),
            serde_json::json!("skipped")
        );
        assert!(server.recorded.bodies().await.is_empty());
    });
}
