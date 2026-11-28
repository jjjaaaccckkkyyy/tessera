//! T10: attempt traces. Failing first: `tessera::observability` does not
//! exist yet.
//!
//! A hermetic Tracer over an in-memory exporter: one root span per attempt
//! (`tessera.generation`, user id = agentId, interfaceId/agentName metadata),
//! prompt provenance plus settlement metadata on it, an exporter outage that
//! never fails a reply, and no tracer at all without the key pair.

use std::sync::{Arc, Mutex};

use opentelemetry::Value as Attr;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SpanData, SpanExporter},
};
use serde_json::{Value, json};
use tessera::observability::{
    AttemptSettlement, AttemptStart, DynamicProvenance, InferenceLeg, LegOutcome, PromptProvenance,
    PromptSourceKind, SettledOutcome, Tracer,
};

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

#[derive(Debug)]
struct FailingExporter;

impl SpanExporter for FailingExporter {
    async fn export(&self, _batch: Vec<SpanData>) -> OTelSdkResult {
        Err(opentelemetry_sdk::error::OTelSdkError::InternalFailure(
            "export endpoint down".into(),
        ))
    }
}

fn attr(span: &SpanData, key: &str) -> Option<Attr> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.clone())
}

fn meta(span: &SpanData, key: &str) -> Value {
    let name = format!("langfuse.trace.metadata.{key}");
    let found = attr(span, &name).unwrap_or_else(|| panic!("trace metadata {key} is present"));
    let Attr::String(encoded) = found else {
        panic!("trace metadata {key} rides JSON-encoded");
    };
    serde_json::from_str(encoded.as_str()).unwrap()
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

fn start(agent: &str) -> AttemptStart<'_> {
    AttemptStart {
        agent_id: agent,
        interface_id: "web",
        agent_name: Some("Atlas"),
        message_id: "m-1",
        message_text: "hello",
        ambient: None,
        model: "operator/default",
        routing: None,
        inference: Some(json!(["operator/default"])),
        attempt: 1,
    }
}

fn delivered(text: &str) -> AttemptSettlement {
    AttemptSettlement {
        outcome: SettledOutcome::Delivered {
            reply_text: text.into(),
        },
        prompt: Some(PromptProvenance {
            name: "tessera-core".into(),
            version: 4,
            source: PromptSourceKind::Env,
        }),
        identity: None,
        persona: None,
        dynamic: None,
        bounds: None,
        legs: vec![],
    }
}

#[test]
fn one_trace_per_attempt_with_user_identity_and_settlement_metadata() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-1"));
    attempt.mark_model_start();
    attempt.mark_first_chunk();
    let generation =
        attempt.start_generation("operator/default", r#"[{"role":"user","content":"hello"}]"#);
    generation.finish_success("hello", Some(3), Some(2));
    attempt.settle(delivered("hello"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1, "one root span per attempt");
    let root = &roots[0];
    assert_eq!(
        attr(root, "session.id"),
        Some(Attr::String("agent-1:web".into()))
    );
    assert_eq!(attr(root, "user.id"), Some(Attr::String("agent-1".into())));
    assert_eq!(meta(root, "messageId"), json!("m-1"));
    assert_eq!(meta(root, "agentId"), json!("agent-1"));
    assert_eq!(meta(root, "interfaceId"), json!("web"));
    assert_eq!(meta(root, "agentName"), json!("Atlas"));
    assert_eq!(meta(root, "model"), json!("operator/default"));
    assert_eq!(meta(root, "attempt"), json!(1));
    let consumer = meta(root, "consumer");
    assert!(
        consumer.as_str().is_some_and(|c| c.starts_with("daemon-")),
        "the consumer names the daemon worker"
    );
    assert!(
        !root
            .attributes
            .iter()
            .any(|kv| kv.key.as_str() == "langfuse.trace.metadata.routing"),
        "absent routing leaves no key, never a placeholder"
    );
    let Attr::String(input) = attr(root, "langfuse.observation.input").unwrap() else {
        panic!("input rides JSON-encoded");
    };
    assert_eq!(
        serde_json::from_str::<Value>(input.as_str()).unwrap(),
        json!({"message": "hello"})
    );
    assert_eq!(
        attr(root, "langfuse.observation.output"),
        Some(Attr::String("hello".into()))
    );
    assert_eq!(own_meta(root, "promptName"), json!("tessera-core"));
    assert_eq!(own_meta(root, "promptVersion"), json!(4));
    assert_eq!(own_meta(root, "promptSource"), json!("env"));
    assert!(
        own_meta(root, "ttftMs").as_u64().is_some(),
        "first-chunk latency rides the settled root"
    );
    assert!(
        attr(root, "langfuse.observation.level").is_none(),
        "a delivered attempt is not an error"
    );
}

#[test]
fn a_failed_attempt_is_an_error_trace_with_the_status_message() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-9"));
    attempt.settle(AttemptSettlement {
        outcome: SettledOutcome::Failed {
            error: "model stream idle for 35s".into(),
        },
        prompt: None,
        identity: None,
        persona: None,
        dynamic: None,
        bounds: Some(json!({"totalMs": 45_000, "idleMs": 10_000})),
        legs: vec![InferenceLeg {
            requested_model: "operator/default".into(),
            served_provider: None,
            outcome: LegOutcome::FailedRetryable,
            ttft_ms: None,
            input_tokens: None,
            output_tokens: None,
            reason: None,
        }],
    });
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    let root = &roots[0];
    assert_eq!(
        attr(root, "langfuse.observation.level"),
        Some(Attr::String("ERROR".into()))
    );
    assert!(
        matches!(
            attr(root, "langfuse.observation.status_message"),
            Some(Attr::String(_))
        ),
        "the status message names the failure"
    );
    assert_eq!(
        own_meta(root, "generationBounds"),
        json!({"totalMs": 45_000, "idleMs": 10_000})
    );
    assert_eq!(
        own_meta(root, "inferenceLegs"),
        json!([{"requestedModel": "operator/default", "outcome": "failed-retryable"}])
    );
}

#[test]
fn dynamic_provenance_names_the_level_and_the_empty_marker() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-2"));
    attempt.settle(AttemptSettlement {
        dynamic: Some(DynamicProvenance {
            name: "empty-dyn".into(),
            version: 9,
            empty: true,
        }),
        ..delivered("reply")
    });
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(own_meta(&roots[0], "dynamicPromptName"), json!("empty-dyn"));
    assert_eq!(own_meta(&roots[0], "dynamicPromptVersion"), json!(9));
    assert_eq!(own_meta(&roots[0], "dynamicPromptEmpty"), json!(true));
}

#[test]
fn an_exporter_outage_never_fails_a_reply_and_flush_still_resolves() {
    let tracer = Tracer::with_exporter(FailingExporter, true, None);
    let attempt = tracer.begin_attempt(&start("agent-3"));
    attempt.settle(delivered("still fine"));
    tracer.flush();
}

#[test]
fn without_the_key_pair_there_is_no_tracer_and_no_spans() {
    let tracer = Tracer::disabled();
    assert!(!tracer.enabled());
    let attempt = tracer.begin_attempt(&start("agent-4"));
    attempt.mark_model_start();
    attempt.mark_first_chunk();
    let generation = attempt.start_generation("operator/default", "[]");
    generation.finish_success("untraced", None, None);
    attempt.settle(delivered("untraced"));
    tracer.flush();
}

#[test]
fn the_mask_off_posture_exports_ambient_values_verbatim() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), false, None);
    let ambient =
        json!({"timezone": "Europe/Paris", "locale": "fr-FR", "location": {"city": "Paris"}});
    let attempt = tracer.begin_attempt(&AttemptStart {
        ambient: Some(&ambient),
        message_text: "ambient hello",
        ..start("agent-5")
    });
    attempt.settle(delivered("ambient reply"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    let Attr::String(input) = attr(&roots[0], "langfuse.observation.input").unwrap() else {
        panic!("input rides encoded");
    };
    assert_eq!(
        serde_json::from_str::<Value>(input.as_str()).unwrap(),
        json!({
            "message": "ambient hello",
            "ambient": {"timezone": "Europe/Paris", "locale": "fr-FR", "location": {"city": "Paris"}},
        })
    );
}

#[test]
fn the_mask_on_posture_redacts_values_with_member_names_surviving() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let ambient =
        json!({"timezone": "Europe/Paris", "locale": "fr-FR", "location": {"city": "Paris"}});
    let attempt = tracer.begin_attempt(&AttemptStart {
        ambient: Some(&ambient),
        ..start("agent-6")
    });
    attempt.settle(delivered("ambient reply"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    let Attr::String(input) = attr(&roots[0], "langfuse.observation.input").unwrap() else {
        panic!("input rides encoded");
    };
    assert_eq!(
        serde_json::from_str::<Value>(input.as_str()).unwrap(),
        json!({
            "message": "hello",
            "ambient": {"timezone": "[masked]", "locale": "[masked]", "location": "[masked]"},
        })
    );
}

#[test]
fn tool_observations_ride_as_child_spans_of_the_attempt() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-7"));
    attempt.record_tool_observation("web_search", true, None);
    attempt.record_tool_observation("web_fetch", false, Some("fetch timed out"));
    attempt.settle(delivered("reply"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    let tools = exporter.roots(tessera::observability::TOOL_SPAN_NAME);
    assert_eq!(tools.len(), 2, "one observation span per executed call");
    for tool in &tools {
        assert_eq!(
            tool.span_context.trace_id(),
            roots[0].span_context.trace_id(),
            "tool observations parent onto the attempt trace"
        );
        assert_eq!(
            tool.parent_span_id,
            roots[0].span_context.span_id(),
            "tool observations parent onto the attempt root"
        );
        assert_eq!(
            attr(tool, "session.id"),
            Some(Attr::String("agent-7:web".into()))
        );
    }
    assert_eq!(own_meta(&tools[0], "tool"), json!("web_search"));
    assert!(
        attr(&tools[0], "langfuse.observation.level").is_none(),
        "an ok observation is not an error"
    );
    assert_eq!(own_meta(&tools[1], "tool"), json!("web_fetch"));
    assert_eq!(
        attr(&tools[1], "langfuse.observation.level"),
        Some(Attr::String("ERROR".into()))
    );
    assert!(
        matches!(
            attr(&tools[1], "langfuse.observation.status_message"),
            Some(Attr::String(_))
        ),
        "the failed observation names the failure"
    );
}

#[test]
fn settlement_carries_steering_ids_cost_and_generation_id() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-8"));
    attempt.set_steering_applied(vec!["steer-1".into(), "steer-2".into()]);
    attempt.set_terminal_outcome(Some("gen-1".into()), Some(0.001));
    attempt.settle(delivered("reply"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(
        own_meta(&roots[0], "steeringApplied"),
        json!(["steer-1", "steer-2"])
    );
    assert_eq!(own_meta(&roots[0], "generationId"), json!("gen-1"));
    assert_eq!(own_meta(&roots[0], "costUsd"), json!(0.001));
}

#[test]
fn a_failed_attempt_carries_the_generation_id_but_no_steering() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-9"));
    attempt.set_terminal_outcome(Some("gen-9".into()), None);
    attempt.settle(AttemptSettlement {
        outcome: SettledOutcome::Failed {
            error: "boom".into(),
        },
        prompt: None,
        identity: None,
        persona: None,
        dynamic: None,
        bounds: None,
        legs: vec![],
    });
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(own_meta(&roots[0], "generationId"), json!("gen-9"));
    assert!(
        attr(&roots[0], "langfuse.observation.metadata.costUsd").is_none(),
        "no cost without a measured spend"
    );
    assert!(
        attr(&roots[0], "langfuse.observation.metadata.steeringApplied").is_none(),
        "no steering without applied ids"
    );
}

#[test]
fn compaction_writes_an_outcome_span_parented_on_the_attempt() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-10"));
    let parent = attempt
        .span_context()
        .expect("an attempt carries its span context");
    attempt.settle(delivered("reply"));
    tracer.write_compaction(&parent, "compacted");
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
    assert_eq!(own_meta(&spans[0], "outcome"), json!("compacted"));
}
