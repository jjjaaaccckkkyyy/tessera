//! T10: attempt traces. Failing first: `tessera::observability` does not
//! exist yet.
//!
//! A hermetic Tracer over an in-memory exporter: one root span per attempt
//! (`tessera.generation`, user id = userId, interfaceId/userName metadata),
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
    AgentPromptOrigin, AgentPromptProvenance, AttemptSettlement, AttemptStart,
    GenerationAttribution, InferenceLeg, LegOutcome, PromptProvenance, PromptSourceKind,
    SettledOutcome, Tracer,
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
        user_id: agent,
        session_id: "web",
        interface_id: "web",
        outlet_service: "sse",
        user_name: Some("Atlas"),
        generation_id: "m-1",
        prompt: "hello",
        ambient: None,
        system_message: None,
        attachments: None,
        model: "operator/default",
        routing: None,
        inference: Some(json!(["operator/default"])),
        attempt: 1,
        parent: None,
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
        tools_guide: None,
        agent_prompt: None,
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
    let generation = attempt.start_generation(
        "operator/default",
        r#"[{"role":"user","content":"hello"}]"#,
        &[],
    );
    generation.finish_success(
        "hello",
        Some(3),
        Some(2),
        GenerationAttribution {
            served_model: Some("mock"),
            served_provider: Some("MockProvider"),
            request_id: Some("req-1"),
            ..Default::default()
        },
    );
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
    assert_eq!(meta(root, "generationId"), json!("m-1"));
    assert_eq!(meta(root, "userId"), json!("agent-1"));
    assert_eq!(meta(root, "interfaceId"), json!("web"));
    assert_eq!(meta(root, "userName"), json!("Atlas"));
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
fn tools_guide_provenance_rides_the_settled_metadata() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-1"));
    let mut settlement = delivered("hello");
    settlement.tools_guide = Some(PromptProvenance {
        name: "tessera-tools-guide".into(),
        version: 3,
        source: PromptSourceKind::Env,
    });
    attempt.settle(settlement);
    tracer.flush();
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(
        own_meta(&roots[0], "toolsGuidePromptName"),
        json!("tessera-tools-guide")
    );
    assert_eq!(own_meta(&roots[0], "toolsGuidePromptVersion"), json!(3));
    assert_eq!(own_meta(&roots[0], "toolsGuidePromptSource"), json!("env"));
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
        tools_guide: None,
        agent_prompt: None,
        bounds: Some(json!({"totalMs": 45_000, "idleMs": 10_000})),
        legs: vec![InferenceLeg {
            requested_service: "openrouter".into(),
            requested_model: "operator/default".into(),
            served_service: None,
            served_model: None,
            served_provider: None,
            request_id: None,
            provider_generation_id: None,
            fallback_reason: None,
            cost_estimated: false,
            outcome: LegOutcome::FailedRetryable,
            ttft_ms: None,
            input_tokens: None,
            output_tokens: None,
            cached_input_tokens: None,
            reasoning_tokens: None,
            cost_usd: None,
            reason: None,
            tool_count: None,
            tool_definition_bytes: None,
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
        json!([{"requestedService": "openrouter", "requestedModel": "operator/default", "outcome": "failed-retryable"}])
    );
}

#[test]
fn inference_legs_include_tool_count_and_bytes_only_when_present() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-tools-meta"));
    let specs = vec![
        tessera::generation::ToolSpec {
            name: "inspect".into(),
            description: "Read a file".into(),
            parameters: json!({"type": "object"}),
        },
        tessera::generation::ToolSpec {
            name: "measure".into(),
            description: "Größe in µm".into(),
            parameters: json!({"type": "object"}),
        },
    ];
    let (count, bytes) = tessera::generation::tool_definitions_size(&specs).unwrap();
    assert_eq!(count, 2);
    assert!(tessera::generation::tool_definitions_size(&[]).is_none());
    let expected_bytes: usize = specs
        .iter()
        .map(|spec| {
            json!({
                "type": "function",
                "function": {
                    "name": spec.name,
                    "description": spec.description,
                    "parameters": spec.parameters,
                }
            })
            .to_string()
            .len()
        })
        .sum();
    assert_eq!(bytes, expected_bytes);
    attempt.settle(AttemptSettlement {
        legs: vec![
            InferenceLeg {
                requested_service: "openrouter".into(),
                requested_model: "primary/model".into(),
                served_service: None,
                served_model: None,
                served_provider: None,
                request_id: None,
                provider_generation_id: None,
                fallback_reason: None,
                cost_estimated: false,
                outcome: LegOutcome::FailedRetryable,
                reason: Some("http 503".into()),
                ttft_ms: None,
                input_tokens: None,
                output_tokens: None,
                cached_input_tokens: None,
                reasoning_tokens: None,
                cost_usd: None,
                tool_count: Some(count),
                tool_definition_bytes: Some(bytes),
            },
            InferenceLeg {
                requested_service: "openrouter".into(),
                requested_model: "fallback/model".into(),
                served_service: Some("openrouter".into()),
                served_model: Some("fallback/model".into()),
                served_provider: None,
                request_id: None,
                provider_generation_id: None,
                fallback_reason: Some("http 503".into()),
                cost_estimated: false,
                outcome: LegOutcome::Completed,
                reason: None,
                ttft_ms: Some(12),
                input_tokens: Some(10),
                output_tokens: Some(5),
                cached_input_tokens: None,
                reasoning_tokens: None,
                cost_usd: None,
                tool_count: Some(count),
                tool_definition_bytes: Some(bytes),
            },
        ],
        ..delivered("ok")
    });
    tracer.flush();
    let roots = exporter.roots("tessera.generation");
    let legs = own_meta(&roots[0], "inferenceLegs");
    let arr = legs.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    for leg in arr {
        assert_eq!(leg["toolCount"], json!(2));
        assert_eq!(leg["toolDefinitionBytes"], json!(expected_bytes));
    }
}

#[test]
fn agent_prompt_provenance_records_origin_revision_and_sha256_prefix() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-2"));
    let prov = AgentPromptProvenance::from_body(AgentPromptOrigin::Agent, 9, "Be direct.");
    let expected_sha = prov.sha256.clone();
    assert_eq!(expected_sha.len(), 16);
    attempt.settle(AttemptSettlement {
        agent_prompt: Some(prov),
        ..delivered("reply")
    });
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(own_meta(&roots[0], "agentPromptOrigin"), json!("agent"));
    assert_eq!(own_meta(&roots[0], "agentPromptRevision"), json!(9));
    assert_eq!(
        own_meta(&roots[0], "agentPromptSha256"),
        json!(expected_sha)
    );
}

#[test]
fn absent_agent_prompt_omits_agent_prompt_metadata() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-3"));
    attempt.settle(delivered("reply"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    for key in [
        "agentPromptOrigin",
        "agentPromptRevision",
        "agentPromptSha256",
    ] {
        let name = format!("langfuse.observation.metadata.{key}");
        assert!(
            attr(&roots[0], &name).is_none(),
            "{key} must be omitted when no Agent prompt was injected"
        );
    }
}

#[test]
fn a_priced_leg_reports_cost_details_and_served_attribution() {
    use tessera::generation::CostDetails;
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-5"));
    let generation = attempt.start_generation("glm-5.3-flash", "[]", &[]);
    let details = CostDetails {
        total: Some(0.00000399),
        input: Some(0.00000294),
        output: Some(0.00000105),
        input_cache_read: None,
    };
    let router = json!({"strategy": "fallback", "region": "eu"});
    generation.finish_success(
        "done",
        Some(42),
        Some(7),
        GenerationAttribution {
            served_model: Some("served-mock"),
            served_provider: Some("MockProvider"),
            request_id: Some("req-9"),
            router_metadata: Some(&router),
            cost_details: Some(&details),
            ..Default::default()
        },
    );
    attempt.settle(delivered("done"));
    tracer.flush();

    let legs: Vec<_> = exporter
        .spans
        .lock()
        .unwrap()
        .iter()
        .filter(|span| span.name == "tessera.generation.inference")
        .cloned()
        .collect();
    assert_eq!(legs.len(), 1, "one leg span finished");
    let leg = &legs[0];
    let Attr::String(cost) = attr(leg, "langfuse.observation.cost_details").unwrap() else {
        panic!("cost details ride the leg");
    };
    assert_eq!(
        serde_json::from_str::<Value>(cost.as_str()).unwrap(),
        json!({"total": 0.00000399, "input": 0.00000294, "output": 0.00000105}),
        "unpriced members omitted, never zero-filled"
    );
    let Attr::String(served) = attr(leg, "langfuse.observation.served_model").unwrap() else {
        panic!("the served model rides the leg");
    };
    assert_eq!(served.as_str(), "served-mock");
    assert_eq!(own_meta(leg, "servedProvider"), json!("MockProvider"));
    assert_eq!(own_meta(leg, "requestId"), json!("req-9"));
    assert_eq!(own_meta(leg, "openrouter"), router);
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
    let generation = attempt.start_generation("operator/default", "[]", &[]);
    generation.finish_success(
        "untraced",
        None,
        None,
        GenerationAttribution {
            ..Default::default()
        },
    );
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
        prompt: "ambient hello",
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
fn attempt_input_forwards_system_message_without_root_metadata_key() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), false, None);
    let attempt = tracer.begin_attempt(&AttemptStart {
        system_message: Some("  Caller instruction  "),
        ..start("agent-sysmsg")
    });
    attempt.settle(delivered("ok"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    let Attr::String(input) = attr(&roots[0], "langfuse.observation.input").unwrap() else {
        panic!("input rides encoded");
    };
    let parsed: Value = serde_json::from_str(input.as_str()).unwrap();
    assert_eq!(parsed["systemMessage"], json!("  Caller instruction  "));
    assert!(
        attr(&roots[0], "langfuse.trace.metadata.systemMessage").is_none(),
        "systemMessage never adds a root metadata key"
    );
}

#[test]
fn tool_observations_ride_as_member_spans_of_a_round() {
    use tessera::generation::{ToolCallReport, ToolShrinkTelemetry};
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-7"));
    let search = ToolCallReport {
        tool: "web_search".into(),
        call_id: Some("call-search-1".into()),
        ok: true,
        error: None,
        latency_ms: 12,
        started_at_ms: Some(1_700_000_000_000),
        ended_at_ms: Some(1_700_000_000_012),
        result_count: 3,
        provider: Some("brave".into()),
        tier: Some(vec!["brave".into()]),
        served_mode: None,
        fetch: None,
        input: Some(r#"{"query":"mars news"}"#.into()),
        shrink: None,
        ask: Some(vec!["content".into()]),
        output: r#"[{"title":"mars"}]"#.into(),
        round_index: 0,
    };
    let fetch = ToolCallReport {
        tool: "web_fetch".into(),
        call_id: Some("call-fetch-1".into()),
        ok: false,
        error: Some("fetch timed out".into()),
        latency_ms: 34,
        started_at_ms: Some(1_700_000_000_005),
        ended_at_ms: Some(1_700_000_000_039),
        result_count: 0,
        provider: None,
        tier: None,
        served_mode: None,
        fetch: None,
        input: Some(r#"{"method":"GET","url":"http://x/"}"#.into()),
        shrink: Some(ToolShrinkTelemetry {
            method: "markdown".into(),
            outcome: "fallback-cut".into(),
        }),
        ask: None,
        output: r#"{"error":"fetch timed out"}"#.into(),
        round_index: 0,
    };
    let mut round = attempt.start_tool_round();
    round.set_io(
        r#"[{"tool":"web_search","arguments":{"image":"data:image/png;base64,AAAA"}}]"#,
        r#"[{"tool":"web_search","ok":true,"output":"ok"}]"#,
    );
    attempt.record_tool_observation(&search, Some(&round));
    attempt.record_tool_observation(&fetch, Some(&round));
    round.end();
    attempt.settle(delivered("reply"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    let rounds = exporter.roots(tessera::observability::TOOL_ROUND_SPAN_NAME);
    assert_eq!(rounds.len(), 1, "one round span per executed batch");
    assert_eq!(
        rounds[0].parent_span_id,
        roots[0].span_context.span_id(),
        "rounds parent onto the attempt root"
    );
    let Attr::String(round_in) = attr(&rounds[0], "langfuse.observation.input").unwrap() else {
        panic!("round input present");
    };
    assert!(
        !round_in.as_str().contains("data:image/png;base64,AAAA"),
        "round input goes through data-URL redaction: {round_in}"
    );
    assert_eq!(
        attr(&rounds[0], "langfuse.observation.output"),
        Some(Attr::String(
            r#"[{"tool":"web_search","ok":true,"output":"ok"}]"#.into()
        ))
    );
    let tools = exporter.roots(tessera::observability::TOOL_SPAN_NAME);
    assert_eq!(tools.len(), 2, "one observation span per executed call");
    for tool in &tools {
        assert_eq!(
            tool.span_context.trace_id(),
            roots[0].span_context.trace_id(),
            "tool observations ride the attempt trace"
        );
        assert_eq!(
            tool.parent_span_id,
            rounds[0].span_context.span_id(),
            "tool observations parent onto their round"
        );
        assert_eq!(
            attr(tool, "session.id"),
            Some(Attr::String("agent-7:web".into()))
        );
    }
    assert_eq!(own_meta(&tools[0], "tool"), json!("web_search"));
    assert_eq!(
        attr(&tools[0], "gen_ai.tool.name"),
        Some(Attr::String("web_search".into()))
    );
    assert_eq!(
        attr(&tools[0], "gen_ai.tool.call.id"),
        Some(Attr::String("call-search-1".into()))
    );
    assert_eq!(
        attr(&tools[0], "gen_ai.tool.call.arguments"),
        Some(Attr::String(r#"{"query":"mars news"}"#.into()))
    );
    assert_eq!(
        attr(&tools[0], "gen_ai.tool.call.result"),
        Some(Attr::String(r#"[{"title":"mars"}]"#.into()))
    );
    assert!(tools[0].start_time <= tools[0].end_time);
    assert!(
        attr(&tools[0], "langfuse.observation.level").is_none(),
        "an ok observation is not an error"
    );
    let Attr::String(input) = attr(&tools[0], "langfuse.observation.input").unwrap() else {
        panic!("the call arguments ride the span input");
    };
    assert_eq!(input.as_str(), r#"{"query":"mars news"}"#);
    let Attr::String(output) = attr(&tools[0], "langfuse.observation.output").unwrap() else {
        panic!("the answered observation rides the span output");
    };
    assert_eq!(output.as_str(), r#"[{"title":"mars"}]"#);
    assert_eq!(own_meta(&tools[0], "provider"), json!("brave"));
    assert_eq!(own_meta(&tools[0], "ask"), json!(["content"]));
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
    attempt.set_steering_applied(vec!["steer-1".into(), "steer-2".into()], 0);
    attempt.set_terminal_outcome(Some("gen-1".into()), Some(0.001));
    attempt.settle(delivered("reply"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(
        own_meta(&roots[0], "steeringApplied"),
        json!(["steer-1", "steer-2"])
    );
    assert_eq!(own_meta(&roots[0], "steeringBoundary"), json!(0));
    assert_eq!(own_meta(&roots[0], "providerGenerationId"), json!("gen-1"));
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
        tools_guide: None,
        agent_prompt: None,
        bounds: None,
        legs: vec![],
    });
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(own_meta(&roots[0], "providerGenerationId"), json!("gen-9"));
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
    tracer.write_compaction(tessera::observability::CompactionWrite {
        parent: Some(&parent),
        trace_context: None,
        outcome: tessera::observability::CompactionOutcome::Compacted,
        model: Some("glm-5.3-flash"),
        prompt: Some(tessera::observability::CompactionPromptMeta {
            name: "tessera-bundled-compaction".into(),
            version: 0,
            source: tessera::observability::PromptSourceKind::Bundled,
            is_fallback: true,
        }),
        usage: None,
        provider_generation_id: Some("gen-10"),
        gate: None,
        input: None,
        output: None,
    });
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
    assert_eq!(
        own_meta(&spans[0], "promptName"),
        json!("tessera-bundled-compaction")
    );
    assert_eq!(own_meta(&spans[0], "promptIsFallback"), json!(true));
    assert_eq!(own_meta(&spans[0], "providerGenerationId"), json!("gen-10"));
}

#[test]
fn a_failed_compaction_ends_error_with_gate_metadata() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-11"));
    let parent = attempt
        .span_context()
        .expect("an attempt carries its span context");
    attempt.settle(delivered("reply"));
    tracer.write_compaction(tessera::observability::CompactionWrite {
        parent: Some(&parent),
        trace_context: None,
        outcome: tessera::observability::CompactionOutcome::InferenceFailed,
        model: Some("glm-5.3-flash"),
        prompt: None,
        usage: None,
        provider_generation_id: None,
        gate: Some("inference-timeout"),
        input: None,
        output: None,
    });
    tracer.flush();

    let spans = exporter.roots(tessera::observability::COMPACTION_SPAN_NAME);
    assert_eq!(spans.len(), 1);
    assert_eq!(
        attr(&spans[0], "langfuse.observation.level"),
        Some(opentelemetry::Value::String("ERROR".into()))
    );
    assert_eq!(
        attr(&spans[0], "langfuse.observation.status_message"),
        Some(opentelemetry::Value::String(
            "compaction inference failed".into()
        ))
    );
    assert_eq!(own_meta(&spans[0], "gate"), json!("inference-timeout"));
}

#[test]
fn a_parentless_compaction_write_roots_its_own_trace() {
    use tessera::observability::{CompactionOutcome, CompactionTraceContext, CompactionWrite};
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    tracer.write_compaction(CompactionWrite {
        parent: None,
        trace_context: Some(CompactionTraceContext {
            user_id: "agent-12".into(),
            interface_id: "web".into(),
            generation_id: "m-12".into(),
        }),
        outcome: CompactionOutcome::Skipped,
        model: None,
        prompt: None,
        usage: None,
        provider_generation_id: None,
        gate: Some("under-cap"),
        input: None,
        output: None,
    });
    tracer.flush();

    let spans = exporter.roots(tessera::observability::COMPACTION_SPAN_NAME);
    assert_eq!(spans.len(), 1, "one compaction span per write");
    assert_eq!(
        spans[0].parent_span_id,
        opentelemetry::trace::SpanId::INVALID,
        "a parentless write roots its own trace"
    );
    assert_eq!(
        attr(&spans[0], "langfuse.trace.metadata.userId"),
        Some(opentelemetry::Value::String(
            "\"agent-12\"".to_owned().into()
        )),
        "the trace context still ties the root to the push"
    );
    assert_eq!(own_meta(&spans[0], "outcome"), json!("skipped"));
    assert_eq!(own_meta(&spans[0], "gate"), json!("under-cap"));
    let Attr::String(input_json) = attr(&spans[0], "langfuse.observation.input").unwrap() else {
        panic!("compaction input present");
    };
    let input_val: Value = serde_json::from_str(input_json.as_str()).unwrap();
    assert_eq!(input_val["action"], json!("compaction_check"));
    assert_eq!(input_val["gate"], json!("under-cap"));
    let Attr::String(output_json) = attr(&spans[0], "langfuse.observation.output").unwrap() else {
        panic!("compaction output present");
    };
    let output_val: Value = serde_json::from_str(output_json.as_str()).unwrap();
    assert_eq!(output_val["skipped"], json!(true));
    assert_eq!(output_val["outcome"], json!("skipped"));
    assert_eq!(output_val["reason"], json!("under-cap"));
    assert!(
        attr(&spans[0], "langfuse.observation.type").is_none(),
        "skipped compaction without model/usage remains a plain span"
    );
}

#[test]
fn compaction_reports_full_usage_and_cost_details() {
    use tessera::observability::{CompactionOutcome, CompactionTraceContext, CompactionWrite};
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let usage = tessera::generation::Usage {
        input_tokens: Some(1_000),
        output_tokens: Some(250),
        reasoning_tokens: Some(40),
        cached_input_tokens: Some(300),
        cost_usd: Some(0.000141),
        cost_estimated: true,
        router_metadata: None,
        cost_details: Some(tessera::generation::CostDetails {
            total: Some(0.000141),
            input: Some(0.000042),
            output: Some(0.0000975),
            input_cache_read: Some(0.0000015),
        }),
    };
    tracer.write_compaction(CompactionWrite {
        parent: None,
        trace_context: Some(CompactionTraceContext {
            user_id: "agent-cmp-cost".into(),
            interface_id: "web".into(),
            generation_id: "m-cmp-cost".into(),
        }),
        outcome: CompactionOutcome::Compacted,
        model: Some("deepseek-v4.1-flash"),
        prompt: None,
        usage: Some(&usage),
        provider_generation_id: Some("gen-cmp-1"),
        gate: None,
        input: None,
        output: None,
    });
    tracer.flush();

    let spans = exporter.roots(tessera::observability::COMPACTION_SPAN_NAME);
    assert_eq!(spans.len(), 1);
    assert_eq!(
        attr(&spans[0], "langfuse.observation.type"),
        Some(Attr::String("generation".into()))
    );
    let Attr::String(usage_json) = attr(&spans[0], "langfuse.observation.usage_details").unwrap()
    else {
        panic!("usage_details present");
    };
    assert_eq!(
        serde_json::from_str::<Value>(usage_json.as_str()).unwrap(),
        json!({
            "input": 700,
            "output": 210,
            "input_cache_read": 300,
            "reasoning": 40
        })
    );
    let Attr::String(cost_json) = attr(&spans[0], "langfuse.observation.cost_details").unwrap()
    else {
        panic!("cost_details present");
    };
    assert_eq!(
        serde_json::from_str::<Value>(cost_json.as_str()).unwrap(),
        json!({
            "total": 0.000141,
            "input": 0.000042,
            "output": 0.0000975,
            "input_cache_read": 0.0000015
        })
    );
    assert_eq!(own_meta(&spans[0], "costEstimated"), json!(true));
    assert_eq!(own_meta(&spans[0], "costUsd"), json!(0.000141));
}

#[test]
fn a_ferried_parent_roots_the_attempt_in_the_intake_trace() {
    use tessera::envelope::parse_traceparent;
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let parent = parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .expect("the ferry parses");
    let mut ferry = start("agent-ferry");
    ferry.parent = Some(&parent);
    let attempt = tracer.begin_attempt(&ferry);
    attempt.settle(delivered("ferried reply"));
    tracer.flush();

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(roots[0].span_context.trace_id(), parent.trace_id());
    assert_eq!(roots[0].parent_span_id, parent.span_id());
    assert_ne!(roots[0].span_context.span_id(), parent.span_id());

    // Without the ferry the attempt opens a fresh trace.
    let lone = tracer.begin_attempt(&start("agent-lone"));
    lone.settle(delivered("lone reply"));
    tracer.flush();
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 2);
    assert_ne!(roots[1].span_context.trace_id(), parent.trace_id());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn production_tracer_exports_otlp_batches_over_http_inside_tokio() {
    use axum::{
        Router,
        body::Bytes,
        extract::State,
        http::{HeaderMap, StatusCode, header},
        routing::post,
    };
    use base64::Engine as _;
    use tessera_core::types::{LangfuseConfig, LangfuseCredentials};

    type Recorded = Arc<Mutex<Vec<(Option<String>, Option<String>, usize)>>>;

    let recorded: Recorded = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/api/public/otel/v1/traces",
            post(
                |State(log): State<Recorded>, headers: HeaderMap, body: Bytes| async move {
                    let auth = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let content_type = headers
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    log.lock().unwrap().push((auth, content_type, body.len()));
                    StatusCode::OK
                },
            ),
        )
        .with_state(recorded.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback OTLP receiver");
    let addr = listener.local_addr().expect("receiver local addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tracer = Tracer::new(&LangfuseConfig {
        credentials: Some(LangfuseCredentials {
            public_key: "pk-test".into(),
            secret_key: "sk-test".into(),
        }),
        base_url: format!("http://{addr}"),
        environment: Some("test".into()),
        ..LangfuseConfig::empty()
    });
    let attempt = tracer.begin_attempt(&start("agent-otlp"));
    attempt.settle(delivered("otlp reply"));
    tracer.flush();
    drop(tracer);

    server.abort();

    let captured = recorded.lock().unwrap();
    let expected_auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("pk-test:sk-test")
    );
    assert_eq!(
        captured.len(),
        1,
        "expected exactly one OTLP batch POST, got {captured:?}"
    );
    assert_eq!(captured[0].0.as_deref(), Some(expected_auth.as_str()));
    assert!(
        captured[0]
            .1
            .as_deref()
            .is_some_and(|ct| ct.contains("application/x-protobuf")),
        "unexpected content-type: {:?}",
        captured[0].1
    );
    assert!(captured[0].2 > 0, "expected non-empty OTLP protobuf body");
}

#[test]
fn masking_processor_masks_ambient_inside_wrapped_messages_without_touching_tools() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let attempt = tracer.begin_attempt(&start("agent-mask-tools"));
    let tool = tessera::generation::ToolSpec {
        name: "web_search".into(),
        description: "Search the web (timezone: Europe/Paris should stay literal)".into(),
        parameters: json!({
            "type": "object",
            "properties": { "query": { "type": "string" } },
            "required": ["query"],
        }),
    };
    let raw_messages = json!([
        {
            "role": "user",
            "content": [
                {
                    "type": "text",
                    "text": "<system-reminder type=\"ambient\">Current time (UTC): 2026-12-24T15:29Z. The human is in Paris (timezone: Europe/Paris; locale: fr-FR).</system-reminder>"
                },
                { "type": "text", "text": "find news" }
            ]
        }
    ])
    .to_string();
    let generation = attempt.start_generation(
        "operator/default",
        &raw_messages,
        std::slice::from_ref(&tool),
    );
    generation.finish_success("ok", Some(10), Some(5), GenerationAttribution::default());
    attempt.settle(delivered("ok"));
    tracer.flush();

    let spans = exporter.roots(tessera::observability::INFERENCE_SPAN_NAME);
    assert_eq!(spans.len(), 1);
    let Attr::String(input_str) = attr(&spans[0], "langfuse.observation.input").unwrap() else {
        panic!("input is string");
    };
    let input_json: Value = serde_json::from_str(input_str.as_str()).unwrap();
    let ambient_text = input_json["messages"][0]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert_eq!(
        ambient_text,
        "> Current time (UTC): 2026-12-24T15:29Z. The human is in [masked] (timezone: [masked]; locale: [masked]).\n\n"
    );
    let user_text = input_json["messages"][0]["content"][1]["text"]
        .as_str()
        .unwrap();
    let joined = format!("{ambient_text}{user_text}");
    assert!(
        joined.ends_with("\n\nfind news"),
        "joining all-text parts with empty string must keep paragraph break: {joined:?}"
    );
    assert!(
        !ambient_text.contains("<system-reminder"),
        "ambient XML tags must be formatted as blockquote: {ambient_text}"
    );
    assert_eq!(
        input_json["tools"][0]["function"]["description"],
        json!(tool.description),
        "tools description must remain untouched"
    );
    let Attr::String(defs_str) = attr(&spans[0], "gen_ai.tool.definitions").unwrap() else {
        panic!("gen_ai.tool.definitions is string");
    };
    let defs_json: Value = serde_json::from_str(defs_str.as_str()).unwrap();
    assert_eq!(defs_json[0]["name"], json!("web_search"));
    assert_eq!(defs_json[0]["description"], json!(tool.description));
}

#[test]
fn masking_processor_quotes_all_system_reminders_even_when_mask_off_without_touching_tools() {
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), false, None);
    let attempt = tracer.begin_attempt(&start("agent-quote-off"));
    let tool = tessera::generation::ToolSpec {
        name: "web_search".into(),
        description: "Keep <system-reminder type=\"ambient\">literal</system-reminder>".into(),
        parameters: json!({"type": "object"}),
    };
    let hint =
        "<system-reminder type=\"runtime-turn-hint\">Completed tool turns: 1.</system-reminder>";
    let raw_messages = json!([
        {
            "role": "user",
            "content": [
                {
                    "type": "text",
                    "text": "<system-reminder type=\"ambient\">Current time (UTC): 2026-12-24T15:29Z. The human is in Paris (timezone: Europe/Paris; locale: fr-FR).</system-reminder>"
                },
                { "type": "text", "text": "find news" },
                { "type": "text", "text": hint }
            ]
        },
        { "role": "user", "content": hint }
    ])
    .to_string();
    let generation = attempt.start_generation(
        "operator/default",
        &raw_messages,
        std::slice::from_ref(&tool),
    );
    generation.finish_success("ok", Some(10), Some(5), GenerationAttribution::default());
    attempt.settle(delivered("ok"));
    tracer.flush();

    let spans = exporter.roots(tessera::observability::INFERENCE_SPAN_NAME);
    assert_eq!(spans.len(), 1);
    let Attr::String(input_str) = attr(&spans[0], "langfuse.observation.input").unwrap() else {
        panic!("input is string");
    };
    let input_json: Value = serde_json::from_str(input_str.as_str()).unwrap();
    let ambient_text = input_json["messages"][0]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert_eq!(
        ambient_text,
        "> Current time (UTC): 2026-12-24T15:29Z. The human is in Paris (timezone: Europe/Paris; locale: fr-FR).\n\n"
    );
    assert_eq!(
        input_json["messages"][0]["content"][1]["text"],
        json!("find news")
    );
    let trailing_hint = input_json["messages"][0]["content"][2]["text"]
        .as_str()
        .unwrap();
    assert_eq!(trailing_hint, "\n\n> Completed tool turns: 1.");
    let standalone_hint = input_json["messages"][1]["content"].as_str().unwrap();
    assert_eq!(standalone_hint, "> Completed tool turns: 1.");
    let serialized_messages = serde_json::to_string(&input_json["messages"]).unwrap();
    assert!(
        !serialized_messages.contains("<system-reminder"),
        "traced messages must not retain raw <system-reminder> tags: {serialized_messages}"
    );
    assert_eq!(
        input_json["tools"][0]["function"]["description"],
        json!(tool.description),
        "tools description must remain untouched"
    );
}

#[test]
fn thread_session_id_is_exported_without_user_prefix() {
    use tessera::generation::ToolCallReport;

    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), false, None);
    let mut attempt_start = start("user-uuid-1");
    attempt_start.session_id = "thr-e8b494de39144ace90df0704f19e5992";
    let attempt = tracer.begin_attempt(&attempt_start);

    let generation = attempt.start_generation("operator/default", "[]", &[]);
    generation.finish_success("ok", Some(5), Some(3), GenerationAttribution::default());

    let call = ToolCallReport {
        tool: "memory_recall".into(),
        call_id: Some("call-1".into()),
        ok: true,
        error: None,
        latency_ms: 5,
        started_at_ms: Some(1_700_000_000_000),
        ended_at_ms: Some(1_700_000_000_005),
        result_count: 1,
        provider: None,
        tier: None,
        served_mode: None,
        fetch: None,
        input: Some(r#"{"query":"hi"}"#.into()),
        shrink: None,
        ask: None,
        output: "{}".into(),
        round_index: 0,
    };
    let round = attempt.start_tool_round();
    attempt.record_tool_observation(&call, Some(&round));
    round.end();
    attempt.settle(delivered("ok"));
    tracer.flush();

    let expected = Some(Attr::String("thr-e8b494de39144ace90df0704f19e5992".into()));
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(attr(&roots[0], "session.id"), expected);
    assert_eq!(
        attr(&roots[0], "user.id"),
        Some(Attr::String("user-uuid-1".into()))
    );

    let gens = exporter.roots(tessera::observability::INFERENCE_SPAN_NAME);
    assert_eq!(gens.len(), 1);
    assert_eq!(attr(&gens[0], "session.id"), expected);

    let tools = exporter.roots(tessera::observability::TOOL_SPAN_NAME);
    assert_eq!(tools.len(), 1);
    assert_eq!(attr(&tools[0], "session.id"), expected);
}

#[test]
fn trace_id_matches_uuid_generation_id_and_groups_retries() {
    use opentelemetry::trace::TraceId;
    use tessera::generation::ToolCallReport;
    use tessera::observability::{
        CompactionOutcome, CompactionTraceContext, CompactionWrite, trace_id_for_generation,
    };

    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), false, None);

    // 1. 32-hex generation_id maps directly to trace_id across root, inference, tool, and compaction.
    let mut s_hex = start("user-1");
    s_hex.generation_id = "2519893b4633499d8ef8e3edbffc6fdd";
    let attempt_hex = tracer.begin_attempt(&s_hex);
    let gen_hex = attempt_hex.start_generation("operator/default", "[]", &[]);
    gen_hex.finish_success("ok", Some(1), Some(1), GenerationAttribution::default());
    let call = ToolCallReport {
        tool: "memory_recall".into(),
        call_id: Some("call-hex".into()),
        ok: true,
        error: None,
        latency_ms: 2,
        started_at_ms: Some(1_700_000_000_000),
        ended_at_ms: Some(1_700_000_000_002),
        result_count: 1,
        provider: None,
        tier: None,
        served_mode: None,
        fetch: None,
        input: Some("{}".into()),
        shrink: None,
        ask: None,
        output: "{}".into(),
        round_index: 0,
    };
    let round = attempt_hex.start_tool_round();
    attempt_hex.record_tool_observation(&call, Some(&round));
    round.end();
    let sc_hex = attempt_hex.span_context().expect("span context");
    attempt_hex.settle(delivered("ok"));
    tracer.write_compaction(CompactionWrite {
        parent: Some(&sc_hex),
        trace_context: None,
        outcome: CompactionOutcome::Skipped,
        model: None,
        prompt: None,
        usage: None,
        provider_generation_id: None,
        gate: Some("under-cap"),
        input: None,
        output: None,
    });

    // 2. Hyphenated UUID generation_id yields the same 32-hex trace_id.
    let mut s_hyph = start("user-1");
    s_hyph.generation_id = "2519893b-4633-499d-8ef8-e3edbffc6fdd";
    let attempt_hyph = tracer.begin_attempt(&s_hyph);
    attempt_hyph.settle(delivered("ok"));

    // 3. Non-UUID custom generation_id hashes deterministically and groups retries.
    let mut s_retry1 = start("user-1");
    s_retry1.generation_id = "custom-job-42";
    s_retry1.attempt = 1;
    let a1 = tracer.begin_attempt(&s_retry1);
    a1.settle(delivered("first"));
    let mut s_retry2 = start("user-1");
    s_retry2.generation_id = "custom-job-42";
    s_retry2.attempt = 2;
    let a2 = tracer.begin_attempt(&s_retry2);
    a2.settle(delivered("second"));

    // 4. Parentless compaction uses trace_context.generation_id.
    tracer.write_compaction(CompactionWrite {
        parent: None,
        trace_context: Some(CompactionTraceContext {
            user_id: "user-1".into(),
            interface_id: "web".into(),
            generation_id: "2519893b4633499d8ef8e3edbffc6fdd".into(),
        }),
        outcome: CompactionOutcome::Skipped,
        model: None,
        prompt: None,
        usage: None,
        provider_generation_id: None,
        gate: Some("under-cap"),
        input: None,
        output: None,
    });
    tracer.flush();

    let expected_hex = "2519893b4633499d8ef8e3edbffc6fdd";
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 4);
    assert_eq!(roots[0].span_context.trace_id().to_string(), expected_hex);
    assert_eq!(
        roots[0].parent_span_id,
        opentelemetry::trace::SpanId::INVALID
    );
    assert_eq!(roots[1].span_context.trace_id().to_string(), expected_hex);

    let custom_tid = trace_id_for_generation("custom-job-42");
    assert_ne!(custom_tid, TraceId::INVALID);
    assert_eq!(roots[2].span_context.trace_id(), custom_tid);
    assert_eq!(roots[3].span_context.trace_id(), custom_tid);

    let gens = exporter.roots(tessera::observability::INFERENCE_SPAN_NAME);
    assert_eq!(gens.len(), 1);
    assert_eq!(gens[0].span_context.trace_id().to_string(), expected_hex);

    let tools = exporter.roots(tessera::observability::TOOL_SPAN_NAME);
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].span_context.trace_id().to_string(), expected_hex);

    let compactions = exporter.roots(tessera::observability::COMPACTION_SPAN_NAME);
    assert_eq!(compactions.len(), 2);
    assert_eq!(
        compactions[0].span_context.trace_id().to_string(),
        expected_hex
    );
    assert_eq!(
        compactions[1].span_context.trace_id().to_string(),
        expected_hex
    );

    // 5. Nil UUID produces a valid non-zero TraceId.
    assert_ne!(
        trace_id_for_generation("00000000-0000-0000-0000-000000000000"),
        TraceId::INVALID
    );
}
