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
        "v": 1, "userId": "agent-t1", "userName": "Atlas", "interfaceId": "web",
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
    let Attr::String(turn0_in) = attr(&turns[0], "langfuse.observation.input").unwrap() else {
        panic!("turn 0 input is JSON string");
    };
    let turn0_in_json: Value = serde_json::from_str(turn0_in.as_str()).unwrap();
    assert_eq!(
        turn0_in_json["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["function"]["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["web_search"],
        "turn 0 input.tools carries offered tools: {turn0_in_json}"
    );
    assert!(turn0_in_json["messages"].is_array());
    let turn0_last_content = turn0_in_json["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["content"]
        .as_array()
        .unwrap();
    let turn0_ambient = turn0_last_content[0]["text"].as_str().unwrap();
    assert!(
        turn0_ambient.starts_with("> Current time (UTC): "),
        "turn 0 ambient should be traced as blockquote: {turn0_ambient}"
    );
    assert!(
        turn0_ambient.ends_with("\n\n"),
        "turn 0 ambient should terminate blockquote before user text: {turn0_ambient:?}"
    );
    assert!(
        !turn0_ambient.contains("<system-reminder"),
        "turn 0 ambient should not contain XML tags: {turn0_ambient}"
    );
    assert_eq!(turn0_last_content[1]["text"], json!("triage everything"));
    let Attr::String(turn0_defs) = attr(&turns[0], "gen_ai.tool.definitions").unwrap() else {
        panic!("turn 0 carries gen_ai.tool.definitions");
    };
    let turn0_defs_json: Value = serde_json::from_str(turn0_defs.as_str()).unwrap();
    assert_eq!(turn0_defs_json[0]["type"], "function");
    assert_eq!(turn0_defs_json[0]["name"], "web_search");
    assert_eq!(own_meta(&turns[0], "availableTools"), json!(["web_search"]));
    assert_eq!(own_meta(&turns[0], "toolCount"), json!(1));
    assert!(
        own_meta(&turns[0], "toolDefinitionBytes")
            .as_u64()
            .unwrap_or(0)
            > 50,
        "turn 0 carries positive toolDefinitionBytes"
    );
    let Attr::String(turn0_out) = attr(&turns[0], "langfuse.observation.output").unwrap() else {
        panic!("turn 0 output is JSON string");
    };
    let turn0_out_json: Value = serde_json::from_str(turn0_out.as_str()).unwrap();
    assert_eq!(turn0_out_json["role"], "assistant");
    assert_eq!(
        turn0_out_json["tool_calls"][0]["function"]["name"],
        "web_search"
    );
    let turn0_msgs = serde_json::to_string(&turn0_in_json["messages"]).unwrap();
    assert!(
        !turn0_msgs.contains("<system-reminder"),
        "turn 0 messages should not contain raw <system-reminder> tags: {turn0_msgs}"
    );
    assert!(
        turn0_msgs.contains("> Completed tool turns:")
            || !turn0_msgs.contains("Completed tool turns:"),
        "turn 0 runtime-turn-hint should be quoted when present: {turn0_msgs}"
    );
    let Attr::String(turn1_in) = attr(&turns[1], "langfuse.observation.input").unwrap() else {
        panic!("turn 1 input is JSON string");
    };
    let turn1_in_json: Value = serde_json::from_str(turn1_in.as_str()).unwrap();
    let turn1_msgs = serde_json::to_string(&turn1_in_json["messages"]).unwrap();
    assert!(
        !turn1_msgs.contains("<system-reminder"),
        "turn 1 messages should not contain raw <system-reminder> tags: {turn1_msgs}"
    );
    assert!(
        turn1_msgs.contains("> Completed tool turns:")
            || !turn1_msgs.contains("Completed tool turns:"),
        "turn 1 runtime-turn-hint should be quoted when present: {turn1_msgs}"
    );
    assert!(
        turn1_in_json["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|msg| msg["role"] == "tool" && msg["name"] == "web_search"),
        "turn 1 input.messages carries the tool result from turn 0: {turn1_in_json}"
    );
    assert_eq!(turn1_in_json["tools"].as_array().unwrap().len(), 1);
    assert_eq!(turn1_in_json["tools"][0]["function"]["name"], "web_search");
    assert_eq!(own_meta(&turns[1], "availableTools"), json!(["web_search"]));
    assert_eq!(own_meta(&turns[1], "toolCount"), json!(1));
    assert!(attr(&turns[1], "gen_ai.tool.definitions").is_some());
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
        "userId": "agent-no-tools",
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
    let turns = exporter.roots(tessera::observability::INFERENCE_SPAN_NAME);
    assert_eq!(turns.len(), 1);
    let Attr::String(turn0_in) = attr(&turns[0], "langfuse.observation.input").unwrap() else {
        panic!("tool-free turn input is JSON string");
    };
    let turn0_in_json: Value = serde_json::from_str(turn0_in.as_str()).unwrap();
    assert!(
        turn0_in_json.is_array(),
        "tool-free turn keeps plain messages array in input: {turn0_in_json}"
    );
    let turn0_last_content = turn0_in_json.as_array().unwrap().last().unwrap()["content"]
        .as_array()
        .unwrap();
    let turn0_ambient = turn0_last_content[0]["text"].as_str().unwrap();
    assert!(
        turn0_ambient.starts_with("> Current time (UTC): "),
        "tool-free turn ambient should be traced as blockquote: {turn0_ambient}"
    );
    assert!(
        turn0_ambient.ends_with("\n\n"),
        "tool-free turn ambient should terminate blockquote before user text: {turn0_ambient:?}"
    );
    assert!(
        !turn0_ambient.contains("<system-reminder"),
        "tool-free turn ambient should not contain XML tags: {turn0_ambient}"
    );
    assert_eq!(turn0_last_content[1]["text"], json!("just say hello"));
    assert_eq!(own_meta(&turns[0], "availableTools"), json!([]));
    assert_eq!(own_meta(&turns[0], "toolCount"), json!(0));
    assert!(attr(&turns[0], "gen_ai.tool.definitions").is_none());
    assert!(
        attr(
            &turns[0],
            "langfuse.observation.metadata.toolDefinitionBytes"
        )
        .is_none()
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
        "userId": "agent-fallback-cost",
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
        resumed_in_json["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|msg| msg["role"] == "tool" && msg["name"] == "web_search"),
        "resumed turn 1 input.messages carries tool result from leg 1: {resumed_in_json}"
    );
    assert_eq!(
        resumed_in_json["tools"][0]["function"]["name"],
        "web_search"
    );
    assert_eq!(
        own_meta(resumed_turn, "availableTools"),
        json!(["web_search"])
    );
    assert_eq!(own_meta(resumed_turn, "toolCount"), json!(1));
    assert!(attr(resumed_turn, "gen_ai.tool.definitions").is_some());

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

fn failing_agent_prompt_store(
    keys: tessera::keys::Keys,
) -> tessera::agent_prompt::AgentPromptStore {
    let creds = aws_sdk_dynamodb::config::Credentials::new("test", "test", None, None, "test");
    let ddb_cfg = aws_sdk_dynamodb::Config::builder()
        .behavior_version_latest()
        .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
        .credentials_provider(creds)
        .endpoint_url("http://127.0.0.1:1")
        .retry_config(aws_sdk_dynamodb::config::retry::RetryConfig::disabled())
        .build();
    tessera::agent_prompt::AgentPromptStore::dynamodb(
        aws_sdk_dynamodb::Client::from_conf(ddb_cfg),
        "unused-table",
        keys,
    )
}

#[tokio::test]
async fn agent_prompt_hydrates_in_order_anchors_breakpoint_2_and_emits_provenance() {
    use sha2::{Digest, Sha256};

    let server = mock_openai::start().await;
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let keys = tessera::keys::Keys::with_prefix("t85-hydrate:");
    let store = tessera::agent_prompt::AgentPromptStore::memory(keys);
    let body = "Always answer with crisp bullet points.";
    let saved = store
        .set_by_user("agent-bot", "bot-alpha", body, 0, 1_000)
        .await
        .unwrap();
    let expected_sha = hex::encode(Sha256::digest(body.as_bytes()))[..16].to_owned();

    let wire = json!({
        "v": 1,
        "userId": "agent-bot",
        "userName": "Atlas",
        "interfaceId": "web",
        "agentId": "bot-alpha",
        "systemMessage": "CALLER SYSTEM",
        "prompt": "Summarize status",
        "generationId": "m-t85-hydrated",
        "queuedAt": "2026-12-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": "anthropic/claude-sonnet-4.5"}],
    });
    let envelope =
        validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap();
    let ctx = tessera::context::LoadedContext {
        context: tessera::context::AgentContext {
            summary: "PRIOR SUMMARY".into(),
            messages: vec![],
            ..Default::default()
        },
        ..Default::default()
    };

    GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_tracer(tracer)
    .with_agent_prompts(store)
    .respond(
        &envelope,
        ctx,
        support::test_stream(false).await.emitter(),
        None,
        CancellationToken::new(),
    )
    .await
    .expect("hydrated agent prompt delivers");

    let (_, req_body) = server.recorded.last().await;
    let messages = req_body["messages"].as_array().unwrap();
    assert_eq!(messages[0]["role"], "system");
    assert_eq!(messages[1]["role"], "system");
    assert_eq!(messages[2]["role"], "system");
    assert_eq!(messages[3]["role"], "system");
    assert_eq!(messages[4]["role"], "system");
    assert_eq!(messages[5]["role"], "system");
    assert_eq!(messages[6]["role"], "system");
    fn text_of(msg: &Value) -> &str {
        if let Some(s) = msg["content"].as_str() {
            s
        } else {
            msg["content"].as_array().unwrap()[0]["text"]
                .as_str()
                .unwrap()
        }
    }
    assert_eq!(
        text_of(&messages[3]),
        "You are Atlas, an agent working for the person messaging you."
    );
    assert!(
        messages[3]["content"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
            .get("cache_control")
            .is_none(),
        "breakpoint 2 must move from identity to agent_prompt when set"
    );
    assert_eq!(text_of(&messages[5]), "CALLER SYSTEM");
    assert_eq!(text_of(&messages[6]), "PRIOR SUMMARY");

    let tools_guide_parts = messages[2]["content"]
        .as_array()
        .expect("global breakpoint converts tools_guide to array");
    assert_eq!(
        tools_guide_parts.last().unwrap()["cache_control"],
        json!({"type": "ephemeral"})
    );
    let agent_parts = messages[4]["content"]
        .as_array()
        .expect("agent breakpoint 2 converts agent_prompt to array");
    assert_eq!(agent_parts[0]["text"], body);
    assert_eq!(
        agent_parts.last().unwrap()["cache_control"],
        json!({"type": "ephemeral"})
    );

    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    assert_eq!(own_meta(&roots[0], "agentPromptOrigin"), json!("user"));
    assert_eq!(
        own_meta(&roots[0], "agentPromptRevision"),
        json!(saved.revision)
    );
    assert_eq!(
        own_meta(&roots[0], "agentPromptSha256"),
        json!(expected_sha)
    );
}

#[tokio::test]
async fn missing_uninitialized_and_blank_agent_prompts_are_non_fatal_and_omit_provenance() {
    let server = mock_openai::start().await;
    let keys = tessera::keys::Keys::with_prefix("t85-empty:");
    let store = tessera::agent_prompt::AgentPromptStore::memory(keys);
    let s1 = store
        .set_by_user("agent-empty", "bot-uninit", "old", 0, 10)
        .await
        .unwrap();
    store
        .reset("agent-empty", "bot-uninit", s1.revision, 11)
        .await
        .unwrap();
    store
        .set_by_user("agent-empty", "bot-blank", "   \n  ", 0, 12)
        .await
        .unwrap();

    for agent_id in ["bot-missing", "bot-uninit", "bot-blank"] {
        let exporter = MemoryExporter::default();
        let tracer = Tracer::with_exporter(exporter.clone(), true, None);
        let wire = json!({
            "v": 1,
            "userId": "agent-empty",
            "userName": "Atlas",
            "interfaceId": "web",
            "agentId": agent_id,
            "allowAgentPromptSetup": false,
            "systemMessage": "CALLER SYSTEM",
            "prompt": "hi",
            "generationId": format!("m-t85-{agent_id}"),
            "queuedAt": "2026-12-20T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "anthropic/claude-sonnet-4.5"}],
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
        .with_agent_prompts(store.clone())
        .respond(
            &envelope,
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_or_else(|e| panic!("{agent_id} should be non-fatal, got {e:?}"));

        let (_, req_body) = server.recorded.last().await;
        let messages = req_body["messages"].as_array().unwrap();
        // 0: core, 1: persona, 2: tools_guide, 3: identity (breakpoint 2 fallback), 4: systemMessage (history end), 5: user
        let msg4_text = messages[4]["content"].as_array().unwrap()[0]["text"]
            .as_str()
            .unwrap();
        assert_eq!(msg4_text, "CALLER SYSTEM");
        let id_parts = messages[3]["content"]
            .as_array()
            .expect("breakpoint 2 falls back to identity when agent_prompt is omitted");
        assert_eq!(
            id_parts[0]["text"],
            "You are Atlas, an agent working for the person messaging you."
        );
        assert_eq!(
            id_parts.last().unwrap()["cache_control"],
            json!({"type": "ephemeral"})
        );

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
                "{agent_id}: {key} must be omitted"
            );
        }
    }
}

#[tokio::test]
async fn agent_prompt_store_error_fails_retryably_and_absent_agent_id_skips_store() {
    let server = mock_openai::start().await;
    let keys = tessera::keys::Keys::with_prefix("t85-err:");
    let failing_store = failing_agent_prompt_store(keys);

    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(server.base_url.clone()),
        ),
        config(),
    )
    .with_agent_prompts(failing_store);

    let with_bot = validate_envelope(
        &json!({
            "v": 1,
            "userId": "agent-err",
            "interfaceId": "web",
            "agentId": "bot-1",
            "prompt": "hi",
            "generationId": "m-t85-err",
            "queuedAt": "2026-12-20T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        &[InferenceRoute::openrouter("operator/default")],
    )
    .unwrap();
    let err = responder
        .respond(
            &with_bot,
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect_err("store error must fail retryably");
    assert!(
        matches!(err, tessera::drain::AttemptError::Retryable(_)),
        "expected Retryable, got {err:?}"
    );

    let without_bot = validate_envelope(
        &json!({
            "v": 1,
            "userId": "agent-err",
            "interfaceId": "web",
            "prompt": "hi",
            "generationId": "m-t85-no-bot",
            "queuedAt": "2026-12-20T00:00:00.000Z",
            "inference": [{"service": "openrouter", "model": "mock/ok"}],
        }),
        &[InferenceRoute::openrouter("operator/default")],
    )
    .unwrap();
    responder
        .respond(
            &without_bot,
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("absent agentId skips agent prompt store");
}
