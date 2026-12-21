//! Isolated contract test for structured debug logging:
//! - Single-`message_id` JSON timeline reconstruction across intake, transport,
//!   worker attempt/responder, LLM turn/tool execution, and outlet delivery.
//! - Zero leakage of sentinel secrets or payload text at `RUST_LOG=trace`.
//! - Signal-to-noise budget comparing `RUST_LOG=info` vs targeted crate `debug`.
//!
//! Kept in its own test binary because `log` installs one global logger
//! process-wide.

mod support;

use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use chrono::{SecondsFormat, Utc};
use clap::Parser;
use serde_json::{Value, json};
use support::mock_openai;
use tessera::cli::{Cli, Command};
use tessera::config::{IntakeConfig, RunConfig};
use tessera::context::LoadedContext;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::{Effort, GenerationConfig, Generator, OpenRouterConfig, SearchConfig};
use tessera::intake::{Access, Door, Inlet, InletOutcome, Push};
use tessera::observability::{LogFormat, log_context};
use tessera::outlet::{CallbackBody, OutletRegistry, OutletTarget, StreamKnobs, StreamOpen};
use tessera_auth::{test_auth, test_token};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCOPES: &str =
    "agents:write outlets:write outlets:read envelopes:write tasks:read steering:write";
const TARGETED_DEBUG_FILTER: &str = "info,tessera_auth=debug,tessera_http=debug,tessera_transport=debug,tessera_queue=debug,tessera_store=debug,tessera_worker=debug,tessera_generation=debug,tessera_llm=debug,tessera_mcp_server=debug,tessera_core=debug";

#[derive(Clone)]
struct PipelineInlet {
    responder: GenerationResponder,
    outlet_registry: Arc<OutletRegistry>,
    default_route: Vec<InferenceRoute>,
}

impl Inlet for PipelineInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, push: Push) -> InletOutcome {
        let wire: Value = serde_json::from_str(&push.envelope_json).expect("normalized json");
        let envelope = validate_envelope(&wire, &self.default_route).expect("valid envelope");
        log_context::with_fields(
            [
                ("message_id", envelope.message_id().to_owned()),
                ("agent_id", envelope.agent_id().to_owned()),
                ("session_id", envelope.session_id().to_owned()),
                ("interface_id", envelope.interface_id().to_owned()),
                ("outlet_service", envelope.outlet_service().to_owned()),
                (
                    "outlet_id",
                    envelope.outlet().outlet_id().unwrap_or("").to_owned(),
                ),
                ("delivery", "1".to_owned()),
                ("delivery_attempt", "1".to_owned()),
            ],
            async {
                let cancel = CancellationToken::new();
                let stream = self
                    .outlet_registry
                    .open_stream(
                        StreamOpen {
                            agent_id: envelope.agent_id().to_owned(),
                            session_id: envelope.session_id().to_owned(),
                            interface_id: envelope.interface_id().to_owned(),
                            attempt_id: format!("{}:1", envelope.message_id()),
                            target: OutletTarget::new(
                                envelope.outlet().service.clone(),
                                envelope.outlet().target.clone(),
                            ),
                            envelope_report_plan: envelope.report_plan(),
                        },
                        cancel.clone(),
                    )
                    .await
                    .expect("stream opens");
                let reply = self
                    .responder
                    .respond(
                        &envelope,
                        LoadedContext::default(),
                        stream.emitter(),
                        Some(1),
                        cancel,
                    )
                    .await
                    .expect("mock generation succeeds");
                let body = CallbackBody::delivered(&envelope, reply.reply_text, reply.extra);
                stream
                    .finish(body)
                    .await
                    .expect("streaming outlet delivery succeeds");
                InletOutcome::Accepted {
                    promote_failed: false,
                }
            },
        )
        .await
    }
}

fn intake_config() -> IntakeConfig {
    IntakeConfig {
        port: 0,
        body_warn_bytes: 1_048_576,
        seen_ttl_seconds: 3600,
        max_backlog: 16,
    }
}

fn inference_config() -> tessera::config::InferenceConfig {
    let cli = Cli::parse_from([
        "tessera",
        "run",
        "--auth-config-file",
        "unused.json",
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/envelopes",
        "--openrouter-api-key",
        "sk-or-sentinel-secret-991",
    ]);
    let Command::Run(args) = cli.command;
    RunConfig::from_args(&args).unwrap().inference
}

fn gen_config() -> GenerationConfig {
    GenerationConfig {
        effort_default: Effort::Low,
        effort_max: Effort::Max,
        max_output_tokens: 1024,
        temperature: 0.2,
        timeout_ms: 30_000,
        idle_timeout_ms: 15_000,
        total_ceiling_ms: 60_000,
        recursion_limit: Some(17),
        compaction_enabled: false,
        compaction_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
        compaction_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
        compaction_summary_target_tokens:
            tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
        compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
        compaction_inference_routing: None,
        has_openrouter_key: true,
        has_isoquant_key: false,
    }
}

fn keyless_search() -> SearchConfig {
    SearchConfig {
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

async fn run_one_pipeline_request(
    base_url: &str,
    message_id: &str,
    api_key: &str,
    prompt_text: &str,
    filter_expr: &str,
) -> String {
    let capture = support::log_capture::LogCapture::start_async(filter_expr, LogFormat::Json);

    let streams = Streams::memory();
    let outlet_registry = Arc::new(OutletRegistry::with_sse(
        StreamKnobs {
            report_plan_enabled: true,
            attempts: 2,
            attempt_timeout: Duration::from_secs(5),
            backoff_base: Duration::from_millis(50),
            ..StreamKnobs::default()
        },
        streams.clone(),
    ));
    let responder = GenerationResponder::new(
        Generator::openrouter(OpenRouterConfig::new(api_key).with_base_url(base_url.to_owned())),
        gen_config(),
    )
    .with_search(keyless_search());
    let default_route = vec![InferenceRoute::openrouter("mock/search-then-answer")];
    let door = Door::new(
        intake_config(),
        inference_config(),
        PipelineInlet {
            responder,
            outlet_registry,
            default_route,
        },
        Access::memory(test_auth(), streams),
    );
    let app = door.router();
    let token = test_token("sub-log-contract", "cli-log-contract", SCOPES);

    let agent_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/agents")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(agent_resp.status(), StatusCode::CREATED);
    let agent_json: Value =
        serde_json::from_slice(&to_bytes(agent_resp.into_body(), 4096).await.unwrap()).unwrap();
    let agent_id = agent_json["agentId"].as_str().unwrap();

    let queued_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let envelope = json!({
        "v": 1,
        "agentId": agent_id,
        "interfaceId": "http",
        "messageId": message_id,
        "messageText": prompt_text,
        "queuedAt": queued_at,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "inference": [{"service": "openrouter", "model": "mock/search-then-answer"}],
        "search": {"provider": ["brave"]},
    });
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/envelopes")
                .header("authorization", format!("Bearer {token}"))
                .header("x-request-id", format!("req-{message_id}"))
                .header("content-type", "application/json")
                .body(Body::from(envelope.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    capture.take()
}

fn event_matches_message(ev: &Value, message_id: &str) -> bool {
    for key in ["message_id", "generation_id"] {
        if ev
            .pointer(&format!("/fields/{key}"))
            .and_then(Value::as_str)
            == Some(message_id)
        {
            return true;
        }
        if ev.pointer(&format!("/span/{key}")).and_then(Value::as_str) == Some(message_id) {
            return true;
        }
    }
    ev.get("spans")
        .and_then(Value::as_array)
        .is_some_and(|spans| {
            spans.iter().any(|s| {
                ["message_id", "generation_id"]
                    .iter()
                    .any(|key| s.get(*key).and_then(Value::as_str) == Some(message_id))
            })
        })
}

#[tokio::test(flavor = "current_thread")]
async fn debug_logging_contracts_timeline_redaction_and_signal_budget() {
    let server = mock_openai::start().await;

    // 1. Targeted debug: verify single-message_id JSON timeline and zero third-party noise.
    let msg_debug = "msg-contract-debug-1";
    let debug_raw = run_one_pipeline_request(
        &server.base_url,
        msg_debug,
        "sk-or-sentinel-secret-991",
        "PROMPT_SENTINEL_SECRET_TEXT_664",
        TARGETED_DEBUG_FILTER,
    )
    .await;
    if let Ok(dump_path) = std::env::var("DEBUG_LOG_DUMP_PATH") {
        std::fs::write(&dump_path, &debug_raw).expect("write debug log dump");
    }

    let debug_events: Vec<Value> = debug_raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).expect("valid json log line"))
        .collect();
    let matched: Vec<&Value> = debug_events
        .iter()
        .filter(|ev| event_matches_message(ev, msg_debug))
        .collect();
    let messages: Vec<&str> = matched
        .iter()
        .filter_map(|ev| ev.pointer("/fields/message").and_then(Value::as_str))
        .collect();

    for expected in [
        "intake outlet admitted",
        "outlet ensured for generation",
        "generation policy resolved",
        "responder context and prompts prepared",
        "llm model response",
        "tool batch decided",
        "dispatching tool call",
        "search tool executed",
        "llm turn finished",
        "outlet event published",
        "intake accepted envelope",
    ] {
        assert!(
            messages.contains(&expected),
            "missing `{expected}` in message_id timeline: {messages:?}"
        );
    }

    for ev in &debug_events {
        let target = ev.get("target").and_then(Value::as_str).unwrap_or("");
        assert!(
            !target.starts_with("hyper")
                && !target.starts_with("h2")
                && !target.starts_with("reqwest")
                && !target.starts_with("aws_sdk"),
            "unexpected dependency chatter in targeted debug filter: {ev}"
        );
    }

    // 2. Info baseline: stays sparse relative to targeted debug.
    let msg_info = "msg-contract-info-1";
    let info_raw = run_one_pipeline_request(
        &server.base_url,
        msg_info,
        "sk-or-sentinel-secret-991",
        "PROMPT_SENTINEL_SECRET_TEXT_664",
        "info",
    )
    .await;
    let info_lines = info_raw.lines().filter(|l| !l.trim().is_empty()).count();
    assert!(
        info_lines <= 6,
        "expected sparse info logs (<=6), got {info_lines}:\n{info_raw}"
    );
    assert!(
        debug_events.len() > info_lines * 3,
        "expected targeted debug ({}) to expose substantially more decisions than info ({info_lines})",
        debug_events.len()
    );

    // 3. Redaction proof at RUST_LOG=trace: zero sentinel secrets or payload text leak.
    let api_sentinel = "sk-or-sentinel-secret-991";
    let prompt_sentinel = "PROMPT_SENTINEL_SECRET_TEXT_664";
    let trace_raw = run_one_pipeline_request(
        &server.base_url,
        "msg-contract-trace-1",
        api_sentinel,
        prompt_sentinel,
        "trace",
    )
    .await;
    assert!(!trace_raw.is_empty(), "expected trace logs");
    for sentinel in [api_sentinel, "cb-sentinel-secret-773", prompt_sentinel] {
        assert!(
            !trace_raw.contains(sentinel),
            "sentinel `{sentinel}` leaked in trace logs"
        );
    }
    let bearer_token = test_token("sub-log-contract", "cli-log-contract", SCOPES);
    assert!(
        !trace_raw.contains(&bearer_token),
        "bearer JWT leaked in trace logs"
    );
}
