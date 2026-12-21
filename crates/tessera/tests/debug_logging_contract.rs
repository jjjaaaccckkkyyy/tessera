//! Isolated contract test for structured debug logging:
//! - Single-`message_id`/`generation_id` JSON timeline reconstruction across
//!   MCP gateway intake, transport, worker attempt/responder, LLM turn/tool
//!   execution, and outlet delivery.
//! - Zero leakage of sentinel secrets or payload text at `RUST_LOG=trace`.
//! - Signal-to-noise budget comparing `RUST_LOG=info` vs targeted crate `debug`.
//!
//! Kept in its own test binary because `log` installs one global logger
//! process-wide.

mod support;

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use clap::Parser;
use serde_json::{Value, json};
use support::mock_openai;
use tessera::cli::{Cli, Command};
use tessera::config::RunConfig;
use tessera::context::LoadedContext;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::{Effort, GenerationConfig, Generator, OpenRouterConfig, SearchConfig};
use tessera::intake::{Inlet, InletOutcome, Owners, Push};
use tessera::observability::{LogFormat, log_context};
use tessera::outlet::{CallbackBody, OutletRegistry, OutletTarget, StreamKnobs, StreamOpen};
use tessera_auth::{JwtVerifier, test_auth, test_id_token, test_token};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCOPES: &str = "openid prompts:write outlets:write outlets:read tasks:read steering:write";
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
        let mut wire: Value = serde_json::from_str(&push.envelope_json).expect("normalized json");
        wire["search"] = json!({"provider": ["brave"]});
        let envelope = validate_envelope(&wire, &self.default_route).expect("valid envelope");
        log_context::with_fields(
            [
                ("generation_id", envelope.generation_id().to_owned()),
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
                            attempt_id: format!("{}:1", envelope.generation_id()),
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
    generation_id: &str,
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
    let auth = test_auth();
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer().to_owned(),
        vec![auth.audience().to_owned()],
        &auth.jwks_json(),
    )
    .unwrap();
    let app = build_router(McpServerDeps {
        public_url: auth.origin().to_owned(),
        oauth_issuer_url: auth.issuer().to_owned(),
        allowed_origins: vec![auth.origin().to_owned()],
        verifier,
        owners: Owners::memory(),
        streams,
        inlet: PipelineInlet {
            responder,
            outlet_registry,
            default_route,
        },
        inference: inference_config().into(),
        tasks: None,
        steering: None,
        readiness: None,
        shutdown: CancellationToken::new(),
    });
    let token = test_token("sub-log-contract", "cli-log-contract", SCOPES);
    let id_token = test_id_token("sub-log-contract", "cli-log-contract", Some("Logger"), None);

    let mcp_call = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "send_prompt",
            "arguments": {
                "generationId": generation_id,
                "prompt": prompt_text,
                "interfaceId": "http",
                "inference": [{"service": "openrouter", "model": "mock/search-then-answer"}],
                "waitForReply": false
            }
        }
    });
    let resp = app
        .oneshot(
            Request::post("/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header("x-id-token", &id_token)
                .header("x-request-id", format!("req-{generation_id}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(mcp_call.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    capture.take()
}

fn event_matches_generation(ev: &Value, generation_id: &str) -> bool {
    for key in ["generation_id", "message_id"] {
        if ev
            .pointer(&format!("/fields/{key}"))
            .and_then(Value::as_str)
            == Some(generation_id)
        {
            return true;
        }
        if ev.pointer(&format!("/span/{key}")).and_then(Value::as_str) == Some(generation_id) {
            return true;
        }
    }
    ev.get("spans")
        .and_then(Value::as_array)
        .is_some_and(|spans| {
            spans.iter().any(|s| {
                s.get("generation_id").and_then(Value::as_str) == Some(generation_id)
                    || s.get("message_id").and_then(Value::as_str) == Some(generation_id)
            })
        })
}

#[tokio::test(flavor = "current_thread")]
async fn debug_logging_contracts_timeline_redaction_and_signal_budget() {
    let server = mock_openai::start().await;

    // 1. Targeted debug: verify single-generation_id JSON timeline and zero third-party noise.
    let gen_debug = "gen-contract-debug-1";
    let debug_raw = run_one_pipeline_request(
        &server.base_url,
        gen_debug,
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
        .filter(|ev| event_matches_generation(ev, gen_debug))
        .collect();
    let messages: Vec<&str> = matched
        .iter()
        .filter_map(|ev| ev.pointer("/fields/message").and_then(Value::as_str))
        .collect();

    for expected in [
        "mcp send_prompt accepted by inlet",
        "generation policy resolved",
        "responder context and prompts prepared",
        "llm model response",
        "tool batch decided",
        "dispatching tool call",
        "search tool executed",
        "llm turn finished",
        "outlet event published",
    ] {
        assert!(
            messages.contains(&expected),
            "missing `{expected}` in generation_id timeline: {messages:?}"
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
    let gen_info = "gen-contract-info-1";
    let info_raw = run_one_pipeline_request(
        &server.base_url,
        gen_info,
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
        "gen-contract-trace-1",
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
