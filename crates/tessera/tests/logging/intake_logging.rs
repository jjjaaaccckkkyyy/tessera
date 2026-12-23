//! MCP gateway structured log lines. Kept in its own test binary because `log`
//! installs one global logger per process.

use crate::support;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use serde_json::json;
use tessera::config::InferenceConfig;
use tessera::envelope::InferenceRoute;
use tessera::intake::{Inlet, InletOutcome, Owners, Push};
use tessera_auth::{JwtVerifier, test_auth, test_id_token, test_token};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCOPES: &str = "openid prompts:write outlets:write outlets:read tasks:read steering:write";

#[derive(Clone)]
struct AcceptingInlet;

impl Inlet for AcceptingInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, _push: Push) -> InletOutcome {
        InletOutcome::Accepted {
            promote_failed: false,
        }
    }
}

fn inference() -> InferenceConfig {
    InferenceConfig {
        openrouter_api_key: Some("sk-or-test".into()),
        openrouter_base_url: None,
        isoquant_api_key: None,
        isoquant_base_url: tessera::config::DEFAULT_ISOQUANT_BASE_URL.to_owned(),
        isoquant_pricing: tessera::config::default_isoquant_pricing(),
        default_route: vec![InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
        effort_default: tessera::generation::Effort::High,
        effort_max: tessera::generation::Effort::Max,
        max_output_tokens: 3500,
        temperature: 0.9,
        timeout_ms: 60_000,
        idle_timeout_ms: 35_000,
        recursion_limit: Some(17),
        inline_compact_enabled: false,
        inline_compact_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
        inline_compact_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
        inline_compact_summary_target_tokens:
            tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
        inline_compact_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
        inline_compact_inference_routing: None,
    }
}

#[tokio::test]
async fn mcp_send_prompt_emits_request_span_and_acceptance_logs() {
    let capture = support::log_capture::LogCapture::start_async(
        "info,tessera_mcp_server=debug",
        tessera::observability::LogFormat::Text,
    )
    .await;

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
        streams: Streams::memory(),
        inlet: AcceptingInlet,
        inference: tessera::config::inference_admission(inference()),
        tasks: None,
        steering: None,
        readiness: None,
        shutdown: CancellationToken::new(),
    });
    let access = test_token("sub-producer", "producer", SCOPES);
    let id_token = test_id_token("sub-producer", "producer", Some("Atlas"), None);
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "send_prompt",
            "arguments": {
                "prompt": "hello there",
                "generationId": "gen-log-1",
                "waitForReply": false
            }
        }
    });
    let request = Request::post("/mcp")
        .header(header::AUTHORIZATION, format!("Bearer {access}"))
        .header("x-id-token", &id_token)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-request-id", "req-mcp-log-1")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let log = capture.snapshot();
    assert!(
        log.contains("mcp send_prompt accepted by inlet"),
        "expected acceptance debug log in:\n{log}"
    );
    assert!(
        log.contains("generation_id=gen-log-1"),
        "expected generation_id field in:\n{log}"
    );
    assert!(
        log.contains("request_id=req-mcp-log-1"),
        "expected request_id field in:\n{log}"
    );
}
