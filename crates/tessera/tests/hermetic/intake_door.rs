//! Intake admission over a recording fake inlet: `prepare_envelope` + the
//! `envelope_cases.json` schema reference table + MCP `send_prompt` dual-token
//! auth, retired REST `404`s, provider/effort admission, and `InletOutcome`
//! mapping. Nothing here touches Redis or SQS.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use serde_json::{Value, json};
use tessera::config::InferenceConfig;
use tessera::envelope::{
    AgentIdentity, InferenceRoute, PrepareEnvelopeInput, parse_inference_policy, prepare_envelope,
    validate_envelope,
};
use tessera::intake::{Inlet, InletOutcome, Owners, Push};
use tessera_auth::{JwtVerifier, test_auth, test_id_token, test_token};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCOPES: &str = "openid prompts:write outlets:write outlets:read tasks:read steering:write";

#[derive(Clone)]
struct FakeInlet {
    claim_check: bool,
    outcome: Arc<Mutex<InletOutcome>>,
    pushes: Arc<Mutex<Vec<Push>>>,
}

impl FakeInlet {
    fn new(claim_check: bool) -> Self {
        Self {
            claim_check,
            outcome: Arc::new(Mutex::new(InletOutcome::Accepted {
                promote_failed: false,
            })),
            pushes: Arc::default(),
        }
    }

    fn answer(&self, outcome: InletOutcome) {
        *self.outcome.lock().unwrap() = outcome;
    }

    fn pushes(&self) -> Vec<Push> {
        self.pushes.lock().unwrap().clone()
    }
}

impl Inlet for FakeInlet {
    fn claim_check_enabled(&self) -> bool {
        self.claim_check
    }

    async fn push(&self, push: Push) -> InletOutcome {
        self.pushes.lock().unwrap().push(push);
        self.outcome.lock().unwrap().clone()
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

struct Harness {
    app: Router,
    inlet: FakeInlet,
}

impl Harness {
    fn new() -> Self {
        Self::with(inference(), false)
    }

    fn with(inference: InferenceConfig, claim_check: bool) -> Self {
        let auth = test_auth();
        let verifier = JwtVerifier::from_jwks_value(
            auth.issuer().to_owned(),
            vec![auth.audience().to_owned()],
            &auth.jwks_json(),
        )
        .unwrap();
        let inlet = FakeInlet::new(claim_check);
        let app = build_router(McpServerDeps {
            public_url: auth.origin().to_owned(),
            oauth_issuer_url: auth.issuer().to_owned(),
            allowed_origins: vec![auth.origin().to_owned()],
            verifier,
            owners: Owners::memory(),
            streams: Streams::memory(),
            inlet: inlet.clone(),
            inference: tessera::config::inference_admission(inference),
            tasks: None,
            steering: None,
            readiness: None,
            shutdown: CancellationToken::new(),
        });
        Self { app, inlet }
    }

    async fn call_send_prompt(
        &self,
        access: Option<&str>,
        id_token: Option<&str>,
        arguments: Value,
    ) -> (StatusCode, Value) {
        let mut req = Request::post("/mcp").header(header::CONTENT_TYPE, "application/json");
        if let Some(t) = access {
            req = req.header(header::AUTHORIZATION, format!("Bearer {t}"));
        }
        if let Some(id) = id_token {
            req = req.header("x-id-token", id);
        }
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "send_prompt", "arguments": arguments}
        });
        let resp = self
            .app
            .clone()
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let parsed = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, parsed)
    }
}

#[tokio::test]
async fn send_prompt_prepares_and_pushes_a_normalized_envelope_once() {
    let h = Harness::new();
    let access = test_token("agent-7", "producer", SCOPES);
    let id_token = test_id_token("agent-7", "producer", Some("Atlas"), None);
    let (status, body) = h
        .call_send_prompt(
            Some(&access),
            Some(&id_token),
            json!({
                "prompt": "hello there",
                "generationId": "gen-door-1",
                "interfaceId": "web",
                "waitForReply": false
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let payload: Value =
        serde_json::from_str(body["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["duplicate"], false);
    assert_eq!(payload["generationId"], "gen-door-1");
    assert_eq!(payload["eventsUrl"], "/v1/events");

    let pushes = h.inlet.pushes();
    assert_eq!(pushes.len(), 1);
    let pushed: Value = serde_json::from_str(&pushes[0].envelope_json).unwrap();
    assert_eq!(pushed["agentId"], "agent-7");
    assert_eq!(pushed["agentName"], "Atlas");
    assert_eq!(pushed["generationId"], "gen-door-1");
    assert_eq!(pushed["prompt"], "hello there");
    assert_eq!(pushed["interfaceId"], "web");
    assert_eq!(pushed["outlet"]["service"], "sse");
    assert!(pushed["outlet"]["target"]["outletId"].is_string());
}

#[test]
fn prepare_envelope_produces_a_valid_normalized_envelope() {
    let env = prepare_envelope(
        &AgentIdentity {
            agent_id: "agent-prep-1".into(),
            agent_name: Some("Nova".into()),
        },
        PrepareEnvelopeInput {
            prompt: "summarize notes".into(),
            generation_id: Some("gen-prep-1".into()),
            session_id: Some("sess-1".into()),
            interface_id: Some("mcp".into()),
            report_plan: Some(true),
            ..PrepareEnvelopeInput::default()
        },
        &inference().default_route,
        chrono::Utc::now(),
    )
    .unwrap();
    let wire: Value = serde_json::from_str(&env.to_json()).unwrap();
    assert_eq!(wire["agentId"], "agent-prep-1");
    assert_eq!(wire["agentName"], "Nova");
    assert_eq!(wire["generationId"], "gen-prep-1");
    assert_eq!(wire["sessionId"], "sess-1");
    assert_eq!(wire["prompt"], "summarize notes");
    assert_eq!(wire["reportPlan"], true);
}

#[test]
fn every_schema_failure_in_the_reference_table_is_rejected_by_validate_envelope() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/envelope_cases.json")).unwrap();
    let route = parse_inference_policy(&fixture["defaultRoute"]).unwrap();
    let mut rows = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let Some(detail) = case["detail"].as_str() else {
            continue;
        };
        rows += 1;
        let body = case["body"].as_str().unwrap();
        let wire: Value = serde_json::from_str(body).unwrap();
        let err = validate_envelope(&wire, &route).unwrap_err();
        assert_eq!(err, detail, "{}", case["name"]);
    }
    assert!(rows > 100, "only {rows} rejection rows");
}

#[tokio::test]
async fn mcp_rejects_missing_or_mismatched_tokens_and_maps_inlet_outcomes() {
    let h = Harness::new();
    let valid_access = test_token("agent-7", "producer", SCOPES);
    let valid_id = test_id_token("agent-7", "producer", Some("Atlas"), None);
    let other_id = test_id_token("agent-other", "producer", Some("Other"), None);

    for (access, id_tok) in [
        (None, Some(valid_id.as_str())),
        (Some(valid_access.as_str()), None),
        (Some("wrong"), Some(valid_id.as_str())),
        (Some(valid_access.as_str()), Some(other_id.as_str())),
    ] {
        let (status, _) = h
            .call_send_prompt(access, id_tok, json!({"prompt": "hi"}))
            .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    assert!(h.inlet.pushes().is_empty());

    // Retired REST intake route returns 404 on the MCP gateway too.
    let retired = h
        .app
        .clone()
        .oneshot(
            Request::post("/v1/envelopes")
                .header(header::AUTHORIZATION, format!("Bearer {valid_access}"))
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retired.status(), StatusCode::NOT_FOUND);

    // InletOutcome::Duplicate maps to duplicate: true.
    h.inlet.answer(InletOutcome::Duplicate);
    let (status, body) = h
        .call_send_prompt(
            Some(&valid_access),
            Some(&valid_id),
            json!({"prompt": "hi", "generationId": "gen-dup-1", "waitForReply": false}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let payload: Value =
        serde_json::from_str(body["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["duplicate"], true);

    // InletOutcome::Saturated / Unreachable / Inflight return 503.
    for outcome in [
        InletOutcome::Saturated { depth: 99 },
        InletOutcome::Inflight,
        InletOutcome::Unreachable {
            rollback_failed_key: None,
        },
    ] {
        h.inlet.answer(outcome);
        let (status, _) = h
            .call_send_prompt(
                Some(&valid_access),
                Some(&valid_id),
                json!({"prompt": "hi", "waitForReply": false}),
            )
            .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    // Disabled provider rejected before inlet push.
    let before = h.inlet.pushes().len();
    let (status, body) = h
        .call_send_prompt(
            Some(&valid_access),
            Some(&valid_id),
            json!({
                "prompt": "hi",
                "inference": [{"service": "isoquant", "model": "some-model"}],
                "waitForReply": false
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["isError"], true);
    assert_eq!(h.inlet.pushes().len(), before);
}
