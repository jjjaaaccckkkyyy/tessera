//! MCP `list_tasks` tool over a recording fake inlet and a scripted task lister.
//! Nothing here touches Redis or SQS.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use serde_json::{Value, json};
use tessera::config::InferenceConfig;
use tessera::envelope::InferenceRoute;
use tessera::intake::{Inlet, InletOutcome, Owners, Push};
use tessera::task::{EstimateSource, TaskError, TaskListItem, TaskLister};
use tessera_auth::{JwtVerifier, test_auth, test_id_token, test_token};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SCOPES: &str = "openid prompts:write outlets:write outlets:read tasks:read steering:write";

fn access_token(sub: &str, scopes: &str) -> String {
    test_token(sub, "producer", scopes)
}

fn id_token(sub: &str) -> String {
    test_id_token(sub, "producer", Some("Atlas"), None)
}

#[derive(Clone)]
struct FakeInlet;

impl Inlet for FakeInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, _push: Push) -> InletOutcome {
        panic!("tasks tests never push");
    }
}

#[derive(Clone)]
struct ScriptedLister {
    calls: Arc<Mutex<Vec<String>>>,
    answer: Arc<Mutex<Result<Vec<TaskListItem>, String>>>,
}

impl ScriptedLister {
    fn items(items: Vec<TaskListItem>) -> Self {
        Self {
            calls: Arc::default(),
            answer: Arc::new(Mutex::new(Ok(items))),
        }
    }

    fn failing() -> Self {
        Self {
            calls: Arc::default(),
            answer: Arc::new(Mutex::new(Err("redis down".into()))),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

impl TaskLister for ScriptedLister {
    fn list_live(
        &self,
        agent_id: String,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<TaskListItem>, TaskError>> + Send + '_>>
    {
        let calls = Arc::clone(&self.calls);
        let answer = self.answer.lock().unwrap().clone();
        Box::pin(async move {
            calls.lock().unwrap().push(agent_id);
            answer.map_err(TaskError::Unavailable)
        })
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

fn item(generation_id: &str, registered_at: &str) -> TaskListItem {
    TaskListItem {
        generation_id: generation_id.into(),
        interface_id: "web".into(),
        agent_name: Some("Atlas".into()),
        description: "triage inbox".into(),
        estimated_turns: 5,
        estimate_source: EstimateSource::Model,
        registered_at: registered_at.into(),
        latest_steer: None,
        steers: 0,
    }
}

struct Harness {
    app: Router,
    lister: ScriptedLister,
}

impl Harness {
    fn with(answer: ScriptedLister, max: usize) -> Self {
        let auth = test_auth();
        let verifier = JwtVerifier::from_jwks_value(
            auth.issuer().to_owned(),
            vec![auth.audience().to_owned()],
            &auth.jwks_json(),
        )
        .unwrap();
        let lister = answer.clone();
        let app = build_router(McpServerDeps {
            public_url: auth.origin().to_owned(),
            oauth_issuer_url: auth.issuer().to_owned(),
            allowed_origins: vec![auth.origin().to_owned()],
            verifier,
            owners: Owners::memory(),
            streams: Streams::memory(),
            inlet: FakeInlet,
            inference: tessera::config::inference_admission(inference()),
            tasks: Some((Arc::new(answer), max)),
            steering: None,
            readiness: None,
            shutdown: CancellationToken::new(),
        });
        Self { app, lister }
    }

    async fn call_list_tasks(
        &self,
        bearer: Option<&str>,
        x_id: Option<&str>,
        arguments: Value,
    ) -> (StatusCode, Value) {
        let mut req = Request::post("/mcp").header(header::CONTENT_TYPE, "application/json");
        if let Some(t) = bearer {
            req = req.header(header::AUTHORIZATION, format!("Bearer {t}"));
        }
        if let Some(id) = x_id {
            req = req.header("x-id-token", id);
        }
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "list_tasks",
                "arguments": arguments
            }
        });
        let response = self
            .app
            .clone()
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, parsed)
    }
}

fn tool_payload(resp: &Value) -> Value {
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    serde_json::from_str(text).unwrap()
}

#[tokio::test]
async fn list_tasks_derives_agent_id_from_id_token_and_projects_entries() {
    let listed = vec![
        item("msg-a", "2026-11-18T10:00:00.000Z"),
        item("msg-b", "2026-11-18T11:00:00.000Z"),
    ];
    let h = Harness::with(ScriptedLister::items(listed.clone()), 10);
    let (status, body) = h
        .call_list_tasks(
            Some(&access_token("sub-agent-7", SCOPES)),
            Some(&id_token("sub-agent-7")),
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(tool_payload(&body), json!({"tasks": listed}));
    assert_eq!(h.lister.calls(), ["sub-agent-7"]);
}

#[tokio::test]
async fn list_tasks_rejects_caller_supplied_agent_id() {
    let h = Harness::with(ScriptedLister::items(vec![]), 10);
    let (status, body) = h
        .call_list_tasks(
            Some(&access_token("sub-agent-7", SCOPES)),
            Some(&id_token("sub-agent-7")),
            json!({"agentId": "other-agent"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["isError"], true);
    assert!(h.lister.calls().is_empty());
}

#[tokio::test]
async fn list_tasks_rejects_missing_tokens_and_missing_scope_before_the_lister_runs() {
    let h = Harness::with(ScriptedLister::items(vec![]), 10);
    let valid_access = access_token("sub-agent-7", SCOPES);
    let valid_id = id_token("sub-agent-7");

    for (bearer, x_id) in [
        (None, Some(valid_id.as_str())),
        (Some(valid_access.as_str()), None),
        (Some("wrong-key"), Some(valid_id.as_str())),
        (Some(valid_access.as_str()), Some("wrong-id-token")),
    ] {
        let (status, _) = h.call_list_tasks(bearer, x_id, json!({})).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    let (status, _) = h
        .call_list_tasks(
            Some(&access_token("sub-agent-7", "openid prompts:write")),
            Some(&valid_id),
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(h.lister.calls().is_empty());
}

#[tokio::test]
async fn list_tasks_maps_a_lister_failure_to_503() {
    let h = Harness::with(ScriptedLister::failing(), 10);
    let (status, _) = h
        .call_list_tasks(
            Some(&access_token("sub-agent-7", SCOPES)),
            Some(&id_token("sub-agent-7")),
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn list_tasks_caps_results_at_the_wired_limit_newest_first() {
    let listed: Vec<_> = (0..12)
        .map(|i| {
            item(
                &format!("msg-{i:02}"),
                &format!("2026-11-18T10:{i:02}:00.000Z"),
            )
        })
        .rev()
        .collect();
    let h = Harness::with(ScriptedLister::items(listed), 10);
    let (status, body) = h
        .call_list_tasks(
            Some(&access_token("sub-agent-7", SCOPES)),
            Some(&id_token("sub-agent-7")),
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let payload = tool_payload(&body);
    let tasks = payload["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 10);
    assert_eq!(tasks[0]["registeredAt"], "2026-11-18T10:11:00.000Z");
}

#[tokio::test]
async fn list_tasks_answers_empty_when_no_seam_is_wired() {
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
        inlet: FakeInlet,
        inference: tessera::config::inference_admission(inference()),
        tasks: None,
        steering: None,
        readiness: None,
        shutdown: CancellationToken::new(),
    });
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "list_tasks", "arguments": {}}
    });
    let response = app
        .oneshot(
            Request::post("/mcp")
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", access_token("sub-agent-7", SCOPES)),
                )
                .header("x-id-token", id_token("sub-agent-7"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(tool_payload(&parsed), json!({"tasks": []}));
}
