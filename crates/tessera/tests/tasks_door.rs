//! `GET /v1/tasks/:agentId` over a recording fake inlet and a scripted task
//! lister. Nothing here touches Redis or SQS.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tessera::config::{InferenceConfig, IntakeConfig};
use tessera::envelope::InferenceRoute;
use tessera::intake::{Access, Door, Inlet, InletOutcome, Push};
use tessera::task::{EstimateSource, TaskError, TaskListItem, TaskLister};
use tower::ServiceExt;

fn token() -> String {
    tessera_auth::test_token(
        "sub-producer",
        "producer",
        "envelopes:write tasks:read steering:write",
    )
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

fn intake_config() -> IntakeConfig {
    IntakeConfig {
        port: 0,
        body_warn_bytes: 1_048_576,
        seen_ttl_seconds: 3600,
        max_backlog: 16,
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
    door: Door<FakeInlet>,
    lister: ScriptedLister,
}

impl Harness {
    fn with(answer: ScriptedLister, max: usize) -> Self {
        let lister = answer.clone();
        let door = Door::new(
            intake_config(),
            inference(),
            FakeInlet,
            Access::harness(tessera_auth::test_auth()),
        )
        .with_tasks(Arc::new(answer), max);
        Self { door, lister }
    }

    fn router(&self) -> Router {
        self.door.router()
    }

    async fn get(&self, path: &str, token: Option<&str>) -> (StatusCode, Value) {
        let mut request = Request::get(path);
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let response = self
            .router()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, body)
    }
}

#[tokio::test]
async fn tasks_list_projects_entries_with_no_storage_leakage() {
    let listed = vec![
        item("msg-a", "2026-11-18T10:00:00.000Z"),
        item("msg-b", "2026-11-18T11:00:00.000Z"),
    ];
    let h = Harness::with(ScriptedLister::items(listed.clone()), 10);
    let (status, body) = h.get("/v1/tasks/agent-7", Some(&token())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"tasks": listed}));
    assert_eq!(h.lister.calls(), ["agent-7"]);
}

#[tokio::test]
async fn malformed_tasks_routes_404_without_touching_the_lister() {
    let h = Harness::with(ScriptedLister::items(vec![]), 10);
    let auth = token();
    for path in [
        "/v1/tasks/%ZZ",
        "/v1/tasks/%",
        "/v1/tasks/a/b",
        "/v1/tasks/agent-7?since=1",
        "/v1/tasks",
        "/v1/tasks/",
    ] {
        let (status, body) = h.get(path, Some(&auth)).await;
        assert_eq!((path, status), (path, StatusCode::NOT_FOUND), "{path}");
        assert_eq!(body, json!({"error": "not found"}), "{path}");
    }
    assert!(h.lister.calls().is_empty());
}

#[tokio::test]
async fn tasks_rejects_missing_or_wrong_keys_before_the_lister_runs() {
    let h = Harness::with(ScriptedLister::items(vec![]), 10);
    let valid = token();
    let mut tampered = valid.clone();
    let last = tampered.pop().unwrap();
    tampered.push(if last == 'A' { 'B' } else { 'A' });
    for cred in [None, Some(""), Some("wrong-key"), Some(tampered.as_str())] {
        let (status, body) = h.get("/v1/tasks/agent-7", cred).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, json!({"error": "unauthorized"}));
    }
    let dup = Request::get("/v1/tasks/agent-7")
        .header("authorization", format!("Bearer {valid}"))
        .header("authorization", format!("Bearer {valid}"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        h.router().oneshot(dup).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert!(h.lister.calls().is_empty());
}

#[tokio::test]
async fn tasks_maps_a_lister_failure_to_503() {
    let h = Harness::with(ScriptedLister::failing(), 10);
    let (status, body) = h.get("/v1/tasks/agent-7", Some(&token())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, json!({"error": "inlet unreachable"}));
}

#[tokio::test]
async fn tasks_answers_an_unknown_agent_with_an_empty_list() {
    let h = Harness::with(ScriptedLister::items(vec![]), 10);
    let (status, body) = h.get("/v1/tasks/nobody", Some(&token())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"tasks": []}));
}

#[tokio::test]
async fn tasks_rejects_post_with_404_before_auth() {
    let h = Harness::with(ScriptedLister::items(vec![]), 10);
    let request = Request::post("/v1/tasks/agent-7")
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .unwrap();
    let response = h.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(h.lister.calls().is_empty());
}

#[tokio::test]
async fn tasks_caps_results_at_the_wired_limit_newest_first() {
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
    let (status, body) = h.get("/v1/tasks/agent-7", Some(&token())).await;
    assert_eq!(status, StatusCode::OK);
    let tasks = body["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 10);
    assert_eq!(tasks[0]["registeredAt"], "2026-11-18T10:11:00.000Z");
}

#[tokio::test]
async fn tasks_answers_empty_when_no_seam_is_wired() {
    let door = Door::new(
        intake_config(),
        inference(),
        FakeInlet,
        Access::harness(tessera_auth::test_auth()),
    );
    let response = door
        .router()
        .oneshot(
            Request::get("/v1/tasks/agent-7")
                .header("authorization", format!("Bearer {}", token()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap(),
        json!({"tasks": []})
    );
}

#[tokio::test]
async fn tasks_lists_opaque_agent_ids_and_decoded_segments() {
    let h = Harness::with(ScriptedLister::items(vec![]), 10);
    let auth = token();
    // Tessera agent ids are opaque, not UUIDs: no 404 for non-UUID shapes.
    let (status, _) = h.get("/v1/tasks/web-agent-7", Some(&auth)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = h.get("/v1/tasks/agent%2F7", Some(&auth)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.lister.calls(), ["web-agent-7", "agent/7"]);
}

#[tokio::test]
async fn tasks_answers_503_while_draining() {
    let h = Harness::with(ScriptedLister::items(vec![]), 10);
    h.door.start_draining();
    let (status, body) = h.get("/v1/tasks/agent-7", Some(&token())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, json!({"error": "draining"}));
    assert!(h.lister.calls().is_empty());
}
