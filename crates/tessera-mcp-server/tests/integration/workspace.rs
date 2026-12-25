use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use clap::Parser;
use serde_json::{Value, json};
use tessera_auth::{Auth, JwtVerifier, test_auth, test_id_token, test_token};
use tessera_core::keys::Keys;
use tessera_mcp_server::config::{InferenceAdmission, McpServerArgs, McpServerConfig};
use tessera_mcp_server::intake::{Inlet, InletOutcome, Owners, Push};
use tessera_mcp_server::server::{
    McpServerDeps, build_router_with_workspace, build_router_with_workspace_and_scheduler,
};
use tessera_mcp_server::workspace::WorkspaceDeps;
use tessera_store::agent_prompt::AgentPromptStore;
use tessera_store::context::{ContextKey, ContextStore};
use tessera_store::workspace::WorkspaceStore;
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const ALL_SCOPES: &str =
    "openid prompts:write outlets:write outlets:read tasks:read steering:write";
const ISSUER: &str = "https://tessera.test";
const MCP_PUBLIC_URL: &str = "https://mcp.tessera.test";
const WEB_ORIGIN: &str = "https://app.tessera.test";

#[derive(Clone, Default)]
struct RecordingInlet {
    seen: Arc<Mutex<HashSet<String>>>,
    envelopes: Arc<Mutex<Vec<Value>>>,
    reject: Arc<AtomicBool>,
}

impl RecordingInlet {
    fn captured(&self) -> Vec<Value> {
        self.envelopes.lock().unwrap().clone()
    }

    fn set_reject(&self, reject: bool) {
        self.reject.store(reject, Ordering::SeqCst);
    }
}

impl Inlet for RecordingInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, push: Push) -> InletOutcome {
        if self.reject.load(Ordering::SeqCst) {
            return InletOutcome::Unreachable {
                rollback_failed_key: None,
            };
        }
        let inserted = self.seen.lock().unwrap().insert(push.generation_id.clone());
        if !inserted {
            return InletOutcome::Duplicate;
        }
        if let Ok(env) = serde_json::from_str::<Value>(&push.envelope_json) {
            self.envelopes.lock().unwrap().push(env);
        }
        InletOutcome::Accepted {
            promote_failed: false,
        }
    }
}

struct TestHarness {
    app: Router,
    streams: Streams,
    workspace: WorkspaceStore,
    context: ContextStore,
    agent_prompts: AgentPromptStore,
    inlet: RecordingInlet,
    shutdown: CancellationToken,
}

fn setup(routine_min_interval_secs: u64, start_scheduler: bool) -> TestHarness {
    let auth: Auth = test_auth();
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer().to_owned(),
        vec![auth.audience().to_owned(), MCP_PUBLIC_URL.to_owned()],
        &auth.jwks_json(),
    )
    .unwrap();
    let keys = Keys::with_prefix("test-ws-gw:");
    let streams = Streams::memory();
    let owners = Owners::memory();
    let inlet = RecordingInlet::default();
    let workspace = WorkspaceStore::memory(keys.clone());
    let context = ContextStore::memory(keys.clone(), 3600);
    let agent_prompts = AgentPromptStore::memory(keys);
    let shutdown = CancellationToken::new();

    let deps = McpServerDeps {
        public_url: MCP_PUBLIC_URL.to_owned(),
        oauth_issuer_url: ISSUER.to_owned(),
        allowed_origins: vec![WEB_ORIGIN.to_owned()],
        verifier,
        owners,
        streams: streams.clone(),
        inlet: inlet.clone(),
        inference: InferenceAdmission::default(),
        tasks: None,
        steering: None,
        readiness: None,
        shutdown: shutdown.clone(),
    };
    let ws_deps = WorkspaceDeps::new(
        workspace.clone(),
        context.clone(),
        agent_prompts.clone(),
        routine_min_interval_secs,
        100,
    );
    let app = if start_scheduler {
        build_router_with_workspace_and_scheduler(deps, ws_deps)
    } else {
        build_router_with_workspace(deps, ws_deps)
    };
    TestHarness {
        app,
        streams,
        workspace,
        context,
        agent_prompts,
        inlet,
        shutdown,
    }
}

async fn send_authed(
    app: &Router,
    method: &str,
    uri: &str,
    sub: &str,
    scopes: &str,
    body: Option<Value>,
) -> Response {
    let access = test_token(sub, "tessera-web", scopes);
    let id = test_id_token(sub, "tessera-web", Some(&format!("Name {sub}")), None);
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {access}"))
        .header("x-id-token", id);
    let payload = match body {
        Some(v) => {
            req = req.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    app.clone()
        .oneshot(req.body(payload).unwrap())
        .await
        .unwrap()
}

async fn body_json(resp: Response) -> Value {
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn cors_preflight_allows_configured_and_loopback_and_rejects_unknown() {
    let h = setup(60, false);

    for origin in [WEB_ORIGIN, "http://localhost:5173", "http://127.0.0.1:4173"] {
        let req = Request::builder()
            .method("OPTIONS")
            .uri("/v1/workspace/agents")
            .header(header::ORIGIN, origin)
            .body(Body::empty())
            .unwrap();
        let resp = h.app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT, "origin {origin}");
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .and_then(|v| v.to_str().ok()),
            Some(origin)
        );
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_METHODS)
                .and_then(|v| v.to_str().ok()),
            Some("GET, POST, PUT, PATCH, DELETE, OPTIONS")
        );
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
                .and_then(|v| v.to_str().ok()),
            Some("x-outlet-id")
        );
        assert_eq!(
            resp.headers()
                .get(header::VARY)
                .and_then(|v| v.to_str().ok()),
            Some("Origin")
        );
    }

    let bad = Request::builder()
        .method("OPTIONS")
        .uri("/v1/workspace/agents")
        .header(header::ORIGIN, "https://attacker.example")
        .body(Body::empty())
        .unwrap();
    let resp = h.app.clone().oneshot(bad).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert!(
        resp.headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );
}

#[tokio::test]
async fn auth_scope_and_cross_user_isolation() {
    let h = setup(60, false);

    // Missing auth -> 401 + WWW-Authenticate
    let unauth = h
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/workspace/me")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    assert!(unauth.headers().get(header::WWW_AUTHENTICATE).is_some());

    // Wrong scope -> 403 across reads, writes, tasks, steer
    let read_denied = send_authed(
        &h.app,
        "GET",
        "/v1/workspace/agents",
        "agent-a",
        "openid",
        None,
    )
    .await;
    assert_eq!(read_denied.status(), StatusCode::FORBIDDEN);

    let write_denied = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-a",
        "openid tasks:read",
        Some(json!({"handle": "alpha", "name": "Alpha"})),
    )
    .await;
    assert_eq!(write_denied.status(), StatusCode::FORBIDDEN);

    let tasks_denied = send_authed(
        &h.app,
        "GET",
        "/v1/workspace/tasks",
        "agent-a",
        "openid prompts:write",
        None,
    )
    .await;
    assert_eq!(tasks_denied.status(), StatusCode::FORBIDDEN);

    let steer_denied = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/generations/gen-1/steer",
        "agent-a",
        "openid prompts:write",
        Some(json!({"text": "pivot"})),
    )
    .await;
    assert_eq!(steer_denied.status(), StatusCode::FORBIDDEN);

    // /v1/workspace/me returns identity & default route info
    let me = send_authed(
        &h.app,
        "GET",
        "/v1/workspace/me",
        "agent-a",
        ALL_SCOPES,
        None,
    )
    .await;
    assert_eq!(me.status(), StatusCode::OK);
    let me_json = body_json(me).await;
    assert_eq!(me_json["userId"], "agent-a");
    assert_eq!(me_json["sub"], "agent-a");
    assert_eq!(me_json["clientId"], "tessera-web");
    assert_eq!(me_json["openrouterEnabled"], true);

    // Create resources as agent-a
    let bot_resp = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-a",
        ALL_SCOPES,
        Some(json!({"handle": "alpha", "name": "Alpha"})),
    )
    .await;
    assert_eq!(bot_resp.status(), StatusCode::CREATED);
    let agent_id = body_json(bot_resp).await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let thr_resp = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/threads",
        "agent-a",
        ALL_SCOPES,
        Some(json!({"kind": "direct", "participantAgentIds": [agent_id]})),
    )
    .await;
    assert_eq!(thr_resp.status(), StatusCode::CREATED);
    let thread_id = body_json(thr_resp).await["thread"]["threadId"]
        .as_str()
        .unwrap()
        .to_owned();

    let send_resp = send_authed(
        &h.app,
        "POST",
        &format!("/v1/workspace/threads/{thread_id}/messages"),
        "agent-a",
        ALL_SCOPES,
        Some(json!({"prompt": "hi alpha", "generationId": "gen-owned-a"})),
    )
    .await;
    assert_eq!(send_resp.status(), StatusCode::ACCEPTED);

    let rt_resp = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/routines",
        "agent-a",
        ALL_SCOPES,
        Some(json!({
            "name": "Morning",
            "agentId": agent_id,
            "threadId": thread_id,
            "prompt": "check in",
            "intervalSecs": 60
        })),
    )
    .await;
    assert_eq!(rt_resp.status(), StatusCode::CREATED);
    let routine_id = body_json(rt_resp).await["routine"]["routineId"]
        .as_str()
        .unwrap()
        .to_owned();

    // agent-b cannot view, patch, delete, message, run, or steer agent-a's resources
    assert_eq!(
        send_authed(
            &h.app,
            "PATCH",
            &format!("/v1/workspace/agents/{agent_id}"),
            "agent-b",
            ALL_SCOPES,
            Some(json!({"name": "Hijack"})),
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send_authed(
            &h.app,
            "DELETE",
            &format!("/v1/workspace/agents/{agent_id}"),
            "agent-b",
            ALL_SCOPES,
            None,
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send_authed(
            &h.app,
            "GET",
            &format!("/v1/workspace/threads/{thread_id}/messages"),
            "agent-b",
            ALL_SCOPES,
            None,
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send_authed(
            &h.app,
            "POST",
            &format!("/v1/workspace/threads/{thread_id}/messages"),
            "agent-b",
            ALL_SCOPES,
            Some(json!({"prompt": "steal"})),
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send_authed(
            &h.app,
            "POST",
            &format!("/v1/workspace/routines/{routine_id}/run"),
            "agent-b",
            ALL_SCOPES,
            None,
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/generations/gen-owned-a/steer",
            "agent-b",
            ALL_SCOPES,
            Some(json!({"text": "hijack"})),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    // agent-a owns generation -> passes auth/ownership, hits 503 only because steering Redis is unconfigured in unit test
    assert_eq!(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/generations/gen-owned-a/steer",
            "agent-a",
            ALL_SCOPES,
            Some(json!({"text": "keep it brief"})),
        )
        .await
        .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn bot_crud_duplicate_handle_and_idempotent_seed() {
    let h = setup(60, false);

    let seed1 = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents/seed",
        "agent-seed",
        ALL_SCOPES,
        None,
    )
    .await;
    assert_eq!(seed1.status(), StatusCode::OK);
    let j1 = body_json(seed1).await;
    assert_eq!(j1["seeded"], true);
    assert_eq!(j1["agents"].as_array().unwrap().len(), 3);

    let seed2 = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents/seed",
        "agent-seed",
        ALL_SCOPES,
        None,
    )
    .await;
    assert_eq!(seed2.status(), StatusCode::OK);
    let j2 = body_json(seed2).await;
    assert_eq!(j2["seeded"], false);
    assert_eq!(j2["agents"].as_array().unwrap().len(), 3);

    // Duplicate handle -> 409
    let dup = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-seed",
        ALL_SCOPES,
        Some(json!({"handle": "@CHIEF", "name": "Dup Chief"})),
    )
    .await;
    assert_eq!(dup.status(), StatusCode::CONFLICT);

    // Create custom bot, patch route override and clear with null, then delete
    let created = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-seed",
        ALL_SCOPES,
        Some(json!({
            "handle": "ops",
            "name": "Ops Bot",
            "role": "SRE",
            "service": "openrouter",
            "model": "anthropic/claude-sonnet-4"
        })),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let agent_id = body_json(created).await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let patched = send_authed(
        &h.app,
        "PATCH",
        &format!("/v1/workspace/agents/{agent_id}"),
        "agent-seed",
        ALL_SCOPES,
        Some(json!({"name": "Platform Ops", "service": null, "model": null})),
    )
    .await;
    assert_eq!(patched.status(), StatusCode::OK);
    let pjson = body_json(patched).await;
    assert_eq!(pjson["agent"]["name"], "Platform Ops");
    assert!(pjson["agent"]["service"].is_null());
    assert!(pjson["agent"]["model"].is_null());

    let deleted = send_authed(
        &h.app,
        "DELETE",
        &format!("/v1/workspace/agents/{agent_id}"),
        "agent-seed",
        ALL_SCOPES,
        None,
    )
    .await;
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn create_bot_auto_derives_handle_and_validates_explicit_handle() {
    let h = setup(60, false);

    let first = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-auto",
        ALL_SCOPES,
        Some(json!({"name": "Field Notes", "role": "Summarizer"})),
    )
    .await;
    assert_eq!(first.status(), StatusCode::CREATED);
    let first_json = body_json(first).await;
    assert_eq!(first_json["agent"]["handle"], "field-notes");
    assert_eq!(first_json["agent"]["role"], "Summarizer");
    assert!(first_json["agent"].get("instructions").is_none());

    let second = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-auto",
        ALL_SCOPES,
        Some(json!({"name": "Field Notes", "role": "Reviewer"})),
    )
    .await;
    assert_eq!(second.status(), StatusCode::CREATED);
    assert_eq!(body_json(second).await["agent"]["handle"], "field-notes-2");

    let third = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-auto",
        ALL_SCOPES,
        Some(json!({"name": "Field Notes", "role": "Archivist"})),
    )
    .await;
    assert_eq!(third.status(), StatusCode::CREATED);
    assert_eq!(body_json(third).await["agent"]["handle"], "field-notes-3");

    let unicode = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-auto",
        ALL_SCOPES,
        Some(json!({"name": "日本語", "role": "Translator"})),
    )
    .await;
    assert_eq!(unicode.status(), StatusCode::CREATED);
    assert_eq!(body_json(unicode).await["agent"]["handle"], "teammate");

    let explicit = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-auto",
        ALL_SCOPES,
        Some(json!({"handle": "@Custom_Ops", "name": "Ops", "role": "On-call"})),
    )
    .await;
    assert_eq!(explicit.status(), StatusCode::CREATED);
    let explicit_json = body_json(explicit).await;
    assert_eq!(explicit_json["agent"]["handle"], "custom_ops");
    let explicit_id = explicit_json["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    for bad in ["", "   ", "bad!", "everyone"] {
        let resp = send_authed(
            &h.app,
            "POST",
            "/v1/workspace/agents",
            "agent-auto",
            ALL_SCOPES,
            Some(json!({"handle": bad, "name": "Invalid"})),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for explicit handle {bad:?}"
        );
    }

    let patched = send_authed(
        &h.app,
        "PATCH",
        &format!("/v1/workspace/agents/{explicit_id}"),
        "agent-auto",
        ALL_SCOPES,
        Some(json!({"role": "Reliability"})),
    )
    .await;
    assert_eq!(patched.status(), StatusCode::OK);
    let patched_json = body_json(patched).await;
    assert_eq!(patched_json["agent"]["role"], "Reliability");
    assert!(patched_json["agent"].get("instructions").is_none());
}

#[tokio::test]
async fn direct_thread_persists_pending_prompt_and_merges_context_on_reload() {
    let h = setup(60, false);

    let agent_id = body_json(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/agents",
            "agent-d",
            ALL_SCOPES,
            Some(json!({"handle": "helper", "name": "Helper", "role": "Concise assistant"})),
        )
        .await,
    )
    .await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let thread_id = body_json(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/threads",
            "agent-d",
            ALL_SCOPES,
            Some(json!({"kind": "direct", "participantAgentIds": [agent_id], "title": "Main"})),
        )
        .await,
    )
    .await["thread"]["threadId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Seed an earlier settled turn in ContextStore
    h.context
        .append_delivered(
            &ContextKey::new("agent-d", &thread_id),
            "Earlier question",
            "Earlier answer",
        )
        .await
        .unwrap();

    let send_resp = send_authed(
        &h.app,
        "POST",
        &format!("/v1/workspace/threads/{thread_id}/messages"),
        "agent-d",
        ALL_SCOPES,
        Some(json!({"prompt": "Pending turn prompt", "generationId": "gen-pending-1"})),
    )
    .await;
    assert_eq!(send_resp.status(), StatusCode::ACCEPTED);
    let sent = body_json(send_resp).await;
    let outlet_id = sent["outletId"].as_str().unwrap().to_owned();
    assert_eq!(sent["generationId"], "gen-pending-1");
    assert_eq!(sent["rootGenerationId"], "gen-pending-1");

    // Verify envelope carries bot persona systemMessage and sessionId = threadId
    let captured = h.inlet.captured();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0]["sessionId"], thread_id);
    assert_eq!(captured[0]["interfaceId"], "web");
    assert_eq!(captured[0]["agentId"], agent_id);
    assert_eq!(captured[0]["allowAgentPromptSetup"], true);
    let system_message = captured[0]["systemMessage"].as_str().unwrap();
    assert!(system_message.contains("You are Helper (@helper)."));
    assert!(system_message.contains("Role: Concise assistant."));

    // Reload BEFORE reply settles -> pending prompt is present with status=running alongside ContextStore history!
    let reload = body_json(
        send_authed(
            &h.app,
            "GET",
            &format!("/v1/workspace/threads/{thread_id}/messages"),
            "agent-d",
            ALL_SCOPES,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(reload["messages"].as_array().unwrap().len(), 2);
    assert_eq!(reload["generations"].as_array().unwrap().len(), 1);
    assert_eq!(reload["generations"][0]["status"], "running");
    assert_eq!(reload["generations"][0]["prompt"], "Pending turn prompt");

    // Publish ephemeral plan + terminal reply and wait for watcher to settle metadata
    h.streams
        .publish_delta(
            &outlet_id,
            "agent-d",
            "gen-pending-1",
            "plan",
            "Checking notes",
        )
        .await
        .unwrap();
    h.streams
        .publish(
            &outlet_id,
            "agent-d",
            "gen-pending-1",
            "reply",
            &json!({"generationId": "gen-pending-1", "outcome": "delivered", "replyText": "All settled!"}),
        )
        .await
        .unwrap();

    let mut settled = false;
    for _ in 0..40 {
        if let Some(meta) = h
            .workspace
            .get_message_meta("agent-d", &thread_id, "gen-pending-1")
            .await
            .unwrap()
            && meta.status.is_terminal()
        {
            assert_eq!(meta.reply_text.as_deref(), Some("All settled!"));
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(settled, "settlement watcher did not settle gen-pending-1");
}

#[tokio::test]
async fn group_thread_ping_pong_terminates_strictly_at_max_handoff_hops() {
    let h = setup(60, false);

    let bot_a = body_json(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/agents",
            "agent-g",
            ALL_SCOPES,
            Some(json!({"handle": "bota", "name": "Bot A"})),
        )
        .await,
    )
    .await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let bot_b = body_json(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/agents",
            "agent-g",
            ALL_SCOPES,
            Some(json!({"handle": "botb", "name": "Bot B"})),
        )
        .await,
    )
    .await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let thread_id = body_json(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/threads",
            "agent-g",
            ALL_SCOPES,
            Some(json!({
                "kind": "group",
                "participantAgentIds": [bot_a, bot_b],
                "maxHandoffHops": 3
            })),
        )
        .await,
    )
    .await["thread"]["threadId"]
        .as_str()
        .unwrap()
        .to_owned();

    let send_resp = send_authed(
        &h.app,
        "POST",
        &format!("/v1/workspace/threads/{thread_id}/messages"),
        "agent-g",
        ALL_SCOPES,
        Some(json!({"prompt": "@bota start the ping pong", "generationId": "root-pp"})),
    )
    .await;
    assert_eq!(send_resp.status(), StatusCode::ACCEPTED);
    let outlet_id = body_json(send_resp).await["outletId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Simulate adversarial worker that always replies mentioning the other bot.
    let mut replied = HashSet::new();
    for _ in 0..80 {
        let metas = h
            .workspace
            .list_message_meta("agent-g", &thread_id)
            .await
            .unwrap();
        let mut progress = false;
        for meta in &metas {
            if !meta.status.is_terminal() && replied.insert(meta.generation_id.clone()) {
                let other = if meta.agent_handle == "bota" {
                    "@botb tag!"
                } else {
                    "@bota tag!"
                };
                h.streams
                    .publish(
                        &outlet_id,
                        "agent-g",
                        &meta.generation_id,
                        "reply",
                        &json!({
                            "generationId": meta.generation_id,
                            "outcome": "delivered",
                            "replyText": other
                        }),
                    )
                    .await
                    .unwrap();
                progress = true;
            }
        }
        if !progress && metas.len() == 4 && metas.iter().all(|m| m.status.is_terminal()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // Give any stray hop-4 dispatch a brief window to prove nothing fires.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let metas = h
        .workspace
        .list_message_meta("agent-g", &thread_id)
        .await
        .unwrap();
    // Hops 0 (bota), 1 (botb), 2 (bota), 3 (botb) => exactly 4 messages total.
    assert_eq!(metas.len(), 4);
    let mut hops: Vec<u8> = metas.iter().map(|m| m.hop).collect();
    hops.sort();
    assert_eq!(hops, vec![0, 1, 2, 3]);
    assert!(metas.iter().all(|m| m.root_generation_id == "root-pp"));
    assert!(metas.iter().all(|m| m.status.is_terminal()));
    let group_captured = h.inlet.captured();
    assert_eq!(group_captured.len(), 4);
    for env in &group_captured {
        assert!(env.get("agentId").and_then(Value::as_str).is_some());
        assert_eq!(env["allowAgentPromptSetup"], false);
    }
}

#[tokio::test]
async fn routine_crud_min_interval_manual_dedup_and_scheduler_tick() {
    let h = setup(60, true);

    let agent_id = body_json(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/agents",
            "agent-r",
            ALL_SCOPES,
            Some(json!({"handle": "cron", "name": "Cron Bot"})),
        )
        .await,
    )
    .await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let thread_id = body_json(
        send_authed(
            &h.app,
            "POST",
            "/v1/workspace/threads",
            "agent-r",
            ALL_SCOPES,
            Some(json!({"kind": "direct", "participantAgentIds": [agent_id]})),
        )
        .await,
    )
    .await["thread"]["threadId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Below routine_min_interval_secs -> 400
    let too_fast = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/routines",
        "agent-r",
        ALL_SCOPES,
        Some(json!({
            "name": "Too fast",
            "agentId": agent_id,
            "threadId": thread_id,
            "prompt": "ping",
            "intervalSecs": 30
        })),
    )
    .await;
    assert_eq!(too_fast.status(), StatusCode::BAD_REQUEST);

    let created = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/routines",
        "agent-r",
        ALL_SCOPES,
        Some(json!({
            "name": "Digest",
            "agentId": agent_id,
            "threadId": thread_id,
            "prompt": "daily digest",
            "intervalSecs": 300
        })),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let routine_id = body_json(created).await["routine"]["routineId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Manual run twice in same tick bucket deduplicates deterministically.
    let run1 = body_json(
        send_authed(
            &h.app,
            "POST",
            &format!("/v1/workspace/routines/{routine_id}/run"),
            "agent-r",
            ALL_SCOPES,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(run1["duplicate"], false);

    let run2 = body_json(
        send_authed(
            &h.app,
            "POST",
            &format!("/v1/workspace/routines/{routine_id}/run"),
            "agent-r",
            ALL_SCOPES,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(run2["duplicate"], true);
    assert_eq!(run1["generationId"], run2["generationId"]);
    let routine_captured = h.inlet.captured();
    assert_eq!(routine_captured.len(), 1);
    assert_eq!(routine_captured[0]["agentId"], agent_id);
    assert_eq!(routine_captured[0]["allowAgentPromptSetup"], false);

    // Move next_run_at_ms into the past so the background scheduler fires it once via CAS.
    let mut rt = h
        .workspace
        .get_routine("agent-r", &routine_id)
        .await
        .unwrap()
        .unwrap();
    rt.next_run_at_ms = 1_000;
    h.workspace.put_routine("agent-r", &rt).await.unwrap();

    let mut advanced = false;
    for _ in 0..40 {
        let cur = h
            .workspace
            .get_routine("agent-r", &routine_id)
            .await
            .unwrap()
            .unwrap();
        if cur.next_run_at_ms > 1_000 {
            advanced = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        advanced,
        "background routine scheduler did not advance tick"
    );
    let all_routine_captured = h.inlet.captured();
    assert!(!all_routine_captured.is_empty());
    for env in &all_routine_captured {
        assert_eq!(env["agentId"], agent_id);
        assert_eq!(env["allowAgentPromptSetup"], false);
    }

    let del = send_authed(
        &h.app,
        "DELETE",
        &format!("/v1/workspace/routines/{routine_id}"),
        "agent-r",
        ALL_SCOPES,
        None,
    )
    .await;
    assert_eq!(del.status(), StatusCode::NO_CONTENT);
    h.shutdown.cancel();
}

#[test]
fn config_parses_generation_inference_routing_and_workspace_flags() {
    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: McpServerArgs,
    }

    let cli = Cli::parse_from([
        "tessera-mcp-server",
        "--envelope-queue-url",
        "https://sqs.example/queue",
        "--context-table",
        "custom-context",
        "--routine-poll-interval-ms",
        "5000",
        "--routine-min-interval-secs",
        "120",
        "--generation-inference-routing",
        r#"[{"service":"openrouter","model":"anthropic/claude-sonnet-4"}]"#,
    ]);
    let cfg = McpServerConfig::from_args(&cli.args).unwrap();
    assert_eq!(cfg.context_table, "custom-context");
    assert_eq!(cfg.routine_poll_interval_ms, 5000);
    assert_eq!(cfg.routine_min_interval_secs, 120);
    assert_eq!(
        cfg.inference.default_route[0].model,
        "anthropic/claude-sonnet-4"
    );

    let bad_cli = Cli::parse_from([
        "tessera-mcp-server",
        "--envelope-queue-url",
        "https://sqs.example/queue",
        "--generation-inference-routing",
        "not-json",
    ]);
    assert!(McpServerConfig::from_args(&bad_cli.args).is_err());
}

#[tokio::test]
async fn bot_prompt_routes_cas_validation_scopes_cors_put_and_delete_cleanup() {
    use tessera_core::types::{AGENT_PROMPT_MAX_BYTES, AgentPromptStatus};

    let h = setup(60, false);

    let preflight = h
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("OPTIONS")
                .uri("/v1/workspace/agents/bot-missing/prompt")
                .header(header::ORIGIN, WEB_ORIGIN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        preflight
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_METHODS)
            .and_then(|v| v.to_str().ok()),
        Some("GET, POST, PUT, PATCH, DELETE, OPTIONS")
    );

    let created = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-p",
        ALL_SCOPES,
        Some(json!({"handle": "analyst", "name": "Analyst", "role": "Research"})),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let agent_id = body_json(created).await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();
    let prompt_uri = format!("/v1/workspace/agents/{agent_id}/prompt");
    let reset_uri = format!("/v1/workspace/agents/{agent_id}/prompt/reset");

    for (method, uri, body) in [
        ("GET", "/v1/workspace/agents/no-such-bot/prompt", None),
        (
            "PUT",
            "/v1/workspace/agents/no-such-bot/prompt",
            Some(json!({"body": "x", "expectedRevision": 0})),
        ),
        (
            "POST",
            "/v1/workspace/agents/no-such-bot/prompt/reset",
            Some(json!({"expectedRevision": 0})),
        ),
        ("GET", prompt_uri.as_str(), None),
    ] {
        let sub = if uri == prompt_uri {
            "agent-other"
        } else {
            "agent-p"
        };
        let resp = send_authed(&h.app, method, uri, sub, ALL_SCOPES, body).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{method} {uri} {sub}");
    }

    let get_read = send_authed(&h.app, "GET", &prompt_uri, "agent-p", "tasks:read", None).await;
    assert_eq!(get_read.status(), StatusCode::OK);
    let initial = body_json(get_read).await;
    assert_eq!(initial["agentId"], agent_id);
    assert_eq!(initial["status"], "uninitialized");
    assert_eq!(initial["body"], "");
    assert!(initial["origin"].is_null());
    assert_eq!(initial["revision"], 0);
    assert_eq!(initial["updatedAtMs"], 0);
    assert_eq!(initial["maxBytes"], AGENT_PROMPT_MAX_BYTES);

    let put_denied = send_authed(
        &h.app,
        "PUT",
        &prompt_uri,
        "agent-p",
        "tasks:read",
        Some(json!({"body": "nope", "expectedRevision": 0})),
    )
    .await;
    assert_eq!(put_denied.status(), StatusCode::FORBIDDEN);

    let reset_denied = send_authed(
        &h.app,
        "POST",
        &reset_uri,
        "agent-p",
        "tasks:read",
        Some(json!({"expectedRevision": 0})),
    )
    .await;
    assert_eq!(reset_denied.status(), StatusCode::FORBIDDEN);

    let too_big = "z".repeat(AGENT_PROMPT_MAX_BYTES + 1);
    let bad = send_authed(
        &h.app,
        "PUT",
        &prompt_uri,
        "agent-p",
        "prompts:write",
        Some(json!({"body": too_big, "expectedRevision": 0})),
    )
    .await;
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    let empty_save = send_authed(
        &h.app,
        "PUT",
        &prompt_uri,
        "agent-p",
        "prompts:write",
        Some(json!({"body": "", "expectedRevision": 0})),
    )
    .await;
    assert_eq!(empty_save.status(), StatusCode::OK);
    let empty_json = body_json(empty_save).await;
    assert_eq!(empty_json["status"], "set");
    assert_eq!(empty_json["origin"], "user");
    assert_eq!(empty_json["body"], "");
    assert_eq!(empty_json["revision"], 1);
    assert_eq!(empty_json["maxBytes"], AGENT_PROMPT_MAX_BYTES);

    let exact = "b".repeat(AGENT_PROMPT_MAX_BYTES);
    let saved = send_authed(
        &h.app,
        "PUT",
        &prompt_uri,
        "agent-p",
        "prompts:write",
        Some(json!({"body": exact, "expectedRevision": 1})),
    )
    .await;
    assert_eq!(saved.status(), StatusCode::OK);
    let saved_json = body_json(saved).await;
    assert_eq!(saved_json["revision"], 2);
    assert_eq!(
        saved_json["body"].as_str().unwrap().len(),
        AGENT_PROMPT_MAX_BYTES
    );

    let conflict = send_authed(
        &h.app,
        "PUT",
        &prompt_uri,
        "agent-p",
        "prompts:write",
        Some(json!({"body": "stale", "expectedRevision": 1})),
    )
    .await;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    let conflict_json = body_json(conflict).await;
    assert!(conflict_json["error"].is_string());
    assert_eq!(conflict_json["current"], saved_json);

    let reset = send_authed(
        &h.app,
        "POST",
        &reset_uri,
        "agent-p",
        "prompts:write",
        Some(json!({"expectedRevision": 2})),
    )
    .await;
    assert_eq!(reset.status(), StatusCode::OK);
    let reset_json = body_json(reset).await;
    assert_eq!(reset_json["agentId"], agent_id);
    assert_eq!(reset_json["status"], "uninitialized");
    assert_eq!(reset_json["body"], "");
    assert!(reset_json["origin"].is_null());
    assert_eq!(reset_json["revision"], 3);

    let reset_conflict = send_authed(
        &h.app,
        "POST",
        &reset_uri,
        "agent-p",
        "prompts:write",
        Some(json!({"expectedRevision": 2})),
    )
    .await;
    assert_eq!(reset_conflict.status(), StatusCode::CONFLICT);
    let reset_conflict_json = body_json(reset_conflict).await;
    assert_eq!(reset_conflict_json["current"], reset_json);

    let del = send_authed(
        &h.app,
        "DELETE",
        &format!("/v1/workspace/agents/{agent_id}"),
        "agent-p",
        ALL_SCOPES,
        None,
    )
    .await;
    assert_eq!(del.status(), StatusCode::NO_CONTENT);

    let after_del = h.agent_prompts.get("agent-p", &agent_id).await.unwrap();
    assert_eq!(after_del.status, AgentPromptStatus::Uninitialized);
    assert_eq!(after_del.revision, 0);
    assert_eq!(after_del.updated_at_ms, 0);
}

#[tokio::test]
async fn bot_prompt_generate_envelope_conflicts_steering_and_rollback() {
    use tessera_core::types::{PROMPT_GUIDANCE_MAX_BYTES, prompt_generation_session_id};

    let h = setup(60, false);

    let created = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "agent-pg",
        ALL_SCOPES,
        Some(json!({
            "handle": "planner",
            "name": "Planner Bot",
            "role": "Execution planner"
        })),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let agent_id = body_json(created).await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Create a direct thread for the bot so we can assert zero ThreadMessageMeta rows are created.
    let thr_resp = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/threads",
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"kind": "direct", "participantAgentIds": [agent_id]})),
    )
    .await;
    assert_eq!(thr_resp.status(), StatusCode::CREATED);
    let thread_id = body_json(thr_resp).await["thread"]["threadId"]
        .as_str()
        .unwrap()
        .to_owned();

    let generate_uri = format!("/v1/workspace/agents/{agent_id}/prompt/generate");
    let prompt_uri = format!("/v1/workspace/agents/{agent_id}/prompt");

    // Scope & cross-user guards
    let denied = send_authed(
        &h.app,
        "POST",
        &generate_uri,
        "agent-pg",
        "tasks:read",
        Some(json!({"expectedRevision": 0})),
    )
    .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let missing_owner = send_authed(
        &h.app,
        "POST",
        &generate_uri,
        "agent-other",
        ALL_SCOPES,
        Some(json!({"expectedRevision": 0})),
    )
    .await;
    assert_eq!(missing_owner.status(), StatusCode::NOT_FOUND);

    // Guidance over PROMPT_GUIDANCE_MAX_BYTES UTF-8 bytes -> 400
    let too_long_guidance = "x".repeat(PROMPT_GUIDANCE_MAX_BYTES + 1);
    let bad_guidance = send_authed(
        &h.app,
        "POST",
        &generate_uri,
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"expectedRevision": 0, "guidance": too_long_guidance})),
    )
    .await;
    assert_eq!(bad_guidance.status(), StatusCode::BAD_REQUEST);

    // 1) Generate from uninitialized prompt without guidance (whitespace-only normalized to None).
    let gen1 = send_authed(
        &h.app,
        "POST",
        &generate_uri,
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"expectedRevision": 0, "guidance": "   "})),
    )
    .await;
    assert_eq!(gen1.status(), StatusCode::ACCEPTED);
    let gen1_json = body_json(gen1).await;
    let gen1_id = gen1_json["generationId"].as_str().unwrap().to_owned();
    assert!(gen1_id.starts_with("pgen-"));
    assert_eq!(gen1_json["duplicate"], false);
    assert!(gen1_json["outletId"].is_string());
    assert_eq!(
        gen1_json["prompt"]["pendingGeneration"]["generationId"],
        gen1_id
    );
    assert!(gen1_json["prompt"]["pendingGeneration"]["guidance"].is_null());

    // Verify envelope fields for gen1.
    let captured = h.inlet.captured();
    assert_eq!(captured.len(), 1);
    let env1 = &captured[0];
    assert_eq!(env1["interfaceId"], "system");
    assert_eq!(env1["sessionId"], prompt_generation_session_id(&agent_id));
    assert_eq!(env1["systemTask"], "generate_agent_prompt");
    assert_eq!(env1["agentId"], agent_id);
    assert_eq!(env1["reportPlan"], false);
    assert_eq!(env1["search"], json!({ "provider": [] }));
    assert_eq!(env1["fetch"], json!({ "off": true }));
    assert_ne!(env1.get("allowAgentPromptSetup"), Some(&json!(true)));
    let sys_msg = env1["systemMessage"].as_str().unwrap();
    assert!(sys_msg.contains("Planner Bot"));
    assert!(sys_msg.contains("@planner"));
    assert!(sys_msg.contains("Execution planner"));
    let prompt1 = env1["prompt"].as_str().unwrap();
    assert!(!prompt1.contains("<current_prompt>"));
    assert!(!prompt1.contains("<user_steering>"));
    assert!(prompt1.contains("set_agent_prompt"));

    // Zero ThreadMessageMeta rows created by background prompt generation.
    assert!(
        h.workspace
            .list_message_meta("agent-pg", &thread_id)
            .await
            .unwrap()
            .is_empty()
    );

    // 2) Duplicate concurrent generate -> 409 generation_in_progress.
    let dup = send_authed(
        &h.app,
        "POST",
        &generate_uri,
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"expectedRevision": 0})),
    )
    .await;
    assert_eq!(dup.status(), StatusCode::CONFLICT);
    let dup_json = body_json(dup).await;
    assert_eq!(dup_json["code"], "generation_in_progress");
    assert_eq!(
        dup_json["current"]["pendingGeneration"]["generationId"],
        gen1_id
    );

    // 3) Revision conflict -> 409 revision_conflict.
    let rev_conflict = send_authed(
        &h.app,
        "POST",
        &generate_uri,
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"expectedRevision": 99})),
    )
    .await;
    assert_eq!(rev_conflict.status(), StatusCode::CONFLICT);
    let rev_conflict_json = body_json(rev_conflict).await;
    assert_eq!(rev_conflict_json["code"], "revision_conflict");
    assert_eq!(rev_conflict_json["current"]["revision"], 0);

    // 4) Mid-flight steering ownership: owner is authorized (hits 503 only because steering Redis
    // is unconfigured in this hermetic test), another principal gets 403.
    let steer_other = send_authed(
        &h.app,
        "POST",
        &format!("/v1/workspace/generations/{gen1_id}/steer"),
        "agent-other",
        ALL_SCOPES,
        Some(json!({"text": "hijack"})),
    )
    .await;
    assert_eq!(steer_other.status(), StatusCode::FORBIDDEN);
    let steer_owner = send_authed(
        &h.app,
        "POST",
        &format!("/v1/workspace/generations/{gen1_id}/steer"),
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"text": "be extra concise"})),
    )
    .await;
    assert_eq!(steer_owner.status(), StatusCode::SERVICE_UNAVAILABLE);

    // 5) Save a current prompt via PUT (clears pendingGeneration, bumps revision to 1).
    let put_resp = send_authed(
        &h.app,
        "PUT",
        &prompt_uri,
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"body": "Existing durable persona.", "expectedRevision": 0})),
    )
    .await;
    assert_eq!(put_resp.status(), StatusCode::OK);

    // 6) Generate with existing prompt + guidance -> includes <current_prompt> & <user_steering>.
    let gen2 = send_authed(
        &h.app,
        "POST",
        &generate_uri,
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"expectedRevision": 1, "guidance": "  Favor terse bullet lists.  "})),
    )
    .await;
    assert_eq!(gen2.status(), StatusCode::ACCEPTED);
    let gen2_json = body_json(gen2).await;
    assert_eq!(
        gen2_json["prompt"]["pendingGeneration"]["guidance"],
        "Favor terse bullet lists."
    );
    let captured = h.inlet.captured();
    assert_eq!(captured.len(), 2);
    let prompt2 = captured[1]["prompt"].as_str().unwrap();
    assert!(prompt2.contains("<current_prompt>\nExisting durable persona.\n</current_prompt>"));
    assert!(prompt2.contains("<user_steering>\nFavor terse bullet lists.\n</user_steering>"));

    // Reset prompt so revision moves to 2 and pendingGeneration clears.
    let reset = send_authed(
        &h.app,
        "POST",
        &format!("/v1/workspace/agents/{agent_id}/prompt/reset"),
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"expectedRevision": 1})),
    )
    .await;
    assert_eq!(reset.status(), StatusCode::OK);

    // 7) Inlet rejection rolls back pendingGeneration, records lastGenerationError, returns 503.
    h.inlet.set_reject(true);
    let rejected = send_authed(
        &h.app,
        "POST",
        &generate_uri,
        "agent-pg",
        ALL_SCOPES,
        Some(json!({"expectedRevision": 2, "guidance": "try again"})),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);

    let after_fail = h.agent_prompts.get("agent-pg", &agent_id).await.unwrap();
    assert!(after_fail.pending_generation.is_none());
    assert!(after_fail.last_generation_error.is_some());
    assert_eq!(after_fail.revision, 2);

    let get_after_fail =
        body_json(send_authed(&h.app, "GET", &prompt_uri, "agent-pg", "tasks:read", None).await)
            .await;
    assert!(get_after_fail.get("pendingGeneration").is_none());
    assert!(get_after_fail["lastGenerationError"].is_string());

    // Confirm zero ThreadMessageMeta rows throughout.
    assert!(
        h.workspace
            .list_message_meta("agent-pg", &thread_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn settlement_watcher_does_not_reread_stream_on_ephemeral_deltas() {
    let logger = crate::mcp_server::install_read_counter();

    let h = setup(60, false);
    let agent_resp = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/agents",
        "ws-read-user",
        ALL_SCOPES,
        Some(json!({ "handle": "reader", "name": "Reader", "role": "helper" })),
    )
    .await;
    assert_eq!(agent_resp.status(), StatusCode::CREATED);
    let agent_id = body_json(agent_resp).await["agent"]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();

    let thread_resp = send_authed(
        &h.app,
        "POST",
        "/v1/workspace/threads",
        "ws-read-user",
        ALL_SCOPES,
        Some(json!({ "title": "read check", "kind": "direct", "participantAgentIds": [agent_id] })),
    )
    .await;
    assert_eq!(thread_resp.status(), StatusCode::CREATED);
    let thread_id = body_json(thread_resp).await["thread"]["threadId"]
        .as_str()
        .unwrap()
        .to_owned();

    let msg_resp = send_authed(
        &h.app,
        "POST",
        &format!("/v1/workspace/threads/{thread_id}/messages"),
        "ws-read-user",
        ALL_SCOPES,
        Some(json!({ "prompt": "hello", "generationId": "gen-read-1" })),
    )
    .await;
    assert_eq!(msg_resp.status(), StatusCode::ACCEPTED);
    let outlet_id = body_json(msg_resp).await["outletId"]
        .as_str()
        .unwrap()
        .to_owned();

    tokio::time::sleep(Duration::from_millis(30)).await;
    let reads_before = crate::mcp_server::outlet_read_count(logger, &outlet_id);
    assert!(reads_before >= 1, "expected initial stream read");

    for i in 0..50 {
        h.streams
            .publish_delta(
                &outlet_id,
                "ws-read-user",
                "gen-read-1",
                "delta",
                &format!("t{i} "),
            )
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(40)).await;
    let reads_after_deltas = crate::mcp_server::outlet_read_count(logger, &outlet_id);
    assert_eq!(
        reads_after_deltas, reads_before,
        "watch_generation_settlement must not call Streams::read on ephemeral deltas"
    );

    h.streams
        .publish(
            &outlet_id,
            "ws-read-user",
            "gen-read-1",
            "reply",
            &json!({"generationId": "gen-read-1", "outcome": "delivered", "replyText": "done"}),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let meta = h
        .workspace
        .get_message_meta("ws-read-user", &thread_id, "gen-read-1")
        .await
        .unwrap()
        .expect("message meta settled");
    assert_eq!(meta.reply_text.as_deref(), Some("done"));
    h.shutdown.cancel();
}
