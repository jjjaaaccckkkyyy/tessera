#![cfg(feature = "it-surreal")]

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use serde_json::{Value, json};
use tessera_auth::{Auth, JwtVerifier, test_auth_config, test_token_with_claims};
use tessera_core::mcp_protocol::build_request_meta;
use tessera_internal_mcp::memory::{
    EntityInput, EntitySlug, ForgetRequest, MemoryBackend, MemoryPlacement, MemoryScope,
    MemoryTier, RecallRequest, RecallScope, RecallTier, StoreRequest, SurrealConfig,
    SurrealMemoryBackend,
};
use tessera_internal_mcp::{DEFAULT_REQUIRED_SCOPE, InternalCaller, InternalMcpDeps, build_router};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use uuid::Uuid;

async fn connect_isolated() -> (SurrealMemoryBackend, String) {
    let url = std::env::var("TEST_SURREALDB_URL")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .expect(
            "TEST_SURREALDB_URL must be set to run it-surreal tests (e.g. cargo xtask test-it)",
        );
    let username = std::env::var("TEST_SURREALDB_USER")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "root".to_owned());
    let password = std::env::var("TEST_SURREALDB_PASS")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "root".to_owned());
    let namespace = format!("tessera_it_{}", Uuid::new_v4().simple());
    let cfg = SurrealConfig {
        url,
        namespace: namespace.clone(),
        database: "memory".to_owned(),
        username,
        password,
    };
    let backend = SurrealMemoryBackend::connect(&cfg)
        .await
        .expect("failed to connect to TEST_SURREALDB_URL");
    if let Err(err) = backend.init_schema().await {
        let _ = backend.remove_namespace(&namespace).await;
        panic!("failed to initialize schema in namespace {namespace}: {err}");
    }
    (backend, namespace)
}

async fn with_isolated_backend<F, Fut>(f: F)
where
    F: FnOnce(SurrealMemoryBackend) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let (backend, ns) = connect_isolated().await;
    let result = tokio::spawn(f(backend.clone())).await;
    let cleanup = backend.remove_namespace(&ns).await;
    if let Err(join_err) = result {
        if join_err.is_panic() {
            std::panic::resume_unwind(join_err.into_panic());
        }
        panic!("isolated test task failed: {join_err}");
    }
    cleanup.unwrap_or_else(|err| panic!("failed to remove isolated namespace {ns}: {err}"));
}

fn caller(user_id: &str, agent_id: &str) -> InternalCaller {
    InternalCaller {
        user_id: user_id.to_owned(),
        agent_id: agent_id.to_owned(),
        client_id: "tessera-worker".to_owned(),
        act_sub: Some("tessera-worker".to_owned()),
        scopes: vec![DEFAULT_REQUIRED_SCOPE.to_owned()],
    }
}

fn entity(name: &str, kind: &str, summary: &str) -> EntityInput {
    EntityInput {
        name: name.to_owned(),
        kind: kind.to_owned(),
        summary: summary.to_owned(),
    }
}

fn store_req(
    subject: EntityInput,
    predicate: &str,
    object: Option<EntityInput>,
    statement: &str,
    placement: MemoryPlacement,
    supersedes_predicate: bool,
) -> StoreRequest {
    StoreRequest {
        subject,
        predicate: predicate.to_owned(),
        object,
        statement: statement.to_owned(),
        placement,
        supersedes_predicate,
        supersedes_fact_ids: Vec::new(),
        valid_from: None,
    }
}

fn mcp_request(
    token: &str,
    id: u64,
    method: &str,
    tool_name: Option<&str>,
    mut params: Value,
) -> Request<Body> {
    if let Some(obj) = params.as_object_mut() {
        obj.insert(
            "_meta".to_owned(),
            build_request_meta("2026-07-28", "it-surreal", &id.to_string()),
        );
    }
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", method);
    if let Some(name) = tool_name {
        builder = builder.header("mcp-name", name);
    }
    builder
        .body(Body::from(
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            })
            .to_string(),
        ))
        .unwrap()
}

async fn send_mcp(app: axum::Router, req: Request<Body>) -> (StatusCode, HeaderMap, Value) {
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 256 * 1024)
        .await
        .unwrap();
    let payload: Value = serde_json::from_slice(&bytes).unwrap();
    (status, headers, payload)
}

#[tokio::test]
async fn store_supersede_and_bitemporal_recall() {
    with_isolated_backend(|backend| async move {
        let alice = caller("user-alice", "agent-1");

        backend
            .store(
                &alice,
                store_req(
                    entity("Jack", "person", "Builder"),
                    "works_on",
                    Some(entity("Tessera", "project", "Agent platform")),
                    "Jack works on Tessera",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        backend
            .store(
                &alice,
                store_req(
                    entity("Tessera", "project", ""),
                    "uses_database",
                    Some(entity("FalkorDB", "database", "Graph database")),
                    "Tessera uses database FalkorDB",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        backend
            .store(
                &alice,
                store_req(
                    entity("Jack", "person", ""),
                    "prefers",
                    Some(entity("Rust", "language", "Systems programming language")),
                    "Jack prefers Rust",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(25)).await;
        let t_before_switch = chrono::Utc::now();
        tokio::time::sleep(Duration::from_millis(25)).await;

        let switch_res = backend
            .store(
                &alice,
                store_req(
                    entity("Tessera", "project", ""),
                    "uses_database",
                    Some(entity("SurrealDB", "database", "Multi-model database")),
                    "Tessera uses database SurrealDB",
                    MemoryPlacement::UserLongTerm,
                    true,
                ),
            )
            .await
            .unwrap();
        assert_eq!(switch_res.superseded_count, 1);

        let current = backend
            .recall(
                &alice,
                RecallRequest {
                    query: Some("Tessera database".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(current.entities.iter().any(|e| e.name == "SurrealDB"));
        assert!(!current.entities.iter().any(|e| e.name == "FalkorDB"));
        assert!(
            current
                .facts
                .iter()
                .any(|f| f.statement.contains("SurrealDB"))
        );
        assert!(
            !current
                .facts
                .iter()
                .any(|f| f.statement.contains("FalkorDB"))
        );

        let historical = backend
            .recall(
                &alice,
                RecallRequest {
                    query: Some("Tessera database".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: Some(t_before_switch),
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(historical.entities.iter().any(|e| e.name == "FalkorDB"));
        assert!(!historical.entities.iter().any(|e| e.name == "SurrealDB"));
        assert!(
            historical
                .facts
                .iter()
                .any(|f| f.statement.contains("FalkorDB"))
        );
        assert!(
            !historical
                .facts
                .iter()
                .any(|f| f.statement.contains("SurrealDB"))
        );
    })
    .await;
}

#[tokio::test]
async fn multihop_graph_recall_reaches_two_hops() {
    with_isolated_backend(|backend| async move {
        let alice = caller("user-alice", "agent-1");

        backend
            .store(
                &alice,
                store_req(
                    entity("Jack", "person", "Builder"),
                    "works_on",
                    Some(entity("Tessera", "project", "Agent platform")),
                    "Jack works on Tessera",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        backend
            .store(
                &alice,
                store_req(
                    entity("Tessera", "project", ""),
                    "uses_database",
                    Some(entity("SurrealDB", "database", "Multi-model database")),
                    "Tessera uses database SurrealDB",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();

        let by_entity = backend
            .recall(
                &alice,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("jack").unwrap()),
                    hops: 2,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(by_entity.entities.iter().any(|e| e.name == "SurrealDB"));

        let by_query = backend
            .recall(
                &alice,
                RecallRequest {
                    query: Some("Jack".to_owned()),
                    entity: None,
                    hops: 2,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(by_query.entities.iter().any(|e| e.name == "SurrealDB"));
    })
    .await;
}

#[tokio::test]
async fn cross_user_and_cross_agent_isolation() {
    with_isolated_backend(|backend| async move {
        let alice_agent1 = caller("user-alice", "agent-1");
        let alice_agent2 = caller("user-alice", "agent-2");
        let bob_agent9 = caller("user-bob", "agent-9");

        backend
            .store(
                &alice_agent1,
                store_req(
                    entity("Jack", "person", "Builder"),
                    "works_on",
                    Some(entity("Tessera", "project", "Agent platform")),
                    "Jack works on Tessera",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        backend
            .store(
                &alice_agent1,
                store_req(
                    entity("Tessera", "project", ""),
                    "uses_database",
                    Some(entity("SurrealDB", "database", "Multi-model database")),
                    "Tessera uses database SurrealDB",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        backend
            .store(
                &alice_agent1,
                store_req(
                    entity("Jack", "person", ""),
                    "secret_note",
                    Some(entity("PersonalDiary", "note", "Private diary entry")),
                    "Jack keeps a secret note in PersonalDiary",
                    MemoryPlacement::AgentLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();

        let shared_view = backend
            .recall(
                &alice_agent2,
                RecallRequest {
                    query: Some("Tessera".to_owned()),
                    entity: None,
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(shared_view.entities.iter().any(|e| e.name == "SurrealDB"));

        let secret_search = backend
            .recall(
                &alice_agent2,
                RecallRequest {
                    query: Some("PersonalDiary secret".to_owned()),
                    entity: None,
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(secret_search.entities.is_empty());
        assert!(secret_search.facts.is_empty());

        let two_hop_view = backend
            .recall(
                &alice_agent2,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("jack").unwrap()),
                    hops: 2,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(
            !two_hop_view
                .entities
                .iter()
                .any(|e| { e.name == "PersonalDiary" || e.slug == "personaldiary" })
        );
        assert!(!two_hop_view.facts.iter().any(|f| {
            f.predicate == "secret_note"
                || f.predicate == "secret-note"
                || f.statement.contains("PersonalDiary")
        }));

        // Another agent writing the same entity slug as user-scoped must not promote or expose
        // agent-1's agent-scoped entity summary.
        backend
            .store(
                &alice_agent2,
                store_req(
                    entity("PersonalDiary", "note", ""),
                    "public_tag",
                    Some(entity("PublicBoard", "board", "Shared board")),
                    "Public tag on PersonalDiary",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        let agent2_after = backend
            .recall(
                &alice_agent2,
                RecallRequest {
                    query: Some("PersonalDiary".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(
            agent2_after
                .entities
                .iter()
                .all(|e| !e.summary.contains("Private diary entry")),
            "agent-2 leaked agent-1's agent-scoped entity summary: {:?}",
            agent2_after.entities
        );
        let agent1_still_agent = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("personaldiary").unwrap()),
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::Agent,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(
            agent1_still_agent
                .entities
                .iter()
                .any(|e| e.summary == "Private diary entry"),
            "agent-1 lost its agent-scoped entity summary: {:?}",
            agent1_still_agent.entities
        );

        let spoofed_req = RecallRequest::parse(&json!({
            "query": "Tessera",
            "hops": 2,
            "user_id": "user-alice",
            "agent_id": "agent-1",
        }))
        .unwrap();
        let bob_view = backend.recall(&bob_agent9, spoofed_req).await.unwrap();
        assert!(bob_view.entities.is_empty());
        assert!(bob_view.facts.is_empty());
    })
    .await;
}

#[tokio::test]
async fn soft_and_hard_forget_respect_ownership_and_history() {
    with_isolated_backend(|backend| async move {
        let alice_agent1 = caller("user-alice", "agent-1");
        let alice_agent2 = caller("user-alice", "agent-2");

        let private_stored = backend
            .store(
                &alice_agent1,
                store_req(
                    entity("Jack", "person", "Builder"),
                    "secret_note",
                    Some(entity("PersonalDiary", "note", "Private diary entry")),
                    "Jack keeps a secret note in PersonalDiary",
                    MemoryPlacement::AgentLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        let shared_stored = backend
            .store(
                &alice_agent1,
                store_req(
                    entity("Jack", "person", ""),
                    "prefers",
                    Some(entity("Rust", "language", "Systems programming language")),
                    "Jack prefers Rust",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();

        let unauthorized_forget = backend
            .forget(
                &alice_agent2,
                ForgetRequest {
                    fact_id: Some(private_stored.fact_id.clone()),
                    subject: None,
                    predicate: None,
                    object: None,
                    scope: None,
                    tier: None,
                    hard: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(unauthorized_forget.affected, 0);

        tokio::time::sleep(Duration::from_millis(25)).await;
        let t_before_forget = chrono::Utc::now();
        tokio::time::sleep(Duration::from_millis(25)).await;

        let soft_forget = backend
            .forget(
                &alice_agent1,
                ForgetRequest {
                    fact_id: None,
                    subject: Some(EntitySlug::slugify("Jack").unwrap()),
                    predicate: Some("prefers".to_owned()),
                    object: Some(EntitySlug::slugify("Rust").unwrap()),
                    scope: None,
                    tier: None,
                    hard: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(soft_forget.affected, 1);

        let after_soft = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: Some("prefers Rust".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(after_soft.facts.is_empty());

        let before_soft = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: Some("prefers Rust".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: Some(t_before_forget),
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert_eq!(before_soft.facts.len(), 1);

        let hard_forget = backend
            .forget(
                &alice_agent1,
                ForgetRequest {
                    fact_id: Some(shared_stored.fact_id),
                    subject: None,
                    predicate: None,
                    object: None,
                    scope: None,
                    tier: None,
                    hard: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(hard_forget.affected, 1);

        let historical_after_hard = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: Some("prefers Rust".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: Some(t_before_forget),
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(historical_after_hard.facts.is_empty());
    })
    .await;
}

#[tokio::test]
async fn end_to_end_mcp_http_tools_call_with_oauth() {
    with_isolated_backend(|backend| async move {
        let auth = Auth::memory(test_auth_config()).unwrap();
        let resource_base = "http://127.0.0.1:18093";
        let resource_url = format!("{resource_base}/mcp");
        let verifier = JwtVerifier::from_jwks_value(
            "https://tessera.test",
            vec![resource_base.to_owned(), resource_url.clone()],
            &auth.jwks_json(),
        )
        .unwrap();
        let memory: Arc<dyn MemoryBackend> = Arc::new(backend);
        let app = build_router(InternalMcpDeps {
            public_url: resource_base.to_owned(),
            oauth_issuer_url: "https://tessera.test".to_owned(),
            required_scope: DEFAULT_REQUIRED_SCOPE.to_owned(),
            allowed_origins: Vec::new(),
            verifier,
            memory: Some(memory),
            shutdown: CancellationToken::new(),
        });

        let token = test_token_with_claims(
            "user-alice",
            "tessera-worker",
            &resource_url,
            DEFAULT_REQUIRED_SCOPE,
            Some("tessera-worker"),
            Some("agent-1"),
            120,
        );

        let (status, _, list_payload) = send_mcp(
            app.clone(),
            mcp_request(&token, 1, "tools/list", None, json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let tool_names: Vec<&str> = list_payload["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert_eq!(tool_names.len(), 4);
        for expected in ["whoami", "memory_store", "memory_recall", "memory_forget"] {
            assert!(
                tool_names.contains(&expected),
                "missing tool {expected} in {tool_names:?}"
            );
        }

        let (status, _, store_payload) = send_mcp(
            app.clone(),
            mcp_request(
                &token,
                2,
                "tools/call",
                Some("memory_store"),
                json!({
                    "name": "memory_store",
                    "arguments": {
                        "subject": { "name": "Jack", "kind": "person", "summary": "Builder" },
                        "predicate": "uses_database",
                        "object": { "name": "SurrealDB", "kind": "database", "summary": "Graph store" },
                        "statement": "Jack uses SurrealDB for graph memory",
                        "scope": "user",
                        "tier": "long_term",
                        "supersedes_predicate": false
                    }
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(store_payload["result"]["isError"], false);
        let fact_id = store_payload["result"]["structuredContent"]["fact_id"]
            .as_str()
            .expect("fact_id string")
            .to_owned();
        assert!(!fact_id.is_empty());

        let (status, _, recall_payload) = send_mcp(
            app.clone(),
            mcp_request(
                &token,
                3,
                "tools/call",
                Some("memory_recall"),
                json!({
                    "name": "memory_recall",
                    "arguments": {
                        "query": "SurrealDB graph memory",
                        "hops": 1
                    }
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(recall_payload["result"]["isError"], false);
        let facts = recall_payload["result"]["structuredContent"]["facts"]
            .as_array()
            .expect("facts array");
        assert!(facts.iter().any(|f| f["fact_id"] == fact_id));

        let (status, _, forget_payload) = send_mcp(
            app.clone(),
            mcp_request(
                &token,
                4,
                "tools/call",
                Some("memory_forget"),
                json!({
                    "name": "memory_forget",
                    "arguments": {
                        "fact_id": fact_id,
                        "hard": true
                    }
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(forget_payload["result"]["isError"], false);
        assert_eq!(forget_payload["result"]["structuredContent"]["affected"], 1);

        let token_no_agent = test_token_with_claims(
            "user-alice",
            "tessera-worker",
            &resource_url,
            DEFAULT_REQUIRED_SCOPE,
            Some("tessera-worker"),
            None,
            120,
        );
        let (status, headers, _) = send_mcp(
            app,
            mcp_request(&token_no_agent, 5, "tools/list", None, json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(headers.contains_key(header::WWW_AUTHENTICATE));
    })
    .await;
}

#[tokio::test]
async fn agent_notepad_short_term_ttl_and_self_notes() {
    with_isolated_backend(|backend| async move {
        let alice_agent1 = caller("user-alice", "agent-1");
        let alice_agent2 = caller("user-alice", "agent-2");

        let backdated = chrono::Utc::now() - chrono::Duration::seconds(120);
        let expired_stored = backend
            .store(
                &alice_agent1,
                StoreRequest {
                    subject: entity("TempNote", "note", "Ephemeral thought"),
                    predicate: "note".to_owned(),
                    object: None,
                    statement: "Remember this briefly".to_owned(),
                    placement: MemoryPlacement::AgentShortTerm { ttl_seconds: 60 },
                    supersedes_predicate: false,
                    supersedes_fact_ids: Vec::new(),
                    valid_from: Some(backdated),
                },
            )
            .await
            .unwrap();
        assert_eq!(expired_stored.subject_slug, expired_stored.object_slug);
        assert_eq!(expired_stored.scope, MemoryScope::Agent);
        assert_eq!(expired_stored.tier, MemoryTier::ShortTerm);
        assert!(expired_stored.expires_at.is_some());

        let current_by_query = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: Some("TempNote briefly".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(current_by_query.facts.is_empty());
        assert!(current_by_query.entities.is_empty());

        let current_by_entity = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("TempNote").unwrap()),
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(current_by_entity.facts.is_empty());
        assert!(current_by_entity.entities.is_empty());

        let historical = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("TempNote").unwrap()),
                    hops: 1,
                    as_of: Some(backdated + chrono::Duration::seconds(30)),
                    scope: RecallScope::Agent,
                    tier: RecallTier::ShortTerm,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(
            historical
                .entities
                .iter()
                .any(|e| e.slug == "tempnote" && e.scope == MemoryScope::Agent)
        );
        assert!(
            historical.facts.iter().any(|f| {
                f.fact_id == expired_stored.fact_id && f.subject_slug == f.object_slug
            })
        );

        let active_short = backend
            .store(
                &alice_agent1,
                store_req(
                    entity("Scratchpad", "note", "Working notes"),
                    "note",
                    None,
                    "Temporary scratchpad item",
                    MemoryPlacement::AgentShortTerm { ttl_seconds: 3600 },
                    false,
                ),
            )
            .await
            .unwrap();
        assert_eq!(active_short.subject_slug, active_short.object_slug);
        assert!(active_short.expires_at.is_some());

        let recall_short = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("Scratchpad").unwrap()),
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::Agent,
                    tier: RecallTier::ShortTerm,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        let short_fact = recall_short
            .facts
            .iter()
            .find(|f| f.fact_id == active_short.fact_id)
            .expect("expected active short-term note");
        assert!(short_fact.expires_at.is_some());
        assert_eq!(short_fact.tier, MemoryTier::ShortTerm);
        assert!(
            recall_short
                .entities
                .iter()
                .any(|e| e.slug == "scratchpad" && e.expires_at.is_some())
        );

        let recall_long = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("Scratchpad").unwrap()),
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::Agent,
                    tier: RecallTier::LongTerm,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(
            recall_long
                .facts
                .iter()
                .all(|f| f.fact_id != active_short.fact_id)
        );

        let other_agent = backend
            .recall(
                &alice_agent2,
                RecallRequest {
                    query: Some("Scratchpad".to_owned()),
                    entity: Some(EntitySlug::slugify("Scratchpad").unwrap()),
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(other_agent.entities.is_empty());
        assert!(other_agent.facts.is_empty());

        let promoted_fact = backend
            .store(
                &alice_agent1,
                store_req(
                    entity("Scratchpad", "note", ""),
                    "summary",
                    None,
                    "Promoted long-term scratchpad note",
                    MemoryPlacement::AgentLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        let after_promote = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("Scratchpad").unwrap()),
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::Agent,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        let promoted_entity = after_promote
            .entities
            .iter()
            .find(|e| e.slug == "scratchpad")
            .expect("expected Scratchpad entity");
        assert_eq!(promoted_entity.expires_at, None);

        let cleared = backend
            .forget(
                &alice_agent1,
                ForgetRequest {
                    fact_id: None,
                    subject: None,
                    predicate: None,
                    object: None,
                    scope: Some(RecallScope::Agent),
                    tier: Some(RecallTier::ShortTerm),
                    hard: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(cleared.affected, 2);

        let short_after_clear = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("Scratchpad").unwrap()),
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::Agent,
                    tier: RecallTier::ShortTerm,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(short_after_clear.facts.is_empty());

        let long_after_clear = backend
            .recall(
                &alice_agent1,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("Scratchpad").unwrap()),
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::Agent,
                    tier: RecallTier::LongTerm,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(
            long_after_clear
                .facts
                .iter()
                .any(|f| f.fact_id == promoted_fact.fact_id)
        );
    })
    .await;
}

#[tokio::test]
async fn user_scope_rejects_short_term_and_supersede_respects_scope_and_tier() {
    with_isolated_backend(|backend| async move {
        let auth = Auth::memory(test_auth_config()).unwrap();
        let resource_base = "http://127.0.0.1:18094";
        let resource_url = format!("{resource_base}/mcp");
        let verifier = JwtVerifier::from_jwks_value(
            "https://tessera.test",
            vec![resource_base.to_owned(), resource_url.clone()],
            &auth.jwks_json(),
        )
        .unwrap();
        let memory: Arc<dyn MemoryBackend> = Arc::new(backend.clone());
        let app = build_router(InternalMcpDeps {
            public_url: resource_base.to_owned(),
            oauth_issuer_url: "https://tessera.test".to_owned(),
            required_scope: DEFAULT_REQUIRED_SCOPE.to_owned(),
            allowed_origins: Vec::new(),
            verifier,
            memory: Some(memory),
            shutdown: CancellationToken::new(),
        });

        let token = test_token_with_claims(
            "user-alice",
            "tessera-worker",
            &resource_url,
            DEFAULT_REQUIRED_SCOPE,
            Some("tessera-worker"),
            Some("agent-1"),
            120,
        );

        let (status, _, err_payload) = send_mcp(
            app,
            mcp_request(
                &token,
                1,
                "tools/call",
                Some("memory_store"),
                json!({
                    "name": "memory_store",
                    "arguments": {
                        "subject": { "name": "Tessera", "kind": "project" },
                        "statement": "Invalid user short-term fact",
                        "scope": "user",
                        "tier": "short_term"
                    }
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(err_payload["error"]["code"], -32602);

        let alice = caller("user-alice", "agent-1");

        backend
            .store(
                &alice,
                store_req(
                    entity("Tessera", "project", "Agent platform"),
                    "status",
                    None,
                    "User active",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        backend
            .store(
                &alice,
                store_req(
                    entity("Tessera", "project", ""),
                    "status",
                    None,
                    "Agent long",
                    MemoryPlacement::AgentLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        backend
            .store(
                &alice,
                store_req(
                    entity("Tessera", "project", ""),
                    "status",
                    None,
                    "Agent temp v1",
                    MemoryPlacement::AgentShortTerm { ttl_seconds: 3600 },
                    false,
                ),
            )
            .await
            .unwrap();

        let superseded = backend
            .store(
                &alice,
                store_req(
                    entity("Tessera", "project", ""),
                    "status",
                    None,
                    "Agent temp v2",
                    MemoryPlacement::AgentShortTerm { ttl_seconds: 3600 },
                    true,
                ),
            )
            .await
            .unwrap();
        assert_eq!(superseded.superseded_count, 1);

        let current = backend
            .recall(
                &alice,
                RecallRequest {
                    query: None,
                    entity: Some(EntitySlug::slugify("Tessera").unwrap()),
                    hops: 1,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        let statements: Vec<&str> = current.facts.iter().map(|f| f.statement.as_str()).collect();
        assert!(
            statements.contains(&"User active"),
            "missing User active in {statements:?}"
        );
        assert!(
            statements.contains(&"Agent long"),
            "missing Agent long in {statements:?}"
        );
        assert!(
            statements.contains(&"Agent temp v2"),
            "missing Agent temp v2 in {statements:?}"
        );
        assert!(
            !statements.contains(&"Agent temp v1"),
            "superseded Agent temp v1 still active in {statements:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn store_supersedes_explicit_fact_ids_atomically_and_enforces_isolation() {
    with_isolated_backend(|backend| async move {
        let alice_a1 = caller("user-alice", "agent-1");
        let alice_a2 = caller("user-alice", "agent-2");
        let bob = caller("user-bob", "agent-1");

        // 1. Subject rename scenario from trace 6b0165bee3a6f3d8d4c51f2868d470a7.
        let t0 = chrono::Utc::now() - chrono::Duration::seconds(60);
        let t_mid = t0 + chrono::Duration::seconds(30);
        let jacky = backend
            .store(
                &alice_a1,
                StoreRequest {
                    subject: entity("Jacky", "person", "The user I work with."),
                    predicate: "has-name".to_owned(),
                    object: Some(entity("Jacky", "person", "")),
                    statement: "The user's name is Jacky.".to_owned(),
                    placement: MemoryPlacement::UserLongTerm,
                    supersedes_predicate: false,
                    supersedes_fact_ids: Vec::new(),
                    valid_from: Some(t0),
                },
            )
            .await
            .unwrap();

        let renamed = backend
            .store(
                &alice_a1,
                StoreRequest {
                    subject: entity("SpringChicken", "person", "The user I work with."),
                    predicate: "has-name".to_owned(),
                    object: Some(entity("SpringChicken", "person", "")),
                    statement: "The user's name is SpringChicken.".to_owned(),
                    placement: MemoryPlacement::UserLongTerm,
                    supersedes_predicate: false,
                    supersedes_fact_ids: vec![jacky.fact_id.clone()],
                    valid_from: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(renamed.superseded_count, 1);

        let now_recall = backend
            .recall(
                &alice_a1,
                RecallRequest {
                    query: Some("user's name".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        let now_stmts: Vec<&str> = now_recall
            .facts
            .iter()
            .map(|f| f.statement.as_str())
            .collect();
        assert_eq!(now_stmts, vec!["The user's name is SpringChicken."]);

        let past_recall = backend
            .recall(
                &alice_a1,
                RecallRequest {
                    query: Some("user's name".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: Some(t_mid),
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        let past_stmts: Vec<&str> = past_recall
            .facts
            .iter()
            .map(|f| f.statement.as_str())
            .collect();
        assert_eq!(past_stmts, vec!["The user's name is Jacky."]);

        // 2. Multiple IDs + overlap with supersedes_predicate counts each distinct fact once.
        let extra = backend
            .store(
                &alice_a1,
                store_req(
                    entity("OldAlias", "person", ""),
                    "alias",
                    None,
                    "Legacy alias note",
                    MemoryPlacement::UserLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        let overlap = backend
            .store(
                &alice_a1,
                StoreRequest {
                    subject: entity("SpringChicken", "person", ""),
                    predicate: "has-name".to_owned(),
                    object: Some(entity("SpringChicken", "person", "")),
                    statement: "The user's name is SpringChicken v2.".to_owned(),
                    placement: MemoryPlacement::UserLongTerm,
                    supersedes_predicate: true,
                    supersedes_fact_ids: vec![renamed.fact_id.clone(), extra.fact_id.clone()],
                    valid_from: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(overlap.superseded_count, 2);

        // 3. Idempotency: re-passing already invalidated IDs supersedes 0 facts.
        let replay = backend
            .store(
                &alice_a1,
                StoreRequest {
                    subject: entity("SpringChicken", "person", ""),
                    predicate: "note".to_owned(),
                    object: None,
                    statement: "Replay note".to_owned(),
                    placement: MemoryPlacement::UserLongTerm,
                    supersedes_predicate: false,
                    supersedes_fact_ids: vec![jacky.fact_id.clone(), extra.fact_id.clone()],
                    valid_from: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(replay.superseded_count, 0);

        // 4. Cross-user isolation: Bob cannot supersede Alice's active fact.
        let bob_attempt = backend
            .store(
                &bob,
                StoreRequest {
                    subject: entity("Bob", "person", ""),
                    predicate: "note".to_owned(),
                    object: None,
                    statement: "Bob note".to_owned(),
                    placement: MemoryPlacement::UserLongTerm,
                    supersedes_predicate: false,
                    supersedes_fact_ids: vec![overlap.fact_id.clone()],
                    valid_from: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(bob_attempt.superseded_count, 0);

        // 5. Cross-agent isolation: agent-2 cannot supersede agent-1's private fact,
        //    but can supersede Alice's shared user-scoped fact.
        let a1_private = backend
            .store(
                &alice_a1,
                store_req(
                    entity("Private", "note", ""),
                    "note",
                    None,
                    "Agent 1 secret",
                    MemoryPlacement::AgentLongTerm,
                    false,
                ),
            )
            .await
            .unwrap();
        let a2_on_private = backend
            .store(
                &alice_a2,
                StoreRequest {
                    subject: entity("Agent2", "note", ""),
                    predicate: "note".to_owned(),
                    object: None,
                    statement: "Agent 2 attempt".to_owned(),
                    placement: MemoryPlacement::AgentLongTerm,
                    supersedes_predicate: false,
                    supersedes_fact_ids: vec![a1_private.fact_id.clone()],
                    valid_from: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(a2_on_private.superseded_count, 0);

        let a1_check = backend
            .recall(
                &alice_a1,
                RecallRequest {
                    query: Some("Agent 1 secret".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::Agent,
                    tier: RecallTier::LongTerm,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert_eq!(a1_check.facts.len(), 1);
        assert_eq!(a1_check.facts[0].fact_id, a1_private.fact_id);

        let a2_on_shared = backend
            .store(
                &alice_a2,
                StoreRequest {
                    subject: entity("SpringChicken", "person", ""),
                    predicate: "display-name".to_owned(),
                    object: None,
                    statement: "Updated by agent 2".to_owned(),
                    placement: MemoryPlacement::UserLongTerm,
                    supersedes_predicate: false,
                    supersedes_fact_ids: vec![overlap.fact_id.clone()],
                    valid_from: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(a2_on_shared.superseded_count, 1);

        // 6. Malformed fact_id fails before storing the new fact.
        let malformed = backend
            .store(
                &alice_a1,
                StoreRequest {
                    subject: entity("BadFact", "note", ""),
                    predicate: "note".to_owned(),
                    object: None,
                    statement: "Should never persist".to_owned(),
                    placement: MemoryPlacement::UserLongTerm,
                    supersedes_predicate: false,
                    supersedes_fact_ids: vec!["not-a-record-id".to_owned()],
                    valid_from: None,
                },
            )
            .await;
        assert!(malformed.is_err());
        let bad_recall = backend
            .recall(
                &alice_a1,
                RecallRequest {
                    query: Some("Should never persist".to_owned()),
                    entity: None,
                    hops: 0,
                    as_of: None,
                    scope: RecallScope::All,
                    tier: RecallTier::All,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(bad_recall.facts.is_empty());
    })
    .await;
}
