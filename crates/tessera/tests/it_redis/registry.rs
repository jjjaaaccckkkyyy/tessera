//! The registry bind order against real Redis: the per-server cap trims in
//! `tools/list` order before the push filters, so a beyond-cap tool stays
//! unbound even when the push names it. `cargo test --features it-redis`
//! (needs TEST_REDIS_URL).

use crate::it_support;

use chrono::{SecondsFormat, Utc};
use it_support::{redis_url, run_suffix};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::mcp::client::ListedTool;
use tessera::generation::mcp::{
    Catalog, CatalogKeyContext, DEFAULT_TOOL_CACHE_TTL_MS, McpConfig, McpHandle, McpServerEntry,
};

fn tool(name: &str) -> ListedTool {
    ListedTool {
        name: name.into(),
        description: "d".into(),
        input_schema: serde_json::json!({"type": "object"}),
    }
}

#[tokio::test]
async fn a_named_beyond_cap_tool_stays_unbound() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let url = "http://127.0.0.1:9/mcp";
    let tools = vec![tool("t0"), tool("t1"), tool("t2")];
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    static HEADERS: &[(String, String)] = &[];
    static TRUSTED: &[String] = &[];
    let ctx = CatalogKeyContext {
        url,
        protocol_version: None,
        actor: false,
        headers: HEADERS,
        auth_identity: None,
        trusted_hosts_only: false,
        trusted_hosts: TRUSTED,
        skip_ssrf_check_for_actor: true,
        tools_max_per_server: 2,
        tool_definition_max_bytes: 16_384,
        allowlist: None,
    };
    assert!(
        Catalog::new(redis.clone(), prefix.clone(), DEFAULT_TOOL_CACHE_TTL_MS)
            .put(&ctx, &tools, now_ms, &[])
            .await
    );
    let config = McpConfig {
        servers: vec![McpServerEntry {
            id: "docs".into(),
            url: url.into(),
            protocol_version: None,
            headers: Vec::new(),
            token_env: None,
            auth: None,
            actor: false,
            tools: None,
            tool_shrink: Vec::new(),
            shrink_default: None,
            tool_timeouts_ms: Vec::new(),
            timeout_default_ms: None,
        }],
        tools_max_per_server: 2,
        ..McpConfig::default()
    };
    let handle = McpHandle::new(config, redis.clone(), prefix.clone());
    let wire = serde_json::json!({
        "v": 1, "userId": "agent-7", "interfaceId": "web", "prompt": "hi",
        "generationId": "msg-trim-1",
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        "mcp": {"tools": ["t2"]},
    });
    let envelope = validate_envelope(
        &wire,
        &[InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
    )
    .expect("the fixture is valid");
    let bound = handle.bind_for(&envelope).await;
    assert!(
        bound.find("t2").is_none(),
        "the named beyond-cap tool stays unbound: {:?}",
        bound
            .definitions()
            .iter()
            .map(|d| &d.name)
            .collect::<Vec<_>>()
    );
    let open = serde_json::json!({
        "v": 1, "userId": "agent-7", "interfaceId": "web", "prompt": "hi",
        "generationId": "msg-trim-2",
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
    });
    let open = validate_envelope(
        &open,
        &[InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
    )
    .expect("the fixture is valid");
    let bound = handle.bind_for(&open).await;
    assert!(bound.find("t0").is_some(), "within-cap tools still bind");
    assert!(bound.find("t1").is_some(), "within-cap tools still bind");
    assert!(bound.find("t2").is_none(), "the beyond-cap tool stays out");
    let key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx);
    let _: i64 = redis::cmd("UNLINK")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
}

const ASSERTION: &str = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJjYWxsZXIiLCJtaW5kIjoiYWdlbnQtNyJ9.c2ln";

fn actor_envelope(generation_id: &str, assertion: Option<&str>) -> tessera::envelope::Envelope {
    let mut wire = serde_json::json!({
        "v": 1, "userId": "agent-7", "interfaceId": "web", "prompt": "hi",
        "generationId": generation_id,
        "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    if let Some(assertion) = assertion {
        wire["actor"] = serde_json::json!({"assertion": assertion});
    }
    validate_envelope(
        &wire,
        &[InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
    )
    .expect("the fixture is valid")
}

fn actor_config(url: &str) -> McpConfig {
    McpConfig {
        servers: vec![McpServerEntry {
            id: "actor-svc".into(),
            url: url.into(),
            protocol_version: None,
            headers: Vec::new(),
            token_env: None,
            auth: None,
            actor: true,
            tools: None,
            tool_shrink: Vec::new(),
            shrink_default: None,
            tool_timeouts_ms: Vec::new(),
            timeout_default_ms: None,
        }],
        ..McpConfig::default()
    }
}

fn actor_ctx(url: &'static str) -> CatalogKeyContext<'static> {
    static HEADERS: &[(String, String)] = &[];
    static TRUSTED: &[String] = &[];
    CatalogKeyContext {
        url,
        protocol_version: None,
        actor: true,
        headers: HEADERS,
        auth_identity: None,
        trusted_hosts_only: false,
        trusted_hosts: TRUSTED,
        skip_ssrf_check_for_actor: true,
        tools_max_per_server: 32,
        tool_definition_max_bytes: 16_384,
        allowlist: None,
    }
}

#[tokio::test]
async fn an_actor_only_server_binds_with_an_assertion_and_skips_without() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let url = "http://127.0.0.1:9/actor";
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let ctx = actor_ctx(url);
    assert!(
        Catalog::new(redis.clone(), prefix.clone(), DEFAULT_TOOL_CACHE_TTL_MS)
            .put(&ctx, &[tool("t0")], now_ms, &[])
            .await
    );
    let handle = McpHandle::new(actor_config(url), redis.clone(), prefix.clone());
    let skipped = handle
        .bind_for(&actor_envelope("msg-actor-skip", None))
        .await;
    assert!(
        skipped.definitions().is_empty(),
        "no assertion, no discovery, no tools"
    );
    let bound = handle
        .bind_for(&actor_envelope("msg-actor-bind", Some(ASSERTION)))
        .await;
    let tool = bound
        .find("t0")
        .expect("the assertion discovers the server");
    assert_eq!(tool.actor_assertion.as_deref(), Some(ASSERTION));
    let key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx);
    let _: i64 = redis::cmd("UNLINK")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
}

async fn mock_mcp_server(
    lists: std::sync::Arc<std::sync::atomic::AtomicUsize>,
) -> (String, tokio::task::JoinHandle<()>) {
    let app = axum::Router::new().route(
        "/mcp",
        axum::routing::post(move |body: axum::Json<serde_json::Value>| async move {
            let method = body
                .get("method")
                .and_then(|method| method.as_str())
                .unwrap_or("")
                .to_owned();
            let id = body.get("id").cloned().unwrap_or(serde_json::Value::Null);
            if method == "tools/list" {
                lists.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                return axum::Json(serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"tools": [
                        {"name": "t0", "description": "d", "inputSchema": {"type": "object"}},
                    ]},
                }));
            }
            if method == "initialize" {
                return axum::Json(serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"protocolVersion": "2026-07-28", "capabilities": {}},
                }));
            }
            axum::Json(serde_json::json!({"jsonrpc": "2.0", "result": {}}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://127.0.0.1:{}/mcp",
        listener.local_addr().unwrap().port()
    );
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (url, task)
}

#[tokio::test]
async fn concurrent_pushes_share_one_live_discovery() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let lists = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (url, mock) = mock_mcp_server(lists.clone()).await;
    let config = McpConfig {
        servers: vec![McpServerEntry {
            id: "live".into(),
            url: url.clone(),
            protocol_version: None,
            headers: Vec::new(),
            token_env: None,
            auth: None,
            actor: false,
            tools: None,
            tool_shrink: Vec::new(),
            shrink_default: None,
            tool_timeouts_ms: Vec::new(),
            timeout_default_ms: None,
        }],
        domain_allowlist: vec!["127.0.0.1".into()],
        ..McpConfig::default()
    };
    let handle = std::sync::Arc::new(McpHandle::new(config, redis.clone(), prefix.clone()));
    let wire = serde_json::json!({
        "v": 1, "userId": "agent-7", "interfaceId": "web", "prompt": "hi",
        "generationId": "msg-shared-discovery",
        "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    let envelope = validate_envelope(
        &wire,
        &[InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
    )
    .expect("the fixture is valid");
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let handle = handle.clone();
        let envelope = envelope.clone();
        tasks.push(tokio::spawn(
            async move { handle.bind_for(&envelope).await },
        ));
    }
    for task in tasks {
        let bound = task.await.unwrap();
        assert!(bound.find("t0").is_some(), "every push binds the tool");
    }
    assert_eq!(
        lists.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "concurrent pushes share one live discovery"
    );
    static HEADERS: &[(String, String)] = &[];
    let trusted = vec!["127.0.0.1".to_owned()];
    let ctx = CatalogKeyContext {
        url: url.as_str(),
        protocol_version: None,
        actor: false,
        headers: HEADERS,
        auth_identity: None,
        trusted_hosts_only: false,
        trusted_hosts: &trusted,
        skip_ssrf_check_for_actor: true,
        tools_max_per_server: 32,
        tool_definition_max_bytes: 16_384,
        allowlist: None,
    };
    let key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx);
    let _: i64 = redis::cmd("UNLINK")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
    mock.abort();
}

fn probe_handle(redis: &redis::aio::ConnectionManager, prefix: &str, url: &str) -> McpHandle {
    let config = McpConfig {
        servers: vec![McpServerEntry {
            id: "live".into(),
            url: url.into(),
            protocol_version: None,
            headers: Vec::new(),
            token_env: None,
            auth: None,
            actor: false,
            tools: None,
            tool_shrink: Vec::new(),
            shrink_default: None,
            tool_timeouts_ms: Vec::new(),
            timeout_default_ms: None,
        }],
        domain_allowlist: vec!["127.0.0.1".into()],
        ..McpConfig::default()
    };
    McpHandle::new(config, redis.clone(), prefix.into())
}

#[tokio::test]
async fn probe_server_reports_revision_and_tools() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let lists = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (url, _mock) = mock_mcp_server(lists).await;
    let handle = probe_handle(&redis, &prefix, &url);
    let probe = handle.probe_server("live", None).await;
    assert!(probe.ok, "unexpected failure: {:?}", probe.detail);
    assert_eq!(probe.url, url);
    assert_eq!(probe.revision.as_deref(), Some("2026-07-28"));
    assert_eq!(probe.tools, vec!["t0"]);
    assert!(probe.reason.is_none());
}

#[tokio::test]
async fn probe_server_names_unknown_ids_unreachable() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let lists = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (url, _mock) = mock_mcp_server(lists).await;
    let handle = probe_handle(&redis, &prefix, &url);
    let probe = handle.probe_server("missing", None).await;
    assert!(!probe.ok);
    assert_eq!(
        probe.reason.map(|reason| reason.as_str()),
        Some("unreachable")
    );
    assert!(probe.detail.unwrap().contains("unknown mcp server"));
}

#[tokio::test]
async fn probe_all_covers_every_registered_server() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let lists = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (url, _mock) = mock_mcp_server(lists).await;
    let handle = probe_handle(&redis, &prefix, &url);
    let probes = handle.probe_all(None).await;
    assert_eq!(probes.len(), 1);
    assert!(probes[0].ok);
    assert_eq!(probes[0].server_id, "live");
}

#[tokio::test]
async fn probe_inline_runs_the_ephemeral_endpoint() {
    use tessera::generation::mcp::registry::InlineServer;
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let lists = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (url, _mock) = mock_mcp_server(lists).await;
    let handle = probe_handle(&redis, &prefix, &url);
    let probe = handle
        .probe_inline(
            &InlineServer {
                url: url.clone(),
                headers: Vec::new(),
                protocol_version: None,
            },
            None,
        )
        .await;
    assert!(probe.ok, "unexpected failure: {:?}", probe.detail);
    assert_eq!(probe.tools, vec!["t0"]);
}

#[tokio::test]
async fn catalog_cache_disabled_ignores_existing_redis_entry_and_never_writes() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let lists = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (url, mock) = mock_mcp_server(lists.clone()).await;

    let ctx = CatalogKeyContext {
        url: &url,
        protocol_version: None,
        actor: false,
        headers: &[],
        auth_identity: None,
        trusted_hosts_only: true,
        trusted_hosts: &["127.0.0.1".into()],
        skip_ssrf_check_for_actor: true,
        tools_max_per_server: 32,
        tool_definition_max_bytes: 16_384,
        allowlist: None,
    };
    let catalog = Catalog::new(redis.clone(), prefix.clone(), DEFAULT_TOOL_CACHE_TTL_MS);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let stale = ListedTool {
        name: "stale".into(),
        description: "stale".into(),
        input_schema: serde_json::json!({"type": "object"}),
    };
    assert!(
        catalog
            .put(&ctx, std::slice::from_ref(&stale), now_ms, &[])
            .await
    );

    let config = McpConfig {
        servers: vec![McpServerEntry {
            id: "live".into(),
            url: url.clone(),
            protocol_version: None,
            headers: Vec::new(),
            token_env: None,
            auth: None,
            actor: false,
            tools: None,
            tool_shrink: Vec::new(),
            shrink_default: None,
            tool_timeouts_ms: Vec::new(),
            timeout_default_ms: None,
        }],
        domain_allowlist: vec!["127.0.0.1".into()],
        allowlist_only: true,
        tool_catalog_cache_enabled: false,
        ..McpConfig::default()
    };
    let handle = McpHandle::new(config, redis.clone(), prefix.clone());
    let wire = serde_json::json!({
        "v": 1, "userId": "agent-7", "interfaceId": "web", "prompt": "hi",
        "generationId": "msg-no-catalog-cache",
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
    });
    let envelope = validate_envelope(
        &wire,
        &[InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
    )
    .expect("the fixture is valid");

    for _ in 0..2 {
        let bound = handle.bind_for(&envelope).await;
        assert!(bound.find("t0").is_some(), "must bind live tool t0");
        assert!(
            bound.find("stale").is_none(),
            "must ignore stale cached tool"
        );
    }
    assert_eq!(
        lists.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "each push must call live tools/list when cache is off"
    );
    let cached = catalog
        .get(&ctx, now_ms + 1_000)
        .await
        .expect("pre-seeded redis entry must remain untouched");
    assert_eq!(cached.tools, vec![stale]);

    let key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx);
    let _: i64 = redis::cmd("UNLINK")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
    mock.abort();
}
