//! The registry bind order against real Redis: the per-server cap trims in
//! `tools/list` order before the push filters, so a beyond-cap tool stays
//! unbound even when the push names it. `cargo test --features it-redis`
//! (needs TEST_REDIS_URL).

#![cfg(feature = "it-redis")]

mod it_support;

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
        }],
        tools_max_per_server: 2,
        ..McpConfig::default()
    };
    let handle = McpHandle::new(config, redis.clone(), prefix.clone());
    let wire = serde_json::json!({
        "v": 1, "agentId": "agent-7", "interfaceId": "web", "messageText": "hi",
        "messageId": "msg-trim-1",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        "mcp": {"tools": ["t2"]},
    });
    let envelope = validate_envelope(
        &wire,
        &[InferenceRoute::openrouter("deepseek/deepseek-v4.1-flash-1017")],
    )
    .expect("the fixture is valid");
    let bound = handle.bind_for(&envelope).await;
    assert!(
        bound.find("t2").is_none(),
        "the named beyond-cap tool stays unbound: {:?}",
        bound.definitions().iter().map(|d| &d.name).collect::<Vec<_>>()
    );
    let open = serde_json::json!({
        "v": 1, "agentId": "agent-7", "interfaceId": "web", "messageText": "hi",
        "messageId": "msg-trim-2",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
    });
    let open = validate_envelope(
        &open,
        &[InferenceRoute::openrouter("deepseek/deepseek-v4.1-flash-1017")],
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

fn actor_envelope(message_id: &str, assertion: Option<&str>) -> tessera::envelope::Envelope {
    let mut wire = serde_json::json!({
        "v": 1, "agentId": "agent-7", "interfaceId": "web", "messageText": "hi",
        "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    if let Some(assertion) = assertion {
        wire["actor"] = serde_json::json!({"assertion": assertion});
    }
    validate_envelope(
        &wire,
        &[InferenceRoute::openrouter("deepseek/deepseek-v4.1-flash-1017")],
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
    let skipped = handle.bind_for(&actor_envelope("msg-actor-skip", None)).await;
    assert!(
        skipped.definitions().is_empty(),
        "no assertion, no discovery, no tools"
    );
    let bound = handle
        .bind_for(&actor_envelope("msg-actor-bind", Some(ASSERTION)))
        .await;
    let tool = bound.find("t0").expect("the assertion discovers the server");
    assert_eq!(tool.actor_assertion.as_deref(), Some(ASSERTION));
    let key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx);
    let _: i64 = redis::cmd("UNLINK")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
}
