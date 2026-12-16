//! The MCP actor log lines. Kept in its own test binary: tracing caches
//! callsite interest per process, and a thread-local subscriber set while
//! other tests hit the same callsites concurrently can miss events.

#![cfg(feature = "it-redis")]

mod it_support;

use std::io::Write;
use std::sync::{Arc, Mutex};

use chrono::{SecondsFormat, Utc};
use it_support::{redis_url, run_suffix};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::mcp::client::ListedTool;
use tessera::generation::mcp::{
    Catalog, CatalogKeyContext, DEFAULT_TOOL_CACHE_TTL_MS, McpConfig, McpHandle, McpServerEntry,
};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

const ASSERTION: &str = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJjYWxsZXIiLCJtaW5kIjoiYWdlbnQtNyJ9.c2ln";

fn wire(message_id: &str, assertion: Option<&str>) -> serde_json::Value {
    let mut wire = serde_json::json!({
        "v": 1, "agentId": "agent-7", "interfaceId": "web", "messageText": "hi",
        "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
    });
    if let Some(assertion) = assertion {
        wire["actor"] = serde_json::json!({"assertion": assertion});
    }
    wire
}

fn envelope_for(wire: &serde_json::Value) -> tessera::envelope::Envelope {
    validate_envelope(
        wire,
        &[InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
    )
    .expect("the fixture is valid")
}

#[tokio::test]
async fn actor_pushes_log_the_ride_and_bare_pushes_skip_caller_token_only() {
    let captured = Captured::default();
    let sink = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || sink.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let config = McpConfig {
        servers: vec![McpServerEntry {
            id: "actor-svc".into(),
            url: "http://127.0.0.1:9/actor".into(),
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
    };
    let handle = McpHandle::new(config, redis.clone(), prefix.clone());
    let logs = || String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();

    let bare = handle
        .bind_for(&envelope_for(&wire("msg-actor-log-skip", None)))
        .await;
    assert!(bare.definitions().is_empty());
    let log = logs();
    let line = log
        .lines()
        .find(|l| l.contains("mcp-actor-server-skipped"))
        .unwrap_or_else(|| panic!("no skip warn in:\n{log}"));
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains("actor-svc"), "{line}");

    let garbage = handle
        .bind_for(&envelope_for(&wire(
            "msg-actor-log-garbage",
            Some("not-a-jwt"),
        )))
        .await;
    assert!(garbage.definitions().is_empty());
    assert!(
        logs()
            .lines()
            .all(|l| !l.contains("narrative=\"mcp-actor\"")),
        "a malformed assertion leaves no actor trail"
    );

    static HEADERS: &[(String, String)] = &[];
    static TRUSTED: &[String] = &[];
    let url = "http://127.0.0.1:9/actor";
    let ctx = CatalogKeyContext {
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
    };
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    assert!(
        Catalog::new(redis.clone(), prefix.clone(), DEFAULT_TOOL_CACHE_TTL_MS)
            .put(
                &ctx,
                &[ListedTool {
                    name: "t0".into(),
                    description: "d".into(),
                    input_schema: serde_json::json!({"type": "object"}),
                }],
                now_ms,
                &[]
            )
            .await
    );
    let bound = handle
        .bind_for(&envelope_for(&wire("msg-actor-log-ride", Some(ASSERTION))))
        .await;
    assert!(
        bound.find("t0").is_some(),
        "the assertion discovers the server"
    );
    let log = logs();
    let line = log
        .lines()
        .find(|l| l.contains("narrative=\"mcp-actor\""))
        .unwrap_or_else(|| panic!("no actor debug trail in:\n{log}"));
    assert!(line.contains("caller"), "{line}");
    let key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx);
    let _: i64 = redis::cmd("UNLINK")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
}
