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
use tessera::generation::mcp::{McpConfig, McpHandle, McpServerEntry};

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


#[tokio::test]
async fn a_caller_token_only_server_skips_with_a_warn_when_the_push_has_no_assertion() {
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
        }],
        ..McpConfig::default()
    };
    let handle = McpHandle::new(config, redis, prefix);
    let wire = serde_json::json!({
        "v": 1, "agentId": "agent-7", "interfaceId": "web", "messageText": "hi",
        "messageId": "msg-actor-log-skip",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
    });
    let envelope = validate_envelope(
        &wire,
        &[InferenceRoute::openrouter("deepseek/deepseek-v4.1-flash-1017")],
    )
    .expect("the fixture is valid");
    let bound = handle.bind_for(&envelope).await;
    assert!(bound.definitions().is_empty());
    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    let line = log
        .lines()
        .find(|l| l.contains("mcp-actor-server-skipped"))
        .unwrap_or_else(|| panic!("no skip warn in:\n{log}"));
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains("actor-svc"), "{line}");
}
