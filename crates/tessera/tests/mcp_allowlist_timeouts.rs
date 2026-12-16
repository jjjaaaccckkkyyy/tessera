//! Unit 6: MCP allowlist-ahead-of-cap, catalog key allowlist scoping, and
//! per-tool / per-server timeout overrides (`toolTimeoutsMs`, `timeoutDefaultMs`).
//!
//! Hermetic: runs against a local `axum` Streamable HTTP mock MCP server; no
//! external network or Redis required.

use std::collections::HashSet;
use std::time::Duration;

use axum::routing::post;
use clap::Parser;
use serde_json::{Value, json};
use tessera::cli::{Cli, Command as Sub};
use tessera::config::RunConfig;
use tessera::generation::mcp::catalog::{CatalogKeyContext, key_digest};
use tessera::generation::mcp::client::{ListedTool, McpClient, McpError};
use tessera::generation::mcp::egress::EgressPolicy;
use tessera::generation::mcp::{
    McpToolTimeoutPolicy, McpToolTimeoutSource, cap_server_tools, resolve_mcp_tool_timeout_policy,
};

fn run_config(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec![
        "tessera",
        "run",
        "--keys-json",
        r#"[{"name":"local","key":"change-me-intake-key"}]"#,
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/tessera-envelopes",
        "--callback-url",
        "http://127.0.0.1:9/cb",
        "--callback-secret",
        "callback-secret-0123456789",
        "--openrouter-api-key",
        "test-openrouter-key",
    ];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Sub::Run(run) = cli.command else {
        panic!("not run")
    };
    RunConfig::from_args(&run).map_err(|e| e.to_string())
}

fn listed(name: &str) -> ListedTool {
    ListedTool {
        name: name.into(),
        description: format!("tool {name}"),
        input_schema: json!({"type": "object"}),
    }
}

#[test]
fn parses_valid_tool_timeouts_and_server_default() {
    let config = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"slow","url":"https://mcp.example.com/mcp","timeoutDefaultMs":45000,"toolTimeoutsMs":{"extract_document":120000,"quick-ping":500}}]"#,
    ])
    .expect("valid timeout overrides parse");
    let entry = &config.mcp.servers[0];
    assert_eq!(entry.timeout_default_ms, Some(45_000));
    assert_eq!(
        entry.tool_timeouts_ms,
        vec![
            ("extract_document".into(), 120_000),
            ("quick-ping".into(), 500),
        ]
    );
}

#[test]
fn rejects_invalid_timeout_overrides_with_setting_paths() {
    let bad_cases = [
        (
            r#"[{"id":"s","url":"https://mcp.example.com/mcp","timeoutDefaultMs":99}]"#,
            "timeoutDefaultMs must be a safe integer >= 100",
        ),
        (
            r#"[{"id":"s","url":"https://mcp.example.com/mcp","timeoutDefaultMs":150.5}]"#,
            "timeoutDefaultMs must be a safe integer >= 100",
        ),
        (
            r#"[{"id":"s","url":"https://mcp.example.com/mcp","timeoutDefaultMs":"5000"}]"#,
            "timeoutDefaultMs must be a safe integer >= 100",
        ),
        (
            r#"[{"id":"s","url":"https://mcp.example.com/mcp","toolTimeoutsMs":[]}]"#,
            "toolTimeoutsMs must be an object keyed by advertised tool name",
        ),
        (
            r#"[{"id":"s","url":"https://mcp.example.com/mcp","toolTimeoutsMs":{"":500}}]"#,
            r#"toolTimeoutsMs[""] must name a tool"#,
        ),
        (
            r#"[{"id":"s","url":"https://mcp.example.com/mcp","toolTimeoutsMs":{"slow-op":50}}]"#,
            r#"toolTimeoutsMs["slow-op"] must be a safe integer >= 100"#,
        ),
        (
            r#"[{"id":"s","url":"https://mcp.example.com/mcp","toolTimeoutsMs":{"extract_document":-1}}]"#,
            "toolTimeoutsMs.extract_document must be a safe integer >= 100",
        ),
    ];
    for (registry, expected) in bad_cases {
        let err = run_config(&["--mcp-server-registry-json", registry]).unwrap_err();
        assert!(
            err.contains(expected),
            "expected '{expected}' in error '{err}' for registry {registry}"
        );
    }
}

#[test]
fn timeout_policy_resolves_tool_then_server_then_default() {
    let tool_rules = vec![("extract_document".into(), 120_000)];
    assert_eq!(
        resolve_mcp_tool_timeout_policy(
            30_000,
            &tool_rules,
            Some(45_000),
            Some("extract_document")
        ),
        McpToolTimeoutPolicy {
            timeout_ms: 120_000,
            source: McpToolTimeoutSource::Tool,
        }
    );
    assert_eq!(
        resolve_mcp_tool_timeout_policy(30_000, &tool_rules, Some(45_000), Some("other_tool")),
        McpToolTimeoutPolicy {
            timeout_ms: 45_000,
            source: McpToolTimeoutSource::Server,
        }
    );
    assert_eq!(
        resolve_mcp_tool_timeout_policy(30_000, &tool_rules, Some(45_000), None),
        McpToolTimeoutPolicy {
            timeout_ms: 45_000,
            source: McpToolTimeoutSource::Server,
        }
    );
    assert_eq!(
        resolve_mcp_tool_timeout_policy(30_000, &tool_rules, None, Some("other_tool")),
        McpToolTimeoutPolicy {
            timeout_ms: 30_000,
            source: McpToolTimeoutSource::Default,
        }
    );
    assert_eq!(
        resolve_mcp_tool_timeout_policy(30_000, &tool_rules, None, None),
        McpToolTimeoutPolicy {
            timeout_ms: 30_000,
            source: McpToolTimeoutSource::Default,
        }
    );
}

#[test]
fn allowlisted_tools_survive_ahead_of_per_server_cap_in_list_order() {
    let tools = vec![
        listed("t0"),
        listed("t1"),
        listed("t2"),
        listed("t3"),
        listed("t4"),
    ];

    // Without allowlist: first-N in tools/list order.
    let (kept, dropped) = cap_server_tools(tools.clone(), 2, None);
    assert_eq!(
        kept.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        vec!["t0", "t1"]
    );
    assert_eq!(dropped, vec!["t2", "t3", "t4"]);

    // With allowlist naming tools listed past the cap: allowlisted tools go first,
    // each group preserving tools/list order.
    let allow: HashSet<String> = ["t4".into(), "t2".into()].into_iter().collect();
    let (kept, dropped) = cap_server_tools(tools.clone(), 3, Some(&allow));
    assert_eq!(
        kept.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        vec!["t2", "t4", "t0"]
    );
    assert_eq!(dropped, vec!["t1", "t3"]);

    // When allowlist itself exceeds the cap, first-N allowlisted tools in list order win.
    let big_allow: HashSet<String> = ["t4".into(), "t3".into(), "t1".into()]
        .into_iter()
        .collect();
    let (kept, dropped) = cap_server_tools(tools, 2, Some(&big_allow));
    assert_eq!(
        kept.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        vec!["t1", "t3"]
    );
    assert_eq!(dropped, vec!["t4", "t0", "t2"]);
}

#[test]
fn catalog_key_includes_sorted_allowlist_and_keeps_unlisted_key_unchanged() {
    let make = |allowlist: Option<Vec<String>>| CatalogKeyContext {
        url: "https://mcp.example.com/mcp",
        protocol_version: None,
        actor: false,
        headers: &[],
        auth_identity: None,
        trusted_hosts_only: false,
        trusted_hosts: &[],
        skip_ssrf_check_for_actor: true,
        tools_max_per_server: 32,
        tool_definition_max_bytes: 16_384,
        allowlist,
    };
    let base = make(None);
    let with_ab = make(Some(vec!["alpha".into(), "beta".into()]));
    let with_ba = make(Some(vec!["beta".into(), "alpha".into()]));
    let with_ac = make(Some(vec!["alpha".into(), "gamma".into()]));
    assert_ne!(key_digest(&base), key_digest(&with_ab));
    assert_eq!(key_digest(&with_ab), key_digest(&with_ba));
    assert_ne!(key_digest(&with_ab), key_digest(&with_ac));
}

#[test]
fn timeout_error_wording_names_default_server_and_tool_sources() {
    let default_err =
        McpError::timeout_with_source(Duration::from_millis(30_000), McpToolTimeoutSource::Default);
    assert_eq!(
        default_err.wording(),
        "the call outlived the per-call bound MCP_OPERATION_TIMEOUT_MS (30000 ms) — the wedged call was abandoned at the bound"
    );

    let server_err =
        McpError::timeout_with_source(Duration::from_millis(45_000), McpToolTimeoutSource::Server);
    assert_eq!(
        server_err.wording(),
        "the call outlived the per-call bound the MCP server timeout policy (45000 ms) — the wedged call was abandoned at the bound"
    );

    let tool_err =
        McpError::timeout_with_source(Duration::from_millis(120_000), McpToolTimeoutSource::Tool);
    assert_eq!(
        tool_err.wording(),
        "the call outlived the per-call bound the MCP tool timeout policy (120000 ms) — the wedged call was abandoned at the bound"
    );
}

/// Live Streamable HTTP mock server whose `slow_tool` sleeps for `delay_ms`
/// before returning a text block.
async fn delayed_mcp_server(delay_ms: u64) -> String {
    let app = axum::Router::new().route(
        "/mcp",
        post(move |body: axum::Json<Value>| async move {
            let method = body.get("method").and_then(Value::as_str).unwrap_or("");
            let id = body.get("id").cloned().unwrap_or(Value::Null);
            let reply = match method {
                "initialize" => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {}
                    }
                }),
                "notifications/initialized" => json!({}),
                "tools/call" => {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{"type": "text", "text": "completed after delay"}],
                            "isError": false
                        }
                    })
                }
                _ => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
            };
            axum::Json(reply).into_response()
        }),
    );
    use axum::response::IntoResponse as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}/mcp")
}

#[tokio::test]
async fn live_http_override_longer_than_global_succeeds_and_shorter_times_out_with_policy_wording()
{
    let url = delayed_mcp_server(250).await;
    let policy = EgressPolicy {
        allowlist: vec!["127.0.0.1".into()],
        allowlist_only: false,
        skip_ssrf_for_actor: false,
    };

    // Per-tool timeout (800ms) > simulated global 120ms succeeds over live HTTP.
    let long_policy =
        resolve_mcp_tool_timeout_policy(120, &[("slow_tool".into(), 800)], None, Some("slow_tool"));
    let long_client = McpClient::new(
        url.clone(),
        Vec::new(),
        None,
        policy.clone(),
        false,
        None,
        Duration::from_millis(long_policy.timeout_ms),
    )
    .unwrap()
    .with_timeout_source(long_policy.source);
    let session = long_client.open_session("tessera").await.unwrap();
    let result = long_client
        .call_tool(&session, "slow_tool", &json!({}))
        .await
        .expect("per-tool override longer than global default succeeds");
    assert_eq!(result.content[0]["text"], json!("completed after delay"));

    // Per-tool timeout (100ms) shorter than delay (250ms) aborts with tool policy wording.
    let short_policy = resolve_mcp_tool_timeout_policy(
        30_000,
        &[("slow_tool".into(), 100)],
        None,
        Some("slow_tool"),
    );
    let short_client = McpClient::new(
        url,
        Vec::new(),
        None,
        policy,
        false,
        None,
        Duration::from_millis(short_policy.timeout_ms),
    )
    .unwrap()
    .with_timeout_source(short_policy.source);
    let session = short_client.open_session("tessera").await.unwrap();
    let err = short_client
        .call_tool(&session, "slow_tool", &json!({}))
        .await
        .unwrap_err();
    assert!(
        err.wording()
            .contains("the MCP tool timeout policy (100 ms)"),
        "expected tool timeout policy wording, got: {}",
        err.wording()
    );
}
