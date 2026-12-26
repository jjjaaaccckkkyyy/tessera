//! T11 MCP registry: `MCP_SERVER_REGISTRY_JSON` parses a strict Streamable-HTTP-only
//! registry, and boot refuses stdio shapes, unknown keys, and bad pins.

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};
use tessera::config::WorkerConfig;

fn run_config(args: &[&str]) -> Result<WorkerConfig, String> {
    let mut argv = vec![
        "tessera",
        "worker",
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/tessera-envelopes",
        "--openrouter-api-key",
        "test-openrouter-key",
    ];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Sub::Worker(worker) = cli.command else {
        panic!("expected worker subcommand");
    };
    WorkerConfig::from_args(&worker).map_err(|e| e.to_string())
}

#[test]
fn empty_registry_by_default() {
    let config = run_config(&[]).unwrap();
    assert!(config.mcp.servers.is_empty());
    assert!(config.mcp.envelope_servers);
    assert!(config.mcp.tool_catalog_cache_enabled);
    assert_eq!(config.mcp.tool_cache_ttl_ms, 21_600_000);
    assert_eq!(config.mcp.tool_timeout_ms, 30_000);
    assert_eq!(config.mcp.tool_result_max_bytes, 262_144);
    assert_eq!(config.mcp.tool_definition_max_bytes, 16_384);
    assert_eq!(config.mcp.tools_max_per_server, 32);
    assert_eq!(config.mcp.tools_max_bound, 64);
}

#[test]
fn explicit_catalog_ttl_is_honored_with_a_floor() {
    let config = run_config(&["--mcp-tool-catalog-ttl-ms", "60000"]).unwrap();
    assert_eq!(config.mcp.tool_cache_ttl_ms, 60_000);
    let err = run_config(&["--mcp-tool-catalog-ttl-ms", "999"]).unwrap_err();
    assert!(err.contains("at least 1000"), "unexpected error: {err}");
}

#[test]
fn catalog_cache_toggle_defaults_on_parses_on_off_and_rejects_invalid() {
    let config = run_config(&[]).unwrap();
    assert!(config.mcp.tool_catalog_cache_enabled);
    let config = run_config(&["--mcp-tool-catalog-cache-enabled", "off"]).unwrap();
    assert!(!config.mcp.tool_catalog_cache_enabled);
    let config = run_config(&["--mcp-tool-catalog-cache-enabled", "on"]).unwrap();
    assert!(config.mcp.tool_catalog_cache_enabled);
    let err = run_config(&["--mcp-tool-catalog-cache-enabled", "invalid"]).unwrap_err();
    assert!(
        err.contains("MCP_TOOL_CATALOG_CACHE_ENABLED"),
        "unexpected error: {err}"
    );
}

#[test]
fn minimal_registry_entry_parses() {
    let config = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"docs","url":"https://mcp.example.com/mcp"}]"#,
    ])
    .unwrap();
    assert_eq!(config.mcp.servers.len(), 1);
    assert_eq!(config.mcp.servers[0].id, "docs");
    assert_eq!(config.mcp.servers[0].url, "https://mcp.example.com/mcp");
}

#[test]
fn stdio_shape_refuses_boot() {
    let err = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"local","command":"npx","args":["-y","x"]}]"#,
    ])
    .unwrap_err();
    assert!(
        err.contains("stdio is out of scope"),
        "unexpected error: {err}"
    );
}

#[test]
fn unknown_registry_key_refuses_boot() {
    let err = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","command":"x"}]"#,
    ])
    .unwrap_err();
    assert!(
        err.contains("stdio is out of scope"),
        "unexpected error: {err}"
    );
    let err = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","bogus":1}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("unknown key"), "unexpected error: {err}");
}

#[test]
fn duplicate_ids_refuse_boot() {
    let err = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"a","url":"https://one.example.com/mcp"},{"id":"a","url":"https://two.example.com/mcp"}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("duplicates"), "unexpected error: {err}");
}

#[test]
fn non_http_url_refuses_boot() {
    let err = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"a","url":"file:///tmp/x"}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("http"), "unexpected error: {err}");
}

#[test]
fn unknown_protocol_version_refuses_boot() {
    let err = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","protocolVersion":"1999-01-01"}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("protocolVersion"), "unexpected error: {err}");
}

#[test]
fn token_and_auth_together_refuse_boot() {
    let err = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","tokenEnv":"TOK","auth":{"method":"client-secret-basic","clientId":"c","secretEnv":"S","expectedIssuer":"https://idp.example.com"}}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("tokenEnv"), "unexpected error: {err}");
}

#[test]
fn per_server_cap_above_the_bound_refuses_boot() {
    let err = run_config(&[
        "--mcp-tools-max-per-server",
        "65",
        "--mcp-tools-max-bound",
        "64",
    ])
    .unwrap_err();
    assert!(
        err.contains("MCP_TOOLS_MAX_PER_SERVER (65) must be <= MCP_TOOLS_MAX_BOUND (64)"),
        "unexpected error: {err}"
    );
}

#[test]
fn registry_auth_requires_exactly_one_paired_credential() {
    let both = r#"[{"id":"a","url":"https://mcp.example.com/mcp","auth":{"method":"private-key-jwt","clientId":"c","keyEnv":"K","secretEnv":"S","expectedIssuer":"https://idp.example.com"}}]"#;
    let err = run_config(&["--mcp-server-registry-json", both]).unwrap_err();
    assert!(
        err.contains("exactly one credential"),
        "unexpected error: {err}"
    );
    let neither = r#"[{"id":"a","url":"https://mcp.example.com/mcp","auth":{"method":"private-key-jwt","clientId":"c","expectedIssuer":"https://idp.example.com"}}]"#;
    let err = run_config(&["--mcp-server-registry-json", neither]).unwrap_err();
    assert!(
        err.contains("requires exactly one of keyEnv or secretEnv"),
        "unexpected error: {err}"
    );
    let mismatched = r#"[{"id":"a","url":"https://mcp.example.com/mcp","auth":{"method":"private-key-jwt","clientId":"c","secretEnv":"S","expectedIssuer":"https://idp.example.com"}}]"#;
    let err = run_config(&["--mcp-server-registry-json", mismatched]).unwrap_err();
    assert!(err.contains("requires keyEnv"), "unexpected error: {err}");
    let flipped = r#"[{"id":"a","url":"https://mcp.example.com/mcp","auth":{"method":"client-secret-basic","clientId":"c","keyEnv":"K","expectedIssuer":"https://idp.example.com"}}]"#;
    let err = run_config(&["--mcp-server-registry-json", flipped]).unwrap_err();
    assert!(
        err.contains("requires secretEnv"),
        "unexpected error: {err}"
    );
}

#[test]
fn shrink_policies_parse_per_tool_and_default() {
    let config = run_config(&[
        "--mcp-server-registry-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","toolShrink":{"read":{"maxBytes":1024,"method":"cut"}},"shrinkDefault":{"maxBytes":2048,"method":"summary"}}]"#,
    ])
    .unwrap();
    let server = &config.mcp.servers[0];
    assert_eq!(server.tool_shrink.len(), 1);
    assert_eq!(server.tool_shrink[0].0, "read");
    assert_eq!(
        server.tool_shrink[0].1,
        tessera::generation::mcp::McpToolShrinkPolicy {
            max_bytes: 1024,
            method: tessera::generation::mcp::ShrinkMethod::Cut,
        }
    );
    assert_eq!(
        server.shrink_default,
        Some(tessera::generation::mcp::McpToolShrinkPolicy {
            max_bytes: 2048,
            method: tessera::generation::mcp::ShrinkMethod::Summary,
        })
    );
}

#[test]
fn shrink_policies_reject_malformed_rules() {
    for (registry, fragment) in [
        (
            r#"[{"id":"a","url":"https://mcp.example.com/mcp","toolShrink":{"x":{"maxBytes":0,"method":"cut"}}}]"#,
            "maxBytes must be a positive safe integer",
        ),
        (
            r#"[{"id":"a","url":"https://mcp.example.com/mcp","toolShrink":{"x":{"maxBytes":64,"method":"squash"}}}]"#,
            "method must be one of: cut, markdown, summary, refuse",
        ),
        (
            r#"[{"id":"a","url":"https://mcp.example.com/mcp","shrinkDefault":{"maxBytes":64,"method":"cut","extra":1}}]"#,
            "unknown setting",
        ),
        (
            r#"[{"id":"a","url":"https://mcp.example.com/mcp","toolShrink":{"":{"maxBytes":64,"method":"cut"}}}]"#,
            "must name a tool",
        ),
        (
            r#"[{"id":"a","url":"https://mcp.example.com/mcp","toolShrink":[]}]"#,
            "must be an object keyed by advertised tool name",
        ),
    ] {
        let err = run_config(&["--mcp-server-registry-json", registry]).unwrap_err();
        assert!(err.contains(fragment), "{registry}: {err}");
    }
}

#[test]
fn shrink_resolution_prefers_per_tool_then_default_then_refusal() {
    use tessera::generation::mcp::{
        McpToolShrinkPolicy, ShrinkMethod, resolve_mcp_tool_shrink_policy,
    };
    let rules = vec![(
        "read".to_owned(),
        McpToolShrinkPolicy {
            max_bytes: 1_024,
            method: ShrinkMethod::Cut,
        },
    )];
    let default = Some(McpToolShrinkPolicy {
        max_bytes: 2_048,
        method: ShrinkMethod::Summary,
    });
    assert_eq!(
        resolve_mcp_tool_shrink_policy(true, 262_144, &rules, default, "read"),
        McpToolShrinkPolicy {
            max_bytes: 1_024,
            method: ShrinkMethod::Cut
        }
    );
    assert_eq!(
        resolve_mcp_tool_shrink_policy(true, 262_144, &rules, default, "other"),
        McpToolShrinkPolicy {
            max_bytes: 2_048,
            method: ShrinkMethod::Summary
        }
    );
    assert_eq!(
        resolve_mcp_tool_shrink_policy(true, 262_144, &[], None, "other"),
        McpToolShrinkPolicy {
            max_bytes: 262_144,
            method: ShrinkMethod::Refuse
        }
    );
    assert_eq!(
        resolve_mcp_tool_shrink_policy(false, 262_144, &rules, default, "read"),
        McpToolShrinkPolicy {
            max_bytes: 262_144,
            method: ShrinkMethod::Refuse
        },
        "disabled shrinking always resolves to the blanket refusal"
    );
}

#[test]
fn shrink_toggle_defaults_on_and_parses_off() {
    let config = run_config(&[]).unwrap();
    assert!(config.mcp.tool_result_shrink_enabled);
    let config = run_config(&["--tool-result-shrink-enabled", "off"]).unwrap();
    assert!(!config.mcp.tool_result_shrink_enabled);
    let err = run_config(&["--tool-result-shrink-enabled", "2"]).unwrap_err();
    assert!(
        err.contains("TOOL_RESULT_SHRINK_ENABLED"),
        "unexpected error: {err}"
    );
}
