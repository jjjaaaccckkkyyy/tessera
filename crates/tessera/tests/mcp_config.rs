//! T11 MCP registry: `MCP_SERVERS_JSON` parses a strict Streamable-HTTP-only
//! registry, and boot refuses stdio shapes, unknown keys, and bad pins.

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};
use tessera::config::RunConfig;

fn run_config(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec![
        "tessera",
        "run",
        "--keys-json",
        r#"[{"name":"local","key":"change-me-intake-key"}]"#,
        "--sqs-queue-url",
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

#[test]
fn empty_registry_by_default() {
    let config = run_config(&[]).unwrap();
    assert!(config.mcp.servers.is_empty());
    assert!(config.mcp.envelope_servers);
    assert_eq!(config.mcp.tool_cache_ttl_ms, 21_600_000);
    assert_eq!(config.mcp.tool_timeout_ms, 30_000);
    assert_eq!(config.mcp.tool_result_max_bytes, 262_144);
    assert_eq!(config.mcp.tool_definition_max_bytes, 16_384);
    assert_eq!(config.mcp.tools_max_per_server, 32);
    assert_eq!(config.mcp.tools_max_bound, 64);
}

#[test]
fn explicit_catalog_ttl_is_honored_with_a_floor() {
    let config = run_config(&["--mcp-tool-cache-ttl-ms", "60000"]).unwrap();
    assert_eq!(config.mcp.tool_cache_ttl_ms, 60_000);
    let err = run_config(&["--mcp-tool-cache-ttl-ms", "999"]).unwrap_err();
    assert!(err.contains("at least 1000"), "unexpected error: {err}");
}

#[test]
fn minimal_registry_entry_parses() {
    let config = run_config(&[
        "--mcp-servers-json",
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
        "--mcp-servers-json",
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
        "--mcp-servers-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","command":"x"}]"#,
    ])
    .unwrap_err();
    assert!(
        err.contains("stdio is out of scope"),
        "unexpected error: {err}"
    );
    let err = run_config(&[
        "--mcp-servers-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","bogus":1}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("unknown key"), "unexpected error: {err}");
}

#[test]
fn duplicate_ids_refuse_boot() {
    let err = run_config(&[
        "--mcp-servers-json",
        r#"[{"id":"a","url":"https://one.example.com/mcp"},{"id":"a","url":"https://two.example.com/mcp"}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("duplicates"), "unexpected error: {err}");
}

#[test]
fn non_http_url_refuses_boot() {
    let err = run_config(&[
        "--mcp-servers-json",
        r#"[{"id":"a","url":"file:///tmp/x"}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("http"), "unexpected error: {err}");
}

#[test]
fn unknown_protocol_version_refuses_boot() {
    let err = run_config(&[
        "--mcp-servers-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","protocolVersion":"1999-01-01"}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("protocolVersion"), "unexpected error: {err}");
}

#[test]
fn token_and_auth_together_refuse_boot() {
    let err = run_config(&[
        "--mcp-servers-json",
        r#"[{"id":"a","url":"https://mcp.example.com/mcp","tokenEnv":"TOK","auth":{"method":"client-secret-basic","clientId":"c","secretEnv":"S","expectedIssuer":"https://idp.example.com"}}]"#,
    ])
    .unwrap_err();
    assert!(err.contains("tokenEnv"), "unexpected error: {err}");
}
