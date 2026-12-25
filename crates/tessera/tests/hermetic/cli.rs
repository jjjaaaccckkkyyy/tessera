use std::process::Command;

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};

fn tessera(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_tessera"))
        .args(args)
        .env("TESSERA_NO_DOTENV", "1")
        .env_remove("TESSERA_ENV_FILE")
        .output()
        .expect("spawn tessera")
}

#[test]
fn help_lists_role_subcommands_and_not_run() {
    let out = tessera(&["--help"]);
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    for sub in ["http", "mcp", "internal-mcp", "worker"] {
        assert!(help.contains(sub), "help lacks `{sub}`:\n{help}");
    }
    assert!(
        !help.lines().any(|line| {
            let trimmed = line.trim_start();
            trimmed == "run" || trimmed.starts_with("run ")
        }),
        "help unexpectedly lists `run`:\n{help}"
    );
    assert!(
        !help.contains("simulate"),
        "help unexpectedly lists `simulate`:\n{help}"
    );
}

#[test]
fn role_subcommands_parse_with_required_flags() {
    let http = Cli::try_parse_from([
        "tessera",
        "http",
        "--auth-config-file",
        "/tmp/tessera-auth.json",
    ])
    .unwrap();
    assert!(matches!(http.command, Sub::Http(_)));
    assert_eq!(http.command.name(), "http");

    let mcp = Cli::try_parse_from([
        "tessera",
        "mcp",
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/tessera-envelopes",
    ])
    .unwrap();
    assert!(matches!(mcp.command, Sub::Mcp(_)));
    assert_eq!(mcp.command.name(), "mcp");

    let internal_mcp = Cli::try_parse_from([
        "tessera",
        "internal-mcp",
        "--oauth-issuer-url",
        "http://localhost:18090",
    ])
    .unwrap();
    assert!(matches!(internal_mcp.command, Sub::InternalMcp(_)));
    assert_eq!(internal_mcp.command.name(), "internal-mcp");

    let worker = Cli::try_parse_from([
        "tessera",
        "worker",
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/tessera-envelopes",
    ])
    .unwrap();
    assert!(matches!(worker.command, Sub::Worker(_)));
    assert_eq!(worker.command.name(), "worker");
}

#[test]
fn a_bare_invocation_is_rejected() {
    assert!(Cli::try_parse_from(["tessera"]).is_err());
    let out = tessera(&[]);
    assert!(!out.status.success());
}

#[test]
fn an_unknown_subcommand_is_rejected() {
    assert!(Cli::try_parse_from(["tessera", "run"]).is_err());
    assert!(Cli::try_parse_from(["tessera", "serve"]).is_err());
    assert!(Cli::try_parse_from(["tessera", "simulate"]).is_err());
}
