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
fn help_lists_run() {
    let out = tessera(&["--help"]);
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    assert!(help.contains("run"), "help lacks `run`:\n{help}");
    assert!(
        !help.contains("simulate"),
        "help unexpectedly lists `simulate`:\n{help}"
    );
}

#[test]
fn run_subcommand_parses() {
    assert!(matches!(
        Cli::try_parse_from(["tessera", "run"]).unwrap().command,
        Sub::Run(_)
    ));
}

#[test]
fn a_bare_invocation_is_rejected() {
    assert!(Cli::try_parse_from(["tessera"]).is_err());
    let out = tessera(&[]);
    assert!(!out.status.success());
}

#[test]
fn an_unknown_subcommand_is_rejected() {
    assert!(Cli::try_parse_from(["tessera", "serve"]).is_err());
    assert!(Cli::try_parse_from(["tessera", "simulate"]).is_err());
}
