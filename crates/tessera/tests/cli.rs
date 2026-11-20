use std::process::Command;

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};

fn tessera(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_tessera"))
        .args(args)
        .output()
        .expect("spawn tessera")
}

#[test]
fn help_lists_run_postprocess_and_simulate() {
    let out = tessera(&["--help"]);
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    for command in ["run", "postprocess", "simulate"] {
        assert!(help.contains(command), "help lacks `{command}`:\n{help}");
    }
}

#[test]
fn each_subcommand_parses() {
    assert!(matches!(
        Cli::try_parse_from(["tessera", "run"]).unwrap().command,
        Sub::Run
    ));
    assert!(matches!(
        Cli::try_parse_from(["tessera", "postprocess"])
            .unwrap()
            .command,
        Sub::Postprocess
    ));
    assert!(matches!(
        Cli::try_parse_from(["tessera", "simulate"])
            .unwrap()
            .command,
        Sub::Simulate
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
}

#[test]
fn unimplemented_commands_refuse_loudly_with_a_nonzero_exit() {
    for command in ["run", "postprocess", "simulate"] {
        let out = tessera(&[command]);
        assert!(!out.status.success(), "`{command}` exited zero");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(command) && stderr.contains("not implemented"),
            "`{command}` stderr: {stderr}"
        );
    }
}
