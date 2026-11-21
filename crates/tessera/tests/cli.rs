mod support;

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
        Sub::Run(_)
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
        Sub::Simulate(_)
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
    let out = tessera(&["postprocess"]);
    assert!(!out.status.success(), "`postprocess` exited zero");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("postprocess") && stderr.contains("not implemented"),
        "`postprocess` stderr: {stderr}"
    );
}

fn simulate_env(server: &support::mock_openai::MockServer) -> Vec<(String, String)> {
    vec![
        ("OPENROUTER_API_KEY".into(), "sk-or-simulate".into()),
        ("OPENROUTER_BASE_URL".into(), server.base_url.clone()),
    ]
}

async fn tessera_with_env(
    args: &[&str],
    env: &[(String, String)],
    stdin: Option<&[u8]>,
) -> std::process::Output {
    use tokio::io::AsyncWriteExt as _;
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_tessera"))
        .args(args)
        .envs(env.iter().cloned())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn tessera");
    if let Some(input) = stdin {
        child
            .stdin
            .take()
            .expect("stdin")
            .write_all(input)
            .await
            .expect("write stdin");
    }
    child.wait_with_output().await.expect("wait for tessera")
}

#[tokio::test]
async fn simulate_one_shot_delivers_through_the_real_intake_with_a_loopback_outlet() {
    let server = support::mock_openai::start().await;
    let env = simulate_env(&server);
    let out = tessera_with_env(
        &[
            "simulate",
            "--message",
            "hello there",
            "--model",
            "mock/direct",
        ],
        &env,
        None,
    )
    .await;
    assert!(out.status.success(), "exit 0 on delivery: {out:?}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("Hello world"),
        "the loopback outlet prints the reply: {stdout}"
    );
}

#[tokio::test]
async fn simulate_one_shot_exits_nonzero_when_generation_fails() {
    let server = support::mock_openai::start().await;
    let env = simulate_env(&server);
    let out = tessera_with_env(
        &[
            "simulate",
            "--message",
            "hello there",
            "--model",
            "mock/empty-reply",
        ],
        &env,
        None,
    )
    .await;
    assert!(!out.status.success(), "nonzero on failure: {out:?}");
}

#[tokio::test]
async fn simulate_interactive_runs_each_line_and_quits_on_eof() {
    let server = support::mock_openai::start().await;
    let env = simulate_env(&server);
    let out = tessera_with_env(
        &["simulate", "--interactive", "--model", "mock/direct"],
        &env,
        Some(b"first line\nsecond line\n"),
    )
    .await;
    assert!(out.status.success(), "exit 0 on clean session: {out:?}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        stdout.matches("Hello world").count(),
        2,
        "one reply per line: {stdout}"
    );
}

#[tokio::test]
async fn simulate_without_a_key_refuses_loudly() {
    let out = Command::new(env!("CARGO_BIN_EXE_tessera"))
        .args(["simulate", "--message", "hello"])
        .env_remove("OPENROUTER_API_KEY")
        .output()
        .expect("spawn tessera");
    assert!(!out.status.success(), "no key exits nonzero: {out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("OPENROUTER_API_KEY"),
        "names the missing key: {stderr}"
    );
}
