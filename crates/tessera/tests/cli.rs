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
        Sub::Postprocess(_)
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
fn postprocess_help_lists_the_consumer_flags() {
    let out = tessera(&["postprocess", "--help"]);
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    for flag in [
        "--postprocess-queue-url",
        "--postprocess-workers",
        "--postprocess-compact-inference-routing",
        "--postprocess-compact-sink-url",
        "--postprocess-compact-keep-messages",
        "--postprocess-compact-token-threshold",
        "--postprocess-compact-message-threshold",
        "--postprocess-compact-summary-target-tokens",
    ] {
        assert!(
            help.contains(flag),
            "postprocess --help lacks `{flag}`:\n{help}"
        );
    }
}

#[test]
fn postprocess_without_a_queue_url_refuses_loudly() {
    let out = tessera(&["postprocess"]);
    assert!(!out.status.success(), "`postprocess` exited zero");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("POSTPROCESS_QUEUE_URL"),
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

fn simulate_args(argv: &[&str]) -> tessera::cli::SimulateArgs {
    let mut full = vec!["tessera"];
    full.extend_from_slice(argv);
    match Cli::try_parse_from(full).expect("simulate parses").command {
        Sub::Simulate(args) => *args,
        _ => panic!("not simulate"),
    }
}

#[test]
fn simulate_generation_flags_default_and_validate_at_the_boundary() {
    let args = simulate_args(&["simulate", "--message", "hi"]);
    assert_eq!(args.effort, None, "effort stays unset: the daemon defaults");
    assert_eq!(
        args.temperature, None,
        "temperature stays unset: the wire omits it"
    );
    assert_eq!(
        args.max_output_tokens, None,
        "output tokens stay unset: the wire omits them"
    );
    // Edges of the valid ranges parse.
    assert_eq!(
        simulate_args(&["simulate", "--message", "hi", "--temperature", "0"]).temperature,
        Some(0.0)
    );
    assert_eq!(
        simulate_args(&["simulate", "--message", "hi", "--temperature", "2"]).temperature,
        Some(2.0)
    );
    assert_eq!(
        simulate_args(&["simulate", "--message", "hi", "--max-output-tokens", "1"])
            .max_output_tokens,
        Some(1)
    );
    // Outside 0-2, non-finite, or below 1 token the boundary refuses.
    for argv in [
        vec!["simulate", "--message", "hi", "--temperature", "2.5"],
        vec!["simulate", "--message", "hi", "--temperature", "-0.1"],
        vec!["simulate", "--message", "hi", "--temperature", "NaN"],
        vec!["simulate", "--message", "hi", "--temperature", "inf"],
        vec!["simulate", "--message", "hi", "--max-output-tokens", "0"],
    ] {
        let mut full = vec!["tessera"];
        full.extend_from_slice(&argv);
        assert!(
            Cli::try_parse_from(full).is_err(),
            "the boundary refuses {argv:?}"
        );
    }
}
#[test]
fn simulate_fetch_prompt_and_inference_flags_parse() {
    let args = simulate_args(&["simulate", "--message", "hi"]);
    assert!(!args.fetch_off, "fetch stays bound unless opted out");
    assert!(args.dynamic_prompt.is_none());
    assert!(args.inference_json.is_none());
    let args = simulate_args(&["simulate", "--message", "hi", "--fetch-off"]);
    assert!(args.fetch_off);
    let args = simulate_args(&[
        "simulate",
        "--message",
        "hi",
        "--dynamic-prompt",
        "short-form",
    ]);
    assert_eq!(args.dynamic_prompt.as_deref(), Some("short-form"));
    let args = simulate_args(&[
        "simulate",
        "--message",
        "hi",
        "--inference-json",
        r#"[{"service":"openrouter","model":"mock/direct"}]"#,
    ]);
    assert!(args.inference_json.is_some());
}
