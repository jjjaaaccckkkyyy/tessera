//! T4 config: generation operator knobs — defaults, env/flag precedence is
//! covered by the main config suite; this pins the new ceilings and their
//! boot refusals.

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};
use tessera::config::RunConfig;
use tessera::generation::Effort;

fn run_config(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec![
        "tessera",
        "run",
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

const KEYS: &str = r#"[{"name":"local","key":"change-me-intake-key"}]"#;
const QUEUE: &str = "http://localhost:4566/000000000000/tessera-envelopes";

fn valid() -> Vec<String> {
    vec![
        "--keys-json".into(),
        KEYS.into(),
        "--envelope-queue-url".into(),
        QUEUE.into(),
    ]
}

fn with(extra: &[&str]) -> Vec<String> {
    let mut args: Vec<String> = valid();
    args.extend(extra.iter().map(|s| (*s).to_owned()));
    args
}

#[test]
fn generation_defaults_match_the_source_tier() {
    let args = with(&[]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let config = run_config(&args).unwrap();
    assert_eq!(config.inference.effort_default, Effort::High);
    assert_eq!(config.inference.effort_max, Effort::Max);
    assert_eq!(config.inference.max_output_tokens, 3500);
    assert_eq!(config.inference.temperature, 0.9);
    assert_eq!(config.inference.timeout_ms, 60_000);
    assert_eq!(config.inference.idle_timeout_ms, 35_000);
    assert_eq!(config.inference.recursion_limit, None);
    let resolved = config
        .inference
        .generation_config(config.worker.generation_total_ceiling_ms);
    assert_eq!(resolved.total_ceiling_ms, 115_000);
    assert_eq!(resolved.recursion_limit, None);
    assert!(resolved.has_openrouter_key);
}

#[test]
fn an_explicit_effort_vocab_parses() {
    let args = with(&["--generation-effort-default", "low"]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let config = run_config(&args).unwrap();
    assert_eq!(config.inference.effort_default, Effort::Low);
}

#[test]
fn an_explicit_recursion_ceiling_parses() {
    let args = with(&["--generation-graph-step-ceiling", "25"]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let config = run_config(&args).unwrap();
    assert_eq!(config.inference.recursion_limit, Some(25));
}

#[test]
fn generation_knobs_refuse_out_of_band_values() {
    for (flag, value, fragment) in [
        (
            "--generation-total-timeout-default-ms",
            "50",
            "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS must be at least 100",
        ),
        (
            "--generation-total-timeout-default-ms",
            "115000",
            "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS (115000) must be below GENERATION_TOTAL_TIMEOUT_CEILING_MS",
        ),
        (
            "--generation-stream-idle-timeout-ms",
            "50",
            "GENERATION_STREAM_IDLE_TIMEOUT_MS must be at least 100",
        ),
        (
            "--generation-max-output-tokens",
            "0",
            "GENERATION_MAX_OUTPUT_TOKENS must be at least 1",
        ),
        (
            "--generation-temperature",
            "2.5",
            "GENERATION_TEMPERATURE must be between 0 and 2",
        ),
        (
            "--generation-temperature",
            "nan",
            "GENERATION_TEMPERATURE must be between 0 and 2",
        ),
        (
            "--generation-graph-step-ceiling",
            "16",
            "GENERATION_GRAPH_STEP_CEILING (16) must cover the fixed graph recursion floor (17)",
        ),
    ] {
        let args = with(&[flag, value]);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let err = run_config(&args).unwrap_err();
        assert!(err.contains(fragment), "{flag}={value}: {err}");
    }
}
