//! Operator knobs: flag > env > default, the intake key registry, the derived
//! backlog ceiling, and the boot refusals for `tessera run`.

use std::process::Command;

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};
use tessera::config::{
    DEV_REDIS_URI, IntakeKey, RunConfig, intake_max_backlog_default, parse_intake_keys,
};
use tessera::envelope::InferenceRoute;

fn run_config(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec!["tessera", "run"];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Sub::Run(run) = cli.command else {
        panic!("not run")
    };
    RunConfig::from_args(&run).map_err(|e| e.to_string())
}

const KEYS: &str = r#"[{"name":"local","key":"change-me-intake-key"}]"#;
const QUEUE: &str = "http://localhost:4566/000000000000/tessera-envelopes";

#[test]
fn keys_parse_with_actor_defaulting_to_false() {
    let keys = parse_intake_keys(
        "INTAKE_KEYS_JSON",
        Some(r#"[{"name":"a","key":"k1"},{"name":"b","key":"k2","actor":true}]"#),
    )
    .unwrap();
    assert_eq!(
        keys,
        vec![
            IntakeKey {
                name: "a".into(),
                key: "k1".into(),
                actor: false
            },
            IntakeKey {
                name: "b".into(),
                key: "k2".into(),
                actor: true
            },
        ]
    );
}

#[test]
fn malformed_key_registries_refuse_with_the_offending_path() {
    let o = "INTAKE_KEYS_JSON";
    let cases = [
        (
            None,
            "missing required configuration: INTAKE_KEYS_JSON".to_string(),
        ),
        (
            Some(""),
            "missing required configuration: INTAKE_KEYS_JSON".to_string(),
        ),
        (
            Some("{"),
            format!("invalid configuration: {o} is not valid JSON"),
        ),
        (
            Some(r#"{"name":"a"}"#),
            format!("invalid configuration: {o} must be a JSON array of key entries"),
        ),
        (
            Some("[]"),
            format!("invalid configuration: {o} must contain at least one key entry"),
        ),
        (
            Some("[1]"),
            format!("invalid configuration: {o}[0] must be an object"),
        ),
        (
            Some(r#"[{"name":"a","key":"k","x":1,"y":2}]"#),
            format!("invalid configuration: {o}[0] has unknown key(s): x, y"),
        ),
        (
            Some(r#"[{"name":"","key":"k"}]"#),
            format!("invalid configuration: {o}[0].name must be a non-empty string"),
        ),
        (
            Some(r#"[{"name":"a","key":7}]"#),
            format!("invalid configuration: {o}[0].key must be a non-empty string"),
        ),
        (
            Some(r#"[{"name":"a","key":"k","actor":"yes"}]"#),
            format!("invalid configuration: {o}[0].actor must be a boolean"),
        ),
        (
            Some(r#"[{"name":"a","key":"k1"},{"name":"a","key":"k2"}]"#),
            format!(
                "invalid configuration: {o}[1].name ('a') duplicates {o}[0].name — key names must be unique"
            ),
        ),
        (
            Some(r#"[{"name":"a","key":"k"},{"name":"b","key":"k"}]"#),
            format!(
                "invalid configuration: {o}[1].key duplicates {o}[0].key — key values must be unique"
            ),
        ),
    ];
    for (raw, want) in cases {
        let err = parse_intake_keys(o, raw).unwrap_err().to_string();
        assert!(err.starts_with(&want), "{raw:?}: {err}");
    }
}

#[test]
fn the_backlog_default_is_half_the_stale_budget_depth() {
    assert_eq!(intake_max_backlog_default(4, 120_000), 16);
    assert_eq!(intake_max_backlog_default(128, 120_000), 512);
    assert_eq!(intake_max_backlog_default(1, 1_000), 1);
}

#[test]
fn run_defaults_apply_when_neither_flag_nor_env_is_set() {
    let config = run_config(&["--keys-json", KEYS, "--sqs-queue-url", QUEUE]).unwrap();
    assert_eq!(config.intake.port, 8090);
    assert_eq!(config.intake.body_warn_bytes, 1_048_576);
    assert_eq!(config.intake.seen_ttl_seconds, 3600);
    assert_eq!(config.intake.max_backlog, 16);
    assert_eq!(config.redis.uri, DEV_REDIS_URI);
    assert_eq!(config.redis.key_prefix, "tessera:");
    assert_eq!(config.sqs.queue_url, QUEUE);
    assert_eq!(config.sqs.claim_bucket, None);
    assert_eq!(
        config.inference.default_route,
        vec![InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017"
        )]
    );
}

#[test]
fn the_backlog_derives_from_the_drain_tier_unless_set_explicitly() {
    let derived = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--worker-concurrency",
        "128",
    ])
    .unwrap();
    assert_eq!(derived.intake.max_backlog, 512);
    let explicit = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--worker-concurrency",
        "128",
        "--max-backlog",
        "3",
    ])
    .unwrap();
    assert_eq!(explicit.intake.max_backlog, 3);
}

#[test]
fn inference_routing_overrides_the_openrouter_model_default() {
    let config = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--openrouter-model",
        "a/b",
    ])
    .unwrap();
    assert_eq!(
        config.inference.default_route,
        vec![InferenceRoute::openrouter("a/b")]
    );
    let config = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--inference-routing",
        r#"[{"service":"openrouter","model":"c/d"}]"#,
    ])
    .unwrap();
    assert_eq!(
        config.inference.default_route,
        vec![InferenceRoute::openrouter("c/d")]
    );
    let err = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--inference-routing",
        "[]",
    ])
    .unwrap_err();
    assert!(
        err.contains("INFERENCE_ROUTING must be a non-empty JSON array of inference routes"),
        "{err}"
    );
}

#[test]
fn run_refuses_bad_queue_and_bucket_settings() {
    let err = run_config(&["--keys-json", KEYS]).unwrap_err();
    assert!(
        err.contains("missing required configuration: SQS_QUEUE_URL"),
        "{err}"
    );
    let err = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        "http://sqs.example/000/q",
    ])
    .unwrap_err();
    assert!(
        err.contains("SQS_QUEUE_URL must be https (loopback http allowed)"),
        "{err}"
    );
    let err = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--sqs-claim-bucket",
        "s3://bucket",
    ])
    .unwrap_err();
    assert!(
        err.contains("SQS_CLAIM_BUCKET must be a bucket name"),
        "{err}"
    );
    let err = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--seen-ttl-seconds",
        "0",
    ])
    .unwrap_err();
    assert!(
        err.contains("INTAKE_SEEN_TTL_SECONDS must be at least 1"),
        "{err}"
    );
    let err = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--max-backlog",
        "0",
    ])
    .unwrap_err();
    assert!(
        err.contains("INTAKE_MAX_BACKLOG must be at least 1"),
        "{err}"
    );
}

#[test]
fn run_refuses_drain_tier_values_the_backlog_cannot_derive_from() {
    let err = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--worker-concurrency",
        "0",
    ])
    .unwrap_err();
    assert!(
        err.contains("WORKER_CONCURRENCY must be at least 1"),
        "{err}"
    );
    let err = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--stale-envelope-ms",
        "35000",
    ])
    .unwrap_err();
    assert!(
        err.contains("STALE_ENVELOPE_MS must be greater than 35000"),
        "{err}"
    );
    let ok = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--stale-envelope-ms",
        "35001",
    ]);
    assert!(ok.is_ok(), "{:?}", ok.err());
}

fn tessera_run(env: &[(&str, &str)], args: &[&str]) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tessera"));
    command.arg("run").args(args);
    for key in [
        "INTAKE_KEYS_JSON",
        "INTAKE_PORT",
        "SQS_QUEUE_URL",
        "SQS_CLAIM_BUCKET",
        "SQS_ENDPOINT_URL",
        "INTAKE_MAX_BACKLOG",
        "REDIS_URI",
    ] {
        command.env_remove(key);
    }
    command.envs(env.iter().copied());
    command.output().expect("spawn tessera")
}

#[test]
fn a_flag_beats_the_environment() {
    let out = tessera_run(&[("INTAKE_KEYS_JSON", "not json")], &["--keys-json", KEYS]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("missing required configuration: SQS_QUEUE_URL"),
        "{stderr}"
    );
}

#[test]
fn the_environment_beats_the_default() {
    let out = tessera_run(&[("INTAKE_KEYS_JSON", "not json")], &[]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("INTAKE_KEYS_JSON is not valid JSON"),
        "{stderr}"
    );
    let out = tessera_run(&[("INTAKE_PORT", "eighty")], &[]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--port"), "{stderr}");
}

#[test]
fn run_without_keys_refuses_to_boot() {
    let out = tessera_run(&[("SQS_QUEUE_URL", QUEUE)], &[]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("missing required configuration: INTAKE_KEYS_JSON"),
        "{stderr}"
    );
}
