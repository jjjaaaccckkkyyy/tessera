//! Operator knobs: flag > env > default, the intake key registry, the derived
//! backlog ceiling, and the boot refusals for `tessera run`.

use std::process::Command;
use std::time::Duration;

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};
use tessera::config::{
    DEV_REDIS_URI, IntakeKey, RunConfig, heartbeat_stop_bound_ms, intake_max_backlog_default,
    parse_intake_keys,
};
use tessera::envelope::InferenceRoute;

fn run_config_raw(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec!["tessera", "run"];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Sub::Run(run) = cli.command else {
        panic!("not run")
    };
    RunConfig::from_args(&run).map_err(|e| e.to_string())
}

/// With a valid configured Outlet, so other refusals can be reached.
fn run_config(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec![
        "--callback-url",
        CALLBACK,
        "--callback-secret",
        CALLBACK_SECRET,
        "--openrouter-api-key",
        "test-openrouter-key",
    ];
    argv.extend_from_slice(args);
    run_config_raw(&argv)
}

const KEYS: &str = r#"[{"name":"local","key":"change-me-intake-key"}]"#;
const QUEUE: &str = "http://localhost:4566/000000000000/tessera-envelopes";
const CALLBACK: &str = "http://127.0.0.1:9/cb";
const CALLBACK_SECRET: &str = "callback-secret-0123456789";

#[test]
fn outlet_and_drain_defaults_apply() {
    let config = run_config(&["--keys-json", KEYS, "--sqs-queue-url", QUEUE]).unwrap();
    assert_eq!(config.outlet.callback_url, CALLBACK);
    assert_eq!(config.outlet.callback_secret, CALLBACK_SECRET);
    assert_eq!(config.outlet.attempts, 3);
    assert_eq!(config.outlet.attempt_timeout, Duration::from_millis(5_000));
    assert_eq!(config.outlet.backoff_base, Duration::from_millis(1_000));
    assert_eq!(config.worker.settled_ttl_seconds, 300);
    assert_eq!(config.worker.generation_total_ceiling_ms, 115_000);
    // 115000 + (3 × 5000 + 1000 × (2² − 1)) + 5000
    assert_eq!(config.worker.hold_deadline_ms, 138_000);
    assert_eq!(config.worker.shutdown_grace_ms, 138_000);
    assert_eq!(heartbeat_stop_bound_ms(115_000, &config.outlet), 138_000);
    assert!(!format!("{:?}", config.outlet).contains(CALLBACK_SECRET));
}

#[test]
fn run_refuses_boot_without_an_inference_key() {
    let err = run_config_raw(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--callback-url",
        CALLBACK,
        "--callback-secret",
        CALLBACK_SECRET,
    ])
    .unwrap_err();
    assert!(
        err.contains(
            "missing required configuration: OPENROUTER_API_KEY is required by the inference policy"
        ),
        "{err}"
    );
}

#[test]
fn run_refuses_a_missing_or_malformed_outlet() {
    let base = ["--keys-json", KEYS, "--sqs-queue-url", QUEUE];
    let err = run_config_raw(&base).unwrap_err();
    assert!(
        err.contains("missing required configuration: CALLBACK_URL"),
        "{err}"
    );
    let mut args = base.to_vec();
    args.extend([
        "--callback-url",
        "ftp://example/cb",
        "--callback-secret",
        CALLBACK_SECRET,
    ]);
    let err = run_config_raw(&args).unwrap_err();
    assert!(err.contains("CALLBACK_URL must be an http(s) URL"), "{err}");
    let mut args = base.to_vec();
    args.extend(["--callback-url", CALLBACK]);
    let err = run_config_raw(&args).unwrap_err();
    assert!(
        err.contains("missing required configuration: CALLBACK_SECRET"),
        "{err}"
    );
    let mut args = base.to_vec();
    args.extend([
        "--callback-url",
        CALLBACK,
        "--callback-secret",
        "fifteen-chars-x",
    ]);
    let err = run_config_raw(&args).unwrap_err();
    assert!(
        err.contains("CALLBACK_SECRET must be at least 16 characters"),
        "{err}"
    );

    let refusals = [
        (
            ["--callback-attempts", "0"],
            "CALLBACK_ATTEMPTS must be between 1 and 10",
        ),
        (
            ["--callback-attempts", "11"],
            "CALLBACK_ATTEMPTS must be between 1 and 10",
        ),
        (
            ["--callback-timeout-ms", "99"],
            "CALLBACK_TIMEOUT_MS must be at least 100",
        ),
        (
            ["--retry-backoff-base-ms", "9"],
            "RETRY_BACKOFF_BASE_MS must be at least 10",
        ),
        (
            ["--steering-settled-ttl-seconds", "0"],
            "STEERING_SETTLED_TTL_SECONDS must be at least 1",
        ),
        (
            ["--generation-total-ceiling-ms", "999"],
            "GENERATION_TOTAL_CEILING_MS must be at least 1000",
        ),
        (
            ["--shutdown-grace-ms", "137999"],
            "SHUTDOWN_GRACE_MS (137999) must be at least the heartbeat hold's stop bound (138000",
        ),
    ];
    for (flags, want) in refusals {
        let mut args = base.to_vec();
        args.extend(flags);
        let err = run_config(&args).unwrap_err();
        assert!(err.contains(want), "{flags:?}: {err}");
    }
    let mut args = base.to_vec();
    args.extend(["--shutdown-grace-ms", "200000"]);
    let config = run_config(&args).unwrap();
    assert_eq!(config.worker.shutdown_grace_ms, 200_000);
    // Ten attempts widen the ladder: 115000 + 10 × 5000 + 1000 × (2⁹ − 1) + 5000.
    let mut args = base.to_vec();
    args.extend(["--callback-attempts", "10"]);
    let config = run_config(&args).unwrap();
    assert_eq!(config.worker.hold_deadline_ms, 681_000);
    assert_eq!(config.worker.shutdown_grace_ms, 681_000);
}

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
        "CALLBACK_URL",
        "CALLBACK_SECRET",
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

#[test]
fn context_and_task_knob_defaults_apply() {
    let config = run_config(&["--keys-json", KEYS, "--sqs-queue-url", QUEUE]).unwrap();
    assert_eq!(config.worker.context_idle_ttl_seconds, 2_592_000);
    assert_eq!(config.worker.task_register_min_turns, 3);
    assert_eq!(config.worker.task_description_max_bytes, 512);
    assert_eq!(config.worker.task_entry_ttl_seconds, 160);
    assert_eq!(config.worker.task_list_max, 10);
}

#[test]
fn task_entry_ttl_floor_clamps_to_the_generation_ceiling() {
    let base = ["--keys-json", KEYS, "--sqs-queue-url", QUEUE];
    let floor = |args: &[&str]| {
        let mut full: Vec<&str> = base.to_vec();
        full.extend_from_slice(args);
        run_config(&full).unwrap().worker.task_entry_ttl_seconds
    };
    // Default ceiling 115000 -> ceil(115) + 45 = 160.
    assert_eq!(floor(&[]), 160);
    // An explicit value under the floor clamps up; above wins.
    assert_eq!(floor(&["--task-entry-ttl-seconds", "60"]), 160);
    assert_eq!(floor(&["--task-entry-ttl-seconds", "600"]), 600);
    // A tighter ceiling lowers the floor (timeout stays under the ceiling).
    assert_eq!(
        floor(&[
            "--generation-total-ceiling-ms",
            "60000",
            "--generation-timeout-ms",
            "30000",
            "--task-entry-ttl-seconds",
            "60"
        ]),
        105
    );
}

#[test]
fn zero_knobs_refuse_with_the_env_name() {
    for (flag, env) in [
        ("--context-idle-ttl-seconds", "CONTEXT_IDLE_TTL_SECONDS"),
        ("--task-register-min-turns", "TASK_REGISTER_MIN_TURNS"),
        ("--task-description-max-bytes", "TASK_DESCRIPTION_MAX_BYTES"),
        ("--task-entry-ttl-seconds", "TASK_ENTRY_TTL_SECONDS"),
        ("--task-list-max", "TASK_LIST_MAX"),
    ] {
        let error = run_config(&["--keys-json", KEYS, "--sqs-queue-url", QUEUE, flag, "0"])
            .expect_err(&format!("{env} of 0 must refuse"));
        assert!(
            error.contains(&format!("{env} must be at least 1")),
            "{error}"
        );
    }
}

#[test]
fn langfuse_stays_off_without_the_key_pair_and_resolves_defaults() {
    let config = run_config(&["--keys-json", KEYS, "--sqs-queue-url", QUEUE]).unwrap();
    assert!(config.langfuse.credentials.is_none());
    assert!(!config.langfuse.tracing_enabled());
    assert!(config.langfuse.mask_ambient);
    assert_eq!(config.langfuse.core_name, "tessera-core");
    assert_eq!(config.langfuse.prompt_label, "production");
    assert_eq!(config.langfuse.fetch_budget, Duration::from_millis(5_000));
}

#[test]
fn langfuse_serving_knobs_need_the_key_pair() {
    let base = [
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--langfuse-public-key",
        "pk-test",
    ];
    let err = run_config(&base).unwrap_err();
    assert!(
        err.contains("LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY must be set together"),
        "{err}"
    );
    let named = [
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--langfuse-prompt-name",
        "custom-core",
    ];
    let err = run_config(&named).unwrap_err();
    assert!(
        err.contains("LANGFUSE_PROMPT_NAME requires LANGFUSE_PUBLIC_KEY"),
        "{err}"
    );
}

#[test]
fn langfuse_resolves_names_label_mask_and_budget_with_the_pair() {
    let config = run_config(&[
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--langfuse-public-key",
        "pk-test",
        "--langfuse-secret-key",
        "sk-test",
        "--langfuse-prompt-name",
        "custom-core",
        "--langfuse-prompt-label",
        "staging",
        "--langfuse-mask-ambient",
        "off",
        "--prompt-fetch-budget-ms",
        "500",
    ])
    .unwrap();
    assert!(config.langfuse.tracing_enabled());
    assert_eq!(config.langfuse.core_name, "custom-core");
    assert_eq!(config.langfuse.prompt_label, "staging");
    assert!(!config.langfuse.mask_ambient);
    assert_eq!(config.langfuse.fetch_budget, Duration::from_millis(500));
    assert!(
        !format!("{:?}", config.langfuse).contains("sk-test"),
        "the secret never renders in Debug"
    );
}

#[test]
fn langfuse_refuses_a_bad_base_url_and_a_bad_mask() {
    let base = [
        "--keys-json",
        KEYS,
        "--sqs-queue-url",
        QUEUE,
        "--langfuse-public-key",
        "pk-test",
        "--langfuse-secret-key",
        "sk-test",
    ];
    let mut bad_url: Vec<&str> = base.to_vec();
    bad_url.extend(["--langfuse-base-url", "not a url"]);
    let err = run_config(&bad_url).unwrap_err();
    assert!(err.contains("LANGFUSE_BASE_URL must be a URL"), "{err}");
    let mut bad_mask: Vec<&str> = base.to_vec();
    bad_mask.extend(["--langfuse-mask-ambient", "sometimes"]);
    let err = run_config(&bad_mask).unwrap_err();
    assert!(
        err.contains("LANGFUSE_MASK_AMBIENT must be on or off"),
        "{err}"
    );
}

#[test]
fn report_plan_defaults_on_and_parses_off() {
    let base = ["--keys-json", KEYS, "--sqs-queue-url", QUEUE];
    let config = run_config(&base).unwrap();
    assert!(
        config.outlet.report_plan_enabled,
        "working lines default on"
    );
    let mut off = base.to_vec();
    off.extend(["--report-plan-enabled", "off"]);
    assert!(!run_config(&off).unwrap().outlet.report_plan_enabled);
    let mut bad = base.to_vec();
    bad.extend(["--report-plan-enabled", "maybe"]);
    let err = run_config(&bad).unwrap_err();
    assert!(err.contains("REPORT_PLAN_ENABLED must be"), "{err}");
}
