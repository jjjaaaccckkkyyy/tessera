//! Operator knobs: flag > env > default, auth config path and context table,
//! derived backlog ceiling, and boot refusals for `tessera run`.

use std::process::Command;
use std::time::Duration;

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};
use tessera::config::{
    DEFAULT_CONTEXT_TABLE_NAME, DEV_REDIS_URI, RunConfig, heartbeat_stop_bound_ms,
    intake_max_backlog_default,
};
use tessera::envelope::InferenceRoute;

fn run_config_raw(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec!["tessera", "run"];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Sub::Run(run) = cli.command;
    RunConfig::from_args(&run).map_err(|e| e.to_string())
}

/// With an OpenRouter key so other boot refusals can be reached.
fn run_config(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec!["--openrouter-api-key", "test-openrouter-key"];
    argv.extend_from_slice(args);
    run_config_raw(&argv)
}

const AUTH_CONFIG: &str = "/tmp/tessera-auth.json";
const QUEUE: &str = "http://localhost:4566/000000000000/tessera-envelopes";

#[test]
fn outlet_and_drain_defaults_apply() {
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ])
    .unwrap();
    assert!(config.outlet.callback_url.is_empty());
    assert!(config.outlet.callback_secret.is_empty());
    assert_eq!(config.outlet.attempts, 3);
    assert_eq!(config.outlet.attempt_timeout, Duration::from_millis(5_000));
    assert_eq!(config.outlet.backoff_base, Duration::from_millis(1_000));
    assert_eq!(config.auth_config_file, AUTH_CONFIG);
    assert_eq!(config.context_table, DEFAULT_CONTEXT_TABLE_NAME);
    assert_eq!(config.worker.record_ttl_seconds, 3600);
    assert_eq!(config.worker.generation_total_ceiling_ms, 115_000);
    // 115000 + (3 × 5000 + 1000 × (2² − 1)) + 5000
    assert_eq!(config.worker.hold_deadline_ms, 138_000);
    assert_eq!(config.worker.shutdown_grace_ms, 138_000);
    assert_eq!(heartbeat_stop_bound_ms(115_000, &config.outlet), 138_000);
}

#[test]
fn an_isoquant_default_policy_refuses_boot_without_its_key() {
    // The dev shell exports ISOQUANT_API_KEY; drop it so boot sees no key.
    // No other test reads the ambient variable: every other Isoquant case
    // passes an explicit flag, which wins over env.
    unsafe { std::env::remove_var("ISOQUANT_API_KEY") };
    let err = run_config_raw(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--generation-inference-routing",
        r#"[{"service":"isoquant","model":"glm-5.3-flash"}]"#,
        "--openrouter-api-key",
        "test-openrouter-key",
    ])
    .unwrap_err();
    assert!(
        err.contains(
            "missing required configuration: isoquantApiKey (ISOQUANT_API_KEY is required by the inference policy)"
        ),
        "{err}"
    );
}

#[test]
fn isoquant_pricing_merges_explicit_entries_over_the_builtins() {
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--isoquant-api-key",
        "test-isoquant-key",
        "--isoquant-pricing",
        r#"{"glm-5.3-flash":{"inputUsdPerMillion":1.0,"outputUsdPerMillion":2.0}}"#,
    ])
    .unwrap();
    let pricing = &config.inference.isoquant_pricing;
    assert_eq!(pricing["glm-5.3-flash"].input_usd_per_million, 1.0);
    assert_eq!(
        pricing["glm-5.3-flash"].cached_input_usd_per_million, None,
        "an explicit entry replaces its whole row, like the source spread"
    );
    assert_eq!(
        pricing["deepseek-v4.1-flash-1017-fast"].output_usd_per_million,
        0.37
    );
    assert_eq!(
        config.inference.isoquant_base_url,
        "https://api.isoquant.ai/v1"
    );
}

#[test]
fn isoquant_pricing_rejects_malformed_rates() {
    let err = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--isoquant-pricing",
        r#"{"glm-5.3-flash":{"inputUsdPerMillion":"cheap","outputUsdPerMillion":2.0}}"#,
    ])
    .unwrap_err();
    assert!(err.contains("isoquantPricing.glm-5.3-flash"), "{err}");
}

#[test]
fn an_openrouter_model_variant_suffix_becomes_the_route_variant() {
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--openrouter-model",
        "a/b:nitro",
    ])
    .unwrap();
    assert_eq!(config.inference.default_route.len(), 1);
    let route = &config.inference.default_route[0];
    assert_eq!(route.model, "a/b");
    assert_eq!(route.variant.as_deref(), Some("nitro"));
}

#[test]
fn run_refuses_boot_without_an_inference_key() {
    let err = run_config_raw(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ])
    .unwrap_err();
    assert!(
        err.contains(
            "missing required configuration: openrouterApiKey (OPENROUTER_API_KEY is required by the inference policy)"
        ),
        "{err}"
    );
}

#[test]
fn run_requires_no_callback_config_and_refuses_bad_outlet_knobs() {
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
    let config = run_config(&base).expect("daemon boots with no callback url or secret");
    assert!(config.outlet.callback_url.is_empty());
    assert!(config.outlet.callback_secret.is_empty());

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
            ["--callback-retry-backoff-base-ms", "9"],
            "CALLBACK_RETRY_BACKOFF_BASE_MS must be at least 10",
        ),
        (
            ["--steering-settled-window-seconds", "0"],
            "STEERING_SETTLED_WINDOW_SECONDS must be at least 1",
        ),
        (
            ["--generation-total-timeout-ceiling-ms", "50"],
            "GENERATION_TOTAL_TIMEOUT_CEILING_MS must be at least 100",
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
    args.extend([
        "--generation-total-timeout-default-ms",
        "200",
        "--generation-total-timeout-ceiling-ms",
        "500",
    ]);
    let config = run_config(&args).unwrap();
    assert_eq!(config.worker.generation_total_ceiling_ms, 500);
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
fn auth_config_file_is_mandatory_and_nonempty() {
    let err = run_config(&["--envelope-queue-url", QUEUE]).unwrap_err();
    assert!(
        err.contains("missing required configuration: AUTH_CONFIG_FILE"),
        "{err}"
    );
    for blank in ["", "   "] {
        let err =
            run_config(&["--auth-config-file", blank, "--envelope-queue-url", QUEUE]).unwrap_err();
        assert!(
            err.contains("missing required configuration: AUTH_CONFIG_FILE"),
            "{blank:?}: {err}"
        );
    }
    let config = run_config(&[
        "--auth-config-file",
        "/nonexistent/tessera/auth.json",
        "--envelope-queue-url",
        QUEUE,
    ])
    .expect("RunConfig validates nonempty path without reading disk");
    assert_eq!(config.auth_config_file, "/nonexistent/tessera/auth.json");
}

#[test]
fn context_table_defaults_and_rejects_empty() {
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ])
    .unwrap();
    assert_eq!(config.context_table, "tessera-context");
    let custom = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--context-table",
        "tessera-prod-context",
    ])
    .unwrap();
    assert_eq!(custom.context_table, "tessera-prod-context");
    for blank in ["", "   "] {
        let err = run_config(&[
            "--auth-config-file",
            AUTH_CONFIG,
            "--envelope-queue-url",
            QUEUE,
            "--context-table",
            blank,
        ])
        .unwrap_err();
        assert!(
            err.contains("CONTEXT_TABLE must not be empty"),
            "{blank:?}: {err}"
        );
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
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ])
    .unwrap();
    assert_eq!(config.intake.port, 8090);
    assert_eq!(config.intake.body_warn_bytes, 1_048_576);
    assert_eq!(config.intake.seen_ttl_seconds, 3600);
    assert_eq!(config.intake.max_backlog, 16);
    assert_eq!(config.context_table, "tessera-context");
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
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--generation-concurrency",
        "128",
    ])
    .unwrap();
    assert_eq!(derived.intake.max_backlog, 512);
    let explicit = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--generation-concurrency",
        "128",
        "--intake-queue-depth-limit",
        "3",
    ])
    .unwrap();
    assert_eq!(explicit.intake.max_backlog, 3);
}

#[test]
fn inference_routing_overrides_the_openrouter_model_default() {
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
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
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--generation-inference-routing",
        r#"[{"service":"openrouter","model":"c/d"}]"#,
    ])
    .unwrap();
    assert_eq!(
        config.inference.default_route,
        vec![InferenceRoute::openrouter("c/d")]
    );
    let err = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--generation-inference-routing",
        "[]",
    ])
    .unwrap_err();
    assert!(
        err.contains(
            "GENERATION_INFERENCE_ROUTING must be a non-empty JSON array of inference routes"
        ),
        "{err}"
    );
}

#[test]
fn run_refuses_bad_queue_and_bucket_settings() {
    let err = run_config(&["--auth-config-file", AUTH_CONFIG]).unwrap_err();
    assert!(
        err.contains("missing required configuration: ENVELOPE_QUEUE_URL"),
        "{err}"
    );
    let err = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        "http://sqs.example/000/q",
    ])
    .unwrap_err();
    assert!(
        err.contains("ENVELOPE_QUEUE_URL must be https (loopback http allowed)"),
        "{err}"
    );
    let err = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--s3-claim-check-bucket",
        "s3://bucket",
    ])
    .unwrap_err();
    assert!(
        err.contains("S3_CLAIM_CHECK_BUCKET must be a bucket name"),
        "{err}"
    );
    let err = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--message-state-ttl-seconds",
        "0",
    ])
    .unwrap_err();
    assert!(
        err.contains("MESSAGE_STATE_TTL_SECONDS must be at least 1"),
        "{err}"
    );
    let err = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--intake-queue-depth-limit",
        "0",
    ])
    .unwrap_err();
    assert!(
        err.contains("INTAKE_QUEUE_DEPTH_LIMIT must be at least 1"),
        "{err}"
    );
}

#[test]
fn run_refuses_drain_tier_values_the_backlog_cannot_derive_from() {
    let err = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--generation-concurrency",
        "0",
    ])
    .unwrap_err();
    assert!(
        err.contains("GENERATION_CONCURRENCY must be at least 1"),
        "{err}"
    );
    let err = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--envelope-max-age-ms",
        "35000",
    ])
    .unwrap_err();
    assert!(
        err.contains("ENVELOPE_MAX_AGE_MS must be greater than 35000"),
        "{err}"
    );
    let ok = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--envelope-max-age-ms",
        "35001",
    ]);
    assert!(ok.is_ok(), "{:?}", ok.err());
}

fn tessera_run(env: &[(&str, &str)], args: &[&str]) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tessera"));
    command
        .arg("run")
        .args(args)
        .env("TESSERA_NO_DOTENV", "1")
        .env_remove("TESSERA_ENV_FILE");
    for key in [
        "AUTH_CONFIG_FILE",
        "CONTEXT_TABLE",
        "INTAKE_KEYS_JSON",
        "INTAKE_PORT",
        "ENVELOPE_QUEUE_URL",
        "S3_CLAIM_CHECK_BUCKET",
        "RUN_SQS_S3_ENDPOINT_URL",
        "INTAKE_QUEUE_DEPTH_LIMIT",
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
    let out = tessera_run(
        &[("AUTH_CONFIG_FILE", ""), ("CONTEXT_TABLE", "")],
        &[
            "--auth-config-file",
            AUTH_CONFIG,
            "--context-table",
            "flag-context",
        ],
    );
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("missing required configuration: ENVELOPE_QUEUE_URL"),
        "{stderr}"
    );
}

#[test]
fn the_environment_beats_the_default() {
    let out = tessera_run(
        &[("AUTH_CONFIG_FILE", AUTH_CONFIG), ("CONTEXT_TABLE", "   ")],
        &[],
    );
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("CONTEXT_TABLE must not be empty"),
        "{stderr}"
    );
    let out = tessera_run(&[("INTAKE_PORT", "eighty")], &[]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--port"), "{stderr}");
}

#[test]
fn run_without_auth_config_file_refuses_to_boot() {
    let out = tessera_run(&[("ENVELOPE_QUEUE_URL", QUEUE)], &[]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("missing required configuration: AUTH_CONFIG_FILE"),
        "{stderr}"
    );
}

#[test]
fn context_and_task_knob_defaults_apply() {
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ])
    .unwrap();
    assert_eq!(config.worker.context_idle_ttl_seconds, 2_592_000);
    assert_eq!(config.worker.task_register_min_turns, 3);
    assert_eq!(config.worker.task_description_max_bytes, 512);
    assert_eq!(config.worker.task_entry_ttl_seconds, 160);
    assert_eq!(config.worker.task_list_max, 10);
}

#[test]
fn task_entry_ttl_floor_clamps_to_the_generation_ceiling() {
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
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
            "--generation-total-timeout-ceiling-ms",
            "60000",
            "--generation-total-timeout-default-ms",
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
        (
            "--task-persist-estimated-turns-threshold",
            "TASK_PERSIST_ESTIMATED_TURNS_THRESHOLD",
        ),
        ("--task-description-max-bytes", "TASK_DESCRIPTION_MAX_BYTES"),
        ("--task-entry-ttl-seconds", "TASK_ENTRY_TTL_SECONDS"),
        ("--task-list-max", "TASK_LIST_MAX"),
    ] {
        let error = run_config(&[
            "--auth-config-file",
            AUTH_CONFIG,
            "--envelope-queue-url",
            QUEUE,
            flag,
            "0",
        ])
        .expect_err(&format!("{env} of 0 must refuse"));
        assert!(
            error.contains(&format!("{env} must be at least 1")),
            "{error}"
        );
    }
}

#[test]
fn langfuse_stays_off_without_the_key_pair_and_resolves_defaults() {
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ])
    .unwrap();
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
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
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
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--langfuse-core-prompt-name",
        "custom-core",
    ];
    let err = run_config(&named).unwrap_err();
    assert!(
        err.contains("LANGFUSE_CORE_PROMPT_NAME requires LANGFUSE_PUBLIC_KEY"),
        "{err}"
    );
}

#[test]
fn langfuse_resolves_names_label_mask_and_budget_with_the_pair() {
    let config = run_config(&[
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
        "--langfuse-public-key",
        "pk-test",
        "--langfuse-secret-key",
        "sk-test",
        "--langfuse-core-prompt-name",
        "custom-core",
        "--langfuse-prompt-label",
        "staging",
        "--langfuse-mask-ambient",
        "off",
        "--langfuse-prompt-resolution-budget-ms",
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
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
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
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
    let config = run_config(&base).unwrap();
    assert!(
        config.outlet.report_plan_enabled,
        "working lines default on"
    );
    let mut off = base.to_vec();
    off.extend(["--working-line-reporting-enabled", "off"]);
    assert!(!run_config(&off).unwrap().outlet.report_plan_enabled);
    let mut bad = base.to_vec();
    bad.extend(["--working-line-reporting-enabled", "maybe"]);
    let err = run_config(&bad).unwrap_err();
    assert!(
        err.contains("WORKING_LINE_REPORTING_ENABLED must be"),
        "{err}"
    );
}

#[test]
fn renamed_environment_variables_refuse_boot_with_a_pointer() {
    for (old, new) in [
        ("SQS_QUEUE_URL", "ENVELOPE_QUEUE_URL"),
        ("SQS_CLAIM_BUCKET", "S3_CLAIM_CHECK_BUCKET"),
        ("WORKER_CONCURRENCY", "GENERATION_CONCURRENCY"),
        ("INFERENCE_ROUTING", "GENERATION_INFERENCE_ROUTING"),
        ("MCP_SERVERS_JSON", "MCP_SERVER_REGISTRY_JSON"),
        ("REPORT_PLAN_ENABLED", "WORKING_LINE_REPORTING_ENABLED"),
        (
            "GENERATION_RECURSION_LIMIT",
            "GENERATION_GRAPH_STEP_CEILING",
        ),
        ("SEARCH_PROVIDER_ALLOWLIST", "SEARCH_ALLOWED_PROVIDER_ORDER"),
        ("SEARCH_CONTENT_GATE", "SEARCH_PAGE_BODIES_ENABLED"),
        (
            "SEARCH_CONTENT_TOKEN_CEILING",
            "SEARCH_PAGE_BODY_TOKEN_CEILING",
        ),
        (
            "CONTEXT_COMPACTION_MAX_BYTES",
            "INLINE_COMPACT_TOKEN_THRESHOLD",
        ),
        (
            "INFLIGHT_CONTEXT_COMPACTION_ENABLED",
            "INLINE_COMPACT_ENABLED",
        ),
        (
            "INFLIGHT_CONTEXT_COMPACTION_THRESHOLD_BYTES",
            "INLINE_COMPACT_TOKEN_THRESHOLD",
        ),
    ] {
        let out = tessera_run(&[(old, "x"), ("AUTH_CONFIG_FILE", AUTH_CONFIG)], &[]);
        assert!(!out.status.success(), "{old} must refuse boot");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(&format!("{old} was renamed; use {new} instead")),
            "{old}: {stderr}"
        );
    }
}

#[test]
fn retired_flag_spellings_refuse_boot_with_a_pointer() {
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
    for (old_flag, new_flag) in [
        ("--sqs-queue-url", "--envelope-queue-url"),
        ("--max-backlog", "--intake-queue-depth-limit"),
        ("--seen-ttl-seconds", "--message-state-ttl-seconds"),
        ("--worker-concurrency", "--generation-concurrency"),
        ("--inference-routing", "--generation-inference-routing"),
        (
            "--generation-recursion-limit",
            "--generation-graph-step-ceiling",
        ),
        (
            "--context-compaction-max-bytes",
            "--inline-compact-token-threshold",
        ),
        ("--context-compaction-enabled", "--inline-compact-enabled"),
        (
            "--inflight-context-compaction-enabled",
            "--inline-compact-enabled",
        ),
        (
            "--inflight-context-compaction-threshold-bytes",
            "--inline-compact-token-threshold",
        ),
    ] {
        let mut args = base.to_vec();
        args.extend([old_flag, "1"]);
        let err = run_config(&args).unwrap_err();
        assert!(
            err.contains(&format!("{old_flag} was renamed; use {new_flag} instead")),
            "{old_flag}: {err}"
        );
    }
}

#[test]
fn inline_compact_knobs_and_reply_defaults_match_contract() {
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
    let mut args = base.to_vec();
    let config = run_config(&args).expect("defaults boot");
    assert_eq!(
        config.inference.effort_default,
        tessera::generation::Effort::Low
    );
    assert_eq!(config.inference.max_output_tokens, 4096);
    assert!(!config.inference.inline_compact_enabled);
    assert_eq!(config.inference.inline_compact_token_threshold, 150_000);
    assert_eq!(config.inference.inline_compact_keep_messages, 20);
    assert_eq!(config.inference.inline_compact_summary_target_tokens, 8_000);
    assert_eq!(config.inference.inline_compact_timeout_ms, 30_000);
    assert!(config.inference.inline_compact_inference_routing.is_none());

    args.extend([
        "--inline-compact-enabled",
        "on",
        "--inline-compact-token-threshold",
        "0",
        "--inline-compact-keep-messages",
        "10",
        "--inline-compact-summary-target-tokens",
        "4000",
        "--inline-compact-timeout-ms",
        "5000",
        "--inline-compact-inference-routing",
        r#"[{"service":"openrouter","model":"mock/compact","maxOutputTokens":6000}]"#,
    ]);
    let config = run_config(&args).expect("explicit knobs boot");
    assert!(config.inference.inline_compact_enabled);
    assert_eq!(config.inference.inline_compact_token_threshold, 0);
    assert_eq!(config.inference.inline_compact_keep_messages, 10);
    assert_eq!(config.inference.inline_compact_summary_target_tokens, 4000);
    assert_eq!(config.inference.inline_compact_timeout_ms, 5000);
    assert!(config.inference.inline_compact_inference_routing.is_some());

    let mut args = base.to_vec();
    args.extend(["--inline-compact-keep-messages", "0"]);
    let err = run_config(&args).unwrap_err();
    assert!(
        err.contains("INLINE_COMPACT_KEEP_MESSAGES must be at least 1"),
        "{err}"
    );
    let mut args = base.to_vec();
    args.extend(["--inline-compact-enabled", "yes"]);
    let err = run_config(&args).unwrap_err();
    assert!(
        err.contains("INLINE_COMPACT_ENABLED must be `on` or `off`"),
        "{err}"
    );
    let mut args = base.to_vec();
    args.extend([
        "--inline-compact-summary-target-tokens",
        "8000",
        "--inline-compact-inference-routing",
        r#"[{"service":"openrouter","model":"mock/compact","maxOutputTokens":4000}]"#,
    ]);
    let err = run_config(&args).unwrap_err();
    assert!(
        err.contains("must be >= INLINE_COMPACT_SUMMARY_TARGET_TOKENS"),
        "{err}"
    );
}

#[test]
fn retired_settings_refuse_boot_with_a_migration_pointer() {
    for (setting, pointer) in [
        (
            "SEARCH_MAX_ROUNDS_DEFAULT",
            "--tool-turn-suggestion-default / TOOL_TURN_SUGGESTION_DEFAULT",
        ),
        ("SEARCH_MAX_ROUNDS_HARD_CAP", "advisory suggestion"),
        ("REPORT_PLAN_MIN_TURNS", "--working-line-reporting-enabled"),
        (
            "TASK_REGISTER_MIN_ROUNDS",
            "--task-persist-estimated-turns-threshold",
        ),
        ("TASK_JOIN_ENABLED", "always enabled"),
        ("MCP_BUNDLE_ENABLED", "--fetch-implicit-binding-enabled"),
        ("INTAKE_KEYS_JSON", "--auth-config-file / AUTH_CONFIG_FILE"),
        ("CALLBACK_URL", "outlets register over HTTP"),
        ("CALLBACK_SECRET", "outlets register over HTTP"),
    ] {
        let out = tessera_run(&[(setting, "1")], &[]);
        assert!(!out.status.success(), "{setting} must refuse boot");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("unknown retired setting")
                && stderr.contains(setting)
                && stderr.contains(pointer),
            "{setting}: {stderr}"
        );
    }
}

#[test]
fn retired_auth_and_callback_flags_refuse_boot_with_a_migration_pointer() {
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
    for (flag, value, pointer) in [
        ("--keys-json", "[]", "--auth-config-file / AUTH_CONFIG_FILE"),
        (
            "--callback-url",
            "http://127.0.0.1:9/cb",
            "outlets register over HTTP",
        ),
        (
            "--callback-secret",
            "callback-secret-0123456789",
            "outlets register over HTTP",
        ),
    ] {
        let mut args = base.to_vec();
        args.extend([flag, value]);
        let err = run_config(&args).unwrap_err();
        assert!(
            err.contains("unknown retired flag") && err.contains(flag) && err.contains(pointer),
            "{flag}: {err}"
        );
    }
}

#[test]
fn generation_graph_step_ceiling_defaults_to_unset_with_a_floor() {
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
    let config = run_config(&base).unwrap();
    assert_eq!(config.inference.recursion_limit, None);
    let mut explicit = base.to_vec();
    explicit.extend(["--generation-graph-step-ceiling", "25"]);
    let config = run_config(&explicit).unwrap();
    assert_eq!(config.inference.recursion_limit, Some(25));
    let mut low = base.to_vec();
    low.extend(["--generation-graph-step-ceiling", "16"]);
    let err = run_config(&low).unwrap_err();
    assert!(
        err.contains(
            "GENERATION_GRAPH_STEP_CEILING (16) must cover the fixed graph recursion floor (17)"
        ),
        "{err}"
    );
}

#[test]
fn legacy_openrouter_inputs_feed_the_canonical_knobs() {
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
    let mut args = base.to_vec();
    args.extend([
        "--openrouter-effort-default",
        "low",
        "--openrouter-effort-max",
        "low",
        "--openrouter-max-output-tokens",
        "7000",
        "--openrouter-temperature",
        "0.2",
    ]);
    let config = run_config(&args).unwrap();
    assert_eq!(
        config.inference.effort_default,
        tessera::generation::Effort::Low
    );
    assert_eq!(
        config.inference.effort_max,
        tessera::generation::Effort::Low
    );
    assert_eq!(config.inference.max_output_tokens, 7000);
    assert_eq!(config.inference.temperature, 0.2);
    // The canonical knob wins when both are set.
    let mut both = args.clone();
    both.extend(["--generation-temperature", "0.5"]);
    let config = run_config(&both).unwrap();
    assert_eq!(config.inference.temperature, 0.5);
    // A legacy value outside the range refuses with the legacy name.
    let mut bad = base.to_vec();
    bad.extend(["--openrouter-temperature", "3"]);
    let err = run_config(&bad).unwrap_err();
    assert!(
        err.contains("OPENROUTER_TEMPERATURE must be between 0 and 2"),
        "{err}"
    );
}

#[test]
fn sub_hundred_millisecond_generation_timeouts_refuse_boot() {
    let base = [
        "--auth-config-file",
        AUTH_CONFIG,
        "--envelope-queue-url",
        QUEUE,
    ];
    for (flag, env) in [
        (
            "--generation-total-timeout-default-ms",
            "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS",
        ),
        (
            "--generation-stream-idle-timeout-ms",
            "GENERATION_STREAM_IDLE_TIMEOUT_MS",
        ),
    ] {
        let mut args = base.to_vec();
        args.extend([flag, "50"]);
        let err = run_config(&args).unwrap_err();
        assert!(
            err.contains(&format!("{env} must be at least 100")),
            "{err}"
        );
    }
}
