//! Steering sets: validation, the door's 400 table, member bytes, boundary
//! injection, and the applied list. Hermetic: no Redis, no door, no
//! generation loop. The Redis append/drain Lua and the served-door route
//! table ride the `it-redis` tier; mid-generation boundaries ride `it-sqs`.

use serde_json::json;
use tessera::steering::{
    SteeringEntry, SteeringRead, SteeringSession, human_message, member_bytes, parse_members,
    validate_steering_body,
};

const MAX_TEXT_BYTES: usize = 8192;

fn entry(steering_id: &str, text: &str) -> SteeringEntry {
    SteeringEntry {
        steering_id: steering_id.into(),
        text: text.into(),
    }
}

#[test]
fn valid_steering_body_validates() {
    let got = validate_steering_body(
        &json!({"steeringId": "steer-1", "text": "answer now"}),
        MAX_TEXT_BYTES,
    )
    .expect("a well-formed steer validates");
    assert_eq!(got.steering_id, "steer-1");
    assert_eq!(got.text, "answer now");
}

#[test]
fn steering_400_table_names_the_first_issue() {
    for (wire, detail) in [
        (
            json!({"steeringId": "steer-1", "text": "t", "extra": 1}),
            r#"(root): Unrecognized key: "extra""#.to_owned(),
        ),
        (
            json!({"steeringId": "", "text": "t"}),
            "steeringId: Too small: expected string to have >=1 characters".to_owned(),
        ),
        (
            json!({"steeringId": "steer-1", "text": ""}),
            "text: Too small: expected string to have >=1 characters".to_owned(),
        ),
        (
            json!({"steeringId": "steer-1", "text": "x".repeat(8193)}),
            "text: text exceeds the STEERING_MAX_TEXT_BYTES bound of 8192 bytes".to_owned(),
        ),
        (
            json!(["an array"]),
            "(root): Invalid input: expected object, received array".to_owned(),
        ),
        (
            json!("a string"),
            "(root): Invalid input: expected object, received string".to_owned(),
        ),
        (
            json!(42),
            "(root): Invalid input: expected object, received number".to_owned(),
        ),
        (
            json!({"text": "t"}),
            "steeringId: Invalid input: expected string, received undefined".to_owned(),
        ),
        (
            json!({"steeringId": 42, "text": "t"}),
            "steeringId: Invalid input: expected string, received number".to_owned(),
        ),
    ] {
        assert_eq!(
            validate_steering_body(&wire, MAX_TEXT_BYTES).unwrap_err(),
            detail,
            "wire: {wire}"
        );
    }
}

#[test]
fn steering_text_bound_names_the_live_knob_and_counts_utf8_bytes() {
    let err = validate_steering_body(&json!({"steeringId": "s", "text": "x".repeat(513)}), 512)
        .unwrap_err();
    assert_eq!(
        err,
        "text: text exceeds the STEERING_MAX_TEXT_BYTES bound of 512 bytes"
    );
    // 'é' is two UTF-8 bytes: 4096 fit in 8192, 4097 do not.
    assert!(
        validate_steering_body(&json!({"steeringId": "s", "text": "é".repeat(4096)}), 8192).is_ok()
    );
    assert!(
        validate_steering_body(&json!({"steeringId": "s", "text": "é".repeat(4097)}), 8192)
            .is_err()
    );
}

#[test]
fn member_bytes_are_deterministic_json_for_byte_identical_dedupe() {
    assert_eq!(
        member_bytes(&entry("s1", "hi")),
        r#"{"steeringId":"s1","text":"hi"}"#
    );
    assert_eq!(
        member_bytes(&entry("s1", "hi")),
        member_bytes(&entry("s1", "hi")),
        "identical posts must serialize byte-identically or the list-scan dedupe breaks"
    );
    assert_ne!(
        member_bytes(&entry("s1", "hi")),
        member_bytes(&entry("s1", "edited")),
        "same id, different text is a second member — never merged"
    );
}

#[test]
fn injected_human_messages_carry_the_caller_steering_prefix() {
    assert_eq!(
        human_message(&entry("s1", "answer now")),
        "[caller steering] answer now"
    );
}

#[test]
fn empty_boundary_injects_nothing_and_reports_no_applied() {
    let mut session = SteeringSession::default();
    assert!(session.inject(&SteeringRead::default()).is_empty());
    assert!(session.applied().is_empty());
    assert_eq!(session.applied_value(), None);
}

#[test]
fn boundaries_accumulate_applied_ids_in_drain_order() {
    let mut session = SteeringSession::default();
    let first = session.inject(&SteeringRead {
        entries: vec![entry("s1", "one"), entry("s2", "two")],
    });
    assert_eq!(first, ["[caller steering] one", "[caller steering] two"]);
    let second = session.inject(&SteeringRead {
        entries: vec![entry("s3", "three")],
    });
    assert_eq!(second, ["[caller steering] three"]);
    assert_eq!(session.applied(), ["s1", "s2", "s3"]);
    assert_eq!(
        session.applied_value(),
        Some(json!({"applied": ["s1", "s2", "s3"]}))
    );
}

#[test]
fn drain_time_parsing_skips_malformed_members_and_keeps_siblings() {
    let read = parse_members(
        vec![
            member_bytes(&entry("good-1", "keep me")),
            "not json".to_owned(),
            json!({"steeringId": "", "text": "empty id"}).to_string(),
            json!({"steeringId": "good-2", "text": "me too", "extra": "stripped"}).to_string(),
            json!({"steeringId": "good-3", "text": ""}).to_string(),
            json!(["an array"]).to_string(),
        ],
        "message-it",
    );
    assert_eq!(
        read.entries,
        [
            entry("good-1", "keep me"),
            entry("good-2", "me too"),
            // The door rejects empty text, but the drain reader accepts any
            // string: a member already stored is never re-litigated.
            entry("good-3", ""),
        ]
    );
}

#[test]
fn all_malformed_set_drains_clean() {
    let read = parse_members(vec!["not json".to_owned()], "message-it");
    assert!(read.entries.is_empty());
}

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};
use tessera::config::RunConfig;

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
        "--keys-json",
        r#"[{"name":"local","key":"change-me-intake-key"}]"#,
        "--envelope-queue-url",
        "http://localhost:4566/000000000000/tessera-envelopes",
    ];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Sub::Run(run) = cli.command else {
        panic!("not run")
    };
    RunConfig::from_args(&run).map_err(|e| e.to_string())
}

#[test]
fn steering_knobs_default_to_the_source_values() {
    let config = run_config(&[]).unwrap();
    assert_eq!(config.steering.settled_window_seconds, 300);
    assert_eq!(config.steering.record_ttl_seconds, 3600);
}

#[test]
fn steering_knobs_refuse_zero() {
    for args in [
        vec!["--steering-settled-window-seconds", "0"],
        vec!["--steering-max-text-bytes", "0"],
    ] {
        let err = run_config(&args).unwrap_err();
        assert!(err.contains("STEERING_"), "zero knob refused: {err}");
    }
}
