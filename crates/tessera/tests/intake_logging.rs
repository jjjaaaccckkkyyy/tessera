//! The door's log lines. Kept in its own test binary: tracing caches callsite
//! interest per process, and a thread-local subscriber set while other tests
//! hit the same callsites concurrently can miss events.

use std::io::Write;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{SecondsFormat, Utc};
use serde_json::json;
use tessera::config::{InferenceConfig, IntakeConfig};
use tessera::envelope::InferenceRoute;
use tessera::intake::{Access, Door, Inlet, InletOutcome, Push};
use tower::ServiceExt;

fn token() -> String {
    tessera_auth::test_token(
        "sub-producer",
        "producer",
        "envelopes:write tasks:read steering:write",
    )
}

#[derive(Clone)]
struct AcceptingInlet;

impl Inlet for AcceptingInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, _push: Push) -> InletOutcome {
        InletOutcome::Accepted {
            promote_failed: false,
        }
    }
}

fn intake_config() -> IntakeConfig {
    IntakeConfig {
        port: 0,
        body_warn_bytes: 64,
        seen_ttl_seconds: 3600,
        max_backlog: 16,
    }
}

fn inference() -> InferenceConfig {
    InferenceConfig {
        openrouter_api_key: Some("sk-or-test".into()),
        openrouter_base_url: None,
        isoquant_api_key: None,
        isoquant_base_url: tessera::config::DEFAULT_ISOQUANT_BASE_URL.to_owned(),
        isoquant_pricing: tessera::config::default_isoquant_pricing(),
        default_route: vec![InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
        effort_default: tessera::generation::Effort::High,
        effort_max: tessera::generation::Effort::Max,
        max_output_tokens: 3500,
        temperature: 0.9,
        timeout_ms: 60_000,
        idle_timeout_ms: 35_000,
        recursion_limit: Some(17),
        inline_compact_enabled: false,
        inline_compact_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
        inline_compact_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
        inline_compact_summary_target_tokens:
            tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
        inline_compact_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
        inline_compact_inference_routing: None,
    }
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_body_over_the_warn_threshold_logs_a_warn_and_is_still_processed() {
    let captured = Captured::default();
    let sink = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || sink.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let door = Door::new(
        intake_config(),
        inference(),
        AcceptingInlet,
        Access::harness(tessera_auth::test_auth()),
    );
    let raw = serde_json::to_vec(&json!({
        "v": 1, "agentId": "agent-7", "interfaceId": "web", "messageText": "hello there",
        "messageId": "msg-log-1", "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
    }))
    .unwrap();
    let request = Request::post("/v1/envelopes")
        .header("authorization", format!("Bearer {}", token()))
        .body(Body::from(raw.clone()))
        .unwrap();
    let response = door.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    let line = log
        .lines()
        .find(|l| l.contains("intake body exceeds warn threshold"))
        .unwrap_or_else(|| panic!("no warn line in:\n{log}"));
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains(&format!("bytes={}", raw.len())), "{line}");
    assert!(line.contains("threshold=64"), "{line}");
    assert!(log.contains("intake accepted envelope"), "{log}");
}
