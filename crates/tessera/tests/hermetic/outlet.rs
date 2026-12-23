//! The Outlet: digest-proofed outcome POSTs via `CallbackService` and
//! `OutletRegistry`, the retry ladder, redirect and auth refusals, and the
//! per-attempt timeout.

use crate::support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Map, json};
use support::outlet_receiver::OutletReceiver;
use tessera::envelope::{Envelope, validate_envelope};
use tessera::outlet::{
    CallbackBody, CallbackService, OutletError, OutletEvent, OutletRegistry, OutletStream,
    OutletTarget, StreamKnobs, StreamOpen,
};
use tokio_util::sync::CancellationToken;

const SECRET: &str = "configured-secret-0123456789";

fn envelope() -> Envelope {
    let wire = json!({
        "v": 1,
        "agentId": "agent-1",
        "interfaceId": "web",
        "outlet": {"service": "callback"},
        "prompt": "hi",
        "generationId": "m-1",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z"
    });
    validate_envelope(
        &wire,
        &[tessera::envelope::InferenceRoute::openrouter("a/b")],
    )
    .unwrap()
}

fn registry(url: &str, attempts: u32, timeout: Duration, backoff_base: Duration) -> OutletRegistry {
    let mut registry = OutletRegistry::new(StreamKnobs {
        report_plan_enabled: true,
        attempts,
        attempt_timeout: timeout,
        backoff_base,
        ..StreamKnobs::default()
    });
    registry.register(Arc::new(
        CallbackService::new(url, SECRET, true).with_plan_timeout(timeout),
    ));
    registry
}

async fn open_callback(registry: &OutletRegistry) -> OutletStream {
    registry
        .open_stream(
            StreamOpen {
                agent_id: "agent-1".into(),
                session_id: "web".into(),
                interface_id: "web".into(),
                attempt_id: "attempt-1".into(),
                target: OutletTarget::callback(),
                envelope_report_plan: None,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap()
}

fn delivered() -> CallbackBody {
    CallbackBody::delivered(&envelope(), "hello".into(), Map::new())
}

#[test]
fn callback_bodies_echo_the_ids_in_a_fixed_shape() {
    let env = envelope();
    let body = CallbackBody::delivered(&env, "hello".into(), Map::new());
    assert_eq!(
        serde_json::to_string(&body).unwrap(),
        r#"{"v":1,"agentId":"agent-1","interfaceId":"web","generationId":"m-1","outcome":"delivered","replyText":"hello"}"#
    );
    let mut extra = Map::new();
    extra.insert(
        "generation".into(),
        json!({"totalMs": 60000, "idleMs": 35000}),
    );
    let body = CallbackBody::delivered(&env, "hello".into(), extra);
    assert_eq!(
        serde_json::to_value(&body).unwrap()["generation"],
        json!({"totalMs": 60000, "idleMs": 35000})
    );
    let failed = CallbackBody::failed(&env, "delivery-cap-exceeded");
    assert_eq!(
        serde_json::to_string(&failed).unwrap(),
        r#"{"v":1,"agentId":"agent-1","interfaceId":"web","generationId":"m-1","outcome":"failed-deterministic","error":"delivery-cap-exceeded"}"#
    );
    let parsed: CallbackBody =
        serde_json::from_str(&serde_json::to_string(&failed).unwrap()).unwrap();
    assert_eq!(parsed, failed);
}

#[tokio::test]
async fn retries_non_2xx_until_success_with_a_valid_proof_each_attempt() {
    let receiver = OutletReceiver::start(SECRET).await;
    receiver.script(&[500, 502]);
    let reg = registry(
        &receiver.url(),
        3,
        Duration::from_millis(1_000),
        Duration::from_millis(10),
    );
    open_callback(&reg).await.finish(delivered()).await.unwrap();
    let got = receiver.received();
    assert_eq!(got.len(), 3);
    assert!(got.iter().all(|c| c.verified));
}

#[tokio::test]
async fn exhausts_the_attempts_and_errors() {
    let receiver = OutletReceiver::start(SECRET).await;
    receiver.set_default_status(500);
    let reg = registry(
        &receiver.url(),
        3,
        Duration::from_millis(1_000),
        Duration::from_millis(10),
    );
    let err = open_callback(&reg)
        .await
        .finish(delivered())
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            OutletError::Exhausted { attempts: 3, ref last } if last.contains("http 500")
        ),
        "{err:?}"
    );
    assert_eq!(receiver.received().len(), 3);
}

#[tokio::test]
async fn backs_off_exponentially_between_attempts() {
    let receiver = OutletReceiver::start(SECRET).await;
    receiver.set_default_status(500);
    let reg = registry(
        &receiver.url(),
        3,
        Duration::from_secs(1),
        Duration::from_millis(100),
    );
    let started = Instant::now();
    open_callback(&reg)
        .await
        .finish(delivered())
        .await
        .unwrap_err();
    assert!(
        started.elapsed() >= Duration::from_millis(300),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn the_configured_route_is_keyed_by_the_configured_secret() {
    let configured = OutletReceiver::start(SECRET).await;
    let reg = registry(
        &configured.url(),
        3,
        Duration::from_millis(1_000),
        Duration::from_millis(10),
    );
    open_callback(&reg).await.finish(delivered()).await.unwrap();
    let got = configured.received();
    assert_eq!(got.len(), 1);
    assert!(got[0].verified);
}

#[tokio::test]
async fn the_proof_headers_and_body_have_the_wire_shape() {
    let receiver = OutletReceiver::start(SECRET).await;
    let body = delivered();
    let reg = registry(
        &receiver.url(),
        1,
        Duration::from_millis(1_000),
        Duration::from_millis(10),
    );
    open_callback(&reg)
        .await
        .finish(body.clone())
        .await
        .unwrap();
    let got = &receiver.received()[0];
    assert_eq!(got.header("content-type"), Some("application/json"));
    let ts: u64 = got.header("x-timestamp").unwrap().parse().unwrap();
    assert!(tessera::digest_proof::now_seconds().abs_diff(ts) <= 5);
    let digest = got.header("x-digest").unwrap();
    assert_eq!(digest.len(), 128);
    assert!(
        digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    assert_eq!(got.raw, serde_json::to_vec(&body).unwrap());
    assert_eq!(got.body["outcome"], json!("delivered"));
}

#[tokio::test]
async fn callback_service_rejects_any_target_override() {
    let receiver = OutletReceiver::start(SECRET).await;
    let reg = registry(
        &receiver.url(),
        1,
        Duration::from_millis(1_000),
        Duration::from_millis(10),
    );
    let mut target = OutletTarget::callback();
    target
        .params
        .insert("url".into(), json!("http://evil.invalid"));
    let err = reg
        .open_stream(
            StreamOpen {
                agent_id: "agent-1".into(),
                session_id: "web".into(),
                interface_id: "web".into(),
                attempt_id: "attempt-1".into(),
                target,
                envelope_report_plan: None,
            },
            CancellationToken::new(),
        )
        .await
        .err()
        .expect("target override refused");
    assert!(
        matches!(
            err,
            OutletError::Permanent {
                code: "invalid_target",
                ..
            }
        ),
        "{err:?}"
    );
    assert!(receiver.received().is_empty());
}

#[tokio::test]
async fn redirects_are_refused_without_following_or_surfacing_location() {
    for status in [301u16, 302, 303, 307, 308] {
        let target = OutletReceiver::start(SECRET).await;
        let configured = OutletReceiver::start(SECRET).await;
        configured.set_default_status(status);
        configured.set_location(&format!("{}?token=leak", target.url()));
        let reg = registry(
            &configured.url(),
            3,
            Duration::from_millis(1_000),
            Duration::from_millis(10),
        );
        let err = open_callback(&reg)
            .await
            .finish(delivered())
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                OutletError::Permanent { code: "callback_refused", ref reason }
                    if reason == &format!("receiver refused (http {status})")
            ),
            "{err:?}"
        );
        assert!(!err.to_string().contains("leak"));
        assert_eq!(configured.received().len(), 1);
        assert!(
            target.received().is_empty(),
            "{status} must not be followed"
        );
    }
}

#[tokio::test]
async fn auth_refusals_are_not_retried() {
    for status in [401u16, 403] {
        let receiver = OutletReceiver::start(SECRET).await;
        receiver.set_default_status(status);
        let reg = registry(
            &receiver.url(),
            3,
            Duration::from_millis(1_000),
            Duration::from_millis(10),
        );
        let err = open_callback(&reg)
            .await
            .finish(delivered())
            .await
            .unwrap_err();
        assert!(err.to_string().contains(&format!("http {status}")), "{err}");
        assert_eq!(receiver.received().len(), 1);
    }
    let wrong_secret = OutletReceiver::start("some-other-secret-0123456789").await;
    let reg = registry(
        &wrong_secret.url(),
        3,
        Duration::from_millis(1_000),
        Duration::from_millis(10),
    );
    open_callback(&reg)
        .await
        .finish(delivered())
        .await
        .unwrap_err();
    assert_eq!(
        wrong_secret.received().len(),
        1,
        "a 403 for a bad proof is final"
    );
}

#[tokio::test]
async fn the_per_attempt_timeout_is_enforced() {
    let receiver = OutletReceiver::start(SECRET).await;
    receiver.set_delay(Duration::from_secs(5));
    let reg = registry(
        &receiver.url(),
        2,
        Duration::from_millis(200),
        Duration::from_millis(10),
    );
    let started = Instant::now();
    let err = open_callback(&reg)
        .await
        .finish(delivered())
        .await
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert!(
        matches!(err, OutletError::Exhausted { attempts: 2, .. }),
        "{err:?}"
    );
    assert_eq!(receiver.received().len(), 2);
}

#[tokio::test]
async fn an_unreachable_route_exhausts_the_attempts() {
    let reg = registry(
        "http://127.0.0.1:1/cb",
        2,
        Duration::from_millis(1_000),
        Duration::from_millis(10),
    );
    let err = open_callback(&reg)
        .await
        .finish(delivered())
        .await
        .unwrap_err();
    assert!(
        matches!(err, OutletError::Exhausted { attempts: 2, .. }),
        "{err:?}"
    );
}

#[tokio::test]
async fn plan_events_post_digest_proofed_to_the_outcome_route() {
    use tessera::envelope::{PlanEvent, PlanSource};

    let receiver = OutletReceiver::start(SECRET).await;
    let event = PlanEvent::new(
        "agent-1",
        "web",
        "m-1",
        "attempt-1",
        1,
        "2026-11-20T00:00:00.000Z",
        "index the docs".into(),
        vec![PlanSource::RegisterTask],
    )
    .unwrap();
    let reg = registry(
        &receiver.url(),
        3,
        Duration::from_millis(1_000),
        Duration::from_millis(10),
    );
    let stream = open_callback(&reg).await;
    stream.emitter().emit(OutletEvent::Plan(event));
    let got = receiver.wait_for(1, Duration::from_secs(5)).await;
    assert_eq!(got.len(), 1, "one best-effort plan POST");
    assert!(
        got[0].verified,
        "the plan POST carries a valid Digest proof"
    );
    assert_eq!(
        got[0].body,
        json!({
            "v": 1,
            "event": "working-lines",
            "ephemeral": true,
            "agentId": "agent-1",
            "interfaceId": "web",
            "generationId": "m-1",
            "attemptId": "attempt-1",
            "iteration": 1,
            "nextIteration": 2,
            "emittedAt": "2026-11-20T00:00:00.000Z",
            "text": "index the docs",
            "sources": ["register_task"],
        })
    );
}
