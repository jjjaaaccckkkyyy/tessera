//! The Outlet: digest-proofed outcome POSTs, the retry ladder, Reply-to
//! routing, redirect and auth refusals, and the per-attempt timeout.

mod support;

use std::time::{Duration, Instant};

use serde_json::{Map, json};
use support::outlet_receiver::OutletReceiver;
use tessera::envelope::{Envelope, ReplyTo, validate_envelope};
use tessera::outlet::{CallbackBody, Outlet, OutletConfig};

const SECRET: &str = "configured-secret-0123456789";
const REPLY_SECRET: &str = "reply-to-secret-0123456789";

fn envelope(reply_to: Option<&ReplyTo>) -> Envelope {
    let mut wire = json!({
        "v": 1,
        "agentId": "agent-1",
        "interfaceId": "web",
        "messageText": "hi",
        "messageId": "m-1",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z"
    });
    if let Some(reply_to) = reply_to {
        wire["replyTo"] = json!({"url": reply_to.url, "secret": reply_to.secret});
    }
    validate_envelope(
        &wire,
        &[tessera::envelope::InferenceRoute::openrouter("a/b")],
    )
    .unwrap()
}

fn outlet(url: &str, attempts: u32) -> Outlet {
    Outlet::new(OutletConfig {
        callback_url: url.to_owned(),
        callback_secret: SECRET.to_owned(),
        attempts,
        attempt_timeout: Duration::from_millis(1_000),
        backoff_base: Duration::from_millis(10),
        report_plan_enabled: true,
    })
}

fn delivered() -> CallbackBody {
    CallbackBody::delivered(&envelope(None), "hello".into(), Map::new())
}

#[test]
fn callback_bodies_echo_the_ids_in_a_fixed_shape() {
    let env = envelope(None);
    let body = CallbackBody::delivered(&env, "hello".into(), Map::new());
    assert_eq!(
        serde_json::to_string(&body).unwrap(),
        r#"{"v":1,"agentId":"agent-1","interfaceId":"web","messageId":"m-1","outcome":"delivered","replyText":"hello"}"#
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
        r#"{"v":1,"agentId":"agent-1","interfaceId":"web","messageId":"m-1","outcome":"failed-deterministic","error":"delivery-cap-exceeded"}"#
    );
    let parsed: CallbackBody =
        serde_json::from_str(&serde_json::to_string(&failed).unwrap()).unwrap();
    assert_eq!(parsed, failed);
}

#[tokio::test]
async fn retries_non_2xx_until_success_with_a_valid_proof_each_attempt() {
    let receiver = OutletReceiver::start(SECRET).await;
    receiver.script(&[500, 502]);
    outlet(&receiver.url(), 3)
        .post(&delivered(), None)
        .await
        .unwrap();
    let got = receiver.received();
    assert_eq!(got.len(), 3);
    assert!(got.iter().all(|c| c.verified));
}

#[tokio::test]
async fn exhausts_the_attempts_and_errors() {
    let receiver = OutletReceiver::start(SECRET).await;
    receiver.set_default_status(500);
    let err = outlet(&receiver.url(), 3)
        .post(&delivered(), None)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "callback failed after 3 attempts: callback http 500"
    );
    assert_eq!(receiver.received().len(), 3);
}

#[tokio::test]
async fn backs_off_exponentially_between_attempts() {
    let receiver = OutletReceiver::start(SECRET).await;
    receiver.set_default_status(500);
    let outlet = Outlet::new(OutletConfig {
        callback_url: receiver.url(),
        callback_secret: SECRET.into(),
        attempts: 3,
        attempt_timeout: Duration::from_secs(1),
        backoff_base: Duration::from_millis(100),
        report_plan_enabled: true,
    });
    let started = Instant::now();
    outlet.post(&delivered(), None).await.unwrap_err();
    assert!(
        started.elapsed() >= Duration::from_millis(300),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn reply_to_wins_with_its_own_secret_and_the_configured_route_stays_silent() {
    let configured = OutletReceiver::start(SECRET).await;
    let reply = OutletReceiver::start(REPLY_SECRET).await;
    let reply_to = ReplyTo {
        url: reply.url(),
        secret: REPLY_SECRET.into(),
    };
    let env = envelope(Some(&reply_to));
    assert_eq!(env.reply_to(), Some(reply_to.clone()));
    let body = CallbackBody::delivered(&env, "hello".into(), Map::new());
    outlet(&configured.url(), 3)
        .post(&body, env.reply_to().as_ref())
        .await
        .unwrap();
    let got = reply.received();
    assert_eq!(got.len(), 1);
    assert!(got[0].verified, "the proof is keyed by the replyTo secret");
    assert!(configured.received().is_empty());
}

#[tokio::test]
async fn the_configured_route_is_keyed_by_the_configured_secret() {
    let configured = OutletReceiver::start(SECRET).await;
    outlet(&configured.url(), 3)
        .post(&delivered(), None)
        .await
        .unwrap();
    let got = configured.received();
    assert_eq!(got.len(), 1);
    assert!(got[0].verified);
}

#[tokio::test]
async fn the_proof_headers_and_body_have_the_wire_shape() {
    let receiver = OutletReceiver::start(SECRET).await;
    let body = delivered();
    outlet(&receiver.url(), 1).post(&body, None).await.unwrap();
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
async fn a_reply_to_failure_is_a_route_failure_like_any_other() {
    let configured = OutletReceiver::start(SECRET).await;
    let reply = OutletReceiver::start(REPLY_SECRET).await;
    reply.set_default_status(503);
    let reply_to = ReplyTo {
        url: reply.url(),
        secret: REPLY_SECRET.into(),
    };
    let err = outlet(&configured.url(), 2)
        .post(&delivered(), Some(&reply_to))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("after 2 attempts"), "{err}");
    assert_eq!(reply.received().len(), 2);
    assert!(configured.received().is_empty());
}

#[tokio::test]
async fn redirects_are_refused_on_both_legs_without_following_or_surfacing_location() {
    for status in [301u16, 302, 303, 307, 308] {
        let target = OutletReceiver::start(SECRET).await;
        let configured = OutletReceiver::start(SECRET).await;
        configured.set_default_status(status);
        configured.set_location(&format!("{}?token=leak", target.url()));
        let err = outlet(&configured.url(), 3)
            .post(&delivered(), None)
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "callback failed after 1 attempt: receiver refused (http {status}) — route failure, not retried"
            )
        );
        assert!(!err.to_string().contains("leak"));
        assert_eq!(configured.received().len(), 1);
        assert!(
            target.received().is_empty(),
            "{status} must not be followed"
        );

        let reply = OutletReceiver::start(REPLY_SECRET).await;
        reply.set_default_status(status);
        reply.set_location(&target.url());
        let silent = OutletReceiver::start(SECRET).await;
        let reply_to = ReplyTo {
            url: reply.url(),
            secret: REPLY_SECRET.into(),
        };
        outlet(&silent.url(), 3)
            .post(&delivered(), Some(&reply_to))
            .await
            .unwrap_err();
        assert_eq!(reply.received().len(), 1);
        assert!(target.received().is_empty());
        assert!(silent.received().is_empty());
    }
}

#[tokio::test]
async fn auth_refusals_are_not_retried() {
    for status in [401u16, 403] {
        let receiver = OutletReceiver::start(SECRET).await;
        receiver.set_default_status(status);
        let err = outlet(&receiver.url(), 3)
            .post(&delivered(), None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(&format!("http {status}")), "{err}");
        assert_eq!(receiver.received().len(), 1);
    }
    let wrong_secret = OutletReceiver::start("some-other-secret-0123456789").await;
    outlet(&wrong_secret.url(), 3)
        .post(&delivered(), None)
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
    let outlet = Outlet::new(OutletConfig {
        callback_url: receiver.url(),
        callback_secret: SECRET.into(),
        attempts: 2,
        attempt_timeout: Duration::from_millis(200),
        backoff_base: Duration::from_millis(10),
        report_plan_enabled: true,
    });
    let started = Instant::now();
    let err = outlet.post(&delivered(), None).await.unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert!(
        err.to_string()
            .starts_with("callback failed after 2 attempts"),
        "{err}"
    );
    assert_eq!(receiver.received().len(), 2);
}

#[tokio::test]
async fn an_unreachable_route_exhausts_the_attempts() {
    let err = outlet("http://127.0.0.1:1/cb", 2)
        .post(&delivered(), None)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .starts_with("callback failed after 2 attempts"),
        "{err}"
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
    outlet(&receiver.url(), 3).submit_plan(&event, None);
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
            "messageId": "m-1",
            "attemptId": "attempt-1",
            "iteration": 1,
            "nextIteration": 2,
            "emittedAt": "2026-11-20T00:00:00.000Z",
            "text": "index the docs",
            "sources": ["register_task"],
        })
    );
}
