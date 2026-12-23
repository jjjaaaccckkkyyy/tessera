//! Hermetic drain building blocks: the Dispatch pool, the heartbeat hold,
//! the stale bound, the SQS attribute parse, and the stub responder.

use crate::support;

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_sqs::types::MessageSystemAttributeName;
use serde_json::json;
use tessera::drain::{
    AttemptError, DELIVERY_CAP, DispatchPool, Hold, HoldKnobs, HoldLoss, Responder,
    SQS_MAX_RECEIVE_COUNT, STUB_REPLY_TEXT, StaleBound, StubResponder, VisibilityError,
    VisibilityExtender, stale_bound,
};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::sqs::parse_receive_attributes;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[test]
fn the_queue_side_redrive_is_pinned_one_past_the_delivery_cap() {
    assert_eq!(DELIVERY_CAP, 8);
    assert_eq!(SQS_MAX_RECEIVE_COUNT, DELIVERY_CAP + 1);
}

#[tokio::test]
async fn the_pool_bounds_permits_and_quiesces_once_every_holder_returns() {
    let pool = DispatchPool::new(2);
    pool.quiesce().await;
    let a = pool.acquire().await;
    let _b = pool.acquire().await;
    let third = tokio::time::timeout(Duration::from_millis(50), pool.acquire()).await;
    assert!(third.is_err(), "a third permit must wait for a free slot");
    drop(a);
    let c = tokio::time::timeout(Duration::from_millis(500), pool.acquire())
        .await
        .expect("a released slot is handed on");
    let holder = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(c);
    });
    drop(_b);
    let started = std::time::Instant::now();
    pool.quiesce().await;
    assert!(started.elapsed() >= Duration::from_millis(80));
    holder.await.unwrap();
    assert_eq!(pool.capacity(), 2);
}

#[derive(Default)]
struct FakeExtender {
    calls: Mutex<Vec<(String, i32, Instant)>>,
    script: Mutex<VecDeque<Result<(), VisibilityError>>>,
}

impl FakeExtender {
    fn scripted(results: Vec<Result<(), VisibilityError>>) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::default(),
            script: Mutex::new(results.into()),
        })
    }

    fn calls(&self) -> Vec<(String, i32, Instant)> {
        self.calls.lock().unwrap().clone()
    }
}

impl VisibilityExtender for FakeExtender {
    async fn extend(&self, receipt: &str, seconds: i32) -> Result<(), VisibilityError> {
        self.calls
            .lock()
            .unwrap()
            .push((receipt.to_owned(), seconds, Instant::now()));
        self.script.lock().unwrap().pop_front().unwrap_or(Ok(()))
    }
}

fn transient() -> Result<(), VisibilityError> {
    Err(VisibilityError {
        sender_fault: false,
        message: "throttled".into(),
    })
}

fn knobs(deadline_secs: u64) -> HoldKnobs {
    HoldKnobs {
        interval: Duration::from_secs(10),
        visibility_seconds: 30,
        deadline: Duration::from_secs(deadline_secs),
    }
}

#[tokio::test(start_paused = true)]
async fn the_hold_beats_every_interval_with_the_visibility_window_until_released() {
    let extender = FakeExtender::scripted(vec![]);
    let lost = CancellationToken::new();
    let started = Instant::now();
    let hold = Hold::start(extender.clone(), "rh-1".into(), knobs(1_000), lost.clone());
    tokio::time::sleep(Duration::from_secs(35)).await;
    let calls = extender.calls();
    assert_eq!(calls.len(), 3);
    for (i, (receipt, seconds, at)) in calls.iter().enumerate() {
        assert_eq!((receipt.as_str(), *seconds), ("rh-1", 30));
        assert_eq!(*at - started, Duration::from_secs(10 * (i as u64 + 1)));
    }
    hold.release().await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(
        extender.calls().len(),
        3,
        "a released hold never beats again"
    );
    assert!(!lost.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn a_wedged_attempt_stops_beating_at_the_deadline_bound() {
    let extender = FakeExtender::scripted(vec![]);
    let lost = CancellationToken::new();
    let hold = Hold::start(extender.clone(), "rh".into(), knobs(25), lost.clone());
    tokio::time::sleep(Duration::from_secs(31)).await;
    assert_eq!(extender.calls().len(), 2);
    assert!(lost.is_cancelled());
    assert_eq!(hold.loss(), Some(HoldLoss::Deadline));
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(extender.calls().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn failing_beats_lose_the_hold_before_visibility_runs_out() {
    let extender = FakeExtender::scripted(vec![transient(), transient()]);
    let lost = CancellationToken::new();
    let hold = Hold::start(extender.clone(), "rh".into(), knobs(1_000), lost.clone());
    tokio::time::sleep(Duration::from_secs(15)).await;
    assert!(
        !lost.is_cancelled(),
        "one failure still leaves a full interval"
    );
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(lost.is_cancelled());
    assert_eq!(hold.loss(), Some(HoldLoss::VisibilityMargin));
}

#[tokio::test(start_paused = true)]
async fn a_successful_beat_extends_the_margin() {
    let extender = FakeExtender::scripted(vec![transient(), Ok(()), transient(), transient()]);
    let lost = CancellationToken::new();
    let hold = Hold::start(extender.clone(), "rh".into(), knobs(1_000), lost.clone());
    tokio::time::sleep(Duration::from_secs(35)).await;
    assert!(!lost.is_cancelled());
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(hold.loss(), Some(HoldLoss::VisibilityMargin));
}

#[tokio::test(start_paused = true)]
async fn a_sender_fault_loses_the_hold_at_once() {
    let extender = FakeExtender::scripted(vec![Err(VisibilityError {
        sender_fault: true,
        message: "ReceiptHandleIsInvalid".into(),
    })]);
    let lost = CancellationToken::new();
    let hold = Hold::start(extender, "rh".into(), knobs(1_000), lost.clone());
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert!(lost.is_cancelled());
    assert_eq!(hold.loss(), Some(HoldLoss::SenderFault));
}

#[test]
fn stale_envelopes_are_bounded_by_either_clock() {
    let now = chrono::DateTime::parse_from_rfc3339("2026-11-20T00:10:00.000Z")
        .unwrap()
        .timestamp_millis();
    let stale = 120_000;
    assert_eq!(
        stale_bound("2026-11-20T00:07:59.999Z", None, stale, now),
        Some(StaleBound::QueuedAt)
    );
    assert_eq!(
        stale_bound("2026-11-20T00:08:00.000Z", None, stale, now),
        None
    );
    assert_eq!(
        stale_bound("2026-11-20T00:09:59.000Z", Some(now - 120_001), stale, now),
        Some(StaleBound::SentTimestamp)
    );
    assert_eq!(
        stale_bound("2026-11-20T00:09:59.000Z", Some(now - 1_000), stale, now),
        None
    );
}

#[test]
fn receive_attributes_parse_the_cap_and_age_authorities() {
    let mut attributes = HashMap::new();
    attributes.insert(
        MessageSystemAttributeName::ApproximateReceiveCount,
        "3".to_owned(),
    );
    attributes.insert(
        MessageSystemAttributeName::SentTimestamp,
        "1792668000123".to_owned(),
    );
    assert_eq!(
        parse_receive_attributes(Some(&attributes)),
        (Some(3), Some(1_792_668_000_123))
    );
    attributes.insert(
        MessageSystemAttributeName::ApproximateReceiveCount,
        "0".to_owned(),
    );
    attributes.insert(MessageSystemAttributeName::SentTimestamp, "soon".to_owned());
    assert_eq!(parse_receive_attributes(Some(&attributes)), (None, None));
    assert_eq!(parse_receive_attributes(None), (None, None));
}

#[tokio::test]
async fn the_stub_responder_answers_with_the_canned_reply() {
    let env = validate_envelope(
        &json!({
            "v": 1, "agentId": "a", "interfaceId": "web", "prompt": "hi", "generationId": "m",
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-20T00:00:00.000Z"
        }),
        &[InferenceRoute::openrouter("a/b")],
    )
    .unwrap();
    let stream = support::test_stream(false).await;
    let reply = StubResponder::default()
        .respond(
            &env,
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(reply.reply_text, STUB_REPLY_TEXT);
    assert!(reply.extra.is_empty());

    let slow = StubResponder::with_delay(Duration::from_secs(60));
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = slow
        .respond(
            &env,
            tessera::context::LoadedContext::default(),
            stream.emitter(),
            None,
            cancel,
        )
        .await
        .unwrap_err();
    assert!(err.is_retryable(), "{err}");
    assert!(!AttemptError::permanent("x").is_retryable());
}
