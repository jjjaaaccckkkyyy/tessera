//! Steering through the loopback drain seam: a steer posted mid-generation
//! lands on the next processing boundary (never the in-flight batch), rides
//! the outcome as `steering.applied`, and late posts 409 once the
//! settled-mark exists — then 202 again after the mark expires.
//! `cargo test --features it-sqs` (needs TEST_REDIS_URL + TEST_SQS_ENDPOINT_URL).

#![cfg(feature = "it-sqs")]

mod it_support;
mod support;

use std::sync::Mutex;
use std::time::Duration;

use it_support::loopback::{OUTLET_SECRET, ServedDoor, envelope, fast_knobs, wait_until};
use it_support::{Infra, token};
use serde_json::{Map, Value, json};
use support::outlet_receiver::{Callback, OutletReceiver};
use tessera::drain::{AttemptError, DrainKnobs, Reply, Responder, STUB_REPLY_TEXT, StubResponder};
use tessera::envelope::Envelope;
use tessera::intake::InletKnobs;
use tessera::keys::Keys;
use tessera::steering::{SteeringDeps, SteeringKnobs, drain};
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

const SETTLE_WITHIN: Duration = Duration::from_secs(20);

fn id(tag: &str) -> String {
    format!("t7-{tag}-{}", it_support::run_suffix())
}

fn delivered_body(message_id: &str, applied: &[&str]) -> Value {
    json!({
        "v": 1,
        "agentId": "agent-it",
        "interfaceId": "web",
        "messageId": message_id,
        "outcome": "delivered",
        "replyText": STUB_REPLY_TEXT,
        "steering": {"applied": applied},
    })
}

fn only(callbacks: &[Callback]) -> &Callback {
    assert_eq!(
        callbacks.len(),
        1,
        "exactly one callback: {:?}",
        callbacks.iter().map(|c| &c.body).collect::<Vec<_>>()
    );
    assert!(callbacks[0].verified, "the digest proof must verify");
    &callbacks[0]
}

async fn door_with_steering(infra: &Infra) -> ServedDoor {
    let config = infra.intake_config(64);
    let inlet = infra.inlet(InletKnobs::from(&config));
    let catalog =
        tessera::outlet::OutletCatalog::from_json(Some(r#"[{"service":"callback"}]"#)).unwrap();
    let door = tessera::intake::Door::new(
        config,
        it_support::inference(),
        inlet,
        tessera::intake::Access::harness(tessera_auth::test_auth()),
    )
    .with_outlet_catalog(catalog)
    .with_steering(SteeringDeps {
        redis: infra.redis.clone(),
        keys: infra.keys.clone(),
        knobs: SteeringKnobs {
            settled_window_seconds: 900,
            record_ttl_seconds: 900,
            max_text_bytes: 8192,
        },
    });
    ServedDoor::start(door).await
}

async fn steer(base: &str, message_id: &str, steering_id: &str, text: &str) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(format!("{base}/v1/envelopes/{message_id}/steering"))
        .bearer_auth(token())
        .json(&json!({"steeringId": steering_id, "text": text}))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap_or(Value::Null))
}

/// A generation loop with two steering boundaries and a held first model
/// call: boundary 1 drains, the test posts mid-generation, boundary 2
/// drains again. It stands in for the rig tool loop's (T11/T12) boundary
/// discipline at the loopback seam; production single-shot generation
/// probes the start boundary in `GenerationResponder`.
struct TwoBoundary {
    redis: redis::aio::ConnectionManager,
    keys: Keys,
    entered: Mutex<Option<oneshot::Sender<()>>>,
    go: Notify,
    reads: Mutex<Vec<Vec<String>>>,
}

impl TwoBoundary {
    fn new(
        redis: redis::aio::ConnectionManager,
        keys: Keys,
    ) -> (std::sync::Arc<Self>, oneshot::Receiver<()>) {
        let (tx, rx) = oneshot::channel();
        (
            std::sync::Arc::new(Self {
                redis,
                keys,
                entered: Mutex::new(Some(tx)),
                go: Notify::new(),
                reads: Mutex::new(Vec::new()),
            }),
            rx,
        )
    }
}

impl Responder for TwoBoundary {
    async fn respond(
        &self,
        envelope: &Envelope,
        _context: tessera::context::LoadedContext,
        _emitter: tessera::outlet::OutletEmitter,
        _delivery_count: Option<u32>,
        cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        let boundary = || async {
            let read = drain(&mut self.redis.clone(), &self.keys, envelope.message_id())
                .await
                .map_err(|error| AttemptError::Retryable(error.to_string()))?;
            self.reads.lock().unwrap().push(
                read.entries
                    .iter()
                    .map(|entry| entry.text.clone())
                    .collect(),
            );
            Ok::<_, AttemptError>(read)
        };
        // Boundary 1: the attempt starts clean.
        let _first = boundary().await?;
        if let Some(tx) = self.entered.lock().unwrap().take() {
            let _ = tx.send(());
        }
        // The held first model call: a steer posted now must wait for the
        // next boundary, never joining the in-flight batch.
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                return Err(AttemptError::Retryable("attempt cancelled".into()));
            }
            () = self.go.notified() => {}
        }
        // Boundary 2: the mid-generation steer lands here.
        let second = boundary().await?;
        let mut extra = Map::new();
        let applied: Vec<String> = second
            .entries
            .iter()
            .map(|entry| entry.steering_id.clone())
            .collect();
        if !applied.is_empty() {
            extra.insert("steering".into(), json!({"applied": applied}));
        }
        Ok(Reply {
            reply_text: STUB_REPLY_TEXT.into(),
            extra,
            span_context: None,
        })
    }
}

#[tokio::test]
async fn mid_generation_steer_lands_on_the_next_boundary_and_rides_applied() {
    let infra = Infra::new(false).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let door = door_with_steering(&infra).await;
    let (boundary, entered) = TwoBoundary::new(infra.redis.clone(), infra.keys.clone());
    let drain = infra.start_drain(&receiver.url(), boundary.clone(), fast_knobs());
    let message_id = id("midgen");
    let (status, _) = door.post(&envelope(&message_id)).await;
    assert_eq!(status, 202);

    tokio::time::timeout(Duration::from_secs(10), entered)
        .await
        .expect("boundary 1 runs and holds the first model call")
        .expect("boundary 1 signals entry");
    // The retry posts byte-identically: 202 both times, one set member.
    for _ in 0..2 {
        let (status, body) = steer(&door.base, &message_id, "s-mid", "steer the turn").await;
        assert_eq!(status, 202);
        assert_eq!(body, json!({"accepted": true}));
    }
    boundary.go.notify_one();

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(
        only(&callbacks).body,
        delivered_body(&message_id, &["s-mid"])
    );
    assert_eq!(
        *boundary.reads.lock().unwrap(),
        vec![Vec::<String>::new(), vec!["steer the turn".to_owned()]],
        "boundary 1 read empty; the mid-generation steer landed on boundary 2"
    );
    {
        let record = infra.record(&message_id).await;
        assert!(
            !record.contains_key("steeringCount") && !record.contains_key("steeringJson"),
            "the settle HDEL cleared the pending steering"
        );
    }
    assert_eq!(
        infra.record_status(&message_id).await.as_deref(),
        Some("settled"),
        "every outcome settle writes the settled status"
    );
    let (status, body) = steer(&door.base, &message_id, "s-late", "too late").await;
    assert_eq!(status, 409);
    assert_eq!(body, json!({"error": "settled"}));
    {
        let record = infra.record(&message_id).await;
        assert!(
            !record.contains_key("steeringCount") && !record.contains_key("steeringJson"),
            "the refused post appended nothing"
        );
    }
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    door.stop().await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn post_settle_steering_409s_then_accepts_after_the_mark_expires() {
    let infra = Infra::new(false).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let door = door_with_steering(&infra).await;
    let knobs = DrainKnobs {
        record_ttl_seconds: 2,
        ..fast_knobs()
    };
    let drain = infra.start_drain(&receiver.url(), StubResponder::default(), knobs);
    let message_id = id("expire");
    let (status, _) = door.post(&envelope(&message_id)).await;
    assert_eq!(status, 202);

    receiver.wait_for(1, SETTLE_WITHIN).await;
    // The outlet post precedes the marks MULTI, so the mark may land just
    // after the callback: wait for it while the 2 s TTL still holds.
    wait_until(Duration::from_secs(10), "the settled status", || async {
        infra.record_status(&message_id).await.as_deref() == Some("settled")
    })
    .await;
    let (status, body) = steer(&door.base, &message_id, "s-late", "too late").await;
    assert_eq!(status, 409);
    assert_eq!(body, json!({"error": "settled"}));
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(callbacks.len(), 1);
    wait_until(
        Duration::from_secs(10),
        "the settled-mark to expire",
        || async { infra.record_status(&message_id).await.is_none() },
    )
    .await;
    let (status, body) = steer(&door.base, &message_id, "s-after", "back again").await;
    assert_eq!(status, 202, "mark expiry returns late posts to 202-silent");
    assert_eq!(body, json!({"accepted": true}));
    let members: Vec<Value> =
        serde_json::from_str(infra.record(&message_id).await["steeringJson"].as_str())
            .expect("pending steering rides the record as JSON");
    assert_eq!(members.len(), 1);
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    door.stop().await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}
