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

use it_support::loopback::{
    OUTLET_SECRET, ServedMcp, envelope, fast_knobs, normalized, wait_until,
};
use it_support::{Infra, id_token, inference, token};
use serde_json::{Map, Value, json};
use support::outlet_receiver::{Callback, OutletReceiver};
use tessera::drain::{AttemptError, DrainKnobs, Reply, Responder, STUB_REPLY_TEXT, StubResponder};
use tessera::envelope::Envelope;
use tessera::intake::{Inlet, InletKnobs, InletOutcome, Owners, Push};
use tessera::keys::Keys;
use tessera::steering::{SteeringDeps, SteeringKnobs, drain};
use tessera_auth::{JwtVerifier, test_auth};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_transport::Streams;
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

const SETTLE_WITHIN: Duration = Duration::from_secs(20);

fn id(tag: &str) -> String {
    format!("t7-{tag}-{}", it_support::run_suffix())
}

fn delivered_body(generation_id: &str, applied: &[&str]) -> Value {
    json!({
        "v": 1,
        "agentId": "agent-it",
        "interfaceId": "web",
        "generationId": generation_id,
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

async fn mcp_with_steering(infra: &Infra, bound_id: &str) -> ServedMcp {
    let config = infra.intake_config(64);
    let inlet = infra.inlet(InletKnobs::from(&config));
    let owners = Owners::memory();
    owners
        .bind_generation("agent-it", "it", "agent-it", bound_id)
        .await
        .unwrap();
    let auth = test_auth();
    let verifier = JwtVerifier::from_jwks_value(
        auth.issuer().to_owned(),
        vec![auth.audience().to_owned()],
        &auth.jwks_json(),
    )
    .unwrap();
    let shutdown = CancellationToken::new();
    let router = build_router(McpServerDeps {
        public_url: auth.origin().to_owned(),
        oauth_issuer_url: auth.issuer().to_owned(),
        allowed_origins: vec![auth.origin().to_owned()],
        verifier,
        owners,
        streams: Streams::memory(),
        inlet,
        inference: tessera::config::inference_admission(inference()),
        tasks: None,
        steering: Some(SteeringDeps {
            redis: infra.redis.clone(),
            keys: infra.keys.clone(),
            knobs: SteeringKnobs {
                settled_window_seconds: 900,
                record_ttl_seconds: 900,
                max_text_bytes: 8192,
            },
        }),
        readiness: Some(infra.redis.clone()),
        shutdown: shutdown.clone(),
    });
    ServedMcp::start(router, shutdown).await
}

async fn enqueue_callback(infra: &Infra, generation_id: &str) {
    let inlet = infra.inlet(InletKnobs::from(&infra.intake_config(64)));
    let outcome = inlet
        .push(Push {
            generation_id: generation_id.to_owned(),
            agent_id: "agent-it".into(),
            interface_id: "web".into(),
            envelope_json: normalized(&envelope(generation_id)),
        })
        .await;
    assert_eq!(
        outcome,
        InletOutcome::Accepted {
            promote_failed: false
        }
    );
}

async fn steer(base: &str, generation_id: &str, steering_id: &str, text: &str) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(format!("{base}/mcp"))
        .bearer_auth(token())
        .header("x-id-token", id_token())
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "steer_generation",
                "arguments": {
                    "generationId": generation_id,
                    "steeringId": steering_id,
                    "text": text
                }
            }
        }))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap_or(Value::Null))
}

fn tool_ok_payload(rpc: &Value) -> Value {
    let text = rpc["result"]["content"][0]["text"].as_str().unwrap();
    serde_json::from_str(text).unwrap()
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
            let read = drain(
                &mut self.redis.clone(),
                &self.keys,
                envelope.generation_id(),
            )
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
    let generation_id = id("midgen");
    let mcp = mcp_with_steering(&infra, &generation_id).await;
    let (boundary, entered) = TwoBoundary::new(infra.redis.clone(), infra.keys.clone());
    let drain = infra.start_drain(&receiver.url(), boundary.clone(), fast_knobs());
    enqueue_callback(&infra, &generation_id).await;

    tokio::time::timeout(Duration::from_secs(10), entered)
        .await
        .expect("boundary 1 runs and holds the first model call")
        .expect("boundary 1 signals entry");
    // The retry posts byte-identically: accepted both times, one set member.
    for _ in 0..2 {
        let (status, body) = steer(&mcp.base, &generation_id, "s-mid", "steer the turn").await;
        assert_eq!(status, 200);
        assert_eq!(tool_ok_payload(&body)["accepted"], true);
    }
    boundary.go.notify_one();

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(
        only(&callbacks).body,
        delivered_body(&generation_id, &["s-mid"])
    );
    assert_eq!(
        *boundary.reads.lock().unwrap(),
        vec![Vec::<String>::new(), vec!["steer the turn".to_owned()]],
        "boundary 1 read empty; the mid-generation steer landed on boundary 2"
    );
    {
        let record = infra.record(&generation_id).await;
        assert!(
            !record.contains_key("steeringCount") && !record.contains_key("steeringJson"),
            "the settle HDEL cleared the pending steering"
        );
    }
    assert_eq!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settled"),
        "every outcome settle writes the settled status"
    );
    let (status, body) = steer(&mcp.base, &generation_id, "s-late", "too late").await;
    assert_eq!(status, 200);
    assert_eq!(body["result"]["isError"], true);
    {
        let record = infra.record(&generation_id).await;
        assert!(
            !record.contains_key("steeringCount") && !record.contains_key("steeringJson"),
            "the refused post appended nothing"
        );
    }
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    mcp.stop().await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn post_settle_steering_409s_then_accepts_after_the_mark_expires() {
    let infra = Infra::new(false).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let generation_id = id("expire");
    let mcp = mcp_with_steering(&infra, &generation_id).await;
    let knobs = DrainKnobs {
        record_ttl_seconds: 2,
        ..fast_knobs()
    };
    let drain = infra.start_drain(&receiver.url(), StubResponder::default(), knobs);
    enqueue_callback(&infra, &generation_id).await;

    receiver.wait_for(1, SETTLE_WITHIN).await;
    // The outlet post precedes the marks MULTI, so the mark may land just
    // after the callback: wait for it while the 2 s TTL still holds.
    wait_until(Duration::from_secs(10), "the settled status", || async {
        infra.record_status(&generation_id).await.as_deref() == Some("settled")
    })
    .await;
    let (status, body) = steer(&mcp.base, &generation_id, "s-late", "too late").await;
    assert_eq!(status, 200);
    assert_eq!(body["result"]["isError"], true);
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(callbacks.len(), 1);
    wait_until(
        Duration::from_secs(10),
        "the settled-mark to expire",
        || async { infra.record_status(&generation_id).await.is_none() },
    )
    .await;
    let (status, body) = steer(&mcp.base, &generation_id, "s-after", "back again").await;
    assert_eq!(status, 200, "mark expiry returns late posts to accepted");
    assert_eq!(tool_ok_payload(&body)["accepted"], true);
    let members: Vec<Value> =
        serde_json::from_str(infra.record(&generation_id).await["steeringJson"].as_str())
            .expect("pending steering rides the record as JSON");
    assert_eq!(members.len(), 1);
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    mcp.stop().await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}
