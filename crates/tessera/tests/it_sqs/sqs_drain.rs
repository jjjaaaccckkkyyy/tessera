//! The drain at the loopback seam against real Redis and LocalStack:
//! envelope in (through the door or straight onto the queue), stub or
//! scripted generation, outcome out through a loopback Outlet receiver that
//! verifies every Digest proof.
//! `cargo test --features it-sqs` (needs TEST_REDIS_URL + TEST_SQS_ENDPOINT_URL).

use crate::it_support;
use crate::support;

use std::time::{Duration, Instant};

use it_support::loopback::{
    OUTLET_SECRET, Scripted, Step, envelope, fast_knobs, normalized, wait_until,
};
use it_support::{Infra, localstack_config, redis_url, run_suffix, sqs_endpoint};
use serde_json::{Value, json};
use support::outlet_receiver::{Callback, OutletReceiver};
use tessera::drain::{
    AttemptError, DrainKnobs, GenerationResponder, Reply, Responder, STUB_REPLY_TEXT,
    StubResponder, VisibilityExtender,
};
use tessera::envelope::Envelope;
use tokio_util::sync::CancellationToken;

const SETTLE_WITHIN: Duration = Duration::from_secs(20);

fn delivered_body(generation_id: &str) -> Value {
    json!({
        "v": 1,
        "userId": "agent-it",
        "interfaceId": "web",
        "generationId": generation_id,
        "outcome": "delivered",
        "replyText": STUB_REPLY_TEXT,
    })
}

fn failed_body(generation_id: &str, error: &str) -> Value {
    json!({
        "v": 1,
        "userId": "agent-it",
        "interfaceId": "web",
        "generationId": generation_id,
        "outcome": "failed-deterministic",
        "error": error,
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

fn id(tag: &str) -> String {
    format!("{tag}-{}", run_suffix())
}

#[tokio::test]
async fn a_queued_envelope_produces_exactly_one_verified_callback_through_the_inlet() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let inlet = infra.inlet(tessera::intake::InletKnobs::from(&infra.intake_config(16)));
    let drain = infra.start_drain(&receiver.url(), StubResponder::default(), fast_knobs());
    let generation_id = id("door");
    let wire = envelope(&generation_id);
    let outcome = tessera::intake::Inlet::push(
        &inlet,
        tessera::intake::Push {
            generation_id: generation_id.clone(),
            user_id: "agent-it".into(),
            interface_id: "web".into(),
            envelope_json: normalized(&wire),
        },
    )
    .await;
    assert_eq!(
        outcome,
        tessera::intake::InletOutcome::Accepted {
            promote_failed: false
        }
    );

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_millis(1200)).await;
    let callback = only(&callbacks);
    assert_eq!(callback.path, "/cb");
    assert_eq!(callback.body, delivered_body(&generation_id));
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert_eq!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settled")
    );
    let ttl = infra
        .ttl(&infra.keys.generation_record(&generation_id))
        .await;
    assert!((3590..=3600).contains(&ttl), "record ttl {ttl}");
    assert_eq!(
        infra
            .record(&generation_id)
            .await
            .get("verdict")
            .map(String::as_str),
        Some("accomplished")
    );
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn heartbeats_hold_a_slow_generation_without_redelivery() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    // Five seconds of generation against a two-second visibility window:
    // only the heartbeats keep the second loop from receiving it again.
    let responder = Scripted::always(Step::Delay(Duration::from_secs(5)));
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let generation_id = id("slow");
    infra.send_envelope(&envelope(&generation_id)).await;

    responder.wait_calls(1, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        infra.queue_counts().await,
        (0, 1),
        "held invisible past its window"
    );
    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_millis(1200)).await;
    assert_eq!(only(&callbacks).body, delivered_body(&generation_id));
    assert_eq!(responder.calls(), 1, "no redelivery while held");
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

/// Twelve concurrent beats over real receipts resolve through the batcher
/// (10 + 2 chunks against the loopback endpoint).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_beats_share_batch_calls() {
    let infra = Infra::with_dlq(30).await;
    let fabric = infra.fabric();
    for i in 0..12 {
        fabric
            .send(&format!("beat-{i}"))
            .await
            .expect("loopback send works");
    }
    let mut receipts = Vec::new();
    for _ in 0..12 {
        let received = fabric
            .receive(1, 30)
            .await
            .expect("loopback receive works")
            .expect("a message is waiting");
        receipts.push(received.receipt_handle);
    }
    let outcomes =
        futures::future::join_all(receipts.iter().map(|receipt| fabric.extend(receipt, 30))).await;
    for outcome in outcomes {
        outcome.expect("every batched beat resolves");
    }
    infra.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kill_mid_generation_redelivers_and_still_settles_exactly_once() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let generation_id = id("kill");
    infra.send_envelope(&envelope(&generation_id)).await;

    // The doomed drain gets its own runtime and clients; shutting that
    // runtime down drops every task mid-flight, as a process kill would:
    // no settle, no visibility release, heartbeats simply stop.
    let doomed = Scripted::always(Step::Hang);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (queue_url, prefix, outlet_url) = (
        infra.queue_url.clone(),
        infra.prefix.clone(),
        receiver.url(),
    );
    let responder = doomed.clone();
    runtime.spawn(async move {
        let redis = tessera::redis_client::connect(&redis_url()).await.unwrap();
        let sdk = localstack_config().await;
        let context = tessera::context::ContextStore::memory(
            tessera::keys::Keys::with_prefix(&prefix),
            2592000,
        );
        let context_loader: std::sync::Arc<dyn tessera::context::ContextLoader> =
            std::sync::Arc::new(context.clone());
        let parts = tessera::drain::DrainParts {
            context,
            context_loader,
            redis,
            keys: tessera::keys::Keys::with_prefix(&prefix),
            fabric: tessera::sqs::SqsFabric::new(&sdk, &queue_url),
            outlet_registry: it_support::loopback::outlet_registry(&outlet_url),
            responder,
            default_route: it_support::inference().default_route,
            store: None,
            usage: None,
            durable_usage: None,
            compactor: None,
        };
        let _drain = tessera::drain::start(parts, fast_knobs());
        std::future::pending::<()>().await;
    });
    doomed.wait_calls(1, Duration::from_secs(15)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    runtime.shutdown_background();

    let survivor = Scripted::always(Step::Reply);
    let drain = infra.start_drain(&receiver.url(), survivor.clone(), fast_knobs());
    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(only(&callbacks).body, delivered_body(&generation_id));
    assert_eq!((doomed.calls(), survivor.calls()), (1, 1));
    assert_eq!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settled")
    );
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn the_ninth_delivery_settles_delivery_cap_exceeded_and_the_redrive_keeps_a_dlq_copy() {
    let infra = Infra::with_dlq(1).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Retryable);
    let knobs = DrainKnobs {
        loops: 1,
        concurrency: 1,
        visibility_seconds: 1,
        heartbeat_interval: Duration::from_millis(300),
        ..fast_knobs()
    };
    let drain = infra.start_drain(&receiver.url(), responder.clone(), knobs);
    let generation_id = id("cap");
    let wire = envelope(&generation_id);
    infra.send_envelope(&wire).await;

    receiver.wait_for(1, Duration::from_secs(60)).await;
    let callback = only(&receiver.received()).clone();
    assert_eq!(
        callback.body,
        failed_body(&generation_id, "delivery-cap-exceeded")
    );
    assert_eq!(responder.calls(), 8, "deliveries up to the cap run");
    wait_until(Duration::from_secs(5), "the settled status", || async {
        infra.record_status(&generation_id).await.as_deref() == Some("settled")
    })
    .await;
    assert_eq!(
        infra
            .record(&generation_id)
            .await
            .get("verdict")
            .map(String::as_str),
        Some("failed")
    );
    // Not deleted: the next receive past maxReceiveCount moves it to the DLQ.
    let dlq = infra.dlq_body(Duration::from_secs(20)).await;
    assert_eq!(dlq.as_deref(), Some(normalized(&wire).as_str()));
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(callbacks.len(), 1, "the cap settles once");
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

/// Records whether the push's steering set existed when generation began.
struct SteeringProbe {
    infra_redis: redis::aio::ConnectionManager,
    key: String,
    seen: std::sync::Mutex<Vec<bool>>,
}

impl Responder for SteeringProbe {
    async fn respond(
        &self,
        _envelope: &Envelope,
        _context: tessera::context::LoadedContext,
        _emitter: tessera::outlet::OutletEmitter,
        _delivery_count: Option<u32>,
        _cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        let exists: i64 = redis::cmd("HEXISTS")
            .arg(&self.key)
            .arg("steeringJson")
            .query_async(&mut self.infra_redis.clone())
            .await
            .unwrap();
        let mut seen = self.seen.lock().unwrap();
        seen.push(exists == 1);
        if seen.len() == 1 {
            Err(AttemptError::Retryable("first attempt fails".into()))
        } else {
            Ok(Reply::text(STUB_REPLY_TEXT))
        }
    }
}

#[tokio::test]
async fn a_retryable_failure_settles_nothing_and_its_redelivery_clears_steering_at_claim() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let generation_id = id("retry");
    let _: () = redis::cmd("HSET")
        .arg(infra.keys.generation_record(&generation_id))
        .arg("steeringCount")
        .arg(1)
        .arg("steeringJson")
        .arg(r#"["{\"steeringId\":\"s1\",\"text\":\"early\"}"]"#)
        .query_async(&mut infra.redis.clone())
        .await
        .unwrap();
    let probe = std::sync::Arc::new(SteeringProbe {
        infra_redis: infra.redis.clone(),
        key: infra.keys.generation_record(&generation_id),
        seen: std::sync::Mutex::default(),
    });
    let drain = infra.start_drain(&receiver.url(), probe.clone(), fast_knobs());
    infra.send_envelope(&envelope(&generation_id)).await;

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(only(&callbacks).body, delivered_body(&generation_id));
    assert_eq!(
        *probe.seen.lock().unwrap(),
        vec![true, false],
        "a first delivery keeps pre-arrival steering; the redelivery drops it at claim"
    );
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn poison_bodies_are_deleted_without_a_callback_or_a_mark() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Reply);
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let generation_id = id("poison");
    let mut invalid = envelope(&generation_id);
    invalid["interfaceId"] = json!("");
    infra.send_raw("{not json").await;
    infra.send_raw(&invalid.to_string()).await;

    infra.wait_queue_empty(Duration::from_secs(15)).await;
    assert!(
        receiver
            .settle_quietly(Duration::from_secs(2))
            .await
            .is_empty()
    );
    assert_eq!(responder.calls(), 0);
    assert_ne!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settled")
    );
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn a_stale_envelope_settles_stale_envelope_dropped_without_generating() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Reply);
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let generation_id = id("stale");
    let mut wire = envelope(&generation_id);
    wire["queuedAt"] = json!("2020-01-01T00:00:00.000Z");
    infra.send_envelope(&wire).await;

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(
        only(&callbacks).body,
        failed_body(&generation_id, "stale-envelope-dropped")
    );
    assert_eq!(responder.calls(), 0);
    assert_eq!(
        infra
            .record(&generation_id)
            .await
            .get("verdict")
            .map(String::as_str),
        Some("expired")
    );
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn a_deterministic_failure_posts_its_error_then_deletes() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Permanent("model refused the request"));
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let generation_id = id("permanent");
    infra.send_envelope(&envelope(&generation_id)).await;

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_millis(1200)).await;
    assert_eq!(
        only(&callbacks).body,
        failed_body(&generation_id, "model refused the request")
    );
    assert_eq!(responder.calls(), 1);
    assert_eq!(
        infra
            .record(&generation_id)
            .await
            .get("verdict")
            .map(String::as_str),
        Some("failed")
    );
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn an_exhausted_outlet_loses_the_reply_but_the_mark_and_delete_still_land() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    receiver.set_default_status(500);
    let responder = Scripted::always(Step::Reply);
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let generation_id = id("lost");
    infra.send_envelope(&envelope(&generation_id)).await;

    receiver.wait_for(3, SETTLE_WITHIN).await;
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert_eq!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settled")
    );
    assert_eq!(
        receiver
            .settle_quietly(Duration::from_millis(1200))
            .await
            .len(),
        3
    );
    assert_eq!(responder.calls(), 1, "a lost reply is never regenerated");
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn shutdown_aborts_a_parked_poll_at_once() {
    let infra = Infra::with_dlq(2).await;
    let knobs = DrainKnobs {
        receive_wait_seconds: 10,
        ..fast_knobs()
    };
    let drain = infra.start_drain("http://127.0.0.1:9/cb", StubResponder::default(), knobs);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let started = Instant::now();
    assert!(drain.shutdown().await);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    infra.teardown().await;
}

#[tokio::test]
async fn shutdown_lets_an_in_flight_attempt_settle_inside_the_grace() {
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Delay(Duration::from_millis(1_500)));
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let generation_id = id("graceful");
    infra.send_envelope(&envelope(&generation_id)).await;
    responder.wait_calls(1, Duration::from_secs(10)).await;

    assert!(drain.shutdown().await, "settled inside the grace");
    assert_eq!(
        only(&receiver.received()).body,
        delivered_body(&generation_id)
    );
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    infra.teardown().await;
}

#[tokio::test]
async fn past_the_grace_an_attempt_is_cancelled_unsettled_and_its_message_released() {
    let infra = Infra::with_dlq(30).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Hang);
    // One loop and one slot: the loop waits on the pool, not in a long poll
    // that LocalStack could still answer with the released message.
    let knobs = DrainKnobs {
        loops: 1,
        concurrency: 1,
        visibility_seconds: 30,
        shutdown_grace: Duration::from_millis(300),
        ..fast_knobs()
    };
    let drain = infra.start_drain(&receiver.url(), responder.clone(), knobs);
    let generation_id = id("grace");
    let wire = envelope(&generation_id);
    infra.send_envelope(&wire).await;
    responder.wait_calls(1, Duration::from_secs(10)).await;

    assert!(!drain.shutdown().await, "the grace ran out");
    assert!(
        receiver.received().is_empty(),
        "a cancelled attempt never posts"
    );
    assert_ne!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settled")
    );
    // Released to visibility 0, not left for its 30 s window.
    let (body, count) = infra.receive_raw(3).await.expect("released for redelivery");
    assert_eq!(
        (body.as_str(), count),
        (normalized(&wire).as_str(), Some(2))
    );
    infra.teardown().await;
}

struct DaemonFixture {
    db: aws_sdk_dynamodb::Client,
    table: String,
    context: String,
    config: tempfile::NamedTempFile,
    token: String,
    id_token: String,
}

impl DaemonFixture {
    async fn new() -> Self {
        use aws_sdk_dynamodb::types::{
            AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType,
        };
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        use p256::ecdsa::signature::Signer;
        use p256::ecdsa::{Signature, SigningKey};
        use p256::pkcs8::EncodePrivateKey;
        let db = aws_sdk_dynamodb::Client::new(&localstack_config().await);
        let table = format!("tessera-it-auth-{}", uuid::Uuid::new_v4());
        let context = format!("tessera-it-context-{}", uuid::Uuid::new_v4());
        db.create_table()
            .table_name(&table)
            .billing_mode(BillingMode::PayPerRequest)
            .attribute_definitions(
                AttributeDefinition::builder()
                    .attribute_name("pk")
                    .attribute_type(ScalarAttributeType::S)
                    .build()
                    .unwrap(),
            )
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name("pk")
                    .key_type(KeyType::Hash)
                    .build()
                    .unwrap(),
            )
            .send()
            .await
            .unwrap();
        tessera::context::ensure_context_table(&db, &context)
            .await
            .unwrap();
        let mut config = tempfile::NamedTempFile::new().unwrap();
        let mut seed = [0; 32];
        for chunk in seed.chunks_mut(16) {
            chunk.copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        }
        let key = SigningKey::from_bytes(&seed.into()).unwrap();
        let origin = "https://example.test";
        let pem = key.to_pkcs8_pem(Default::default()).unwrap();
        serde_json::to_writer(&mut config, &json!({
            "origin":origin,"rpId":"example.test","mailUrl":"https://mail.example.test","mailToken":"test-only",
            "cookieSecret":uuid::Uuid::new_v4().to_string(),
            "table":table,"audience":origin,"issuer":origin,
            "signingKeys":[{"kid":"test","active":true,"privateKeyPem":pem.as_str()}],
            "clients":[{"clientId":"itest","redirectUris":["https://example.test/callback"]}]
        })).unwrap();
        let now = chrono::Utc::now().timestamp();
        let sign_jwt = |typ: &str, claims: Value| {
            let header = URL_SAFE_NO_PAD.encode(
                serde_json::to_vec(&json!({"alg":"ES256","typ":typ,"kid":"test"})).unwrap(),
            );
            let claims = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
            let input = format!("{header}.{claims}");
            let sig: Signature = key.sign(input.as_bytes());
            let signature = URL_SAFE_NO_PAD.encode(sig.to_bytes());
            format!("{input}.{signature}")
        };
        let token = sign_jwt(
            "at+jwt",
            json!({
                "iss":origin,"aud":origin,"sub":"it-user","client_id":"itest","iat":now,"exp":now+300,
                "jti":uuid::Uuid::new_v4().to_string(),
                "scope":"openid prompts:write tasks:read steering:write outlets:write outlets:read"
            }),
        );
        let id_token = sign_jwt(
            "JWT",
            json!({
                "iss":origin,"aud":"itest","sub":"it-user","user_id":"it-user","iat":now,"exp":now+300,
                "jti":uuid::Uuid::new_v4().to_string()
            }),
        );
        Self {
            db,
            table,
            context,
            config,
            token,
            id_token,
        }
    }

    async fn push(&self, port: u16, generation_id: &str) -> (String, String) {
        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{port}");
        let body = http
            .post(format!("{base}/mcp"))
            .bearer_auth(&self.token)
            .header("x-id-token", &self.id_token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "send_prompt",
                    "arguments": {
                        "generationId": generation_id,
                        "prompt": "hello there",
                        "interfaceId": "web",
                        "waitForReply": false
                    }
                }
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let sc = &body["result"]["structuredContent"];
        assert_eq!(
            sc["accepted"],
            json!(true),
            "unexpected MCP response: {body}"
        );
        (
            sc["userId"].as_str().unwrap().to_owned(),
            sc["outletId"].as_str().unwrap().to_owned(),
        )
    }

    async fn teardown(self) {
        for name in [self.table, self.context] {
            self.db
                .delete_table()
                .table_name(name)
                .send()
                .await
                .unwrap();
        }
    }
}

struct RoleProcess {
    role: &'static str,
    child: tokio::process::Child,
    logs: tokio::task::JoinHandle<Vec<String>>,
}

impl RoleProcess {
    fn send_sigterm(&self) {
        let pid = self.child.id().expect("child pid").to_string();
        let status = std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap();
        assert!(status.success(), "kill -TERM {pid} ({}) failed", self.role);
    }

    async fn wait_clean(mut self, within: Duration) -> String {
        let exit = tokio::time::timeout(within, self.child.wait())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "tessera {} stops within {} s of SIGTERM",
                    self.role,
                    within.as_secs()
                )
            })
            .unwrap();
        let logs = self.logs.await.unwrap().join("\n");
        assert!(
            exit.success(),
            "tessera {} exit {exit:?}\n{logs}",
            self.role
        );
        logs
    }
}

async fn spawn_role(
    role: &'static str,
    envs: &[(&str, &str)],
    remove_envs: &[&str],
    ready_marker: &str,
    parse_port: bool,
) -> (RoleProcess, Option<u16>) {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_tessera"));
    cmd.arg(role)
        .env("TESSERA_NO_DOTENV", "1")
        .env_remove("TESSERA_ENV_FILE")
        .env("RUST_LOG", "info");
    for key in remove_envs {
        cmd.env_remove(key);
    }
    for (key, value) in envs {
        cmd.env(key, value);
    }
    let mut child = cmd
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let port = tokio::time::timeout(Duration::from_secs(30), async {
        let mut seen = Vec::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.contains(ready_marker) {
                if parse_port {
                    let at = line.find("port=").expect("port field") + 5;
                    let parsed = line[at..]
                        .split_whitespace()
                        .next()
                        .unwrap()
                        .parse::<u16>()
                        .unwrap();
                    return Some(parsed);
                }
                return None;
            }
            seen.push(line);
        }
        panic!(
            "tessera {role} exited before `{ready_marker}`:\n{}",
            seen.join("\n")
        );
    })
    .await
    .unwrap_or_else(|_| panic!("tessera {role} ready (`{ready_marker}`) within 30 s"));
    let logs = tokio::spawn(async move {
        let mut seen = Vec::new();
        while let Ok(Some(line)) = lines.next_line().await {
            seen.push(line);
        }
        seen
    });
    (RoleProcess { role, child, logs }, port)
}

async fn spawn_split_stack(
    infra: &Infra,
    fixture: &DaemonFixture,
    mock_base_url: &str,
    model: Option<&str>,
) -> (RoleProcess, RoleProcess, RoleProcess, RoleProcess, u16, u16) {
    // LocalStack hands back a `*.localhost.localstack.cloud` URL, which the
    // https-or-loopback rule refuses; the path-style loopback form is the same queue.
    let queue_name = infra.queue_url.rsplit('/').next().unwrap();
    let queue_url = format!(
        "{}/000000000000/{queue_name}",
        sqs_endpoint().trim_end_matches('/')
    );
    let auth_config_path = fixture.config.path().to_str().unwrap().to_owned();
    let sqs_ep = sqs_endpoint();
    let redis_uri = redis_url();

    let (http_proc, http_port) = spawn_role(
        "http",
        &[
            ("INTAKE_PORT", "0"),
            ("AUTH_CONFIG_FILE", &auth_config_path),
            ("RUN_SQS_S3_ENDPOINT_URL", &sqs_ep),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
        &[
            "REDIS_URI",
            "REDIS_KEY_PREFIX",
            "ENVELOPE_QUEUE_URL",
            "OPENROUTER_API_KEY",
            "OPENROUTER_BASE_URL",
            "OPENROUTER_MODEL",
            "ISOQUANT_API_KEY",
            "CONTEXT_TABLE",
            "S3_CLAIM_CHECK_BUCKET",
            "AUTH_TABLE_NAME",
            "CALLBACK_URL",
            "CALLBACK_SECRET",
        ],
        "tessera-http listening",
        true,
    )
    .await;
    let http_port = http_port.expect("http port");
    let jwks_url = format!("http://127.0.0.1:{http_port}/.well-known/jwks.json");

    let mut mcp_envs = vec![
        ("MCP_SERVER_PORT", "0"),
        ("LIVE_PUSH_PORT", "0"),
        ("MCP_PUBLIC_URL", "http://127.0.0.1:0"),
        ("OAUTH_ISSUER_URL", "https://example.test"),
        ("OAUTH_AUDIENCE", "https://example.test"),
        ("OAUTH_JWKS_URL", jwks_url.as_str()),
        ("AUTH_TABLE_NAME", fixture.table.as_str()),
        ("CONTEXT_TABLE", fixture.context.as_str()),
        ("ENVELOPE_QUEUE_URL", queue_url.as_str()),
        ("REDIS_URI", redis_uri.as_str()),
        ("REDIS_KEY_PREFIX", infra.prefix.as_str()),
        ("RUN_SQS_S3_ENDPOINT_URL", sqs_ep.as_str()),
        ("AWS_REGION", "us-east-1"),
        ("AWS_ACCESS_KEY_ID", "test"),
        ("AWS_SECRET_ACCESS_KEY", "test"),
    ];
    let mut mcp_remove = vec![
        "AUTH_CONFIG_FILE",
        "OPENROUTER_API_KEY",
        "OPENROUTER_BASE_URL",
        "ISOQUANT_API_KEY",
        "S3_CLAIM_CHECK_BUCKET",
        "CALLBACK_URL",
        "CALLBACK_SECRET",
    ];
    if let Some(model) = model {
        mcp_envs.push(("OPENROUTER_MODEL", model));
    } else {
        mcp_remove.push("OPENROUTER_MODEL");
    }
    let (mcp_proc, mcp_port) = spawn_role(
        "mcp",
        &mcp_envs,
        &mcp_remove,
        "tessera-mcp-server listening",
        true,
    )
    .await;
    let mcp_port = mcp_port.expect("mcp port");

    let (sse_proc, sse_port) = spawn_role(
        "sse",
        &[
            ("SSE_GATEWAY_PORT", "0"),
            ("LIVE_PUSH_PORT", "0"),
            ("SSE_PUBLIC_URL", "http://127.0.0.1:0"),
            ("SSE_DRAIN_WINDOW_MS", "200"),
            ("OAUTH_ISSUER_URL", "https://example.test"),
            ("OAUTH_AUDIENCE", "https://example.test"),
            ("OAUTH_JWKS_URL", jwks_url.as_str()),
            ("CONTEXT_TABLE", fixture.context.as_str()),
            ("REDIS_KEY_PREFIX", infra.prefix.as_str()),
            ("RUN_SQS_S3_ENDPOINT_URL", sqs_ep.as_str()),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
        &[
            "AUTH_CONFIG_FILE",
            "AUTH_TABLE_NAME",
            "REDIS_URI",
            "ENVELOPE_QUEUE_URL",
            "OPENROUTER_API_KEY",
            "OPENROUTER_BASE_URL",
            "OPENROUTER_MODEL",
            "ISOQUANT_API_KEY",
            "S3_CLAIM_CHECK_BUCKET",
            "CALLBACK_URL",
            "CALLBACK_SECRET",
        ],
        "tessera-sse-gateway listening",
        true,
    )
    .await;
    let sse_port = sse_port.expect("sse port");

    let mut worker_envs = vec![
        ("WORKER_HEALTH_PORT", "0"),
        ("CONTEXT_TABLE", fixture.context.as_str()),
        ("ENVELOPE_QUEUE_URL", queue_url.as_str()),
        ("REDIS_URI", redis_uri.as_str()),
        ("REDIS_KEY_PREFIX", infra.prefix.as_str()),
        ("RUN_SQS_S3_ENDPOINT_URL", sqs_ep.as_str()),
        ("AWS_REGION", "us-east-1"),
        ("AWS_ACCESS_KEY_ID", "test"),
        ("AWS_SECRET_ACCESS_KEY", "test"),
        ("OPENROUTER_API_KEY", "sk-or-test"),
        ("OPENROUTER_BASE_URL", mock_base_url),
    ];
    if let Some(model) = model {
        worker_envs.push(("OPENROUTER_MODEL", model));
    }
    let (worker_proc, _) = spawn_role(
        "worker",
        &worker_envs,
        &[
            "AUTH_CONFIG_FILE",
            "AUTH_TABLE_NAME",
            "MCP_SERVER_PORT",
            "MCP_PUBLIC_URL",
            "OAUTH_ISSUER_URL",
            "OAUTH_AUDIENCE",
            "OAUTH_JWKS_URL",
            "INTAKE_PORT",
            "S3_CLAIM_CHECK_BUCKET",
            "CALLBACK_URL",
            "CALLBACK_SECRET",
        ],
        "tessera-worker draining",
        false,
    )
    .await;

    (
        http_proc,
        mcp_proc,
        sse_proc,
        worker_proc,
        mcp_port,
        sse_port,
    )
}

#[tokio::test]
async fn tessera_run_replays_a_settled_reply_over_sse_and_stops_on_sigterm() {
    let infra = Infra::new(false).await;
    let fixture = DaemonFixture::new().await;
    let mock = support::mock_openai::start().await;
    let (http_proc, mcp_proc, sse_proc, worker_proc, mcp_port, sse_port) =
        spawn_split_stack(&infra, &fixture, &mock.base_url, None).await;

    let generation_id = id("run");
    let (agent, _outlet) = fixture.push(mcp_port, &generation_id).await;
    infra.wait_queue_empty(SETTLE_WITHIN).await;
    let mut feed = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{sse_port}/v1/events"))
        .bearer_auth(&fixture.token)
        .header("x-id-token", &fixture.id_token)
        .header("last-event-id", "0-0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(feed.headers()["content-type"], "text/event-stream");
    let frame = tokio::time::timeout(Duration::from_secs(5), async {
        let mut bytes = Vec::new();
        while !bytes.windows(2).any(|w| w == b"\n\n") {
            bytes.extend(feed.chunk().await.unwrap().unwrap());
        }
        String::from_utf8(bytes).unwrap()
    })
    .await
    .unwrap();
    drop(feed);
    assert!(frame.contains("event: reply"));
    let reply: Value = serde_json::from_str(
        frame
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap(),
    )
    .unwrap();
    let mut expected = delivered_body(&generation_id);
    expected["userId"] = json!(agent);
    expected["replyText"] = serde_json::json!("Hello world");
    expected["usage"] = serde_json::json!({
        "inputTokens": 42,
        "outputTokens": 7,
        "totalTokens": 49,
        "costUsd": 0.000123,
    });
    expected["providerGenerationId"] = serde_json::json!("gen-mock-1");
    assert_eq!(&reply, &expected);
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert_eq!(infra.seen(&generation_id).await.as_deref(), Some("1"));
    assert_eq!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settled")
    );

    http_proc.send_sigterm();
    mcp_proc.send_sigterm();
    sse_proc.send_sigterm();
    worker_proc.send_sigterm();
    let _http_logs = http_proc.wait_clean(Duration::from_secs(15)).await;
    let _mcp_logs = mcp_proc.wait_clean(Duration::from_secs(15)).await;
    let _sse_logs = sse_proc.wait_clean(Duration::from_secs(15)).await;
    let worker_logs = worker_proc.wait_clean(Duration::from_secs(15)).await;
    assert!(worker_logs.contains("drain stopped"), "{worker_logs}");
    assert!(
        worker_logs.contains("tessera-worker stopped"),
        "{worker_logs}"
    );
    fixture.teardown().await;
    infra.teardown().await;
}

#[tokio::test]
async fn tessera_run_settles_an_in_flight_push_before_exiting_on_sigterm() {
    let infra = Infra::new(false).await;
    let fixture = DaemonFixture::new().await;
    let mock = support::mock_openai::start().await;
    // Trickle streams one chunk per ~150 ms, so generation is still in
    // flight when SIGTERM lands instead of racing it.
    let (http_proc, mcp_proc, sse_proc, worker_proc, mcp_port, _sse_port) =
        spawn_split_stack(&infra, &fixture, &mock.base_url, Some("mock/trickle")).await;

    let generation_id = id("run-inflight");
    let (agent, outlet) = fixture.push(mcp_port, &generation_id).await;
    // Wait until the model request arrives: generation is in flight, so the
    // SIGTERM below lands mid-stream rather than on an idle worker.
    tokio::time::timeout(Duration::from_secs(20), async {
        while mock.recorded.bodies().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("generation starts within 20 s");

    http_proc.send_sigterm();
    mcp_proc.send_sigterm();
    sse_proc.send_sigterm();
    worker_proc.send_sigterm();
    let _http_logs = http_proc.wait_clean(Duration::from_secs(30)).await;
    let _mcp_logs = mcp_proc.wait_clean(Duration::from_secs(30)).await;
    let _sse_logs = sse_proc.wait_clean(Duration::from_secs(30)).await;
    let worker_logs = worker_proc.wait_clean(Duration::from_secs(30)).await;
    // No browser was connected at shutdown. The event must still be available.
    let bus_config = tessera_transport::Http2BusConfig::new(
        "tessera-dev-live-push-secret",
        tessera_transport::AllowedPushHosts::loopback(),
    )
    .unwrap();
    let (streams, bus) = tessera_transport::Streams::dynamodb_with_http2(
        fixture.db.clone(),
        fixture.context.clone(),
        &infra.prefix,
        bus_config,
    )
    .unwrap();
    let events = streams.read(&outlet, "0-0").await.unwrap();
    bus.shutdown();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "reply");
    let reply = events.into_iter().next().unwrap().payload;
    let mut expected = delivered_body(&generation_id);
    expected["userId"] = json!(agent);
    expected["replyText"] = serde_json::json!("abcdefgh");
    expected["usage"] = serde_json::json!({
        "inputTokens": 42,
        "outputTokens": 7,
        "totalTokens": 49,
        "costUsd": 0.000123,
    });
    expected["providerGenerationId"] = serde_json::json!("gen-mock-1");
    assert_eq!(&reply, &expected);
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert_eq!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settled")
    );
    assert!(worker_logs.contains("drain stopped"), "{worker_logs}");
    assert!(
        worker_logs.contains("tessera-worker stopped"),
        "{worker_logs}"
    );
    // The shutdown really did land mid-generation: the drain logged the
    // request before the reply was generated.
    let shutdown_at = worker_logs.find("shutdown requested").expect("sigterm log");
    let reply_at = worker_logs.find("reply generated").expect("settle log");
    assert!(
        shutdown_at < reply_at,
        "SIGTERM landed mid-generation:\n{worker_logs}"
    );
    fixture.teardown().await;
    infra.teardown().await;
}

/// The T4 seam: a queued envelope generates a real model reply through the
/// drain and settles it through the loopback outlet with a verified proof.
#[tokio::test]
async fn a_queued_envelope_generates_a_model_reply_end_to_end() {
    use tessera::generation::{Generator, OpenRouterConfig};

    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let mock = support::mock_openai::start().await;
    let responder = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
        ),
        crate::support::generation_config(),
    );
    let drain = infra.start_drain(&receiver.url(), responder, fast_knobs());
    let generation_id = id("model");
    infra.send_envelope(&envelope(&generation_id)).await;

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_millis(1200)).await;
    let callback = only(&callbacks);
    assert_eq!(
        callback.body,
        json!({
            "v": 1,
            "userId": "agent-it",
            "interfaceId": "web",
            "generationId": generation_id,
            "outcome": "delivered",
            "replyText": "Hello world",
            "providerGenerationId": "gen-mock-1",
        })
    );
    let (_, body) = mock.recorded.last().await;
    let roles: Vec<&str> = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        vec!["system", "system", "system", "system", "user"],
        "core, persona, tools guide, identity, then the incoming message with ambient reminder"
    );
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

// --- T8: claim-check rehydrate, reply-to, and usage -------------------------

use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};
use tessera::claim_check::claim_check_key;
use tessera::usage::{UsageFrame, UsageLedger};

/// An envelope whose normalized bytes exceed the SQS inline bound, so a
/// pointer over it passes the claim-check schema.
fn big_envelope(generation_id: &str) -> Value {
    let mut wire = envelope(generation_id);
    wire["prompt"] = Value::String("x".repeat(1_048_576));
    wire
}
/// A queue pointer standing in for an uploaded envelope.
fn pointer(bucket: &str, key: &str, generation_id: &str, bytes: usize) -> Value {
    json!({
        "v": 1,
        "claimCheck": true,
        "bucket": bucket,
        "key": key,
        "generationId": generation_id,
        "userId": "agent-it",
        "interfaceId": "web",
        "bytes": bytes,
    })
}

async fn seed_envelope(infra: &Infra, generation_id: &str, wire: &Value) -> (String, String) {
    let bytes = normalized(wire);
    let key = claim_check_key(generation_id);
    infra.put_object(&key, bytes.as_bytes()).await;
    let bucket = infra.bucket.clone().expect("bucket");
    (bucket, key)
}

#[tokio::test]
async fn a_pointer_generates_from_rehydrated_bytes_then_cleans_up() {
    let infra = Infra::with_dlq_and_bucket(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let drain = infra.start_drain(&receiver.url(), StubResponder::default(), fast_knobs());
    let generation_id = id("claim-ok");
    let wire = big_envelope(&generation_id);
    let (bucket, key) = seed_envelope(&infra, &generation_id, &wire).await;
    let bytes = normalized(&wire).len();
    infra
        .send_raw(&pointer(&bucket, &key, &generation_id, bytes).to_string())
        .await;

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(only(&callbacks).body, delivered_body(&generation_id));
    assert!(
        infra.object(&key).await.is_none(),
        "a terminal settle deletes the S3 object before the SQS delete"
    );
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert_eq!(
        infra
            .record(&generation_id)
            .await
            .get("verdict")
            .map(String::as_str),
        Some("accomplished")
    );
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn bad_pointers_are_deleted_without_a_callback_or_a_mark() {
    let infra = Infra::with_dlq_and_bucket(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Reply);
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let bucket = infra.bucket.clone().expect("bucket");

    // Invalid pointer schema: bytes below the inline bound.
    let schema_id = id("claim-schema");
    infra
        .send_raw(&pointer(&bucket, "whatever", &schema_id, 7).to_string())
        .await;
    // Untrusted key: not the key derived from the generationId.
    let untrusted_id = id("claim-untrusted");
    infra
        .send_raw(
            &pointer(
                &bucket,
                "tessera-envelopes/evil.json",
                &untrusted_id,
                1_048_577,
            )
            .to_string(),
        )
        .await;
    // Corrupt object: fetched bytes differ from the pointer.
    let corrupt_id = id("claim-corrupt");
    let corrupt_key = claim_check_key(&corrupt_id);
    infra.put_object(&corrupt_key, b"{}").await;
    infra
        .send_raw(&pointer(&bucket, &corrupt_key, &corrupt_id, 1_048_577).to_string())
        .await;
    // Mismatched identity: the object belongs to another message.
    let mismatch_id = id("claim-mismatch");
    let mismatch_key = claim_check_key(&mismatch_id);
    let other = big_envelope(&id("claim-other"));
    infra
        .put_object(&mismatch_key, normalized(&other).as_bytes())
        .await;
    let mismatch_bytes = normalized(&other).len();
    infra
        .send_raw(&pointer(&bucket, &mismatch_key, &mismatch_id, mismatch_bytes).to_string())
        .await;

    infra.wait_queue_empty(Duration::from_secs(15)).await;
    assert!(
        receiver
            .settle_quietly(Duration::from_secs(2))
            .await
            .is_empty()
    );
    assert_eq!(responder.calls(), 0, "nothing rehydrated may generate");
    for generation_id in [&schema_id, &untrusted_id, &corrupt_id, &mismatch_id] {
        assert_ne!(
            infra.record_status(generation_id).await.as_deref(),
            Some("settled"),
            "no mark for {generation_id}"
        );
    }
    assert!(infra.object(&corrupt_key).await.is_none());
    assert!(infra.object(&mismatch_key).await.is_none());
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn an_oversize_object_is_deleted_without_a_callback() {
    let infra = Infra::with_dlq_and_bucket(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Reply);
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let bucket = infra.bucket.clone().expect("bucket");
    let generation_id = id("claim-oversize");
    let key = claim_check_key(&generation_id);
    infra.put_object(&key, &vec![b'x'; 17 * 1024 * 1024]).await;
    infra
        .send_raw(&pointer(&bucket, &key, &generation_id, 16 * 1024 * 1024).to_string())
        .await;

    infra.wait_queue_empty(Duration::from_secs(15)).await;
    assert!(
        receiver
            .settle_quietly(Duration::from_secs(2))
            .await
            .is_empty()
    );
    assert_eq!(responder.calls(), 0);
    assert!(infra.object(&key).await.is_none());
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn a_pointer_without_a_matching_store_is_abandoned_for_redelivery() {
    it_support::loopback::init_logs();
    let infra = Infra::with_dlq_and_bucket(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    // No store configured: the pointer is left for visibility expiry.
    let mut parts = infra.drain_parts(&receiver.url(), Scripted::always(Step::Reply));
    parts.store = None;
    let drain = tessera::drain::start(parts, fast_knobs());
    let generation_id = id("claim-nostore");
    let wire = big_envelope(&generation_id);
    let (bucket, key) = seed_envelope(&infra, &generation_id, &wire).await;
    infra
        .send_raw(&pointer(&bucket, &key, &generation_id, normalized(&wire).len()).to_string())
        .await;

    // A different configured bucket abandons the same way.
    let mismatch_id = id("claim-bucket");
    let mismatch_wire = big_envelope(&mismatch_id);
    let (_, mismatch_key) = seed_envelope(&infra, &mismatch_id, &mismatch_wire).await;
    infra
        .send_raw(
            &pointer(
                "some-other-bucket",
                &mismatch_key,
                &mismatch_id,
                normalized(&mismatch_wire).len(),
            )
            .to_string(),
        )
        .await;

    // Abandoned messages cycle invisible-to-visible without a callback or a
    // mark; the approximate counters cannot catch the visible window, so
    // prove neither was deleted by reading the queue after shutdown.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        receiver
            .settle_quietly(Duration::from_secs(2))
            .await
            .is_empty(),
        "abandoned pointers post nothing"
    );
    for id in [&generation_id, &mismatch_id] {
        assert_ne!(
            infra.record_status(id).await.as_deref(),
            Some("settled"),
            "no mark for {id}"
        );
    }
    assert!(drain.shutdown().await);
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut bodies = infra.queued_bodies().await;
    bodies.sort();
    assert_eq!(bodies.len(), 2, "both pointers survive: {bodies:?}");
    assert!(bodies[0].contains(&generation_id) || bodies[1].contains(&generation_id));
    assert!(bodies[0].contains(&mismatch_id) || bodies[1].contains(&mismatch_id));
    infra.teardown().await;
}

#[tokio::test]
async fn a_failing_fetch_is_abandoned_then_poisoned_past_the_cap() {
    let infra = Infra::with_dlq_and_bucket(1).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Reply);
    let knobs = DrainKnobs {
        loops: 1,
        concurrency: 1,
        visibility_seconds: 1,
        heartbeat_interval: Duration::from_millis(300),
        ..fast_knobs()
    };
    let drain = infra.start_drain(&receiver.url(), responder, knobs);
    // Never uploaded: every fetch fails transiently.
    let generation_id = id("claim-transient");
    let bucket = infra.bucket.clone().expect("bucket");
    let key = claim_check_key(&generation_id);
    let pointer_body = pointer(&bucket, &key, &generation_id, 1_048_577).to_string();
    infra.send_raw(&pointer_body).await;

    wait_until(Duration::from_secs(60), "the poison marks", || async {
        infra.record_status(&generation_id).await.as_deref() == Some("settled")
    })
    .await;
    assert_eq!(
        infra
            .record(&generation_id)
            .await
            .get("verdict")
            .map(String::as_str),
        Some("failed")
    );
    assert_eq!(infra.object(&key).await, None, "nothing was ever uploaded");
    // No outcome is posted for a poisoned fetch, and the pointer rides the
    // redrive to the DLQ instead of being deleted.
    let dlq = infra.dlq_body(Duration::from_secs(20)).await;
    assert_eq!(dlq.as_deref(), Some(pointer_body.as_str()));
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert!(
        callbacks.is_empty(),
        "poison posts no outcome: {callbacks:?}"
    );
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn a_pointer_past_the_cap_settles_without_deleting_object_or_message() {
    let infra = Infra::with_dlq_and_bucket(1).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Retryable);
    let knobs = DrainKnobs {
        loops: 1,
        concurrency: 1,
        visibility_seconds: 1,
        heartbeat_interval: Duration::from_millis(300),
        ..fast_knobs()
    };
    let drain = infra.start_drain(&receiver.url(), responder.clone(), knobs);
    let generation_id = id("claim-poison");
    let wire = big_envelope(&generation_id);
    let (bucket, key) = seed_envelope(&infra, &generation_id, &wire).await;
    let pointer_body = pointer(&bucket, &key, &generation_id, normalized(&wire).len()).to_string();
    infra.send_raw(&pointer_body).await;

    receiver.wait_for(1, Duration::from_secs(60)).await;
    let callback = only(&receiver.received()).clone();
    assert_eq!(
        callback.body,
        failed_body(&generation_id, "delivery-cap-exceeded")
    );
    assert_eq!(responder.calls(), 8, "deliveries up to the cap run");
    // Neither the SQS message nor its object is deleted: the redrive owns
    // the DLQ audit copy of both.
    assert!(
        infra.object(&key).await.is_some(),
        "the object stays for the DLQ"
    );
    let dlq = infra.dlq_body(Duration::from_secs(20)).await;
    assert_eq!(dlq.as_deref(), Some(pointer_body.as_str()));
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn a_stale_pointer_drops_and_deletes_its_object() {
    let infra = Infra::with_dlq_and_bucket(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let responder = Scripted::always(Step::Reply);
    let drain = infra.start_drain(&receiver.url(), responder.clone(), fast_knobs());
    let generation_id = id("claim-stale");
    let mut wire = big_envelope(&generation_id);
    wire["queuedAt"] = json!("2020-01-01T00:00:00.000Z");
    let (bucket, key) = seed_envelope(&infra, &generation_id, &wire).await;
    infra
        .send_raw(&pointer(&bucket, &key, &generation_id, normalized(&wire).len()).to_string())
        .await;

    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(
        only(&callbacks).body,
        failed_body(&generation_id, "stale-envelope-dropped")
    );
    assert_eq!(responder.calls(), 0);
    assert!(infra.object(&key).await.is_none());
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

/// Bills one frame, then either fails (retryable) or answers, so the settled
/// usage proves failed attempts stay in the hash.
struct Recording {
    ledger: UsageLedger,
}

impl Recording {
    fn step(input: i64, output: i64, cost: f64) -> UsageFrame {
        UsageFrame {
            input_tokens: input,
            output_tokens: output,
            total_tokens: input + output,
            cost_usd: Some(cost),
            cached_input_tokens: None,
            cost_estimated: false,
        }
    }
}

impl Responder for Recording {
    async fn respond(
        &self,
        envelope: &Envelope,
        _context: tessera::context::LoadedContext,
        _emitter: tessera::outlet::OutletEmitter,
        _delivery_count: Option<u32>,
        _cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        static CALLS: AtomicU32 = AtomicU32::new(0);
        let id = envelope.generation_id().to_owned();
        if id.contains("-gap-") {
            self.ledger.record_step(&id, None).await;
            return Ok(Reply::text(STUB_REPLY_TEXT));
        }
        let n = CALLS.fetch_add(1, AtomicOrdering::SeqCst) + 1;
        if n == 1 {
            self.ledger
                .record_step(&id, Some(Self::step(100, 50, 0.0015)))
                .await;
            return Err(AttemptError::Retryable(
                "first attempt bills then fails".into(),
            ));
        }
        self.ledger
            .record_step(&id, Some(Self::step(120, 60, 0.0018)))
            .await;
        Ok(Reply::text(STUB_REPLY_TEXT))
    }
}

#[tokio::test]
async fn delivered_outcomes_carry_usage_only_when_every_step_reported() {
    let infra = Infra::with_dlq_and_bucket(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    let ledger = UsageLedger::memory();
    let mut parts = infra.drain_parts(
        &receiver.url(),
        Recording {
            ledger: ledger.clone(),
        },
    );
    parts.usage = Some(ledger);
    let drain = tessera::drain::start(parts, fast_knobs());

    let full_id = id("usage-full");
    infra.send_envelope(&envelope(&full_id)).await;
    receiver.wait_for(1, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    let mut expected = delivered_body(&full_id);
    expected["usage"] = json!({
        "inputTokens": 220,
        "outputTokens": 110,
        "totalTokens": 330,
        "costUsd": 0.0033,
    });
    assert_eq!(only(&callbacks).body, expected);

    let gap_id = id("usage-gap");
    infra.send_envelope(&envelope(&gap_id)).await;
    receiver.wait_for(2, SETTLE_WITHIN).await;
    let callbacks = receiver.settle_quietly(Duration::from_secs(2)).await;
    assert_eq!(callbacks.len(), 2);
    assert_eq!(only(&callbacks[1..]).body, delivered_body(&gap_id));

    assert!(drain.shutdown().await);
    infra.teardown().await;
}

/// U3: a redelivery inside the settle window is absorbed, not registered or
/// listed. The outlet holds the settle open for a second (under the
/// two-second attempt timeout); a register racing that window must lose to
/// the settling flag the settle wrote before the outlet ladder.
#[tokio::test]
async fn a_redelivery_inside_the_settle_window_is_absorbed() {
    use tessera::task::{
        EstimateSource, RegisterOutcome, TaskKnobs, TaskRegistration, TaskRegistry,
    };
    let infra = Infra::with_dlq(2).await;
    let receiver = OutletReceiver::start(OUTLET_SECRET).await;
    receiver.set_delay(Duration::from_secs(1));
    let drain = infra.start_drain(&receiver.url(), StubResponder::default(), fast_knobs());
    let generation_id = id("settle-window");
    let wire = envelope(&generation_id);
    let env = tessera::envelope::validate_envelope(&wire, &it_support::inference().default_route)
        .expect("the fixture is valid");
    infra.send_envelope(&wire).await;

    // The receiver holds the callback, so the settle is still on its outlet
    // ladder: the flag the settle wrote on entry must already be visible.
    receiver.wait_for(1, SETTLE_WITHIN).await;
    let registry = TaskRegistry::new(
        infra.redis.clone(),
        infra.keys.clone(),
        TaskKnobs::defaults(),
    );
    let registration = TaskRegistration {
        description: "late work".into(),
        estimated_turns: 5,
        estimate_source: EstimateSource::Model,
    };
    assert_eq!(
        registry.write(&env, &registration).await.unwrap(),
        RegisterOutcome::AlreadySettling,
        "a redelivery inside the settle window is absorbed, not registered"
    );
    assert!(
        registry.list(&env).await.unwrap().is_empty(),
        "a settling entry is not listed"
    );

    // Past the settle the record absorbs instead.
    receiver.settle_quietly(Duration::from_secs(2)).await;
    infra.wait_queue_empty(Duration::from_secs(10)).await;
    assert_ne!(
        infra.record_status(&generation_id).await.as_deref(),
        Some("settling"),
        "the settle MULTI moves past settling"
    );
    assert_eq!(
        registry.write(&env, &registration).await.unwrap(),
        RegisterOutcome::AlreadyDone,
        "past the settle the tombstone absorbs"
    );
    assert!(drain.shutdown().await);
    infra.teardown().await;
}

#[tokio::test]
async fn resolve_derives_a_working_region_for_the_claim_bucket() {
    use tessera::claim_check::ClaimCheckStore;
    let infra = Infra::with_dlq_and_bucket(2).await;
    let bucket = infra.bucket.clone().expect("bucket");
    // Derivation against the real bucket must yield a store that round-trips:
    // a wrong region would answer every op with a redirect error.
    let store = ClaimCheckStore::resolve(&infra.sdk, &bucket, true).await;
    let cancel = tokio_util::sync::CancellationToken::new();
    store
        .put(
            "tessera-envelopes/region-probe.json",
            b"{}".to_vec(),
            &cancel,
        )
        .await
        .expect("put through the derived region");
    let back = store
        .get("tessera-envelopes/region-probe.json", 1024)
        .await
        .expect("get through the derived region");
    assert_eq!(back, b"{}");
    infra.teardown().await;
}
