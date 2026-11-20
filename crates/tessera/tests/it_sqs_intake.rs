//! Intake against real Redis and LocalStack: queue contents, seen-mark
//! absorption and leases, backpressure, and the claim-check path.
//! `cargo test --features it-sqs` (needs TEST_REDIS_URL + TEST_SQS_ENDPOINT_URL).

#![cfg(feature = "it-sqs")]

mod it_support;

use std::time::Duration;

use chrono::{SecondsFormat, Utc};
use it_support::{Infra, KEY, inference, redis_url, run_suffix, sqs_endpoint};
use serde_json::{Value, json};
use tessera::claim_check::{CLAIM_CHECK_MAX_BODY_BYTES, SQS_INLINE_BYTES, claim_check_key};
use tessera::envelope::validate_envelope;
use tessera::intake::{Door, InletKnobs, SqsInlet, release_claim};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

struct Served {
    base: String,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Served {
    async fn start(door: Door<SqsInlet>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            tessera::intake::serve(listener, door, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        Self {
            base,
            stop: Some(stop),
            task,
        }
    }

    async fn post(&self, body: Vec<u8>) -> (u16, reqwest::header::HeaderMap, Value) {
        let response = reqwest::Client::new()
            .post(format!("{}/v1/envelopes", self.base))
            .header("x-api-key", KEY)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let body = response.json().await.unwrap_or(Value::Null);
        (status, headers, body)
    }

    async fn post_json(&self, envelope: &Value) -> (u16, reqwest::header::HeaderMap, Value) {
        self.post(serde_json::to_vec(envelope).unwrap()).await
    }

    async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(10), self.task).await;
    }
}

fn envelope(message_id: &str) -> Value {
    json!({
        "v": 1,
        "agentId": "agent-it",
        "agentName": "Atlas",
        "interfaceId": "web",
        "messageText": "hello there",
        "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "retries": 0,
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
    })
}

fn normalized(wire: &Value) -> String {
    validate_envelope(wire, &inference().default_route)
        .unwrap()
        .to_json()
}

#[tokio::test]
async fn a_valid_envelope_is_queued_as_normalized_json_and_marked_seen() {
    let infra = Infra::new(false).await;
    let served = Served::start(infra.door(16)).await;
    let wire = envelope("valid-1");
    let (status, _, body) = served.post_json(&wire).await;
    assert_eq!((status, body), (202, json!({"duplicate": false})));

    let bodies = infra.queued_bodies().await;
    assert_eq!(bodies, vec![normalized(&wire)]);
    assert_eq!(infra.seen("valid-1").await.as_deref(), Some("1"));
    let ttl = infra.ttl(&infra.keys.seen("valid-1")).await;
    assert!((3590..=3600).contains(&ttl), "seen ttl {ttl}");
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn a_malformed_envelope_queues_nothing_and_writes_no_seen_mark() {
    let infra = Infra::new(false).await;
    let served = Served::start(infra.door(16)).await;
    let mut wire = envelope("malformed-1");
    wire["interfaceId"] = json!("");
    let (status, _, body) = served.post_json(&wire).await;
    assert_eq!(status, 400);
    assert_eq!(
        body,
        json!({"error": "schema", "detail": "interfaceId: Too small: expected string to have >=1 characters"})
    );
    let (status, _, _) = served.post(b"{not json".to_vec()).await;
    assert_eq!(status, 400);
    assert!(infra.queued_bodies().await.is_empty());
    assert_eq!(infra.seen("malformed-1").await, None);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn a_retried_push_is_absorbed_without_a_second_copy() {
    let infra = Infra::new(false).await;
    let served = Served::start(infra.door(16)).await;
    let wire = envelope("dup-1");
    assert_eq!(served.post_json(&wire).await.2, json!({"duplicate": false}));
    let (status, _, body) = served.post_json(&wire).await;
    assert_eq!((status, body), (202, json!({"duplicate": true})));
    assert_eq!(infra.queued_bodies().await.len(), 1);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn concurrent_pushes_of_one_message_id_queue_exactly_one_copy() {
    let infra = Infra::new(false).await;
    let served = Served::start(infra.door(64)).await;
    let wire = envelope("race-1");
    let results = futures::future::join_all((0..8).map(|_| served.post_json(&wire))).await;
    let accepted = results
        .iter()
        .filter(|(s, _, b)| *s == 202 && b["duplicate"] == false)
        .count();
    assert_eq!(accepted, 1, "{results:?}");
    for (status, headers, body) in &results {
        match status {
            202 => {}
            503 => {
                assert_eq!(body, &json!({"error": "inlet unreachable"}));
                assert_eq!(headers["retry-after"], "1");
            }
            other => panic!("unexpected {other}: {body}"),
        }
    }
    assert_eq!(infra.queued_bodies().await.len(), 1);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn a_held_claim_lease_answers_retryable_503_and_is_left_alone() {
    let infra = Infra::new(false).await;
    let served = Served::start(infra.door(16)).await;
    let key = infra.keys.seen("leased-1");
    let _: () = redis::cmd("SET")
        .arg(&key)
        .arg("claim:someone-else")
        .arg("EX")
        .arg(60)
        .query_async(&mut infra.redis.clone())
        .await
        .unwrap();
    let (status, headers, body) = served.post_json(&envelope("leased-1")).await;
    assert_eq!((status, body), (503, json!({"error": "inlet unreachable"})));
    assert_eq!(headers["retry-after"], "1");
    assert_eq!(
        infra.seen("leased-1").await.as_deref(),
        Some("claim:someone-else")
    );
    assert!(infra.queued_bodies().await.is_empty());
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn releasing_a_claim_never_deletes_a_newer_owners_lease() {
    let infra = Infra::new(false).await;
    let key = infra.keys.seen("release-1");
    let mut con = infra.redis.clone();
    let _: () = redis::cmd("SET")
        .arg(&key)
        .arg("claim:newer")
        .query_async(&mut con)
        .await
        .unwrap();
    release_claim(&mut con, &key, "claim:older").await.unwrap();
    assert_eq!(
        infra.seen("release-1").await.as_deref(),
        Some("claim:newer")
    );
    release_claim(&mut con, &key, "claim:newer").await.unwrap();
    assert_eq!(infra.seen("release-1").await, None);
    infra.teardown().await;
}

#[tokio::test]
async fn a_saturated_backlog_answers_503_with_retry_after_five() {
    let infra = Infra::new(false).await;
    let served = Served::start(infra.door(2)).await;
    for id in ["bp-1", "bp-2"] {
        assert_eq!(served.post_json(&envelope(id)).await.0, 202);
    }
    let (status, headers, body) = served.post_json(&envelope("bp-3")).await;
    assert_eq!((status, body), (503, json!({"error": "backlog saturated"})));
    assert_eq!(headers["retry-after"], "5");
    assert_eq!(
        infra.seen("bp-3").await,
        None,
        "a saturated push must leave no claim"
    );
    // In-flight (received, unsettled) messages still count against the ceiling.
    assert_eq!(infra.queued_bodies().await.len(), 2);
    assert_eq!(served.post_json(&envelope("bp-4")).await.0, 503);
    let (status, _, body) = served.post_json(&envelope("bp-1")).await;
    assert_eq!(
        (status, body),
        (202, json!({"duplicate": true})),
        "duplicates add no work"
    );
    served.stop().await;
    infra.teardown().await;
}

fn oversize(message_id: &str) -> Value {
    let mut wire = envelope(message_id);
    wire["messageText"] = json!("x".repeat(SQS_INLINE_BYTES + 512 * 1024));
    wire
}

#[tokio::test]
async fn an_envelope_normalized_past_the_inline_bound_is_413_without_a_bucket() {
    let infra = Infra::new(false).await;
    let served = Served::start(infra.door(16)).await;
    let mut wire = envelope("big-inline");
    wire["messageText"] = json!("");
    let skeleton = serde_json::to_vec(&wire).unwrap().len();
    // The raw body fits the 1 MiB request cap; normalization pushes it over.
    wire["messageText"] = json!("x".repeat(SQS_INLINE_BYTES - skeleton));
    let (status, _, body) = served.post_json(&wire).await;
    assert_eq!(status, 413);
    assert_eq!(
        body,
        json!({"error": "payload too large", "detail": "envelope exceeds the SQS inline bound of 1048576 bytes — configure a claim-check store"})
    );
    assert!(infra.queued_bodies().await.is_empty());
    assert_eq!(infra.seen("big-inline").await, None);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn an_oversize_envelope_uploads_to_s3_and_queues_a_claim_check_pointer() {
    let infra = Infra::new(true).await;
    let served = Served::start(infra.door(16)).await;
    let id = "big/1 é";
    let wire = oversize(id);
    let (status, _, body) = served.post_json(&wire).await;
    assert_eq!((status, body), (202, json!({"duplicate": false})));

    let bodies = infra.queued_bodies().await;
    assert_eq!(bodies.len(), 1);
    let pointer: Value = serde_json::from_str(&bodies[0]).unwrap();
    let want_bytes = normalized(&wire);
    assert_eq!(
        pointer,
        json!({
            "v": 1, "claimCheck": true, "bucket": infra.bucket.clone().unwrap(),
            "key": claim_check_key(id), "messageId": id, "agentId": "agent-it",
            "interfaceId": "web", "bytes": want_bytes.len()
        })
    );
    assert!(bodies[0].len() < 1024, "the pointer rides inline");
    let stored = infra
        .object(&claim_check_key(id))
        .await
        .expect("object uploaded");
    assert_eq!(stored, want_bytes.as_bytes());
    assert_eq!(infra.seen(id).await.as_deref(), Some("1"));
    assert!(want_bytes.len() > SQS_INLINE_BYTES && want_bytes.len() <= CLAIM_CHECK_MAX_BODY_BYTES);
    served.stop().await;
    infra.teardown().await;
}

// SQS refuses bodies carrying characters outside its XML-safe set (U+FFFE);
// JSON does not escape them, so a messageId with one makes SendMessage fail
// after the claim and the upload have both happened.
const UNSENDABLE: &str = "unsendable-\u{FFFE}";

#[tokio::test]
async fn a_failed_send_releases_the_claim_and_queues_nothing() {
    let infra = Infra::new(false).await;
    let served = Served::start(infra.door(16)).await;
    let (status, headers, body) = served.post_json(&envelope(UNSENDABLE)).await;
    assert_eq!((status, body), (503, json!({"error": "inlet unreachable"})));
    assert!(headers.get("retry-after").is_none());
    assert_eq!(
        infra.seen(UNSENDABLE).await,
        None,
        "the claim must be released"
    );
    assert!(infra.queued_bodies().await.is_empty());
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn a_failed_send_after_upload_deletes_the_claim_check_object() {
    let infra = Infra::new(true).await;
    let served = Served::start(infra.door(16)).await;
    let (status, _, body) = served.post_json(&oversize(UNSENDABLE)).await;
    assert_eq!((status, body), (503, json!({"error": "inlet unreachable"})));
    assert_eq!(infra.object(&claim_check_key(UNSENDABLE)).await, None);
    assert_eq!(infra.seen(UNSENDABLE).await, None);
    assert!(infra.queued_bodies().await.is_empty());
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn an_unreachable_queue_is_503_without_retry_after_or_a_claim() {
    let infra = Infra::new(false).await;
    let config = infra.intake_config(16);
    let missing = format!("{}-missing", infra.queue_url);
    let inlet = SqsInlet::new(
        infra.redis.clone(),
        infra.keys.clone(),
        tessera::sqs::SqsFabric::new(&infra.sdk, &missing),
        None,
        InletKnobs::from(&config),
    );
    let served = Served::start(Door::new(config, inference(), inlet)).await;
    let (status, headers, body) = served.post_json(&envelope("noqueue-1")).await;
    assert_eq!((status, body), (503, json!({"error": "inlet unreachable"})));
    assert!(headers.get("retry-after").is_none());
    assert_eq!(infra.seen("noqueue-1").await, None);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn the_redis_floor_check_passes_on_the_test_server() {
    let client = redis::Client::open(redis_url()).unwrap();
    let mut con = client.get_multiplexed_async_connection().await.unwrap();
    let info: String = redis::cmd("INFO")
        .arg("server")
        .query_async(&mut con)
        .await
        .unwrap();
    let version = tessera::redis_client::parse_redis_version(&info);
    tessera::redis_client::assert_redis_floor(version.as_deref()).unwrap();
}

#[tokio::test]
async fn tessera_run_serves_the_intake_door() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let infra = Infra::new(false).await;
    let keys = format!(r#"[{{"name":"it","key":"{KEY}"}}]"#);
    // LocalStack hands back a `*.localhost.localstack.cloud` URL, which the
    // https-or-loopback rule refuses; the path-style loopback form is the same queue.
    let queue_name = infra.queue_url.rsplit('/').next().unwrap();
    let queue_url = format!(
        "{}/000000000000/{queue_name}",
        sqs_endpoint().trim_end_matches('/')
    );
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_tessera"))
        .arg("run")
        .env("INTAKE_PORT", "0")
        .env("INTAKE_KEYS_JSON", keys)
        .env("SQS_QUEUE_URL", &queue_url)
        .env("SQS_ENDPOINT_URL", sqs_endpoint())
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env("REDIS_URI", redis_url())
        .env("REDIS_KEY_PREFIX", &infra.prefix)
        .env("OPENROUTER_API_KEY", "sk-or-test")
        .env("RUST_LOG", "info")
        .env_remove("SQS_CLAIM_BUCKET")
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let port = tokio::time::timeout(Duration::from_secs(30), async {
        let mut seen = Vec::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.contains("intake listening") {
                let at = line.find("port=").expect("port field") + 5;
                return line[at..]
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .parse::<u16>()
                    .unwrap();
            }
            seen.push(line);
        }
        panic!("tessera run exited before listening:\n{}", seen.join("\n"));
    })
    .await
    .expect("intake listening within 30 s");

    let id = format!("run-{}", run_suffix());
    let wire = envelope(&id);
    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/envelopes"))
        .header("x-api-key", KEY)
        .json(&wire)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 202);
    assert_eq!(infra.queued_bodies().await, vec![normalized(&wire)]);
    assert_eq!(infra.seen(&id).await.as_deref(), Some("1"));
    child.kill().await.unwrap();
    infra.teardown().await;
}
