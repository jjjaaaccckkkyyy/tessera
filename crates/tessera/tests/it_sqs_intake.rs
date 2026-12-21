//! Intake against real Redis and LocalStack via MCP `send_prompt` + `SqsInlet`:
//! queue contents, seen-mark absorption and leases, backpressure, and the
//! claim-check path.
//! `cargo test --features it-sqs` (needs TEST_REDIS_URL + TEST_SQS_ENDPOINT_URL).

#![cfg(feature = "it-sqs")]

mod it_support;

use std::time::Duration;

use it_support::{Infra, id_token, inference, redis_url, token};
use serde_json::{Value, json};
use tessera::claim_check::{CLAIM_CHECK_MAX_BODY_BYTES, SQS_INLINE_BYTES, claim_check_key};
use tessera::intake::{InletKnobs, Owners, SqsInlet, release_claim};
use tessera_auth::{JwtVerifier, test_auth};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_transport::Streams;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

struct Served {
    base: String,
    shutdown: CancellationToken,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Served {
    async fn start(router: axum::Router, shutdown: CancellationToken) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        let trigger = shutdown.clone();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = stopped.await;
                    trigger.cancel();
                })
                .await
                .unwrap();
        });
        Self {
            base,
            shutdown,
            stop: Some(stop),
            task,
        }
    }

    async fn send_prompt(&self, generation_id: &str, prompt: &str) -> (u16, Value) {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "send_prompt",
                "arguments": {
                    "generationId": generation_id,
                    "prompt": prompt,
                    "interfaceId": "web",
                    "waitForReply": false
                }
            }
        });
        let response = reqwest::Client::new()
            .post(format!("{}/mcp", self.base))
            .bearer_auth(token())
            .header("x-id-token", id_token())
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let parsed = response.json().await.unwrap_or(Value::Null);
        (status, parsed)
    }

    async fn stop(mut self) {
        self.shutdown.cancel();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(10), self.task).await;
    }
}

fn tool_payload(rpc: &Value) -> Value {
    let text = rpc["result"]["content"][0]["text"].as_str().unwrap();
    serde_json::from_str(text).unwrap()
}

#[tokio::test]
async fn a_valid_prompt_is_queued_as_normalized_json_and_marked_seen() {
    let infra = Infra::new(false).await;
    let (router, shutdown) = infra.mcp_router(16, None);
    let served = Served::start(router, shutdown).await;
    let (status, body) = served.send_prompt("valid-1", "hello there").await;
    assert_eq!(status, 200);
    let payload = tool_payload(&body);
    assert_eq!(payload["duplicate"], false);
    assert_eq!(payload["generationId"], "valid-1");
    assert_eq!(payload["agentId"], "agent-it");
    assert_eq!(payload["eventsUrl"], "/v1/events");

    let bodies = infra.queued_bodies().await;
    assert_eq!(bodies.len(), 1);
    let queued: Value = serde_json::from_str(&bodies[0]).unwrap();
    assert_eq!(queued["generationId"], "valid-1");
    assert_eq!(queued["agentId"], "agent-it");
    assert_eq!(queued["prompt"], "hello there");
    assert_eq!(queued["outlet"]["service"], "sse");
    assert_eq!(infra.seen("valid-1").await.as_deref(), Some("1"));
    let ttl = infra.ttl(&infra.keys.seen("valid-1")).await;
    assert!((3590..=3600).contains(&ttl), "seen ttl {ttl}");
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn a_malformed_prompt_queues_nothing_and_writes_no_seen_mark() {
    let infra = Infra::new(false).await;
    let (router, shutdown) = infra.mcp_router(16, None);
    let served = Served::start(router, shutdown).await;
    let (status, body) = served.send_prompt("malformed-1", "   ").await;
    assert_eq!(status, 200);
    assert_eq!(body["result"]["isError"], true);
    assert!(infra.queued_bodies().await.is_empty());
    assert_eq!(infra.seen("malformed-1").await, None);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn a_retried_push_is_absorbed_without_a_second_copy() {
    let infra = Infra::new(false).await;
    let (router, shutdown) = infra.mcp_router(16, None);
    let served = Served::start(router, shutdown).await;
    let (status, first) = served.send_prompt("dup-1", "hello").await;
    assert_eq!(status, 200);
    assert_eq!(tool_payload(&first)["duplicate"], false);

    let (status, second) = served.send_prompt("dup-1", "hello").await;
    assert_eq!(status, 200);
    assert_eq!(tool_payload(&second)["duplicate"], true);
    assert_eq!(infra.queued_bodies().await.len(), 1);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn concurrent_pushes_of_one_generation_id_queue_exactly_one_copy() {
    let infra = Infra::new(false).await;
    let (router, shutdown) = infra.mcp_router(64, None);
    let served = Served::start(router, shutdown).await;
    let results =
        futures::future::join_all((0..8).map(|_| served.send_prompt("race-1", "hello"))).await;
    let accepted = results
        .iter()
        .filter(|(s, b)| *s == 200 && tool_payload(b)["duplicate"] == false)
        .count();
    assert_eq!(accepted, 1, "{results:?}");
    for (status, body) in &results {
        assert!(
            matches!(status, 200 | 503),
            "unexpected status {status}: {body}"
        );
    }
    assert_eq!(infra.queued_bodies().await.len(), 1);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn a_held_claim_lease_answers_retryable_503_and_is_left_alone() {
    let infra = Infra::new(false).await;
    let (router, shutdown) = infra.mcp_router(16, None);
    let served = Served::start(router, shutdown).await;
    let key = infra.keys.seen("leased-1");
    let _: () = redis::cmd("SET")
        .arg(&key)
        .arg("claim:someone-else")
        .arg("EX")
        .arg(60)
        .query_async(&mut infra.redis.clone())
        .await
        .unwrap();
    let (status, _) = served.send_prompt("leased-1", "hello").await;
    assert_eq!(status, 503);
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
    let client = redis::Client::open(redis_url()).unwrap();
    release_claim(&client, &key, "claim:older").await.unwrap();
    assert_eq!(
        infra.seen("release-1").await.as_deref(),
        Some("claim:newer")
    );
    release_claim(&client, &key, "claim:newer").await.unwrap();
    assert_eq!(infra.seen("release-1").await, None);
    infra.teardown().await;
}

#[tokio::test]
async fn a_saturated_backlog_answers_503_without_leaving_a_claim() {
    let infra = Infra::new(false).await;
    let (router, shutdown) = infra.mcp_router(2, None);
    let served = Served::start(router, shutdown).await;
    for id in ["bp-1", "bp-2"] {
        assert_eq!(served.send_prompt(id, "hello").await.0, 200);
    }
    let (status, _) = served.send_prompt("bp-3", "hello").await;
    assert_eq!(status, 503);
    assert_eq!(
        infra.seen("bp-3").await,
        None,
        "a saturated push must leave no claim"
    );
    assert_eq!(infra.queued_bodies().await.len(), 2);
    assert_eq!(served.send_prompt("bp-4", "hello").await.0, 503);
    let (status, body) = served.send_prompt("bp-1", "hello").await;
    assert_eq!(status, 200);
    assert_eq!(tool_payload(&body)["duplicate"], true);
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn an_oversize_prompt_uploads_to_s3_and_queues_a_claim_check_pointer() {
    let infra = Infra::new(true).await;
    let (router, shutdown) = infra.mcp_router(16, None);
    let served = Served::start(router, shutdown).await;
    let id = "big/1 é";
    let huge = "x".repeat(SQS_INLINE_BYTES + 512 * 1024);
    let (status, body) = served.send_prompt(id, &huge).await;
    assert_eq!(status, 200);
    assert_eq!(tool_payload(&body)["duplicate"], false);

    let bodies = infra.queued_bodies().await;
    assert_eq!(bodies.len(), 1);
    let pointer: Value = serde_json::from_str(&bodies[0]).unwrap();
    let stored = infra
        .object(&claim_check_key(id))
        .await
        .expect("object uploaded");
    assert_eq!(
        pointer,
        json!({
            "v": 1, "claimCheck": true, "bucket": infra.bucket.clone().unwrap(),
            "key": claim_check_key(id), "generationId": id, "agentId": "agent-it",
            "interfaceId": "web", "bytes": stored.len()
        })
    );
    assert!(bodies[0].len() < 1024, "the pointer rides inline");
    assert_eq!(infra.seen(id).await.as_deref(), Some("1"));
    assert!(stored.len() > SQS_INLINE_BYTES && stored.len() <= CLAIM_CHECK_MAX_BODY_BYTES);
    served.stop().await;
    infra.teardown().await;
}

const UNSENDABLE: &str = "unsendable-\u{FFFE}";

#[tokio::test]
async fn a_failed_send_releases_the_claim_and_queues_nothing() {
    let infra = Infra::new(false).await;
    let (router, shutdown) = infra.mcp_router(16, None);
    let served = Served::start(router, shutdown).await;
    let (status, _) = served.send_prompt(UNSENDABLE, "hello").await;
    assert_eq!(status, 503);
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
    let (router, shutdown) = infra.mcp_router(16, None);
    let served = Served::start(router, shutdown).await;
    let huge = "x".repeat(SQS_INLINE_BYTES + 512 * 1024);
    let (status, _) = served.send_prompt(UNSENDABLE, &huge).await;
    assert_eq!(status, 503);
    assert_eq!(infra.object(&claim_check_key(UNSENDABLE)).await, None);
    assert_eq!(infra.seen(UNSENDABLE).await, None);
    assert!(infra.queued_bodies().await.is_empty());
    served.stop().await;
    infra.teardown().await;
}

#[tokio::test]
async fn an_unreachable_queue_is_503_without_a_claim() {
    let infra = Infra::new(false).await;
    let config = infra.intake_config(16);
    let missing = format!("{}-missing", infra.queue_url);
    let inlet = SqsInlet::new(
        infra.redis.clone(),
        redis::Client::open(redis_url()).unwrap(),
        infra.keys.clone(),
        tessera::sqs::SqsFabric::new(&infra.sdk, &missing),
        None,
        InletKnobs::from(&config),
    );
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
        owners: Owners::memory(),
        streams: Streams::memory(),
        inlet,
        inference: tessera::config::inference_admission(inference()),
        tasks: None,
        steering: None,
        readiness: Some(infra.redis.clone()),
        shutdown: shutdown.clone(),
    });
    let served = Served::start(router, shutdown).await;
    let (status, _) = served.send_prompt("noqueue-1", "hello").await;
    assert_eq!(status, 503);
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
