//! Steering against real Redis: the door route's full response table, the
//! append/drain Lua semantics, the start-boundary injection, and the settle
//! marks. `cargo test --features it-redis` (needs TEST_REDIS_URL).

#![cfg(feature = "it-redis")]

mod it_support;
mod support;

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use chrono::{SecondsFormat, Utc};
use log::kv::{Key, Value as KvValue, VisitSource};
use opentelemetry::Value as Attr;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SpanData, SpanExporter},
};
use redis::aio::ConnectionManager;
use serde_json::{Value, json};
use tessera::config::IntakeConfig;
use tessera::drain::{GenerationResponder, Responder, TaskDoneVerdict, settle_marks};
use tessera::envelope::validate_envelope;
use tessera::generation::{GenerationConfig, Generator, OpenRouterConfig};
use tessera::intake::{Inlet, InletOutcome, Owners, Push};
use tessera::keys::Keys;
use tessera::observability::Tracer;
use tessera::observability::log_context;
use tessera::steering::{AppendOutcome, STEERING_CAP, SteeringDeps, SteeringKnobs, append, drain};
use tessera::task::{TaskKnobs, TaskRegistry};
use tessera_auth::{JwtVerifier, test_auth, test_id_token, test_token};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_transport::Streams;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use it_support::{inference, redis_url, run_suffix};
use support::mock_openai;

fn token() -> String {
    test_token(
        "sub-steering-it",
        "it",
        "openid prompts:write outlets:write outlets:read tasks:read steering:write",
    )
}

fn id_token() -> String {
    test_id_token("sub-steering-it", "it", Some("Steerer"), None)
}

#[derive(Clone)]
struct FakeInlet {
    pushes: Arc<Mutex<Vec<Push>>>,
}

impl Inlet for FakeInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, push: Push) -> InletOutcome {
        self.pushes.lock().unwrap().push(push);
        InletOutcome::Accepted {
            promote_failed: false,
        }
    }
}

#[derive(Clone, Debug)]
struct LogLine {
    level: String,
    message: String,
    fields: BTreeMap<String, String>,
}

impl LogLine {
    fn has_text(&self, text: &str) -> bool {
        self.message.contains(text) || self.fields.values().any(|v| v.contains(text))
    }
}

struct KvCollector(BTreeMap<String, String>);

impl<'kvs> VisitSource<'kvs> for KvCollector {
    fn visit_pair(&mut self, key: Key<'kvs>, value: KvValue<'kvs>) -> Result<(), log::kv::Error> {
        self.0.insert(key.as_str().into(), value.to_string());
        Ok(())
    }
}

#[derive(Clone, Default)]
struct Capture {
    inner: Arc<CaptureInner>,
}

#[derive(Default)]
struct CaptureInner {
    lines: Mutex<Vec<LogLine>>,
}

impl log::Log for Capture {
    fn enabled(&self, _metadata: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        let mut fields = BTreeMap::new();
        for (k, v) in log_context::current_fields() {
            fields.insert(k.to_owned(), v);
        }
        let mut collector = KvCollector(fields);
        let _ = record.key_values().visit(&mut collector);
        self.inner.lines.lock().unwrap().push(LogLine {
            level: record.level().to_string(),
            message: record.args().to_string(),
            fields: collector.0,
        });
    }

    fn flush(&self) {}
}

impl Capture {
    fn with_message(&self, level: &str, message: &str) -> Vec<LogLine> {
        self.inner
            .lines
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.level == level && line.message == message)
            .cloned()
            .collect()
    }
}

static INSTALLED: LazyLock<Capture> = LazyLock::new(|| {
    let capture = Capture::default();
    log::set_boxed_logger(Box::new(capture.clone())).expect("install test capture logger");
    log::set_max_level(log::LevelFilter::Trace);
    capture
});

fn capture() -> Capture {
    INSTALLED.clone()
}

fn id(tag: &str) -> String {
    format!("t7-{tag}-{}", &run_suffix()[..12])
}

struct DoorHarness {
    redis: ConnectionManager,
    keys: Keys,
    pushes: Arc<Mutex<Vec<Push>>>,
    base: String,
    shutdown: CancellationToken,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
    capture: Capture,
}

impl DoorHarness {
    async fn with_knobs_and_generations(
        record_ttl_seconds: u64,
        max_text_bytes: usize,
        generation_ids: &[&str],
    ) -> Self {
        let redis = tessera::redis_client::connect(&redis_url())
            .await
            .expect("connect to test redis");
        let keys = Keys::with_prefix(&format!("tessera-test-{}:", run_suffix()));
        let pushes = Arc::new(Mutex::new(Vec::new()));
        let inlet = FakeInlet {
            pushes: pushes.clone(),
        };
        let owners = Owners::memory();
        for gid in generation_ids {
            owners
                .bind_generation("sub-steering-it", "it", "sub-steering-it", gid)
                .await
                .unwrap();
        }
        let auth = test_auth();
        let verifier = JwtVerifier::from_jwks_value(
            auth.issuer().to_owned(),
            vec![auth.audience().to_owned()],
            &auth.jwks_json(),
        )
        .unwrap();
        let shutdown = CancellationToken::new();
        let _ = IntakeConfig {
            port: 0,
            body_warn_bytes: 1_048_576,
            seen_ttl_seconds: 3600,
            max_backlog: 16,
        };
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
                redis: redis.clone(),
                keys: keys.clone(),
                knobs: SteeringKnobs {
                    settled_window_seconds: 300,
                    record_ttl_seconds,
                    max_text_bytes,
                },
            }),
            readiness: Some(redis.clone()),
            shutdown: shutdown.clone(),
        });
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
            redis,
            keys,
            pushes,
            base,
            shutdown,
            stop: Some(stop),
            task,
            capture: capture(),
        }
    }

    async fn with_knobs(record_ttl_seconds: u64, max_text_bytes: usize) -> Self {
        Self::with_knobs_and_generations(record_ttl_seconds, max_text_bytes, &[]).await
    }

    async fn standard() -> Self {
        Self::with_knobs(900, 8192).await
    }

    async fn for_generations(generation_ids: &[&str]) -> Self {
        Self::with_knobs_and_generations(900, 8192, generation_ids).await
    }

    /// Invokes MCP `steer_generation` and translates the outcome back into
    /// `(http_status, body)` for steering contract assertions.
    async fn steer(&self, generation_id: &str, body: &Value) -> (u16, Value) {
        let mut args = body.as_object().cloned().unwrap_or_default();
        args.insert("generationId".into(), json!(generation_id));
        let rpc = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "steer_generation",
                "arguments": Value::Object(args)
            }
        });
        self.request("POST", "/mcp", Some(&rpc.to_string()), Some(&token()))
            .await
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
        token: Option<&str>,
    ) -> (u16, Value) {
        let client = reqwest::Client::new();
        let mut request = client.request(method.parse().unwrap(), format!("{}{path}", self.base));
        if let Some(token) = token {
            request = request
                .header("authorization", format!("Bearer {token}"))
                .header("x-id-token", id_token());
        }
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(body.to_owned());
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let parsed = response.json::<Value>().await.unwrap_or(Value::Null);
        (status, parsed)
    }

    fn tool_ok_payload(rpc: &Value) -> Value {
        let text = rpc["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text).unwrap()
    }

    /// A raw TCP POST: reqwest normalizes dot segments and %-escapes, but
    /// the server must see the wire bytes.
    async fn raw_post(&self, path: &str, body: &str) -> (u16, Value) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let addr = self.base.trim_start_matches("http://");
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let auth = token();
        let request = format!(
            "POST {path} HTTP/1.1\r\nhost: {addr}\r\ncontent-type: application/json\r\nauthorization: Bearer {auth}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut out = Vec::new();
        stream.read_to_end(&mut out).await.unwrap();
        let text = String::from_utf8_lossy(&out).into_owned();
        let status: u16 = text.split_whitespace().nth(1).unwrap().parse().unwrap();
        let body = text.split("\r\n\r\n").nth(1).unwrap_or("");
        (status, serde_json::from_str(body).unwrap_or(Value::Null))
    }

    async fn members(&self, generation_id: &str) -> Vec<Value> {
        let raw: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(self.keys.generation_record(generation_id))
            .arg("steeringJson")
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        let raw = raw.into_iter().next().flatten().unwrap_or_default();
        let wires: Vec<String> = serde_json::from_str(&raw).unwrap_or_default();
        let mut parsed: Vec<Value> = wires
            .iter()
            .map(|member| serde_json::from_str(member).unwrap())
            .collect();
        parsed.sort_by_key(|a| a.to_string());
        parsed
    }

    async fn record_status(&self, generation_id: &str) -> Option<String> {
        let status: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(self.keys.generation_record(generation_id))
            .arg("status")
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        status.into_iter().next().flatten()
    }

    async fn ttl(&self, key: &str) -> i64 {
        redis::cmd("TTL")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    async fn exists(&self, key: &str) -> bool {
        let count: i64 = redis::cmd("EXISTS")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        count == 1
    }

    async fn teardown(mut self) {
        let mut con = self.redis.clone();
        let prefix = format!("{}*", self.keys.prefix());
        let mut cursor: u64 = 0;
        loop {
            let (next, found): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&prefix)
                .arg("COUNT")
                .arg(500)
                .query_async(&mut con)
                .await
                .unwrap();
            if !found.is_empty() {
                let _: i64 = redis::cmd("UNLINK")
                    .arg(&found)
                    .query_async(&mut con)
                    .await
                    .unwrap();
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        self.shutdown.cancel();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(10), self.task).await;
    }
}

fn steer_body(steering_id: &str, text: &str) -> Value {
    json!({"steeringId": steering_id, "text": text})
}

#[tokio::test]
async fn accepted_steer_stores_one_member_with_a_refreshed_ttl_and_no_seen_mark() {
    let generation_id = id("accept");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let (status, body) = harness
        .steer(&generation_id, &steer_body("steer-1", "answer now"))
        .await;
    assert_eq!(status, 200);
    assert_eq!(DoorHarness::tool_ok_payload(&body)["accepted"], json!(true));
    assert_eq!(
        harness.members(&generation_id).await,
        [json!({"steeringId": "steer-1", "text": "answer now"})]
    );
    let ttl = harness
        .ttl(&harness.keys.generation_record(&generation_id))
        .await;
    assert!(
        ttl > 0 && ttl <= 900,
        "the append carries its expiry: {ttl}"
    );
    assert!(
        !harness.exists(&harness.keys.seen(&generation_id)).await,
        "steering writes no seen-mark"
    );
    assert!(
        harness.pushes.lock().unwrap().is_empty(),
        "steering never touches the envelope queue"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn identical_reposts_dedupe_byte_identically_and_refresh_the_ttl() {
    let generation_id = id("dupe");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    for _ in 0..2 {
        let (status, body) = harness
            .steer(&generation_id, &steer_body("steer-1", "first post"))
            .await;
        assert_eq!(status, 200);
        assert_eq!(DoorHarness::tool_ok_payload(&body)["accepted"], json!(true));
    }
    assert_eq!(
        harness.members(&generation_id).await,
        [json!({"steeringId": "steer-1", "text": "first post"})]
    );
    assert!(
        harness
            .ttl(&harness.keys.generation_record(&generation_id))
            .await
            > 0
    );
    harness.teardown().await;
}

#[tokio::test]
async fn same_id_with_different_text_is_a_second_member_never_merged() {
    let generation_id = id("second");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    assert_eq!(
        harness
            .steer(&generation_id, &steer_body("steer-1", "first post"))
            .await
            .0,
        200
    );
    assert_eq!(
        harness
            .steer(&generation_id, &steer_body("steer-1", "edited post"))
            .await
            .0,
        200
    );
    assert_eq!(
        harness.members(&generation_id).await,
        [
            json!({"steeringId": "steer-1", "text": "edited post"}),
            json!({"steeringId": "steer-1", "text": "first post"}),
        ]
    );
    harness.teardown().await;
}

#[tokio::test]
async fn drain_returns_entries_in_append_order() {
    let generation_id = id("order");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    for (n, text) in ["alpha", "beta", "gamma"].iter().enumerate() {
        assert_eq!(
            harness
                .steer(&generation_id, &steer_body(&format!("s-{n}"), text))
                .await
                .0,
            200
        );
    }
    let read = drain(&mut harness.redis.clone(), &harness.keys, &generation_id)
        .await
        .unwrap();
    assert_eq!(
        read.entries
            .iter()
            .map(|entry| entry.text.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "beta", "gamma"],
    );
    harness.teardown().await;
}

#[tokio::test]
async fn bad_key_401s_and_appends_nothing() {
    let harness = DoorHarness::standard().await;
    let generation_id = id("auth");
    let valid = token();
    let mut tampered = valid.clone();
    let last = tampered.pop().unwrap();
    tampered.push(if last == 'A' { 'B' } else { 'A' });
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "steer_generation",
            "arguments": {
                "generationId": generation_id,
                "steeringId": "steer-1",
                "text": "nope"
            }
        }
    });
    for cred in [None, Some(""), Some("not-the-key"), Some(tampered.as_str())] {
        let (status, body) = harness
            .request("POST", "/mcp", Some(&payload.to_string()), cred)
            .await;
        assert_eq!(status, 401);
        assert_eq!(body, json!({"error": "unauthorized"}));
    }
    let dup = reqwest::Client::new()
        .post(format!("{}/mcp", harness.base))
        .header("authorization", format!("Bearer {valid}"))
        .header("authorization", format!("Bearer {valid}"))
        .header("x-id-token", id_token())
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(dup.status().as_u16(), 401);
    assert!(harness.members(&generation_id).await.is_empty());
    harness.teardown().await;
}

#[tokio::test]
async fn pointed_400_table_for_malformed_steering_bodies() {
    let generation_id = id("bad");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let cases: Vec<(Value, &str)> = vec![
        (
            json!({"steeringId": "s", "text": "t", "extra": 1}),
            r#"(root): Unrecognized key: "extra""#,
        ),
        (
            json!({"steeringId": "", "text": "t"}),
            "steeringId: Too small: expected string to have >=1 characters",
        ),
        (
            json!({"steeringId": "s", "text": ""}),
            "text: Too small: expected string to have >=1 characters",
        ),
        (
            json!({"steeringId": "s", "text": "x".repeat(8193)}),
            "text: text exceeds the STEERING_MAX_TEXT_BYTES bound of 8192 bytes",
        ),
    ];
    for (wire, _detail) in &cases {
        let (status, body) = harness.steer(&generation_id, wire).await;
        assert_eq!(status, 200, "wire: {wire}");
        assert_eq!(body["result"]["isError"], true, "wire: {wire}: {body}");
        assert!(harness.members(&generation_id).await.is_empty());
    }
    let (status, _) = harness
        .request("POST", "/mcp", Some("definitely not json"), Some(&token()))
        .await;
    assert_eq!(status, 400);
    assert!(harness.members(&generation_id).await.is_empty());
    harness.teardown().await;
}

#[tokio::test]
async fn settled_mark_409s_before_dedupe_and_appends_nothing() {
    let generation_id = id("settled");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    assert_eq!(
        harness
            .steer(&generation_id, &steer_body("steer-1", "in time"))
            .await
            .0,
        200
    );
    let _: () = redis::cmd("HSET")
        .arg(harness.keys.generation_record(&generation_id))
        .arg("status")
        .arg("settled")
        .arg("settledAtMs")
        .arg(tessera::record::now_ms())
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    let (status, body) = harness
        .steer(&generation_id, &steer_body("steer-1", "in time"))
        .await;
    assert_eq!(status, 200, "the settled gate runs before dedupe");
    assert_eq!(body["result"]["isError"], true);
    assert_eq!(
        harness.members(&generation_id).await,
        [json!({"steeringId": "steer-1", "text": "in time"})],
        "the refused post left no second member"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn unknown_generation_id_accepts_silently() {
    let generation_id = id("unknown");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let (status, body) = harness
        .steer(&generation_id, &steer_body("steer-1", "anyone?"))
        .await;
    assert_eq!(status, 200);
    assert_eq!(DoorHarness::tool_ok_payload(&body)["accepted"], json!(true));
    assert_eq!(
        harness.members(&generation_id).await,
        [json!({"steeringId": "steer-1", "text": "anyone?"})]
    );
    assert!(
        harness
            .ttl(&harness.keys.generation_record(&generation_id))
            .await
            > 0
    );
    assert!(harness.record_status(&generation_id).await.is_none());
    assert!(harness.pushes.lock().unwrap().is_empty());
    harness.teardown().await;
}

#[tokio::test]
async fn every_accepted_append_refreshes_the_set_ttl() {
    let generation_id = id("ttl");
    let harness = DoorHarness::with_knobs_and_generations(2, 8192, &[&generation_id]).await;
    assert_eq!(
        harness
            .steer(&generation_id, &steer_body("steer-1", "one"))
            .await
            .0,
        200
    );
    assert_eq!(
        harness
            .ttl(&harness.keys.generation_record(&generation_id))
            .await,
        2
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        harness
            .ttl(&harness.keys.generation_record(&generation_id))
            .await
            <= 1
    );
    assert_eq!(
        harness
            .steer(&generation_id, &steer_body("steer-2", "two"))
            .await
            .0,
        200
    );
    assert_eq!(
        harness
            .ttl(&harness.keys.generation_record(&generation_id))
            .await,
        2
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        harness
            .steer(&generation_id, &steer_body("steer-2", "two"))
            .await
            .0,
        200,
        "a retried identical steer renews the window too"
    );
    assert_eq!(
        harness
            .ttl(&harness.keys.generation_record(&generation_id))
            .await,
        2
    );
    assert_eq!(harness.members(&generation_id).await.len(), 2);
    harness.teardown().await;
}

#[tokio::test]
async fn freeform_segments_accept_but_queries_methods_and_bad_encoding_404() {
    let not_uuid = "not-a-uuid-at-all";
    let harness = DoorHarness::for_generations(&[not_uuid, ".", ".."]).await;
    assert_eq!(harness.steer(not_uuid, &steer_body("s", "t")).await.0, 200);
    for id_val in [".", ".."] {
        let (status, parsed) = harness.steer(id_val, &steer_body("dot", "redirect")).await;
        assert_eq!(status, 200, "freeform generationId {id_val}");
        assert_eq!(
            DoorHarness::tool_ok_payload(&parsed)["accepted"],
            json!(true)
        );
        assert_eq!(
            harness.members(id_val).await,
            [json!({"steeringId": "dot", "text": "redirect"})]
        );
    }
    let auth = token();
    for path in [
        format!("/v1/envelopes/{}/steering?x=1", id("q")),
        format!("/v1/envelopes/{}/steering", id("g")),
        "/v1/envelopes/%ZZ/steering".into(),
        "/v1/envelopes//steering".into(),
    ] {
        let (status, _) = harness
            .raw_post(&path, &steer_body("s", "t").to_string())
            .await;
        assert_eq!(status, 404, "retired REST route {path}");
    }
    let gotten = harness
        .request(
            "GET",
            &format!("/v1/envelopes/{}/steering", id("g")),
            None,
            Some(&auth),
        )
        .await;
    assert_eq!(gotten.0, 404);
    harness.teardown().await;
}

#[tokio::test]
async fn concurrent_posts_bound_at_64_with_exact_retries_accepted() {
    let generation_id = id("cap");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let client = reqwest::Client::new();
    let auth = token();
    let id_tok = id_token();
    let posts = (0..80).map(|n| {
        let client = client.clone();
        let base = harness.base.clone();
        let generation_id = generation_id.clone();
        let auth = auth.clone();
        let id_tok = id_tok.clone();
        let capture = harness.capture.clone();
        let body = json!({
            "jsonrpc": "2.0",
            "id": n,
            "method": "tools/call",
            "params": {
                "name": "steer_generation",
                "arguments": {
                    "generationId": generation_id,
                    "steeringId": format!("s-{n}"),
                    "text": format!("text-{n}")
                }
            }
        });
        async move {
            let response = client
                .post(format!("{base}/mcp"))
                .bearer_auth(&auth)
                .header("x-id-token", &id_tok)
                .json(&body)
                .send()
                .await
                .unwrap();
            let status = response.status();
            let text = response.text().await.unwrap();
            assert_eq!(
                status,
                reqwest::StatusCode::OK,
                "steer_generation must answer 200 JSON-RPC, never 503; body={text}; warns={:?}",
                capture.with_message("WARN", "failed to append steering entry")
            );
            let parsed: Value = serde_json::from_str(&text).unwrap();
            if parsed["result"]["isError"] == json!(true) {
                false
            } else {
                assert_eq!(
                    DoorHarness::tool_ok_payload(&parsed)["accepted"],
                    json!(true),
                    "unexpected steer_generation response: {parsed}"
                );
                true
            }
        }
    });
    let outcomes: Vec<bool> = futures::future::join_all(posts).await;
    assert_eq!(
        outcomes.iter().filter(|ok| **ok).count(),
        64,
        "exactly the cap accepts: {outcomes:?}"
    );
    assert_eq!(
        outcomes.iter().filter(|ok| !**ok).count(),
        16,
        "the rest hit the cap: {outcomes:?}"
    );
    let count: i64 = redis::cmd("HGET")
        .arg(harness.keys.generation_record(&generation_id))
        .arg("steeringCount")
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    assert_eq!(count, STEERING_CAP as i64);
    let accepted = outcomes.iter().position(|ok| *ok).unwrap();
    let (status, body) = harness
        .steer(
            &generation_id,
            &steer_body(&format!("s-{accepted}"), &format!("text-{accepted}")),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(
        DoorHarness::tool_ok_payload(&body)["accepted"],
        json!(true),
        "an exact retry still succeeds at capacity"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn wrong_typed_key_fails_closed_with_503_and_stores_nothing() {
    let generation_id = id("wrongtype");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let _: () = redis::cmd("SET")
        .arg(harness.keys.generation_record(&generation_id))
        .arg("not-a-set")
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    let (status, _) = harness
        .steer(&generation_id, &steer_body("steer-1", "never lands"))
        .await;
    assert_eq!(status, 503);
    let kind: String = redis::cmd("TYPE")
        .arg(harness.keys.generation_record(&generation_id))
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    assert_eq!(kind, "string", "the failed append stored nothing");
    harness.teardown().await;
}

#[tokio::test]
async fn append_outcomes_cover_the_lua_branches() {
    let harness = DoorHarness::standard().await;
    let generation_id = id("lua");
    let knobs = SteeringKnobs {
        settled_window_seconds: 300,
        record_ttl_seconds: 900,
        max_text_bytes: 8192,
    };
    let mut con = harness.redis.clone();
    let entry = tessera::steering::SteeringEntry {
        steering_id: "s1".into(),
        text: "hi".into(),
    };
    assert_eq!(
        append(&mut con, &harness.keys, &generation_id, &entry, &knobs)
            .await
            .unwrap(),
        AppendOutcome::Accepted
    );
    assert_eq!(
        append(&mut con, &harness.keys, &generation_id, &entry, &knobs)
            .await
            .unwrap(),
        AppendOutcome::Duplicate
    );
    let _: () = redis::cmd("HSET")
        .arg(harness.keys.generation_record(&generation_id))
        .arg("status")
        .arg("settled")
        .arg("settledAtMs")
        .arg(tessera::record::now_ms())
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(
        append(&mut con, &harness.keys, &generation_id, &entry, &knobs)
            .await
            .unwrap(),
        AppendOutcome::Settled
    );
    harness.teardown().await;
}

#[tokio::test]
async fn drain_skips_malformed_members_without_their_text_and_cleans_all_malformed() {
    let harness = DoorHarness::standard().await;
    let generation_id = id("drain");
    let secret = "SECRET-TEXT-never-logged";
    let members = vec![
        json!({"steeringId": "good-1", "text": "keep me"}).to_string(),
        "not json".to_owned(),
        json!({"steeringId": "", "text": secret}).to_string(),
        json!({"steeringId": "good-2", "text": "me too", "extra": 1}).to_string(),
    ];
    let _: () = redis::cmd("HSET")
        .arg(harness.keys.generation_record(&generation_id))
        .arg("steeringCount")
        .arg(members.len())
        .arg("steeringJson")
        .arg(serde_json::to_string(&members).unwrap())
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    let read = drain(&mut harness.redis.clone(), &harness.keys, &generation_id)
        .await
        .unwrap();
    assert_eq!(
        read.entries
            .iter()
            .map(|entry| entry.steering_id.as_str())
            .collect::<Vec<_>>(),
        ["good-1", "good-2"]
    );
    assert!(harness.members(&generation_id).await.is_empty());
    let warns = harness
        .capture
        .with_message("WARN", "malformed steering entry skipped");
    let relevant: Vec<_> = warns
        .iter()
        .filter(|line| {
            line.fields
                .get("generation_id")
                .is_some_and(|v| v == &generation_id)
        })
        .collect();
    assert_eq!(relevant.len(), 2, "one WARN per malformed member");
    for warn in &relevant {
        assert!(
            !warn.has_text(secret) && !warn.has_text("keep me") && !warn.has_text("me too"),
            "malformed WARNs never carry text: {warn:?}"
        );
    }
    let all_bad = id("allbad");
    let _: () = redis::cmd("HSET")
        .arg(harness.keys.generation_record(&all_bad))
        .arg("steeringCount")
        .arg(1)
        .arg("steeringJson")
        .arg(r#"["junk"]"#)
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    let read = drain(&mut harness.redis.clone(), &harness.keys, &all_bad)
        .await
        .unwrap();
    assert!(
        read.entries.is_empty(),
        "an all-malformed list drains clean"
    );
    assert!(harness.members(&all_bad).await.is_empty());
    harness.teardown().await;
}

#[tokio::test]
async fn drain_on_a_wrong_typed_key_errors_for_fail_open_boundaries() {
    let harness = DoorHarness::standard().await;
    let generation_id = id("drainwrong");
    let _: () = redis::cmd("SET")
        .arg(harness.keys.generation_record(&generation_id))
        .arg("not-a-set")
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    assert!(
        drain(&mut harness.redis.clone(), &harness.keys, &generation_id)
            .await
            .is_err(),
        "the boundary fails open on a reader error"
    );
    harness.teardown().await;
}

/// Message content is a string or an array of `{type: "text", text}` parts.
fn content_text(content: &Value) -> String {
    match content {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect(),
        other => panic!("unexpected content shape: {other}"),
    }
}

fn envelope_wire(generation_id: &str) -> Value {
    json!({
        "v": 1,
        "agentId": "agent-it",
        "agentName": "Atlas",
        "interfaceId": "web",
        "prompt": "hello there",
        "generationId": generation_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "retries": 0,
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        "inference": [{"service": "openrouter", "model": "mock/model"}],
    })
}

fn generation_config() -> GenerationConfig {
    GenerationConfig {
        effort_default: tessera::generation::Effort::High,
        effort_max: tessera::generation::Effort::Max,
        max_output_tokens: 3500,
        temperature: 0.9,
        timeout_ms: 60_000,
        idle_timeout_ms: 5_000,
        total_ceiling_ms: 115_000,
        recursion_limit: Some(17),
        compaction_enabled: false,
        compaction_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
        compaction_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
        compaction_summary_target_tokens:
            tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
        compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
        compaction_inference_routing: None,
        has_openrouter_key: true,
        has_isoquant_key: true,
    }
}

#[tokio::test]
async fn start_boundary_injects_pending_steering_and_reports_applied() {
    let generation_id = id("genstart");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let server = mock_openai::start().await;
    let (status, body) = harness
        .steer(&generation_id, &steer_body("s-mid", "answer now"))
        .await;
    assert_eq!(status, 200);
    assert_eq!(DoorHarness::tool_ok_payload(&body)["accepted"], json!(true));
    let wire = envelope_wire_for(&generation_id, "anthropic/claude-sonnet-4.5");
    let envelope = validate_envelope(&wire, &inference().default_route).unwrap();
    let responder = GenerationResponder::new(
        Generator::openrouter(OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url)),
        generation_config(),
    )
    .with_steering(SteeringDeps {
        redis: harness.redis.clone(),
        keys: harness.keys.clone(),
        knobs: SteeringKnobs {
            settled_window_seconds: 300,
            record_ttl_seconds: 900,
            max_text_bytes: 8192,
        },
    });
    let reply = responder
        .respond(
            &envelope,
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    let (_, body) = server.recorded.last().await;
    let messages = body["messages"].as_array().unwrap();
    let incoming = messages.iter().position(|m| m["role"] == "user").unwrap();
    let user_text: String = messages[incoming..]
        .iter()
        .map(|m| content_text(&m["content"]))
        .collect();
    let (_, after_prompt) = user_text.split_once("hello there").unwrap();
    assert!(after_prompt.contains("[caller steering] answer now"));
    assert!(messages[incoming - 1].to_string().contains("cache_control"));
    assert!(
        !messages[incoming..]
            .iter()
            .any(|m| m.to_string().contains("cache_control"))
    );
    assert_eq!(
        reply.extra.get("steering"),
        Some(&json!({"applied": ["s-mid"]})),
        "the outcome carries steering.applied"
    );
    assert!(harness.members(&generation_id).await.is_empty());
    harness.teardown().await;
}

#[tokio::test]
async fn empty_start_boundary_generates_without_steering_fields() {
    let harness = DoorHarness::standard().await;
    let server = mock_openai::start().await;
    let generation_id = id("genempty");
    let envelope =
        validate_envelope(&envelope_wire(&generation_id), &inference().default_route).unwrap();
    let responder = GenerationResponder::new(
        Generator::openrouter(OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url)),
        generation_config(),
    )
    .with_steering(SteeringDeps {
        redis: harness.redis.clone(),
        keys: harness.keys.clone(),
        knobs: SteeringKnobs {
            settled_window_seconds: 300,
            record_ttl_seconds: 900,
            max_text_bytes: 8192,
        },
    });
    let reply = responder
        .respond(
            &envelope,
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert!(
        !reply.extra.contains_key("steering"),
        "no injection means no steering field: {:?}",
        reply.extra
    );
    harness.teardown().await;
}

#[tokio::test]
async fn settle_marks_write_the_mark_delete_the_list_and_count_leftovers() {
    let harness = DoorHarness::standard().await;
    let generation_id = id("settle");
    let envelope =
        validate_envelope(&envelope_wire(&generation_id), &inference().default_route).unwrap();
    let wires = vec![
        json!({"steeringId": "s1", "text": "one"}).to_string(),
        json!({"steeringId": "s2", "text": "two"}).to_string(),
    ];
    let _: () = redis::cmd("HSET")
        .arg(harness.keys.generation_record(&generation_id))
        .arg("steeringCount")
        .arg(wires.len())
        .arg("steeringJson")
        .arg(serde_json::to_string(&wires).unwrap())
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    let before = tessera::record::now_ms();
    let (json, _, _): (Vec<Option<String>>, i64, i64) = settle_marks(
        &harness.keys,
        &envelope,
        TaskDoneVerdict::Accomplished,
        300,
        before,
    )
    .query_async(&mut harness.redis.clone())
    .await
    .unwrap();
    let dropped = tessera::record::steering_array_length(
        &json.into_iter().next().flatten().unwrap_or_default(),
    );
    assert_eq!(dropped, 2, "the cleared array's length counts members");
    let record: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(harness.keys.generation_record(&generation_id))
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    assert_eq!(record.get("status").map(String::as_str), Some("settled"));
    assert_eq!(
        record.get("verdict").map(String::as_str),
        Some("accomplished")
    );
    let settled_at: u64 = record
        .get("settledAtMs")
        .expect("settledAtMs written")
        .parse()
        .unwrap();
    assert!(
        (before..=tessera::record::now_ms()).contains(&settled_at),
        "settledAtMs is the settle MULTI's wall clock"
    );
    assert!(!record.contains_key("steeringJson"), "steering cleared");
    assert!(
        !record.contains_key("steeringCount"),
        "steering count cleared"
    );
    assert!(
        harness
            .ttl(&harness.keys.generation_record(&generation_id))
            .await
            > 0
    );
    assert!(harness.members(&generation_id).await.is_empty());
    let empty_id = id("settleempty");
    let empty = validate_envelope(&envelope_wire(&empty_id), &inference().default_route).unwrap();
    let (empty_json, _, _): (Vec<Option<String>>, i64, i64) =
        settle_marks(&harness.keys, &empty, TaskDoneVerdict::Failed, 300, before)
            .query_async(&mut harness.redis.clone())
            .await
            .unwrap();
    let empty_dropped = empty_json
        .into_iter()
        .next()
        .flatten()
        .map(|raw| tessera::record::steering_array_length(&raw))
        .unwrap_or(0);
    assert_eq!(empty_dropped, 0, "an empty set settles silently");
    harness.teardown().await;
}

impl DoorHarness {}

fn envelope_wire_for(generation_id: &str, model: &str) -> Value {
    let mut wire = envelope_wire(generation_id);
    wire["inference"] = json!([{"service": "openrouter", "model": model}]);
    wire
}

/// A stub Brave endpoint answering one hit, so the executed search
/// completes and the mid-generation boundary runs.
async fn start_brave_stub() -> String {
    use axum::{Json, Router, routing::get};
    let app = Router::new().route(
        "/res/v1/web/search",
        get(|| async {
            Json(json!({
                "web": {"results": [{
                    "url": "https://example.com/mars",
                    "title": "Mars news",
                    "description": "fresh sample-return news",
                }]}
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

#[tokio::test]
async fn mid_generation_steer_revises_the_registered_description() {
    // The steer-node rule: once a registration lands, the first entry
    // drained at a mid-generation boundary revises the task description;
    // a failed commit only warns. The first batch registers and searches
    // in one round; a steer posted in its flight must revise the task.
    let generation_id = id("genrev");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let server = mock_openai::start().await;
    let brave_base_url = start_brave_stub().await;
    let mut wire = envelope_wire_for(&generation_id, "mock/register-search-hold-then-answer");
    wire["search"] = json!({"provider": ["brave"]});
    let envelope = validate_envelope(&wire, &inference().default_route).unwrap();
    let registry = TaskRegistry::new(
        harness.redis.clone(),
        harness.keys.clone(),
        TaskKnobs {
            register_min_turns: 3,
            description_max_bytes: 512,
            entry_ttl_seconds: 160,
            list_max: 10,
        },
    );
    let responder = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
        ),
        generation_config(),
    )
    .with_tasks(registry.clone())
    .with_search(tessera::generation::SearchConfig {
        tool_timeout_ms: 5_000,
        top_result_count: 5,
        provider_allowlist: vec!["brave".into()],
        content_gate: false,
        content_token_ceiling: None,
        brave_api_key: Some("brave-key".into()),
        brave_base_url,
        exa_api_key: None,
        exa_base_url: "https://api.exa.ai".into(),
        firecrawl_api_key: None,
        firecrawl_base_url: "https://api.firecrawl.dev".into(),
        octen_api_key: None,
        octen_base_url: "https://api.octen.ai".into(),
    })
    .with_steering(SteeringDeps {
        redis: harness.redis.clone(),
        keys: harness.keys.clone(),
        knobs: SteeringKnobs {
            settled_window_seconds: 300,
            record_ttl_seconds: 900,
            max_text_bytes: 8192,
        },
    });
    let responding = tokio::spawn(async move {
        responder
            .respond(
                &envelope,
                tessera::context::LoadedContext::default(),
                support::test_stream(false).await.emitter(),
                None,
                CancellationToken::new(),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while server.recorded.bodies().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first model turn starts");
    let (status, body) = harness
        .steer(
            &generation_id,
            &steer_body("s-rev", "follow the revised scope"),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(DoorHarness::tool_ok_payload(&body)["accepted"], json!(true));
    let reply = tokio::time::timeout(Duration::from_secs(30), responding)
        .await
        .expect("generation finishes")
        .expect("the responder task stays alive")
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Searched and revised.");
    let entries = registry
        .list_by_agent("agent-it")
        .await
        .expect("the task list reads");
    assert!(
        entries
            .iter()
            .any(|entry| entry.description == "follow the revised scope"),
        "the mid-generation steer revised the registered description: {entries:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn mid_generation_steer_reaches_the_next_model_turn() {
    // The production path: the real `GenerationResponder` over the real
    // tool loop. The first model turn holds its tool call in flight; a
    // steer posted in that window must ride the next model request and
    // join the outcome's `steering.applied` alongside the start drain.
    let generation_id = id("genmid");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let server = mock_openai::start().await;
    let (status, body) = harness
        .steer(&generation_id, &steer_body("s-first", "answer now"))
        .await;
    assert_eq!(status, 200);
    assert_eq!(DoorHarness::tool_ok_payload(&body)["accepted"], json!(true));
    let envelope = validate_envelope(
        &envelope_wire_for(&generation_id, "mock/steer-then-answer"),
        &inference().default_route,
    )
    .unwrap();
    let responder = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
        ),
        generation_config(),
    )
    .with_tasks(TaskRegistry::new(
        harness.redis.clone(),
        harness.keys.clone(),
        TaskKnobs {
            register_min_turns: 3,
            description_max_bytes: 512,
            entry_ttl_seconds: 160,
            list_max: 10,
        },
    ))
    .with_steering(SteeringDeps {
        redis: harness.redis.clone(),
        keys: harness.keys.clone(),
        knobs: SteeringKnobs {
            settled_window_seconds: 300,
            record_ttl_seconds: 900,
            max_text_bytes: 8192,
        },
    });
    let responding = tokio::spawn(async move {
        responder
            .respond(
                &envelope,
                tessera::context::LoadedContext::default(),
                support::test_stream(false).await.emitter(),
                None,
                CancellationToken::new(),
            )
            .await
    });
    // The first turn holds its tool call in flight: steer through that
    // window, after the start drain and before the next model request.
    tokio::time::timeout(Duration::from_secs(10), async {
        while server.recorded.bodies().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first model turn starts");
    let (status, body) = harness
        .steer(&generation_id, &steer_body("s-mid", "steer the turn"))
        .await;
    assert_eq!(status, 200);
    assert_eq!(
        DoorHarness::tool_ok_payload(&body),
        json!({"accepted": true, "generationId": generation_id})
    );
    let reply = tokio::time::timeout(Duration::from_secs(30), responding)
        .await
        .expect("generation finishes")
        .expect("the responder task stays alive")
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Steered and done.");
    assert_eq!(
        reply.extra.get("steering"),
        Some(&json!({"applied": ["s-first", "s-mid"]})),
        "both boundaries fold into one applied list"
    );
    let bodies = server.recorded.bodies().await;
    assert!(
        bodies.len() >= 2,
        "the tool round ran a second model turn: {bodies:?}"
    );
    let messages = bodies[1]["messages"]
        .as_array()
        .expect("the second turn replays history");
    assert!(
        messages.iter().any(|message| {
            !message["content"].is_null()
                && content_text(&message["content"]).contains("[caller steering] steer the turn")
        }),
        "the mid-generation steer rode the next model request: {messages:?}"
    );
    harness.teardown().await;
}

/// The hermetic exporter seam: one root plus tool observations per attempt.
#[derive(Clone, Debug, Default)]
struct MemoryExporter {
    spans: Arc<Mutex<Vec<SpanData>>>,
}

impl MemoryExporter {
    fn roots(&self, name: &str) -> Vec<SpanData> {
        self.spans
            .lock()
            .unwrap()
            .iter()
            .filter(|span| span.name == name)
            .cloned()
            .collect()
    }
}

impl SpanExporter for MemoryExporter {
    async fn export(&self, mut batch: Vec<SpanData>) -> OTelSdkResult {
        self.spans.lock().unwrap().append(&mut batch);
        Ok(())
    }
}

fn trace_attr(span: &SpanData, key: &str) -> Option<Attr> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.clone())
}

fn trace_meta(span: &SpanData, key: &str) -> Value {
    let name = format!("langfuse.observation.metadata.{key}");
    let found =
        trace_attr(span, &name).unwrap_or_else(|| panic!("observation metadata {key} is present"));
    let Attr::String(encoded) = found else {
        panic!("observation metadata {key} rides JSON-encoded");
    };
    serde_json::from_str(encoded.as_str()).unwrap()
}

fn keyless_search() -> tessera::generation::SearchConfig {
    tessera::generation::SearchConfig {
        tool_timeout_ms: 1_000,
        top_result_count: 5,
        provider_allowlist: vec!["brave".into()],
        content_gate: false,
        content_token_ceiling: None,
        brave_api_key: None,
        brave_base_url: "https://api.search.brave.com".into(),
        exa_api_key: None,
        exa_base_url: "https://api.exa.ai".into(),
        firecrawl_api_key: None,
        firecrawl_base_url: "https://api.firecrawl.dev".into(),
        octen_api_key: None,
        octen_base_url: "https://api.octen.ai".into(),
    }
}

/// T1: one production-path attempt traces its tool round, its steering ids,
/// and its terminal spend on the same root span.
#[tokio::test]
async fn production_path_trace_carries_tools_steering_and_spend() {
    let generation_id = id("trace");
    let harness = DoorHarness::for_generations(&[&generation_id]).await;
    let server = mock_openai::start().await;
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let (status, body) = harness
        .steer(&generation_id, &steer_body("s-trace", "answer now"))
        .await;
    assert_eq!(status, 200);
    assert_eq!(DoorHarness::tool_ok_payload(&body)["accepted"], json!(true));
    let mut wire = envelope_wire_for(&generation_id, "mock/search-then-answer");
    wire["search"] = json!({"provider": ["brave"]});
    let envelope = validate_envelope(&wire, &inference().default_route).unwrap();
    let responder = GenerationResponder::new(
        Generator::openrouter(OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url)),
        generation_config(),
    )
    .with_steering(SteeringDeps {
        redis: harness.redis.clone(),
        keys: harness.keys.clone(),
        knobs: SteeringKnobs {
            settled_window_seconds: 300,
            record_ttl_seconds: 900,
            max_text_bytes: 8192,
        },
    })
    .with_tracer(tracer)
    .with_search(keyless_search());
    responder
        .respond(
            &envelope,
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1, "one root span per attempt");
    assert_eq!(trace_meta(&roots[0], "steeringApplied"), json!(["s-trace"]));
    assert_eq!(
        trace_meta(&roots[0], "providerGenerationId"),
        json!("gen-mock-1")
    );
    assert_eq!(trace_meta(&roots[0], "costUsd"), json!(0.000123));
    let tools = exporter.roots(tessera::observability::TOOL_SPAN_NAME);
    assert_eq!(tools.len(), 1, "one observation span per executed call");
    assert_eq!(
        tools[0].span_context.trace_id(),
        roots[0].span_context.trace_id(),
        "tool observations parent onto the attempt trace"
    );
    let rounds = exporter.roots(tessera::observability::TOOL_ROUND_SPAN_NAME);
    assert_eq!(rounds.len(), 1, "one round span per executed batch");
    assert_eq!(
        rounds[0].parent_span_id,
        roots[0].span_context.span_id(),
        "rounds parent onto the attempt root"
    );
    assert_eq!(
        tools[0].parent_span_id,
        rounds[0].span_context.span_id(),
        "tool observations parent onto their round"
    );
    assert_eq!(trace_meta(&tools[0], "tool"), json!("web_search"));
    harness.teardown().await;
}

#[tokio::test]
async fn redelivery_clear_counts_entries_not_fields() {
    use tessera::drain::clear_stale_steering_marks;
    let harness = DoorHarness::standard().await;
    let generation_id = id("redeliver");
    let wires: Vec<String> = (1..=5)
        .map(|n| json!({"steeringId": format!("s{n}"), "text": format!("t{n}")}).to_string())
        .collect();
    let _: () = redis::cmd("HSET")
        .arg(harness.keys.generation_record(&generation_id))
        .arg("steeringCount")
        .arg(wires.len())
        .arg("steeringJson")
        .arg(serde_json::to_string(&wires).unwrap())
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    let (json, hdel): (Vec<Option<String>>, i64) =
        clear_stale_steering_marks(&harness.keys, &generation_id)
            .query_async(&mut harness.redis.clone())
            .await
            .unwrap();
    assert_eq!(hdel, 2, "HDEL reports fields");
    assert_eq!(
        tessera::record::cleared_steering_count(json),
        5,
        "the dropped total counts entries"
    );
    let record: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(harness.keys.generation_record(&generation_id))
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    assert!(!record.contains_key("steeringJson"), "steering cleared");
    assert!(
        !record.contains_key("steeringCount"),
        "steering count cleared"
    );
    harness.teardown().await;
}
