//! T6 at the loopback seam: two pushes on one agent + session share
//! continuity from the store alone — the second generation replays the first
//! pair, and the store holds both — while distinct sessions on the same agent
//! and interface remain isolated across DynamoDB.
//! `cargo test --features it-sqs` (needs TEST_REDIS_URL + TEST_SQS_ENDPOINT_URL).

#![cfg(feature = "it-sqs")]

mod it_support;
mod support;

use std::time::Duration;

use aws_config::BehaviorVersion;
use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::config::{Credentials, Region};
use chrono::{SecondsFormat, Utc};
use it_support::loopback::{OUTLET_SECRET, fast_knobs};
use it_support::run_suffix;
use serde_json::{Value, json};
use support::outlet_receiver::OutletReceiver;
use tessera::context::{ContextStore, ensure_context_table};
use tessera::drain::GenerationResponder;

const SETTLE_WITHIN: Duration = Duration::from_secs(20);

fn id(tag: &str) -> String {
    format!("{tag}-{}", run_suffix())
}

fn envelope_with_session(generation_id: &str, text: &str, session_id: Option<&str>) -> Value {
    let mut wire = json!({
        "v": 1,
        "agentId": "agent-it",
        "agentName": "Atlas",
        "interfaceId": "web",
        "outlet": {"service": "callback"},
        "prompt": text,
        "generationId": generation_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "retries": 0,
        "queuedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
    });
    if let Some(session_id) = session_id {
        wire["sessionId"] = json!(session_id);
    }
    wire
}

fn envelope(generation_id: &str, text: &str) -> Value {
    envelope_with_session(generation_id, text, None)
}

fn content_text(content: &Value) -> String {
    match content {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts.iter().filter_map(|p| p["text"].as_str()).collect(),
        _ => String::new(),
    }
}

fn texts(body: &Value) -> Vec<String> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| content_text(&m["content"]))
        .collect()
}

struct ContinuityHarness {
    infra: it_support::Infra,
    receiver: OutletReceiver,
    mock: support::mock_openai::MockServer,
    ddb: DynamoClient,
    table: String,
    store: ContextStore,
    drain: tessera::drain::DrainHandle,
}

impl ContinuityHarness {
    async fn start() -> Self {
        use tessera::generation::{Effort, GenerationConfig, Generator, OpenRouterConfig};

        let infra = it_support::Infra::with_dlq(2).await;
        let receiver = OutletReceiver::start(OUTLET_SECRET).await;
        let mock = support::mock_openai::start().await;
        let ddb_endpoint = std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
            .or_else(|_| std::env::var("TEST_SQS_ENDPOINT_URL"))
            .expect("TEST_DYNAMODB_ENDPOINT_URL or TEST_SQS_ENDPOINT_URL is required");
        let ddb_sdk = aws_config::defaults(BehaviorVersion::latest())
            .endpoint_url(ddb_endpoint)
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "it"))
            .load()
            .await;
        let ddb = DynamoClient::new(&ddb_sdk);
        let table = format!("tessera-it-cont-{}", run_suffix());
        ensure_context_table(&ddb, &table)
            .await
            .expect("ensure context table");
        let store = ContextStore::dynamodb(ddb.clone(), &table, infra.keys.clone(), 2_592_000);
        let responder = GenerationResponder::new(
            Generator::openrouter(
                OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
            ),
            GenerationConfig {
                effort_default: Effort::High,
                effort_max: Effort::Max,
                max_output_tokens: 3500,
                temperature: 0.9,
                timeout_ms: 60_000,
                idle_timeout_ms: 35_000,
                total_ceiling_ms: 115_000,
                recursion_limit: Some(17),
                compaction_enabled: false,
                compaction_token_threshold:
                    tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                compaction_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                compaction_summary_target_tokens:
                    tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                compaction_inference_routing: None,
                has_openrouter_key: true,
                has_isoquant_key: true,
            },
        );
        let mut parts = infra.drain_parts(&receiver.url(), responder);
        parts.context = store.clone();
        parts.context_loader = std::sync::Arc::new(store.clone());
        let drain = tessera::drain::start(parts, fast_knobs());
        Self {
            infra,
            receiver,
            mock,
            ddb,
            table,
            store,
            drain,
        }
    }

    async fn wait_settled(&self, generation_id: &str, label: &str) {
        it_support::loopback::wait_until(SETTLE_WITHIN, label, || async {
            self.infra.record_status(generation_id).await.as_deref() == Some("settled")
        })
        .await;
    }

    async fn teardown(self) {
        self.infra.wait_queue_empty(Duration::from_secs(10)).await;
        assert!(self.drain.shutdown().await);
        let _ = self.ddb.delete_table().table_name(&self.table).send().await;
        self.infra.teardown().await;
    }
}

/// Multi-turn continuity from the store alone, end to end: the second push
/// carries no history, yet its generation replays the first pair.
#[tokio::test]
async fn two_pushes_share_continuity_from_the_store_alone() {
    let h = ContinuityHarness::start().await;

    let first_id = id("first");
    h.infra
        .send_envelope(&envelope(&first_id, "first question"))
        .await;
    h.receiver.wait_for(1, SETTLE_WITHIN).await;
    h.wait_settled(&first_id, "first settle to commit context")
        .await;

    // Only after the first settle landed its pair does the second push go
    // in carrying no history at all.
    let second_id = id("second");
    h.infra
        .send_envelope(&envelope(&second_id, "second question"))
        .await;
    h.receiver.wait_for(2, SETTLE_WITHIN).await;
    h.wait_settled(&second_id, "second settle to commit context")
        .await;

    let callbacks = h.receiver.settle_quietly(Duration::from_secs(3)).await;
    assert_eq!(callbacks.len(), 2, "both pushes deliver");
    for callback in &callbacks {
        assert!(callback.verified, "the digest proof must verify");
        assert_eq!(callback.body["outcome"], "delivered");
        assert_eq!(callback.body["replyText"], "Hello world");
    }

    let bodies = h.mock.recorded.bodies().await;
    assert_eq!(bodies.len(), 2);
    let second = texts(&bodies[1]);
    let first_at = second
        .iter()
        .position(|t| t == "first question")
        .expect("the second generation replays the first human turn from the store alone");
    assert_eq!(second[first_at + 1], "Hello world", "pairs replay in order");
    let incoming = second.last().unwrap();
    assert!(
        incoming.starts_with(r#"<system-reminder type="ambient">"#)
            && incoming.ends_with("second question"),
        "the incoming text stays last behind the ambient reminder: {incoming}"
    );

    let key = tessera::context::ContextKey::new("agent-it", tessera::envelope::DEFAULT_SESSION_ID);
    let loaded = h.store.load(&key).await.unwrap();
    assert_eq!(
        loaded
            .context
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        vec![
            "first question",
            "Hello world",
            "second question",
            "Hello world"
        ],
        "both settled pairs append in order"
    );

    h.teardown().await;
}

/// Distinct sessions on the same agent and interface hydrate and append
/// independently across SQS, Drain, ContextLoader, and DynamoDB.
#[tokio::test]
async fn two_sessions_on_one_agent_and_interface_stay_isolated() {
    let h = ContinuityHarness::start().await;

    let default_id = id("sess-def");
    h.infra
        .send_envelope(&envelope_with_session(
            &default_id,
            "session default secret",
            None,
        ))
        .await;
    h.receiver.wait_for(1, SETTLE_WITHIN).await;
    h.wait_settled(&default_id, "default session settle to commit context")
        .await;

    let second_id = id("sess-2");
    h.infra
        .send_envelope(&envelope_with_session(
            &second_id,
            "session two question",
            Some("sess-2"),
        ))
        .await;
    h.receiver.wait_for(2, SETTLE_WITHIN).await;
    h.wait_settled(&second_id, "second session settle to commit context")
        .await;

    let callbacks = h.receiver.settle_quietly(Duration::from_secs(3)).await;
    assert_eq!(callbacks.len(), 2, "both pushes deliver");
    for callback in &callbacks {
        assert!(callback.verified, "the digest proof must verify");
        assert_eq!(callback.body["outcome"], "delivered");
        assert_eq!(callback.body["replyText"], "Hello world");
    }

    let bodies = h.mock.recorded.bodies().await;
    assert_eq!(bodies.len(), 2);
    let second = texts(&bodies[1]);
    assert!(
        second.iter().all(|t| !t.contains("session default secret")),
        "sess-2 must not see default session history: {second:?}"
    );
    let incoming = second.last().unwrap();
    assert!(
        incoming.ends_with("session two question"),
        "the incoming text stays last: {incoming}"
    );

    let default_key =
        tessera::context::ContextKey::new("agent-it", tessera::envelope::DEFAULT_SESSION_ID);
    let default_loaded = h.store.load(&default_key).await.unwrap();
    assert_eq!(
        default_loaded
            .context
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        vec!["session default secret", "Hello world"]
    );
    let second_key = tessera::context::ContextKey::new("agent-it", "sess-2");
    let second_loaded = h.store.load(&second_key).await.unwrap();
    assert_eq!(
        second_loaded
            .context
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        vec!["session two question", "Hello world"]
    );

    h.teardown().await;
}
