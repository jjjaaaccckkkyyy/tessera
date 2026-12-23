//! T6 against real DynamoDB: hydration continuity through the responder, and
//! compaction keeping the cap with a covering summary.
//! `cargo test --features it-sqs` (needs TEST_DYNAMODB_ENDPOINT_URL or TEST_SQS_ENDPOINT_URL).

use crate::it_support;
use crate::support;

use std::sync::{Arc, Mutex};

use aws_config::BehaviorVersion;
use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::config::{Credentials, Region};
use it_support::{inference, run_suffix};
use opentelemetry::Value as Attr;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SpanData, SpanExporter},
};
use serde_json::{Map, json};
use tessera::compaction::{COMPACTION_RETAIN_MESSAGES, Compacted, Compactor};
use tessera::context::{CompactRewriteOutcome, ContextStore, ensure_context_table};
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{Envelope, validate_envelope};
use tessera::generation::{Effort, GenerationConfig};
use tessera::keys::Keys;
use tessera::observability::{AttemptSettlement, AttemptStart, SettledOutcome, Tracer};
use tessera::outlet::CallbackBody;
use tokio_util::sync::CancellationToken;

fn dynamodb_endpoint() -> String {
    std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
        .or_else(|_| std::env::var("TEST_SQS_ENDPOINT_URL"))
        .expect("TEST_DYNAMODB_ENDPOINT_URL or TEST_SQS_ENDPOINT_URL is required")
}

async fn dynamodb_client(endpoint: &str) -> DynamoClient {
    let sdk = aws_config::defaults(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("test", "test", None, None, "it"))
        .load()
        .await;
    DynamoClient::new(&sdk)
}

fn config() -> GenerationConfig {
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

struct Harness {
    ddb: DynamoClient,
    table: String,
    keys: Keys,
    agent: String,
    interface: String,
}

const SHARED_CONTEXT_TABLE: &str = "tessera-it-context-shared";
static SHARED_TABLE_INIT: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();

impl Harness {
    async fn new() -> Self {
        let ddb = dynamodb_client(&dynamodb_endpoint()).await;
        let suffix = run_suffix();
        let table = SHARED_CONTEXT_TABLE.to_owned();
        SHARED_TABLE_INIT
            .get_or_init(|| async {
                ensure_context_table(&ddb, SHARED_CONTEXT_TABLE)
                    .await
                    .expect("ensure shared context table");
            })
            .await;
        let keys = Keys::with_prefix(&format!("tessera-test-{suffix}:"));
        let agent = format!("agent-{}", &suffix[..8]);
        Self {
            ddb,
            table,
            keys,
            agent,
            interface: "web".into(),
        }
    }

    fn store(&self) -> ContextStore {
        ContextStore::dynamodb(self.ddb.clone(), &self.table, self.keys.clone(), 60)
    }

    fn default_key(&self) -> tessera::context::ContextKey {
        tessera::context::ContextKey::new(&self.agent, tessera::envelope::DEFAULT_SESSION_ID)
    }

    fn responder(&self, base_url: &str) -> GenerationResponder {
        GenerationResponder::new(
            tessera::generation::Generator::openrouter(
                tessera::generation::OpenRouterConfig::new("sk-or-test")
                    .with_base_url(base_url.to_owned()),
            ),
            config(),
        )
    }

    fn compactor(&self, base_url: &str) -> Compactor {
        Compactor::new(
            tessera::generation::Generator::openrouter(
                tessera::generation::OpenRouterConfig::new("sk-or-test")
                    .with_base_url(base_url.to_owned()),
            ),
            config(),
            self.store(),
        )
    }

    async fn teardown(self) {
        // Shared table stays live for sibling tests; items are isolated by unique prefix.
    }

    fn envelope(&self, generation_id: &str, text: &str, model: &str) -> Envelope {
        let wire = json!({
            "v": 1,
            "agentId": self.agent,
            "agentName": "Atlas",
            "interfaceId": self.interface,
            "prompt": text,
            "generationId": generation_id,
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-18T10:00:00.000Z",
            "inference": [{"service": "openrouter", "model": model}],
        });
        validate_envelope(&wire, &inference().default_route).expect("the fixture is valid")
    }
}

fn content_text(content: &serde_json::Value) -> String {
    match content {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Array(parts) => {
            parts.iter().filter_map(|p| p["text"].as_str()).collect()
        }
        _ => String::new(),
    }
}

fn texts(body: &serde_json::Value) -> Vec<String> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| content_text(&m["content"]))
        .collect()
}

#[tokio::test]
async fn the_second_push_replays_the_first_pair_from_the_store_alone() {
    let h = Harness::new().await;
    let server = support::mock_openai::start().await;
    let responder = h.responder(&server.base_url);
    let key = h.default_key();
    let store = h.store();
    store
        .append_delivered(&key, "first question", "first answer")
        .await
        .unwrap();
    let loaded = store.load(&key).await.unwrap();
    let stream = support::test_stream(false).await;

    let reply = responder
        .respond(
            &h.envelope("msg-2", "second question", "mock/text"),
            loaded,
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");

    let (_, body) = server.recorded.last().await;
    let got = texts(&body);
    let first = got.iter().position(|t| t == "first question").unwrap();
    assert_eq!(got[first + 1], "first answer", "pairs replay in order");
    let incoming = got.last().unwrap();
    assert!(
        incoming.starts_with(r#"<system-reminder type="ambient">"#)
            && incoming.ends_with("second question"),
        "the incoming text stays last behind the ambient reminder: {incoming}"
    );
    assert!(
        first > 0 && got[..first].iter().any(|t| t.starts_with("## Who you are")),
        "the core prompt still leads"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_stored_summary_rides_as_a_system_message() {
    let h = Harness::new().await;
    let server = support::mock_openai::start().await;
    let responder = h.responder(&server.base_url);
    let key = h.default_key();
    let store = h.store();
    store
        .append_delivered(&key, "seed-h", "seed-a")
        .await
        .unwrap();
    let snap = store.load(&key).await.unwrap().context;
    assert_eq!(
        store
            .compact_rewrite(&key, 2, "bridges so far", snap.revision)
            .await
            .unwrap(),
        CompactRewriteOutcome::Rewritten(0)
    );
    let loaded = store.load(&key).await.unwrap();
    let stream = support::test_stream(false).await;

    responder
        .respond(
            &h.envelope("msg-1", "hello", "mock/text"),
            loaded,
            stream.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    let (_, body) = server.recorded.last().await;
    let got = texts(&body);
    let summary_at = got
        .iter()
        .position(|t| t.contains("bridges so far"))
        .expect("the stored summary rides as a system message");
    assert!(
        got.last().unwrap().ends_with("hello"),
        "incoming message carries hello: {:?}",
        got.last()
    );
    assert!(summary_at < got.len() - 1);
    h.teardown().await;
}

#[tokio::test]
async fn two_responds_chain_continuity_without_caller_state() {
    let h = Harness::new().await;
    let server = support::mock_openai::start().await;
    let responder = h.responder(&server.base_url);
    let key = h.default_key();
    let store = h.store();

    let first = h.envelope("msg-1", "hello", "mock/text");
    let loaded1 = store.load(&key).await.unwrap();
    let stream1 = support::test_stream(false).await;
    responder
        .respond(
            &first,
            loaded1,
            stream1.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("first turn generates");
    let body = CallbackBody::delivered(&first, "Hello world".into(), Map::new());
    tessera::context::append_settled_pair(&store, &key, &first, &body)
        .await
        .unwrap();

    let loaded2 = store.load(&key).await.unwrap();
    let stream2 = support::test_stream(false).await;
    responder
        .respond(
            &h.envelope("msg-2", "and then?", "mock/text"),
            loaded2,
            stream2.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("second turn generates");
    let bodies = server.recorded.bodies().await;
    assert_eq!(bodies.len(), 2);
    let second = texts(&bodies[1]);
    let hello_at = second.iter().position(|t| t == "hello").unwrap();
    assert_eq!(second[hello_at + 1], "Hello world");
    assert!(
        second.last().unwrap().ends_with("and then?"),
        "incoming message carries and then?: {:?}",
        second.last()
    );

    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(loaded.messages.len(), 2, "the responder never writes");
    h.teardown().await;
}

#[tokio::test]
async fn compaction_keeps_the_cap_with_a_covering_summary() {
    let h = Harness::new().await;
    let server = support::mock_openai::start().await;
    let exporter = MemoryExporter::default();
    let tracer = Tracer::with_exporter(exporter.clone(), true, None);
    let compactor = h.compactor(&server.base_url).with_tracer(tracer.clone());
    let key = h.default_key();
    let store = h.store();
    for i in 0..105 {
        store
            .append_delivered(&key, &format!("human {i}"), &format!("ai {i}"))
            .await
            .unwrap();
    }

    let attempt = tracer.begin_attempt(&AttemptStart {
        agent_id: &h.agent,
        session_id: tessera::envelope::DEFAULT_SESSION_ID,
        interface_id: &h.interface,
        outlet_service: "sse",
        agent_name: Some("Atlas"),
        generation_id: "msg-cap",
        prompt: "one more",
        ambient: None,
        system_message: None,
        attachments: None,
        model: "mock/compact",
        routing: None,
        inference: Some(json!(["mock/compact"])),
        attempt: 1,
        parent: None,
    });
    let parent = attempt
        .span_context()
        .expect("an attempt carries its span context");
    let envelope = h.envelope("msg-cap", "one more", "mock/compact");
    let body = CallbackBody::delivered(&envelope, "one more reply".into(), Map::new());
    let outcome = compactor
        .compact_settled(&envelope, &body, Some(&parent))
        .await
        .expect("compaction runs");
    assert_eq!(
        outcome,
        Compacted::Compacted {
            kept: COMPACTION_RETAIN_MESSAGES as u64
        }
    );

    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(
        loaded.summary, "the folded story so far: bridges, then more bridges",
        "the fresh summary covers the dropped prefix"
    );
    assert_eq!(loaded.messages.len(), COMPACTION_RETAIN_MESSAGES);
    assert_eq!(
        loaded.messages[0].text, "human 30",
        "only the read prefix drops"
    );
    assert_eq!(
        loaded.messages[COMPACTION_RETAIN_MESSAGES - 1].text,
        "ai 104"
    );

    let bodies = server.recorded.bodies().await;
    assert_eq!(bodies.len(), 1);
    let user_content = &bodies[0]["messages"][1]["content"];
    let raw = match user_content {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Array(parts) => parts[0]["text"].as_str().unwrap().to_owned(),
        other => panic!("unexpected content shape: {other}"),
    };
    let user: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(user["exchanges"].as_array().unwrap().len(), 210);
    assert_eq!(
        user["outcome"],
        json!({"outcome": "delivered", "replyText": "one more reply"})
    );

    attempt.settle(delivered("one more reply"));
    tracer.flush();
    let roots = exporter.roots("tessera.generation");
    assert_eq!(roots.len(), 1);
    let spans = exporter.roots(tessera::observability::COMPACTION_SPAN_NAME);
    assert_eq!(spans.len(), 1, "one compaction span per write");
    assert_eq!(
        spans[0].span_context.trace_id(),
        roots[0].span_context.trace_id(),
        "the compaction span rides the attempt trace"
    );
    assert_eq!(
        spans[0].parent_span_id,
        roots[0].span_context.span_id(),
        "the compaction span parents onto the attempt root"
    );
    assert_eq!(trace_meta(&spans[0], "outcome"), json!("compacted"));
    h.teardown().await;
}

#[tokio::test]
async fn under_cap_stores_skip_without_an_inference() {
    let h = Harness::new().await;
    let server = support::mock_openai::start().await;
    let compactor = h.compactor(&server.base_url);
    let key = h.default_key();
    let store = h.store();
    store.append_delivered(&key, "hi", "hello").await.unwrap();

    let envelope = h.envelope("msg-small", "again", "mock/compact");
    let body = CallbackBody::delivered(&envelope, "again reply".into(), Map::new());
    assert_eq!(
        compactor
            .compact_settled(&envelope, &body, None)
            .await
            .unwrap(),
        Compacted::Skipped
    );
    assert!(
        server.recorded.bodies().await.is_empty(),
        "no inference under the cap"
    );
    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(loaded.summary, "");
    assert_eq!(loaded.messages.len(), 2);
    h.teardown().await;
}

#[tokio::test]
async fn malformed_compaction_output_leaves_the_store_untouched() {
    let h = Harness::new().await;
    let server = support::mock_openai::start().await;
    let compactor = h.compactor(&server.base_url);
    let key = h.default_key();
    let store = h.store();
    for i in 0..105 {
        store
            .append_delivered(&key, &format!("human {i}"), &format!("ai {i}"))
            .await
            .unwrap();
    }

    let envelope = h.envelope("msg-bad", "one more", "mock/compact-malformed");
    let body = CallbackBody::delivered(&envelope, "one more reply".into(), Map::new());
    assert_eq!(
        compactor
            .compact_settled(&envelope, &body, None)
            .await
            .unwrap(),
        Compacted::Skipped,
        "a malformed semantic output is never retried"
    );
    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(loaded.summary, "");
    assert_eq!(loaded.messages.len(), 210, "nothing trimmed on a skip");
    h.teardown().await;
}

#[tokio::test]
async fn compact_rewrite_drops_only_the_read_prefix() {
    let h = Harness::new().await;
    let key = h.default_key();
    let store = h.store();
    store.append_delivered(&key, "h0", "a0").await.unwrap();
    store.append_delivered(&key, "h1", "a1").await.unwrap();
    let snapshot = store.load(&key).await.unwrap().context;
    assert_eq!(snapshot.messages.len(), 4);
    assert!(snapshot.revision > 0);

    store.append_delivered(&key, "h2", "a2").await.unwrap();

    let kept = store
        .compact_rewrite(&key, 2, "folded h0/a0", snapshot.revision)
        .await
        .unwrap();
    assert_eq!(kept, CompactRewriteOutcome::Rewritten(4));
    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(loaded.summary, "folded h0/a0");
    assert_eq!(loaded.revision, snapshot.revision + 1);
    assert_eq!(
        loaded
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        vec!["h1", "a1", "h2", "a2"],
        "the fresh tail survives the rewrite"
    );
    assert_eq!(loaded.messages.len(), 4);

    let stale = store
        .compact_rewrite(&key, 2, "stale fold", snapshot.revision)
        .await
        .unwrap();
    assert_eq!(stale, CompactRewriteOutcome::StaleRevision);
    let after_stale = store.load(&key).await.unwrap().context;
    assert_eq!(after_stale.summary, "folded h0/a0");
    assert_eq!(after_stale.messages.len(), 4);
    h.teardown().await;
}

#[tokio::test]
async fn compact_rewrite_on_a_missing_key_skips() {
    let h = Harness::new().await;
    let key = h.default_key();
    let store = h.store();
    assert_eq!(
        store
            .compact_rewrite(&key, 60, "nothing to fold", 0)
            .await
            .unwrap(),
        CompactRewriteOutcome::Missing,
        "an expired key between load and rewrite is a skip, not an error"
    );
    h.teardown().await;
}

fn delivered(text: &str) -> AttemptSettlement {
    AttemptSettlement {
        outcome: SettledOutcome::Delivered {
            reply_text: text.into(),
        },
        prompt: None,
        identity: None,
        persona: None,
        tools_guide: None,
        dynamic: None,
        bounds: None,
        legs: vec![],
    }
}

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

fn trace_meta(span: &SpanData, key: &str) -> serde_json::Value {
    let name = format!("langfuse.observation.metadata.{key}");
    let found =
        trace_attr(span, &name).unwrap_or_else(|| panic!("observation metadata {key} is present"));
    let Attr::String(encoded) = found else {
        panic!("observation metadata {key} rides JSON-encoded");
    };
    serde_json::from_str(encoded.as_str()).unwrap()
}
