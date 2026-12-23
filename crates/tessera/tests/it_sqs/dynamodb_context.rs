//! The context store against real DynamoDB: round-trips, failed/stale
//! outcomes leaving the store untouched, idle-TTL refresh and read-path expiry,
//! and store-UNAVAILABLE versus store-empty.
//! `cargo test --features it-sqs` (needs TEST_DYNAMODB_ENDPOINT_URL or TEST_SQS_ENDPOINT_URL).

use crate::it_support;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_config::BehaviorVersion;
use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::config::{Credentials, Region, retry::RetryConfig, timeout::TimeoutConfig};
use aws_sdk_dynamodb::types::AttributeValue;
use it_support::run_suffix;
use tessera::context::{
    AgentContext, CompactRewriteOutcome, ContextError, ContextStore, append_settled_pair,
    ensure_context_table,
};
use tessera::envelope::{Envelope, validate_envelope};
use tessera::keys::Keys;
use tessera::outlet::CallbackBody;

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

    fn store(&self, idle_ttl_seconds: u64) -> ContextStore {
        ContextStore::dynamodb(
            self.ddb.clone(),
            &self.table,
            self.keys.clone(),
            idle_ttl_seconds,
        )
    }

    async fn get_meta(&self) -> Option<std::collections::HashMap<String, AttributeValue>> {
        self.ddb
            .get_item()
            .table_name(&self.table)
            .key("pk", AttributeValue::S(self.key()))
            .key("sk", AttributeValue::S("META".into()))
            .consistent_read(true)
            .send()
            .await
            .unwrap()
            .item
    }

    fn key(&self) -> String {
        self.keys
            .context(&self.agent, tessera::envelope::DEFAULT_SESSION_ID)
    }

    fn default_key(&self) -> tessera::context::ContextKey {
        tessera::context::ContextKey::new(&self.agent, tessera::envelope::DEFAULT_SESSION_ID)
    }

    async fn teardown(self) {
        // Shared table stays live for sibling tests; items are isolated by unique prefix.
    }

    fn envelope_with_session(
        &self,
        generation_id: &str,
        text: &str,
        session_id: Option<&str>,
    ) -> Envelope {
        let mut wire = serde_json::json!({
            "v": 1,
            "agentId": self.agent,
            "interfaceId": self.interface,
            "prompt": text,
            "generationId": generation_id,
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-18T10:00:00.000Z"
        });
        if let Some(session_id) = session_id {
            wire["sessionId"] = serde_json::json!(session_id);
        }
        validate_envelope(&wire, &it_support::inference().default_route)
            .expect("the fixture is valid")
    }

    fn envelope(&self, generation_id: &str, text: &str) -> Envelope {
        self.envelope_with_session(generation_id, text, None)
    }
}

#[tokio::test]
async fn delivered_pairs_are_readable_on_the_next_push() {
    let h = Harness::new().await;
    let store = h.store(60);
    let key = h.default_key();
    assert_eq!(
        store.load(&key).await.unwrap().context,
        AgentContext::empty()
    );
    let envelope = h.envelope("msg-1", "hello there");
    let body = CallbackBody::delivered(&envelope, "hi back".into(), Default::default());
    assert_eq!(
        append_settled_pair(&store, &key, &envelope, &body)
            .await
            .unwrap(),
        Some(2)
    );

    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(loaded.summary, "");
    assert_eq!(loaded.messages.len(), 2);
    assert_eq!(loaded.messages[0].text, "hello there");
    assert_eq!(loaded.messages[1].text, "hi back");

    let second = h.envelope("msg-2", "and then?");
    let second_body = CallbackBody::delivered(&second, "and then this".into(), Default::default());
    assert_eq!(
        append_settled_pair(&store, &key, &second, &second_body)
            .await
            .unwrap(),
        Some(4)
    );
    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(loaded.messages.len(), 4);
    assert_eq!(loaded.messages[2].text, "and then?");
    assert_eq!(loaded.messages[3].text, "and then this");
    h.teardown().await;
}

#[tokio::test]
async fn contexts_are_scoped_by_agent_and_session() {
    let h = Harness::new().await;
    let store = h.store(60);
    let default_key = h.default_key();
    let second_key = tessera::context::ContextKey::new(&h.agent, "sess-2");

    let default_env = h.envelope_with_session("msg-1", "default hi", None);
    assert_eq!(
        default_env.session_id(),
        tessera::envelope::DEFAULT_SESSION_ID
    );
    let default_body =
        CallbackBody::delivered(&default_env, "default reply".into(), Default::default());
    append_settled_pair(&store, &default_key, &default_env, &default_body)
        .await
        .unwrap();

    let second_env = h.envelope_with_session("msg-2", "session-2 hi", Some("sess-2"));
    assert_eq!(second_env.session_id(), "sess-2");
    let second_body =
        CallbackBody::delivered(&second_env, "session-2 reply".into(), Default::default());
    append_settled_pair(&store, &second_key, &second_env, &second_body)
        .await
        .unwrap();

    let default_loaded = store.load(&default_key).await.unwrap().context;
    assert_eq!(
        default_loaded
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        vec!["default hi", "default reply"]
    );
    let second_loaded = store.load(&second_key).await.unwrap().context;
    assert_eq!(
        second_loaded
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        vec!["session-2 hi", "session-2 reply"]
    );
    assert_eq!(
        store
            .load(&tessera::context::ContextKey::new(&h.agent, "sess-3"))
            .await
            .unwrap()
            .context,
        AgentContext::empty()
    );
    assert_eq!(
        store
            .load(&tessera::context::ContextKey::new(
                "another-agent",
                tessera::envelope::DEFAULT_SESSION_ID
            ))
            .await
            .unwrap()
            .context,
        AgentContext::empty()
    );
    h.teardown().await;
}

#[tokio::test]
async fn failed_stale_and_capped_attempts_leave_the_store_untouched() {
    let h = Harness::new().await;
    let store = h.store(60);
    let key = h.default_key();
    let envelope = h.envelope("msg-1", "doomed hi");
    for error in [
        "stale-envelope-dropped",
        "delivery-cap-exceeded",
        "deterministic boom",
    ] {
        let body = CallbackBody::failed(&envelope, error);
        assert_eq!(
            append_settled_pair(&store, &key, &envelope, &body)
                .await
                .unwrap(),
            None
        );
    }
    assert_eq!(
        store.load(&key).await.unwrap().context,
        AgentContext::empty()
    );
    assert!(h.get_meta().await.is_none());
    h.teardown().await;
}

async fn sleep_until_epoch_secs(target_secs: u64) {
    let target = UNIX_EPOCH + Duration::from_secs(target_secs) + Duration::from_millis(150);
    if let Ok(wait) = target.duration_since(SystemTime::now()) {
        tokio::time::sleep(wait).await;
    }
}

#[tokio::test]
async fn appends_refresh_the_idle_ttl_and_idle_keys_expire() {
    let h = Harness::new().await;
    let store = h.store(3);
    let key = h.default_key();
    let envelope = h.envelope("msg-1", "short-lived hi");
    let body = CallbackBody::delivered(&envelope, "short-lived reply".into(), Default::default());
    append_settled_pair(&store, &key, &envelope, &body)
        .await
        .unwrap();
    let meta1 = h.get_meta().await.expect("meta exists");
    let exp1 = meta1["expires_at"].as_n().unwrap().parse::<u64>().unwrap();

    // Refresh before the 3s TTL elapses; wait past Turn 1's initial expiry and ensure live turns stay.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let env2 = h.envelope("msg-2", "refreshed hi");
    let body2 = CallbackBody::delivered(&env2, "refreshed reply".into(), Default::default());
    append_settled_pair(&store, &key, &env2, &body2)
        .await
        .unwrap();
    let meta2 = h.get_meta().await.expect("meta exists");
    let exp2 = meta2["expires_at"].as_n().unwrap().parse::<u64>().unwrap();
    assert!(exp2 > exp1, "idle ttl refreshes: {exp1} -> {exp2}");

    sleep_until_epoch_secs(exp1).await;
    let still_live = store.load(&key).await.unwrap().context;
    assert_eq!(still_live.messages.len(), 4);

    sleep_until_epoch_secs(exp2).await;
    assert_eq!(
        store.load(&key).await.unwrap().context,
        AgentContext::empty()
    );
    h.teardown().await;
}

#[tokio::test]
async fn appends_preserve_a_compaction_written_summary() {
    let h = Harness::new().await;
    let store = h.store(60);
    let key = h.default_key();
    store
        .append_delivered(&key, "old bridge talk", "old reply")
        .await
        .unwrap();
    let snap = store.load(&key).await.unwrap().context;
    assert_eq!(
        store
            .compact_rewrite(&key, 2, "talked about bridges", snap.revision)
            .await
            .unwrap(),
        CompactRewriteOutcome::Rewritten(0)
    );

    let envelope = h.envelope("msg-9", "more bridge talk");
    let count = store
        .append_delivered(&key, envelope.prompt(), "indeed")
        .await
        .unwrap();
    assert_eq!(count, 2);
    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(loaded.summary, "talked about bridges");
    assert_eq!(loaded.messages.len(), 2);
    h.teardown().await;
}

#[tokio::test]
async fn corrupt_values_read_as_empty_and_self_heal_on_append() {
    let h = Harness::new().await;
    let store = h.store(60);
    let key = h.default_key();
    h.ddb
        .put_item()
        .table_name(&h.table)
        .item("pk", AttributeValue::S(h.key()))
        .item("sk", AttributeValue::S("META".into()))
        .item("body", AttributeValue::S("not json at all".into()))
        .send()
        .await
        .unwrap();
    assert_eq!(
        store.load(&key).await.unwrap().context,
        AgentContext::empty()
    );
    let envelope = h.envelope("msg-1", "fresh start");
    let body = CallbackBody::delivered(&envelope, "fresh reply".into(), Default::default());
    append_settled_pair(&store, &key, &envelope, &body)
        .await
        .unwrap();
    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(loaded.messages.len(), 2);
    assert_eq!(loaded.messages[0].text, "fresh start");
    h.teardown().await;
}

#[tokio::test]
async fn writes_never_trim() {
    let h = Harness::new().await;
    let store = h.store(3600);
    let key = h.default_key();
    for i in 0..105 {
        let count = store
            .append_delivered(&key, &format!("human {i}"), &format!("ai {i}"))
            .await
            .unwrap();
        assert_eq!(count, (i as u64 + 1) * 2);
    }
    let loaded = store.load(&key).await.unwrap().context;
    assert_eq!(
        loaded.messages.len(),
        210,
        "past the 200 cap, nothing trimmed"
    );
    assert_eq!(loaded.messages[0].text, "human 0");
    assert_eq!(loaded.messages[209].text, "ai 104");
    h.teardown().await;
}

#[tokio::test]
async fn a_dynamodb_failure_is_unavailable_never_a_new_conversation() {
    let sdk = aws_config::defaults(BehaviorVersion::latest())
        .endpoint_url("http://127.0.0.1:1")
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("test", "test", None, None, "unreachable"))
        .retry_config(RetryConfig::disabled())
        .timeout_config(
            TimeoutConfig::builder()
                .connect_timeout(Duration::from_millis(200))
                .operation_timeout(Duration::from_millis(400))
                .build(),
        )
        .load()
        .await;
    let client = DynamoClient::new(&sdk);
    let store = ContextStore::dynamodb(
        client,
        "unreachable-table",
        Keys::with_prefix(&format!("tessera-test-{}:", run_suffix())),
        60,
    );
    let key = tessera::context::ContextKey::new("agent-7", tessera::envelope::DEFAULT_SESSION_ID);
    let error = store.load(&key).await.expect_err("nothing listens");
    assert!(matches!(error, ContextError::Unavailable(_)));
    let error = store
        .append_delivered(&key, "hi", "hello")
        .await
        .expect_err("nothing listens");
    assert!(matches!(error, ContextError::Unavailable(_)));
}
