//! The context store against real Redis: round-trips, failed/stale outcomes
//! leaving the store untouched, idle-TTL expiry, and store-UNAVAILABLE versus
//! store-empty. `cargo test --features it-redis` (needs TEST_REDIS_URL).

#![cfg(feature = "it-redis")]

mod it_support;

use std::time::Duration;

use it_support::{redis_url, run_suffix};
use tessera::context::{AgentContext, ContextError, ContextStore, append_settled_pair};
use tessera::envelope::{Envelope, validate_envelope};
use tessera::keys::Keys;
use tessera::outlet::CallbackBody;

struct Harness {
    redis: redis::aio::ConnectionManager,
    keys: Keys,
    agent: String,
    interface: String,
}

impl Harness {
    async fn new() -> Self {
        let redis = tessera::redis_client::connect(&redis_url())
            .await
            .expect("connect to test redis");
        let keys = Keys::with_prefix(&format!("tessera-test-{}:", run_suffix()));
        let agent = format!("agent-{}", &run_suffix()[..8]);
        Self {
            redis,
            keys,
            agent,
            interface: "web".into(),
        }
    }

    fn store(&self, idle_ttl_seconds: u64) -> ContextStore {
        ContextStore::new(self.redis.clone(), self.keys.clone(), idle_ttl_seconds)
    }

    async fn get(&self, key: &str) -> Option<String> {
        redis::cmd("GET")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    async fn ttl(&self, key: &str) -> i64 {
        redis::cmd("TTL")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    async fn key(&self) -> String {
        self.keys.context(&self.agent, &self.interface)
    }

    async fn teardown(self) {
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
    }

    fn envelope(&self, message_id: &str, text: &str) -> Envelope {
        let wire = serde_json::json!({
            "v": 1,
            "agentId": self.agent,
            "interfaceId": self.interface,
            "messageText": text,
            "messageId": message_id,
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-18T10:00:00.000Z"
        });
        validate_envelope(&wire, &it_support::inference().default_route)
            .expect("the fixture is valid")
    }
}

#[tokio::test]
async fn delivered_pairs_are_readable_on_the_next_push() {
    let h = Harness::new().await;
    let store = h.store(60);
    assert_eq!(
        store.load(&h.agent, &h.interface).await.unwrap(),
        AgentContext::empty()
    );
    let envelope = h.envelope("msg-1", "hello there");
    let body = CallbackBody::delivered(&envelope, "hi back".into(), Default::default());
    assert!(append_settled_pair(&store, &envelope, &body).await.unwrap());

    let loaded = store.load(&h.agent, &h.interface).await.unwrap();
    assert_eq!(loaded.summary, "");
    assert_eq!(loaded.messages.len(), 2);
    assert_eq!(loaded.messages[0].text, "hello there");
    assert_eq!(loaded.messages[1].text, "hi back");

    let second = h.envelope("msg-2", "and then?");
    let second_body = CallbackBody::delivered(&second, "and then this".into(), Default::default());
    assert!(
        append_settled_pair(&store, &second, &second_body)
            .await
            .unwrap()
    );
    let loaded = store.load(&h.agent, &h.interface).await.unwrap();
    assert_eq!(loaded.messages.len(), 4);
    assert_eq!(loaded.messages[2].text, "and then?");
    assert_eq!(loaded.messages[3].text, "and then this");
    h.teardown().await;
}

#[tokio::test]
async fn contexts_are_scoped_by_agent_and_interface() {
    let h = Harness::new().await;
    let store = h.store(60);
    let envelope = h.envelope("msg-1", "scoped hi");
    let body = CallbackBody::delivered(&envelope, "scoped reply".into(), Default::default());
    append_settled_pair(&store, &envelope, &body).await.unwrap();

    assert_eq!(
        store.load(&h.agent, "discord").await.unwrap(),
        AgentContext::empty()
    );
    assert_eq!(
        store.load("another-agent", &h.interface).await.unwrap(),
        AgentContext::empty()
    );
    assert_eq!(
        store
            .load(&h.agent, &h.interface)
            .await
            .unwrap()
            .messages
            .len(),
        2
    );
    h.teardown().await;
}

#[tokio::test]
async fn failed_stale_and_capped_attempts_leave_the_store_untouched() {
    let h = Harness::new().await;
    let store = h.store(60);
    let envelope = h.envelope("msg-1", "doomed hi");
    for error in [
        "stale-envelope-dropped",
        "delivery-cap-exceeded",
        "deterministic boom",
    ] {
        let body = CallbackBody::failed(&envelope, error);
        assert!(!append_settled_pair(&store, &envelope, &body).await.unwrap());
    }
    assert_eq!(
        store.load(&h.agent, &h.interface).await.unwrap(),
        AgentContext::empty()
    );
    assert_eq!(h.get(&h.key().await).await, None);
    h.teardown().await;
}

#[tokio::test]
async fn appends_refresh_the_idle_ttl_and_idle_keys_expire() {
    let h = Harness::new().await;
    let store = h.store(2);
    let envelope = h.envelope("msg-1", "short-lived hi");
    let body = CallbackBody::delivered(&envelope, "short-lived reply".into(), Default::default());
    append_settled_pair(&store, &envelope, &body).await.unwrap();
    let key = h.key().await;
    let ttl = h.ttl(&key).await;
    assert!(ttl > 0 && ttl <= 2, "idle ttl refreshes to the knob: {ttl}");

    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(h.get(&key).await, None, "idle keys expire");
    assert_eq!(
        store.load(&h.agent, &h.interface).await.unwrap(),
        AgentContext::empty()
    );
    h.teardown().await;
}

#[tokio::test]
async fn appends_preserve_a_compaction_written_summary() {
    let h = Harness::new().await;
    let store = h.store(60);
    let key = h.key().await;
    let _: () = redis::cmd("SET")
        .arg(&key)
        .arg(r#"{"summary":"talked about bridges","messages":[]}"#)
        .query_async(&mut h.redis.clone())
        .await
        .unwrap();
    let envelope = h.envelope("msg-9", "more bridge talk");
    let count = store
        .append_delivered(&h.agent, &h.interface, envelope.message_text(), "indeed")
        .await
        .unwrap();
    assert_eq!(count, 2);
    let loaded = store.load(&h.agent, &h.interface).await.unwrap();
    assert_eq!(loaded.summary, "talked about bridges");
    assert_eq!(loaded.messages.len(), 2);
    h.teardown().await;
}

#[tokio::test]
async fn corrupt_values_read_as_empty_and_self_heal_on_append() {
    let h = Harness::new().await;
    let store = h.store(60);
    let key = h.key().await;
    let _: () = redis::cmd("SET")
        .arg(&key)
        .arg("not json at all")
        .query_async(&mut h.redis.clone())
        .await
        .unwrap();
    assert_eq!(
        store.load(&h.agent, &h.interface).await.unwrap(),
        AgentContext::empty()
    );
    let envelope = h.envelope("msg-1", "fresh start");
    let body = CallbackBody::delivered(&envelope, "fresh reply".into(), Default::default());
    append_settled_pair(&store, &envelope, &body).await.unwrap();
    let loaded = store.load(&h.agent, &h.interface).await.unwrap();
    assert_eq!(loaded.messages.len(), 2);
    assert_eq!(loaded.messages[0].text, "fresh start");
    h.teardown().await;
}

#[tokio::test]
async fn writes_never_trim() {
    let h = Harness::new().await;
    let store = h.store(3600);
    for i in 0..105 {
        let count = store
            .append_delivered(
                &h.agent,
                &h.interface,
                &format!("human {i}"),
                &format!("ai {i}"),
            )
            .await
            .unwrap();
        assert_eq!(count, (i as u64 + 1) * 2);
    }
    let loaded = store.load(&h.agent, &h.interface).await.unwrap();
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
async fn a_redis_failure_is_unavailable_never_a_new_conversation() {
    let client = redis::Client::open("redis://127.0.0.1:1/").expect("a client builds");
    let manager = client
        .get_connection_manager_lazy(
            redis::aio::ConnectionManagerConfig::new()
                .set_number_of_retries(0)
                .set_connection_timeout(Some(Duration::from_millis(200))),
        )
        .expect("lazy builds without connecting");
    let store = ContextStore::new(
        manager,
        Keys::with_prefix(&format!("tessera-test-{}:", run_suffix())),
        60,
    );
    let error = store
        .load("agent-7", "web")
        .await
        .expect_err("nothing listens");
    assert!(matches!(error, ContextError::Unavailable(_)));
    let error = store
        .append_delivered("agent-7", "web", "hi", "hello")
        .await
        .expect_err("nothing listens");
    assert!(matches!(error, ContextError::Unavailable(_)));
}
