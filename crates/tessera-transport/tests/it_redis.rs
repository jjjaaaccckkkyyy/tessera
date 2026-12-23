//! Real scoped Redis tests for `tessera_transport::Streams::redis`.
//!
//! Run with: `cargo test -p tessera-transport --features it-redis`
//! Requires `TEST_REDIS_URL` pointing to Redis >= 7.0 on db `25..=31`.

#![cfg(feature = "it-redis")]

use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use redis::aio::ConnectionManager;
use serde_json::json;
use tessera_transport::{
    DEFAULT_EVENT_RETENTION_SECONDS, DEFAULT_READ_LIMIT, DEFAULT_REGISTRATION_TTL_SECONDS, Event,
    LiveSignal, Streams, TransportError,
};

const TESSERA_DBS: std::ops::RangeInclusive<i64> = 25..=31;

static PUBSUB_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn redis_url() -> String {
    let url = std::env::var("TEST_REDIS_URL")
        .unwrap_or_else(|_| panic!("TEST_REDIS_URL is required for --features it-redis"));
    let db = url
        .rsplit_once('/')
        .and_then(|(_, db)| db.parse::<i64>().ok())
        .unwrap_or_else(|| panic!("TEST_REDIS_URL must name a db in 25..=31: {url}"));
    assert!(
        TESSERA_DBS.contains(&db),
        "TEST_REDIS_URL db {db} is outside Tessera's 25..=31 band; dbs 0..=24 belong to other projects"
    );
    url
}

fn run_prefix() -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let rand = uuid::Uuid::new_v4().simple().to_string();
    format!("tessera-test-{ms}-{}-{}:", std::process::id(), &rand[..8])
}

struct Harness {
    client: redis::Client,
    redis: ConnectionManager,
    prefix: String,
}

impl Harness {
    async fn new() -> Self {
        let client = redis::Client::open(redis_url()).expect("open test redis");
        let redis = client
            .get_connection_manager()
            .await
            .expect("connect to test redis");
        Self {
            client,
            redis,
            prefix: run_prefix(),
        }
    }

    fn streams(&self) -> Streams {
        Streams::redis(self.redis.clone(), &self.prefix)
    }

    fn streams_with_pubsub(&self) -> Streams {
        Streams::redis_with_pubsub(self.redis.clone(), self.client.clone(), &self.prefix)
    }

    async fn commandstat_calls(&self, cmd: &str) -> u64 {
        let info: String = redis::cmd("INFO")
            .arg("commandstats")
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        let prefix = format!("cmdstat_{cmd}:calls=");
        info.lines()
            .find_map(|line| {
                line.strip_prefix(&prefix)
                    .and_then(|rest| rest.split(',').next())
                    .and_then(|n| n.parse::<u64>().ok())
            })
            .unwrap_or(0)
    }

    fn live_channel(&self, id: &str) -> String {
        format!("{}outlet:live:{id}", self.prefix)
    }

    async fn pubsub_numsub(&self, channel: &str) -> i64 {
        let mut reply: Vec<redis::Value> = redis::cmd("PUBSUB")
            .arg("NUMSUB")
            .arg(channel)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        assert_eq!(reply.len(), 2, "unexpected PUBSUB NUMSUB reply: {reply:?}");
        redis::from_redis_value(reply.swap_remove(1)).unwrap()
    }

    async fn pubsub_client_ids(&self) -> HashSet<String> {
        let raw: String = redis::cmd("CLIENT")
            .arg("LIST")
            .arg("TYPE")
            .arg("pubsub")
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        raw.lines()
            .filter_map(|line| {
                line.split_whitespace()
                    .find_map(|field| field.strip_prefix("id=").map(str::to_owned))
            })
            .collect()
    }

    async fn kill_client(&self, id: &str) {
        let killed: i64 = redis::cmd("CLIENT")
            .arg("KILL")
            .arg("ID")
            .arg(id)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        assert_eq!(killed, 1, "expected CLIENT KILL ID {id} to kill 1 client");
    }

    async fn pubsub_client_count(&self) -> usize {
        self.pubsub_client_ids().await.len()
    }

    async fn wait_until<T: PartialEq, F, Fut>(expected: T, timeout: Duration, mut poll: F) -> T
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let value = poll().await;
            if value == expected || tokio::time::Instant::now() >= deadline {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_for_numsub(&self, channel: &str, expected: i64, timeout: Duration) -> i64 {
        Self::wait_until(expected, timeout, || self.pubsub_numsub(channel)).await
    }

    async fn wait_for_pubsub_clients(&self, expected: usize, timeout: Duration) -> usize {
        Self::wait_until(expected, timeout, || self.pubsub_client_count()).await
    }

    fn reg_key(&self, id: &str) -> String {
        format!("{}outlet:reg:{id}", self.prefix)
    }

    fn stream_key(&self, id: &str) -> String {
        format!("{}outlet:stream:{id}", self.prefix)
    }

    async fn ttl(&self, key: &str) -> i64 {
        redis::cmd("TTL")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    async fn xlen(&self, key: &str) -> u64 {
        redis::cmd("XLEN")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    async fn server_now_ms(&self) -> u64 {
        let (secs, usecs): (u64, u64) = redis::cmd("TIME")
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        secs * 1000 + usecs / 1000
    }

    async fn teardown(self) {
        let mut con = self.redis.clone();
        let pattern = format!("{}*", self.prefix);
        let mut cursor: u64 = 0;
        loop {
            let (next, found): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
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
}

#[tokio::test]
async fn redis_registration_authorization_and_cross_agent_isolation() {
    let h = Harness::new().await;
    let streams = h.streams();

    let id = streams
        .register("agent-a", "sub-alice", "client-web")
        .await
        .unwrap();
    assert!(!id.is_empty());
    assert!(!id.contains("agent-a"));

    let reg_ttl = h.ttl(&h.reg_key(&id)).await;
    assert!(
        reg_ttl > (DEFAULT_REGISTRATION_TTL_SECONDS as i64) - 30
            && reg_ttl <= DEFAULT_REGISTRATION_TTL_SECONDS as i64,
        "unexpected initial reg ttl: {reg_ttl}"
    );

    assert!(
        streams
            .authorized(&id, "agent-a", "sub-alice", "client-web")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&id, "agent-b", "sub-alice", "client-web")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&id, "agent-a", "sub-mallory", "client-web")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&id, "agent-a", "sub-alice", "client-other")
            .await
            .unwrap()
    );
    assert_eq!(
        streams.agent(&id, "sub-alice", "client-web").await.unwrap(),
        Some("agent-a".to_owned())
    );
    assert_eq!(
        streams
            .agent(&id, "sub-mallory", "client-web")
            .await
            .unwrap(),
        None
    );

    // Cross-agent publish fails without writing to the stream.
    let err = streams
        .publish(&id, "agent-b", "msg-1", "reply", &json!({"evil": 1}))
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::AgentMismatch)
    );
    assert_eq!(h.xlen(&h.stream_key(&id)).await, 0);

    h.teardown().await;
}

#[tokio::test]
async fn redis_atomic_idempotent_reply_and_transient_plan_and_paging() {
    let h = Harness::new().await;
    let streams = h.streams();
    let id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();

    // Multiple plan events for msg-1.
    let p1 = streams
        .publish(&id, "agent-1", "msg-1", "plan", &json!({"step": 1}))
        .await
        .unwrap();
    let p2 = streams
        .publish(&id, "agent-1", "msg-1", "plan", &json!({"step": 2}))
        .await
        .unwrap();
    assert_ne!(p1, p2);

    // Concurrent reply publications must produce exactly one Redis event.
    let mut joins = Vec::new();
    for i in 0..16 {
        let s = streams.clone();
        let oid = id.clone();
        joins.push(tokio::spawn(async move {
            s.publish(
                &oid,
                "agent-1",
                "msg-1",
                "reply",
                &json!({"answer": "final", "worker": i}),
            )
            .await
            .unwrap()
        }));
    }
    let mut ids = HashSet::new();
    for j in joins {
        ids.insert(j.await.unwrap());
    }
    assert_eq!(ids.len(), 1);
    let reply_id = ids.into_iter().next().unwrap();
    assert_eq!(h.xlen(&h.stream_key(&id)).await, 3);

    // Sequential retry returns the same event ID.
    let retry_id = streams
        .publish(&id, "agent-1", "msg-1", "reply", &json!({"answer": "dup"}))
        .await
        .unwrap();
    assert_eq!(retry_id, reply_id);
    assert_eq!(h.xlen(&h.stream_key(&id)).await, 3);

    // Late plan after terminal reply is rejected.
    let err = streams
        .publish(&id, "agent-1", "msg-1", "plan", &json!({"late": true}))
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::ReplyAlreadyPublished)
    );

    // Publish enough additional events on msg-2.. to test bounded paging across > DEFAULT_READ_LIMIT.
    let extra = DEFAULT_READ_LIMIT + 15;
    for i in 0..extra {
        streams
            .publish(
                &id,
                "agent-1",
                &format!("msg-extra-{i}"),
                "plan",
                &json!({"idx": i}),
            )
            .await
            .unwrap();
    }

    let page1 = streams.read(&id, "0-0").await.unwrap();
    assert_eq!(page1.len(), DEFAULT_READ_LIMIT);
    assert_eq!(
        page1[0],
        Event {
            id: p1.clone(),
            kind: "plan".into(),
            payload: json!({"step": 1}),
        }
    );
    assert_eq!(page1[2].id, reply_id);
    assert_eq!(page1[2].kind, "reply");

    // Exclusive read after last ID of page1 returns the remaining 18 events.
    let page2 = streams.read(&id, &page1.last().unwrap().id).await.unwrap();
    assert_eq!(page2.len(), 18);
    assert_ne!(page2[0].id, page1.last().unwrap().id);

    let page3 = streams.read(&id, &page2.last().unwrap().id).await.unwrap();
    assert!(page3.is_empty());

    // u64::MAX cursor must not error on Redis XRANGE.
    assert!(
        streams
            .read(&id, "18446744073709551615-18446744073709551615")
            .await
            .unwrap()
            .is_empty()
    );

    h.teardown().await;
}

#[tokio::test]
async fn redis_enforces_exact_rolling_24h_retention_even_on_active_streams() {
    let h = Harness::new().await;
    let streams = h.streams();
    let id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();

    // Seed two backdated entries into the Redis stream directly:
    // one 24h + 5s old (expired) and one 23h 59m old (still within 24h).
    let now_ms = h.server_now_ms().await;
    let retention_ms = DEFAULT_EVENT_RETENTION_SECONDS * 1000;
    let expired_id = format!("{}-0", now_ms - retention_ms - 5_000);
    let retained_id = format!("{}-0", now_ms - retention_ms + 60_000);
    let stream_key = h.stream_key(&id);

    let mut con = h.redis.clone();
    let _: String = redis::cmd("XADD")
        .arg(&stream_key)
        .arg(&expired_id)
        .arg("kind")
        .arg("plan")
        .arg("generationId")
        .arg("m-old")
        .arg("payload")
        .arg(r#"{"age":"expired"}"#)
        .query_async(&mut con)
        .await
        .unwrap();
    let _: String = redis::cmd("XADD")
        .arg(&stream_key)
        .arg(&retained_id)
        .arg("kind")
        .arg("plan")
        .arg("generationId")
        .arg("m-recent")
        .arg("payload")
        .arg(r#"{"age":"within-24h"}"#)
        .query_async(&mut con)
        .await
        .unwrap();
    let _: i64 = redis::cmd("EXPIRE")
        .arg(&stream_key)
        .arg(DEFAULT_EVENT_RETENTION_SECONDS)
        .query_async(&mut con)
        .await
        .unwrap();

    // Even before any new publish, `read` enforces the 24h cutoff.
    let before_publish = streams.read(&id, "0-0").await.unwrap();
    assert_eq!(
        before_publish
            .iter()
            .map(|e| e.id.as_str())
            .collect::<Vec<_>>(),
        vec![retained_id.as_str()]
    );

    // An active publish physically trims the >24h entry via `XADD ... MINID =`
    // while keeping the 23h59m entry and the fresh entry.
    let fresh_id = streams
        .publish(&id, "agent-1", "m-fresh", "reply", &json!({"age": "fresh"}))
        .await
        .unwrap();
    assert_eq!(h.xlen(&stream_key).await, 2);

    let after_publish = streams.read(&id, "0-0").await.unwrap();
    assert_eq!(
        after_publish
            .iter()
            .map(|e| e.id.as_str())
            .collect::<Vec<_>>(),
        vec![retained_id.as_str(), fresh_id.as_str()]
    );

    // Also prove active-stream rolling eviction over real wall-clock time
    // with a short retention window while the stream TTL stays refreshed.
    let short = h
        .streams()
        .with_ttls(Duration::from_secs(10), Duration::from_secs(2))
        .unwrap();
    let sid = short
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let s1 = short
        .publish(&sid, "agent-1", "m1", "plan", &json!({"n": 1}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_150)).await;
    let s2 = short
        .publish(&sid, "agent-1", "m2", "plan", &json!({"n": 2}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_150)).await;
    // s1 is now ~2.3s old (> 2s), s2 is ~1.15s old (< 2s). Stream stayed active.
    let s3 = short
        .publish(&sid, "agent-1", "m2", "reply", &json!({"n": 3}))
        .await
        .unwrap();
    assert_eq!(h.xlen(&h.stream_key(&sid)).await, 2);
    let active_events = short.read(&sid, "0-0").await.unwrap();
    let active_ids: Vec<&str> = active_events.iter().map(|e| e.id.as_str()).collect();
    assert!(!active_ids.contains(&s1.as_str()));
    assert_eq!(active_ids, vec![s2.as_str(), s3.as_str()]);

    h.teardown().await;
}

#[tokio::test]
async fn redis_refreshes_registration_ttl_on_authorized_and_publish_and_expires_when_idle() {
    let h = Harness::new().await;
    let streams = h
        .streams()
        .with_ttls(Duration::from_secs(2), Duration::from_secs(60))
        .unwrap();

    let id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();

    // Sleep 1.2s, probe unauthorized (must NOT refresh), then authorized (MUST refresh).
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert!(
        !streams
            .authorized(&id, "agent-1", "wrong-sub", "client-1")
            .await
            .unwrap()
    );
    assert!(
        streams
            .authorized(&id, "agent-1", "sub-1", "client-1")
            .await
            .unwrap()
    );

    // At 2.4s (past initial 2s TTL), registration survived due to `authorized` refresh.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        streams
            .agent(&id, "sub-1", "client-1")
            .await
            .unwrap()
            .as_deref(),
        Some("agent-1")
    );

    // Publish refreshes registration TTL again past another 1.2s.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    streams
        .publish(&id, "agent-1", "m1", "reply", &json!({"ok": true}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert!(
        streams
            .authorized(&id, "agent-1", "sub-1", "client-1")
            .await
            .unwrap()
    );

    // Idle past the 2s registration TTL -> expires cleanly.
    tokio::time::sleep(Duration::from_millis(2_300)).await;
    assert!(
        !streams
            .authorized(&id, "agent-1", "sub-1", "client-1")
            .await
            .unwrap()
    );
    assert!(
        streams
            .agent(&id, "sub-1", "client-1")
            .await
            .unwrap()
            .is_none()
    );
    let err = streams
        .publish(&id, "agent-1", "m2", "plan", &json!({}))
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::StreamNotFound)
    );

    h.teardown().await;
}

#[tokio::test]
async fn redis_ensure_for_agent_is_idempotent_refreshes_ttl_expires_and_isolates() {
    let h = Harness::new().await;
    let streams = h
        .streams()
        .with_ttls(Duration::from_secs(2), Duration::from_secs(60))
        .unwrap();

    // Concurrent calls for the same (agent_id, sub, client_id) converge on one outletId.
    let mut joins = Vec::new();
    for _ in 0..16 {
        let s = streams.clone();
        joins.push(tokio::spawn(async move {
            s.ensure_for_agent("agent-1", "sub-1", "client-a")
                .await
                .unwrap()
        }));
    }
    let mut ids = HashSet::new();
    for j in joins {
        ids.insert(j.await.unwrap());
    }
    assert_eq!(ids.len(), 1);
    let primary = ids.into_iter().next().unwrap();

    let reg_ttl = h.ttl(&h.reg_key(&primary)).await;
    assert!(
        reg_ttl > 0 && reg_ttl <= 2,
        "unexpected initial reg ttl: {reg_ttl}"
    );

    // Cross-agent, cross-owner, and cross-client tuples never collide.
    let other_agent = streams
        .ensure_for_agent("agent-2", "sub-1", "client-a")
        .await
        .unwrap();
    let other_sub = streams
        .ensure_for_agent("agent-1", "sub-2", "client-a")
        .await
        .unwrap();
    let other_client = streams
        .ensure_for_agent("agent-1", "sub-1", "client-b")
        .await
        .unwrap();
    let distinct: HashSet<_> = [&primary, &other_agent, &other_sub, &other_client]
        .into_iter()
        .collect();
    assert_eq!(distinct.len(), 4);
    assert!(
        !streams
            .authorized(&primary, "agent-1", "sub-2", "client-a")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&primary, "agent-1", "sub-1", "client-b")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&primary, "agent-2", "sub-1", "client-a")
            .await
            .unwrap()
    );

    // Calling again at 1.2s refreshes both binding and registration TTL.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        streams
            .ensure_for_agent("agent-1", "sub-1", "client-a")
            .await
            .unwrap(),
        primary
    );

    // At 2.4s (past original 2s TTL), registration is still live and returns same id.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        streams
            .ensure_for_agent("agent-1", "sub-1", "client-a")
            .await
            .unwrap(),
        primary
    );
    assert!(
        streams
            .authorized(&primary, "agent-1", "sub-1", "client-a")
            .await
            .unwrap()
    );

    // Idle past the 2s TTL -> old registration expires and next call provisions a fresh id.
    tokio::time::sleep(Duration::from_millis(2_300)).await;
    assert!(
        !streams
            .authorized(&primary, "agent-1", "sub-1", "client-a")
            .await
            .unwrap()
    );
    let refreshed = streams
        .ensure_for_agent("agent-1", "sub-1", "client-a")
        .await
        .unwrap();
    assert_ne!(primary, refreshed);
    assert!(
        streams
            .authorized(&refreshed, "agent-1", "sub-1", "client-a")
            .await
            .unwrap()
    );

    // Input validation.
    assert!(
        streams
            .ensure_for_agent("", "sub-1", "client-a")
            .await
            .is_err()
    );
    assert!(streams.ensure_for_agent("agent-1", "", "").await.is_err());

    h.teardown().await;
}

#[tokio::test]
async fn redis_open_delta_publisher_uses_plain_publish_and_preserves_direct_and_durable_apis() {
    use tessera_transport::LiveSignal;

    let _pubsub_guard = PUBSUB_TEST_LOCK.lock().await;
    let h = Harness::new().await;
    let streams = h
        .streams_with_pubsub()
        .with_ttls(Duration::from_secs(2), Duration::from_secs(60))
        .unwrap();

    let id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();

    // Missing and cross-agent outlets fail closed at open time.
    let err = streams
        .open_delta_publisher("missing-outlet", "agent-1")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::StreamNotFound)
    );
    let err = streams
        .open_delta_publisher(&id, "agent-other")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::AgentMismatch)
    );
    let err = streams.open_delta_publisher(&id, "").await.unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    let publisher = streams.open_delta_publisher(&id, "agent-1").await.unwrap();
    let mut sub = streams.subscribe(&id).await.unwrap();
    assert!(sub.is_live());

    // Invalid delta arguments fail without publishing.
    assert!(matches!(
        publisher
            .publish_delta("", "delta", "x")
            .await
            .unwrap_err()
            .downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));
    assert!(matches!(
        publisher
            .publish_delta("gen-1", "reply", "x")
            .await
            .unwrap_err()
            .downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    let publish_before = h.commandstat_calls("publish").await;

    // Wait 1.2s before emitting through DeltaPublisher so an unintended EXPIRE
    // would extend the 2s registration TTL past our follow-up check.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    for (kind, text) in [
        ("delta", "hello "),
        ("reasoning", "plan "),
        ("tool", r#"{"name":"lookup"}"#),
    ] {
        publisher.publish_delta("gen-1", kind, text).await.unwrap();
        let sig = tokio::time::timeout(Duration::from_secs(2), sub.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            sig,
            LiveSignal::Delta {
                generation_id: "gen-1".into(),
                kind: kind.into(),
                text: text.into(),
            }
        );
    }

    let publish_after = h.commandstat_calls("publish").await;
    assert!(
        publish_after >= publish_before + 3,
        "expected plain PUBLISH calls >= 3 (before={publish_before}, after={publish_after})"
    );

    // Ephemeral deltas never append to the durable 24h Redis Stream.
    assert_eq!(h.xlen(&h.stream_key(&id)).await, 0);

    // Registration expires on schedule because DeltaPublisher does not execute EXPIRE.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(streams.registered_agent(&id).await.unwrap(), None);
    let err = streams
        .open_delta_publisher(&id, "agent-1")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::StreamNotFound)
    );

    // Direct Streams::publish_delta and durable Streams::publish retain ownership & durability.
    let id2 = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let mut sub2 = streams.subscribe(&id2).await.unwrap();
    let err = streams
        .publish_delta(&id2, "agent-other", "gen-2", "delta", "blocked")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::AgentMismatch)
    );
    streams
        .publish_delta(&id2, "agent-1", "gen-2", "delta", "direct")
        .await
        .unwrap();
    let sig = tokio::time::timeout(Duration::from_secs(2), sub2.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sig,
        LiveSignal::Delta {
            generation_id: "gen-2".into(),
            kind: "delta".into(),
            text: "direct".into(),
        }
    );
    assert_eq!(h.xlen(&h.stream_key(&id2)).await, 0);

    let reply_id = streams
        .publish(&id2, "agent-1", "gen-2", "reply", &json!({"ok": true}))
        .await
        .unwrap();
    assert_eq!(h.xlen(&h.stream_key(&id2)).await, 1);
    let wake = tokio::time::timeout(Duration::from_secs(2), sub2.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        wake,
        LiveSignal::DurableWake {
            id: reply_id,
            kind: "reply".into(),
        }
    );

    h.teardown().await;
}

#[tokio::test]
async fn redis_pubsub_shares_single_connection_across_concurrent_subscriptions() {
    let _pubsub_guard = PUBSUB_TEST_LOCK.lock().await;
    let h = Harness::new().await;
    let base_clients = h.pubsub_client_count().await;
    let streams = h.streams_with_pubsub();

    // Register 6 distinct outlets and open 2 subscribers per outlet concurrently (12 total).
    let mut outlets = Vec::new();
    for i in 0..6 {
        let id = streams
            .register(&format!("agent-{i}"), &format!("sub-{i}"), "client-web")
            .await
            .unwrap();
        outlets.push((i, id));
    }

    let mut joins = Vec::new();
    for (i, id) in &outlets {
        for _ in 0..2 {
            let s = streams.clone();
            let oid = id.clone();
            let idx = *i;
            joins.push(tokio::spawn(async move {
                let sub = s.subscribe(&oid).await.unwrap();
                (idx, oid, sub)
            }));
        }
    }

    let mut subs = Vec::new();
    for j in joins {
        subs.push(j.await.unwrap());
    }

    // All 12 subscriptions across 6 distinct channels must share exactly 1 Redis Pub/Sub TCP connection.
    let active_clients = h.pubsub_client_count().await;
    assert_eq!(
        active_clients,
        base_clients + 1,
        "expected exactly 1 Redis Pub/Sub connection for 12 subscriptions across 6 outlets"
    );

    // Every channel must have exactly 1 server-side Redis subscriber (ref-counted locally).
    for (_, id) in &outlets {
        assert_eq!(h.pubsub_numsub(&h.live_channel(id)).await, 1);
    }

    // Immediate post-subscribe publish must reach every subscriber (subscribe-before-read ordering).
    for (i, id) in &outlets {
        streams
            .publish_delta(
                id,
                &format!("agent-{i}"),
                &format!("gen-{i}"),
                "delta",
                &format!("hello-{i}"),
            )
            .await
            .unwrap();
    }
    for (idx, _, sub) in &mut subs {
        let sig = tokio::time::timeout(Duration::from_secs(2), sub.recv())
            .await
            .expect("timed out waiting for immediate post-subscribe delta")
            .expect("subscription closed unexpectedly");
        assert_eq!(
            sig,
            LiveSignal::Delta {
                generation_id: format!("gen-{idx}"),
                kind: "delta".to_owned(),
                text: format!("hello-{idx}"),
            }
        );
    }

    drop(subs);
    for (_, id) in &outlets {
        assert_eq!(
            h.wait_for_numsub(&h.live_channel(id), 0, Duration::from_secs(2))
                .await,
            0
        );
    }

    drop(streams);
    assert_eq!(
        h.wait_for_pubsub_clients(base_clients, Duration::from_secs(2))
            .await,
        base_clients
    );

    h.teardown().await;
}

#[tokio::test]
async fn redis_pubsub_refcounts_local_fanout_and_unsubscribes_on_last_drop() {
    let _pubsub_guard = PUBSUB_TEST_LOCK.lock().await;
    let h = Harness::new().await;
    let streams = h.streams_with_pubsub();
    let id = streams
        .register("agent-1", "sub-1", "client-web")
        .await
        .unwrap();
    let channel = h.live_channel(&id);

    let mut sub1 = streams.subscribe(&id).await.unwrap();
    let mut sub2 = streams.clone().subscribe(&id).await.unwrap();
    assert!(sub1.is_live());
    assert!(sub2.is_live());
    assert_eq!(h.pubsub_numsub(&channel).await, 1);

    // Publish ephemeral delta + durable plan event; both local subscribers must receive both.
    streams
        .publish_delta(&id, "agent-1", "gen-1", "delta", "chunk-1")
        .await
        .unwrap();
    let plan_id = streams
        .publish(&id, "agent-1", "gen-1", "plan", &json!({"step": 1}))
        .await
        .unwrap();

    for (name, sub) in [("sub1", &mut sub1), ("sub2", &mut sub2)] {
        let delta = tokio::time::timeout(Duration::from_secs(2), sub.recv())
            .await
            .unwrap_or_else(|_| panic!("{name} timed out waiting for delta"))
            .unwrap_or_else(|| panic!("{name} closed before delta"));
        assert_eq!(
            delta,
            LiveSignal::Delta {
                generation_id: "gen-1".to_owned(),
                kind: "delta".to_owned(),
                text: "chunk-1".to_owned(),
            }
        );

        let wake = tokio::time::timeout(Duration::from_secs(2), sub.recv())
            .await
            .unwrap_or_else(|_| panic!("{name} timed out waiting for durable wake"))
            .unwrap_or_else(|| panic!("{name} closed before durable wake"));
        assert_eq!(
            wake,
            LiveSignal::DurableWake {
                id: plan_id.clone(),
                kind: "plan".to_owned(),
            }
        );
    }

    // Dropping one subscriber keeps the Redis subscription alive and delivery working for sub2.
    drop(sub1);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(h.pubsub_numsub(&channel).await, 1);

    streams
        .publish_delta(&id, "agent-1", "gen-1", "delta", "chunk-2")
        .await
        .unwrap();
    let reply_id = streams
        .publish(&id, "agent-1", "gen-1", "reply", &json!({"done": true}))
        .await
        .unwrap();

    let delta2 = tokio::time::timeout(Duration::from_secs(2), sub2.recv())
        .await
        .expect("sub2 timed out waiting for chunk-2")
        .expect("sub2 closed before chunk-2");
    assert_eq!(
        delta2,
        LiveSignal::Delta {
            generation_id: "gen-1".to_owned(),
            kind: "delta".to_owned(),
            text: "chunk-2".to_owned(),
        }
    );
    let reply_wake = tokio::time::timeout(Duration::from_secs(2), sub2.recv())
        .await
        .expect("sub2 timed out waiting for reply wake")
        .expect("sub2 closed before reply wake");
    assert_eq!(
        reply_wake,
        LiveSignal::DurableWake {
            id: reply_id,
            kind: "reply".to_owned(),
        }
    );

    // Dropping the final local subscriber unsubscribes from Redis.
    drop(sub2);
    assert_eq!(
        h.wait_for_numsub(&channel, 0, Duration::from_secs(2)).await,
        0
    );

    h.teardown().await;
}

#[tokio::test]
async fn redis_pubsub_isolates_slow_consumer_with_catchup_wake() {
    let _pubsub_guard = PUBSUB_TEST_LOCK.lock().await;
    let h = Harness::new().await;
    let streams = h.streams_with_pubsub();
    let outlet_a = streams
        .register("agent-a", "sub-a", "client-web")
        .await
        .unwrap();
    let outlet_b = streams
        .register("agent-b", "sub-b", "client-web")
        .await
        .unwrap();

    let mut sub_a = streams.subscribe(&outlet_a).await.unwrap();
    let mut sub_b = streams.subscribe(&outlet_b).await.unwrap();

    // Flood >256 deltas on outlet_a without draining sub_a.
    for i in 0..300 {
        streams
            .publish_delta(
                &outlet_a,
                "agent-a",
                "gen-a",
                "delta",
                &format!("flood-{i}"),
            )
            .await
            .unwrap();
    }

    // outlet_b must still receive its delta immediately without stalling.
    streams
        .publish_delta(&outlet_b, "agent-b", "gen-b", "delta", "fast-path")
        .await
        .unwrap();
    let b_sig = tokio::time::timeout(Duration::from_secs(2), sub_b.recv())
        .await
        .expect("outlet_b stalled behind slow outlet_a consumer")
        .expect("sub_b closed unexpectedly");
    assert_eq!(
        b_sig,
        LiveSignal::Delta {
            generation_id: "gen-b".to_owned(),
            kind: "delta".to_owned(),
            text: "fast-path".to_owned(),
        }
    );

    // Reading sub_a must yield a catch-up DurableWake indicating lag.
    let a_sig = tokio::time::timeout(Duration::from_secs(2), sub_a.recv())
        .await
        .expect("sub_a timed out waiting for catch-up wake")
        .expect("sub_a closed unexpectedly");
    assert_eq!(
        a_sig,
        LiveSignal::DurableWake {
            id: String::new(),
            kind: "catchup".to_owned(),
        }
    );

    h.teardown().await;
}

#[tokio::test]
async fn redis_pubsub_clean_shutdown_closes_connection_when_last_handle_drops() {
    let _pubsub_guard = PUBSUB_TEST_LOCK.lock().await;
    let h = Harness::new().await;
    let base_clients = h.pubsub_client_count().await;

    let streams = h.streams_with_pubsub();
    let id = streams
        .register("agent-1", "sub-1", "client-web")
        .await
        .unwrap();
    let channel = h.live_channel(&id);

    let sub = streams.subscribe(&id).await.unwrap();
    assert_eq!(h.pubsub_client_count().await, base_clients + 1);
    assert_eq!(h.pubsub_numsub(&channel).await, 1);

    // Dropping Streams while LiveSubscription is still alive keeps the connection active.
    drop(streams);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.pubsub_client_count().await, base_clients + 1);

    // Dropping the final LiveSubscription exits the mux task and closes the Redis Pub/Sub connection.
    drop(sub);
    assert_eq!(
        h.wait_for_numsub(&channel, 0, Duration::from_secs(2)).await,
        0
    );
    assert_eq!(
        h.wait_for_pubsub_clients(base_clients, Duration::from_secs(2))
            .await,
        base_clients
    );

    h.teardown().await;
}

async fn recv_next_delta(
    sub: &mut tessera_transport::LiveSubscription,
    timeout: Duration,
) -> LiveSignal {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for live delta");
        let sig = tokio::time::timeout(remaining, sub.recv())
            .await
            .expect("timed out waiting for live delta")
            .expect("subscription closed unexpectedly while waiting for delta");
        if matches!(sig, LiveSignal::Delta { .. }) {
            return sig;
        }
    }
}

#[tokio::test]
async fn redis_pubsub_reconnects_after_client_kill_with_catchup_replay_and_tracks_concurrent_subscribe()
 {
    let _pubsub_guard = PUBSUB_TEST_LOCK.lock().await;
    let h = Harness::new().await;
    let before_ids = h.pubsub_client_ids().await;
    let base_clients = before_ids.len();
    let streams = h.streams_with_pubsub();

    let outlet_a = streams
        .register("agent-a", "sub-a", "client-web")
        .await
        .unwrap();
    let outlet_b = streams
        .register("agent-b", "sub-b", "client-web")
        .await
        .unwrap();
    let channel_a = h.live_channel(&outlet_a);
    let channel_b = h.live_channel(&outlet_b);

    let mut sub_a = streams.subscribe(&outlet_a).await.unwrap();
    assert!(sub_a.is_live());
    assert_eq!(h.pubsub_numsub(&channel_a).await, 1);

    let after_ids = h.pubsub_client_ids().await;
    let new_ids: Vec<_> = after_ids.difference(&before_ids).collect();
    assert_eq!(
        new_ids.len(),
        1,
        "expected exactly 1 new pubsub client, got {new_ids:?}"
    );
    let mux_id = new_ids[0].clone();

    // Kill the multiplexer's shared Pub/Sub connection from Redis.
    h.kill_client(&mux_id).await;

    // While disconnected, publish durable plan + reply to outlet_a and open a new subscription on outlet_b.
    let plan_id = streams
        .publish(&outlet_a, "agent-a", "gen-a", "plan", &json!({"step": 1}))
        .await
        .unwrap();
    let reply_id = streams
        .publish(
            &outlet_a,
            "agent-a",
            "gen-a",
            "reply",
            &json!({"done": true}),
        )
        .await
        .unwrap();
    let mut sub_b = streams
        .subscribe(&outlet_b)
        .await
        .expect("subscribe during/after CLIENT KILL must not fail");
    assert!(sub_b.is_live());

    // Existing subscription must receive a synthetic catch-up DurableWake upon reconnect.
    let wake = tokio::time::timeout(Duration::from_secs(5), sub_a.recv())
        .await
        .expect("sub_a timed out waiting for catch-up wake after reconnect")
        .expect("sub_a closed unexpectedly after CLIENT KILL");
    assert_eq!(
        wake,
        LiveSignal::DurableWake {
            id: String::new(),
            kind: "catchup".to_owned(),
        }
    );

    // Draining Streams::read recovers both durable events written during the outage.
    let replayed = streams.read(&outlet_a, "0-0").await.unwrap();
    let replayed_ids: Vec<&str> = replayed.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(replayed_ids, vec![plan_id.as_str(), reply_id.as_str()]);

    // Both channels must be subscribed on a single shared Pub/Sub connection.
    assert_eq!(
        h.wait_for_numsub(&channel_a, 1, Duration::from_secs(5))
            .await,
        1
    );
    assert_eq!(
        h.wait_for_numsub(&channel_b, 1, Duration::from_secs(5))
            .await,
        1
    );
    assert_eq!(
        h.wait_for_pubsub_clients(base_clients + 1, Duration::from_secs(2))
            .await,
        base_clients + 1
    );

    // Ephemeral live deltas resume arriving on both the existing and newly tracked subscriptions.
    streams
        .publish_delta(&outlet_a, "agent-a", "gen-a2", "delta", "after-reconnect-a")
        .await
        .unwrap();
    streams
        .publish_delta(&outlet_b, "agent-b", "gen-b", "delta", "after-reconnect-b")
        .await
        .unwrap();

    let delta_a = tokio::time::timeout(Duration::from_secs(2), sub_a.recv())
        .await
        .expect("sub_a timed out waiting for resumed delta")
        .expect("sub_a closed before resumed delta");
    assert_eq!(
        delta_a,
        LiveSignal::Delta {
            generation_id: "gen-a2".to_owned(),
            kind: "delta".to_owned(),
            text: "after-reconnect-a".to_owned(),
        }
    );

    let delta_b = recv_next_delta(&mut sub_b, Duration::from_secs(2)).await;
    assert_eq!(
        delta_b,
        LiveSignal::Delta {
            generation_id: "gen-b".to_owned(),
            kind: "delta".to_owned(),
            text: "after-reconnect-b".to_owned(),
        }
    );

    drop(sub_a);
    drop(sub_b);
    assert_eq!(
        h.wait_for_numsub(&channel_a, 0, Duration::from_secs(2))
            .await,
        0
    );
    assert_eq!(
        h.wait_for_numsub(&channel_b, 0, Duration::from_secs(2))
            .await,
        0
    );
    drop(streams);
    assert_eq!(
        h.wait_for_pubsub_clients(base_clients, Duration::from_secs(2))
            .await,
        base_clients
    );

    h.teardown().await;
}

#[tokio::test]
async fn redis_pubsub_drops_unsubscribed_channel_during_reconnect() {
    let _pubsub_guard = PUBSUB_TEST_LOCK.lock().await;
    let h = Harness::new().await;
    let before_ids = h.pubsub_client_ids().await;
    let streams = h.streams_with_pubsub();

    let outlet_a = streams
        .register("agent-a", "sub-a", "client-web")
        .await
        .unwrap();
    let outlet_b = streams
        .register("agent-b", "sub-b", "client-web")
        .await
        .unwrap();
    let channel_a = h.live_channel(&outlet_a);
    let channel_b = h.live_channel(&outlet_b);

    let mut sub_a = streams.subscribe(&outlet_a).await.unwrap();
    let sub_b = streams.subscribe(&outlet_b).await.unwrap();
    assert_eq!(h.pubsub_numsub(&channel_a).await, 1);
    assert_eq!(h.pubsub_numsub(&channel_b).await, 1);

    let after_ids = h.pubsub_client_ids().await;
    let mux_id = after_ids
        .difference(&before_ids)
        .next()
        .expect("expected new pubsub client")
        .clone();

    h.kill_client(&mux_id).await;
    drop(sub_b);

    let wake = tokio::time::timeout(Duration::from_secs(5), sub_a.recv())
        .await
        .expect("sub_a timed out waiting for catch-up wake")
        .expect("sub_a closed unexpectedly");
    assert_eq!(
        wake,
        LiveSignal::DurableWake {
            id: String::new(),
            kind: "catchup".to_owned(),
        }
    );

    assert_eq!(h.pubsub_numsub(&channel_a).await, 1);
    assert_eq!(
        h.wait_for_numsub(&channel_b, 0, Duration::from_secs(2))
            .await,
        0
    );

    h.teardown().await;
}

#[tokio::test]
async fn redis_pubsub_unavailable_initial_subscribe_degrades_with_error() {
    let _pubsub_guard = PUBSUB_TEST_LOCK.lock().await;
    let h = Harness::new().await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_port = listener.local_addr().unwrap().port();
    drop(listener);

    let dead_client =
        redis::Client::open(format!("redis://127.0.0.1:{dead_port}/27")).expect("open dead client");
    let streams = Streams::redis_with_pubsub(h.redis.clone(), dead_client, &h.prefix);

    let _err = tokio::time::timeout(Duration::from_secs(2), streams.subscribe("outlet-unavail"))
        .await
        .expect("initial subscribe against unreachable redis timed out")
        .err()
        .expect("expected error when pubsub is initially unavailable");

    h.teardown().await;
}
