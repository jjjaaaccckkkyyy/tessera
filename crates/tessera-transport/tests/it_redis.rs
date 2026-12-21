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
    Streams, TransportError,
};

const TESSERA_DBS: std::ops::RangeInclusive<i64> = 25..=31;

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
            redis,
            prefix: run_prefix(),
        }
    }

    fn streams(&self) -> Streams {
        Streams::redis(self.redis.clone(), &self.prefix)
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
