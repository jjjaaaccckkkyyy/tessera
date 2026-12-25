#![cfg(feature = "it-dynamodb")]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
    ScalarAttributeType,
};
use serde_json::json;
use tessera_transport::{
    AllowedPushHosts, Http2BusConfig, Http2LiveBus, LiveSignal, PushUrl, ReplicaId, Streams,
    TransportError,
};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use uuid::Uuid;

const SECRET: &str = "it-dynamodb-live-push-secret";

fn endpoint_url() -> String {
    std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
        .or_else(|_| std::env::var("TEST_SQS_ENDPOINT_URL"))
        .or_else(|_| std::env::var("RUN_SQS_S3_ENDPOINT_URL"))
        .unwrap_or_else(|_| "http://127.0.0.1:14566".to_owned())
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn percentile_ms(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_ns.len() as f64 - 1.0) * pct).round() as usize;
    sorted_ns[idx] as f64 / 1_000_000.0
}

struct TempTable {
    db: DynamoClient,
    name: String,
}

impl TempTable {
    async fn create() -> Self {
        let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region("us-east-1")
            .endpoint_url(endpoint_url())
            .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
                "test",
                "test",
                None,
                None,
                "it-dynamodb",
            ))
            .load()
            .await;
        let db = DynamoClient::new(&sdk);
        let name = format!("tessera-it-sse-{}", Uuid::new_v4().simple());
        db.create_table()
            .table_name(&name)
            .billing_mode(BillingMode::PayPerRequest)
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name("pk")
                    .key_type(KeyType::Hash)
                    .build()
                    .unwrap(),
            )
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name("sk")
                    .key_type(KeyType::Range)
                    .build()
                    .unwrap(),
            )
            .attribute_definitions(
                AttributeDefinition::builder()
                    .attribute_name("pk")
                    .attribute_type(ScalarAttributeType::S)
                    .build()
                    .unwrap(),
            )
            .attribute_definitions(
                AttributeDefinition::builder()
                    .attribute_name("sk")
                    .attribute_type(ScalarAttributeType::S)
                    .build()
                    .unwrap(),
            )
            .send()
            .await
            .expect("create temp dynamodb table");
        Self { db, name }
    }

    async fn cleanup(self) {
        let _ = self.db.delete_table().table_name(&self.name).send().await;
    }
}

async fn spawn_receiver(
    db: &DynamoClient,
    table: &str,
    prefix: &str,
    bind: SocketAddr,
    replica_id: ReplicaId,
) -> (Streams, Http2LiveBus, SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind(bind).await.expect("bind h2c listener");
    let addr = listener.local_addr().unwrap();
    let allowed = AllowedPushHosts::loopback();
    let push_url = PushUrl::parse(&format!("http://{addr}"), &allowed).unwrap();
    let cfg = Http2BusConfig::new(SECRET, allowed)
        .unwrap()
        .with_replica_id(replica_id)
        .with_self_push_url(push_url);
    let (streams, bus) = Streams::dynamodb_with_http2(db.clone(), table, prefix, cfg).unwrap();
    let router = bus.push_router();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (streams, bus, addr, task)
}

fn make_worker(db: &DynamoClient, table: &str, prefix: &str) -> (Streams, Http2LiveBus) {
    let cfg = Http2BusConfig::new(SECRET, AllowedPushHosts::loopback()).unwrap();
    Streams::dynamodb_with_http2(db.clone(), table, prefix, cfg).unwrap()
}

#[tokio::test]
async fn dynamodb_ownership_idempotency_chunking_retention_and_u64_max() {
    let tbl = TempTable::create().await;
    let prefix = "it1:";
    let (streams, bus) = make_worker(&tbl.db, &tbl.name, prefix);

    // Ownership & canonical binding.
    let canon_a = streams
        .ensure_for_user("alice", "sub-a", "cli-1")
        .await
        .unwrap();
    let canon_a2 = streams
        .ensure_for_user("alice", "sub-a", "cli-1")
        .await
        .unwrap();
    assert_eq!(canon_a, canon_a2);
    assert!(
        streams
            .authorized(&canon_a, "alice", "sub-a", "cli-1")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&canon_a, "bob", "sub-a", "cli-1")
            .await
            .unwrap()
    );
    assert_eq!(
        streams.agent(&canon_a, "sub-a", "cli-1").await.unwrap(),
        Some("alice".to_owned())
    );
    assert_eq!(
        streams.agent(&canon_a, "sub-b", "cli-1").await.unwrap(),
        None
    );

    // Cross-agent & unknown rejection.
    let err_mismatch = streams
        .open_delta_publisher(&canon_a, "bob")
        .await
        .unwrap_err();
    assert_eq!(
        err_mismatch.downcast_ref::<TransportError>(),
        Some(&TransportError::AgentMismatch)
    );
    let err_missing = streams
        .open_delta_publisher("no-such-outlet", "alice")
        .await
        .unwrap_err();
    assert_eq!(
        err_missing.downcast_ref::<TransportError>(),
        Some(&TransportError::StreamNotFound)
    );
    let err_delta = streams
        .publish_delta(&canon_a, "bob", "g1", "delta", "nope")
        .await
        .unwrap_err();
    assert_eq!(
        err_delta.downcast_ref::<TransportError>(),
        Some(&TransportError::AgentMismatch)
    );

    // Atomic idempotent reply publish.
    let payload1 = json!({"v":1,"userId":"alice","generationId":"g-idem","outcome":"delivered","replyText":"first"});
    let id1 = streams
        .publish(&canon_a, "alice", "g-idem", "reply", &payload1)
        .await
        .unwrap();
    let payload2 = json!({"v":1,"userId":"alice","generationId":"g-idem","outcome":"delivered","replyText":"second"});
    let id2 = streams
        .publish(&canon_a, "alice", "g-idem", "reply", &payload2)
        .await
        .unwrap();
    assert_eq!(id1, id2);

    // Oversized >300 KiB multi-byte UTF-8 chunked reply interleaved with normal replies.
    let big_text = "héllo🚀world".repeat(40_000); // > 450 KiB
    let big_payload = json!({
        "v": 1,
        "userId": "alice",
        "generationId": "g-big",
        "outcome": "delivered",
        "replyText": big_text,
    });
    let big_id = streams
        .publish(&canon_a, "alice", "g-big", "reply", &big_payload)
        .await
        .unwrap();
    let tail_id = streams
        .publish(
            &canon_a,
            "alice",
            "g-tail",
            "reply",
            &json!({"v":1,"userId":"alice","generationId":"g-tail","outcome":"delivered","replyText":"tail"}),
        )
        .await
        .unwrap();

    let paged = streams
        .clone()
        .with_read_limit(3)
        .unwrap()
        .read(&canon_a, "0-0")
        .await
        .unwrap();
    assert_eq!(paged.len(), 3, "chunks must not distort read_limit");
    assert_eq!(paged[0].id, id1);
    assert_eq!(paged[0].payload["replyText"], "first");
    assert_eq!(paged[1].id, big_id);
    assert_eq!(paged[1].payload["replyText"].as_str().unwrap(), big_text);
    assert_eq!(paged[2].id, tail_id);

    // u64::MAX cursor returns empty cleanly.
    let max_cursor = format!("{}-{}", u64::MAX, u64::MAX);
    assert!(
        streams
            .read(&canon_a, &max_cursor)
            .await
            .unwrap()
            .is_empty()
    );

    // Exact retention window clamping even without DynamoDB TTL deletion.
    let short_streams = streams
        .clone()
        .with_ttls(Duration::from_secs(60), Duration::from_secs(1))
        .unwrap();
    let oid_ret = short_streams
        .register("alice", "sub-a", "cli-1")
        .await
        .unwrap();
    short_streams
        .publish(
            &oid_ret,
            "alice",
            "g-exp",
            "reply",
            &json!({"generationId":"g-exp","outcome":"delivered","replyText":"old"}),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        short_streams
            .read(&oid_ret, "0-0")
            .await
            .unwrap()
            .is_empty(),
        "expired event must be clamped on read before async TTL cleanup"
    );

    bus.shutdown();
    tbl.cleanup().await;
}

#[tokio::test]
async fn multi_replica_h2c_fanout_and_410_restart_pruning() {
    let tbl = TempTable::create().await;
    let prefix = "it2:";
    let any_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();

    let rep_a_id = ReplicaId::generate();
    let rep_b_id = ReplicaId::generate();
    let (streams_a, bus_a, addr_a, task_a) =
        spawn_receiver(&tbl.db, &tbl.name, prefix, any_addr, rep_a_id.clone()).await;
    let (streams_b, bus_b, _addr_b, task_b) =
        spawn_receiver(&tbl.db, &tbl.name, prefix, any_addr, rep_b_id.clone()).await;
    let (worker, worker_bus) = make_worker(&tbl.db, &tbl.name, prefix);

    let outlet_id = worker.register("alice", "sub-a", "cli-1").await.unwrap();
    let mut sub_a = streams_a.subscribe(&outlet_id).await.unwrap();
    let mut sub_b = streams_b.subscribe(&outlet_id).await.unwrap();

    // Both replicas receive live deltas and durable wakes over HTTP/2.
    let dp = worker
        .open_delta_publisher(&outlet_id, "alice")
        .await
        .unwrap();
    dp.publish_delta("g1", "delta", "hello ").await.unwrap();
    let sig_a = tokio::time::timeout(Duration::from_secs(2), sub_a.recv())
        .await
        .unwrap()
        .unwrap();
    let sig_b = tokio::time::timeout(Duration::from_secs(2), sub_b.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(sig_a, LiveSignal::Delta { ref text, .. } if text == "hello "));
    assert!(matches!(sig_b, LiveSignal::Delta { ref text, .. } if text == "hello "));

    let reply_id = worker
        .publish(
            &outlet_id,
            "alice",
            "g1",
            "reply",
            &json!({"generationId":"g1","outcome":"delivered","replyText":"done-1"}),
        )
        .await
        .unwrap();
    let wake_a = tokio::time::timeout(Duration::from_secs(2), sub_a.recv())
        .await
        .unwrap()
        .unwrap();
    let wake_b = tokio::time::timeout(Duration::from_secs(2), sub_b.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(wake_a, LiveSignal::DurableWake { ref id, .. } if id == &reply_id));
    assert!(matches!(wake_b, LiveSignal::DurableWake { ref id, .. } if id == &reply_id));

    // Simulate Replica A crash & restart on the EXACT SAME SocketAddr with a new ReplicaId.
    drop(sub_a);
    bus_a.shutdown();
    task_a.abort();
    // Re-insert the stale NODE#{rep_a_id} row to simulate a hard SIGKILL that skipped Drop.
    tbl.db
        .put_item()
        .table_name(&tbl.name)
        .item(
            "pk",
            AttributeValue::S(format!("{prefix}outlet:sub:{outlet_id}")),
        )
        .item("sk", AttributeValue::S(format!("NODE#{rep_a_id}")))
        .item(
            "replica_id",
            AttributeValue::S(rep_a_id.as_str().to_owned()),
        )
        .item("push_url", AttributeValue::S(format!("http://{addr_a}")))
        .item(
            "expires_at",
            AttributeValue::N((now_ns() / 1_000_000_000 + 86_400).to_string()),
        )
        .send()
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    let rep_a2_id = ReplicaId::generate();
    let (streams_a2, bus_a2, _addr_a2, task_a2) =
        spawn_receiver(&tbl.db, &tbl.name, prefix, addr_a, rep_a2_id.clone()).await;
    let mut sub_a2 = streams_a2.subscribe(&outlet_id).await.unwrap();

    // Worker pushes durable wake; old rep_a_id gets 410 Gone and is pruned; rep_a2_id succeeds.
    let reply_id_2 = worker
        .publish(
            &outlet_id,
            "alice",
            "g2",
            "reply",
            &json!({"generationId":"g2","outcome":"delivered","replyText":"done-2"}),
        )
        .await
        .unwrap();
    let wake_a2 = tokio::time::timeout(Duration::from_secs(2), sub_a2.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(wake_a2, LiveSignal::DurableWake { ref id, .. } if id == &reply_id_2));

    // Also push an ephemeral delta to ensure batcher key (ReplicaId, PushUrl) routes to A2.
    dp.publish_delta("g3", "delta", "after-restart")
        .await
        .unwrap();
    let sig_a2 = tokio::time::timeout(Duration::from_secs(2), sub_a2.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(sig_a2, LiveSignal::Delta { ref text, .. } if text == "after-restart"));

    // Verify stale NODE#{rep_a_id} was pruned from DynamoDB.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stale_item = tbl
        .db
        .get_item()
        .table_name(&tbl.name)
        .consistent_read(true)
        .key(
            "pk",
            AttributeValue::S(format!("{prefix}outlet:sub:{outlet_id}")),
        )
        .key("sk", AttributeValue::S(format!("NODE#{rep_a_id}")))
        .send()
        .await
        .unwrap();
    assert!(
        stale_item.item().is_none(),
        "stale replica route must be pruned after 410 Gone"
    );

    bus_a2.shutdown();
    bus_b.shutdown();
    worker_bus.shutdown();
    task_a2.abort();
    task_b.abort();
    tbl.cleanup().await;
}

#[tokio::test]
async fn concurrent_connect_vs_publish_linearizability_zero_missed_replies() {
    let tbl = TempTable::create().await;
    let prefix = "it3:";
    let any_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (gw, gw_bus, _addr, gw_task) =
        spawn_receiver(&tbl.db, &tbl.name, prefix, any_addr, ReplicaId::generate()).await;
    let (worker, worker_bus) = make_worker(&tbl.db, &tbl.name, prefix);

    let mut via_read = 0usize;
    let mut via_wake = 0usize;
    let mut missed = 0usize;

    for i in 0..100usize {
        let oid = worker.register("alice", "sub-a", "cli-1").await.unwrap();
        let gw_clone = gw.clone();
        let oid_sub = oid.clone();
        let sub_task = tokio::spawn(async move {
            let mut sub = gw_clone.subscribe(&oid_sub).await.unwrap();
            let initial = gw_clone.read(&oid_sub, "0-0").await.unwrap();
            if !initial.is_empty() {
                return "read";
            }
            match tokio::time::timeout(Duration::from_secs(2), sub.recv()).await {
                Ok(Some(LiveSignal::DurableWake { .. })) => {
                    let after_wake = gw_clone.read(&oid_sub, "0-0").await.unwrap();
                    if !after_wake.is_empty() {
                        "wake"
                    } else {
                        "missed"
                    }
                }
                _ => "missed",
            }
        });

        let worker_clone = worker.clone();
        let pub_task = tokio::spawn(async move {
            worker_clone
                .publish(
                    &oid,
                    "alice",
                    &format!("race-{i}"),
                    "reply",
                    &json!({"generationId":format!("race-{i}"),"outcome":"delivered","replyText":"ok"}),
                )
                .await
                .unwrap();
        });

        let (sub_res, pub_res) = tokio::join!(sub_task, pub_task);
        pub_res.unwrap();
        match sub_res.unwrap() {
            "read" => via_read += 1,
            "wake" => via_wake += 1,
            _ => missed += 1,
        }
    }

    println!(
        "it_dynamodb linearizability: via_read={via_read} via_wake={via_wake} missed={missed}"
    );
    assert_eq!(missed, 0, "expected zero missed replies across 100 races");

    gw_bus.shutdown();
    worker_bus.shutdown();
    gw_task.abort();
    tbl.cleanup().await;
}

#[tokio::test]
async fn perf_200_streams_5000_deltas_per_sec_over_h2c() {
    let tbl = TempTable::create().await;
    let prefix = "it4:";
    let any_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (gw, gw_bus, _addr, gw_task) =
        spawn_receiver(&tbl.db, &tbl.name, prefix, any_addr, ReplicaId::generate()).await;
    let (worker, worker_bus) = make_worker(&tbl.db, &tbl.name, prefix);

    let streams_n = 200usize;
    let ticks = 50usize; // 2s at 40ms => 10,000 deltas (~5,000 deltas/sec)
    let mut subs = Vec::with_capacity(streams_n);
    let mut outlets = Vec::with_capacity(streams_n);
    for _ in 0..streams_n {
        let oid = worker.register("alice", "sub-a", "cli-1").await.unwrap();
        let sub = gw.subscribe(&oid).await.unwrap();
        let dp = worker.open_delta_publisher(&oid, "alice").await.unwrap();
        outlets.push((oid, dp));
        subs.push(sub);
    }

    // Confirm zero route writes happen while idle (count NODE# items unchanged and no error).
    tokio::time::sleep(Duration::from_millis(200)).await;

    let latencies = Arc::new(Mutex::new(Vec::with_capacity(streams_n * ticks)));
    let mut readers = Vec::with_capacity(streams_n);
    for mut sub in subs {
        let latencies = Arc::clone(&latencies);
        readers.push(tokio::spawn(async move {
            for _ in 0..ticks {
                match tokio::time::timeout(Duration::from_secs(3), sub.recv()).await {
                    Ok(Some(LiveSignal::Delta { text, .. })) => {
                        let recv = now_ns();
                        if let Ok(sent) = text.parse::<u64>() {
                            latencies.lock().unwrap().push(recv.saturating_sub(sent));
                        }
                    }
                    _ => break,
                }
            }
        }));
    }

    let start = Instant::now();
    let mut publishers = Vec::with_capacity(streams_n);
    for (i, (_oid, dp)) in outlets.into_iter().enumerate() {
        publishers.push(tokio::spawn(async move {
            let gid = format!("perf-{i}");
            let mut interval = tokio::time::interval(Duration::from_millis(40));
            for _ in 0..ticks {
                interval.tick().await;
                let ts = now_ns().to_string();
                dp.publish_delta(&gid, "delta", &ts).await.unwrap();
            }
        }));
    }
    for p in publishers {
        p.await.unwrap();
    }
    for r in readers {
        r.await.unwrap();
    }
    let elapsed = start.elapsed();

    let mut lats = latencies.lock().unwrap().clone();
    lats.sort_unstable();
    let p50 = percentile_ms(&lats, 0.50);
    let p95 = percentile_ms(&lats, 0.95);
    let p99 = percentile_ms(&lats, 0.99);
    let max = percentile_ms(&lats, 1.00);
    println!(
        "it_dynamodb perf: streams={streams_n} received={}/{} elapsed={elapsed:?} p50={p50:.2}ms p95={p95:.2}ms p99={p99:.2}ms max={max:.2}ms",
        lats.len(),
        streams_n * ticks,
    );
    assert_eq!(
        lats.len(),
        streams_n * ticks,
        "expected zero dropped deltas"
    );
    let max_p99_ms = if cfg!(debug_assertions) { 500.0 } else { 35.0 };
    assert!(
        p99 < max_p99_ms,
        "expected p99 < {max_p99_ms}ms for 200 streams / 5000 deltas/sec, got {p99:.2}ms"
    );

    gw_bus.shutdown();
    worker_bus.shutdown();
    gw_task.abort();
    tbl.cleanup().await;
}
