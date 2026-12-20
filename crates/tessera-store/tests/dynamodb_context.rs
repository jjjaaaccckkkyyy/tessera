//! Live DynamoDB ContextStore integration tests against LocalStack
//! (`TEST_DYNAMODB_ENDPOINT_URL` or `TEST_SQS_ENDPOINT_URL`).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aws_config::BehaviorVersion;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::{Credentials, Region};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
    ScalarAttributeType,
};
use tessera_core::keys::Keys;
use tessera_store::context::{
    AgentContext, CONTEXT_MAX_PAIR_BYTES, CONTEXT_MAX_SUMMARY_BYTES, CompactRewriteOutcome,
    ContextError, ContextKey, ContextLoader, ContextStore, ensure_context_table,
};

fn ddb_endpoint() -> String {
    std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
        .or_else(|_| std::env::var("TEST_SQS_ENDPOINT_URL"))
        .expect("TEST_DYNAMODB_ENDPOINT_URL or TEST_SQS_ENDPOINT_URL is required")
}

async fn ddb_client(endpoint: &str) -> Client {
    let cfg = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("test", "test", None, None, "proto"))
        .endpoint_url(endpoint)
        .load()
        .await;
    Client::new(&cfg)
}

fn unique_table(tag: &str) -> String {
    let id = &uuid::Uuid::new_v4().simple().to_string()[..12];
    format!("tessera-ddb-{tag}-{id}")
}

#[tokio::test]
#[cfg_attr(not(feature = "it-dynamodb"), ignore = "requires DynamoDB")]
async fn prototype_layout_a_vs_layout_b_on_live_dynamodb() {
    let client = ddb_client(&ddb_endpoint()).await;
    let table_a = unique_table("layout-a");
    let table_b = unique_table("layout-b");

    // Layout A: single monolithic item {summary, messages[]} fails before 200 turns.
    client
        .create_table()
        .table_name(&table_a)
        .billing_mode(BillingMode::PayPerRequest)
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .expect("create table A");

    let chunk_2500 = "x".repeat(2_500);
    let mut layout_a_failed_at_messages = None;
    let mut msgs = Vec::new();
    for pair in 0..100usize {
        msgs.push(serde_json::json!({"role": "human", "text": format!("h{pair}:{chunk_2500}")}));
        msgs.push(serde_json::json!({"role": "ai", "text": format!("a{pair}:{chunk_2500}")}));
        let payload =
            serde_json::to_string(&serde_json::json!({"summary": "", "messages": msgs})).unwrap();
        let put = client
            .put_item()
            .table_name(&table_a)
            .item("pk", AttributeValue::S("ctx:a:web".into()))
            .item("body", AttributeValue::S(payload))
            .send()
            .await;
        if let Err(err) = put {
            layout_a_failed_at_messages = Some((msgs.len(), err.to_string()));
            break;
        }
    }
    assert!(
        layout_a_failed_at_messages.is_some(),
        "Layout A must hit DynamoDB's 400 KiB item size cap before 200 messages"
    );

    ensure_context_table(&client, &table_b)
        .await
        .expect("create table B");
    let store = ContextStore::dynamodb(client.clone(), &table_b, Keys::with_prefix("proto:"), 60);

    let t0 = Instant::now();
    for pair in 0..100usize {
        let count = store
            .append_delivered(
                "agent-big",
                "web",
                &format!("h{pair}:{chunk_2500}"),
                &format!("a{pair}:{chunk_2500}"),
            )
            .await
            .expect("Layout B append succeeds past 400 KiB");
        assert_eq!(count, ((pair + 1) * 2) as u64);
    }
    let append_ms = t0.elapsed().as_millis();

    let t1 = Instant::now();
    let loaded = store.load("agent-big", "web").await.expect("Layout B load");
    let load_ms = t1.elapsed().as_millis();
    assert_eq!(loaded.messages.len(), 200);
    let total_bytes: usize = loaded.messages.iter().map(|m| m.text.len()).sum();
    assert!(
        total_bytes > 500_000,
        "total payload > 500 KB: {total_bytes}"
    );

    store
        .append_delivered("agent-big", "web", "late-h", "late-a")
        .await
        .unwrap();
    let t2 = Instant::now();
    let r1 = store
        .compact_rewrite("agent-big", "web", 150, "folded summary", loaded.revision)
        .await
        .unwrap();
    let compact_ms = t2.elapsed().as_millis();
    assert_eq!(r1, CompactRewriteOutcome::Rewritten(52));
    let r2 = store
        .compact_rewrite("agent-big", "web", 150, "stale winner", loaded.revision)
        .await
        .unwrap();
    assert_eq!(r2, CompactRewriteOutcome::StaleRevision);

    let after = store.load("agent-big", "web").await.unwrap();
    assert_eq!(after.messages.len(), 52);
    assert_eq!(after.summary, "folded summary");
    assert_eq!(after.revision, loaded.revision + 1);
    assert_eq!(after.messages[50].text, "late-h");
    assert_eq!(after.messages[51].text, "late-a");

    let short_store =
        ContextStore::dynamodb(client.clone(), &table_b, Keys::with_prefix("ttl:"), 2);
    short_store
        .append_delivered("agent-ttl", "web", "old-h", "old-a")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(2200)).await;
    let expired = short_store.load("agent-ttl", "web").await.unwrap();
    assert!(
        expired.messages.is_empty(),
        "expired context must read empty before DynamoDB reaper runs"
    );
    let new_count = short_store
        .append_delivered("agent-ttl", "web", "fresh-h", "fresh-a")
        .await
        .unwrap();
    assert_eq!(new_count, 2);
    let fresh = short_store.load("agent-ttl", "web").await.unwrap();
    assert_eq!(fresh.messages.len(), 2);
    assert_eq!(fresh.messages[0].text, "fresh-h");

    eprintln!(
        "PROTO Layout B: 200 msgs ({total_bytes} bytes) appended in {append_ms}ms, loaded in {load_ms}ms, 150-msg CAS compact in {compact_ms}ms"
    );

    let _ = client.delete_table().table_name(&table_a).send().await;
    let _ = client.delete_table().table_name(&table_b).send().await;
}

#[tokio::test]
#[cfg_attr(not(feature = "it-dynamodb"), ignore = "requires DynamoDB")]
async fn transactional_concurrent_appends_allocate_contiguous_sequences_without_holes() {
    let client = ddb_client(&ddb_endpoint()).await;
    let table = unique_table("concurrent");
    ensure_context_table(&client, &table).await.unwrap();
    let store = ContextStore::dynamodb(client.clone(), &table, Keys::with_prefix("conc:"), 60);

    let mut handles = Vec::new();
    for i in 0..8usize {
        let store = store.clone();
        handles.push(tokio::spawn(async move {
            store
                .append_delivered("agent-c", "web", &format!("h-{i}"), &format!("a-{i}"))
                .await
                .unwrap()
        }));
    }

    let mut counts = Vec::new();
    for handle in handles {
        counts.push(handle.await.unwrap());
    }
    counts.sort_unstable();
    assert_eq!(counts, vec![2, 4, 6, 8, 10, 12, 14, 16]);

    let loaded = store.load("agent-c", "web").await.unwrap();
    assert_eq!(loaded.messages.len(), 16);
    let mut seen = HashSet::new();
    for pair in loaded.messages.as_chunks::<2>().0 {
        let idx = pair[0].text.strip_prefix("h-").unwrap().to_owned();
        assert_eq!(pair[1].text, format!("a-{idx}"));
        assert!(seen.insert(idx));
    }
    assert_eq!(seen.len(), 8);

    let _ = client.delete_table().table_name(&table).send().await;
}

#[tokio::test]
#[cfg_attr(not(feature = "it-dynamodb"), ignore = "requires DynamoDB")]
async fn oversized_individual_turns_over_400kb_and_paginated_reads_round_trip() {
    let client = ddb_client(&ddb_endpoint()).await;
    let table = unique_table("oversized");
    ensure_context_table(&client, &table).await.unwrap();
    let store = ContextStore::dynamodb(client.clone(), &table, Keys::with_prefix("big:"), 60);

    let human_big = "🦀a".repeat(130_000); // 650,000 bytes > 400 KiB
    let ai_big = "βb".repeat(170_000); // 510,000 bytes > 400 KiB
    assert!(human_big.len() > 409_600);
    assert!(ai_big.len() > 409_600);

    let count1 = store
        .append_delivered("agent-big", "web", &human_big, &ai_big)
        .await
        .expect("oversized pair >400 KiB succeeds transactionally");
    assert_eq!(count1, 2);

    // Second large pair pushes total > 1.7 MiB, forcing DynamoDB Query pagination (> 1 MiB page).
    let human_2 = "y".repeat(350_000);
    let ai_2 = "z".repeat(350_000);
    let count2 = store
        .append_delivered("agent-big", "web", &human_2, &ai_2)
        .await
        .unwrap();
    assert_eq!(count2, 4);

    let loaded = store.load("agent-big", "web").await.unwrap();
    assert_eq!(loaded.messages.len(), 4);
    assert_eq!(loaded.messages[0].text, human_big);
    assert_eq!(loaded.messages[1].text, ai_big);
    assert_eq!(loaded.messages[2].text, human_2);
    assert_eq!(loaded.messages[3].text, ai_2);

    // Compaction dropping the first 2 multi-chunk messages removes all chunks cleanly.
    let res = store
        .compact_rewrite("agent-big", "web", 2, "folded oversized", loaded.revision)
        .await
        .unwrap();
    assert_eq!(res, CompactRewriteOutcome::Rewritten(2));

    let after = store.load("agent-big", "web").await.unwrap();
    assert_eq!(after.summary, "folded oversized");
    assert_eq!(after.messages.len(), 2);
    assert_eq!(after.messages[0].text, human_2);
    assert_eq!(after.messages[1].text, ai_2);

    // Documented bounds fail closed.
    let over_pair = "x".repeat(CONTEXT_MAX_PAIR_BYTES + 1);
    let pair_err = store
        .append_delivered("agent-big", "web", &over_pair, "ok")
        .await
        .unwrap_err();
    assert!(matches!(pair_err, ContextError::Unavailable(_)));

    let over_summary = "s".repeat(CONTEXT_MAX_SUMMARY_BYTES + 1);
    let summary_err = store
        .compact_rewrite("agent-big", "web", 0, &over_summary, after.revision)
        .await
        .unwrap_err();
    assert!(matches!(summary_err, ContextError::Unavailable(_)));

    let _ = client.delete_table().table_name(&table).send().await;
}

#[tokio::test]
#[cfg_attr(not(feature = "it-dynamodb"), ignore = "requires DynamoDB")]
async fn coherent_paginated_read_never_tears_under_compaction() {
    let client = ddb_client(&ddb_endpoint()).await;
    let table = unique_table("coherent");
    ensure_context_table(&client, &table).await.unwrap();
    let store = ContextStore::dynamodb(client.clone(), &table, Keys::with_prefix("coh:"), 60);

    let chunk = "m".repeat(70_000);
    for i in 0..10usize {
        store
            .append_delivered(
                "agent-coh",
                "web",
                &format!("h{i}:{chunk}"),
                &format!("a{i}:{chunk}"),
            )
            .await
            .unwrap();
    }
    let initial = store.load("agent-coh", "web").await.unwrap();
    assert_eq!(initial.messages.len(), 20);

    let reader_store = store.clone();
    let reader = tokio::spawn(async move {
        for _ in 0..10 {
            let ctx = reader_store.load("agent-coh", "web").await.unwrap();
            if ctx.summary.is_empty() {
                assert_eq!(
                    ctx.messages.len(),
                    20,
                    "pre-compaction snapshot must be complete"
                );
            } else {
                assert_eq!(ctx.summary, "compacted prefix");
                assert_eq!(
                    ctx.messages.len(),
                    8,
                    "post-compaction snapshot must be exact"
                );
                assert!(ctx.messages[0].text.starts_with("h6:"));
            }
        }
    });

    let compactor_store = store.clone();
    let compactor = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        compactor_store
            .compact_rewrite("agent-coh", "web", 12, "compacted prefix", initial.revision)
            .await
            .unwrap()
    });

    reader.await.unwrap();
    assert_eq!(
        compactor.await.unwrap(),
        CompactRewriteOutcome::Rewritten(8)
    );

    let _ = client.delete_table().table_name(&table).send().await;
}

#[tokio::test]
#[cfg_attr(not(feature = "it-dynamodb"), ignore = "requires DynamoDB")]
async fn live_turns_do_not_expire_on_refresh_and_aba_is_prevented_across_reaps() {
    let client = ddb_client(&ddb_endpoint()).await;
    let table = unique_table("ttl-aba");
    ensure_context_table(&client, &table).await.unwrap();
    let keys = Keys::with_prefix("ttl:");
    let store = ContextStore::dynamodb(client.clone(), &table, keys.clone(), 4);

    store
        .append_delivered("agent-t", "web", "turn-1-h", "turn-1-a")
        .await
        .unwrap();
    let snap1 = store.load("agent-t", "web").await.unwrap();
    let pk = keys.context("agent-t", "web");
    let meta1 = client
        .get_item()
        .table_name(&table)
        .key("pk", AttributeValue::S(pk.clone()))
        .key("sk", AttributeValue::S("META".into()))
        .consistent_read(true)
        .send()
        .await
        .unwrap()
        .item
        .unwrap();
    let meta1_exp = meta1["expires_at"].as_n().unwrap().parse::<u64>().unwrap();
    let min_item_exp = meta1["min_item_ttl_at"]
        .as_n()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(
        min_item_exp > meta1_exp,
        "live turn item TTL ({min_item_exp}) must exceed META idle TTL ({meta1_exp})"
    );

    // Refresh repeatedly so wall-clock time crosses Turn 1's initial 4s TTL while META stays live.
    for turn in 2..=4 {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        store
            .append_delivered(
                "agent-t",
                "web",
                &format!("turn-{turn}-h"),
                &format!("turn-{turn}-a"),
            )
            .await
            .unwrap();
    }

    let still_live = store.load("agent-t", "web").await.unwrap();
    assert_eq!(still_live.messages.len(), 8);
    assert_eq!(still_live.messages[0].text, "turn-1-h");

    // Wait past the 4s idle TTL without writes -> enforced on read before DynamoDB's reaper runs.
    tokio::time::sleep(Duration::from_millis(4500)).await;
    assert_eq!(
        store.load("agent-t", "web").await.unwrap(),
        AgentContext::empty()
    );
    assert_eq!(
        store
            .compact_rewrite("agent-t", "web", 2, "expired", snap1.revision)
            .await
            .unwrap(),
        CompactRewriteOutcome::Missing
    );

    // Appending after read-path expiry starts a new epoch and advances revision -> no ABA.
    store
        .append_delivered("agent-t", "web", "fresh-h", "fresh-a")
        .await
        .unwrap();
    let after_reset = store.load("agent-t", "web").await.unwrap();
    assert_eq!(after_reset.messages.len(), 2);
    assert_eq!(after_reset.messages[0].text, "fresh-h");
    assert_ne!(after_reset.revision, snap1.revision);
    assert_eq!(
        store
            .compact_rewrite("agent-t", "web", 2, "aba-stale", snap1.revision)
            .await
            .unwrap(),
        CompactRewriteOutcome::StaleRevision
    );

    // Simulate physical DynamoDB TTL deletion of META while old MSG# items remain:
    // neither old MSG# items nor old revision can resurrect into the recreated partition.
    client
        .delete_item()
        .table_name(&table)
        .key("pk", AttributeValue::S(pk))
        .key("sk", AttributeValue::S("META".into()))
        .send()
        .await
        .unwrap();
    assert_eq!(
        store.load("agent-t", "web").await.unwrap(),
        AgentContext::empty()
    );
    store
        .append_delivered("agent-t", "web", "post-reap-h", "post-reap-a")
        .await
        .unwrap();
    let post_reap = store.load("agent-t", "web").await.unwrap();
    assert_eq!(post_reap.messages.len(), 2);
    assert_eq!(post_reap.messages[0].text, "post-reap-h");
    assert_ne!(post_reap.revision, after_reset.revision);
    assert_eq!(
        store
            .compact_rewrite("agent-t", "web", 2, "reap-aba", after_reset.revision)
            .await
            .unwrap(),
        CompactRewriteOutcome::StaleRevision
    );

    let _ = client.delete_table().table_name(&table).send().await;
}

#[tokio::test]
#[cfg_attr(not(feature = "it-dynamodb"), ignore = "requires DynamoDB")]
async fn multi_session_context_isolation_on_live_dynamodb() {
    let client = ddb_client(&ddb_endpoint()).await;
    let table = unique_table("multi-session");
    ensure_context_table(&client, &table).await.unwrap();
    let store = ContextStore::dynamodb(client.clone(), &table, Keys::with_prefix("sess:"), 60);
    let loader: Arc<dyn ContextLoader> = Arc::new(store.clone());

    let default_key = ContextKey::new("agent-iso", "default");
    let second_key = ContextKey::new("agent-iso", "sess-2");

    let empty = loader.load(&default_key).await.unwrap();
    assert_eq!(empty.key, default_key);
    assert_eq!(empty.epoch, None);
    assert_eq!(empty.context, AgentContext::empty());

    store
        .append_delivered_context(&default_key, "def-h1", "def-a1")
        .await
        .unwrap();
    store
        .append_delivered_context(&default_key, "def-h2", "def-a2")
        .await
        .unwrap();
    store
        .append_delivered_context(&second_key, "s2-h1", "s2-a1")
        .await
        .unwrap();

    let default_loaded = loader.load(&default_key).await.unwrap();
    let second_loaded = loader.load(&second_key).await.unwrap();
    assert!(default_loaded.epoch.is_some());
    assert!(second_loaded.epoch.is_some());
    assert_eq!(default_loaded.context.messages.len(), 4);
    assert_eq!(second_loaded.context.messages.len(), 2);
    assert_eq!(default_loaded.context.messages[0].text, "def-h1");
    assert_eq!(second_loaded.context.messages[0].text, "s2-h1");

    assert_eq!(
        store
            .compact_rewrite_context(
                &default_key,
                2,
                "default-summary",
                default_loaded.context.revision,
            )
            .await
            .unwrap(),
        CompactRewriteOutcome::Rewritten(2)
    );

    let default_after = loader.load(&default_key).await.unwrap();
    let second_after = loader.load(&second_key).await.unwrap();
    assert_eq!(default_after.context.summary, "default-summary");
    assert_eq!(default_after.context.messages.len(), 2);
    assert_eq!(default_after.context.messages[0].text, "def-h2");
    assert_eq!(second_after.context.summary, "");
    assert_eq!(second_after.context.messages.len(), 2);
    assert_eq!(second_after.context.messages[0].text, "s2-h1");
    assert_eq!(
        second_after.context.revision,
        second_loaded.context.revision
    );

    let _ = client.delete_table().table_name(&table).send().await;
}
