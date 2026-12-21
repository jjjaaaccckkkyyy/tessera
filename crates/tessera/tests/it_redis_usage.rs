//! The Redis usage ledger's MULTI shape against real Redis:
//! `cargo test --features it-redis` (needs TEST_REDIS_URL, db 25..=31).

#![cfg(feature = "it-redis")]

use std::collections::HashMap;

use tessera::usage::{UsageFrame, UsageLedger};

fn redis_url() -> String {
    std::env::var("TEST_REDIS_URL").expect("TEST_REDIS_URL must be set for --features it-redis")
}

fn frame(input: i64, output: i64, cost_usd: Option<f64>) -> UsageFrame {
    UsageFrame {
        input_tokens: input,
        output_tokens: output,
        total_tokens: input + output,
        cost_usd,
        cached_input_tokens: None,
        cost_estimated: false,
    }
}

struct Harness {
    redis: redis::aio::ConnectionManager,
    prefix: String,
}

impl Harness {
    async fn new(tag: &str) -> Self {
        let client = redis::Client::open(redis_url()).expect("open test redis");
        let redis = client
            .get_connection_manager()
            .await
            .expect("connect test redis");
        let prefix = format!(
            "tessera-test-usage-{}-{}:",
            tag,
            &uuid::Uuid::new_v4().simple().to_string()[..8]
        );
        Self { redis, prefix }
    }

    fn ledger(&self) -> UsageLedger {
        UsageLedger::redis(self.redis.clone(), &self.prefix, 3600)
    }

    async fn hash(&self, generation_id: &str) -> HashMap<String, String> {
        redis::cmd("HGETALL")
            .arg(format!(
                "{}{}",
                self.prefix,
                usage_key_suffix(generation_id)
            ))
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    async fn ttl(&self, generation_id: &str) -> i64 {
        redis::cmd("TTL")
            .arg(format!(
                "{}{}",
                self.prefix,
                usage_key_suffix(generation_id)
            ))
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    async fn teardown(self) {
        let mut con = self.redis.clone();
        let mut cursor: u64 = 0;
        loop {
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(format!("{}*", self.prefix))
                .arg("COUNT")
                .arg(500)
                .query_async(&mut con)
                .await
                .unwrap();
            if !keys.is_empty() {
                let _: i64 = redis::cmd("UNLINK")
                    .arg(&keys)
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

fn usage_key_suffix(generation_id: &str) -> String {
    format!("gen:{generation_id}")
}

#[tokio::test]
async fn the_multi_writes_counters_and_refreshes_the_seen_ttl() {
    let harness = Harness::new("shape").await;
    let ledger = harness.ledger();
    ledger
        .record_step("m1", Some(frame(10, 5, Some(0.0001))))
        .await;
    ledger.record_step("m2", None).await;

    let first = harness.hash("m1").await;
    assert_eq!(first.get("steps").map(String::as_str), Some("1"));
    assert_eq!(first.get("inputTokens").map(String::as_str), Some("10"));
    assert_eq!(first.get("outputTokens").map(String::as_str), Some("5"));
    assert_eq!(first.get("totalTokens").map(String::as_str), Some("15"));
    assert_eq!(first.get("costNanoUsd").map(String::as_str), Some("100000"));
    assert_eq!(first.get("costedSteps").map(String::as_str), Some("1"));
    assert!(!first.contains_key("missingSteps"));

    let second = harness.hash("m2").await;
    assert_eq!(second.get("steps").map(String::as_str), Some("1"));
    assert_eq!(second.get("missingSteps").map(String::as_str), Some("1"));

    for id in ["m1", "m2"] {
        let ttl = harness.ttl(id).await;
        assert!((3590..=3600).contains(&ttl), "ttl refreshed: {ttl}");
    }

    let total = ledger.read_total("m1").await.unwrap();
    assert_eq!(
        (total.input_tokens, total.output_tokens, total.total_tokens),
        (10, 5, 15)
    );
    assert_eq!(total.cost_usd, Some(0.0001));
    assert_eq!(ledger.read_total("m2").await, None);
    harness.teardown().await;
}

#[tokio::test]
async fn a_corrupt_hash_never_emits_a_sum() {
    let harness = Harness::new("corrupt").await;
    let _: () = redis::cmd("HSET")
        .arg(format!("{}gen:bad", harness.prefix))
        .arg("steps")
        .arg("nope")
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    assert_eq!(harness.ledger().read_total("bad").await, None);
    harness.teardown().await;
}

#[tokio::test]
async fn a_wrong_typed_key_fails_open_with_no_sum() {
    let harness = Harness::new("wrongtype").await;
    let _: () = redis::cmd("SET")
        .arg(format!("{}gen:flat", harness.prefix))
        .arg("not-a-hash")
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    let ledger = harness.ledger();
    // HINCRBY against a string errors: no throw, and the taint holds so no
    // later sum can be trusted for this message.
    ledger
        .record_step("flat", Some(frame(1, 1, Some(0.5))))
        .await;
    assert_eq!(ledger.read_total("flat").await, None);
    // The taint survives a later success: even with a clean hash the total
    // stays absent for this message.
    let _: () = redis::cmd("DEL")
        .arg(format!("{}gen:flat", harness.prefix))
        .query_async(&mut harness.redis.clone())
        .await
        .unwrap();
    ledger
        .record_step("flat", Some(frame(1, 1, Some(0.5))))
        .await;
    assert_eq!(ledger.read_total("flat").await, None);
    harness.teardown().await;
}
