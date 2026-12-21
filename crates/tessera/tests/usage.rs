//! The usage ledger: nanodollar-exact accumulation, the presence rule, and
//! fail-open reads. The memory ledger and the wire shape run fully hermetic;
//! the Redis MULTI shape runs against real Redis in `it_redis_usage.rs`.

use tessera::keys::Keys;
use tessera::usage::{UsageFrame, UsageLedger, UsageTotal};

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

#[test]
fn the_record_key_lives_under_the_prefix() {
    assert_eq!(
        Keys::default().generation_record("abc-123"),
        "tessera:gen:abc-123"
    );
    assert_eq!(
        Keys::with_prefix("tessera-test-x:").generation_record("abc-123"),
        "tessera-test-x:gen:abc-123"
    );
}

#[test]
fn the_wire_total_uses_camel_case_and_omits_absent_fields() {
    let total = UsageTotal {
        input_tokens: 220,
        output_tokens: 110,
        total_tokens: 330,
        cost_usd: Some(0.0033),
        cached_input_tokens: None,
        cost_estimated: None,
    };
    assert_eq!(
        serde_json::to_value(&total).unwrap(),
        serde_json::json!({
            "inputTokens": 220,
            "outputTokens": 110,
            "totalTokens": 330,
            "costUsd": 0.0033,
        })
    );
    let bare = UsageTotal {
        input_tokens: 1,
        output_tokens: 2,
        total_tokens: 3,
        cost_usd: None,
        cached_input_tokens: None,
        cost_estimated: None,
    };
    assert_eq!(
        serde_json::to_value(&bare).unwrap(),
        serde_json::json!({
            "inputTokens": 1,
            "outputTokens": 2,
            "totalTokens": 3,
        })
    );
}

#[tokio::test]
async fn the_memory_ledger_accumulates_exact_cost_across_steps() {
    let ledger = UsageLedger::memory();
    let id = "usage-exact";
    ledger
        .record_step(id, Some(frame(100, 50, Some(0.0015))))
        .await;
    ledger
        .record_step(id, Some(frame(120, 60, Some(0.0018))))
        .await;
    assert_eq!(
        ledger.read_total(id).await,
        Some(UsageTotal {
            input_tokens: 220,
            output_tokens: 110,
            total_tokens: 330,
            cost_usd: Some(0.0033),
            cached_input_tokens: None,
            cost_estimated: None,
        })
    );
}

#[tokio::test]
async fn integer_nanodollars_do_not_drift_where_floats_do() {
    let ledger = UsageLedger::memory();
    let id = "usage-drift";
    ledger
        .record_step(id, Some(frame(1, 1, Some(0.0000011))))
        .await;
    ledger
        .record_step(id, Some(frame(1, 1, Some(0.0000022))))
        .await;
    // A float running sum reads 0.0000033000000000000004.
    assert_eq!(
        ledger.read_total(id).await.unwrap().cost_usd,
        Some(0.0000033)
    );
}

#[tokio::test]
async fn cached_tokens_sum_and_vanish_when_no_step_reported_any() {
    let ledger = UsageLedger::memory();
    ledger
        .record_step(
            "usage-cached",
            Some(UsageFrame {
                cached_input_tokens: Some(60),
                ..frame(100, 5, Some(0.001))
            }),
        )
        .await;
    ledger
        .record_step("usage-cached", Some(frame(100, 5, Some(0.001))))
        .await;
    ledger
        .record_step("usage-plain", Some(frame(100, 5, Some(0.001))))
        .await;
    assert_eq!(
        ledger
            .read_total("usage-cached")
            .await
            .unwrap()
            .cached_input_tokens,
        Some(60)
    );
    assert_eq!(
        ledger
            .read_total("usage-plain")
            .await
            .unwrap()
            .cached_input_tokens,
        None
    );
}

#[tokio::test]
async fn any_estimated_step_marks_the_total() {
    let ledger = UsageLedger::memory();
    ledger
        .record_step(
            "usage-est",
            Some(UsageFrame {
                cost_estimated: true,
                ..frame(10, 5, Some(0.0001))
            }),
        )
        .await;
    ledger
        .record_step("usage-est", Some(frame(10, 5, Some(0.0001))))
        .await;
    ledger
        .record_step("usage-measured", Some(frame(10, 5, Some(0.0001))))
        .await;
    assert_eq!(
        ledger.read_total("usage-est").await.unwrap().cost_estimated,
        Some(true)
    );
    assert_eq!(
        ledger
            .read_total("usage-measured")
            .await
            .unwrap()
            .cost_estimated,
        None
    );
}
#[tokio::test]
async fn tokens_without_cost_omit_cost_usd_and_mixed_steps_sum_it() {
    let ledger = UsageLedger::memory();
    ledger
        .record_step("usage-nocost", Some(frame(100, 5, None)))
        .await;
    ledger
        .record_step("usage-nocost", Some(frame(100, 5, None)))
        .await;
    ledger
        .record_step("usage-mixed", Some(frame(10, 5, None)))
        .await;
    ledger
        .record_step("usage-mixed", Some(frame(10, 5, Some(0.0001))))
        .await;
    let uncosted = ledger.read_total("usage-nocost").await.unwrap();
    assert_eq!((uncosted.input_tokens, uncosted.cost_usd), (200, None));
    assert_eq!(
        ledger.read_total("usage-mixed").await.unwrap().cost_usd,
        Some(0.0001)
    );
}

#[tokio::test]
async fn a_step_without_a_frame_omits_the_total_never_zero_never_partial() {
    let ledger = UsageLedger::memory();
    ledger
        .record_step("usage-gap", Some(frame(100, 50, Some(0.0015))))
        .await;
    ledger.record_step("usage-gap", None).await;
    assert_eq!(ledger.read_total("usage-gap").await, None);
    assert_eq!(ledger.read_total("usage-never").await, None);
}

#[tokio::test]
async fn pushes_are_isolated_by_generation_id() {
    let ledger = UsageLedger::memory();
    ledger
        .record_step("usage-a", Some(frame(100, 50, Some(0.0015))))
        .await;
    ledger.record_step("usage-b", None).await;
    assert!(ledger.read_total("usage-a").await.is_some());
    assert_eq!(ledger.read_total("usage-b").await, None);
}
