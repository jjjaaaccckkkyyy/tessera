//! The task registry against real Redis: admission, atomic removal, the
//! settling/done losses, update semantics, list pruning/sorting/capping, and
//! entry TTLs. `cargo test --features it-redis` (needs TEST_REDIS_URL).

#![cfg(feature = "it-redis")]

mod it_support;

use std::collections::HashMap;

use it_support::{redis_url, run_suffix};
use tessera::envelope::{Envelope, validate_envelope};
use tessera::keys::Keys;
use tessera::task::{EstimateSource, RegisterOutcome, TaskKnobs, TaskRegistration, TaskRegistry};

struct Harness {
    redis: redis::aio::ConnectionManager,
    keys: Keys,
}

impl Harness {
    async fn new() -> Self {
        let redis = tessera::redis_client::connect(&redis_url())
            .await
            .expect("connect to test redis");
        let keys = Keys::with_prefix(&format!("tessera-test-{}:", run_suffix()));
        Self { redis, keys }
    }

    fn registry(&self, knobs: TaskKnobs) -> TaskRegistry {
        TaskRegistry::new(self.redis.clone(), self.keys.clone(), knobs)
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

    fn envelope(&self, generation_id: &str, agent_name: Option<&str>) -> Envelope {
        let mut wire = serde_json::json!({
            "v": 1,
            "agentId": "agent-7",
            "interfaceId": "web",
            "prompt": "hi",
            "generationId": generation_id,
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-18T10:00:00.000Z"
        });
        if let Some(name) = agent_name {
            wire["agentName"] = name.into();
        }
        validate_envelope(&wire, &it_support::inference().default_route)
            .expect("the fixture is valid")
    }

    async fn hash(&self, agent: &str, generation_id: &str) -> HashMap<String, String> {
        redis::cmd("HGETALL")
            .arg(self.keys.task_entry(agent, generation_id))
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
}

fn registration(over: Option<TaskRegistration>) -> TaskRegistration {
    over.unwrap_or(TaskRegistration {
        description: "write the report".into(),
        estimated_turns: 5,
        estimate_source: EstimateSource::Model,
    })
}

fn reg(description: &str, estimated_turns: u64) -> TaskRegistration {
    TaskRegistration {
        description: description.into(),
        estimated_turns,
        estimate_source: EstimateSource::Model,
    }
}

#[tokio::test]
async fn estimates_admit_only_above_the_default_threshold_of_three() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    for estimated_turns in [1, 2, 3, 4] {
        let id = format!("msg-{estimated_turns}");
        let env = h.envelope(&id, Some("Atlas"));
        let outcome = registry
            .write(&env, &registration(Some(reg("t", estimated_turns))))
            .await
            .unwrap();
        assert_eq!(outcome, RegisterOutcome::Fresh);
        let admitted = estimated_turns > 3;
        assert_eq!(
            registry.list(&env).await.unwrap().len(),
            usize::from(admitted),
            "turns={estimated_turns}"
        );
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_configured_threshold_is_honored() {
    let h = Harness::new().await;
    let knobs = TaskKnobs {
        register_min_turns: 5,
        ..TaskKnobs::defaults()
    };
    let registry = h.registry(knobs);
    let at = h.envelope("msg-at", Some("Atlas"));
    let above = h.envelope("msg-above", Some("Atlas"));
    registry.write(&at, &reg("t", 5)).await.unwrap();
    registry.write(&above, &reg("t", 6)).await.unwrap();
    let listed = registry.list(&at).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].generation_id, "msg-above");
    h.teardown().await;
}

#[tokio::test]
async fn a_below_threshold_revision_removes_atomically_beside_a_live_sibling() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("msg-1", Some("Atlas"));
    let sibling = h.envelope("msg-2", Some("Atlas"));
    registry.write(&env, &registration(None)).await.unwrap();
    registry.write(&sibling, &registration(None)).await.unwrap();
    registry.write(&env, &reg("t", 3)).await.unwrap();
    assert!(
        registry
            .list(&env)
            .await
            .unwrap()
            .iter()
            .any(|e| e.generation_id == "msg-2")
    );
    assert!(
        !registry
            .list(&env)
            .await
            .unwrap()
            .iter()
            .any(|e| e.generation_id == "msg-1")
    );
    assert_eq!(h.hash("agent-7", "msg-1").await.len(), 0);
    let sibling_ttl = h.ttl(&h.keys.task_entry("agent-7", "msg-2")).await;
    assert!(
        sibling_ttl > 0 && sibling_ttl <= 160,
        "sibling ttl kept: {sibling_ttl}"
    );
    let index_ttl = h.ttl(&h.keys.task_index("agent-7")).await;
    assert!(
        index_ttl > 590 && index_ttl <= 600,
        "the index rides the rolling window, not the entry TTL: {index_ttl}"
    );
    registry.update(&env, &reg("t", 4)).await.unwrap();
    assert!(
        registry
            .list(&env)
            .await
            .unwrap()
            .iter()
            .any(|e| e.generation_id == "msg-1")
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_below_threshold_revision_preserves_settling_and_settled_tasks() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    for marker in ["settling", "settled"] {
        let env = h.envelope(&format!("msg-{marker}"), Some("Atlas"));
        registry.write(&env, &registration(None)).await.unwrap();
        let before = h.hash("agent-7", env.generation_id()).await;
        let mut con = h.redis.clone();
        let _: () = redis::cmd("HSET")
            .arg(h.keys.generation_record(env.generation_id()))
            .arg("status")
            .arg(marker)
            .query_async(&mut con)
            .await
            .unwrap();
        registry.update(&env, &reg("t", 2)).await.unwrap();
        assert_eq!(h.hash("agent-7", env.generation_id()).await, before);
        let ttl = h
            .ttl(&h.keys.task_entry("agent-7", env.generation_id()))
            .await;
        assert!(ttl > 0, "static ttl preserved");
    }
    h.teardown().await;
}

#[tokio::test]
async fn the_register_upsert_writes_the_hash_ttls_and_the_index() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("msg-1", Some("Atlas"));
    assert_eq!(
        registry.write(&env, &registration(None)).await.unwrap(),
        RegisterOutcome::Fresh
    );
    let hash = h.hash("agent-7", "msg-1").await;
    assert_eq!(hash["generationId"], "msg-1");
    assert_eq!(hash["interfaceId"], "web");
    assert_eq!(hash["agentName"], "Atlas");
    assert_eq!(hash["description"], "write the report");
    assert_eq!(hash["estimatedTurns"], "5");
    assert_eq!(hash["estimateSource"], "model");
    assert_eq!(hash["latestSteer"], "null");
    assert_eq!(hash["steers"], "0");
    assert!(chrono::DateTime::parse_from_rfc3339(&hash["registeredAt"]).is_ok());
    let members: Vec<String> = redis::cmd("SMEMBERS")
        .arg(h.keys.task_index("agent-7"))
        .query_async(&mut h.redis.clone())
        .await
        .unwrap();
    assert_eq!(members, ["msg-1"]);
    let entry_ttl = h.ttl(&h.keys.task_entry("agent-7", "msg-1")).await;
    assert!(entry_ttl > 0 && entry_ttl <= 160, "entry ttl: {entry_ttl}");
    let index_ttl = h.ttl(&h.keys.task_index("agent-7")).await;
    assert!(
        index_ttl > 590 && index_ttl <= 600,
        "the index rides the rolling window: {index_ttl}"
    );
    // A retried write stays byte-identical: one push, one entry.
    registry.write(&env, &registration(None)).await.unwrap();
    let members: Vec<String> = redis::cmd("SMEMBERS")
        .arg(h.keys.task_index("agent-7"))
        .query_async(&mut h.redis.clone())
        .await
        .unwrap();
    assert_eq!(members, ["msg-1"]);
    h.teardown().await;
}

#[tokio::test]
async fn the_register_loses_to_the_settling_flag_and_the_done_tombstone() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let mut con = h.redis.clone();
    let settling = h.envelope("msg-settling", Some("Atlas"));
    let _: () = redis::cmd("HSET")
        .arg(h.keys.generation_record("msg-settling"))
        .arg("status")
        .arg("settling")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(
        registry
            .write(&settling, &registration(None))
            .await
            .unwrap(),
        RegisterOutcome::AlreadySettling
    );
    assert_eq!(h.hash("agent-7", "msg-settling").await.len(), 0);
    let done = h.envelope("msg-done", Some("Atlas"));
    let _: () = redis::cmd("HSET")
        .arg(h.keys.generation_record("msg-done"))
        .arg("status")
        .arg("settled")
        .query_async(&mut con)
        .await
        .unwrap();
    assert_eq!(
        registry.write(&done, &registration(None)).await.unwrap(),
        RegisterOutcome::AlreadyDone
    );
    assert_eq!(h.hash("agent-7", "msg-done").await.len(), 0);
    h.teardown().await;
}

#[tokio::test]
async fn update_revises_without_refreshing_the_ttl() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("msg-1", Some("Atlas"));
    registry.write(&env, &registration(None)).await.unwrap();
    let before = h.ttl(&h.keys.task_entry("agent-7", "msg-1")).await;
    registry
        .update(&env, &reg("steered scope", 7))
        .await
        .unwrap();
    let hash = h.hash("agent-7", "msg-1").await;
    assert_eq!(hash["description"], "steered scope");
    assert_eq!(hash["estimatedTurns"], "7");
    assert_eq!(hash["steers"], "1");
    assert_ne!(hash["latestSteer"], "null");
    let after = h.ttl(&h.keys.task_entry("agent-7", "msg-1")).await;
    assert!(after <= before, "ttl never refreshes: {before} -> {after}");
    h.teardown().await;
}

#[tokio::test]
async fn concurrent_revisions_land_jointly_without_tears() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("msg-joint", Some("Atlas"));
    registry.write(&env, &registration(None)).await.unwrap();
    let writers: Vec<_> = (0..20)
        .map(|i| {
            let registry = h.registry(TaskKnobs::defaults());
            let env = h.envelope("msg-joint", Some("Atlas"));
            async move { registry.update(&env, &reg(&format!("scope {i}"), 7)).await }
        })
        .collect();
    for outcome in futures::future::join_all(writers).await {
        outcome.unwrap();
    }
    let hash = h.hash("agent-7", "msg-joint").await;
    assert_eq!(hash["steers"], "20", "every bump lands: {hash:?}");
    assert_eq!(hash["estimatedTurns"], "7");
    assert_ne!(hash["latestSteer"], "null");
    assert!(
        (0..20).any(|i| hash["description"] == format!("scope {i}")),
        "one whole revision wins: {hash:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_index_rides_its_own_rolling_window() {
    use tessera::task::TASK_INDEX_TTL_SECONDS;
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs {
        entry_ttl_seconds: 120,
        ..TaskKnobs::defaults()
    });
    let env = h.envelope("msg-idx", Some("Atlas"));
    registry.write(&env, &registration(None)).await.unwrap();
    let entry_ttl = h.ttl(&h.keys.task_entry("agent-7", "msg-idx")).await;
    assert!(
        entry_ttl > 0 && entry_ttl <= 120,
        "the entry keeps its own TTL: {entry_ttl}"
    );
    let index_ttl = h.ttl(&h.keys.task_index("agent-7")).await;
    assert!(
        index_ttl > 590 && index_ttl <= TASK_INDEX_TTL_SECONDS as i64,
        "the index rides the 600s rolling window, not the entry TTL: {index_ttl}"
    );
    // A revision never touches the index: lower it, revise, watch it stay.
    let _: () = redis::cmd("EXPIRE")
        .arg(h.keys.task_index("agent-7"))
        .arg(100)
        .query_async(&mut h.redis.clone())
        .await
        .unwrap();
    registry.update(&env, &reg("rescoped", 7)).await.unwrap();
    let kept = h.ttl(&h.keys.task_index("agent-7")).await;
    assert!(
        (90..=100).contains(&kept),
        "a revision leaves the index window alone: {kept}"
    );
    // A fresh registration rolls the window back to the full 600s.
    registry.write(&env, &registration(None)).await.unwrap();
    let rolled = h.ttl(&h.keys.task_index("agent-7")).await;
    assert!(
        rolled > 590 && rolled <= TASK_INDEX_TTL_SECONDS as i64,
        "a fresh registration refreshes the rolling window: {rolled}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn update_on_a_never_registered_push_falls_back_to_a_full_write() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("msg-1", Some("Atlas"));
    registry
        .update(&env, &reg("late register", 4))
        .await
        .unwrap();
    assert_eq!(
        h.hash("agent-7", "msg-1").await["description"],
        "late register"
    );
    h.teardown().await;
}

#[tokio::test]
async fn list_returns_newest_first_capped_at_list_max() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs {
        list_max: 2,
        ..TaskKnobs::defaults()
    });
    for (id, at) in [
        ("msg-1", "2026-01-01T00:00:00.000Z"),
        ("msg-2", "2026-01-02T00:00:00.000Z"),
        ("msg-3", "2026-01-03T00:00:00.000Z"),
    ] {
        let env = h.envelope(id, Some("Atlas"));
        registry
            .write(&env, &reg(&format!("task {id}"), 5))
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(h.keys.task_entry("agent-7", id))
            .arg("registeredAt")
            .arg(at)
            .query_async(&mut h.redis.clone())
            .await
            .unwrap();
    }
    let listed = registry.list_by_agent("agent-7").await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].generation_id, "msg-3");
    assert_eq!(listed[1].generation_id, "msg-2");
    assert_eq!(listed[0].agent_name.as_deref(), Some("Atlas"));
    h.teardown().await;
}

#[tokio::test]
async fn list_skips_settling_and_done_prunes_dead_hashes_and_drops_malformed() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let live = h.envelope("live", Some("Atlas"));
    let settled = h.envelope("settled", Some("Atlas"));
    let done = h.envelope("done", Some("Atlas"));
    let dead = h.envelope("dead", Some("Atlas"));
    let bad = h.envelope("bad", Some("Atlas"));
    for env in [&live, &settled, &done, &dead, &bad] {
        registry.write(env, &registration(None)).await.unwrap();
    }
    let mut con = h.redis.clone();
    let _: () = redis::cmd("HSET")
        .arg(h.keys.generation_record("settled"))
        .arg("status")
        .arg("settling")
        .query_async(&mut con)
        .await
        .unwrap();
    let _: () = redis::cmd("HSET")
        .arg(h.keys.generation_record("done"))
        .arg("status")
        .arg("settled")
        .query_async(&mut con)
        .await
        .unwrap();
    let _: () = redis::cmd("DEL")
        .arg(h.keys.task_entry("agent-7", "dead"))
        .query_async(&mut con)
        .await
        .unwrap();
    let _: () = redis::cmd("HSET")
        .arg(h.keys.task_entry("agent-7", "bad"))
        .arg("estimatedTurns")
        .arg("nope")
        .query_async(&mut con)
        .await
        .unwrap();
    let listed = registry.list(&live).await.unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|e| e.generation_id.as_str())
            .collect::<Vec<_>>(),
        ["live"]
    );
    let members: Vec<String> = redis::cmd("SMEMBERS")
        .arg(h.keys.task_index("agent-7"))
        .query_async(&mut h.redis.clone())
        .await
        .unwrap();
    assert!(
        !members.contains(&"dead".to_owned()),
        "dead id pruned: {members:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn list_filters_before_the_slice_and_sorts_equal_timestamps_by_steers() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs {
        list_max: 10,
        ..TaskKnobs::defaults()
    });
    let mut con = h.redis.clone();
    for i in 0..12 {
        let id = format!("msg-{i:02}");
        let env = h.envelope(&id, Some("Atlas"));
        registry
            .write(&env, &reg(&format!("task {i}"), 5))
            .await
            .unwrap();
        if i >= 2 {
            // The dead siblings are NEWER, so a slice-before-filter would fill
            // the cap with corpses and return nothing live.
            let _: () = redis::cmd("HSET")
                .arg(h.keys.generation_record(&id))
                .arg("status")
                .arg(if i % 2 == 0 { "settling" } else { "settled" })
                .query_async(&mut con)
                .await
                .unwrap();
            let _: () = redis::cmd("HSET")
                .arg(h.keys.task_entry("agent-7", &id))
                .arg("registeredAt")
                .arg(format!("2026-01-02T00:00:{i:02}Z"))
                .query_async(&mut con)
                .await
                .unwrap();
        } else {
            let _: () = redis::cmd("HSET")
                .arg(h.keys.task_entry("agent-7", &id))
                .arg("registeredAt")
                .arg("2026-01-01T00:00:00.000Z")
                .query_async(&mut con)
                .await
                .unwrap();
        }
    }
    let listed = registry.list_by_agent("agent-7").await.unwrap();
    assert_eq!(listed.len(), 2);

    let first = h.envelope("first", Some("Atlas"));
    let second = h.envelope("second", Some("Atlas"));
    registry.write(&first, &registration(None)).await.unwrap();
    registry.write(&second, &registration(None)).await.unwrap();
    for (id, steers, at) in [
        ("first", "2", "2026-01-01T00:00:00.000Z"),
        ("second", "10", "2026-01-01T00:00:00.000Z"),
    ] {
        let _: () = redis::cmd("HSET")
            .arg(h.keys.task_entry("agent-7", id))
            .arg("steers")
            .arg(steers)
            .arg("registeredAt")
            .arg(at)
            .query_async(&mut con)
            .await
            .unwrap();
    }
    let listed = registry.list_by_agent("agent-7").await.unwrap();
    let tied: Vec<_> = listed
        .iter()
        .filter(|e| e.generation_id == "first" || e.generation_id == "second")
        .map(|e| (e.generation_id.as_str(), e.steers, e.estimated_turns))
        .collect();
    assert_eq!(tied, [("second", 10, 5), ("first", 2, 5)]);
    h.teardown().await;
}

#[tokio::test]
async fn descriptions_bound_codepoint_safe_on_write_and_update() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("msg-1", Some("Atlas"));
    registry
        .write(&env, &reg(&"🌉".repeat(1000), 5))
        .await
        .unwrap();
    let hash = h.hash("agent-7", "msg-1").await;
    assert!(hash["description"].len() <= 512);
    assert!(hash["description"].ends_with(" (descriptionTruncated)"));
    assert!(!hash["description"].contains('�'));

    let env2 = h.envelope("msg-2", Some("Atlas"));
    registry.write(&env2, &registration(None)).await.unwrap();
    registry
        .update(&env2, &reg(&"漢".repeat(1000), 7))
        .await
        .unwrap();
    let hash = h.hash("agent-7", "msg-2").await;
    assert!(hash["description"].len() <= 512);
    assert!(hash["description"].ends_with(" (descriptionTruncated)"));
    assert!(!hash["description"].contains('�'));
    h.teardown().await;
}

#[tokio::test]
async fn estimate_provenance_round_trips_and_unknown_is_dropped() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let model = h.envelope("msg-model", Some("Atlas"));
    let system = h.envelope("msg-system", Some("Atlas"));
    registry
        .write(
            &model,
            &TaskRegistration {
                estimated_turns: 11,
                estimate_source: EstimateSource::Model,
                ..registration(None)
            },
        )
        .await
        .unwrap();
    registry
        .write(
            &system,
            &TaskRegistration {
                estimated_turns: 11,
                estimate_source: EstimateSource::System,
                ..registration(None)
            },
        )
        .await
        .unwrap();
    let listed = registry.list(&model).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert!(
        listed
            .iter()
            .any(|e| e.estimate_source == EstimateSource::Model)
    );
    assert!(
        listed
            .iter()
            .any(|e| e.estimate_source == EstimateSource::System)
    );

    let mut con = h.redis.clone();
    let _: () = redis::cmd("HSET")
        .arg(h.keys.task_entry("agent-7", "msg-model"))
        .arg("estimateSource")
        .arg("untrusted")
        .query_async(&mut con)
        .await
        .unwrap();
    let listed = registry.list(&model).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].generation_id, "msg-system");
    h.teardown().await;
}

#[tokio::test]
async fn provider_generation_ids_round_trip() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("provider/a:b?c#d%", Some("Atlas"));
    registry.write(&env, &registration(None)).await.unwrap();
    let listed = registry.list(&env).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].generation_id, "provider/a:b?c#d%");
    h.teardown().await;
}

#[tokio::test]
async fn entries_without_agent_name_list_with_none() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("msg-1", None);
    registry.write(&env, &registration(None)).await.unwrap();
    let listed = registry.list(&env).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].agent_name, None);
    assert_eq!(listed[0].interface_id, "web");
    h.teardown().await;
}

/// U3: the settle handshake's own `settling` write absorbs a redelivery
/// inside the settle window — registers lose to it, revisions are no-ops,
/// and the lister skips the entry — with the record TTL.
#[tokio::test]
async fn the_settle_handshake_status_absorbs_redelivery_registers() {
    let h = Harness::new().await;
    let registry = h.registry(TaskKnobs::defaults());
    let env = h.envelope("msg-settle-window", Some("Atlas"));
    registry.write(&env, &registration(None)).await.unwrap();
    let mut con = h.redis.clone();
    let _: () = redis::cmd("HSET")
        .arg(h.keys.generation_record(env.generation_id()))
        .arg("status")
        .arg("settling")
        .query_async(&mut con)
        .await
        .unwrap();
    let _: () = redis::cmd("EXPIRE")
        .arg(h.keys.generation_record(env.generation_id()))
        .arg(3600)
        .query_async(&mut con)
        .await
        .unwrap();
    let ttl = h.ttl(&h.keys.generation_record(env.generation_id())).await;
    assert!(
        (3590..=3600).contains(&ttl),
        "settling write carries the record ttl: {ttl}"
    );
    assert_eq!(
        registry.write(&env, &registration(None)).await.unwrap(),
        RegisterOutcome::AlreadySettling,
        "a redelivery inside the settle window is absorbed, not registered"
    );
    let before = h.hash("agent-7", env.generation_id()).await;
    registry.update(&env, &reg("late steer", 7)).await.unwrap();
    assert_eq!(
        h.hash("agent-7", env.generation_id()).await,
        before,
        "a redelivery revision neither mutates nor bumps steers"
    );
    assert!(
        registry.list(&env).await.unwrap().is_empty(),
        "a settling entry is not listed"
    );
    h.teardown().await;
}
