//! First-batch task registration through the real generation loop:
//! a `register_task` first batch registers the push, a direct answer stays
//! unregistered, and one agent's list never joins another's entries.
//! `cargo test --features it-redis` (needs TEST_REDIS_URL).

#![cfg(feature = "it-redis")]

mod it_support;
mod support;

use it_support::{inference, redis_url, run_suffix};
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::validate_envelope;
use tessera::generation::{
    Effort, GenerationConfig, Generator, OpenRouterConfig, ToolCall, ToolExecutor,
};
use tessera::keys::Keys;
use tessera::task::{
    EstimateSource, TaskKnobs, TaskLister, TaskRegistration, TaskRegistry, TaskToolExecutor,
};
use tokio_util::sync::CancellationToken;

fn knobs() -> TaskKnobs {
    TaskKnobs {
        register_min_turns: 3,
        description_max_bytes: 512,
        entry_ttl_seconds: 160,
        list_max: 10,
    }
}

fn keys() -> Keys {
    Keys::with_prefix(&format!("tessera-test-{}:", run_suffix()))
}

async fn redis() -> redis::aio::ConnectionManager {
    tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis")
}

async fn teardown(keys: &Keys) {
    let mut con = redis().await;
    let prefix = format!("{}*", keys.prefix());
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

fn generation_config() -> GenerationConfig {
    GenerationConfig {
        effort_default: Effort::High,
        effort_max: Effort::Max,
        max_output_tokens: 3500,
        temperature: 0.9,
        timeout_ms: 60_000,
        idle_timeout_ms: 35_000,
        total_ceiling_ms: 115_000,
        has_openrouter_key: true,
    }
}

fn envelope(message_id: &str, model: &str) -> tessera::envelope::Envelope {
    let wire = serde_json::json!({
        "v": 1, "agentId": "agent-task", "agentName": "Atlas", "interfaceId": "web",
        "messageText": "triage everything, then report back",
        "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": model}],
    });
    validate_envelope(&wire, &inference().default_route).expect("the fixture is valid")
}
fn task_envelope(message_id: &str) -> tessera::envelope::Envelope {
    let wire = serde_json::json!({
        "v": 1, "agentId": "agent-task", "agentName": "Atlas", "interfaceId": "web",
        "messageText": "triage everything, then report back",
        "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
    });
    validate_envelope(&wire, &inference().default_route).expect("the fixture is valid")
}

fn registration(turns: u64) -> TaskRegistration {
    TaskRegistration {
        description: "triage the inbox".into(),
        estimated_turns: turns,
        estimate_source: EstimateSource::Model,
    }
}

#[tokio::test]
async fn the_executor_registers_on_the_first_call_and_revises_after() {
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let first = TaskToolExecutor::new(registry.clone(), &task_envelope("msg-first-batch"));
    let outcome = first
        .execute(&ToolCall {
            id: "call-1".into(),
            name: "register_task".into(),
            arguments: serde_json::json!({
                "description": "triage the inbox",
                "estimatedTurns": 5,
            }),
        })
        .await;
    assert!(!outcome.is_error, "first batch registers: {}", outcome.text);
    let hash: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-first-batch"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert_eq!(hash.get("estimatedTurns").map(String::as_str), Some("5"));
    let registered_at = hash.get("registeredAt").cloned().unwrap();

    let outcome = first
        .execute(&ToolCall {
            id: "call-2".into(),
            name: "register_task".into(),
            arguments: serde_json::json!({
                "description": "triage the inbox, then draft",
                "estimatedTurns": 8,
            }),
        })
        .await;
    assert!(!outcome.is_error, "later batches revise: {}", outcome.text);
    let hash: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-first-batch"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert_eq!(hash.get("estimatedTurns").map(String::as_str), Some("8"));
    assert_eq!(
        hash.get("registeredAt").map(String::as_str),
        Some(registered_at.as_str())
    );
    assert_eq!(hash.get("steers").map(String::as_str), Some("1"));
    teardown(&keys).await;
}

#[tokio::test]
async fn a_short_estimate_stays_unregistered() {
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let executor = TaskToolExecutor::new(registry, &task_envelope("msg-short"));
    let outcome = executor
        .execute(&ToolCall {
            id: "call-1".into(),
            name: "register_task".into(),
            arguments: serde_json::json!({
                "description": "say hi",
                "estimatedTurns": 2,
            }),
        })
        .await;
    assert!(!outcome.is_error, "short stays silent: {}", outcome.text);
    assert!(outcome.text.contains("unregistered"));
    let hash: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-short"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert!(hash.is_empty(), "nothing stored: {hash:?}");
    teardown(&keys).await;
}

#[tokio::test]
async fn invalid_arguments_never_fail_generation() {
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let executor = TaskToolExecutor::new(registry, &task_envelope("msg-bad"));
    let outcome = executor
        .execute(&ToolCall {
            id: "call-1".into(),
            name: "register_task".into(),
            arguments: serde_json::json!({"estimatedTurns": 5}),
        })
        .await;
    assert!(outcome.is_error, "invalid args ride an error observation");
    assert!(outcome.text.contains("description"));
    teardown(&keys).await;
}

#[tokio::test]
async fn a_long_generation_registers_its_first_batch() {
    let mock = support::mock_openai::start().await;
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let responder = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
        ),
        generation_config(),
    )
    .with_tasks(registry.clone());
    let reply = responder
        .respond(
            &envelope("msg-long", "mock/register-then-answer"),
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Done, everything triaged.");

    let hash: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-long"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert_eq!(
        hash.get("description").map(String::as_str),
        Some("triage the inbox, then report back")
    );
    assert_eq!(hash.get("estimatedTurns").map(String::as_str), Some("6"));

    let bodies = mock.recorded.bodies().await;
    assert!(!bodies.is_empty());
    let tools = bodies[0]["tools"].as_array().expect("tools offered");
    assert!(
        tools
            .iter()
            .any(|tool| tool["function"]["name"] == "register_task"),
        "the first request offers register_task: {tools:?}"
    );
    teardown(&keys).await;
}

#[tokio::test]
async fn a_short_generation_stays_unregistered() {
    let mock = support::mock_openai::start().await;
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let responder = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
        ),
        generation_config(),
    )
    .with_tasks(registry);
    let reply = responder
        .respond(
            &envelope("msg-short-gen", "mock/direct"),
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");
    let hash: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-short-gen"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert!(hash.is_empty(), "a direct answer stores nothing: {hash:?}");
    teardown(&keys).await;
}

#[tokio::test]
async fn one_agents_list_never_joins_anothers_entries() {
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let wire = |agent: &str, message_id: &str| {
        let wire = serde_json::json!({
            "v": 1, "agentId": agent, "interfaceId": "web",
            "messageText": "hi", "messageId": message_id,
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-20T00:00:00.000Z",
        });
        validate_envelope(&wire, &inference().default_route).expect("valid")
    };
    registry
        .write(&wire("agent-a", "msg-a"), &registration(5))
        .await
        .expect("registers");
    registry
        .write(&wire("agent-b", "msg-b"), &registration(6))
        .await
        .expect("registers");
    let listed = registry
        .list_live("agent-a".to_owned())
        .await
        .expect("lists");
    assert_eq!(
        listed
            .iter()
            .map(|item| item.message_id.as_str())
            .collect::<Vec<_>>(),
        vec!["msg-a"],
        "no cross-agent join"
    );
    teardown(&keys).await;
}
