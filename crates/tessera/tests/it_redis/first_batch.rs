//! First-batch task registration through the real generation loop:
//! a `register_task` first batch registers the push, a direct answer stays
//! unregistered, and one agent's list never joins another's entries.
//! `cargo test --features it-redis` (needs TEST_REDIS_URL).

use crate::it_support;
use crate::support;

use it_support::{inference, redis_url, run_suffix};
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::validate_envelope;
use tessera::generation::{GenerationConfig, Generator, OpenRouterConfig, ToolCall, ToolExecutor};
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
    crate::support::generation_config()
}

fn envelope(generation_id: &str, model: &str) -> tessera::envelope::Envelope {
    let wire = serde_json::json!({
        "v": 1, "userId": "agent-task", "userName": "Atlas", "interfaceId": "web",
        "prompt": "triage everything, then report back",
        "generationId": generation_id,
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": model}],
    });
    validate_envelope(&wire, &inference().default_route).expect("the fixture is valid")
}
fn task_envelope(generation_id: &str) -> tessera::envelope::Envelope {
    let wire = serde_json::json!({
        "v": 1, "userId": "agent-task", "userName": "Atlas", "interfaceId": "web",
        "prompt": "triage everything, then report back",
        "generationId": generation_id,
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
async fn the_executor_registers_on_the_first_call_and_rejects_replays() {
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
    assert!(first.accepted(), "an accepted registration opens the gate");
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
    assert!(
        outcome.is_error,
        "a re-call is refused without mutation: {}",
        outcome.text
    );
    let hash: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-first-batch"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert_eq!(
        hash.get("estimatedTurns").map(String::as_str),
        Some("5"),
        "the replay neither revises nor bumps steers"
    );
    assert_eq!(
        hash.get("registeredAt").map(String::as_str),
        Some(registered_at.as_str())
    );
    assert_eq!(
        hash.get("steers").map(String::as_str),
        Some("0"),
        "no steers bump on a rejected replay"
    );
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
    .with_tasks(registry.clone())
    .with_search(keyless_search());
    let reply = responder
        .respond(
            &search_envelope("msg-long", "mock/register-then-answer"),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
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
    assert!(
        hash.is_empty(),
        "registered task retires once output text starts streaming: {hash:?}"
    );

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
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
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
    let wire = |agent: &str, generation_id: &str| {
        let wire = serde_json::json!({
            "v": 1, "userId": agent, "interfaceId": "web",
            "prompt": "hi", "generationId": generation_id,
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
            .map(|item| item.generation_id.as_str())
            .collect::<Vec<_>>(),
        vec!["msg-a"],
        "no cross-agent join"
    );
    teardown(&keys).await;
}

/// Keyless search for the gate tests: the ring binds (static capability
/// checks are config-free) and every execution degrades to an error
/// observation without touching the network.
fn keyless_search() -> tessera::generation::SearchConfig {
    tessera::generation::SearchConfig {
        tool_timeout_ms: 1_000,
        top_result_count: 5,
        provider_allowlist: vec!["brave".into()],
        content_gate: false,
        content_token_ceiling: None,
        brave_api_key: None,
        brave_base_url: "https://api.search.brave.com".into(),
        exa_api_key: None,
        exa_base_url: "https://api.exa.ai".into(),
        firecrawl_api_key: None,
        firecrawl_base_url: "https://api.firecrawl.dev".into(),
        octen_api_key: None,
        octen_base_url: "https://api.octen.ai".into(),
    }
}

fn search_envelope(generation_id: &str, model: &str) -> tessera::envelope::Envelope {
    let wire = serde_json::json!({
        "v": 1, "userId": "agent-task", "userName": "Atlas", "interfaceId": "web",
        "prompt": "search before registering",
        "generationId": generation_id,
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "search": {"provider": ["brave"]},
        "inference": [{"service": "openrouter", "model": model}],
    });
    validate_envelope(&wire, &inference().default_route).expect("the fixture is valid")
}

/// `register_task` is optional: on the real loop, tool work runs even without
/// an accepted registration. The model searches before registering; the call
/// executes through the ring (keyless: `BRAVE_API_KEY` error, not a gate
/// refusal), no task is stored, and the push delivers.
#[tokio::test]
async fn unregistered_tool_work_executes_without_register_task() {
    let mock = support::mock_openai::start().await;
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let responder = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
        ),
        generation_config(),
    )
    .with_tasks(registry)
    .with_search(keyless_search());
    let reply = responder
        .respond(
            &search_envelope("msg-gated", "mock/search-then-answer"),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("an unregistered push still delivers");
    assert_eq!(reply.reply_text, "Searched and done.");
    let bodies = mock.recorded.bodies().await;
    assert_eq!(bodies.len(), 2, "one search round, then the answer");
    let second = bodies[1].to_string();
    assert!(
        !second.contains("initial tool work requires"),
        "the search call is not blocked by register_task: {second}"
    );
    assert!(
        second.contains("BRAVE_API_KEY"),
        "the search executed through the ring: {second}"
    );
    let hash: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-gated"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert!(
        hash.is_empty(),
        "unregistered work stores nothing: {hash:?}"
    );
    teardown(&keys).await;
}

/// U4: registration is sent before same-batch work. The first batch carries
/// both calls; the register lands first, the gate opens, and the search
/// executes (keyless: an error observation, not a gate refusal).
#[tokio::test]
async fn registration_is_sent_before_same_batch_work() {
    let mock = support::mock_openai::start().await;
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let responder = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
        ),
        generation_config(),
    )
    .with_tasks(registry)
    .with_search(keyless_search());
    let reply = responder
        .respond(
            &search_envelope("msg-ordered", "mock/register-and-search-then-answer"),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("the ordered batch delivers");
    assert_eq!(reply.reply_text, "Registered, searched, and done.");
    let bodies = mock.recorded.bodies().await;
    assert_eq!(bodies.len(), 2, "one batch round, then the answer");
    let second = bodies[1].to_string();
    assert!(
        !second.contains("no calls executed"),
        "the gate opened for same-batch work: {second}"
    );
    assert!(
        second.contains("BRAVE_API_KEY"),
        "the search executed through the ring: {second}"
    );
    let hash: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-ordered"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert!(
        hash.is_empty(),
        "registered task retires once output text starts streaming: {hash:?}"
    );
    teardown(&keys).await;
}

#[tokio::test]
async fn the_executor_retires_on_output_started_and_prevents_resurrection() {
    let keys = keys();
    let registry = TaskRegistry::new(redis().await, keys.clone(), knobs());
    let executor = TaskToolExecutor::new(registry.clone(), &task_envelope("msg-retire"));
    let outcome = executor
        .execute(&ToolCall {
            id: "call-1".into(),
            name: "register_task".into(),
            arguments: serde_json::json!({
                "description": "working before output",
                "estimatedTurns": 6,
            }),
        })
        .await;
    assert!(!outcome.is_error);

    let before: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-retire"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert_eq!(
        before.get("description").map(String::as_str),
        Some("working before output")
    );

    executor.on_output_started();
    executor.flush_retire().await;

    let after: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-retire"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert!(
        after.is_empty(),
        "output start retires task entry: {after:?}"
    );
    assert!(
        registry
            .list_by_agent("agent-task")
            .await
            .unwrap()
            .is_empty()
    );

    // Steering after output started must not resurrect the retired Redis entry.
    executor.steer_update("should not resurrect".into()).await;
    let after_steer: std::collections::HashMap<String, String> = redis::cmd("HGETALL")
        .arg(keys.task_entry("agent-task", "msg-retire"))
        .query_async(&mut redis().await)
        .await
        .unwrap();
    assert!(
        after_steer.is_empty(),
        "steer_update after output start must not resurrect task entry: {after_steer:?}"
    );
    teardown(&keys).await;
}
