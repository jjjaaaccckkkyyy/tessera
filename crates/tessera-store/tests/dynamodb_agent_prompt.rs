//! Live DynamoDB AgentPromptStore integration tests against LocalStack
//! (`TEST_DYNAMODB_ENDPOINT_URL` or `TEST_SQS_ENDPOINT_URL`).

#![cfg(feature = "it-dynamodb")]

use aws_config::BehaviorVersion;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::{Credentials, Region};
use aws_sdk_dynamodb::types::AttributeValue;
use tessera_core::keys::Keys;
use tessera_core::types::{AGENT_PROMPT_MAX_BYTES, AgentPromptOrigin, AgentPromptStatus};
use tessera_store::agent_prompt::{AgentPromptRecord, AgentPromptStore, AgentPromptStoreError};
use tessera_store::context::ensure_context_table;

fn ddb_endpoint() -> String {
    std::env::var("TEST_DYNAMODB_ENDPOINT_URL")
        .or_else(|_| std::env::var("TEST_SQS_ENDPOINT_URL"))
        .expect("TEST_DYNAMODB_ENDPOINT_URL or TEST_SQS_ENDPOINT_URL is required")
}

async fn ddb_client(endpoint: &str) -> Client {
    let cfg = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("test", "test", None, None, "t82"))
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
async fn agent_prompt_store_live_dynamodb_cas_agent_init_reset_and_delete() {
    let client = ddb_client(&ddb_endpoint()).await;
    let table = unique_table("agent-prompt");
    ensure_context_table(&client, &table)
        .await
        .expect("create context table");

    let keys = Keys::with_prefix(&format!(
        "t82-{}:",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    ));
    let store = AgentPromptStore::dynamodb(client.clone(), &table, keys.clone());

    // Synthetic rev-0 read on missing row.
    let missing = store.get("owner-1", "bot-a").await.unwrap();
    assert_eq!(missing, AgentPromptRecord::uninitialized());

    // Deliberate empty save from rev 0 sets status=set, origin=user, rev=1 and no TTL attribute.
    let empty_save = store
        .set_by_user("owner-1", "bot-a", "", 0, 1_000)
        .await
        .unwrap();
    assert_eq!(empty_save.status, AgentPromptStatus::Set);
    assert_eq!(empty_save.origin, Some(AgentPromptOrigin::User));
    assert_eq!(empty_save.body, "");
    assert_eq!(empty_save.revision, 1);
    assert_eq!(empty_save.updated_at_ms, 1_000);

    let raw = client
        .get_item()
        .table_name(&table)
        .key("pk", AttributeValue::S(keys.agent_prompt("owner-1")))
        .key("sk", AttributeValue::S("BOT#bot-a".into()))
        .consistent_read(true)
        .send()
        .await
        .unwrap()
        .item
        .expect("prompt item stored");
    assert!(
        !raw.contains_key("expires_at"),
        "agent prompt items must never carry a TTL attribute"
    );

    // CAS mismatch from rev 0 returns fresh current record (rev 1).
    let conflict = store
        .set_by_user("owner-1", "bot-a", "stale", 0, 1_001)
        .await
        .unwrap_err();
    assert!(matches!(conflict, AgentPromptStoreError::Conflict(cur) if cur == empty_save));

    // Lawful max-byte save succeeds from rev 1 -> rev 2.
    let max_body = "x".repeat(AGENT_PROMPT_MAX_BYTES);
    let saved_max = store
        .set_by_user("owner-1", "bot-a", &max_body, 1, 1_002)
        .await
        .unwrap();
    assert_eq!(saved_max.revision, 2);
    assert_eq!(saved_max.body.len(), AGENT_PROMPT_MAX_BYTES);

    // Exceeding max bytes fails validation before hitting DynamoDB.
    let too_large = "x".repeat(AGENT_PROMPT_MAX_BYTES + 1);
    assert!(matches!(
        store.set_by_user("owner-1", "bot-a", &too_large, 2, 1_003).await,
        Err(AgentPromptStoreError::TooLarge(n)) if n == AGENT_PROMPT_MAX_BYTES + 1
    ));

    // Agent write rejected while status=set.
    assert!(matches!(
        store.set_by_agent("owner-1", "bot-a", "auto", 1_004).await,
        Err(AgentPromptStoreError::AlreadyInitialized)
    ));

    // Reset updates in place (never deletes), clears origin/body, increments rev 2 -> 3.
    let reset = store.reset("owner-1", "bot-a", 2, 1_005).await.unwrap();
    assert_eq!(
        reset,
        AgentPromptRecord {
            status: AgentPromptStatus::Uninitialized,
            body: String::new(),
            origin: None,
            revision: 3,
            updated_at_ms: 1_005,
        }
    );

    // Verify item still exists in DynamoDB with origin removed and revision=3 (no ABA).
    let reset_raw = client
        .get_item()
        .table_name(&table)
        .key("pk", AttributeValue::S(keys.agent_prompt("owner-1")))
        .key("sk", AttributeValue::S("BOT#bot-a".into()))
        .consistent_read(true)
        .send()
        .await
        .unwrap()
        .item
        .expect("reset must update in place, not delete");
    assert!(!reset_raw.contains_key("origin"));
    assert_eq!(reset_raw.get("revision").unwrap().as_n().unwrap(), "3");

    // Stale reset CAS returns Conflict(rev 3).
    let reset_conflict = store.reset("owner-1", "bot-a", 2, 1_006).await.unwrap_err();
    assert!(matches!(reset_conflict, AgentPromptStoreError::Conflict(cur) if cur == reset));

    // Stale user write against rev 0 after reset is rejected (ABA prevented).
    let aba_conflict = store
        .set_by_user("owner-1", "bot-a", "aba", 0, 1_007)
        .await
        .unwrap_err();
    assert!(matches!(aba_conflict, AgentPromptStoreError::Conflict(cur) if cur == reset));

    // Agent write rejects blank/whitespace-only bodies.
    assert!(matches!(
        store
            .set_by_agent("owner-1", "bot-a", "  \t\n ", 1_008)
            .await,
        Err(AgentPromptStoreError::BlankBody)
    ));

    // Agent write succeeds when uninitialized, advancing rev 3 -> 4.
    let agent_after_reset = store
        .set_by_agent("owner-1", "bot-a", "Fresh agent prompt", 1_009)
        .await
        .unwrap();
    assert_eq!(
        agent_after_reset,
        AgentPromptRecord {
            status: AgentPromptStatus::Set,
            body: "Fresh agent prompt".into(),
            origin: Some(AgentPromptOrigin::Agent),
            revision: 4,
            updated_at_ms: 1_009,
        }
    );

    // Agent write on brand-new (missing) row initializes rev 0 -> 1.
    let agent_first = store
        .set_by_agent("owner-1", "bot-b", "First-touch prompt", 1_010)
        .await
        .unwrap();
    assert_eq!(agent_first.revision, 1);
    assert_eq!(agent_first.status, AgentPromptStatus::Set);
    assert_eq!(agent_first.origin, Some(AgentPromptOrigin::Agent));
    assert_eq!(agent_first.body, "First-touch prompt");

    // Reset on missing row with expected_revision=0 writes rev=1 uninitialized.
    let reset_missing = store.reset("owner-1", "bot-c", 0, 1_011).await.unwrap();
    assert_eq!(reset_missing.revision, 1);
    assert_eq!(reset_missing.status, AgentPromptStatus::Uninitialized);

    // Delete is idempotent and restores synthetic rev-0 read.
    store.delete("owner-1", "bot-a").await.unwrap();
    store.delete("owner-1", "bot-a").await.unwrap();
    assert_eq!(
        store.get("owner-1", "bot-a").await.unwrap(),
        AgentPromptRecord::uninitialized()
    );
}
