//! Durable per-Bot Agent prompt store backed by the shared DynamoDB context
//! table `(pk: S, sk: S)` with no TTL, plus a matching in-memory adapter.
//!
//! Item key:
//! - `pk = keys.agent_prompt(owner_id)` (`{prefix}agent-prompt:{owner_id}`)
//! - `sk = "BOT#{bot_id}"`
//!
//! Top-level attributes (`status`, `body`, `origin`, `revision`, `updated_at_ms`)
//! let conditional writes check `revision` and `status` directly without JSON
//! decoding. `reset` updates in place rather than deleting so monotonic revisions
//! prevent ABA races between concurrent readers, agents, and users.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::put_item::PutItemError;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::types::{AttributeValue, ReturnValue};
use serde::{Deserialize, Serialize};

use tessera_core::keys::Keys;
use tessera_core::types::{AGENT_PROMPT_MAX_BYTES, AgentPromptOrigin, AgentPromptStatus};

use crate::ddb::attr_s;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPromptRecord {
    pub status: AgentPromptStatus,
    pub body: String,
    pub origin: Option<AgentPromptOrigin>,
    pub revision: u64,
    pub updated_at_ms: u64,
}

impl AgentPromptRecord {
    pub fn uninitialized() -> Self {
        Self {
            status: AgentPromptStatus::Uninitialized,
            body: String::new(),
            origin: None,
            revision: 0,
            updated_at_ms: 0,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AgentPromptStoreError {
    #[error("agent prompt body exceeds {AGENT_PROMPT_MAX_BYTES} UTF-8 bytes ({0} bytes)")]
    TooLarge(usize),
    #[error("agent prompt body must not be blank or whitespace-only")]
    BlankBody,
    #[error("agent prompt revision conflict (current revision {})", .0.revision)]
    Conflict(AgentPromptRecord),
    #[error("agent prompt is already initialized")]
    AlreadyInitialized,
    #[error("agent prompt store invalid: {0}")]
    Invalid(String),
    #[error("agent prompt store unavailable: {0}")]
    Unavailable(String),
}

#[derive(Clone)]
enum Backend {
    Dynamo {
        client: DynamoClient,
        table_name: String,
    },
    Memory(Arc<Mutex<HashMap<(String, String), AgentPromptRecord>>>),
}

#[derive(Clone)]
pub struct AgentPromptStore {
    backend: Backend,
    keys: Keys,
}

impl AgentPromptStore {
    /// Production DynamoDB-backed store sharing `CONTEXT_TABLE` (no TTL).
    pub fn dynamodb(client: DynamoClient, table_name: impl Into<String>, keys: Keys) -> Self {
        Self {
            backend: Backend::Dynamo {
                client,
                table_name: table_name.into(),
            },
            keys,
        }
    }

    /// Thread-safe in-memory store with matching CAS and conditional-write semantics.
    pub fn memory(keys: Keys) -> Self {
        Self {
            backend: Backend::Memory(Arc::new(Mutex::new(HashMap::new()))),
            keys,
        }
    }

    pub fn pk(&self, owner_id: &str) -> String {
        self.keys.agent_prompt(owner_id)
    }

    pub fn sk(bot_id: &str) -> String {
        format!("BOT#{bot_id}")
    }

    /// Reads a Bot's Agent prompt; missing items return synthetic rev-0 `Uninitialized`.
    pub async fn get(
        &self,
        owner_id: &str,
        bot_id: &str,
    ) -> Result<AgentPromptRecord, AgentPromptStoreError> {
        let pk = self.pk(owner_id);
        let sk = Self::sk(bot_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("agent prompt memory lock");
                Ok(guard
                    .get(&(pk, sk))
                    .cloned()
                    .unwrap_or_else(AgentPromptRecord::uninitialized))
            }
            Backend::Dynamo { client, table_name } => {
                let out = client
                    .get_item()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .key("sk", AttributeValue::S(sk.clone()))
                    .consistent_read(true)
                    .send()
                    .await
                    .map_err(|e| AgentPromptStoreError::Unavailable(e.to_string()))?;
                match out.item {
                    Some(item) => decode_item(&item, &pk, &sk),
                    None => Ok(AgentPromptRecord::uninitialized()),
                }
            }
        }
    }

    /// Saves a user-authored prompt body with optimistic concurrency on `expected_revision`.
    /// Deliberate empty strings are permitted and keep `status = Set`.
    pub async fn set_by_user(
        &self,
        owner_id: &str,
        bot_id: &str,
        body: &str,
        expected_revision: u64,
        now_ms: u64,
    ) -> Result<AgentPromptRecord, AgentPromptStoreError> {
        validate_max_bytes(body)?;
        let next_revision = next_rev(expected_revision)?;
        let record = AgentPromptRecord {
            status: AgentPromptStatus::Set,
            body: body.to_owned(),
            origin: Some(AgentPromptOrigin::User),
            revision: next_revision,
            updated_at_ms: now_ms,
        };
        let pk = self.pk(owner_id);
        let sk = Self::sk(bot_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                let current = guard
                    .get(&(pk.clone(), sk.clone()))
                    .cloned()
                    .unwrap_or_else(AgentPromptRecord::uninitialized);
                if current.revision != expected_revision {
                    return Err(AgentPromptStoreError::Conflict(current));
                }
                guard.insert((pk, sk), record.clone());
                Ok(record)
            }
            Backend::Dynamo { client, table_name } => {
                let condition = if expected_revision == 0 {
                    "attribute_not_exists(pk) OR revision = :expected"
                } else {
                    "revision = :expected"
                };
                let res = client
                    .put_item()
                    .table_name(table_name)
                    .item("pk", AttributeValue::S(pk))
                    .item("sk", AttributeValue::S(sk))
                    .item("status", AttributeValue::S(record.status.as_str().into()))
                    .item("body", AttributeValue::S(record.body.clone()))
                    .item(
                        "origin",
                        AttributeValue::S(AgentPromptOrigin::User.as_str().into()),
                    )
                    .item("revision", AttributeValue::N(next_revision.to_string()))
                    .item("updated_at_ms", AttributeValue::N(now_ms.to_string()))
                    .condition_expression(condition)
                    .expression_attribute_values(
                        ":expected",
                        AttributeValue::N(expected_revision.to_string()),
                    )
                    .send()
                    .await;
                match res {
                    Ok(_) => Ok(record),
                    Err(err) if is_put_conditional_check_failed(&err) => {
                        let current = self.get(owner_id, bot_id).await?;
                        Err(AgentPromptStoreError::Conflict(current))
                    }
                    Err(err) => Err(AgentPromptStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }

    /// Writes an agent-generated prompt only when the record is missing or `Uninitialized`.
    pub async fn set_by_agent(
        &self,
        owner_id: &str,
        bot_id: &str,
        body: &str,
        now_ms: u64,
    ) -> Result<AgentPromptRecord, AgentPromptStoreError> {
        if body.trim().is_empty() {
            return Err(AgentPromptStoreError::BlankBody);
        }
        validate_max_bytes(body)?;
        let pk = self.pk(owner_id);
        let sk = Self::sk(bot_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                let current = guard
                    .get(&(pk.clone(), sk.clone()))
                    .cloned()
                    .unwrap_or_else(AgentPromptRecord::uninitialized);
                if current.status != AgentPromptStatus::Uninitialized {
                    return Err(AgentPromptStoreError::AlreadyInitialized);
                }
                let next_revision = next_rev(current.revision)?;
                let record = AgentPromptRecord {
                    status: AgentPromptStatus::Set,
                    body: body.to_owned(),
                    origin: Some(AgentPromptOrigin::Agent),
                    revision: next_revision,
                    updated_at_ms: now_ms,
                };
                guard.insert((pk, sk), record.clone());
                Ok(record)
            }
            Backend::Dynamo { client, table_name } => {
                let res = client
                    .update_item()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .key("sk", AttributeValue::S(sk.clone()))
                    .update_expression(
                        "SET #status = :set, body = :body, origin = :origin, \
                         updated_at_ms = :now, revision = if_not_exists(revision, :zero) + :one",
                    )
                    .condition_expression("attribute_not_exists(pk) OR #status = :uninitialized")
                    .expression_attribute_names("#status", "status")
                    .expression_attribute_values(
                        ":set",
                        AttributeValue::S(AgentPromptStatus::Set.as_str().into()),
                    )
                    .expression_attribute_values(
                        ":uninitialized",
                        AttributeValue::S(AgentPromptStatus::Uninitialized.as_str().into()),
                    )
                    .expression_attribute_values(":body", AttributeValue::S(body.to_owned()))
                    .expression_attribute_values(
                        ":origin",
                        AttributeValue::S(AgentPromptOrigin::Agent.as_str().into()),
                    )
                    .expression_attribute_values(":now", AttributeValue::N(now_ms.to_string()))
                    .expression_attribute_values(":zero", AttributeValue::N("0".into()))
                    .expression_attribute_values(":one", AttributeValue::N("1".into()))
                    .return_values(ReturnValue::AllNew)
                    .send()
                    .await;
                match res {
                    Ok(out) => {
                        let attrs = out.attributes.ok_or_else(|| {
                            AgentPromptStoreError::Invalid(format!(
                                "missing updated attributes for {pk}/{sk}"
                            ))
                        })?;
                        decode_item(&attrs, &pk, &sk)
                    }
                    Err(err) if is_update_conditional_check_failed(&err) => {
                        Err(AgentPromptStoreError::AlreadyInitialized)
                    }
                    Err(err) => Err(AgentPromptStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }

    /// Resets a Bot's Agent prompt to `Uninitialized` in place with revision CAS.
    /// Never deletes the item, avoiding ABA races against concurrent writers.
    pub async fn reset(
        &self,
        owner_id: &str,
        bot_id: &str,
        expected_revision: u64,
        now_ms: u64,
    ) -> Result<AgentPromptRecord, AgentPromptStoreError> {
        let next_revision = next_rev(expected_revision)?;
        let record = AgentPromptRecord {
            status: AgentPromptStatus::Uninitialized,
            body: String::new(),
            origin: None,
            revision: next_revision,
            updated_at_ms: now_ms,
        };
        let pk = self.pk(owner_id);
        let sk = Self::sk(bot_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                let current = guard
                    .get(&(pk.clone(), sk.clone()))
                    .cloned()
                    .unwrap_or_else(AgentPromptRecord::uninitialized);
                if current.revision != expected_revision {
                    return Err(AgentPromptStoreError::Conflict(current));
                }
                guard.insert((pk, sk), record.clone());
                Ok(record)
            }
            Backend::Dynamo { client, table_name } => {
                let condition = if expected_revision == 0 {
                    "attribute_not_exists(pk) OR revision = :expected"
                } else {
                    "revision = :expected"
                };
                let res = client
                    .update_item()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk))
                    .key("sk", AttributeValue::S(sk))
                    .update_expression(
                        "SET #status = :uninitialized, body = :empty, \
                         revision = :next_rev, updated_at_ms = :now REMOVE origin",
                    )
                    .condition_expression(condition)
                    .expression_attribute_names("#status", "status")
                    .expression_attribute_values(
                        ":uninitialized",
                        AttributeValue::S(AgentPromptStatus::Uninitialized.as_str().into()),
                    )
                    .expression_attribute_values(":empty", AttributeValue::S(String::new()))
                    .expression_attribute_values(
                        ":next_rev",
                        AttributeValue::N(next_revision.to_string()),
                    )
                    .expression_attribute_values(":now", AttributeValue::N(now_ms.to_string()))
                    .expression_attribute_values(
                        ":expected",
                        AttributeValue::N(expected_revision.to_string()),
                    )
                    .return_values(ReturnValue::AllNew)
                    .send()
                    .await;
                match res {
                    Ok(_) => Ok(record),
                    Err(err) if is_update_conditional_check_failed(&err) => {
                        let current = self.get(owner_id, bot_id).await?;
                        Err(AgentPromptStoreError::Conflict(current))
                    }
                    Err(err) => Err(AgentPromptStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }

    /// Deletes a Bot's Agent prompt row (idempotent when missing).
    pub async fn delete(&self, owner_id: &str, bot_id: &str) -> Result<(), AgentPromptStoreError> {
        let pk = self.pk(owner_id);
        let sk = Self::sk(bot_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                guard.remove(&(pk, sk));
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                client
                    .delete_item()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk))
                    .key("sk", AttributeValue::S(sk))
                    .send()
                    .await
                    .map_err(|e| AgentPromptStoreError::Unavailable(e.to_string()))?;
                Ok(())
            }
        }
    }
}

fn validate_max_bytes(body: &str) -> Result<(), AgentPromptStoreError> {
    if body.len() > AGENT_PROMPT_MAX_BYTES {
        return Err(AgentPromptStoreError::TooLarge(body.len()));
    }
    Ok(())
}

fn next_rev(current: u64) -> Result<u64, AgentPromptStoreError> {
    current
        .checked_add(1)
        .ok_or_else(|| AgentPromptStoreError::Invalid("agent prompt revision overflow".into()))
}

fn attr_n_u64(
    item: &HashMap<String, AttributeValue>,
    key: &str,
    pk: &str,
    sk: &str,
) -> Result<u64, AgentPromptStoreError> {
    let raw = item
        .get(key)
        .and_then(|v| v.as_n().ok())
        .ok_or_else(|| AgentPromptStoreError::Invalid(format!("missing {key} on {pk}/{sk}")))?;
    raw.parse::<u64>()
        .map_err(|e| AgentPromptStoreError::Invalid(format!("invalid {key} on {pk}/{sk}: {e}")))
}

fn decode_item(
    item: &HashMap<String, AttributeValue>,
    pk: &str,
    sk: &str,
) -> Result<AgentPromptRecord, AgentPromptStoreError> {
    let status_raw = attr_s(item, "status")
        .ok_or_else(|| AgentPromptStoreError::Invalid(format!("missing status on {pk}/{sk}")))?;
    let status = match status_raw {
        "uninitialized" => AgentPromptStatus::Uninitialized,
        "set" => AgentPromptStatus::Set,
        other => {
            return Err(AgentPromptStoreError::Invalid(format!(
                "unknown status '{other}' on {pk}/{sk}"
            )));
        }
    };
    let body = attr_s(item, "body")
        .ok_or_else(|| AgentPromptStoreError::Invalid(format!("missing body on {pk}/{sk}")))?
        .to_owned();
    let origin = match attr_s(item, "origin") {
        None => None,
        Some("agent") => Some(AgentPromptOrigin::Agent),
        Some("user") => Some(AgentPromptOrigin::User),
        Some(other) => {
            return Err(AgentPromptStoreError::Invalid(format!(
                "unknown origin '{other}' on {pk}/{sk}"
            )));
        }
    };
    let revision = attr_n_u64(item, "revision", pk, sk)?;
    let updated_at_ms = attr_n_u64(item, "updated_at_ms", pk, sk)?;
    Ok(AgentPromptRecord {
        status,
        body,
        origin,
        revision,
        updated_at_ms,
    })
}

fn is_put_conditional_check_failed(err: &SdkError<PutItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(service_err.err(), PutItemError::ConditionalCheckFailedException(_))
    )
}

fn is_update_conditional_check_failed(err: &SdkError<UpdateItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(service_err.err(), UpdateItemError::ConditionalCheckFailedException(_))
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_store_covers_synthetic_read_cas_agent_init_reset_and_delete() {
        let store = AgentPromptStore::memory(Keys::with_prefix("t82:"));

        let initial = store.get("owner-a", "bot-1").await.unwrap();
        assert_eq!(initial, AgentPromptRecord::uninitialized());

        let exact_cap = "a".repeat(AGENT_PROMPT_MAX_BYTES);
        let saved = store
            .set_by_user("owner-a", "bot-1", &exact_cap, 0, 100)
            .await
            .unwrap();
        assert_eq!(saved.status, AgentPromptStatus::Set);
        assert_eq!(saved.origin, Some(AgentPromptOrigin::User));
        assert_eq!(saved.revision, 1);
        assert_eq!(saved.updated_at_ms, 100);
        assert_eq!(saved.body.len(), AGENT_PROMPT_MAX_BYTES);

        let too_large = "a".repeat(AGENT_PROMPT_MAX_BYTES + 1);
        assert!(matches!(
            store
                .set_by_user("owner-a", "bot-1", &too_large, 1, 101)
                .await,
            Err(AgentPromptStoreError::TooLarge(n)) if n == AGENT_PROMPT_MAX_BYTES + 1
        ));

        let conflict = store
            .set_by_user("owner-a", "bot-1", "stale", 0, 102)
            .await
            .unwrap_err();
        assert!(matches!(conflict, AgentPromptStoreError::Conflict(cur) if cur == saved));

        let blank = store
            .set_by_user("owner-a", "bot-1", "", 1, 103)
            .await
            .unwrap();
        assert_eq!(blank.status, AgentPromptStatus::Set);
        assert_eq!(blank.origin, Some(AgentPromptOrigin::User));
        assert_eq!(blank.body, "");
        assert_eq!(blank.revision, 2);

        assert!(matches!(
            store.set_by_agent("owner-a", "bot-1", "auto", 104).await,
            Err(AgentPromptStoreError::AlreadyInitialized)
        ));

        let reset = store.reset("owner-a", "bot-1", 2, 105).await.unwrap();
        assert_eq!(
            reset,
            AgentPromptRecord {
                status: AgentPromptStatus::Uninitialized,
                body: String::new(),
                origin: None,
                revision: 3,
                updated_at_ms: 105,
            }
        );

        let reset_conflict = store.reset("owner-a", "bot-1", 2, 106).await.unwrap_err();
        assert!(matches!(reset_conflict, AgentPromptStoreError::Conflict(cur) if cur == reset));

        assert!(matches!(
            store.set_by_agent("owner-a", "bot-1", "   \n", 107).await,
            Err(AgentPromptStoreError::BlankBody)
        ));

        let agent_set = store
            .set_by_agent("owner-a", "bot-1", "Generated prompt", 108)
            .await
            .unwrap();
        assert_eq!(agent_set.status, AgentPromptStatus::Set);
        assert_eq!(agent_set.origin, Some(AgentPromptOrigin::Agent));
        assert_eq!(agent_set.body, "Generated prompt");
        assert_eq!(agent_set.revision, 4);

        store.delete("owner-a", "bot-1").await.unwrap();
        store.delete("owner-a", "bot-1").await.unwrap();
        assert_eq!(
            store.get("owner-a", "bot-1").await.unwrap(),
            AgentPromptRecord::uninitialized()
        );
    }

    #[test]
    fn status_and_origin_serialize_lowercase() {
        assert_eq!(
            serde_json::to_string(&AgentPromptStatus::Uninitialized).unwrap(),
            "\"uninitialized\""
        );
        assert_eq!(
            serde_json::to_string(&AgentPromptStatus::Set).unwrap(),
            "\"set\""
        );
        assert_eq!(
            serde_json::to_string(&AgentPromptOrigin::Agent).unwrap(),
            "\"agent\""
        );
        assert_eq!(
            serde_json::to_string(&AgentPromptOrigin::User).unwrap(),
            "\"user\""
        );
    }
}
