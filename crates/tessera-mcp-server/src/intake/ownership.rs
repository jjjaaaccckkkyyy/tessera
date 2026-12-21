//! Shared generation ownership bindings (`generation#<sha256>`) used by the
//! MCP caller gateway and all-in-one daemon.

use std::collections::HashMap;
use std::sync::Mutex;

use aws_sdk_dynamodb::{Client, types::AttributeValue};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Binding {
    subject: String,
    client: String,
    agent: String,
}

pub enum Owners {
    Dynamo { db: Client, table: String },
    Memory(Mutex<HashMap<String, String>>),
}

impl Owners {
    pub fn dynamodb(db: Client, table: String) -> Self {
        Self::Dynamo { db, table }
    }

    pub fn memory() -> Self {
        Self::Memory(Mutex::new(HashMap::new()))
    }

    // Opaque generation IDs can exceed DynamoDB's partition key limit.
    fn generation_key(generation_id: &str) -> String {
        format!(
            "generation#{}",
            hex::encode(Sha256::digest(generation_id.as_bytes()))
        )
    }

    pub async fn owns_generation(
        &self,
        subject: &str,
        client: &str,
        generation_id: &str,
    ) -> anyhow::Result<bool> {
        let allowed = self
            .get(Self::generation_key(generation_id))
            .await?
            .is_some_and(|b| b.subject == subject && b.client == client);
        log::debug!(
            subject,
            client_id = client,
            generation_id,
            allowed;
            "owner generation check"
        );
        Ok(allowed)
    }

    pub async fn bind_generation(
        &self,
        subject: &str,
        client: &str,
        agent: &str,
        generation_id: &str,
    ) -> anyhow::Result<bool> {
        let bound = self
            .reserve(
                Self::generation_key(generation_id),
                Binding {
                    subject: subject.into(),
                    client: client.into(),
                    agent: agent.into(),
                },
            )
            .await?;
        log::debug!(
            subject,
            client_id = client,
            agent_id = agent,
            generation_id,
            bound;
            "owner generation bind"
        );
        Ok(bound)
    }

    async fn get(&self, key: String) -> anyhow::Result<Option<Binding>> {
        let value = match self {
            Self::Memory(entries) => entries.lock().expect("owner map").get(&key).cloned(),
            Self::Dynamo { db, table } => {
                let response = db
                    .get_item()
                    .table_name(table)
                    .consistent_read(true)
                    .key("pk", AttributeValue::S(key))
                    .send()
                    .await?;
                response
                    .item
                    .and_then(|row| row.get("binding")?.as_s().ok().cloned())
            }
        };
        Ok(value.map(|v| serde_json::from_str(&v)).transpose()?)
    }

    // Reserve before the queue write. If the producer times out after SQS
    // accepts, only the same owner and agent may retry the generation ID.
    async fn reserve(&self, key: String, binding: Binding) -> anyhow::Result<bool> {
        let value = serde_json::to_string(&binding)?;
        match self {
            Self::Memory(entries) => {
                let mut entries = entries.lock().expect("owner map");
                Ok(*entries.entry(key).or_insert_with(|| value.clone()) == value)
            }
            Self::Dynamo { db, table } => {
                let result = db
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(key))
                    .item("binding", AttributeValue::S(value.clone()))
                    .condition_expression("attribute_not_exists(pk) OR #b = :binding")
                    .expression_attribute_names("#b", "binding")
                    .expression_attribute_values(":binding", AttributeValue::S(value))
                    .send()
                    .await;
                match result {
                    Ok(_) => Ok(true),
                    Err(e)
                        if e.as_service_error()
                            .is_some_and(|e| e.is_conditional_check_failed_exception()) =>
                    {
                        Ok(false)
                    }
                    Err(e) => Err(e.into()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bind_and_owns_generation_enforces_subject_and_client_with_hashed_key() {
        let owners = Owners::memory();

        assert!(
            owners
                .bind_generation("sub-1", "client-a", "agent-1", "gen-1")
                .await
                .unwrap()
        );
        // Same owner + agent + generation_id is idempotent.
        assert!(
            owners
                .bind_generation("sub-1", "client-a", "agent-1", "gen-1")
                .await
                .unwrap()
        );
        // Different subject, client, or agent cannot claim the generation.
        assert!(
            !owners
                .bind_generation("sub-2", "client-a", "agent-2", "gen-1")
                .await
                .unwrap()
        );
        assert!(
            !owners
                .bind_generation("sub-1", "client-b", "agent-1", "gen-1")
                .await
                .unwrap()
        );
        assert!(
            !owners
                .bind_generation("sub-1", "client-a", "agent-2", "gen-1")
                .await
                .unwrap()
        );

        assert!(
            owners
                .owns_generation("sub-1", "client-a", "gen-1")
                .await
                .unwrap()
        );
        assert!(
            !owners
                .owns_generation("sub-2", "client-a", "gen-1")
                .await
                .unwrap()
        );
        assert!(
            !owners
                .owns_generation("sub-1", "client-b", "gen-1")
                .await
                .unwrap()
        );

        let Owners::Memory(map) = &owners else {
            unreachable!()
        };
        let keys: Vec<String> = map.lock().unwrap().keys().cloned().collect();
        assert_eq!(keys.len(), 1);
        assert!(
            keys[0].starts_with("generation#") && keys[0].len() == "generation#".len() + 64,
            "unexpected key format: {}",
            keys[0]
        );
    }
}
