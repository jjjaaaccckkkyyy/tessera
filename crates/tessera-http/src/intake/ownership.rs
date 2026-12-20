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

    // Agent and message IDs have separate namespaces. Message IDs are opaque
    // and can exceed DynamoDB's partition key limit.
    fn message_key(message: &str) -> String {
        format!(
            "message#{}",
            hex::encode(Sha256::digest(message.as_bytes()))
        )
    }

    pub async fn create_agent(&self, subject: &str, client: &str) -> anyhow::Result<String> {
        let agent = uuid::Uuid::new_v4().to_string();
        let binding = Binding {
            subject: subject.into(),
            client: client.into(),
            agent: agent.clone(),
        };
        anyhow::ensure!(
            self.reserve(format!("agent#{agent}"), binding).await?,
            "agent ID collision"
        );
        log::debug!(subject, client_id = client, agent_id:% = agent; "owner agent created");
        Ok(agent)
    }

    pub async fn owns_agent(
        &self,
        subject: &str,
        client: &str,
        agent: &str,
    ) -> anyhow::Result<bool> {
        if agent.len() > tessera_core::envelope::AGENT_ID_MAX {
            return Ok(false);
        }
        let allowed = self
            .get(format!("agent#{agent}"))
            .await?
            .is_some_and(|b| b.subject == subject && b.client == client && b.agent == agent);
        log::debug!(
            subject,
            client_id = client,
            agent_id = agent,
            allowed;
            "owner agent check"
        );
        Ok(allowed)
    }

    pub async fn owns_message(
        &self,
        subject: &str,
        client: &str,
        message: &str,
    ) -> anyhow::Result<bool> {
        let allowed = self
            .get(Self::message_key(message))
            .await?
            .is_some_and(|b| b.subject == subject && b.client == client);
        log::debug!(
            subject,
            client_id = client,
            message_id = message,
            allowed;
            "owner message check"
        );
        Ok(allowed)
    }

    pub async fn bind_message(
        &self,
        subject: &str,
        client: &str,
        agent: &str,
        message: &str,
    ) -> anyhow::Result<bool> {
        let bound = self
            .reserve(
                Self::message_key(message),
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
            message_id = message,
            bound;
            "owner message bind"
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
    // accepts, only the same owner and agent may retry the message ID.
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
