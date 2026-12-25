//! Durable per-Bot Agent prompt store backed by the shared DynamoDB context
//! table `(pk: S, sk: S)` with no TTL, plus a matching in-memory adapter.
//!
//! Item key:
//! - `pk = keys.agent_prompt(owner_id)` (`{prefix}agent-prompt:{owner_id}`)
//! - `sk = "AGENT#{agent_id}"`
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
use tessera_core::types::{
    AGENT_PROMPT_MAX_BYTES, AgentPromptOrigin, AgentPromptStatus, PROMPT_GENERATION_STALE_MS,
    PROMPT_GUIDANCE_MAX_BYTES, PromptGenerationState,
};

use crate::ddb::attr_s;

const LAST_GENERATION_ERROR_MAX_BYTES: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPromptRecord {
    pub status: AgentPromptStatus,
    pub body: String,
    pub origin: Option<AgentPromptOrigin>,
    pub revision: u64,
    pub updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_generation: Option<PromptGenerationState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_generation_error: Option<String>,
}

impl AgentPromptRecord {
    pub fn uninitialized() -> Self {
        Self {
            status: AgentPromptStatus::Uninitialized,
            body: String::new(),
            origin: None,
            revision: 0,
            updated_at_ms: 0,
            pending_generation: None,
            last_generation_error: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AgentPromptStoreError {
    #[error("agent prompt body exceeds {AGENT_PROMPT_MAX_BYTES} UTF-8 bytes ({0} bytes)")]
    TooLarge(usize),
    #[error("agent prompt guidance exceeds {PROMPT_GUIDANCE_MAX_BYTES} UTF-8 bytes ({0} bytes)")]
    GuidanceTooLarge(usize),
    #[error("agent prompt body must not be blank or whitespace-only")]
    BlankBody,
    #[error("agent prompt revision conflict (current revision {})", .0.revision)]
    Conflict(Box<AgentPromptRecord>),
    #[error("agent prompt is already initialized")]
    AlreadyInitialized,
    #[error("agent prompt generation is already in progress")]
    GenerationInProgress(Box<AgentPromptRecord>),
    #[error("agent prompt generation was superseded by a newer update")]
    GenerationSuperseded,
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

    pub fn sk(agent_id: &str) -> String {
        format!("AGENT#{agent_id}")
    }

    /// Reads a Bot's Agent prompt; missing items return synthetic rev-0 `Uninitialized`.
    pub async fn get(
        &self,
        owner_id: &str,
        agent_id: &str,
    ) -> Result<AgentPromptRecord, AgentPromptStoreError> {
        let pk = self.pk(owner_id);
        let sk = Self::sk(agent_id);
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
        agent_id: &str,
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
            pending_generation: None,
            last_generation_error: None,
        };
        let pk = self.pk(owner_id);
        let sk = Self::sk(agent_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                let current = guard
                    .get(&(pk.clone(), sk.clone()))
                    .cloned()
                    .unwrap_or_else(AgentPromptRecord::uninitialized);
                if current.revision != expected_revision {
                    return Err(AgentPromptStoreError::Conflict(Box::new(current)));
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
                        let current = self.get(owner_id, agent_id).await?;
                        Err(AgentPromptStoreError::Conflict(Box::new(current)))
                    }
                    Err(err) => Err(AgentPromptStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }

    /// Writes an agent-generated prompt only when the record is missing or `Uninitialized`
    /// and no non-stale background generation is active.
    pub async fn set_by_agent(
        &self,
        owner_id: &str,
        agent_id: &str,
        body: &str,
        now_ms: u64,
    ) -> Result<AgentPromptRecord, AgentPromptStoreError> {
        if body.trim().is_empty() {
            return Err(AgentPromptStoreError::BlankBody);
        }
        validate_max_bytes(body)?;
        let stale_cutoff = now_ms.saturating_sub(PROMPT_GENERATION_STALE_MS);
        let pk = self.pk(owner_id);
        let sk = Self::sk(agent_id);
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
                if is_fresh_pending(&current, stale_cutoff) {
                    return Err(AgentPromptStoreError::GenerationInProgress(Box::new(
                        current,
                    )));
                }
                let next_revision = next_rev(current.revision)?;
                let record = AgentPromptRecord {
                    status: AgentPromptStatus::Set,
                    body: body.to_owned(),
                    origin: Some(AgentPromptOrigin::Agent),
                    revision: next_revision,
                    updated_at_ms: now_ms,
                    pending_generation: None,
                    last_generation_error: None,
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
                         updated_at_ms = :now, revision = if_not_exists(revision, :zero) + :one \
                         REMOVE pending_generation_id, pending_started_at_ms, pending_guidance, last_generation_error",
                    )
                    .condition_expression(
                        "(attribute_not_exists(pk) OR #status = :uninitialized) AND \
                         (attribute_not_exists(pending_generation_id) OR pending_started_at_ms <= :stale_cutoff)",
                    )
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
                    .expression_attribute_values(
                        ":stale_cutoff",
                        AttributeValue::N(stale_cutoff.to_string()),
                    )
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
                        let current = self.get(owner_id, agent_id).await?;
                        if current.status != AgentPromptStatus::Uninitialized {
                            Err(AgentPromptStoreError::AlreadyInitialized)
                        } else if is_fresh_pending(&current, stale_cutoff) {
                            Err(AgentPromptStoreError::GenerationInProgress(Box::new(
                                current,
                            )))
                        } else {
                            Err(AgentPromptStoreError::Conflict(Box::new(current)))
                        }
                    }
                    Err(err) => Err(AgentPromptStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }

    /// Claims a background prompt-generation slot if `expected_revision` matches
    /// and no non-stale generation is currently active.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_generation(
        &self,
        owner_id: &str,
        agent_id: &str,
        expected_revision: u64,
        generation_id: &str,
        guidance: Option<&str>,
        now_ms: u64,
        stale_after_ms: u64,
    ) -> Result<AgentPromptRecord, AgentPromptStoreError> {
        let guidance = normalize_guidance(guidance)?;
        let stale_cutoff = now_ms.saturating_sub(stale_after_ms);
        let pending = PromptGenerationState {
            generation_id: generation_id.to_owned(),
            started_at_ms: now_ms,
            guidance: guidance.clone(),
        };
        let pk = self.pk(owner_id);
        let sk = Self::sk(agent_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                let mut current = guard
                    .get(&(pk.clone(), sk.clone()))
                    .cloned()
                    .unwrap_or_else(AgentPromptRecord::uninitialized);
                if current.revision != expected_revision {
                    return Err(AgentPromptStoreError::Conflict(Box::new(current)));
                }
                if is_fresh_pending(&current, stale_cutoff) {
                    return Err(AgentPromptStoreError::GenerationInProgress(Box::new(
                        current,
                    )));
                }
                current.pending_generation = Some(pending);
                current.last_generation_error = None;
                guard.insert((pk, sk), current.clone());
                Ok(current)
            }
            Backend::Dynamo { client, table_name } => {
                let condition = if expected_revision == 0 {
                    "attribute_not_exists(pk) OR (revision = :expected AND \
                     (attribute_not_exists(pending_generation_id) OR pending_started_at_ms <= :stale_cutoff))"
                } else {
                    "revision = :expected AND \
                     (attribute_not_exists(pending_generation_id) OR pending_started_at_ms <= :stale_cutoff)"
                };
                let update_expr = if guidance.is_some() {
                    "SET #status = if_not_exists(#status, :uninitialized), \
                     body = if_not_exists(body, :empty), \
                     revision = if_not_exists(revision, :zero), \
                     updated_at_ms = if_not_exists(updated_at_ms, :zero), \
                     pending_generation_id = :gen_id, \
                     pending_started_at_ms = :now, \
                     pending_guidance = :guidance \
                     REMOVE last_generation_error"
                } else {
                    "SET #status = if_not_exists(#status, :uninitialized), \
                     body = if_not_exists(body, :empty), \
                     revision = if_not_exists(revision, :zero), \
                     updated_at_ms = if_not_exists(updated_at_ms, :zero), \
                     pending_generation_id = :gen_id, \
                     pending_started_at_ms = :now \
                     REMOVE pending_guidance, last_generation_error"
                };
                let mut req = client
                    .update_item()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .key("sk", AttributeValue::S(sk.clone()))
                    .update_expression(update_expr)
                    .condition_expression(condition)
                    .expression_attribute_names("#status", "status")
                    .expression_attribute_values(
                        ":uninitialized",
                        AttributeValue::S(AgentPromptStatus::Uninitialized.as_str().into()),
                    )
                    .expression_attribute_values(":empty", AttributeValue::S(String::new()))
                    .expression_attribute_values(":zero", AttributeValue::N("0".into()))
                    .expression_attribute_values(
                        ":expected",
                        AttributeValue::N(expected_revision.to_string()),
                    )
                    .expression_attribute_values(
                        ":stale_cutoff",
                        AttributeValue::N(stale_cutoff.to_string()),
                    )
                    .expression_attribute_values(
                        ":gen_id",
                        AttributeValue::S(generation_id.to_owned()),
                    )
                    .expression_attribute_values(":now", AttributeValue::N(now_ms.to_string()))
                    .return_values(ReturnValue::AllNew);
                if let Some(g) = guidance {
                    req = req.expression_attribute_values(":guidance", AttributeValue::S(g));
                }
                match req.send().await {
                    Ok(out) => {
                        let attrs = out.attributes.ok_or_else(|| {
                            AgentPromptStoreError::Invalid(format!(
                                "missing updated attributes for {pk}/{sk}"
                            ))
                        })?;
                        decode_item(&attrs, &pk, &sk)
                    }
                    Err(err) if is_update_conditional_check_failed(&err) => {
                        let current = self.get(owner_id, agent_id).await?;
                        if current.revision != expected_revision {
                            Err(AgentPromptStoreError::Conflict(Box::new(current)))
                        } else if is_fresh_pending(&current, stale_cutoff) {
                            Err(AgentPromptStoreError::GenerationInProgress(Box::new(
                                current,
                            )))
                        } else {
                            Err(AgentPromptStoreError::Conflict(Box::new(current)))
                        }
                    }
                    Err(err) => Err(AgentPromptStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }

    /// Commits a background-generated prompt body only when the existing item still
    /// holds `generation_id`. Never resurrects deleted bots.
    pub async fn commit_generated(
        &self,
        owner_id: &str,
        agent_id: &str,
        generation_id: &str,
        body: &str,
        now_ms: u64,
    ) -> Result<AgentPromptRecord, AgentPromptStoreError> {
        if body.trim().is_empty() {
            return Err(AgentPromptStoreError::BlankBody);
        }
        validate_max_bytes(body)?;
        let pk = self.pk(owner_id);
        let sk = Self::sk(agent_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                let Some(current) = guard.get_mut(&(pk, sk)) else {
                    return Err(AgentPromptStoreError::GenerationSuperseded);
                };
                if current
                    .pending_generation
                    .as_ref()
                    .map(|p| p.generation_id.as_str())
                    != Some(generation_id)
                {
                    return Err(AgentPromptStoreError::GenerationSuperseded);
                }
                let next_revision = next_rev(current.revision)?;
                current.status = AgentPromptStatus::Set;
                current.body = body.to_owned();
                current.origin = Some(AgentPromptOrigin::Agent);
                current.revision = next_revision;
                current.updated_at_ms = now_ms;
                current.pending_generation = None;
                current.last_generation_error = None;
                Ok(current.clone())
            }
            Backend::Dynamo { client, table_name } => {
                let res = client
                    .update_item()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .key("sk", AttributeValue::S(sk.clone()))
                    .update_expression(
                        "SET #status = :set, body = :body, origin = :origin, \
                         revision = revision + :one, updated_at_ms = :now \
                         REMOVE pending_generation_id, pending_started_at_ms, pending_guidance, last_generation_error",
                    )
                    .condition_expression(
                        "attribute_exists(pk) AND pending_generation_id = :gen_id",
                    )
                    .expression_attribute_names("#status", "status")
                    .expression_attribute_values(
                        ":set",
                        AttributeValue::S(AgentPromptStatus::Set.as_str().into()),
                    )
                    .expression_attribute_values(":body", AttributeValue::S(body.to_owned()))
                    .expression_attribute_values(
                        ":origin",
                        AttributeValue::S(AgentPromptOrigin::Agent.as_str().into()),
                    )
                    .expression_attribute_values(":one", AttributeValue::N("1".into()))
                    .expression_attribute_values(":now", AttributeValue::N(now_ms.to_string()))
                    .expression_attribute_values(
                        ":gen_id",
                        AttributeValue::S(generation_id.to_owned()),
                    )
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
                        Err(AgentPromptStoreError::GenerationSuperseded)
                    }
                    Err(err) => Err(AgentPromptStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }

    /// Clears a failed background generation claim and records a UTF-8-truncated error
    /// message when the item still holds `generation_id`.
    pub async fn clear_generation_failed(
        &self,
        owner_id: &str,
        agent_id: &str,
        generation_id: &str,
        error: &str,
        _now_ms: u64,
    ) -> Result<Option<AgentPromptRecord>, AgentPromptStoreError> {
        let truncated = truncate_utf8_bytes(error, LAST_GENERATION_ERROR_MAX_BYTES).to_owned();
        let pk = self.pk(owner_id);
        let sk = Self::sk(agent_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                let Some(current) = guard.get_mut(&(pk, sk)) else {
                    return Ok(None);
                };
                if current
                    .pending_generation
                    .as_ref()
                    .map(|p| p.generation_id.as_str())
                    != Some(generation_id)
                {
                    return Ok(None);
                }
                current.pending_generation = None;
                current.last_generation_error = Some(truncated);
                Ok(Some(current.clone()))
            }
            Backend::Dynamo { client, table_name } => {
                let res = client
                    .update_item()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .key("sk", AttributeValue::S(sk.clone()))
                    .update_expression(
                        "SET last_generation_error = :err \
                         REMOVE pending_generation_id, pending_started_at_ms, pending_guidance",
                    )
                    .condition_expression(
                        "attribute_exists(pk) AND pending_generation_id = :gen_id",
                    )
                    .expression_attribute_values(":err", AttributeValue::S(truncated))
                    .expression_attribute_values(
                        ":gen_id",
                        AttributeValue::S(generation_id.to_owned()),
                    )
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
                        decode_item(&attrs, &pk, &sk).map(Some)
                    }
                    Err(err) if is_update_conditional_check_failed(&err) => Ok(None),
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
        agent_id: &str,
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
            pending_generation: None,
            last_generation_error: None,
        };
        let pk = self.pk(owner_id);
        let sk = Self::sk(agent_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("agent prompt memory lock");
                let current = guard
                    .get(&(pk.clone(), sk.clone()))
                    .cloned()
                    .unwrap_or_else(AgentPromptRecord::uninitialized);
                if current.revision != expected_revision {
                    return Err(AgentPromptStoreError::Conflict(Box::new(current)));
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
                         revision = :next_rev, updated_at_ms = :now \
                         REMOVE origin, pending_generation_id, pending_started_at_ms, pending_guidance, last_generation_error",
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
                        let current = self.get(owner_id, agent_id).await?;
                        Err(AgentPromptStoreError::Conflict(Box::new(current)))
                    }
                    Err(err) => Err(AgentPromptStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }

    /// Deletes a Bot's Agent prompt row (idempotent when missing).
    pub async fn delete(
        &self,
        owner_id: &str,
        agent_id: &str,
    ) -> Result<(), AgentPromptStoreError> {
        let pk = self.pk(owner_id);
        let sk = Self::sk(agent_id);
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

fn normalize_guidance(guidance: Option<&str>) -> Result<Option<String>, AgentPromptStoreError> {
    let Some(raw) = guidance else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > PROMPT_GUIDANCE_MAX_BYTES {
        return Err(AgentPromptStoreError::GuidanceTooLarge(trimmed.len()));
    }
    Ok(Some(trimmed.to_owned()))
}

fn is_fresh_pending(record: &AgentPromptRecord, stale_cutoff: u64) -> bool {
    record
        .pending_generation
        .as_ref()
        .is_some_and(|pending| pending.started_at_ms > stale_cutoff)
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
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
    let pending_generation = match attr_s(item, "pending_generation_id") {
        None => None,
        Some(generation_id) => Some(PromptGenerationState {
            generation_id: generation_id.to_owned(),
            started_at_ms: attr_n_u64(item, "pending_started_at_ms", pk, sk)?,
            guidance: attr_s(item, "pending_guidance").map(str::to_owned),
        }),
    };
    let last_generation_error = attr_s(item, "last_generation_error").map(str::to_owned);
    Ok(AgentPromptRecord {
        status,
        body,
        origin,
        revision,
        updated_at_ms,
        pending_generation,
        last_generation_error,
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
        assert!(matches!(conflict, AgentPromptStoreError::Conflict(cur) if *cur == saved));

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
                pending_generation: None,
                last_generation_error: None,
            }
        );

        let reset_conflict = store.reset("owner-a", "bot-1", 2, 106).await.unwrap_err();
        assert!(matches!(reset_conflict, AgentPromptStoreError::Conflict(cur) if *cur == reset));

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

    #[tokio::test]
    async fn start_generation_and_commit_generated_enforce_cas_staleness_and_no_resurrection() {
        let store = AgentPromptStore::memory(Keys::with_prefix("t-gen:"));
        let stale_ms = PROMPT_GENERATION_STALE_MS;

        let started_missing = store
            .start_generation(
                "owner-a",
                "bot-0",
                0,
                "gen-0",
                Some("  concise tone  "),
                1_000_000,
                stale_ms,
            )
            .await
            .unwrap();
        assert_eq!(started_missing.status, AgentPromptStatus::Uninitialized);
        assert_eq!(started_missing.body, "");
        assert_eq!(started_missing.origin, None);
        assert_eq!(started_missing.revision, 0);
        assert_eq!(started_missing.updated_at_ms, 0);
        assert_eq!(
            started_missing.pending_generation,
            Some(PromptGenerationState {
                generation_id: "gen-0".into(),
                started_at_ms: 1_000_000,
                guidance: Some("concise tone".into()),
            })
        );

        let too_long_guidance = "g".repeat(PROMPT_GUIDANCE_MAX_BYTES + 1);
        assert!(matches!(
            store
                .start_generation(
                    "owner-a",
                    "bot-g",
                    0,
                    "gen-g",
                    Some(&too_long_guidance),
                    1_000_000,
                    stale_ms,
                )
                .await,
            Err(AgentPromptStoreError::GuidanceTooLarge(n)) if n == PROMPT_GUIDANCE_MAX_BYTES + 1
        ));

        let exact_guidance = "g".repeat(PROMPT_GUIDANCE_MAX_BYTES);
        let exact = store
            .start_generation(
                "owner-a",
                "bot-g",
                0,
                "gen-g",
                Some(&exact_guidance),
                1_000_000,
                stale_ms,
            )
            .await
            .unwrap();
        assert_eq!(
            exact.pending_generation.unwrap().guidance.as_deref(),
            Some(exact_guidance.as_str())
        );

        let blank_guidance = store
            .start_generation(
                "owner-a",
                "bot-blank",
                0,
                "gen-b",
                Some("   \n\t "),
                1_000_000,
                stale_ms,
            )
            .await
            .unwrap();
        assert_eq!(blank_guidance.pending_generation.unwrap().guidance, None);

        let saved = store
            .set_by_user("owner-a", "bot-1", "Original body", 0, 1_000_000)
            .await
            .unwrap();
        let conflict = store
            .start_generation("owner-a", "bot-1", 0, "gen-bad", None, 1_000_001, stale_ms)
            .await
            .unwrap_err();
        assert!(matches!(conflict, AgentPromptStoreError::Conflict(cur) if *cur == saved));

        let started = store
            .start_generation(
                "owner-a",
                "bot-1",
                1,
                "gen-1",
                Some("focus on SQL"),
                1_000_010,
                stale_ms,
            )
            .await
            .unwrap();
        assert_eq!(started.status, AgentPromptStatus::Set);
        assert_eq!(started.body, "Original body");
        assert_eq!(started.origin, Some(AgentPromptOrigin::User));
        assert_eq!(started.revision, 1);
        assert_eq!(started.updated_at_ms, 1_000_000);

        let in_progress = store
            .start_generation(
                "owner-a",
                "bot-1",
                1,
                "gen-2",
                None,
                1_000_010 + stale_ms - 1,
                stale_ms,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(in_progress, AgentPromptStoreError::GenerationInProgress(cur) if *cur == started)
        );

        let taken_over = store
            .start_generation(
                "owner-a",
                "bot-1",
                1,
                "gen-2",
                None,
                1_000_010 + stale_ms,
                stale_ms,
            )
            .await
            .unwrap();
        assert_eq!(
            taken_over.pending_generation,
            Some(PromptGenerationState {
                generation_id: "gen-2".into(),
                started_at_ms: 1_000_010 + stale_ms,
                guidance: None,
            })
        );

        assert!(matches!(
            store
                .commit_generated("owner-a", "bot-1", "gen-1", "stale body", 1_400_000)
                .await,
            Err(AgentPromptStoreError::GenerationSuperseded)
        ));

        let committed = store
            .commit_generated("owner-a", "bot-1", "gen-2", "New agent body", 1_400_000)
            .await
            .unwrap();
        assert_eq!(committed.status, AgentPromptStatus::Set);
        assert_eq!(committed.body, "New agent body");
        assert_eq!(committed.origin, Some(AgentPromptOrigin::Agent));
        assert_eq!(committed.revision, 2);
        assert_eq!(committed.updated_at_ms, 1_400_000);
        assert_eq!(committed.pending_generation, None);
        assert_eq!(committed.last_generation_error, None);

        store
            .start_generation("owner-a", "bot-1", 2, "gen-del", None, 1_500_000, stale_ms)
            .await
            .unwrap();
        store.delete("owner-a", "bot-1").await.unwrap();
        assert!(matches!(
            store
                .commit_generated("owner-a", "bot-1", "gen-del", "ghost", 1_500_001)
                .await,
            Err(AgentPromptStoreError::GenerationSuperseded)
        ));
        assert_eq!(
            store.get("owner-a", "bot-1").await.unwrap(),
            AgentPromptRecord::uninitialized()
        );
    }

    #[tokio::test]
    async fn clear_failed_truncates_utf8_and_user_reset_and_agent_respect_pending_state() {
        let store = AgentPromptStore::memory(Keys::with_prefix("t-fail:"));
        let stale_ms = PROMPT_GENERATION_STALE_MS;

        store
            .set_by_user("owner-a", "bot-1", "Keep me", 0, 1_000_000)
            .await
            .unwrap();
        store
            .start_generation("owner-a", "bot-1", 1, "gen-f", None, 1_000_010, stale_ms)
            .await
            .unwrap();

        assert_eq!(
            store
                .clear_generation_failed("owner-a", "bot-1", "wrong-gen", "err", 1_000_020)
                .await
                .unwrap(),
            None
        );

        let long_err = "é".repeat(300); // 600 UTF-8 bytes
        let cleared = store
            .clear_generation_failed("owner-a", "bot-1", "gen-f", &long_err, 1_000_020)
            .await
            .unwrap()
            .expect("matching generation clears");
        assert_eq!(cleared.status, AgentPromptStatus::Set);
        assert_eq!(cleared.body, "Keep me");
        assert_eq!(cleared.origin, Some(AgentPromptOrigin::User));
        assert_eq!(cleared.revision, 1);
        assert_eq!(cleared.updated_at_ms, 1_000_000);
        assert_eq!(cleared.pending_generation, None);
        let stored_err = cleared.last_generation_error.as_deref().unwrap();
        assert_eq!(stored_err.len(), LAST_GENERATION_ERROR_MAX_BYTES);
        assert!(stored_err.chars().all(|c| c == 'é'));

        let restarted = store
            .start_generation("owner-a", "bot-1", 1, "gen-r", None, 1_000_030, stale_ms)
            .await
            .unwrap();
        assert_eq!(restarted.last_generation_error, None);
        let user_saved = store
            .set_by_user("owner-a", "bot-1", "User wins", 1, 1_000_040)
            .await
            .unwrap();
        assert_eq!(user_saved.pending_generation, None);
        assert_eq!(user_saved.last_generation_error, None);

        store
            .start_generation("owner-a", "bot-1", 2, "gen-rst", None, 1_000_050, stale_ms)
            .await
            .unwrap();
        let reset = store.reset("owner-a", "bot-1", 2, 1_000_060).await.unwrap();
        assert_eq!(reset.pending_generation, None);
        assert_eq!(reset.last_generation_error, None);

        let pending_uninit = store
            .start_generation("owner-a", "bot-1", 3, "gen-u", None, 2_000_000, stale_ms)
            .await
            .unwrap();
        let blocked = store
            .set_by_agent("owner-a", "bot-1", "auto", 2_000_000 + stale_ms - 1)
            .await
            .unwrap_err();
        assert!(
            matches!(blocked, AgentPromptStoreError::GenerationInProgress(cur) if *cur == pending_uninit)
        );
        let after_stale = store
            .set_by_agent("owner-a", "bot-1", "auto", 2_000_000 + stale_ms)
            .await
            .unwrap();
        assert_eq!(after_stale.status, AgentPromptStatus::Set);
        assert_eq!(after_stale.origin, Some(AgentPromptOrigin::Agent));
        assert_eq!(after_stale.body, "auto");
        assert_eq!(after_stale.revision, 4);
        assert_eq!(after_stale.pending_generation, None);
        assert_eq!(after_stale.last_generation_error, None);
    }

    #[test]
    fn decode_item_handles_legacy_items_and_pending_attributes() {
        let mut legacy = HashMap::new();
        legacy.insert("status".into(), AttributeValue::S("set".into()));
        legacy.insert("body".into(), AttributeValue::S("hello".into()));
        legacy.insert("origin".into(), AttributeValue::S("user".into()));
        legacy.insert("revision".into(), AttributeValue::N("2".into()));
        legacy.insert("updated_at_ms".into(), AttributeValue::N("500".into()));

        let decoded = decode_item(&legacy, "pk", "sk").unwrap();
        assert_eq!(decoded.pending_generation, None);
        assert_eq!(decoded.last_generation_error, None);

        legacy.insert(
            "pending_generation_id".into(),
            AttributeValue::S("gen-9".into()),
        );
        legacy.insert(
            "pending_started_at_ms".into(),
            AttributeValue::N("600".into()),
        );
        legacy.insert(
            "pending_guidance".into(),
            AttributeValue::S("be brief".into()),
        );
        legacy.insert(
            "last_generation_error".into(),
            AttributeValue::S("prev fail".into()),
        );
        let decoded = decode_item(&legacy, "pk", "sk").unwrap();
        assert_eq!(
            decoded.pending_generation,
            Some(PromptGenerationState {
                generation_id: "gen-9".into(),
                started_at_ms: 600,
                guidance: Some("be brief".into()),
            })
        );
        assert_eq!(decoded.last_generation_error.as_deref(), Some("prev fail"));
    }
}
