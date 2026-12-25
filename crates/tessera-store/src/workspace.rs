//! Workspace metadata store backed by the shared DynamoDB context table
//! `(pk: S, sk: S)` with zero extra tables, plus a matching in-memory backend.
//!
//! Partition keys (all prefixed with `Keys::prefix()`):
//! - `{prefix}ws:agents:{user_id}` (`sk = agent_id`)
//! - `{prefix}ws:threads:{user_id}` (`sk = thread_id`)
//! - `{prefix}ws:thread-meta:{user_id}:{thread_id}` (`sk = generation_id`)
//! - `{prefix}ws:routines:{user_id}` (`sk = routine_id`)
//! - `{prefix}ws:routine-index` (`sk = "{user_id}#{routine_id}"`)
//!
//! Using `sk = generation_id` for `thread-meta` keeps `get_message_meta` and
//! `update_message_settled` O(1) without a secondary index, while
//! `list_message_meta` sorts by `(created_at_ms, generation_id)` in memory.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::put_item::PutItemError;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{
    AttributeValue, Delete, DeleteRequest, Put, TransactWriteItem, WriteRequest,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use tessera_core::keys::Keys;
use tessera_core::workspace::{
    AgentRecord, GenerationStatus, MessageUsage, RoutineRecord, ThreadMessageMeta, ThreadRecord,
    ToolCallSummary, starter_agents,
};

use crate::ddb::attr_s;

const MAX_CAS_ATTEMPTS: usize = 12;
const BATCH_DELETE_CHUNK: usize = 25;

#[derive(Debug, thiserror::Error)]
pub enum WorkspaceStoreError {
    #[error("workspace store unavailable: {0}")]
    Unavailable(String),
    #[error("workspace record not found: {0}")]
    NotFound(String),
    #[error("workspace record invalid: {0}")]
    Invalid(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RoutineIndexEntry {
    user_id: String,
    routine_id: String,
    next_run_at_ms: u64,
    enabled: bool,
}

#[derive(Default)]
struct MemState {
    bots: HashMap<String, HashMap<String, AgentRecord>>,
    threads: HashMap<String, HashMap<String, ThreadRecord>>,
    thread_meta: HashMap<String, HashMap<String, ThreadMessageMeta>>,
    routines: HashMap<String, HashMap<String, RoutineRecord>>,
    routine_index: HashMap<String, RoutineIndexEntry>,
}

#[derive(Clone)]
enum Backend {
    Dynamo {
        client: DynamoClient,
        table_name: String,
    },
    Memory(Arc<Mutex<MemState>>),
}

/// User-scoped workspace metadata store for bots, threads, thread message
/// metadata, and scheduled routines.
#[derive(Clone)]
pub struct WorkspaceStore {
    backend: Backend,
    keys: Keys,
}

impl WorkspaceStore {
    /// Production DynamoDB-backed store sharing `CONTEXT_TABLE`.
    pub fn dynamodb(client: DynamoClient, table_name: impl Into<String>, keys: Keys) -> Self {
        Self {
            backend: Backend::Dynamo {
                client,
                table_name: table_name.into(),
            },
            keys,
        }
    }

    /// Thread-safe hermetic in-memory store with matching isolation and CAS semantics.
    pub fn memory(keys: Keys) -> Self {
        Self {
            backend: Backend::Memory(Arc::new(Mutex::new(MemState::default()))),
            keys,
        }
    }

    pub fn keys(&self) -> &Keys {
        &self.keys
    }

    pub fn agents_pk(&self, user_id: &str) -> String {
        format!("{}ws:agents:{user_id}", self.keys.prefix())
    }

    pub fn threads_pk(&self, user_id: &str) -> String {
        format!("{}ws:threads:{user_id}", self.keys.prefix())
    }

    pub fn thread_meta_pk(&self, user_id: &str, thread_id: &str) -> String {
        format!("{}ws:thread-meta:{user_id}:{thread_id}", self.keys.prefix())
    }

    pub fn routines_pk(&self, user_id: &str) -> String {
        format!("{}ws:routines:{user_id}", self.keys.prefix())
    }

    pub fn routine_index_pk(&self) -> String {
        format!("{}ws:routine-index", self.keys.prefix())
    }

    pub fn routine_index_sk(user_id: &str, routine_id: &str) -> String {
        format!("{user_id}#{routine_id}")
    }

    // -----------------------------------------------------------------------
    // Bots
    // -----------------------------------------------------------------------

    /// Lists all bots owned by `user_id`, sorted by `(created_at_ms, handle)`.
    pub async fn list_agents(
        &self,
        user_id: &str,
    ) -> Result<Vec<AgentRecord>, WorkspaceStoreError> {
        let pk = self.agents_pk(user_id);
        let mut bots = match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                guard
                    .bots
                    .get(&pk)
                    .map(|m| m.values().cloned().collect())
                    .unwrap_or_default()
            }
            Backend::Dynamo { client, table_name } => {
                query_all_payloads::<AgentRecord>(client, table_name, &pk).await?
            }
        };
        bots.sort_by(|a, b| (a.created_at_ms, &a.handle).cmp(&(b.created_at_ms, &b.handle)));
        Ok(bots)
    }

    pub async fn get_agent(
        &self,
        user_id: &str,
        agent_id: &str,
    ) -> Result<Option<AgentRecord>, WorkspaceStoreError> {
        let pk = self.agents_pk(user_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                Ok(guard.bots.get(&pk).and_then(|m| m.get(agent_id)).cloned())
            }
            Backend::Dynamo { client, table_name } => {
                get_payload(client, table_name, &pk, agent_id).await
            }
        }
    }

    pub async fn put_agent(
        &self,
        user_id: &str,
        bot: &AgentRecord,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.agents_pk(user_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                guard
                    .bots
                    .entry(pk)
                    .or_default()
                    .insert(bot.agent_id.clone(), bot.clone());
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                put_payload(client, table_name, &pk, &bot.agent_id, bot).await
            }
        }
    }

    pub async fn delete_agent(
        &self,
        user_id: &str,
        agent_id: &str,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.agents_pk(user_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                if let Some(map) = guard.bots.get_mut(&pk) {
                    map.remove(agent_id);
                }
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                delete_item(client, table_name, &pk, agent_id).await
            }
        }
    }

    /// Idempotently seeds the 3 starter bots for `user_id` **only when the
    /// user currently has 0 bots**.
    ///
    /// Existing bots are never overwritten, and deleting a starter bot after
    /// seeding will not resurrect it on subsequent calls.
    pub async fn seed_starter_bots(
        &self,
        user_id: &str,
        now_ms: u64,
    ) -> Result<Vec<AgentRecord>, WorkspaceStoreError> {
        let pk = self.agents_pk(user_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                let map = guard.bots.entry(pk).or_default();
                if map.is_empty() {
                    for bot in starter_agents(now_ms) {
                        map.insert(bot.agent_id.clone(), bot);
                    }
                }
                let mut out: Vec<AgentRecord> = map.values().cloned().collect();
                out.sort_by(|a, b| (a.created_at_ms, &a.handle).cmp(&(b.created_at_ms, &b.handle)));
                Ok(out)
            }
            Backend::Dynamo { client, table_name } => {
                let existing = self.list_agents(user_id).await?;
                if !existing.is_empty() {
                    return Ok(existing);
                }
                for bot in starter_agents(now_ms) {
                    let payload = encode_json(&bot)?;
                    let res = client
                        .put_item()
                        .table_name(table_name)
                        .item("pk", AttributeValue::S(pk.clone()))
                        .item("sk", AttributeValue::S(bot.agent_id.clone()))
                        .item("payload", AttributeValue::S(payload))
                        .condition_expression(
                            "attribute_not_exists(pk) AND attribute_not_exists(sk)",
                        )
                        .send()
                        .await;
                    match res {
                        Ok(_) => {}
                        Err(err) if is_put_conditional_check_failed(&err) => {}
                        Err(err) => return Err(WorkspaceStoreError::Unavailable(err.to_string())),
                    }
                }
                self.list_agents(user_id).await
            }
        }
    }

    // -----------------------------------------------------------------------
    // Threads
    // -----------------------------------------------------------------------

    /// Lists all threads owned by `user_id`, newest
    /// `last_message_at_ms.unwrap_or(updated_at_ms)` first.
    pub async fn list_threads(
        &self,
        user_id: &str,
    ) -> Result<Vec<ThreadRecord>, WorkspaceStoreError> {
        let pk = self.threads_pk(user_id);
        let mut threads = match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                guard
                    .threads
                    .get(&pk)
                    .map(|m| m.values().cloned().collect())
                    .unwrap_or_default()
            }
            Backend::Dynamo { client, table_name } => {
                query_all_payloads::<ThreadRecord>(client, table_name, &pk).await?
            }
        };
        threads.sort_by(|a, b| {
            let ta = a.last_message_at_ms.unwrap_or(a.updated_at_ms);
            let tb = b.last_message_at_ms.unwrap_or(b.updated_at_ms);
            tb.cmp(&ta).then_with(|| a.thread_id.cmp(&b.thread_id))
        });
        Ok(threads)
    }

    pub async fn get_thread(
        &self,
        user_id: &str,
        thread_id: &str,
    ) -> Result<Option<ThreadRecord>, WorkspaceStoreError> {
        let pk = self.threads_pk(user_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                Ok(guard
                    .threads
                    .get(&pk)
                    .and_then(|m| m.get(thread_id))
                    .cloned())
            }
            Backend::Dynamo { client, table_name } => {
                get_payload(client, table_name, &pk, thread_id).await
            }
        }
    }

    pub async fn put_thread(
        &self,
        user_id: &str,
        thread: &ThreadRecord,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.threads_pk(user_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                guard
                    .threads
                    .entry(pk)
                    .or_default()
                    .insert(thread.thread_id.clone(), thread.clone());
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                put_payload(client, table_name, &pk, &thread.thread_id, thread).await
            }
        }
    }

    /// Deletes a thread and all persisted `thread-meta` entries for it.
    pub async fn delete_thread(
        &self,
        user_id: &str,
        thread_id: &str,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.threads_pk(user_id);
        let meta_pk = self.thread_meta_pk(user_id, thread_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                if let Some(map) = guard.threads.get_mut(&pk) {
                    map.remove(thread_id);
                }
                guard.thread_meta.remove(&meta_pk);
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                delete_item(client, table_name, &pk, thread_id).await?;
                delete_partition(client, table_name, &meta_pk).await
            }
        }
    }

    /// Updates `last_message_at_ms`, `last_preview`, and `updated_at_ms` on an
    /// existing thread using optimistic concurrency in DynamoDB.
    pub async fn touch_thread_preview(
        &self,
        user_id: &str,
        thread_id: &str,
        last_message_at_ms: u64,
        last_preview: Option<String>,
        updated_at_ms: u64,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.threads_pk(user_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                let thread = guard
                    .threads
                    .get_mut(&pk)
                    .and_then(|m| m.get_mut(thread_id))
                    .ok_or_else(|| WorkspaceStoreError::NotFound(format!("thread:{thread_id}")))?;
                thread.last_message_at_ms = Some(last_message_at_ms);
                thread.last_preview = last_preview;
                thread.updated_at_ms = updated_at_ms;
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                for attempt in 0..MAX_CAS_ATTEMPTS {
                    let Some(old_payload) =
                        get_raw_payload(client, table_name, &pk, thread_id).await?
                    else {
                        return Err(WorkspaceStoreError::NotFound(format!("thread:{thread_id}")));
                    };
                    let mut thread: ThreadRecord = decode_json(&old_payload)?;
                    thread.last_message_at_ms = Some(last_message_at_ms);
                    thread.last_preview = last_preview.clone();
                    thread.updated_at_ms = updated_at_ms;
                    let new_payload = encode_json(&thread)?;

                    let res = client
                        .put_item()
                        .table_name(table_name)
                        .item("pk", AttributeValue::S(pk.clone()))
                        .item("sk", AttributeValue::S(thread_id.to_owned()))
                        .item("payload", AttributeValue::S(new_payload))
                        .condition_expression("payload = :old")
                        .expression_attribute_values(":old", AttributeValue::S(old_payload))
                        .send()
                        .await;
                    match res {
                        Ok(_) => return Ok(()),
                        Err(err) if is_put_conditional_check_failed(&err) => {
                            backoff_sleep(attempt).await;
                        }
                        Err(err) => return Err(WorkspaceStoreError::Unavailable(err.to_string())),
                    }
                }
                Err(WorkspaceStoreError::Unavailable(format!(
                    "thread preview CAS contended after {MAX_CAS_ATTEMPTS} attempts"
                )))
            }
        }
    }

    // -----------------------------------------------------------------------
    // Thread message metadata
    // -----------------------------------------------------------------------

    pub async fn put_message_meta(
        &self,
        user_id: &str,
        meta: &ThreadMessageMeta,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.thread_meta_pk(user_id, &meta.thread_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                guard
                    .thread_meta
                    .entry(pk)
                    .or_default()
                    .insert(meta.generation_id.clone(), meta.clone());
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                put_payload(client, table_name, &pk, &meta.generation_id, meta).await
            }
        }
    }

    pub async fn get_message_meta(
        &self,
        user_id: &str,
        thread_id: &str,
        generation_id: &str,
    ) -> Result<Option<ThreadMessageMeta>, WorkspaceStoreError> {
        let pk = self.thread_meta_pk(user_id, thread_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                Ok(guard
                    .thread_meta
                    .get(&pk)
                    .and_then(|m| m.get(generation_id))
                    .cloned())
            }
            Backend::Dynamo { client, table_name } => {
                get_payload(client, table_name, &pk, generation_id).await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn update_message_settled(
        &self,
        user_id: &str,
        thread_id: &str,
        generation_id: &str,
        status: GenerationStatus,
        reply_text: Option<String>,
        error: Option<String>,
        tool_calls: Vec<ToolCallSummary>,
        plan_steps: Vec<String>,
        usage: Option<MessageUsage>,
        settled_at_ms: u64,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.thread_meta_pk(user_id, thread_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                let meta = guard
                    .thread_meta
                    .get_mut(&pk)
                    .and_then(|m| m.get_mut(generation_id))
                    .ok_or_else(|| {
                        WorkspaceStoreError::NotFound(format!("message_meta:{generation_id}"))
                    })?;
                meta.status = status;
                meta.reply_text = reply_text;
                meta.error = error;
                meta.tool_calls = tool_calls;
                meta.plan_steps = plan_steps;
                meta.usage = usage;
                meta.settled_at_ms = Some(settled_at_ms);
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                for attempt in 0..MAX_CAS_ATTEMPTS {
                    let Some(old_payload) =
                        get_raw_payload(client, table_name, &pk, generation_id).await?
                    else {
                        return Err(WorkspaceStoreError::NotFound(format!(
                            "message_meta:{generation_id}"
                        )));
                    };
                    let mut meta: ThreadMessageMeta = decode_json(&old_payload)?;
                    meta.status = status;
                    meta.reply_text = reply_text.clone();
                    meta.error = error.clone();
                    meta.tool_calls = tool_calls.clone();
                    meta.plan_steps = plan_steps.clone();
                    meta.usage = usage.clone();
                    meta.settled_at_ms = Some(settled_at_ms);
                    let new_payload = encode_json(&meta)?;

                    let res = client
                        .put_item()
                        .table_name(table_name)
                        .item("pk", AttributeValue::S(pk.clone()))
                        .item("sk", AttributeValue::S(generation_id.to_owned()))
                        .item("payload", AttributeValue::S(new_payload))
                        .condition_expression("payload = :old")
                        .expression_attribute_values(":old", AttributeValue::S(old_payload))
                        .send()
                        .await;
                    match res {
                        Ok(_) => return Ok(()),
                        Err(err) if is_put_conditional_check_failed(&err) => {
                            backoff_sleep(attempt).await;
                        }
                        Err(err) => return Err(WorkspaceStoreError::Unavailable(err.to_string())),
                    }
                }
                Err(WorkspaceStoreError::Unavailable(format!(
                    "message meta CAS contended after {MAX_CAS_ATTEMPTS} attempts"
                )))
            }
        }
    }

    /// Lists all message metadata records for a thread, sorted ascending by
    /// `(created_at_ms, generation_id)`.
    pub async fn list_message_meta(
        &self,
        user_id: &str,
        thread_id: &str,
    ) -> Result<Vec<ThreadMessageMeta>, WorkspaceStoreError> {
        let pk = self.thread_meta_pk(user_id, thread_id);
        let mut items = match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                guard
                    .thread_meta
                    .get(&pk)
                    .map(|m| m.values().cloned().collect())
                    .unwrap_or_default()
            }
            Backend::Dynamo { client, table_name } => {
                query_all_payloads::<ThreadMessageMeta>(client, table_name, &pk).await?
            }
        };
        items.sort_by(|a, b| {
            (a.created_at_ms, &a.generation_id).cmp(&(b.created_at_ms, &b.generation_id))
        });
        Ok(items)
    }

    // -----------------------------------------------------------------------
    // Routines
    // -----------------------------------------------------------------------

    /// Lists all routines owned by `user_id`, sorted by `(created_at_ms, routine_id)`.
    pub async fn list_routines(
        &self,
        user_id: &str,
    ) -> Result<Vec<RoutineRecord>, WorkspaceStoreError> {
        let pk = self.routines_pk(user_id);
        let mut routines = match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                guard
                    .routines
                    .get(&pk)
                    .map(|m| m.values().cloned().collect())
                    .unwrap_or_default()
            }
            Backend::Dynamo { client, table_name } => {
                query_all_payloads::<RoutineRecord>(client, table_name, &pk).await?
            }
        };
        routines.sort_by(|a, b| {
            (a.created_at_ms, &a.routine_id).cmp(&(b.created_at_ms, &b.routine_id))
        });
        Ok(routines)
    }

    pub async fn get_routine(
        &self,
        user_id: &str,
        routine_id: &str,
    ) -> Result<Option<RoutineRecord>, WorkspaceStoreError> {
        let pk = self.routines_pk(user_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                Ok(guard
                    .routines
                    .get(&pk)
                    .and_then(|m| m.get(routine_id))
                    .cloned())
            }
            Backend::Dynamo { client, table_name } => {
                get_payload(client, table_name, &pk, routine_id).await
            }
        }
    }

    /// Writes a routine and updates `{prefix}ws:routine-index` atomically.
    pub async fn put_routine(
        &self,
        user_id: &str,
        routine: &RoutineRecord,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.routines_pk(user_id);
        let idx_pk = self.routine_index_pk();
        let idx_sk = Self::routine_index_sk(user_id, &routine.routine_id);
        let idx_entry = RoutineIndexEntry {
            user_id: user_id.to_owned(),
            routine_id: routine.routine_id.clone(),
            next_run_at_ms: routine.next_run_at_ms,
            enabled: routine.enabled,
        };
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                guard
                    .routines
                    .entry(pk)
                    .or_default()
                    .insert(routine.routine_id.clone(), routine.clone());
                guard.routine_index.insert(idx_sk, idx_entry);
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                let routine_payload = encode_json(routine)?;
                let idx_payload = encode_json(&idx_entry)?;

                let put_routine_item = Put::builder()
                    .table_name(table_name)
                    .item("pk", AttributeValue::S(pk))
                    .item("sk", AttributeValue::S(routine.routine_id.clone()))
                    .item("payload", AttributeValue::S(routine_payload))
                    .item(
                        "next_run_at_ms",
                        AttributeValue::N(routine.next_run_at_ms.to_string()),
                    )
                    .item("enabled", AttributeValue::Bool(routine.enabled))
                    .build()
                    .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;

                let put_index_item = Put::builder()
                    .table_name(table_name)
                    .item("pk", AttributeValue::S(idx_pk))
                    .item("sk", AttributeValue::S(idx_sk))
                    .item("user_id", AttributeValue::S(idx_entry.user_id))
                    .item("routine_id", AttributeValue::S(idx_entry.routine_id))
                    .item(
                        "next_run_at_ms",
                        AttributeValue::N(idx_entry.next_run_at_ms.to_string()),
                    )
                    .item("enabled", AttributeValue::Bool(idx_entry.enabled))
                    .item("payload", AttributeValue::S(idx_payload))
                    .build()
                    .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;

                client
                    .transact_write_items()
                    .transact_items(TransactWriteItem::builder().put(put_routine_item).build())
                    .transact_items(TransactWriteItem::builder().put(put_index_item).build())
                    .send()
                    .await
                    .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
                Ok(())
            }
        }
    }

    /// Deletes a routine and its `{prefix}ws:routine-index` entry atomically.
    pub async fn delete_routine(
        &self,
        user_id: &str,
        routine_id: &str,
    ) -> Result<(), WorkspaceStoreError> {
        let pk = self.routines_pk(user_id);
        let idx_pk = self.routine_index_pk();
        let idx_sk = Self::routine_index_sk(user_id, routine_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                if let Some(map) = guard.routines.get_mut(&pk) {
                    map.remove(routine_id);
                }
                guard.routine_index.remove(&idx_sk);
                Ok(())
            }
            Backend::Dynamo { client, table_name } => {
                let del_routine = Delete::builder()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(pk))
                    .key("sk", AttributeValue::S(routine_id.to_owned()))
                    .build()
                    .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
                let del_index = Delete::builder()
                    .table_name(table_name)
                    .key("pk", AttributeValue::S(idx_pk))
                    .key("sk", AttributeValue::S(idx_sk))
                    .build()
                    .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;

                client
                    .transact_write_items()
                    .transact_items(TransactWriteItem::builder().delete(del_routine).build())
                    .transact_items(TransactWriteItem::builder().delete(del_index).build())
                    .send()
                    .await
                    .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
                Ok(())
            }
        }
    }

    /// Lists all enabled routines across all agents with
    /// `next_run_at_ms <= now_ms`, returning `(user_id, RoutineRecord)` pairs
    /// sorted by `(next_run_at_ms, user_id, routine_id)`.
    pub async fn list_due_routines(
        &self,
        now_ms: u64,
    ) -> Result<Vec<(String, RoutineRecord)>, WorkspaceStoreError> {
        let mut due = match &self.backend {
            Backend::Memory(mem) => {
                let guard = mem.lock().expect("workspace memory lock");
                let mut out = Vec::new();
                for entry in guard.routine_index.values() {
                    if !entry.enabled || entry.next_run_at_ms > now_ms {
                        continue;
                    }
                    let pk = self.routines_pk(&entry.user_id);
                    if let Some(routine) = guard
                        .routines
                        .get(&pk)
                        .and_then(|m| m.get(&entry.routine_id))
                        && routine.enabled
                        && routine.next_run_at_ms <= now_ms
                    {
                        out.push((entry.user_id.clone(), routine.clone()));
                    }
                }
                out
            }
            Backend::Dynamo { client, table_name } => {
                let idx_pk = self.routine_index_pk();
                let entries =
                    query_all_payloads::<RoutineIndexEntry>(client, table_name, &idx_pk).await?;
                let mut out = Vec::new();
                for entry in entries {
                    if !entry.enabled || entry.next_run_at_ms > now_ms {
                        continue;
                    }
                    if let Some(routine) =
                        self.get_routine(&entry.user_id, &entry.routine_id).await?
                        && routine.enabled
                        && routine.next_run_at_ms <= now_ms
                    {
                        out.push((entry.user_id, routine));
                    }
                }
                out
            }
        };
        due.sort_by(|a, b| {
            (a.1.next_run_at_ms, &a.0, &a.1.routine_id).cmp(&(
                b.1.next_run_at_ms,
                &b.0,
                &b.1.routine_id,
            ))
        });
        Ok(due)
    }

    /// Atomically advances a routine's `next_run_at_ms` using compare-and-swap
    /// on `expected_next_run_at_ms` (and `enabled = true`).
    ///
    /// Returns `Ok(true)` if this caller won the tick, or `Ok(false)` if the
    /// routine is missing, disabled, or another gateway instance already
    /// advanced it.
    pub async fn advance_routine_tick(
        &self,
        user_id: &str,
        routine_id: &str,
        expected_next_run_at_ms: u64,
        new_next_run_at_ms: u64,
        last_run_at_ms: u64,
        last_generation_id: &str,
    ) -> Result<bool, WorkspaceStoreError> {
        let pk = self.routines_pk(user_id);
        let idx_pk = self.routine_index_pk();
        let idx_sk = Self::routine_index_sk(user_id, routine_id);
        match &self.backend {
            Backend::Memory(mem) => {
                let mut guard = mem.lock().expect("workspace memory lock");
                let Some(routine) = guard
                    .routines
                    .get_mut(&pk)
                    .and_then(|m| m.get_mut(routine_id))
                else {
                    return Ok(false);
                };
                if !routine.enabled || routine.next_run_at_ms != expected_next_run_at_ms {
                    return Ok(false);
                }
                routine.next_run_at_ms = new_next_run_at_ms;
                routine.last_run_at_ms = Some(last_run_at_ms);
                routine.last_generation_id = Some(last_generation_id.to_owned());
                routine.updated_at_ms = routine.updated_at_ms.max(last_run_at_ms);
                guard.routine_index.insert(
                    idx_sk,
                    RoutineIndexEntry {
                        user_id: user_id.to_owned(),
                        routine_id: routine_id.to_owned(),
                        next_run_at_ms: new_next_run_at_ms,
                        enabled: true,
                    },
                );
                Ok(true)
            }
            Backend::Dynamo { client, table_name } => {
                let Some(mut routine) = self.get_routine(user_id, routine_id).await? else {
                    return Ok(false);
                };
                if !routine.enabled || routine.next_run_at_ms != expected_next_run_at_ms {
                    return Ok(false);
                }
                routine.next_run_at_ms = new_next_run_at_ms;
                routine.last_run_at_ms = Some(last_run_at_ms);
                routine.last_generation_id = Some(last_generation_id.to_owned());
                routine.updated_at_ms = routine.updated_at_ms.max(last_run_at_ms);

                let idx_entry = RoutineIndexEntry {
                    user_id: user_id.to_owned(),
                    routine_id: routine_id.to_owned(),
                    next_run_at_ms: new_next_run_at_ms,
                    enabled: true,
                };
                let routine_payload = encode_json(&routine)?;
                let idx_payload = encode_json(&idx_entry)?;

                let put_routine_item = Put::builder()
                    .table_name(table_name)
                    .item("pk", AttributeValue::S(pk))
                    .item("sk", AttributeValue::S(routine_id.to_owned()))
                    .item("payload", AttributeValue::S(routine_payload))
                    .item(
                        "next_run_at_ms",
                        AttributeValue::N(new_next_run_at_ms.to_string()),
                    )
                    .item("enabled", AttributeValue::Bool(true))
                    .condition_expression("next_run_at_ms = :expected AND enabled = :enabled_true")
                    .expression_attribute_values(
                        ":expected",
                        AttributeValue::N(expected_next_run_at_ms.to_string()),
                    )
                    .expression_attribute_values(":enabled_true", AttributeValue::Bool(true))
                    .build()
                    .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;

                let put_index_item = Put::builder()
                    .table_name(table_name)
                    .item("pk", AttributeValue::S(idx_pk))
                    .item("sk", AttributeValue::S(idx_sk))
                    .item("user_id", AttributeValue::S(idx_entry.user_id))
                    .item("routine_id", AttributeValue::S(idx_entry.routine_id))
                    .item(
                        "next_run_at_ms",
                        AttributeValue::N(new_next_run_at_ms.to_string()),
                    )
                    .item("enabled", AttributeValue::Bool(true))
                    .item("payload", AttributeValue::S(idx_payload))
                    .condition_expression("next_run_at_ms = :expected AND enabled = :enabled_true")
                    .expression_attribute_values(
                        ":expected",
                        AttributeValue::N(expected_next_run_at_ms.to_string()),
                    )
                    .expression_attribute_values(":enabled_true", AttributeValue::Bool(true))
                    .build()
                    .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;

                let res = client
                    .transact_write_items()
                    .transact_items(TransactWriteItem::builder().put(put_routine_item).build())
                    .transact_items(TransactWriteItem::builder().put(put_index_item).build())
                    .send()
                    .await;

                match res {
                    Ok(_) => Ok(true),
                    Err(err) if is_tx_conditional_check_failed(&err) => Ok(false),
                    Err(err) => Err(WorkspaceStoreError::Unavailable(err.to_string())),
                }
            }
        }
    }
}

fn encode_json<T: Serialize>(value: &T) -> Result<String, WorkspaceStoreError> {
    serde_json::to_string(value).map_err(|e| WorkspaceStoreError::Invalid(e.to_string()))
}

fn decode_json<T: DeserializeOwned>(raw: &str) -> Result<T, WorkspaceStoreError> {
    serde_json::from_str(raw).map_err(|e| WorkspaceStoreError::Invalid(e.to_string()))
}

async fn get_raw_payload(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    sk: &str,
) -> Result<Option<String>, WorkspaceStoreError> {
    let out = client
        .get_item()
        .table_name(table_name)
        .key("pk", AttributeValue::S(pk.to_owned()))
        .key("sk", AttributeValue::S(sk.to_owned()))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
    let Some(item) = out.item else {
        return Ok(None);
    };
    let payload = attr_s(&item, "payload")
        .ok_or_else(|| WorkspaceStoreError::Invalid(format!("missing payload on {pk}/{sk}")))?;
    Ok(Some(payload.to_owned()))
}

async fn get_payload<T: DeserializeOwned>(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    sk: &str,
) -> Result<Option<T>, WorkspaceStoreError> {
    let Some(raw) = get_raw_payload(client, table_name, pk, sk).await? else {
        return Ok(None);
    };
    decode_json(&raw).map(Some)
}

async fn put_payload<T: Serialize>(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    sk: &str,
    value: &T,
) -> Result<(), WorkspaceStoreError> {
    let payload = encode_json(value)?;
    client
        .put_item()
        .table_name(table_name)
        .item("pk", AttributeValue::S(pk.to_owned()))
        .item("sk", AttributeValue::S(sk.to_owned()))
        .item("payload", AttributeValue::S(payload))
        .send()
        .await
        .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
    Ok(())
}

async fn delete_item(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
    sk: &str,
) -> Result<(), WorkspaceStoreError> {
    client
        .delete_item()
        .table_name(table_name)
        .key("pk", AttributeValue::S(pk.to_owned()))
        .key("sk", AttributeValue::S(sk.to_owned()))
        .send()
        .await
        .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
    Ok(())
}

async fn query_all_payloads<T: DeserializeOwned>(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
) -> Result<Vec<T>, WorkspaceStoreError> {
    let mut out = Vec::new();
    let mut start_key = None;
    loop {
        let mut req = client
            .query()
            .table_name(table_name)
            .key_condition_expression("pk = :pk")
            .expression_attribute_values(":pk", AttributeValue::S(pk.to_owned()))
            .consistent_read(true);
        if let Some(key) = start_key {
            req = req.set_exclusive_start_key(Some(key));
        }
        let page = req
            .send()
            .await
            .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
        for item in page.items() {
            let payload = attr_s(item, "payload").ok_or_else(|| {
                WorkspaceStoreError::Invalid(format!("missing payload in partition {pk}"))
            })?;
            out.push(decode_json(payload)?);
        }
        match page.last_evaluated_key {
            Some(next) if !next.is_empty() => start_key = Some(next),
            _ => break,
        }
    }
    Ok(out)
}

async fn delete_partition(
    client: &DynamoClient,
    table_name: &str,
    pk: &str,
) -> Result<(), WorkspaceStoreError> {
    let mut sks = Vec::new();
    let mut start_key = None;
    loop {
        let mut req = client
            .query()
            .table_name(table_name)
            .key_condition_expression("pk = :pk")
            .expression_attribute_values(":pk", AttributeValue::S(pk.to_owned()))
            .projection_expression("sk")
            .consistent_read(true);
        if let Some(key) = start_key {
            req = req.set_exclusive_start_key(Some(key));
        }
        let page = req
            .send()
            .await
            .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
        for item in page.items() {
            if let Some(sk) = attr_s(item, "sk") {
                sks.push(sk.to_owned());
            }
        }
        match page.last_evaluated_key {
            Some(next) if !next.is_empty() => start_key = Some(next),
            _ => break,
        }
    }

    for chunk in sks.chunks(BATCH_DELETE_CHUNK) {
        let mut requests: Vec<WriteRequest> = Vec::with_capacity(chunk.len());
        for sk in chunk {
            let del = DeleteRequest::builder()
                .key("pk", AttributeValue::S(pk.to_owned()))
                .key("sk", AttributeValue::S(sk.clone()))
                .build()
                .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
            requests.push(WriteRequest::builder().delete_request(del).build());
        }
        let mut pending = requests;
        for attempt in 0..MAX_CAS_ATTEMPTS {
            if pending.is_empty() {
                break;
            }
            let out = client
                .batch_write_item()
                .request_items(table_name, pending)
                .send()
                .await
                .map_err(|e| WorkspaceStoreError::Unavailable(e.to_string()))?;
            pending = out
                .unprocessed_items
                .and_then(|mut map| map.remove(table_name))
                .unwrap_or_default();
            if !pending.is_empty() {
                backoff_sleep(attempt).await;
            }
        }
        if !pending.is_empty() {
            return Err(WorkspaceStoreError::Unavailable(format!(
                "batch delete left {} unprocessed items in partition {pk}",
                pending.len()
            )));
        }
    }
    Ok(())
}

fn is_put_conditional_check_failed(err: &SdkError<PutItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(service_err.err(), PutItemError::ConditionalCheckFailedException(_))
    )
}

fn is_tx_conditional_check_failed(err: &SdkError<TransactWriteItemsError>) -> bool {
    let SdkError::ServiceError(service_err) = err else {
        return false;
    };
    match service_err.err() {
        TransactWriteItemsError::TransactionCanceledException(canceled) => canceled
            .cancellation_reasons()
            .iter()
            .any(|reason| reason.code() == Some("ConditionalCheckFailed")),
        _ => false,
    }
}

async fn backoff_sleep(attempt: usize) {
    let base_ms = 4u64 << attempt.min(5);
    let jitter = (uuid::Uuid::new_v4().as_u128() as u64) % (base_ms / 2 + 1);
    tokio::time::sleep(Duration::from_millis(base_ms + jitter)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use tessera_core::workspace::ThreadKind;

    fn store() -> WorkspaceStore {
        WorkspaceStore::memory(Keys::with_prefix("test-ws:"))
    }

    fn sample_thread(
        id: &str,
        updated_at_ms: u64,
        last_message_at_ms: Option<u64>,
    ) -> ThreadRecord {
        ThreadRecord {
            thread_id: id.to_owned(),
            title: format!("Thread {id}"),
            kind: ThreadKind::Group,
            participant_agent_ids: vec!["agent-chief".to_owned(), "agent-builder".to_owned()],
            max_handoff_hops: 3,
            created_at_ms: 100,
            updated_at_ms,
            last_message_at_ms,
            last_preview: None,
        }
    }

    fn sample_meta(gen_id: &str, thread_id: &str, created_at_ms: u64) -> ThreadMessageMeta {
        ThreadMessageMeta {
            generation_id: gen_id.to_owned(),
            root_generation_id: gen_id.to_owned(),
            thread_id: thread_id.to_owned(),
            agent_id: "agent-chief".to_owned(),
            agent_handle: "chief".to_owned(),
            agent_name: "Chief of Staff".to_owned(),
            prompt: "hello".to_owned(),
            reply_text: None,
            status: GenerationStatus::Queued,
            error: None,
            hop: 0,
            parent_generation_id: None,
            tool_calls: Vec::new(),
            plan_steps: Vec::new(),
            usage: None,
            created_at_ms,
            settled_at_ms: None,
        }
    }

    fn sample_routine(id: &str, enabled: bool, next_run_at_ms: u64) -> RoutineRecord {
        RoutineRecord {
            routine_id: id.to_owned(),
            name: format!("Routine {id}"),
            agent_id: "agent-chief".to_owned(),
            thread_id: "t-1".to_owned(),
            prompt: "status report".to_owned(),
            interval_secs: 300,
            enabled,
            next_run_at_ms,
            last_run_at_ms: None,
            last_generation_id: None,
            created_at_ms: 100,
            updated_at_ms: 100,
        }
    }

    #[tokio::test]
    async fn bots_crud_and_seed_idempotency_and_tenant_isolation() {
        let ws = store();

        let seeded_a = ws.seed_starter_bots("agent-a", 1_000).await.unwrap();
        assert_eq!(seeded_a.len(), 3);
        assert!(ws.list_agents("agent-b").await.unwrap().is_empty());

        // Edit one starter bot and delete another; re-seeding must not overwrite or resurrect.
        let mut edited = ws
            .get_agent("agent-a", "agent-chief")
            .await
            .unwrap()
            .unwrap();
        edited.name = "Custom Chief".to_owned();
        ws.put_agent("agent-a", &edited).await.unwrap();
        ws.delete_agent("agent-a", "agent-builder").await.unwrap();

        let reseeded = ws.seed_starter_bots("agent-a", 2_000).await.unwrap();
        assert_eq!(reseeded.len(), 2);
        assert_eq!(
            ws.get_agent("agent-a", "agent-chief")
                .await
                .unwrap()
                .unwrap()
                .name,
            "Custom Chief"
        );
        assert!(
            ws.get_agent("agent-a", "agent-builder")
                .await
                .unwrap()
                .is_none()
        );

        // agent-b gets its own fresh starter set unaffected by agent-a.
        let seeded_b = ws.seed_starter_bots("agent-b", 3_000).await.unwrap();
        assert_eq!(seeded_b.len(), 3);
        assert_eq!(
            ws.get_agent("agent-b", "agent-chief")
                .await
                .unwrap()
                .unwrap()
                .name,
            "Chief of Staff"
        );
    }

    #[tokio::test]
    async fn threads_sorting_preview_touch_and_tenant_isolation() {
        let ws = store();
        ws.put_thread("agent-a", &sample_thread("t-old", 100, None))
            .await
            .unwrap();
        ws.put_thread("agent-a", &sample_thread("t-mid", 200, Some(500)))
            .await
            .unwrap();
        ws.put_thread("agent-a", &sample_thread("t-new", 400, None))
            .await
            .unwrap();
        ws.put_thread("agent-b", &sample_thread("t-b", 999, Some(999)))
            .await
            .unwrap();

        let ids: Vec<String> = ws
            .list_threads("agent-a")
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.thread_id)
            .collect();
        assert_eq!(ids, vec!["t-mid", "t-new", "t-old"]);

        ws.touch_thread_preview("agent-a", "t-old", 900, Some("latest".to_owned()), 900)
            .await
            .unwrap();
        let ids_after: Vec<String> = ws
            .list_threads("agent-a")
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.thread_id)
            .collect();
        assert_eq!(ids_after, vec!["t-old", "t-mid", "t-new"]);
        assert_eq!(
            ws.get_thread("agent-a", "t-old")
                .await
                .unwrap()
                .unwrap()
                .last_preview
                .as_deref(),
            Some("latest")
        );

        assert!(
            ws.touch_thread_preview("agent-b", "t-old", 1000, None, 1000)
                .await
                .is_err()
        );

        ws.put_message_meta("agent-a", &sample_meta("g-1", "t-old", 10))
            .await
            .unwrap();
        ws.delete_thread("agent-a", "t-old").await.unwrap();
        assert!(ws.get_thread("agent-a", "t-old").await.unwrap().is_none());
        assert!(
            ws.list_message_meta("agent-a", "t-old")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn thread_message_meta_orders_and_settles_cleanly() {
        let ws = store();
        ws.put_message_meta("agent-a", &sample_meta("g-b", "t-1", 200))
            .await
            .unwrap();
        ws.put_message_meta("agent-a", &sample_meta("g-a2", "t-1", 100))
            .await
            .unwrap();
        ws.put_message_meta("agent-a", &sample_meta("g-a1", "t-1", 100))
            .await
            .unwrap();
        ws.put_message_meta("agent-b", &sample_meta("g-other", "t-1", 50))
            .await
            .unwrap();

        let ordered: Vec<String> = ws
            .list_message_meta("agent-a", "t-1")
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.generation_id)
            .collect();
        assert_eq!(ordered, vec!["g-a1", "g-a2", "g-b"]);

        let expected_usage = MessageUsage {
            input_tokens: 120,
            output_tokens: 30,
            total_tokens: 150,
            cached_input_tokens: Some(40),
            cost_usd: Some(0.000123),
            cost_estimated: Some(true),
        };
        ws.update_message_settled(
            "agent-a",
            "t-1",
            "g-a1",
            GenerationStatus::Delivered,
            Some("done!".to_owned()),
            None,
            vec![ToolCallSummary {
                name: "web_search".to_owned(),
                status: "ok".to_owned(),
                detail: Some("3 hits".to_owned()),
            }],
            vec!["Step 1".to_owned()],
            Some(expected_usage.clone()),
            350,
        )
        .await
        .unwrap();

        let settled = ws
            .get_message_meta("agent-a", "t-1", "g-a1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.status, GenerationStatus::Delivered);
        assert_eq!(settled.reply_text.as_deref(), Some("done!"));
        assert_eq!(settled.tool_calls.len(), 1);
        assert_eq!(settled.plan_steps, vec!["Step 1"]);
        assert_eq!(settled.usage, Some(expected_usage));
        assert_eq!(settled.settled_at_ms, Some(350));

        assert!(
            ws.update_message_settled(
                "agent-b",
                "t-1",
                "g-a1",
                GenerationStatus::Failed,
                None,
                Some("nope".to_owned()),
                Vec::new(),
                Vec::new(),
                None,
                400,
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn routines_due_index_delete_and_cas_single_winner() {
        let ws = store();
        ws.put_routine("agent-a", &sample_routine("r-due", true, 1_000))
            .await
            .unwrap();
        ws.put_routine("agent-a", &sample_routine("r-future", true, 5_000))
            .await
            .unwrap();
        ws.put_routine("agent-a", &sample_routine("r-off", false, 500))
            .await
            .unwrap();
        ws.put_routine("agent-b", &sample_routine("r-b-due", true, 800))
            .await
            .unwrap();

        let due = ws.list_due_routines(1_000).await.unwrap();
        let due_keys: Vec<(String, String)> =
            due.into_iter().map(|(a, r)| (a, r.routine_id)).collect();
        assert_eq!(
            due_keys,
            vec![
                ("agent-b".to_owned(), "r-b-due".to_owned()),
                ("agent-a".to_owned(), "r-due".to_owned()),
            ]
        );

        // Concurrent CAS contenders: exactly one winner.
        let ws1 = ws.clone();
        let ws2 = ws.clone();
        let (w1, w2) = tokio::join!(
            ws1.advance_routine_tick("agent-a", "r-due", 1_000, 301_000, 1_005, "rt-1"),
            ws2.advance_routine_tick("agent-a", "r-due", 1_000, 301_000, 1_006, "rt-2"),
        );
        let wins = [w1.unwrap(), w2.unwrap()]
            .into_iter()
            .filter(|&x| x)
            .count();
        assert_eq!(wins, 1);

        let updated = ws.get_routine("agent-a", "r-due").await.unwrap().unwrap();
        assert_eq!(updated.next_run_at_ms, 301_000);
        assert!(updated.last_run_at_ms.is_some());
        assert!(updated.last_generation_id.is_some());

        // Disabled routine refuses CAS even with matching timestamp.
        assert!(
            !ws.advance_routine_tick("agent-a", "r-off", 500, 300_500, 505, "rt-off")
                .await
                .unwrap()
        );

        // Delete removes from both routine store and due index.
        ws.delete_routine("agent-b", "r-b-due").await.unwrap();
        assert!(
            ws.get_routine("agent-b", "r-b-due")
                .await
                .unwrap()
                .is_none()
        );
        assert!(ws.list_due_routines(1_000).await.unwrap().is_empty());
    }

    #[test]
    fn legacy_thread_message_meta_without_usage_deserializes_as_none() {
        let raw = serde_json::json!({
            "generationId": "g-legacy",
            "rootGenerationId": "g-legacy",
            "threadId": "t-1",
            "agentId": "bot-1",
            "agentHandle": "chief",
            "agentName": "Chief",
            "prompt": "hi",
            "replyText": "hello",
            "status": "delivered",
            "error": null,
            "hop": 0,
            "parentGenerationId": null,
            "toolCalls": [],
            "planSteps": [],
            "createdAtMs": 10,
            "settledAtMs": 20
        });
        let meta: ThreadMessageMeta = serde_json::from_value(raw).unwrap();
        assert_eq!(meta.usage, None);
    }
}
