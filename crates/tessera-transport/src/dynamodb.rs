//! DynamoDB durable 24-hour SSE replay store, outlet registration, canonical
//! bindings, and live subscriber route registry on the shared `context` table.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Context;
use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{AttributeValue, ConditionCheck, Put, TransactWriteItem};
use serde_json::Value;

use crate::live_bus::{
    AllowedPushHosts, BoxFuture, PushUrl, ReplicaId, RouteStore, SubscriberRoute,
};
use crate::{Config, Event, EventKind, StreamId, TransportError, new_outlet_id, wall_now_ms};

/// Maximum UTF-8 bytes stored inline on an `EVT#` row or inside one `CHUNK#` row.
pub(crate) const MAX_CHUNK_BYTES: usize = 300 * 1024;
const MAX_TX_CHUNKS: usize = 90;
const MAX_TX_RETRIES: usize = 16;

/// Formats a canonical `EVT#` sort key with full 20-digit zero-padded `u64`
/// components so lexicographic DynamoDB ordering holds through `u64::MAX`.
pub(crate) fn format_event_sk(id: StreamId) -> String {
    format!("EVT#{:020}#{:020}", id.ms, id.seq)
}

fn format_chunk_sk(id: StreamId, idx: usize) -> String {
    format!("CHUNK#{:020}#{:020}#{idx:06}", id.ms, id.seq)
}

/// Computes the smallest stream ID strictly greater than `after`, returning
/// `None` when `after == StreamId::MAX`.
pub(crate) fn next_stream_id(after: StreamId) -> Option<StreamId> {
    if after.seq < u64::MAX {
        Some(StreamId {
            ms: after.ms,
            seq: after.seq + 1,
        })
    } else {
        after.ms.checked_add(1).map(|ms| StreamId { ms, seq: 0 })
    }
}

fn split_utf8_chunks(input: &str, max_bytes: usize) -> Vec<&str> {
    if input.is_empty() {
        return Vec::new();
    }
    let mut chunks = Vec::new();
    let mut start = 0;
    while start < input.len() {
        let mut end = (start + max_bytes).min(input.len());
        while end > start && !input.is_char_boundary(end) {
            end -= 1;
        }
        chunks.push(&input[start..end]);
        start = end;
    }
    chunks
}

fn attr_s<'a>(item: &'a HashMap<String, AttributeValue>, key: &str) -> Option<&'a str> {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
}

fn attr_u64(item: &HashMap<String, AttributeValue>, key: &str) -> Option<u64> {
    item.get(key)
        .and_then(|v| v.as_n().ok())
        .and_then(|raw| raw.parse::<u64>().ok())
}

#[derive(Clone)]
pub(crate) struct DynamoBackend {
    db: DynamoClient,
    table: String,
    prefix: String,
    now_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl DynamoBackend {
    pub(crate) fn new(
        db: DynamoClient,
        table: impl Into<String>,
        prefix: impl Into<String>,
    ) -> Self {
        Self {
            db,
            table: table.into(),
            prefix: prefix.into(),
            now_ms: Arc::new(wall_now_ms),
        }
    }

    pub(crate) fn now_ms(&self) -> u64 {
        (self.now_ms)()
    }

    fn now_s(&self) -> u64 {
        self.now_ms() / 1000
    }

    fn reg_pk(&self, id: &str) -> String {
        format!("{}outlet:reg:{id}", self.prefix)
    }

    fn bind_pk(&self, kind: &str, hash: &str) -> String {
        format!("{}outlet:bind:{kind}:{hash}", self.prefix)
    }

    fn stream_pk(&self, id: &str) -> String {
        format!("{}outlet:stream:{id}", self.prefix)
    }

    fn sub_pk(&self, id: &str) -> String {
        format!("{}outlet:sub:{id}", self.prefix)
    }

    fn reply_sk(generation_id: &str) -> String {
        format!("REPLY#{generation_id}")
    }

    fn node_sk(replica_id: &ReplicaId) -> String {
        format!("NODE#{}", replica_id.as_str())
    }

    pub(crate) async fn register(
        &self,
        user_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        let id = new_outlet_id();
        let exp_s = self.now_s().saturating_add(config.registration_ttl_secs());
        self.db
            .put_item()
            .table_name(&self.table)
            .item("pk", AttributeValue::S(self.reg_pk(&id)))
            .item("sk", AttributeValue::S("META".to_owned()))
            .item("user_id", AttributeValue::S(user_id.to_owned()))
            .item("sub", AttributeValue::S(sub.to_owned()))
            .item("client_id", AttributeValue::S(client_id.to_owned()))
            .item("expires_at", AttributeValue::N(exp_s.to_string()))
            .send()
            .await
            .context("register outlet stream in dynamodb")?;
        Ok(id)
    }

    pub(crate) async fn ensure_for_user(
        &self,
        binding_hash: &str,
        user_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        self.ensure_bound("agent", binding_hash, user_id, sub, client_id, config)
            .await
    }

    pub(crate) async fn ensure_for_generation(
        &self,
        binding_hash: &str,
        user_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        self.ensure_bound("msg", binding_hash, user_id, sub, client_id, config)
            .await
    }

    async fn ensure_bound(
        &self,
        kind: &str,
        binding_hash: &str,
        user_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<String> {
        let now_s = self.now_s();
        let exp_s = now_s.saturating_add(config.registration_ttl_secs());
        let bind_pk = self.bind_pk(kind, binding_hash);

        for _ in 0..4 {
            let existing = self
                .db
                .get_item()
                .table_name(&self.table)
                .consistent_read(true)
                .key("pk", AttributeValue::S(bind_pk.clone()))
                .key("sk", AttributeValue::S("META".to_owned()))
                .send()
                .await
                .context("read outlet binding in dynamodb")?;
            if let Some(item) = existing.item()
                && attr_u64(item, "expires_at").is_some_and(|e| e > now_s)
                && attr_s(item, "user_id") == Some(user_id)
                && attr_s(item, "sub") == Some(sub)
                && attr_s(item, "client_id") == Some(client_id)
                && let Some(outlet_id) = attr_s(item, "outlet_id").map(str::to_owned)
                && self
                    .refresh_reg(&outlet_id, user_id, sub, client_id, exp_s)
                    .await?
            {
                let _ = self
                    .db
                    .update_item()
                    .table_name(&self.table)
                    .key("pk", AttributeValue::S(bind_pk.clone()))
                    .key("sk", AttributeValue::S("META".to_owned()))
                    .update_expression("SET expires_at = :exp")
                    .condition_expression("outlet_id = :oid")
                    .expression_attribute_values(":exp", AttributeValue::N(exp_s.to_string()))
                    .expression_attribute_values(":oid", AttributeValue::S(outlet_id.clone()))
                    .send()
                    .await;
                return Ok(outlet_id);
            }

            let candidate = new_outlet_id();
            let tx = self
                .db
                .transact_write_items()
                .transact_items(
                    TransactWriteItem::builder()
                        .put(
                            Put::builder()
                                .table_name(&self.table)
                                .item("pk", AttributeValue::S(self.reg_pk(&candidate)))
                                .item("sk", AttributeValue::S("META".to_owned()))
                                .item("user_id", AttributeValue::S(user_id.to_owned()))
                                .item("sub", AttributeValue::S(sub.to_owned()))
                                .item("client_id", AttributeValue::S(client_id.to_owned()))
                                .item("expires_at", AttributeValue::N(exp_s.to_string()))
                                .condition_expression("attribute_not_exists(pk)")
                                .build()
                                .expect("reg put builds"),
                        )
                        .build(),
                )
                .transact_items(
                    TransactWriteItem::builder()
                        .put(
                            Put::builder()
                                .table_name(&self.table)
                                .item("pk", AttributeValue::S(bind_pk.clone()))
                                .item("sk", AttributeValue::S("META".to_owned()))
                                .item("outlet_id", AttributeValue::S(candidate.clone()))
                                .item("user_id", AttributeValue::S(user_id.to_owned()))
                                .item("sub", AttributeValue::S(sub.to_owned()))
                                .item("client_id", AttributeValue::S(client_id.to_owned()))
                                .item("expires_at", AttributeValue::N(exp_s.to_string()))
                                .condition_expression(
                                    "attribute_not_exists(pk) OR expires_at <= :now OR user_id <> :uid OR #sub <> :sub OR client_id <> :cid",
                                )
                                .expression_attribute_names("#sub", "sub")
                                .expression_attribute_values(":now", AttributeValue::N(now_s.to_string()))
                                .expression_attribute_values(":uid", AttributeValue::S(user_id.to_owned()))
                                .expression_attribute_values(":sub", AttributeValue::S(sub.to_owned()))
                                .expression_attribute_values(":cid", AttributeValue::S(client_id.to_owned()))
                                .build()
                                .expect("binding put builds"),
                        )
                        .build(),
                )
                .send()
                .await;

            match tx {
                Ok(_) => return Ok(candidate),
                Err(err) if is_tx_canceled(&err) => continue,
                Err(err) => return Err(err).context("ensure bound outlet in dynamodb"),
            }
        }
        anyhow::bail!("exhausted retries ensuring bound outlet in dynamodb")
    }

    async fn refresh_reg(
        &self,
        outlet_id: &str,
        user_id: &str,
        sub: &str,
        client_id: &str,
        exp_s: u64,
    ) -> anyhow::Result<bool> {
        let now_s = self.now_s();
        let res = self
            .db
            .update_item()
            .table_name(&self.table)
            .key("pk", AttributeValue::S(self.reg_pk(outlet_id)))
            .key("sk", AttributeValue::S("META".to_owned()))
            .update_expression("SET expires_at = :exp")
            .condition_expression(
                "user_id = :uid AND #sub = :sub AND client_id = :cid AND expires_at > :now",
            )
            .expression_attribute_names("#sub", "sub")
            .expression_attribute_values(":exp", AttributeValue::N(exp_s.to_string()))
            .expression_attribute_values(":uid", AttributeValue::S(user_id.to_owned()))
            .expression_attribute_values(":sub", AttributeValue::S(sub.to_owned()))
            .expression_attribute_values(":cid", AttributeValue::S(client_id.to_owned()))
            .expression_attribute_values(":now", AttributeValue::N(now_s.to_string()))
            .send()
            .await;
        match res {
            Ok(_) => Ok(true),
            Err(err) if is_conditional_check_failed_update(&err) => Ok(false),
            Err(err) => Err(err).context("refresh outlet registration in dynamodb"),
        }
    }

    pub(crate) async fn authorized(
        &self,
        id: &str,
        user_id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<bool> {
        let exp_s = self.now_s().saturating_add(config.registration_ttl_secs());
        self.refresh_reg(id, user_id, sub, client_id, exp_s).await
    }

    pub(crate) async fn agent(
        &self,
        id: &str,
        sub: &str,
        client_id: &str,
        config: Config,
    ) -> anyhow::Result<Option<String>> {
        let now_s = self.now_s();
        let res = self
            .db
            .get_item()
            .table_name(&self.table)
            .consistent_read(true)
            .key("pk", AttributeValue::S(self.reg_pk(id)))
            .key("sk", AttributeValue::S("META".to_owned()))
            .send()
            .await
            .context("lookup outlet agent in dynamodb")?;
        let Some(item) = res.item() else {
            return Ok(None);
        };
        if !attr_u64(item, "expires_at").is_some_and(|e| e > now_s) {
            return Ok(None);
        }
        if attr_s(item, "sub") != Some(sub) || attr_s(item, "client_id") != Some(client_id) {
            return Ok(None);
        }
        let Some(user_id) = attr_s(item, "user_id").map(str::to_owned) else {
            return Ok(None);
        };
        let exp_s = now_s.saturating_add(config.registration_ttl_secs());
        let _ = self
            .refresh_reg(id, &user_id, sub, client_id, exp_s)
            .await?;
        Ok(Some(user_id))
    }

    pub(crate) async fn registered_agent(&self, id: &str) -> anyhow::Result<Option<String>> {
        let now_s = self.now_s();
        let res = self
            .db
            .get_item()
            .table_name(&self.table)
            .consistent_read(true)
            .key("pk", AttributeValue::S(self.reg_pk(id)))
            .key("sk", AttributeValue::S("META".to_owned()))
            .send()
            .await
            .context("lookup registered outlet agent in dynamodb")?;
        let Some(item) = res.item() else {
            return Ok(None);
        };
        if !attr_u64(item, "expires_at").is_some_and(|e| e > now_s) {
            return Ok(None);
        }
        Ok(attr_s(item, "user_id").map(str::to_owned))
    }

    pub(crate) async fn publish(
        &self,
        id: &str,
        user_id: &str,
        generation_id: &str,
        kind: EventKind,
        payload: &Value,
        config: Config,
    ) -> anyhow::Result<String> {
        let payload_json =
            serde_json::to_string(payload).context("serialize stream event payload")?;
        let chunks = if payload_json.len() > MAX_CHUNK_BYTES {
            let parts = split_utf8_chunks(&payload_json, MAX_CHUNK_BYTES);
            if parts.len() > MAX_TX_CHUNKS {
                return Err(TransportError::InvalidInput {
                    message: format!(
                        "serialized reply exceeds DynamoDB transaction chunk cap ({} chunks > {MAX_TX_CHUNKS})",
                        parts.len()
                    ),
                }
                .into());
            }
            parts
        } else {
            Vec::new()
        };

        let now_ms = self.now_ms();
        let now_s = now_ms / 1000;
        let event_exp_s = now_s.saturating_add(config.event_retention_secs());
        let reply_exp_s = now_s.saturating_add(config.reply_ttl_secs());
        let reg_exp_s = now_s.saturating_add(config.registration_ttl_secs());

        let mut candidate = StreamId { ms: now_ms, seq: 0 };
        let stream_pk = self.stream_pk(id);
        let reply_sk = Self::reply_sk(generation_id);

        for _ in 0..MAX_TX_RETRIES {
            let event_id = candidate.to_string();
            let event_sk = format_event_sk(candidate);

            let mut evt_put = Put::builder()
                .table_name(&self.table)
                .item("pk", AttributeValue::S(stream_pk.clone()))
                .item("sk", AttributeValue::S(event_sk.clone()))
                .item("event_id", AttributeValue::S(event_id.clone()))
                .item("kind", AttributeValue::S(kind.as_str().to_owned()))
                .item("generation_id", AttributeValue::S(generation_id.to_owned()))
                .item("created_at_ms", AttributeValue::N(now_ms.to_string()))
                .item("expires_at", AttributeValue::N(event_exp_s.to_string()))
                .condition_expression("attribute_not_exists(sk)");

            if chunks.is_empty() {
                evt_put = evt_put.item("payload_json", AttributeValue::S(payload_json.clone()));
            } else {
                evt_put = evt_put.item("chunk_count", AttributeValue::N(chunks.len().to_string()));
            }

            let mut tx = self
                .db
                .transact_write_items()
                .transact_items(
                    TransactWriteItem::builder()
                        .condition_check(
                            ConditionCheck::builder()
                                .table_name(&self.table)
                                .key("pk", AttributeValue::S(self.reg_pk(id)))
                                .key("sk", AttributeValue::S("META".to_owned()))
                                .condition_expression("user_id = :uid AND expires_at > :now")
                                .expression_attribute_values(
                                    ":uid",
                                    AttributeValue::S(user_id.to_owned()),
                                )
                                .expression_attribute_values(
                                    ":now",
                                    AttributeValue::N(now_s.to_string()),
                                )
                                .build()
                                .expect("reg check builds"),
                        )
                        .build(),
                )
                .transact_items(
                    TransactWriteItem::builder()
                        .put(
                            Put::builder()
                                .table_name(&self.table)
                                .item("pk", AttributeValue::S(stream_pk.clone()))
                                .item("sk", AttributeValue::S(reply_sk.clone()))
                                .item("event_id", AttributeValue::S(event_id.clone()))
                                .item("expires_at", AttributeValue::N(reply_exp_s.to_string()))
                                .condition_expression(
                                    "attribute_not_exists(sk) OR expires_at <= :now",
                                )
                                .expression_attribute_values(
                                    ":now",
                                    AttributeValue::N(now_s.to_string()),
                                )
                                .build()
                                .expect("reply guard put builds"),
                        )
                        .build(),
                )
                .transact_items(
                    TransactWriteItem::builder()
                        .put(evt_put.build().expect("event put builds"))
                        .build(),
                );

            for (idx, part) in chunks.iter().enumerate() {
                tx = tx.transact_items(
                    TransactWriteItem::builder()
                        .put(
                            Put::builder()
                                .table_name(&self.table)
                                .item("pk", AttributeValue::S(stream_pk.clone()))
                                .item("sk", AttributeValue::S(format_chunk_sk(candidate, idx)))
                                .item("chunk", AttributeValue::S((*part).to_owned()))
                                .item("expires_at", AttributeValue::N(event_exp_s.to_string()))
                                .condition_expression("attribute_not_exists(sk)")
                                .build()
                                .expect("chunk put builds"),
                        )
                        .build(),
                );
            }

            match tx.send().await {
                Ok(_) => {
                    let _ = self
                        .db
                        .update_item()
                        .table_name(&self.table)
                        .key("pk", AttributeValue::S(self.reg_pk(id)))
                        .key("sk", AttributeValue::S("META".to_owned()))
                        .update_expression("SET expires_at = :exp")
                        .condition_expression("user_id = :uid AND expires_at > :now")
                        .expression_attribute_values(
                            ":exp",
                            AttributeValue::N(reg_exp_s.to_string()),
                        )
                        .expression_attribute_values(":uid", AttributeValue::S(user_id.to_owned()))
                        .expression_attribute_values(":now", AttributeValue::N(now_s.to_string()))
                        .send()
                        .await;
                    return Ok(event_id);
                }
                Err(err) => {
                    let Some(reasons) = tx_cancel_reasons(&err) else {
                        return Err(err).context("publish outlet event to dynamodb");
                    };
                    let reg_failed = reasons
                        .first()
                        .is_some_and(|c| *c == "ConditionalCheckFailed");
                    if reg_failed {
                        return match self.registered_agent(id).await? {
                            Some(owner) if owner != user_id => {
                                Err(TransportError::AgentMismatch.into())
                            }
                            None => Err(TransportError::StreamNotFound.into()),
                            Some(_) => {
                                candidate =
                                    next_stream_id(candidate).context("stream id overflow")?;
                                continue;
                            }
                        };
                    }
                    let reply_failed = reasons
                        .get(1)
                        .is_some_and(|c| *c == "ConditionalCheckFailed");
                    if reply_failed {
                        let existing = self
                            .db
                            .get_item()
                            .table_name(&self.table)
                            .consistent_read(true)
                            .key("pk", AttributeValue::S(stream_pk.clone()))
                            .key("sk", AttributeValue::S(reply_sk.clone()))
                            .send()
                            .await
                            .context("read existing reply guard in dynamodb")?;
                        if let Some(item) = existing.item()
                            && let Some(existing_id) = attr_s(item, "event_id")
                        {
                            return Ok(existing_id.to_owned());
                        }
                        continue;
                    }
                    let evt_failed = reasons
                        .get(2)
                        .is_some_and(|c| *c == "ConditionalCheckFailed");
                    if evt_failed {
                        candidate = next_stream_id(candidate).context("stream id overflow")?;
                        continue;
                    }
                    return Err(err).context("publish outlet event transaction canceled");
                }
            }
        }
        anyhow::bail!("exhausted retries allocating event id in dynamodb")
    }

    pub(crate) async fn read(
        &self,
        id: &str,
        after: StreamId,
        config: Config,
    ) -> anyhow::Result<Vec<Event>> {
        let Some(after_next) = next_stream_id(after) else {
            return Ok(Vec::new());
        };
        let now_ms = self.now_ms();
        let cutoff_ms = now_ms.saturating_sub(config.event_retention_ms);
        let floor = StreamId {
            ms: cutoff_ms,
            seq: 0,
        };
        let start = after_next.max(floor);
        let start_sk = format_event_sk(start);
        // '$' (0x24) sorts immediately after '#' (0x23), bounding the query strictly to EVT#.
        let end_sk = "EVT$".to_owned();

        let res = self
            .db
            .query()
            .table_name(&self.table)
            .consistent_read(true)
            .key_condition_expression("pk = :pk AND sk BETWEEN :start AND :end")
            .expression_attribute_values(":pk", AttributeValue::S(self.stream_pk(id)))
            .expression_attribute_values(":start", AttributeValue::S(start_sk))
            .expression_attribute_values(":end", AttributeValue::S(end_sk))
            .limit(i32::try_from(config.read_limit).unwrap_or(i32::MAX))
            .send()
            .await
            .context("read outlet stream events from dynamodb")?;

        let mut events = Vec::with_capacity(res.items().len());
        for item in res.items() {
            let Some(event_id) = attr_s(item, "event_id") else {
                continue;
            };
            let parsed_id = match StreamId::parse_canonical(event_id) {
                Ok(sid) => sid,
                Err(_) => continue,
            };
            if parsed_id.ms < cutoff_ms {
                continue;
            }
            let Some(kind) = attr_s(item, "kind") else {
                continue;
            };
            let raw_payload = if let Some(inline) = attr_s(item, "payload_json") {
                inline.to_owned()
            } else if let Some(chunk_count) = attr_u64(item, "chunk_count") {
                self.read_chunks(id, parsed_id, chunk_count as usize)
                    .await?
            } else {
                anyhow::bail!("stream event {event_id} missing payload_json and chunk_count");
            };
            let payload: Value =
                serde_json::from_str(&raw_payload).context("parse stream event payload")?;
            events.push(Event {
                id: event_id.to_owned(),
                kind: kind.to_owned(),
                payload,
            });
        }
        Ok(events)
    }

    async fn read_chunks(
        &self,
        id: &str,
        stream_id: StreamId,
        expected: usize,
    ) -> anyhow::Result<String> {
        let start = format_chunk_sk(stream_id, 0);
        let end = format_chunk_sk(stream_id, expected.saturating_sub(1));
        let res = self
            .db
            .query()
            .table_name(&self.table)
            .consistent_read(true)
            .key_condition_expression("pk = :pk AND sk BETWEEN :start AND :end")
            .expression_attribute_values(":pk", AttributeValue::S(self.stream_pk(id)))
            .expression_attribute_values(":start", AttributeValue::S(start))
            .expression_attribute_values(":end", AttributeValue::S(end))
            .send()
            .await
            .context("read oversized reply chunks from dynamodb")?;

        if res.items().len() != expected {
            anyhow::bail!(
                "incomplete chunked reply for {stream_id}: got {} of {expected} chunks",
                res.items().len()
            );
        }
        let mut combined = String::with_capacity(expected * MAX_CHUNK_BYTES);
        for item in res.items() {
            let chunk = attr_s(item, "chunk").context("chunk item missing chunk attribute")?;
            combined.push_str(chunk);
        }
        Ok(combined)
    }
}

impl RouteStore for DynamoBackend {
    fn put_route<'a>(
        &'a self,
        outlet_id: &'a str,
        replica_id: &'a ReplicaId,
        push_url: &'a PushUrl,
        expires_at_s: u64,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            self.db
                .put_item()
                .table_name(&self.table)
                .item("pk", AttributeValue::S(self.sub_pk(outlet_id)))
                .item("sk", AttributeValue::S(Self::node_sk(replica_id)))
                .item(
                    "replica_id",
                    AttributeValue::S(replica_id.as_str().to_owned()),
                )
                .item("push_url", AttributeValue::S(push_url.as_str().to_owned()))
                .item("expires_at", AttributeValue::N(expires_at_s.to_string()))
                .send()
                .await
                .context("register live subscriber route in dynamodb")?;
            Ok(())
        })
    }

    fn delete_route<'a>(
        &'a self,
        outlet_id: &'a str,
        replica_id: &'a ReplicaId,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            self.db
                .delete_item()
                .table_name(&self.table)
                .key("pk", AttributeValue::S(self.sub_pk(outlet_id)))
                .key("sk", AttributeValue::S(Self::node_sk(replica_id)))
                .send()
                .await
                .context("delete live subscriber route in dynamodb")?;
            Ok(())
        })
    }

    fn list_routes<'a>(
        &'a self,
        outlet_id: &'a str,
        consistent: bool,
        allowed_hosts: &'a AllowedPushHosts,
    ) -> BoxFuture<'a, anyhow::Result<Vec<SubscriberRoute>>> {
        Box::pin(async move {
            let now_s = self.now_s();
            let res = self
                .db
                .query()
                .table_name(&self.table)
                .consistent_read(consistent)
                .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
                .expression_attribute_values(":pk", AttributeValue::S(self.sub_pk(outlet_id)))
                .expression_attribute_values(":prefix", AttributeValue::S("NODE#".to_owned()))
                .send()
                .await
                .context("list live subscriber routes from dynamodb")?;

            let mut routes = Vec::with_capacity(res.items().len());
            for item in res.items() {
                let Some(exp) = attr_u64(item, "expires_at") else {
                    continue;
                };
                if exp <= now_s {
                    continue;
                }
                let Some(raw_replica) = attr_s(item, "replica_id") else {
                    continue;
                };
                let Some(raw_url) = attr_s(item, "push_url") else {
                    continue;
                };
                let Ok(replica_id) = ReplicaId::parse(raw_replica) else {
                    continue;
                };
                let Ok(push_url) = PushUrl::parse(raw_url, allowed_hosts) else {
                    log::warn!(
                        outlet_id,
                        replica_id:% = replica_id;
                        "ignoring subscriber route rejected by LIVE_PUSH_ALLOWED_HOSTS"
                    );
                    continue;
                };
                routes.push(SubscriberRoute {
                    replica_id,
                    push_url,
                    expires_at_s: exp,
                });
            }
            Ok(routes)
        })
    }
}

fn tx_cancel_reasons(err: &SdkError<TransactWriteItemsError>) -> Option<Vec<&str>> {
    if let SdkError::ServiceError(se) = err
        && let TransactWriteItemsError::TransactionCanceledException(tce) = se.err()
    {
        return Some(
            tce.cancellation_reasons()
                .iter()
                .map(|r| r.code().unwrap_or("None"))
                .collect(),
        );
    }
    None
}

fn is_tx_canceled(err: &SdkError<TransactWriteItemsError>) -> bool {
    tx_cancel_reasons(err).is_some()
}

fn is_conditional_check_failed_update(
    err: &SdkError<aws_sdk_dynamodb::operation::update_item::UpdateItemError>,
) -> bool {
    matches!(
        err,
        SdkError::ServiceError(se)
            if matches!(
                se.err(),
                aws_sdk_dynamodb::operation::update_item::UpdateItemError::ConditionalCheckFailedException(_)
            )
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_sort_keys_preserve_order_through_u64_max() {
        let a = StreamId { ms: 0, seq: 0 };
        let b = StreamId { ms: 1, seq: 9 };
        let c = StreamId { ms: 1, seq: 10 };
        let d = StreamId {
            ms: u64::MAX - 1,
            seq: u64::MAX,
        };
        let e = StreamId {
            ms: u64::MAX,
            seq: 0,
        };
        let f = StreamId::MAX;

        let keys: Vec<String> = [a, b, c, d, e, f]
            .into_iter()
            .map(format_event_sk)
            .collect();
        for w in keys.windows(2) {
            assert!(w[0] < w[1], "expected {} < {}", w[0], w[1]);
        }
        assert!(format_event_sk(f).as_str() < "EVT$");
        assert_eq!(next_stream_id(d), Some(e));
        assert_eq!(next_stream_id(f), None);
    }

    #[test]
    fn chunk_splitting_respects_utf8_boundaries() {
        let s = "aé🚀b".repeat(10);
        let parts = split_utf8_chunks(&s, 7);
        assert!(parts.iter().all(|p| p.len() <= 7));
        assert_eq!(parts.concat(), s);
    }
}
