use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::delete_item::DeleteItemError;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateGlobalSecondaryIndexAction,
    GlobalSecondaryIndex, GlobalSecondaryIndexUpdate, IndexStatus, KeySchemaElement, KeyType,
    Projection, ProjectionType, ReturnValue, ScalarAttributeType, TimeToLiveSpecification,
};
use sha2::{Digest, Sha256};

/// Global secondary index mapping `(sub: S, pk: S)` for per-user listing and revocation.
pub const AUTH_SUB_GSI_NAME: &str = "sub-pk-index";

#[derive(Clone)]
pub(crate) enum AuthStore {
    Dynamo { client: DynamoClient, table: String },
    Memory(Arc<Mutex<MemStore>>),
}

#[derive(Default)]
pub(crate) struct MemStore {
    auth_codes: HashMap<String, AuthCodeRecord>,
    device_codes: HashMap<String, DeviceCodeRecord>,
    user_codes: HashMap<String, UserCodeLookup>,
    refresh_tokens: HashMap<String, RefreshTokenLookup>,
    refresh_families: HashMap<String, RefreshFamilyRecord>,
    revoked_before_issue: HashSet<String>,
    sessions: HashMap<String, SessionRecord>,
}

#[derive(Clone, Debug)]
pub(crate) struct AuthCodeRecord {
    pub client_id: String,
    pub redirect_uri: String,
    pub code_challenge: String,
    pub sub: String,
    pub scopes: Vec<String>,
    pub nonce: Option<String>,
    pub family_id: String,
    pub used: bool,
    pub expires_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeviceStatus {
    Pending,
    Approved,
    Denied,
    Consumed,
}

impl DeviceStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Denied => "denied",
            Self::Consumed => "consumed",
        }
    }

    fn from_str(s: &str) -> Option<Self> {
        match s {
            "pending" => Some(Self::Pending),
            "approved" => Some(Self::Approved),
            "denied" => Some(Self::Denied),
            "consumed" => Some(Self::Consumed),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DeviceCodeRecord {
    pub client_id: String,
    pub user_code_norm: String,
    pub scopes: Vec<String>,
    pub status: DeviceStatus,
    pub sub: Option<String>,
    pub interval: u64,
    pub last_polled_at: Option<u64>,
    pub expires_at: u64,
}

#[derive(Clone, Debug)]
struct UserCodeLookup {
    device_code_hash: String,
    expires_at: u64,
}

#[derive(Clone, Debug)]
struct RefreshTokenLookup {
    family_id: String,
    generation: u64,
    expires_at: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct RefreshFamilyRecord {
    pub family_id: String,
    pub sub: String,
    pub client_id: String,
    pub scopes: Vec<String>,
    pub active_token_hash: String,
    pub generation: u64,
    pub created_at: u64,
    pub revoked: bool,
    pub expires_at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveRefreshFamily {
    pub family_id: String,
    pub client_id: String,
    pub scopes: Vec<String>,
    pub generation: u64,
    pub created_at: u64,
    pub expires_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RevokeFamilyOutcome {
    Revoked,
    NotFound,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RevokeAllOutcome {
    pub revoked_families: usize,
    pub revoked_browser_sessions: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct SessionRecord {
    pub sub: String,
    pub csrf_hash: String,
    pub created_at: u64,
    pub expires_at: u64,
}

pub(crate) enum ConsumeAuthCodeOutcome {
    Consumed(AuthCodeRecord),
    Replay(String),
    MissingOrExpired,
}

#[tokio::test]
async fn replay_between_code_consumption_and_issuance_blocks_the_family() {
    let store = AuthStore::memory();
    store.revoke_family("racing").await.unwrap();
    let family = RefreshFamilyRecord {
        family_id: "racing".into(),
        sub: "user".into(),
        client_id: "web".into(),
        scopes: vec!["tasks:read".into()],
        active_token_hash: "first".into(),
        generation: 1,
        created_at: crate::keys::now_epoch_secs(),
        revoked: false,
        expires_at: crate::keys::now_epoch_secs() + 300,
    };
    assert!(store.create_refresh_family(family, "first").await.is_err());
}

pub(crate) enum ApproveDeviceOutcome {
    Updated(DeviceStatus),
    NotFoundOrExpired,
}

pub(crate) enum PollDeviceOutcome {
    Approved(DeviceCodeRecord),
    AuthorizationPending,
    SlowDown,
    AccessDenied,
    ExpiredToken,
    InvalidGrant,
}

pub(crate) enum RotateRefreshOutcome {
    Rotated {
        sub: String,
        effective_scopes: Vec<String>,
    },
    InvalidScope,
    InvalidGrant,
    ReplayRevoked,
}

pub(crate) fn sha256_hex(input: &str) -> String {
    hex::encode(Sha256::digest(input.as_bytes()))
}

fn auth_code_pk(hash: &str) -> String {
    format!("auth_code#{hash}")
}

fn device_code_pk(hash: &str) -> String {
    format!("device_code#{hash}")
}

fn user_code_pk(norm: &str) -> String {
    format!("user_code#{norm}")
}

fn refresh_pk(hash: &str) -> String {
    format!("refresh#{hash}")
}

fn refresh_family_pk(family_id: &str) -> String {
    format!("refresh_family#{family_id}")
}

fn session_pk(hash: &str) -> String {
    format!("session#{hash}")
}

fn attr_s<'a>(item: &'a HashMap<String, AttributeValue>, key: &str) -> Option<&'a str> {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
}

fn attr_u64(item: &HashMap<String, AttributeValue>, key: &str) -> Option<u64> {
    item.get(key)
        .and_then(|v| v.as_n().ok())
        .and_then(|s| s.parse::<u64>().ok())
}

fn attr_bool(item: &HashMap<String, AttributeValue>, key: &str) -> Option<bool> {
    item.get(key).and_then(|v| v.as_bool().ok().copied())
}

fn is_conditional_check_failed(err: &SdkError<UpdateItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(service_err.err(), UpdateItemError::ConditionalCheckFailedException(_))
    )
}

fn is_delete_conditional_check_failed(err: &SdkError<DeleteItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(service_err.err(), DeleteItemError::ConditionalCheckFailedException(_))
    )
}

fn parse_scopes_field(raw: &str) -> Vec<String> {
    raw.split_whitespace()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

fn sub_pk_key_schema() -> anyhow::Result<Vec<KeySchemaElement>> {
    Ok(vec![
        KeySchemaElement::builder()
            .attribute_name("sub")
            .key_type(KeyType::Hash)
            .build()?,
        KeySchemaElement::builder()
            .attribute_name("pk")
            .key_type(KeyType::Range)
            .build()?,
    ])
}

async fn wait_for_sub_gsi_active(client: &DynamoClient, table_name: &str) -> anyhow::Result<()> {
    for _ in 0..120 {
        let desc = client
            .describe_table()
            .table_name(table_name)
            .send()
            .await
            .context("dynamodb describe_table while waiting for sub-pk-index")?;
        if let Some(table) = desc.table()
            && let Some(gsi) = table
                .global_secondary_indexes()
                .iter()
                .find(|g| g.index_name() == Some(AUTH_SUB_GSI_NAME))
            && gsi.index_status() == Some(&IndexStatus::Active)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    bail!("timed out waiting for GSI {AUTH_SUB_GSI_NAME} on {table_name} to become ACTIVE");
}

/// Ensures the DynamoDB auth table `(pk: S)` exists with the `sub-pk-index`
/// GSI `(sub: S, pk: S)` and TTL enabled on `expires_at`. Idempotent: ignores
/// `ResourceInUseException` and adds `sub-pk-index` if missing on legacy tables.
pub async fn ensure_auth_table(client: &DynamoClient, table_name: &str) -> anyhow::Result<()> {
    let sub_gsi = GlobalSecondaryIndex::builder()
        .index_name(AUTH_SUB_GSI_NAME)
        .set_key_schema(Some(sub_pk_key_schema()?))
        .projection(
            Projection::builder()
                .projection_type(ProjectionType::All)
                .build(),
        )
        .build()?;

    let create = client
        .create_table()
        .table_name(table_name)
        .billing_mode(BillingMode::PayPerRequest)
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()?,
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("sub")
                .attribute_type(ScalarAttributeType::S)
                .build()?,
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()?,
        )
        .global_secondary_indexes(sub_gsi)
        .send()
        .await;

    match create {
        Ok(_) => {
            wait_for_sub_gsi_active(client, table_name).await?;
        }
        Err(SdkError::ServiceError(err)) if err.err().is_resource_in_use_exception() => {
            let desc = client
                .describe_table()
                .table_name(table_name)
                .send()
                .await
                .with_context(|| format!("failed to describe auth table {table_name}"))?;
            let existing_gsi = desc.table().and_then(|t| {
                t.global_secondary_indexes()
                    .iter()
                    .find(|g| g.index_name() == Some(AUTH_SUB_GSI_NAME))
            });
            match existing_gsi {
                Some(g) if g.index_status() == Some(&IndexStatus::Active) => {}
                Some(_) => {
                    wait_for_sub_gsi_active(client, table_name).await?;
                }
                None => {
                    let action = CreateGlobalSecondaryIndexAction::builder()
                        .index_name(AUTH_SUB_GSI_NAME)
                        .set_key_schema(Some(sub_pk_key_schema()?))
                        .projection(
                            Projection::builder()
                                .projection_type(ProjectionType::All)
                                .build(),
                        )
                        .build()?;
                    let update = client
                        .update_table()
                        .table_name(table_name)
                        .attribute_definitions(
                            AttributeDefinition::builder()
                                .attribute_name("pk")
                                .attribute_type(ScalarAttributeType::S)
                                .build()?,
                        )
                        .attribute_definitions(
                            AttributeDefinition::builder()
                                .attribute_name("sub")
                                .attribute_type(ScalarAttributeType::S)
                                .build()?,
                        )
                        .global_secondary_index_updates(
                            GlobalSecondaryIndexUpdate::builder().create(action).build(),
                        )
                        .send()
                        .await;
                    match update {
                        Ok(_) => {}
                        Err(SdkError::ServiceError(uerr))
                            if uerr.err().is_resource_in_use_exception() => {}
                        Err(uerr) => {
                            bail!(
                                "failed to add GSI {AUTH_SUB_GSI_NAME} to auth table {table_name}: {}",
                                aws_sdk_dynamodb::error::DisplayErrorContext(&uerr)
                            );
                        }
                    }
                    wait_for_sub_gsi_active(client, table_name).await?;
                }
            }
        }
        Err(err) => bail!("failed to create auth table {table_name}: {err}"),
    }

    let _ = client
        .update_time_to_live()
        .table_name(table_name)
        .time_to_live_specification(
            TimeToLiveSpecification::builder()
                .enabled(true)
                .attribute_name("expires_at")
                .build()?,
        )
        .send()
        .await;

    Ok(())
}

impl AuthStore {
    pub fn dynamodb(client: DynamoClient, table: String) -> Self {
        Self::Dynamo { client, table }
    }

    pub fn memory() -> Self {
        Self::Memory(Arc::new(Mutex::new(MemStore::default())))
    }

    pub async fn put_auth_code(
        &self,
        code_hash: &str,
        record: AuthCodeRecord,
    ) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                guard.auth_codes.insert(code_hash.to_owned(), record);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                let mut req = client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(auth_code_pk(code_hash)))
                    .item("client_id", AttributeValue::S(record.client_id))
                    .item("redirect_uri", AttributeValue::S(record.redirect_uri))
                    .item("code_challenge", AttributeValue::S(record.code_challenge))
                    .item("sub", AttributeValue::S(record.sub))
                    .item("scopes", AttributeValue::S(record.scopes.join(" ")))
                    .item("family_id", AttributeValue::S(record.family_id))
                    .item("used", AttributeValue::Bool(record.used))
                    .item(
                        "expires_at",
                        AttributeValue::N(record.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)");
                if let Some(nonce) = record.nonce {
                    req = req.item("nonce", AttributeValue::S(nonce));
                }
                req.send().await.context("dynamodb put_auth_code")?;
                Ok(())
            }
        }
    }

    pub async fn consume_auth_code(
        &self,
        code_hash: &str,
        now: u64,
    ) -> anyhow::Result<ConsumeAuthCodeOutcome> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                let Some(entry) = guard.auth_codes.get_mut(code_hash) else {
                    return Ok(ConsumeAuthCodeOutcome::MissingOrExpired);
                };
                if entry.expires_at <= now {
                    guard.auth_codes.remove(code_hash);
                    return Ok(ConsumeAuthCodeOutcome::MissingOrExpired);
                }
                if entry.used {
                    return Ok(ConsumeAuthCodeOutcome::Replay(entry.family_id.clone()));
                }
                entry.used = true;
                Ok(ConsumeAuthCodeOutcome::Consumed(entry.clone()))
            }
            Self::Dynamo { client, table } => {
                let pk = auth_code_pk(code_hash);
                let update = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .update_expression("SET #used = :true")
                    .condition_expression(
                        "attribute_exists(pk) AND #used = :false AND expires_at > :now",
                    )
                    .expression_attribute_names("#used", "used")
                    .expression_attribute_values(":true", AttributeValue::Bool(true))
                    .expression_attribute_values(":false", AttributeValue::Bool(false))
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .return_values(ReturnValue::AllNew)
                    .send()
                    .await;

                match update {
                    Ok(out) => {
                        let attrs = out
                            .attributes()
                            .context("missing updated auth code attrs")?;
                        Ok(ConsumeAuthCodeOutcome::Consumed(parse_auth_code_item(
                            attrs,
                        )?))
                    }
                    Err(err) if is_conditional_check_failed(&err) => {
                        let get = client
                            .get_item()
                            .table_name(table)
                            .key("pk", AttributeValue::S(pk))
                            .consistent_read(true)
                            .send()
                            .await
                            .context("dynamodb get_auth_code after conditional failure")?;
                        if let Some(item) = get.item()
                            && let Ok(rec) = parse_auth_code_item(item)
                            && rec.used
                            && rec.expires_at > now
                        {
                            return Ok(ConsumeAuthCodeOutcome::Replay(rec.family_id));
                        }
                        Ok(ConsumeAuthCodeOutcome::MissingOrExpired)
                    }
                    Err(err) => bail!("dynamodb consume_auth_code: {err}"),
                }
            }
        }
    }

    pub async fn put_device_code(
        &self,
        device_code_hash: &str,
        record: DeviceCodeRecord,
    ) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                guard.user_codes.insert(
                    record.user_code_norm.clone(),
                    UserCodeLookup {
                        device_code_hash: device_code_hash.to_owned(),
                        expires_at: record.expires_at,
                    },
                );
                guard
                    .device_codes
                    .insert(device_code_hash.to_owned(), record);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(device_code_pk(device_code_hash)))
                    .item("client_id", AttributeValue::S(record.client_id))
                    .item(
                        "user_code_norm",
                        AttributeValue::S(record.user_code_norm.clone()),
                    )
                    .item("scopes", AttributeValue::S(record.scopes.join(" ")))
                    .item(
                        "status",
                        AttributeValue::S(record.status.as_str().to_owned()),
                    )
                    .item("interval", AttributeValue::N(record.interval.to_string()))
                    .item(
                        "expires_at",
                        AttributeValue::N(record.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .context("dynamodb put_device_code")?;

                client
                    .put_item()
                    .table_name(table)
                    .item(
                        "pk",
                        AttributeValue::S(user_code_pk(&record.user_code_norm)),
                    )
                    .item(
                        "device_code_hash",
                        AttributeValue::S(device_code_hash.to_owned()),
                    )
                    .item(
                        "expires_at",
                        AttributeValue::N(record.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .context("dynamodb put_user_code")?;
                Ok(())
            }
        }
    }

    pub async fn approve_device_code(
        &self,
        user_code_norm: &str,
        sub: &str,
        approve: bool,
        now: u64,
    ) -> anyhow::Result<ApproveDeviceOutcome> {
        let target_status = if approve {
            DeviceStatus::Approved
        } else {
            DeviceStatus::Denied
        };
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                let Some(lookup) = guard.user_codes.remove(user_code_norm) else {
                    return Ok(ApproveDeviceOutcome::NotFoundOrExpired);
                };
                if lookup.expires_at <= now {
                    guard.device_codes.remove(&lookup.device_code_hash);
                    return Ok(ApproveDeviceOutcome::NotFoundOrExpired);
                }
                let Some(dev) = guard.device_codes.get_mut(&lookup.device_code_hash) else {
                    return Ok(ApproveDeviceOutcome::NotFoundOrExpired);
                };
                if dev.expires_at <= now || dev.status != DeviceStatus::Pending {
                    return Ok(ApproveDeviceOutcome::NotFoundOrExpired);
                }
                dev.status = target_status;
                if approve {
                    dev.sub = Some(sub.to_owned());
                }
                Ok(ApproveDeviceOutcome::Updated(target_status))
            }
            Self::Dynamo { client, table } => {
                let del = client
                    .delete_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(user_code_pk(user_code_norm)))
                    .return_values(ReturnValue::AllOld)
                    .send()
                    .await
                    .context("dynamodb consume user_code")?;
                let Some(old) = del.attributes() else {
                    return Ok(ApproveDeviceOutcome::NotFoundOrExpired);
                };
                let Some(device_code_hash) = attr_s(old, "device_code_hash") else {
                    return Ok(ApproveDeviceOutcome::NotFoundOrExpired);
                };
                let expires_at = attr_u64(old, "expires_at").unwrap_or(0);
                if expires_at <= now {
                    return Ok(ApproveDeviceOutcome::NotFoundOrExpired);
                }

                let mut req = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(device_code_pk(device_code_hash)))
                    .condition_expression(
                        "attribute_exists(pk) AND #st = :pending AND expires_at > :now",
                    )
                    .expression_attribute_names("#st", "status")
                    .expression_attribute_values(
                        ":new_st",
                        AttributeValue::S(target_status.as_str().to_owned()),
                    )
                    .expression_attribute_values(
                        ":pending",
                        AttributeValue::S(DeviceStatus::Pending.as_str().to_owned()),
                    )
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()));

                if approve {
                    req = req
                        .update_expression("SET #st = :new_st, #sub = :sub")
                        .expression_attribute_names("#sub", "sub")
                        .expression_attribute_values(":sub", AttributeValue::S(sub.to_owned()));
                } else {
                    req = req.update_expression("SET #st = :new_st");
                }

                match req.send().await {
                    Ok(_) => Ok(ApproveDeviceOutcome::Updated(target_status)),
                    Err(err) if is_conditional_check_failed(&err) => {
                        Ok(ApproveDeviceOutcome::NotFoundOrExpired)
                    }
                    Err(err) => bail!("dynamodb approve_device_code: {err}"),
                }
            }
        }
    }

    pub async fn poll_device_code(
        &self,
        device_code_hash: &str,
        client_id: &str,
        now: u64,
    ) -> anyhow::Result<PollDeviceOutcome> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                let Some(dev) = guard.device_codes.get_mut(device_code_hash) else {
                    return Ok(PollDeviceOutcome::InvalidGrant);
                };
                if dev.client_id != client_id {
                    return Ok(PollDeviceOutcome::InvalidGrant);
                }
                if dev.expires_at <= now {
                    guard.device_codes.remove(device_code_hash);
                    return Ok(PollDeviceOutcome::ExpiredToken);
                }
                match dev.status {
                    DeviceStatus::Pending => {
                        if let Some(last) = dev.last_polled_at
                            && now < last.saturating_add(dev.interval)
                        {
                            dev.last_polled_at = Some(now);
                            return Ok(PollDeviceOutcome::SlowDown);
                        }
                        dev.last_polled_at = Some(now);
                        Ok(PollDeviceOutcome::AuthorizationPending)
                    }
                    DeviceStatus::Denied => {
                        dev.status = DeviceStatus::Consumed;
                        Ok(PollDeviceOutcome::AccessDenied)
                    }
                    DeviceStatus::Approved => {
                        dev.status = DeviceStatus::Consumed;
                        Ok(PollDeviceOutcome::Approved(dev.clone()))
                    }
                    DeviceStatus::Consumed => Ok(PollDeviceOutcome::InvalidGrant),
                }
            }
            Self::Dynamo { client, table } => {
                let pk = device_code_pk(device_code_hash);
                let get = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("dynamodb get_device_code")?;
                let Some(item) = get.item() else {
                    return Ok(PollDeviceOutcome::InvalidGrant);
                };
                let dev = parse_device_code_item(item)?;
                if dev.client_id != client_id {
                    return Ok(PollDeviceOutcome::InvalidGrant);
                }
                if dev.expires_at <= now {
                    return Ok(PollDeviceOutcome::ExpiredToken);
                }
                match dev.status {
                    DeviceStatus::Pending => {
                        let slow = dev
                            .last_polled_at
                            .is_some_and(|last| now < last.saturating_add(dev.interval));
                        let _ = client
                            .update_item()
                            .table_name(table)
                            .key("pk", AttributeValue::S(pk))
                            .update_expression("SET last_polled_at = :now")
                            .condition_expression("attribute_exists(pk) AND #st = :pending")
                            .expression_attribute_names("#st", "status")
                            .expression_attribute_values(
                                ":pending",
                                AttributeValue::S(DeviceStatus::Pending.as_str().to_owned()),
                            )
                            .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                            .send()
                            .await;
                        if slow {
                            Ok(PollDeviceOutcome::SlowDown)
                        } else {
                            Ok(PollDeviceOutcome::AuthorizationPending)
                        }
                    }
                    DeviceStatus::Denied => {
                        let res = client
                            .update_item()
                            .table_name(table)
                            .key("pk", AttributeValue::S(pk))
                            .update_expression("SET #st = :consumed")
                            .condition_expression("attribute_exists(pk) AND #st = :denied")
                            .expression_attribute_names("#st", "status")
                            .expression_attribute_values(
                                ":consumed",
                                AttributeValue::S(DeviceStatus::Consumed.as_str().to_owned()),
                            )
                            .expression_attribute_values(
                                ":denied",
                                AttributeValue::S(DeviceStatus::Denied.as_str().to_owned()),
                            )
                            .send()
                            .await;
                        match res {
                            Ok(_) => Ok(PollDeviceOutcome::AccessDenied),
                            Err(err) if is_conditional_check_failed(&err) => {
                                Ok(PollDeviceOutcome::InvalidGrant)
                            }
                            Err(err) => bail!("dynamodb consume denied device_code: {err}"),
                        }
                    }
                    DeviceStatus::Approved => {
                        let res = client
                            .update_item()
                            .table_name(table)
                            .key("pk", AttributeValue::S(pk))
                            .update_expression("SET #st = :consumed")
                            .condition_expression(
                                "attribute_exists(pk) AND #st = :approved AND expires_at > :now",
                            )
                            .expression_attribute_names("#st", "status")
                            .expression_attribute_values(
                                ":consumed",
                                AttributeValue::S(DeviceStatus::Consumed.as_str().to_owned()),
                            )
                            .expression_attribute_values(
                                ":approved",
                                AttributeValue::S(DeviceStatus::Approved.as_str().to_owned()),
                            )
                            .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                            .return_values(ReturnValue::AllNew)
                            .send()
                            .await;
                        match res {
                            Ok(out) => {
                                let attrs =
                                    out.attributes().context("missing device code attrs")?;
                                Ok(PollDeviceOutcome::Approved(parse_device_code_item(attrs)?))
                            }
                            Err(err) if is_conditional_check_failed(&err) => {
                                Ok(PollDeviceOutcome::InvalidGrant)
                            }
                            Err(err) => bail!("dynamodb consume approved device_code: {err}"),
                        }
                    }
                    DeviceStatus::Consumed => Ok(PollDeviceOutcome::InvalidGrant),
                }
            }
        }
    }

    pub async fn create_refresh_family(
        &self,
        family: RefreshFamilyRecord,
        initial_token_hash: &str,
    ) -> anyhow::Result<()> {
        let lookup = RefreshTokenLookup {
            family_id: family.family_id.clone(),
            generation: family.generation,
            expires_at: family.expires_at,
        };
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                if guard.revoked_before_issue.contains(&family.family_id) {
                    bail!("refresh family revoked before issuance");
                }
                guard
                    .refresh_tokens
                    .insert(initial_token_hash.to_owned(), lookup);
                guard
                    .refresh_families
                    .insert(family.family_id.clone(), family);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                client
                    .put_item()
                    .table_name(table)
                    .item(
                        "pk",
                        AttributeValue::S(refresh_family_pk(&family.family_id)),
                    )
                    .item("family_id", AttributeValue::S(family.family_id.clone()))
                    .item("sub", AttributeValue::S(family.sub))
                    .item("client_id", AttributeValue::S(family.client_id))
                    .item("scopes", AttributeValue::S(family.scopes.join(" ")))
                    .item(
                        "active_token_hash",
                        AttributeValue::S(family.active_token_hash),
                    )
                    .item(
                        "generation",
                        AttributeValue::N(family.generation.to_string()),
                    )
                    .item(
                        "created_at",
                        AttributeValue::N(family.created_at.to_string()),
                    )
                    .item("revoked", AttributeValue::Bool(family.revoked))
                    .item(
                        "expires_at",
                        AttributeValue::N(family.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .context("dynamodb put refresh_family")?;

                client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(refresh_pk(initial_token_hash)))
                    .item("family_id", AttributeValue::S(lookup.family_id))
                    .item(
                        "generation",
                        AttributeValue::N(lookup.generation.to_string()),
                    )
                    .item(
                        "expires_at",
                        AttributeValue::N(lookup.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .context("dynamodb put refresh lookup")?;
                Ok(())
            }
        }
    }

    pub async fn rotate_refresh_token(
        &self,
        token_hash: &str,
        client_id: &str,
        requested_scope: Option<&str>,
        new_token_hash: &str,
        new_expires_at: u64,
        now: u64,
    ) -> anyhow::Result<RotateRefreshOutcome> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                let Some(lookup) = guard.refresh_tokens.get(token_hash).cloned() else {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                };
                if lookup.expires_at <= now {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                }
                let Some(family) = guard.refresh_families.get_mut(&lookup.family_id) else {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                };
                if family.expires_at <= now || family.client_id != client_id {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                }
                if family.revoked {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                }
                if family.active_token_hash != token_hash || family.generation != lookup.generation
                {
                    family.revoked = true;
                    return Ok(RotateRefreshOutcome::ReplayRevoked);
                }

                let Some(effective_scopes) = narrow_refresh_scopes(&family.scopes, requested_scope)
                else {
                    return Ok(RotateRefreshOutcome::InvalidScope);
                };

                let new_gen = family.generation.saturating_add(1);
                family.active_token_hash = new_token_hash.to_owned();
                family.generation = new_gen;
                family.expires_at = new_expires_at;
                let sub = family.sub.clone();
                let family_id = family.family_id.clone();

                guard.refresh_tokens.insert(
                    new_token_hash.to_owned(),
                    RefreshTokenLookup {
                        family_id,
                        generation: new_gen,
                        expires_at: new_expires_at,
                    },
                );
                Ok(RotateRefreshOutcome::Rotated {
                    sub,
                    effective_scopes,
                })
            }
            Self::Dynamo { client, table } => {
                let lookup_res = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(refresh_pk(token_hash)))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("dynamodb get refresh lookup")?;
                let Some(lookup_item) = lookup_res.item() else {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                };
                let lookup = parse_refresh_lookup(lookup_item)?;
                if lookup.expires_at <= now {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                }

                let fam_pk = refresh_family_pk(&lookup.family_id);
                let fam_res = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(fam_pk.clone()))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("dynamodb get refresh_family")?;
                let Some(fam_item) = fam_res.item() else {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                };
                let family = parse_refresh_family(fam_item)?;
                if family.expires_at <= now || family.client_id != client_id || family.revoked {
                    return Ok(RotateRefreshOutcome::InvalidGrant);
                }
                if family.active_token_hash != token_hash || family.generation != lookup.generation
                {
                    self.revoke_family(&family.family_id).await?;
                    return Ok(RotateRefreshOutcome::ReplayRevoked);
                }

                let Some(effective_scopes) = narrow_refresh_scopes(&family.scopes, requested_scope)
                else {
                    return Ok(RotateRefreshOutcome::InvalidScope);
                };

                let new_gen = family.generation.saturating_add(1);
                client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(refresh_pk(new_token_hash)))
                    .item("family_id", AttributeValue::S(family.family_id.clone()))
                    .item("generation", AttributeValue::N(new_gen.to_string()))
                    .item("expires_at", AttributeValue::N(new_expires_at.to_string()))
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .context("dynamodb put rotated refresh lookup")?;

                let upd = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(fam_pk))
                    .update_expression(
                        "SET active_token_hash = :new_hash, generation = :new_gen, expires_at = :new_exp",
                    )
                    .condition_expression(
                        "attribute_exists(pk) AND active_token_hash = :old_hash AND revoked = :false AND expires_at > :now",
                    )
                    .expression_attribute_values(
                        ":new_hash",
                        AttributeValue::S(new_token_hash.to_owned()),
                    )
                    .expression_attribute_values(":new_gen", AttributeValue::N(new_gen.to_string()))
                    .expression_attribute_values(
                        ":new_exp",
                        AttributeValue::N(new_expires_at.to_string()),
                    )
                    .expression_attribute_values(
                        ":old_hash",
                        AttributeValue::S(token_hash.to_owned()),
                    )
                    .expression_attribute_values(":false", AttributeValue::Bool(false))
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .send()
                    .await;

                match upd {
                    Ok(_) => Ok(RotateRefreshOutcome::Rotated {
                        sub: family.sub,
                        effective_scopes,
                    }),
                    Err(err) if is_conditional_check_failed(&err) => {
                        self.revoke_family(&family.family_id).await?;
                        Ok(RotateRefreshOutcome::ReplayRevoked)
                    }
                    Err(err) => bail!("dynamodb rotate refresh_family: {err}"),
                }
            }
        }
    }

    pub async fn revoke_family(&self, family_id: &str) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                if let Some(family) = guard.refresh_families.get_mut(family_id) {
                    family.revoked = true;
                } else {
                    guard.revoked_before_issue.insert(family_id.to_owned());
                }
                Ok(())
            }
            Self::Dynamo { client, table } => {
                // A replay can race the original exchange between code consumption
                // and family creation. A temporary tombstone blocks the conditional Put.
                let expires = crate::keys::now_epoch_secs().saturating_add(86_400);
                client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(refresh_family_pk(family_id)))
                    .update_expression(
                        "SET revoked = :true, expires_at = if_not_exists(expires_at, :expiry)",
                    )
                    .expression_attribute_values(":true", AttributeValue::Bool(true))
                    .expression_attribute_values(":expiry", AttributeValue::N(expires.to_string()))
                    .send()
                    .await
                    .context("dynamodb revoke_family")?;
                Ok(())
            }
        }
    }

    pub async fn revoke_by_refresh_token(
        &self,
        token_hash: &str,
        client_id: &str,
    ) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                let Some(lookup) = guard.refresh_tokens.get(token_hash).cloned() else {
                    return Ok(());
                };
                if let Some(family) = guard.refresh_families.get_mut(&lookup.family_id)
                    && family.client_id == client_id
                {
                    family.revoked = true;
                }
                Ok(())
            }
            Self::Dynamo { client, table } => {
                let lookup_res = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(refresh_pk(token_hash)))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("dynamodb get refresh lookup for revoke")?;
                let Some(lookup_item) = lookup_res.item() else {
                    return Ok(());
                };
                let lookup = parse_refresh_lookup(lookup_item)?;
                let res = client
                    .update_item()
                    .table_name(table)
                    .key(
                        "pk",
                        AttributeValue::S(refresh_family_pk(&lookup.family_id)),
                    )
                    .update_expression("SET revoked = :true")
                    .condition_expression("attribute_exists(pk) AND client_id = :cid")
                    .expression_attribute_values(":true", AttributeValue::Bool(true))
                    .expression_attribute_values(":cid", AttributeValue::S(client_id.to_owned()))
                    .send()
                    .await;
                match res {
                    Ok(_) => Ok(()),
                    Err(err) if is_conditional_check_failed(&err) => Ok(()),
                    Err(err) => bail!("dynamodb revoke_by_refresh_token: {err}"),
                }
            }
        }
    }

    pub async fn put_session(
        &self,
        session_hash: &str,
        record: SessionRecord,
    ) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                guard.sessions.insert(session_hash.to_owned(), record);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(session_pk(session_hash)))
                    .item("sub", AttributeValue::S(record.sub))
                    .item("csrf_hash", AttributeValue::S(record.csrf_hash))
                    .item(
                        "created_at",
                        AttributeValue::N(record.created_at.to_string()),
                    )
                    .item(
                        "expires_at",
                        AttributeValue::N(record.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .context("dynamodb put_session")?;
                Ok(())
            }
        }
    }

    pub async fn get_session(
        &self,
        session_hash: &str,
        now: u64,
    ) -> anyhow::Result<Option<SessionRecord>> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                let Some(rec) = guard.sessions.get(session_hash) else {
                    return Ok(None);
                };
                if rec.expires_at <= now {
                    guard.sessions.remove(session_hash);
                    return Ok(None);
                }
                Ok(Some(rec.clone()))
            }
            Self::Dynamo { client, table } => {
                let res = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(session_pk(session_hash)))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("dynamodb get_session")?;
                let Some(item) = res.item() else {
                    return Ok(None);
                };
                let rec = parse_session_item(item)?;
                if rec.expires_at <= now {
                    return Ok(None);
                }
                Ok(Some(rec))
            }
        }
    }

    pub async fn delete_session(&self, session_hash: &str) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                guard.sessions.remove(session_hash);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                client
                    .delete_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(session_pk(session_hash)))
                    .send()
                    .await
                    .context("dynamodb delete_session")?;
                Ok(())
            }
        }
    }

    pub async fn list_active_refresh_families(
        &self,
        sub: &str,
        now: u64,
    ) -> anyhow::Result<Vec<ActiveRefreshFamily>> {
        let mut families = match self {
            Self::Memory(mem) => {
                let guard = mem.lock().expect("auth memory store lock");
                guard
                    .refresh_families
                    .values()
                    .filter(|f| f.sub == sub && !f.revoked && f.expires_at > now)
                    .map(|f| ActiveRefreshFamily {
                        family_id: f.family_id.clone(),
                        client_id: f.client_id.clone(),
                        scopes: f.scopes.clone(),
                        generation: f.generation,
                        created_at: f.created_at,
                        expires_at: f.expires_at,
                    })
                    .collect::<Vec<_>>()
            }
            Self::Dynamo { client, table } => {
                let items = query_sub_prefix(client, table, sub, "refresh_family#").await?;
                let mut out = Vec::new();
                for item in &items {
                    let family = parse_refresh_family(item)?;
                    if !family.revoked && family.expires_at > now {
                        out.push(ActiveRefreshFamily {
                            family_id: family.family_id,
                            client_id: family.client_id,
                            scopes: family.scopes,
                            generation: family.generation,
                            created_at: family.created_at,
                            expires_at: family.expires_at,
                        });
                    }
                }
                out
            }
        };
        families.sort_by(|a, b| {
            (Reverse(a.expires_at), a.family_id.as_str())
                .cmp(&(Reverse(b.expires_at), b.family_id.as_str()))
        });
        Ok(families)
    }

    pub async fn list_active_session_pks(
        &self,
        sub: &str,
        now: u64,
    ) -> anyhow::Result<Vec<String>> {
        let mut pks = match self {
            Self::Memory(mem) => {
                let guard = mem.lock().expect("auth memory store lock");
                guard
                    .sessions
                    .iter()
                    .filter(|(_, rec)| rec.sub == sub && rec.expires_at > now)
                    .map(|(hash, _)| session_pk(hash))
                    .collect::<Vec<_>>()
            }
            Self::Dynamo { client, table } => {
                let items = query_sub_prefix(client, table, sub, "session#").await?;
                items
                    .iter()
                    .filter(|item| attr_u64(item, "expires_at").is_some_and(|exp| exp > now))
                    .filter_map(|item| attr_s(item, "pk").map(str::to_owned))
                    .collect::<Vec<_>>()
            }
        };
        pks.sort();
        Ok(pks)
    }

    pub async fn revoke_family_for_sub(
        &self,
        family_id: &str,
        sub: &str,
    ) -> anyhow::Result<RevokeFamilyOutcome> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                let Some(family) = guard.refresh_families.get_mut(family_id) else {
                    return Ok(RevokeFamilyOutcome::NotFound);
                };
                if family.sub != sub {
                    return Ok(RevokeFamilyOutcome::NotFound);
                }
                family.revoked = true;
                Ok(RevokeFamilyOutcome::Revoked)
            }
            Self::Dynamo { client, table } => {
                let res = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(refresh_family_pk(family_id)))
                    .update_expression("SET revoked = :true")
                    .condition_expression("attribute_exists(pk) AND #sub = :sub")
                    .expression_attribute_names("#sub", "sub")
                    .expression_attribute_values(":true", AttributeValue::Bool(true))
                    .expression_attribute_values(":sub", AttributeValue::S(sub.to_owned()))
                    .send()
                    .await;
                match res {
                    Ok(_) => Ok(RevokeFamilyOutcome::Revoked),
                    Err(err) if is_conditional_check_failed(&err) => {
                        Ok(RevokeFamilyOutcome::NotFound)
                    }
                    Err(err) => bail!("dynamodb revoke_family_for_sub: {err}"),
                }
            }
        }
    }

    pub async fn revoke_all_for_sub(
        &self,
        sub: &str,
        current_session_hash: Option<&str>,
        now: u64,
    ) -> anyhow::Result<RevokeAllOutcome> {
        match self {
            Self::Memory(mem) => {
                let mut guard = mem.lock().expect("auth memory store lock");
                let mut revoked_families = 0usize;
                for family in guard.refresh_families.values_mut() {
                    if family.sub == sub && !family.revoked && family.expires_at > now {
                        family.revoked = true;
                        revoked_families += 1;
                    }
                }

                let mut to_remove: HashSet<String> = guard
                    .sessions
                    .iter()
                    .filter(|(_, rec)| rec.sub == sub && rec.expires_at > now)
                    .map(|(hash, _)| hash.clone())
                    .collect();
                if let Some(current_hash) = current_session_hash
                    && guard
                        .sessions
                        .get(current_hash)
                        .is_some_and(|rec| rec.sub == sub)
                {
                    to_remove.insert(current_hash.to_owned());
                }

                let mut revoked_browser_sessions = 0usize;
                for hash in to_remove {
                    if let Some(rec) = guard.sessions.remove(&hash)
                        && rec.expires_at > now
                    {
                        revoked_browser_sessions += 1;
                    }
                }

                Ok(RevokeAllOutcome {
                    revoked_families,
                    revoked_browser_sessions,
                })
            }
            Self::Dynamo { client, table } => {
                let families = self.list_active_refresh_families(sub, now).await?;
                let mut revoked_families = 0usize;
                for family in families {
                    let res = client
                        .update_item()
                        .table_name(table)
                        .key(
                            "pk",
                            AttributeValue::S(refresh_family_pk(&family.family_id)),
                        )
                        .update_expression("SET revoked = :true")
                        .condition_expression(
                            "attribute_exists(pk) AND #sub = :sub AND revoked = :false",
                        )
                        .expression_attribute_names("#sub", "sub")
                        .expression_attribute_values(":true", AttributeValue::Bool(true))
                        .expression_attribute_values(":false", AttributeValue::Bool(false))
                        .expression_attribute_values(":sub", AttributeValue::S(sub.to_owned()))
                        .send()
                        .await;
                    match res {
                        Ok(_) => revoked_families += 1,
                        Err(err) if is_conditional_check_failed(&err) => {}
                        Err(err) => bail!("dynamodb revoke_all_for_sub family: {err}"),
                    }
                }

                let session_pks = self.list_active_session_pks(sub, now).await?;
                let mut deleted_active_pks = HashSet::new();
                for pk in session_pks {
                    let del = client
                        .delete_item()
                        .table_name(table)
                        .key("pk", AttributeValue::S(pk.clone()))
                        .condition_expression("#sub = :sub")
                        .expression_attribute_names("#sub", "sub")
                        .expression_attribute_values(":sub", AttributeValue::S(sub.to_owned()))
                        .return_values(ReturnValue::AllOld)
                        .send()
                        .await;
                    match del {
                        Ok(out) => {
                            if let Some(old) = out.attributes()
                                && attr_u64(old, "expires_at").is_some_and(|exp| exp > now)
                            {
                                deleted_active_pks.insert(pk);
                            }
                        }
                        Err(err) if is_delete_conditional_check_failed(&err) => {}
                        Err(err) => bail!("dynamodb revoke_all_for_sub session: {err}"),
                    }
                }

                if let Some(current_hash) = current_session_hash {
                    let current_pk = session_pk(current_hash);
                    if !deleted_active_pks.contains(&current_pk) {
                        let del = client
                            .delete_item()
                            .table_name(table)
                            .key("pk", AttributeValue::S(current_pk.clone()))
                            .condition_expression("#sub = :sub")
                            .expression_attribute_names("#sub", "sub")
                            .expression_attribute_values(":sub", AttributeValue::S(sub.to_owned()))
                            .return_values(ReturnValue::AllOld)
                            .send()
                            .await;
                        match del {
                            Ok(out) => {
                                if let Some(old) = out.attributes()
                                    && attr_u64(old, "expires_at").is_some_and(|exp| exp > now)
                                {
                                    deleted_active_pks.insert(current_pk);
                                }
                            }
                            Err(err) if is_delete_conditional_check_failed(&err) => {}
                            Err(err) => {
                                bail!("dynamodb revoke_all_for_sub current session: {err}")
                            }
                        }
                    }
                }

                Ok(RevokeAllOutcome {
                    revoked_families,
                    revoked_browser_sessions: deleted_active_pks.len(),
                })
            }
        }
    }
}

async fn query_sub_prefix(
    client: &DynamoClient,
    table: &str,
    sub: &str,
    pk_prefix: &str,
) -> anyhow::Result<Vec<HashMap<String, AttributeValue>>> {
    let mut items = Vec::new();
    let mut last_key: Option<HashMap<String, AttributeValue>> = None;

    loop {
        let mut req = client
            .query()
            .table_name(table)
            .index_name(AUTH_SUB_GSI_NAME)
            .key_condition_expression("#sub = :sub AND begins_with(pk, :prefix)")
            .expression_attribute_names("#sub", "sub")
            .expression_attribute_values(":sub", AttributeValue::S(sub.to_owned()))
            .expression_attribute_values(":prefix", AttributeValue::S(pk_prefix.to_owned()));
        if let Some(lek) = last_key.take() {
            req = req.set_exclusive_start_key(Some(lek));
        }
        let out = req
            .send()
            .await
            .with_context(|| format!("dynamodb query {AUTH_SUB_GSI_NAME} prefix={pk_prefix}"))?;
        items.extend(out.items().iter().cloned());
        match out.last_evaluated_key() {
            Some(lek) if !lek.is_empty() => last_key = Some(lek.clone()),
            _ => break,
        }
    }

    Ok(items)
}

fn narrow_refresh_scopes(granted: &[String], requested: Option<&str>) -> Option<Vec<String>> {
    match requested {
        None => Some(granted.to_vec()),
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return None;
            }
            let mut out = Vec::new();
            for s in trimmed.split_whitespace() {
                if !granted.iter().any(|g| g == s) {
                    return None;
                }
                if !out.iter().any(|existing| existing == s) {
                    out.push(s.to_owned());
                }
            }
            Some(out)
        }
    }
}

fn parse_auth_code_item(item: &HashMap<String, AttributeValue>) -> anyhow::Result<AuthCodeRecord> {
    Ok(AuthCodeRecord {
        client_id: attr_s(item, "client_id")
            .context("missing client_id")?
            .to_owned(),
        redirect_uri: attr_s(item, "redirect_uri")
            .context("missing redirect_uri")?
            .to_owned(),
        code_challenge: attr_s(item, "code_challenge")
            .context("missing code_challenge")?
            .to_owned(),
        sub: attr_s(item, "sub").context("missing sub")?.to_owned(),
        scopes: parse_scopes_field(attr_s(item, "scopes").unwrap_or("")),
        nonce: attr_s(item, "nonce").map(str::to_owned),
        family_id: attr_s(item, "family_id")
            .context("missing family_id")?
            .to_owned(),
        used: attr_bool(item, "used").context("missing used")?,
        expires_at: attr_u64(item, "expires_at").context("missing expires_at")?,
    })
}

fn parse_device_code_item(
    item: &HashMap<String, AttributeValue>,
) -> anyhow::Result<DeviceCodeRecord> {
    let status_str = attr_s(item, "status").context("missing status")?;
    let status = DeviceStatus::from_str(status_str).context("invalid device status")?;
    Ok(DeviceCodeRecord {
        client_id: attr_s(item, "client_id")
            .context("missing client_id")?
            .to_owned(),
        user_code_norm: attr_s(item, "user_code_norm")
            .context("missing user_code_norm")?
            .to_owned(),
        scopes: parse_scopes_field(attr_s(item, "scopes").unwrap_or("")),
        status,
        sub: attr_s(item, "sub").map(str::to_owned),
        interval: attr_u64(item, "interval").context("missing interval")?,
        last_polled_at: attr_u64(item, "last_polled_at"),
        expires_at: attr_u64(item, "expires_at").context("missing expires_at")?,
    })
}

fn parse_refresh_lookup(
    item: &HashMap<String, AttributeValue>,
) -> anyhow::Result<RefreshTokenLookup> {
    Ok(RefreshTokenLookup {
        family_id: attr_s(item, "family_id")
            .context("missing family_id")?
            .to_owned(),
        generation: attr_u64(item, "generation").context("missing generation")?,
        expires_at: attr_u64(item, "expires_at").context("missing expires_at")?,
    })
}

fn parse_refresh_family(
    item: &HashMap<String, AttributeValue>,
) -> anyhow::Result<RefreshFamilyRecord> {
    Ok(RefreshFamilyRecord {
        family_id: attr_s(item, "family_id")
            .context("missing family_id")?
            .to_owned(),
        sub: attr_s(item, "sub").context("missing sub")?.to_owned(),
        client_id: attr_s(item, "client_id")
            .context("missing client_id")?
            .to_owned(),
        scopes: parse_scopes_field(attr_s(item, "scopes").unwrap_or("")),
        active_token_hash: attr_s(item, "active_token_hash")
            .context("missing active_token_hash")?
            .to_owned(),
        generation: attr_u64(item, "generation").context("missing generation")?,
        created_at: attr_u64(item, "created_at").unwrap_or(0),
        revoked: attr_bool(item, "revoked").context("missing revoked")?,
        expires_at: attr_u64(item, "expires_at").context("missing expires_at")?,
    })
}

fn parse_session_item(item: &HashMap<String, AttributeValue>) -> anyhow::Result<SessionRecord> {
    Ok(SessionRecord {
        sub: attr_s(item, "sub").context("missing sub")?.to_owned(),
        csrf_hash: attr_s(item, "csrf_hash")
            .context("missing csrf_hash")?
            .to_owned(),
        created_at: attr_u64(item, "created_at").context("missing created_at")?,
        expires_at: attr_u64(item, "expires_at").context("missing expires_at")?,
    })
}
