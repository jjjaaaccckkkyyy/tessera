use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::{Context, bail};
use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::put_item::PutItemError;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::types::{
    AttributeValue, KeysAndAttributes, Put, ReturnValue, TransactWriteItem, Update,
};
use subtle::ConstantTimeEq;
use uuid::Uuid;

pub(crate) const IDENTITY_PK_PREFIX: &str = "identity#";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UserRecord {
    pub sub: String,
    pub email: String,
    pub display_name: Option<String>,
    pub email_verified_at: u64,
    pub created_at: u64,
    pub cred_ids: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct OtpChallenge {
    pub challenge_id: String,
    pub email: String,
    pub code_hash: String,
    pub attempts: u32,
    pub consumed: bool,
    pub expires_at: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct EnrollmentToken {
    pub token_hash: String,
    pub sub: String,
    pub email: String,
    pub verified_at: u64,
    pub consumed: bool,
    pub expires_at: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct PasskeyRegChallenge {
    pub challenge_id: String,
    pub sub: String,
    pub email: String,
    pub display_name: Option<String>,
    pub enrollment_token_hash: String,
    pub state_json: String,
    pub consumed: bool,
    pub expires_at: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct PasskeyAuthChallenge {
    pub challenge_id: String,
    pub sub: Option<String>,
    pub email: Option<String>,
    pub decoy: bool,
    pub state_json: Option<String>,
    pub consumed: bool,
    pub expires_at: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct StoredCredential {
    pub cred_id: String,
    pub sub: String,
    pub email: String,
    pub passkey_json: String,
    pub counter: u32,
    pub created_at: u64,
    pub last_used_at: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ThrottleOutcome {
    Allowed,
    Throttled { retry_after_seconds: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ConsumeOtpOutcome {
    Verified { email: String },
    InvalidOrExpired,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SaveCredentialOutcome {
    Saved,
    AlreadyRegistered,
    InvalidEnrollment,
}

#[derive(Clone)]
pub(crate) enum IdentityStore {
    Memory(Arc<Mutex<MemoryState>>),
    Dynamo { client: DynamoClient, table: String },
}

#[derive(Default)]
pub(crate) struct MemoryState {
    users: HashMap<String, UserRecord>,
    emails: HashMap<String, String>,
    otp_challenges: HashMap<String, OtpChallenge>,
    enrollments: HashMap<String, EnrollmentToken>,
    pk_reg_challenges: HashMap<String, PasskeyRegChallenge>,
    pk_auth_challenges: HashMap<String, PasskeyAuthChallenge>,
    credentials: HashMap<String, StoredCredential>,
    throttles: HashMap<String, ThrottleBucket>,
}

#[derive(Clone, Copy, Debug)]
struct ThrottleBucket {
    count: u32,
    expires_at: u64,
}

pub(crate) fn pk_user(sub: &str) -> String {
    format!("{IDENTITY_PK_PREFIX}user#{sub}")
}

pub(crate) fn pk_email(email: &str) -> String {
    format!("{IDENTITY_PK_PREFIX}email#{email}")
}

pub(crate) fn pk_otp(challenge_id: &str) -> String {
    format!("{IDENTITY_PK_PREFIX}otp#{challenge_id}")
}

pub(crate) fn pk_enroll(token_hash: &str) -> String {
    format!("{IDENTITY_PK_PREFIX}enroll#{token_hash}")
}

pub(crate) fn pk_pkreg(challenge_id: &str) -> String {
    format!("{IDENTITY_PK_PREFIX}pkreg#{challenge_id}")
}

pub(crate) fn pk_pkauth(challenge_id: &str) -> String {
    format!("{IDENTITY_PK_PREFIX}pkauth#{challenge_id}")
}

pub(crate) fn pk_cred(cred_id: &str) -> String {
    format!("{IDENTITY_PK_PREFIX}cred#{cred_id}")
}

pub(crate) fn pk_throttle(scope: &str, key: &str) -> String {
    format!("{IDENTITY_PK_PREFIX}throttle#{scope}#{key}")
}

impl IdentityStore {
    pub fn memory() -> Self {
        Self::Memory(Arc::new(Mutex::new(MemoryState::default())))
    }

    pub fn dynamodb(client: DynamoClient, table: impl Into<String>) -> anyhow::Result<Self> {
        let table = table.into();
        if table.trim().is_empty() {
            bail!("DynamoDB table name must not be empty");
        }
        Ok(Self::Dynamo { client, table })
    }

    pub async fn check_and_increment_throttle(
        &self,
        scope: &str,
        key: &str,
        max_requests: u32,
        window_seconds: u64,
        now: u64,
    ) -> anyhow::Result<ThrottleOutcome> {
        match self {
            Self::Memory(mem) => {
                let pk = pk_throttle(scope, key);
                let mut state = mem.lock().expect("memory store lock poisoned");
                match state.throttles.get_mut(&pk) {
                    Some(bucket) if bucket.expires_at > now => {
                        if bucket.count < max_requests {
                            bucket.count += 1;
                            Ok(ThrottleOutcome::Allowed)
                        } else {
                            Ok(ThrottleOutcome::Throttled {
                                retry_after_seconds: bucket.expires_at.saturating_sub(now).max(1),
                            })
                        }
                    }
                    _ => {
                        state.throttles.insert(
                            pk,
                            ThrottleBucket {
                                count: 1,
                                expires_at: now.saturating_add(window_seconds),
                            },
                        );
                        Ok(ThrottleOutcome::Allowed)
                    }
                }
            }
            Self::Dynamo { client, table } => {
                let pk = pk_throttle(scope, key);
                let inc = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .update_expression("SET #count = #count + :one")
                    .condition_expression(
                        "attribute_exists(pk) AND expires_at > :now AND #count < :max",
                    )
                    .expression_attribute_names("#count", "count")
                    .expression_attribute_values(":one", AttributeValue::N("1".into()))
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .expression_attribute_values(
                        ":max",
                        AttributeValue::N(max_requests.to_string()),
                    )
                    .send()
                    .await;
                match inc {
                    Ok(_) => return Ok(ThrottleOutcome::Allowed),
                    Err(err) if is_update_conditional_failed(&err) => {}
                    Err(err) => {
                        return Err(err).context("updating identity throttle bucket in DynamoDB");
                    }
                }

                let new_expires_at = now.saturating_add(window_seconds);
                let reset = client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(pk.clone()))
                    .item("count", AttributeValue::N("1".into()))
                    .item("expires_at", AttributeValue::N(new_expires_at.to_string()))
                    .condition_expression("attribute_not_exists(pk) OR expires_at <= :now")
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .send()
                    .await;
                match reset {
                    Ok(_) => Ok(ThrottleOutcome::Allowed),
                    Err(err) if is_put_conditional_failed(&err) => {
                        let existing = client
                            .get_item()
                            .table_name(table)
                            .key("pk", AttributeValue::S(pk))
                            .consistent_read(true)
                            .send()
                            .await
                            .context("reading throttled bucket expiry from DynamoDB")?;
                        let retry_after = existing
                            .item()
                            .and_then(|item| attr_u64(item, "expires_at"))
                            .map(|exp| exp.saturating_sub(now).max(1))
                            .unwrap_or_else(|| window_seconds.max(1));
                        Ok(ThrottleOutcome::Throttled {
                            retry_after_seconds: retry_after,
                        })
                    }
                    Err(err) => {
                        Err(err).context("initializing identity throttle bucket in DynamoDB")
                    }
                }
            }
        }
    }

    pub async fn put_otp_challenge(&self, challenge: OtpChallenge) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                state
                    .otp_challenges
                    .insert(challenge.challenge_id.clone(), challenge);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                let pk = pk_otp(&challenge.challenge_id);
                client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(pk))
                    .item("challengeId", AttributeValue::S(challenge.challenge_id))
                    .item("email", AttributeValue::S(challenge.email))
                    .item("codeHash", AttributeValue::S(challenge.code_hash))
                    .item(
                        "attempts",
                        AttributeValue::N(challenge.attempts.to_string()),
                    )
                    .item("wasConsumed", AttributeValue::Bool(challenge.consumed))
                    .item(
                        "expires_at",
                        AttributeValue::N(challenge.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .context("putting OTP challenge in DynamoDB")?;
                Ok(())
            }
        }
    }

    pub async fn delete_otp_challenge(&self, challenge_id: &str) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                state.otp_challenges.remove(challenge_id);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                client
                    .delete_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_otp(challenge_id)))
                    .send()
                    .await
                    .context("deleting OTP challenge from DynamoDB")?;
                Ok(())
            }
        }
    }

    pub async fn consume_otp_challenge(
        &self,
        challenge_id: &str,
        expected_code_hash: &str,
        max_attempts: u32,
        now: u64,
    ) -> anyhow::Result<ConsumeOtpOutcome> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                let Some(record) = state.otp_challenges.get_mut(challenge_id) else {
                    return Ok(ConsumeOtpOutcome::InvalidOrExpired);
                };
                if record.consumed || record.expires_at <= now || record.attempts >= max_attempts {
                    return Ok(ConsumeOtpOutcome::InvalidOrExpired);
                }
                let matched = bool::from(
                    record
                        .code_hash
                        .as_bytes()
                        .ct_eq(expected_code_hash.as_bytes()),
                );
                if matched {
                    record.consumed = true;
                    Ok(ConsumeOtpOutcome::Verified {
                        email: record.email.clone(),
                    })
                } else {
                    record.attempts = record.attempts.saturating_add(1);
                    Ok(ConsumeOtpOutcome::InvalidOrExpired)
                }
            }
            Self::Dynamo { client, table } => {
                let pk = pk_otp(challenge_id);
                let consume = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk.clone()))
                    .update_expression("SET wasConsumed = :true")
                    .condition_expression(
                        "attribute_exists(pk) AND wasConsumed = :false AND codeHash = :expected AND expires_at > :now AND attempts < :max_attempts",
                    )
                    .expression_attribute_values(":true", AttributeValue::Bool(true))
                    .expression_attribute_values(":false", AttributeValue::Bool(false))
                    .expression_attribute_values(
                        ":expected",
                        AttributeValue::S(expected_code_hash.to_owned()),
                    )
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .expression_attribute_values(
                        ":max_attempts",
                        AttributeValue::N(max_attempts.to_string()),
                    )
                    .return_values(ReturnValue::AllOld)
                    .send()
                    .await;
                match consume {
                    Ok(out) => {
                        let email = out
                            .attributes()
                            .and_then(|attrs| attr_s(attrs, "email"))
                            .context("consumed OTP item missing email")?
                            .to_owned();
                        Ok(ConsumeOtpOutcome::Verified { email })
                    }
                    Err(err) if is_update_conditional_failed(&err) => {
                        // Record failed guess against the challenge attempt ceiling when active.
                        let bump = client
                            .update_item()
                            .table_name(table)
                            .key("pk", AttributeValue::S(pk))
                            .update_expression("ADD attempts :one")
                            .condition_expression(
                                "attribute_exists(pk) AND wasConsumed = :false AND expires_at > :now AND attempts < :max_attempts",
                            )
                            .expression_attribute_values(":one", AttributeValue::N("1".into()))
                            .expression_attribute_values(":false", AttributeValue::Bool(false))
                            .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                            .expression_attribute_values(
                                ":max_attempts",
                                AttributeValue::N(max_attempts.to_string()),
                            )
                            .send()
                            .await;
                        match bump {
                            Ok(_) => {}
                            Err(e) if is_update_conditional_failed(&e) => {}
                            Err(e) => {
                                return Err(e).context("recording failed OTP attempt in DynamoDB");
                            }
                        }
                        Ok(ConsumeOtpOutcome::InvalidOrExpired)
                    }
                    Err(err) => Err(err).context("consuming OTP challenge in DynamoDB"),
                }
            }
        }
    }

    pub async fn get_or_create_user(&self, email: &str, now: u64) -> anyhow::Result<UserRecord> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                if let Some(sub) = state.emails.get(email).cloned() {
                    let user = state
                        .users
                        .get_mut(&sub)
                        .context("memory email index points to missing user")?;
                    user.email_verified_at = now;
                    return Ok(user.clone());
                }
                let sub = Uuid::new_v4().to_string();
                let user = UserRecord {
                    sub: sub.clone(),
                    email: email.to_owned(),
                    display_name: None,
                    email_verified_at: now,
                    created_at: now,
                    cred_ids: Vec::new(),
                };
                state.emails.insert(email.to_owned(), sub.clone());
                state.users.insert(sub, user.clone());
                Ok(user)
            }
            Self::Dynamo { client, table } => {
                if let Some(existing) = self.get_user_by_email(email).await? {
                    client
                        .update_item()
                        .table_name(table)
                        .key("pk", AttributeValue::S(pk_user(&existing.sub)))
                        .update_expression("SET emailVerifiedAt = :now")
                        .condition_expression("attribute_exists(pk)")
                        .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                        .send()
                        .await
                        .context("updating emailVerifiedAt on existing user in DynamoDB")?;
                    let mut updated = existing;
                    updated.email_verified_at = now;
                    return Ok(updated);
                }

                let sub = Uuid::new_v4().to_string();
                let email_put = Put::builder()
                    .table_name(table)
                    .item("pk", AttributeValue::S(pk_email(email)))
                    .item("email", AttributeValue::S(email.to_owned()))
                    .item("sub", AttributeValue::S(sub.clone()))
                    .item("createdAt", AttributeValue::N(now.to_string()))
                    .condition_expression("attribute_not_exists(pk)")
                    .build()
                    .context("building DynamoDB email uniqueness Put")?;
                let user_put = Put::builder()
                    .table_name(table)
                    .item("pk", AttributeValue::S(pk_user(&sub)))
                    .item("sub", AttributeValue::S(sub.clone()))
                    .item("email", AttributeValue::S(email.to_owned()))
                    .item("emailVerifiedAt", AttributeValue::N(now.to_string()))
                    .item("createdAt", AttributeValue::N(now.to_string()))
                    .item("credIds", AttributeValue::L(Vec::new()))
                    .condition_expression("attribute_not_exists(pk)")
                    .build()
                    .context("building DynamoDB user Put")?;

                let tx = client
                    .transact_write_items()
                    .transact_items(TransactWriteItem::builder().put(email_put).build())
                    .transact_items(TransactWriteItem::builder().put(user_put).build())
                    .send()
                    .await;

                match tx {
                    Ok(_) => Ok(UserRecord {
                        sub,
                        email: email.to_owned(),
                        display_name: None,
                        email_verified_at: now,
                        created_at: now,
                        cred_ids: Vec::new(),
                    }),
                    Err(err) => {
                        if let Some(reasons) = cancellation_reasons(&err)
                            && reasons.first().and_then(|r| r.as_deref())
                                == Some("ConditionalCheckFailed")
                            && let Some(winner) = self.get_user_by_email(email).await?
                        {
                            return Ok(winner);
                        }
                        Err(err).context("creating unique user in DynamoDB")
                    }
                }
            }
        }
    }

    pub async fn get_user_by_email(&self, email: &str) -> anyhow::Result<Option<UserRecord>> {
        match self {
            Self::Memory(mem) => {
                let state = mem.lock().expect("memory store lock poisoned");
                let Some(sub) = state.emails.get(email) else {
                    return Ok(None);
                };
                Ok(state.users.get(sub).cloned())
            }
            Self::Dynamo { client, table } => {
                let idx = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_email(email)))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("looking up user by email in DynamoDB")?;
                let Some(idx_item) = idx.item() else {
                    return Ok(None);
                };
                let sub = attr_s(idx_item, "sub")
                    .context("email index item missing sub")?
                    .to_owned();
                self.get_user_by_sub(&sub).await
            }
        }
    }

    pub async fn get_user_by_sub(&self, sub: &str) -> anyhow::Result<Option<UserRecord>> {
        match self {
            Self::Memory(mem) => {
                let state = mem.lock().expect("memory store lock poisoned");
                Ok(state.users.get(sub).cloned())
            }
            Self::Dynamo { client, table } => {
                let res = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_user(sub)))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("reading user record from DynamoDB")?;
                let Some(item) = res.item() else {
                    return Ok(None);
                };
                parse_user_item(item).map(Some)
            }
        }
    }

    pub async fn update_user_display_name(
        &self,
        sub: &str,
        display_name: Option<&str>,
    ) -> anyhow::Result<Option<UserRecord>> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                let Some(user) = state.users.get_mut(sub) else {
                    return Ok(None);
                };
                user.display_name = display_name.map(str::to_owned);
                Ok(Some(user.clone()))
            }
            Self::Dynamo { client, table } => {
                let mut req = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_user(sub)))
                    .condition_expression("attribute_exists(pk)")
                    .return_values(ReturnValue::AllNew);
                if let Some(name) = display_name {
                    req = req
                        .update_expression("SET displayName = :display_name")
                        .expression_attribute_values(
                            ":display_name",
                            AttributeValue::S(name.to_owned()),
                        );
                } else {
                    req = req.update_expression("REMOVE displayName");
                }
                match req.send().await {
                    Ok(out) => {
                        let attrs = out
                            .attributes()
                            .context("updated user item missing attributes")?;
                        parse_user_item(attrs).map(Some)
                    }
                    Err(err) if is_update_conditional_failed(&err) => Ok(None),
                    Err(err) => Err(err).context("updating user displayName in DynamoDB"),
                }
            }
        }
    }

    pub async fn put_enrollment_token(&self, token: EnrollmentToken) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                state.enrollments.insert(token.token_hash.clone(), token);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(pk_enroll(&token.token_hash)))
                    .item("tokenHash", AttributeValue::S(token.token_hash))
                    .item("sub", AttributeValue::S(token.sub))
                    .item("email", AttributeValue::S(token.email))
                    .item(
                        "verifiedAt",
                        AttributeValue::N(token.verified_at.to_string()),
                    )
                    .item("wasConsumed", AttributeValue::Bool(token.consumed))
                    .item(
                        "expires_at",
                        AttributeValue::N(token.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .context("putting enrollment token in DynamoDB")?;
                Ok(())
            }
        }
    }

    pub async fn get_active_enrollment(
        &self,
        token_hash: &str,
        now: u64,
    ) -> anyhow::Result<Option<EnrollmentToken>> {
        match self {
            Self::Memory(mem) => {
                let state = mem.lock().expect("memory store lock poisoned");
                let Some(tok) = state.enrollments.get(token_hash) else {
                    return Ok(None);
                };
                if tok.consumed || tok.expires_at <= now {
                    return Ok(None);
                }
                Ok(Some(tok.clone()))
            }
            Self::Dynamo { client, table } => {
                let res = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_enroll(token_hash)))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("reading enrollment token from DynamoDB")?;
                let Some(item) = res.item() else {
                    return Ok(None);
                };
                let consumed = attr_bool(item, "wasConsumed").unwrap_or(true);
                let expires_at = attr_u64(item, "expires_at").unwrap_or(0);
                if consumed || expires_at <= now {
                    return Ok(None);
                }
                Ok(Some(EnrollmentToken {
                    token_hash: attr_s(item, "tokenHash")
                        .context("enrollment missing tokenHash")?
                        .to_owned(),
                    sub: attr_s(item, "sub")
                        .context("enrollment missing sub")?
                        .to_owned(),
                    email: attr_s(item, "email")
                        .context("enrollment missing email")?
                        .to_owned(),
                    verified_at: attr_u64(item, "verifiedAt").unwrap_or(0),
                    consumed,
                    expires_at,
                }))
            }
        }
    }

    pub async fn put_pkreg_challenge(&self, challenge: PasskeyRegChallenge) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                state
                    .pk_reg_challenges
                    .insert(challenge.challenge_id.clone(), challenge);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                let mut req = client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(pk_pkreg(&challenge.challenge_id)))
                    .item("challengeId", AttributeValue::S(challenge.challenge_id))
                    .item("sub", AttributeValue::S(challenge.sub))
                    .item("email", AttributeValue::S(challenge.email))
                    .item(
                        "enrollmentTokenHash",
                        AttributeValue::S(challenge.enrollment_token_hash),
                    )
                    .item("stateJson", AttributeValue::S(challenge.state_json))
                    .item("wasConsumed", AttributeValue::Bool(challenge.consumed))
                    .item(
                        "expires_at",
                        AttributeValue::N(challenge.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)");
                if let Some(display_name) = challenge.display_name {
                    req = req.item("displayName", AttributeValue::S(display_name));
                }
                req.send()
                    .await
                    .context("putting passkey registration challenge in DynamoDB")?;
                Ok(())
            }
        }
    }

    pub async fn consume_pkreg_challenge(
        &self,
        challenge_id: &str,
        now: u64,
    ) -> anyhow::Result<Option<PasskeyRegChallenge>> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                let Some(ch) = state.pk_reg_challenges.get_mut(challenge_id) else {
                    return Ok(None);
                };
                if ch.consumed || ch.expires_at <= now {
                    return Ok(None);
                }
                ch.consumed = true;
                Ok(Some(ch.clone()))
            }
            Self::Dynamo { client, table } => {
                let res = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_pkreg(challenge_id)))
                    .update_expression("SET wasConsumed = :true")
                    .condition_expression(
                        "attribute_exists(pk) AND wasConsumed = :false AND expires_at > :now",
                    )
                    .expression_attribute_values(":true", AttributeValue::Bool(true))
                    .expression_attribute_values(":false", AttributeValue::Bool(false))
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .return_values(ReturnValue::AllOld)
                    .send()
                    .await;
                match res {
                    Ok(out) => {
                        let attrs = out
                            .attributes()
                            .context("consumed pkreg challenge missing attributes")?;
                        Ok(Some(PasskeyRegChallenge {
                            challenge_id: attr_s(attrs, "challengeId")
                                .context("pkreg missing challengeId")?
                                .to_owned(),
                            sub: attr_s(attrs, "sub")
                                .context("pkreg missing sub")?
                                .to_owned(),
                            email: attr_s(attrs, "email")
                                .context("pkreg missing email")?
                                .to_owned(),
                            display_name: attr_s(attrs, "displayName").map(str::to_owned),
                            enrollment_token_hash: attr_s(attrs, "enrollmentTokenHash")
                                .context("pkreg missing enrollmentTokenHash")?
                                .to_owned(),
                            state_json: attr_s(attrs, "stateJson")
                                .context("pkreg missing stateJson")?
                                .to_owned(),
                            consumed: true,
                            expires_at: attr_u64(attrs, "expires_at").unwrap_or(0),
                        }))
                    }
                    Err(err) if is_update_conditional_failed(&err) => Ok(None),
                    Err(err) => {
                        Err(err).context("consuming passkey registration challenge in DynamoDB")
                    }
                }
            }
        }
    }

    pub async fn commit_passkey_registration(
        &self,
        enrollment_token_hash: &str,
        cred: StoredCredential,
        display_name: Option<&str>,
        max_passkeys_per_user: usize,
        now: u64,
    ) -> anyhow::Result<SaveCredentialOutcome> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                let Some(enroll) = state.enrollments.get(enrollment_token_hash) else {
                    return Ok(SaveCredentialOutcome::InvalidEnrollment);
                };
                if enroll.consumed || enroll.expires_at <= now || enroll.sub != cred.sub {
                    return Ok(SaveCredentialOutcome::InvalidEnrollment);
                }
                if state.credentials.contains_key(&cred.cred_id) {
                    return Ok(SaveCredentialOutcome::AlreadyRegistered);
                }
                let Some(user) = state.users.get(&cred.sub) else {
                    return Ok(SaveCredentialOutcome::InvalidEnrollment);
                };
                if user.cred_ids.len() >= max_passkeys_per_user {
                    return Ok(SaveCredentialOutcome::InvalidEnrollment);
                }

                state
                    .enrollments
                    .get_mut(enrollment_token_hash)
                    .expect("enrollment checked above")
                    .consumed = true;
                let user = state.users.get_mut(&cred.sub).expect("user checked above");
                user.cred_ids.push(cred.cred_id.clone());
                if let Some(name) = display_name {
                    user.display_name = Some(name.to_owned());
                }
                state.credentials.insert(cred.cred_id.clone(), cred);
                Ok(SaveCredentialOutcome::Saved)
            }
            Self::Dynamo { client, table } => {
                let enroll_update = Update::builder()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_enroll(enrollment_token_hash)))
                    .update_expression("SET wasConsumed = :true")
                    .condition_expression(
                        "attribute_exists(pk) AND wasConsumed = :false AND expires_at > :now AND #sub = :sub",
                    )
                    .expression_attribute_names("#sub", "sub")
                    .expression_attribute_values(":true", AttributeValue::Bool(true))
                    .expression_attribute_values(":false", AttributeValue::Bool(false))
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .expression_attribute_values(":sub", AttributeValue::S(cred.sub.clone()))
                    .build()
                    .context("building DynamoDB enrollment consume Update")?;

                let cred_put = Put::builder()
                    .table_name(table)
                    .item("pk", AttributeValue::S(pk_cred(&cred.cred_id)))
                    .item("credId", AttributeValue::S(cred.cred_id.clone()))
                    .item("sub", AttributeValue::S(cred.sub.clone()))
                    .item("email", AttributeValue::S(cred.email))
                    .item("passkeyJson", AttributeValue::S(cred.passkey_json))
                    .item("counter", AttributeValue::N(cred.counter.to_string()))
                    .item("createdAt", AttributeValue::N(cred.created_at.to_string()))
                    .condition_expression("attribute_not_exists(pk)")
                    .build()
                    .context("building DynamoDB credential Put")?;

                let mut user_update = Update::builder()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_user(&cred.sub)))
                    .condition_expression("attribute_exists(pk) AND size(credIds) < :max_creds")
                    .expression_attribute_values(":empty", AttributeValue::L(Vec::new()))
                    .expression_attribute_values(
                        ":new_cred",
                        AttributeValue::L(vec![AttributeValue::S(cred.cred_id)]),
                    )
                    .expression_attribute_values(
                        ":max_creds",
                        AttributeValue::N(max_passkeys_per_user.to_string()),
                    );
                if let Some(name) = display_name {
                    user_update = user_update
                        .update_expression(
                            "SET credIds = list_append(if_not_exists(credIds, :empty), :new_cred), displayName = :display_name",
                        )
                        .expression_attribute_values(
                            ":display_name",
                            AttributeValue::S(name.to_owned()),
                        );
                } else {
                    user_update = user_update.update_expression(
                        "SET credIds = list_append(if_not_exists(credIds, :empty), :new_cred)",
                    );
                }
                let user_update = user_update
                    .build()
                    .context("building DynamoDB user credIds Update")?;

                let tx = client
                    .transact_write_items()
                    .transact_items(TransactWriteItem::builder().update(enroll_update).build())
                    .transact_items(TransactWriteItem::builder().put(cred_put).build())
                    .transact_items(TransactWriteItem::builder().update(user_update).build())
                    .send()
                    .await;

                match tx {
                    Ok(_) => Ok(SaveCredentialOutcome::Saved),
                    Err(err) => {
                        if let Some(reasons) = cancellation_reasons(&err) {
                            let r0 = reasons.first().and_then(|r| r.as_deref());
                            let r1 = reasons.get(1).and_then(|r| r.as_deref());
                            let r2 = reasons.get(2).and_then(|r| r.as_deref());
                            if r1 == Some("ConditionalCheckFailed") {
                                return Ok(SaveCredentialOutcome::AlreadyRegistered);
                            }
                            if r0 == Some("ConditionalCheckFailed")
                                || r2 == Some("ConditionalCheckFailed")
                            {
                                return Ok(SaveCredentialOutcome::InvalidEnrollment);
                            }
                        }
                        Err(err).context("committing passkey registration transaction in DynamoDB")
                    }
                }
            }
        }
    }

    pub async fn put_pkauth_challenge(
        &self,
        challenge: PasskeyAuthChallenge,
    ) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                state
                    .pk_auth_challenges
                    .insert(challenge.challenge_id.clone(), challenge);
                Ok(())
            }
            Self::Dynamo { client, table } => {
                let mut req = client
                    .put_item()
                    .table_name(table)
                    .item("pk", AttributeValue::S(pk_pkauth(&challenge.challenge_id)))
                    .item("challengeId", AttributeValue::S(challenge.challenge_id))
                    .item("decoy", AttributeValue::Bool(challenge.decoy))
                    .item("wasConsumed", AttributeValue::Bool(challenge.consumed))
                    .item(
                        "expires_at",
                        AttributeValue::N(challenge.expires_at.to_string()),
                    )
                    .condition_expression("attribute_not_exists(pk)");
                if let Some(sub) = challenge.sub {
                    req = req.item("sub", AttributeValue::S(sub));
                }
                if let Some(email) = challenge.email {
                    req = req.item("email", AttributeValue::S(email));
                }
                if let Some(state_json) = challenge.state_json {
                    req = req.item("stateJson", AttributeValue::S(state_json));
                }
                req.send()
                    .await
                    .context("putting passkey auth challenge in DynamoDB")?;
                Ok(())
            }
        }
    }

    pub async fn consume_pkauth_challenge(
        &self,
        challenge_id: &str,
        now: u64,
    ) -> anyhow::Result<Option<PasskeyAuthChallenge>> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                let Some(ch) = state.pk_auth_challenges.get_mut(challenge_id) else {
                    return Ok(None);
                };
                if ch.consumed || ch.expires_at <= now {
                    return Ok(None);
                }
                ch.consumed = true;
                Ok(Some(ch.clone()))
            }
            Self::Dynamo { client, table } => {
                let res = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_pkauth(challenge_id)))
                    .update_expression("SET wasConsumed = :true")
                    .condition_expression(
                        "attribute_exists(pk) AND wasConsumed = :false AND expires_at > :now",
                    )
                    .expression_attribute_values(":true", AttributeValue::Bool(true))
                    .expression_attribute_values(":false", AttributeValue::Bool(false))
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .return_values(ReturnValue::AllOld)
                    .send()
                    .await;
                match res {
                    Ok(out) => {
                        let attrs = out
                            .attributes()
                            .context("consumed pkauth challenge missing attributes")?;
                        Ok(Some(PasskeyAuthChallenge {
                            challenge_id: attr_s(attrs, "challengeId")
                                .context("pkauth missing challengeId")?
                                .to_owned(),
                            sub: attr_s(attrs, "sub").map(str::to_owned),
                            email: attr_s(attrs, "email").map(str::to_owned),
                            decoy: attr_bool(attrs, "decoy").unwrap_or(false),
                            state_json: attr_s(attrs, "stateJson").map(str::to_owned),
                            consumed: true,
                            expires_at: attr_u64(attrs, "expires_at").unwrap_or(0),
                        }))
                    }
                    Err(err) if is_update_conditional_failed(&err) => Ok(None),
                    Err(err) => Err(err).context("consuming passkey auth challenge in DynamoDB"),
                }
            }
        }
    }

    pub async fn get_credentials_for_user(
        &self,
        cred_ids: &[String],
    ) -> anyhow::Result<Vec<StoredCredential>> {
        if cred_ids.is_empty() {
            return Ok(Vec::new());
        }
        match self {
            Self::Memory(mem) => {
                let state = mem.lock().expect("memory store lock poisoned");
                Ok(cred_ids
                    .iter()
                    .filter_map(|id| state.credentials.get(id).cloned())
                    .collect())
            }
            Self::Dynamo { client, table } => {
                let mut out = Vec::with_capacity(cred_ids.len());
                for chunk in cred_ids.chunks(100) {
                    let keys: Vec<HashMap<String, AttributeValue>> = chunk
                        .iter()
                        .map(|id| {
                            HashMap::from([("pk".to_owned(), AttributeValue::S(pk_cred(id)))])
                        })
                        .collect();
                    let mut pending = Some(HashMap::from([(
                        table.clone(),
                        KeysAndAttributes::builder()
                            .set_keys(Some(keys))
                            .consistent_read(true)
                            .build()
                            .context("building BatchGetItem request for credentials")?,
                    )]));
                    let mut attempts = 0usize;
                    while let Some(req_items) = pending.take() {
                        if req_items.is_empty() {
                            break;
                        }
                        let resp = client
                            .batch_get_item()
                            .set_request_items(Some(req_items))
                            .send()
                            .await
                            .context("batch getting passkey credentials from DynamoDB")?;
                        if let Some(items) = resp.responses().and_then(|r| r.get(table)) {
                            for item in items {
                                out.push(parse_credential_item(item)?);
                            }
                        }
                        if let Some(unprocessed) = resp.unprocessed_keys()
                            && !unprocessed.is_empty()
                        {
                            attempts += 1;
                            if attempts >= 3 {
                                bail!("DynamoDB batch_get_item left unprocessed credential keys");
                            }
                            pending = Some(unprocessed.clone());
                        }
                    }
                }
                Ok(out)
            }
        }
    }

    pub async fn get_credential(&self, cred_id: &str) -> anyhow::Result<Option<StoredCredential>> {
        match self {
            Self::Memory(mem) => {
                let state = mem.lock().expect("memory store lock poisoned");
                Ok(state.credentials.get(cred_id).cloned())
            }
            Self::Dynamo { client, table } => {
                let res = client
                    .get_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_cred(cred_id)))
                    .consistent_read(true)
                    .send()
                    .await
                    .context("reading credential from DynamoDB")?;
                res.item().map(parse_credential_item).transpose()
            }
        }
    }

    pub async fn update_credential_after_auth(
        &self,
        cred_id: &str,
        passkey_json: String,
        new_counter: u32,
        now: u64,
    ) -> anyhow::Result<()> {
        match self {
            Self::Memory(mem) => {
                let mut state = mem.lock().expect("memory store lock poisoned");
                if let Some(cred) = state.credentials.get_mut(cred_id)
                    && cred.counter <= new_counter
                {
                    cred.passkey_json = passkey_json;
                    cred.counter = new_counter;
                    cred.last_used_at = Some(now);
                }
                Ok(())
            }
            Self::Dynamo { client, table } => {
                let res = client
                    .update_item()
                    .table_name(table)
                    .key("pk", AttributeValue::S(pk_cred(cred_id)))
                    .update_expression(
                        "SET passkeyJson = :json, #counter = :new_counter, lastUsedAt = :now",
                    )
                    .condition_expression("attribute_exists(pk) AND #counter <= :new_counter")
                    .expression_attribute_names("#counter", "counter")
                    .expression_attribute_values(":json", AttributeValue::S(passkey_json))
                    .expression_attribute_values(
                        ":new_counter",
                        AttributeValue::N(new_counter.to_string()),
                    )
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
                    .send()
                    .await;
                match res {
                    Ok(_) => Ok(()),
                    Err(err) if is_update_conditional_failed(&err) => Ok(()),
                    Err(err) => Err(err).context("updating passkey counter in DynamoDB"),
                }
            }
        }
    }
}

fn attr_s<'a>(item: &'a HashMap<String, AttributeValue>, key: &str) -> Option<&'a str> {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
}

fn attr_u64(item: &HashMap<String, AttributeValue>, key: &str) -> Option<u64> {
    item.get(key)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
}

fn attr_bool(item: &HashMap<String, AttributeValue>, key: &str) -> Option<bool> {
    item.get(key).and_then(|v| v.as_bool().ok()).copied()
}

fn parse_user_item(item: &HashMap<String, AttributeValue>) -> anyhow::Result<UserRecord> {
    let sub = attr_s(item, "sub")
        .context("user item missing sub")?
        .to_owned();
    let email = attr_s(item, "email")
        .context("user item missing email")?
        .to_owned();
    let display_name = attr_s(item, "displayName").map(str::to_owned);
    let email_verified_at = attr_u64(item, "emailVerifiedAt").unwrap_or(0);
    let created_at = attr_u64(item, "createdAt").unwrap_or(0);
    let cred_ids = item
        .get("credIds")
        .and_then(|v| v.as_l().ok())
        .map(|list| {
            list.iter()
                .filter_map(|v| v.as_s().ok().cloned())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    Ok(UserRecord {
        sub,
        email,
        display_name,
        email_verified_at,
        created_at,
        cred_ids,
    })
}

fn parse_credential_item(
    item: &HashMap<String, AttributeValue>,
) -> anyhow::Result<StoredCredential> {
    Ok(StoredCredential {
        cred_id: attr_s(item, "credId")
            .context("credential item missing credId")?
            .to_owned(),
        sub: attr_s(item, "sub")
            .context("credential item missing sub")?
            .to_owned(),
        email: attr_s(item, "email")
            .context("credential item missing email")?
            .to_owned(),
        passkey_json: attr_s(item, "passkeyJson")
            .context("credential item missing passkeyJson")?
            .to_owned(),
        counter: attr_u64(item, "counter").unwrap_or(0) as u32,
        created_at: attr_u64(item, "createdAt").unwrap_or(0),
        last_used_at: attr_u64(item, "lastUsedAt"),
    })
}

fn is_update_conditional_failed(err: &SdkError<UpdateItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(service_err.err(), UpdateItemError::ConditionalCheckFailedException(_))
    )
}

fn is_put_conditional_failed(err: &SdkError<PutItemError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(service_err)
            if matches!(service_err.err(), PutItemError::ConditionalCheckFailedException(_))
    )
}

fn cancellation_reasons(err: &SdkError<TransactWriteItemsError>) -> Option<Vec<Option<String>>> {
    match err {
        SdkError::ServiceError(service_err) => match service_err.err() {
            TransactWriteItemsError::TransactionCanceledException(tx_err) => Some(
                tx_err
                    .cancellation_reasons()
                    .iter()
                    .map(|r| r.code().map(str::to_owned))
                    .collect(),
            ),
            _ => None,
        },
        _ => None,
    }
}
