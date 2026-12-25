//! Domain types, strict boundary parsers, and MCP tool schemas for graph memory.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

pub const MAX_ENTITY_NAME_BYTES: usize = 256;
pub const MAX_ENTITY_SLUG_BYTES: usize = MAX_ENTITY_NAME_BYTES;
pub const MAX_ENTITY_KIND_BYTES: usize = 64;
pub const MAX_ENTITY_SUMMARY_BYTES: usize = 2048;
pub const MAX_PREDICATE_BYTES: usize = 128;
pub const MAX_STATEMENT_BYTES: usize = 4096;
pub const MAX_QUERY_BYTES: usize = 512;
pub const MAX_HOPS: u8 = 2;
pub const DEFAULT_HOPS: u8 = 1;
pub const MIN_LIMIT: usize = 1;
pub const MAX_LIMIT: usize = 50;
pub const DEFAULT_LIMIT: usize = 10;
pub const DEFAULT_SHORT_TERM_TTL_SECONDS: u64 = 86_400; // 24h
pub const MIN_SHORT_TERM_TTL_SECONDS: u64 = 60; // 1m
pub const MAX_SHORT_TERM_TTL_SECONDS: u64 = 2_592_000; // 30d
pub const MAX_SUPERSEDES_FACT_IDS: usize = 32;

/// Identity fields ignored at the boundary so caller identity comes solely from `InternalCaller`.
const SPOOFED_IDENTITY_KEYS: &[&str] = &["user_id", "sub", "agent_id", "client_id"];

#[derive(Debug, thiserror::Error)]
pub enum MemoryError {
    #[error("{0}")]
    InvalidInput(String),
    #[error("{0}")]
    Backend(String),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryScope {
    #[default]
    User,
    Agent,
}

impl MemoryScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Agent => "agent",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryTier {
    #[default]
    LongTerm,
    ShortTerm,
}

impl MemoryTier {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::LongTerm => "long_term",
            Self::ShortTerm => "short_term",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryPlacement {
    UserLongTerm,
    AgentLongTerm,
    AgentShortTerm { ttl_seconds: u64 },
}

impl MemoryPlacement {
    pub fn scope(&self) -> MemoryScope {
        match self {
            Self::UserLongTerm => MemoryScope::User,
            Self::AgentLongTerm | Self::AgentShortTerm { .. } => MemoryScope::Agent,
        }
    }

    pub fn tier(&self) -> MemoryTier {
        match self {
            Self::UserLongTerm | Self::AgentLongTerm => MemoryTier::LongTerm,
            Self::AgentShortTerm { .. } => MemoryTier::ShortTerm,
        }
    }

    pub fn ttl_seconds(&self) -> Option<u64> {
        match self {
            Self::UserLongTerm | Self::AgentLongTerm => None,
            Self::AgentShortTerm { ttl_seconds } => Some(*ttl_seconds),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RecallScope {
    #[default]
    All,
    User,
    Agent,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecallTier {
    #[default]
    All,
    LongTerm,
    ShortTerm,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct EntitySlug(String);

impl EntitySlug {
    /// Normalizes text into a lowercase ASCII alphanumeric and hyphen slug.
    pub fn slugify(input: &str) -> Result<Self, MemoryError> {
        let trimmed = input.trim();
        let mut out = String::with_capacity(trimmed.len());
        let mut prev_dash = false;
        for ch in trimmed.chars() {
            if ch.is_ascii_alphanumeric() {
                out.push(ch.to_ascii_lowercase());
                prev_dash = false;
            } else if !prev_dash && !out.is_empty() {
                out.push('-');
                prev_dash = true;
            }
        }
        while out.ends_with('-') {
            out.pop();
        }
        if out.is_empty() {
            return Err(MemoryError::InvalidInput(
                "identifier must contain at least one ASCII alphanumeric character".to_owned(),
            ));
        }
        if out.len() > MAX_ENTITY_SLUG_BYTES {
            return Err(MemoryError::InvalidInput(format!(
                "identifier exceeds maximum length of {MAX_ENTITY_SLUG_BYTES} bytes"
            )));
        }
        Ok(Self(out))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityInput {
    pub name: String,
    pub kind: String,
    pub summary: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreRequest {
    pub subject: EntityInput,
    pub predicate: String,
    pub object: Option<EntityInput>,
    pub statement: String,
    pub placement: MemoryPlacement,
    pub supersedes_predicate: bool,
    pub supersedes_fact_ids: Vec<String>,
    pub valid_from: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecallRequest {
    pub query: Option<String>,
    pub entity: Option<EntitySlug>,
    pub hops: u8,
    pub as_of: Option<DateTime<Utc>>,
    pub scope: RecallScope,
    pub tier: RecallTier,
    pub limit: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForgetRequest {
    pub fact_id: Option<String>,
    pub subject: Option<EntitySlug>,
    pub predicate: Option<String>,
    pub object: Option<EntitySlug>,
    pub scope: Option<RecallScope>,
    pub tier: Option<RecallTier>,
    pub hard: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StoreResult {
    pub fact_id: String,
    pub subject_slug: String,
    pub object_slug: String,
    pub predicate: String,
    pub scope: MemoryScope,
    pub tier: MemoryTier,
    pub expires_at: Option<String>,
    pub superseded_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct EntityRecord {
    pub slug: String,
    pub name: String,
    pub kind: String,
    pub summary: String,
    pub scope: MemoryScope,
    pub expires_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FactRecord {
    pub fact_id: String,
    pub subject_slug: String,
    pub predicate: String,
    pub object_slug: String,
    pub statement: String,
    pub scope: MemoryScope,
    pub tier: MemoryTier,
    pub valid_from: String,
    pub invalid_at: Option<String>,
    pub expires_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RecallResult {
    pub entities: Vec<EntityRecord>,
    pub facts: Vec<FactRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ForgetResult {
    pub affected: usize,
    pub hard: bool,
}

impl StoreRequest {
    pub fn parse(raw: &Value) -> Result<Self, MemoryError> {
        let obj = expect_object(raw, "arguments")?;
        reject_unknown_keys(
            obj,
            &[
                "subject",
                "predicate",
                "object",
                "statement",
                "scope",
                "tier",
                "ttl_seconds",
                "supersedes_predicate",
                "supersedes_fact_ids",
                "valid_from",
            ],
            true,
        )?;

        let subject_val = obj.get("subject").ok_or_else(|| {
            MemoryError::InvalidInput("missing required field: subject".to_owned())
        })?;
        let subject = parse_entity_input(subject_val, "subject")?;

        let object = match obj.get("object") {
            None => None,
            Some(v) => Some(parse_entity_input(v, "object")?),
        };

        let raw_predicate = if object.is_none() && !obj.contains_key("predicate") {
            "note".to_owned()
        } else {
            parse_required_string(obj, "predicate", MAX_PREDICATE_BYTES)?
        };
        let predicate = EntitySlug::slugify(&raw_predicate)
            .map_err(|e| MemoryError::InvalidInput(format!("invalid predicate: {e}")))?
            .as_str()
            .to_owned();
        if predicate.len() > MAX_PREDICATE_BYTES {
            return Err(MemoryError::InvalidInput(format!(
                "predicate exceeds maximum length of {MAX_PREDICATE_BYTES} bytes"
            )));
        }

        let statement = parse_required_string(obj, "statement", MAX_STATEMENT_BYTES)?;

        let scope = match obj.get("scope") {
            None => MemoryScope::User,
            Some(v) => match v.as_str() {
                Some("user") => MemoryScope::User,
                Some("agent") => MemoryScope::Agent,
                _ => {
                    return Err(MemoryError::InvalidInput(
                        "scope must be 'user' or 'agent'".to_owned(),
                    ));
                }
            },
        };

        let tier = match obj.get("tier") {
            None => MemoryTier::LongTerm,
            Some(v) => match v.as_str() {
                Some("long_term") => MemoryTier::LongTerm,
                Some("short_term") => MemoryTier::ShortTerm,
                _ => {
                    return Err(MemoryError::InvalidInput(
                        "tier must be 'long_term' or 'short_term'".to_owned(),
                    ));
                }
            },
        };

        if scope == MemoryScope::User && tier == MemoryTier::ShortTerm {
            return Err(MemoryError::InvalidInput(
                "short_term tier is only supported for scope 'agent'".to_owned(),
            ));
        }

        if tier != MemoryTier::ShortTerm && obj.contains_key("ttl_seconds") {
            return Err(MemoryError::InvalidInput(
                "ttl_seconds is only valid when tier is 'short_term'".to_owned(),
            ));
        }

        let placement = match (scope, tier) {
            (MemoryScope::User, MemoryTier::LongTerm) => MemoryPlacement::UserLongTerm,
            (MemoryScope::Agent, MemoryTier::LongTerm) => MemoryPlacement::AgentLongTerm,
            (MemoryScope::Agent, MemoryTier::ShortTerm) => {
                let ttl_seconds = match obj.get("ttl_seconds") {
                    None => DEFAULT_SHORT_TERM_TTL_SECONDS,
                    Some(v) => {
                        let n = v.as_u64().ok_or_else(|| {
                            MemoryError::InvalidInput(format!(
                                "ttl_seconds must be an integer between {MIN_SHORT_TERM_TTL_SECONDS} and {MAX_SHORT_TERM_TTL_SECONDS}"
                            ))
                        })?;
                        if !(MIN_SHORT_TERM_TTL_SECONDS..=MAX_SHORT_TERM_TTL_SECONDS).contains(&n) {
                            return Err(MemoryError::InvalidInput(format!(
                                "ttl_seconds must be between {MIN_SHORT_TERM_TTL_SECONDS} and {MAX_SHORT_TERM_TTL_SECONDS}"
                            )));
                        }
                        n
                    }
                };
                MemoryPlacement::AgentShortTerm { ttl_seconds }
            }
            (MemoryScope::User, MemoryTier::ShortTerm) => unreachable!(),
        };

        let supersedes_predicate = match obj.get("supersedes_predicate") {
            None => false,
            Some(v) => v.as_bool().ok_or_else(|| {
                MemoryError::InvalidInput("supersedes_predicate must be a boolean".to_owned())
            })?,
        };

        let supersedes_fact_ids = match obj.get("supersedes_fact_ids") {
            None => Vec::new(),
            Some(v) => {
                let arr = v.as_array().ok_or_else(|| {
                    MemoryError::InvalidInput(
                        "supersedes_fact_ids must be an array of fact_id strings".to_owned(),
                    )
                })?;
                if arr.len() > MAX_SUPERSEDES_FACT_IDS {
                    return Err(MemoryError::InvalidInput(format!(
                        "supersedes_fact_ids exceeds maximum of {MAX_SUPERSEDES_FACT_IDS} ids"
                    )));
                }
                let mut ids = Vec::with_capacity(arr.len());
                for item in arr {
                    let s = item.as_str().ok_or_else(|| {
                        MemoryError::InvalidInput(
                            "supersedes_fact_ids entries must be non-empty strings".to_owned(),
                        )
                    })?;
                    let trimmed = s.trim();
                    if trimmed.is_empty() {
                        return Err(MemoryError::InvalidInput(
                            "supersedes_fact_ids entries must be non-empty strings".to_owned(),
                        ));
                    }
                    if trimmed.len() > MAX_STATEMENT_BYTES {
                        return Err(MemoryError::InvalidInput(format!(
                            "supersedes_fact_ids entry exceeds maximum length of {MAX_STATEMENT_BYTES} bytes"
                        )));
                    }
                    if !ids.iter().any(|existing: &String| existing == trimmed) {
                        ids.push(trimmed.to_owned());
                    }
                }
                ids
            }
        };

        let valid_from = parse_optional_rfc3339(obj, "valid_from")?;

        Ok(Self {
            subject,
            predicate,
            object,
            statement,
            placement,
            supersedes_predicate,
            supersedes_fact_ids,
            valid_from,
        })
    }
}

impl RecallRequest {
    pub fn parse(raw: &Value) -> Result<Self, MemoryError> {
        let obj = expect_object(raw, "arguments")?;
        reject_unknown_keys(
            obj,
            &["query", "entity", "hops", "as_of", "scope", "tier", "limit"],
            true,
        )?;

        let query = parse_optional_nonempty_string(obj, "query", MAX_QUERY_BYTES)?;

        let entity = parse_optional_slug(obj, "entity", MAX_ENTITY_SLUG_BYTES)?;

        if query.is_none() && entity.is_none() {
            return Err(MemoryError::InvalidInput(
                "memory_recall requires at least one of 'query' or 'entity'".to_owned(),
            ));
        }

        let hops = match obj.get("hops") {
            None => DEFAULT_HOPS,
            Some(v) => {
                let n = v.as_u64().ok_or_else(|| {
                    MemoryError::InvalidInput("hops must be an integer between 0 and 2".to_owned())
                })?;
                if n > u64::from(MAX_HOPS) {
                    return Err(MemoryError::InvalidInput(format!(
                        "hops must be between 0 and {MAX_HOPS}"
                    )));
                }
                n as u8
            }
        };

        let as_of = parse_optional_rfc3339(obj, "as_of")?;

        let scope = parse_optional_recall_scope(obj)?.unwrap_or(RecallScope::All);
        let tier = parse_optional_recall_tier(obj)?.unwrap_or(RecallTier::All);

        if scope == RecallScope::User && tier == RecallTier::ShortTerm {
            return Err(MemoryError::InvalidInput(
                "short_term tier only exists in scope 'agent' or 'all'".to_owned(),
            ));
        }

        let limit = match obj.get("limit") {
            None => DEFAULT_LIMIT,
            Some(v) => {
                let n = v.as_u64().ok_or_else(|| {
                    MemoryError::InvalidInput(format!(
                        "limit must be an integer between {MIN_LIMIT} and {MAX_LIMIT}"
                    ))
                })?;
                if n < MIN_LIMIT as u64 || n > MAX_LIMIT as u64 {
                    return Err(MemoryError::InvalidInput(format!(
                        "limit must be between {MIN_LIMIT} and {MAX_LIMIT}"
                    )));
                }
                n as usize
            }
        };

        Ok(Self {
            query,
            entity,
            hops,
            as_of,
            scope,
            tier,
            limit,
        })
    }
}

impl ForgetRequest {
    pub fn parse(raw: &Value) -> Result<Self, MemoryError> {
        let obj = expect_object(raw, "arguments")?;
        reject_unknown_keys(
            obj,
            &[
                "fact_id",
                "subject",
                "predicate",
                "object",
                "scope",
                "tier",
                "hard",
            ],
            true,
        )?;

        let fact_id = parse_optional_nonempty_string(obj, "fact_id", MAX_STATEMENT_BYTES)?;
        let subject = parse_optional_slug(obj, "subject", MAX_ENTITY_SLUG_BYTES)?;
        let predicate = parse_optional_slug(obj, "predicate", MAX_PREDICATE_BYTES)?
            .map(|s| s.as_str().to_owned());
        let object = parse_optional_slug(obj, "object", MAX_ENTITY_SLUG_BYTES)?;
        let scope = parse_optional_recall_scope(obj)?;
        let tier = parse_optional_recall_tier(obj)?;

        if fact_id.is_some()
            && (subject.is_some()
                || predicate.is_some()
                || object.is_some()
                || scope.is_some()
                || tier.is_some())
        {
            return Err(MemoryError::InvalidInput(
                "memory_forget does not accept fact_id together with subject, predicate, object, scope, or tier"
                    .to_owned(),
            ));
        }

        if scope == Some(RecallScope::User) && tier == Some(RecallTier::ShortTerm) {
            return Err(MemoryError::InvalidInput(
                "short_term tier only exists in scope 'agent' or 'all'".to_owned(),
            ));
        }

        let clears_agent_short_term =
            scope == Some(RecallScope::Agent) && tier == Some(RecallTier::ShortTerm);

        if fact_id.is_none()
            && subject.is_none()
            && predicate.is_none()
            && object.is_none()
            && !clears_agent_short_term
        {
            return Err(MemoryError::InvalidInput(
                "memory_forget requires fact_id, at least one of subject/predicate/object, or scope 'agent' with tier 'short_term'"
                    .to_owned(),
            ));
        }

        let hard = match obj.get("hard") {
            None => false,
            Some(v) => v
                .as_bool()
                .ok_or_else(|| MemoryError::InvalidInput("hard must be a boolean".to_owned()))?,
        };

        Ok(Self {
            fact_id,
            subject,
            predicate,
            object,
            scope,
            tier,
            hard,
        })
    }
}

pub fn memory_tool_schemas() -> Vec<Value> {
    let entity_schema = json!({
        "type": "object",
        "required": ["name", "kind"],
        "properties": {
            "name": {
                "type": "string",
                "minLength": 1,
                "maxLength": MAX_ENTITY_NAME_BYTES,
                "description": "Display name of the entity."
            },
            "kind": {
                "type": "string",
                "minLength": 1,
                "maxLength": MAX_ENTITY_KIND_BYTES,
                "description": "Category such as person, project, database, preference, or note."
            },
            "summary": {
                "type": "string",
                "maxLength": MAX_ENTITY_SUMMARY_BYTES,
                "description": "Optional brief summary; omitted or empty preserves any existing summary."
            }
        },
        "additionalProperties": false
    });

    vec![
        json!({
            "name": "memory_store",
            "description": "Atomically upsert subject (and optional object) entities and record a bi-temporal fact edge scoped to the verified caller. For facts about the user (such as name, preferences, location, or work), always use the stable canonical subject {\"name\": \"user\", \"kind\": \"person\"} so single-valued updates (for example user -> has-name -> NewName with supersedes_predicate=true) replace prior values in one call without creating duplicate person entities. When object is omitted, stores a self-edge note on subject with predicate defaulting to 'note'.",
            "inputSchema": {
                "type": "object",
                "required": ["subject", "statement"],
                "properties": {
                    "subject": entity_schema,
                    "predicate": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_PREDICATE_BYTES,
                        "description": "Relationship label normalized to a lowercase hyphenated slug. Required when object is provided; defaults to 'note' when object is omitted."
                    },
                    "object": entity_schema,
                    "statement": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_STATEMENT_BYTES,
                        "description": "Human-readable sentence describing the fact."
                    },
                    "scope": {
                        "type": "string",
                        "enum": ["user", "agent"],
                        "default": "user",
                        "description": "Shared across the user's teammates ('user') or isolated to the calling agent's notepad ('agent')."
                    },
                    "tier": {
                        "type": "string",
                        "enum": ["long_term", "short_term"],
                        "default": "long_term",
                        "description": "Retention tier. 'short_term' is only valid when scope is 'agent'."
                    },
                    "ttl_seconds": {
                        "type": "integer",
                        "minimum": MIN_SHORT_TERM_TTL_SECONDS,
                        "maximum": MAX_SHORT_TERM_TTL_SECONDS,
                        "description": "Time-to-live in seconds for agent short_term memory (defaults to 86400). Rejected unless scope is 'agent' and tier is 'short_term'."
                    },
                    "supersedes_predicate": {
                        "type": "boolean",
                        "default": false,
                        "description": "When true, soft-invalidates existing active facts with the same subject, predicate, scope, and tier. Prefer this for single-valued updates on a stable subject (such as user -> has-name -> NewName). Use supersedes_fact_ids when replacing legacy facts whose subject or predicate changed."
                    },
                    "supersedes_fact_ids": {
                        "type": "array",
                        "maxItems": MAX_SUPERSEDES_FACT_IDS,
                        "items": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": MAX_STATEMENT_BYTES
                        },
                        "description": "Optional list of prior fact_id values (from memory_recall) to atomically soft-invalidate in the same transaction, even when subject or predicate changed."
                    },
                    "valid_from": {
                        "type": "string",
                        "format": "date-time",
                        "description": "Optional RFC3339 timestamp when the fact became valid; defaults to now."
                    }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "memory_recall",
            "description": "Search graph memory by BM25 text or entity slug with optional 0-2 hop expansion, scope/tier filters, and point-in-time as_of.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_QUERY_BYTES,
                        "description": "BM25 search query across entity names/summaries and fact statements/predicates."
                    },
                    "entity": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_ENTITY_SLUG_BYTES,
                        "description": "Entity name or slug to seed graph traversal (use 'user' for facts about the human)."
                    },
                    "hops": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": MAX_HOPS,
                        "default": DEFAULT_HOPS,
                        "description": "Graph expansion depth from seed entities."
                    },
                    "as_of": {
                        "type": "string",
                        "format": "date-time",
                        "description": "Optional RFC3339 timestamp for historical point-in-time recall."
                    },
                    "scope": {
                        "type": "string",
                        "enum": ["all", "user", "agent"],
                        "default": "all",
                        "description": "Scope filter scoped to the verified caller."
                    },
                    "tier": {
                        "type": "string",
                        "enum": ["all", "long_term", "short_term"],
                        "default": "all",
                        "description": "Retention tier filter on facts. 'short_term' is invalid when scope is 'user'."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": MIN_LIMIT,
                        "maximum": MAX_LIMIT,
                        "default": DEFAULT_LIMIT,
                        "description": "Maximum seed matches per search query."
                    }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "memory_forget",
            "description": "Soft-invalidate (default) or hard-delete fact edges matching fact_id, any provided subject/predicate/object selector (optionally narrowed by scope/tier), or scope='agent' with tier='short_term' to clear the agent's scratchpad.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "fact_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_STATEMENT_BYTES,
                        "description": "Specific fact record id (e.g. fact:<key>)."
                    },
                    "subject": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_ENTITY_SLUG_BYTES,
                        "description": "Subject entity name or slug selector."
                    },
                    "predicate": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_PREDICATE_BYTES,
                        "description": "Predicate slug selector."
                    },
                    "object": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_ENTITY_SLUG_BYTES,
                        "description": "Object entity name or slug selector."
                    },
                    "scope": {
                        "type": "string",
                        "enum": ["all", "user", "agent"],
                        "description": "Optional scope filter when deleting by selector (cannot be combined with fact_id)."
                    },
                    "tier": {
                        "type": "string",
                        "enum": ["all", "long_term", "short_term"],
                        "description": "Optional retention tier filter when deleting by selector (cannot be combined with fact_id; 'short_term' is invalid when scope is 'user')."
                    },
                    "hard": {
                        "type": "boolean",
                        "default": false,
                        "description": "When true, permanently deletes matching edges instead of setting invalid_at."
                    }
                },
                "additionalProperties": false
            }
        }),
    ]
}

fn expect_object<'a>(raw: &'a Value, field: &str) -> Result<&'a Map<String, Value>, MemoryError> {
    raw.as_object()
        .ok_or_else(|| MemoryError::InvalidInput(format!("{field} must be a JSON object")))
}

fn reject_unknown_keys(
    obj: &Map<String, Value>,
    allowed: &[&str],
    ignore_spoofed_identity: bool,
) -> Result<(), MemoryError> {
    for key in obj.keys() {
        if allowed.contains(&key.as_str()) {
            continue;
        }
        if ignore_spoofed_identity && SPOOFED_IDENTITY_KEYS.contains(&key.as_str()) {
            continue;
        }
        return Err(MemoryError::InvalidInput(format!(
            "unexpected field: {key}"
        )));
    }
    Ok(())
}

fn parse_optional_recall_scope(
    obj: &Map<String, Value>,
) -> Result<Option<RecallScope>, MemoryError> {
    let Some(v) = obj.get("scope") else {
        return Ok(None);
    };
    match v.as_str() {
        Some("all") => Ok(Some(RecallScope::All)),
        Some("user") => Ok(Some(RecallScope::User)),
        Some("agent") => Ok(Some(RecallScope::Agent)),
        _ => Err(MemoryError::InvalidInput(
            "scope must be 'all', 'user', or 'agent'".to_owned(),
        )),
    }
}

fn parse_optional_recall_tier(obj: &Map<String, Value>) -> Result<Option<RecallTier>, MemoryError> {
    let Some(v) = obj.get("tier") else {
        return Ok(None);
    };
    match v.as_str() {
        Some("all") => Ok(Some(RecallTier::All)),
        Some("long_term") => Ok(Some(RecallTier::LongTerm)),
        Some("short_term") => Ok(Some(RecallTier::ShortTerm)),
        _ => Err(MemoryError::InvalidInput(
            "tier must be 'all', 'long_term', or 'short_term'".to_owned(),
        )),
    }
}

fn parse_entity_input(raw: &Value, field: &str) -> Result<EntityInput, MemoryError> {
    let obj = expect_object(raw, field)?;
    reject_unknown_keys(obj, &["name", "kind", "summary"], false)
        .map_err(|e| MemoryError::InvalidInput(format!("{field}: {e}")))?;

    let name = parse_required_string(obj, "name", MAX_ENTITY_NAME_BYTES)
        .map_err(|e| MemoryError::InvalidInput(format!("{field}.{e}")))?;
    EntitySlug::slugify(&name)
        .map_err(|e| MemoryError::InvalidInput(format!("invalid {field}.name: {e}")))?;
    let kind = parse_required_string(obj, "kind", MAX_ENTITY_KIND_BYTES)
        .map_err(|e| MemoryError::InvalidInput(format!("{field}.{e}")))?;
    let summary = match obj.get("summary") {
        None => String::new(),
        Some(v) => {
            let s = v.as_str().ok_or_else(|| {
                MemoryError::InvalidInput(format!("{field}.summary must be a string"))
            })?;
            if s.len() > MAX_ENTITY_SUMMARY_BYTES {
                return Err(MemoryError::InvalidInput(format!(
                    "{field}.summary exceeds maximum length of {MAX_ENTITY_SUMMARY_BYTES} bytes"
                )));
            }
            s.trim().to_owned()
        }
    };

    Ok(EntityInput {
        name,
        kind,
        summary,
    })
}

fn parse_required_string(
    obj: &Map<String, Value>,
    field: &str,
    max_bytes: usize,
) -> Result<String, MemoryError> {
    let val = obj
        .get(field)
        .ok_or_else(|| MemoryError::InvalidInput(format!("missing required field: {field}")))?;
    let s = val
        .as_str()
        .ok_or_else(|| MemoryError::InvalidInput(format!("{field} must be a string")))?;
    if s.len() > max_bytes {
        return Err(MemoryError::InvalidInput(format!(
            "{field} exceeds maximum length of {max_bytes} bytes"
        )));
    }
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(MemoryError::InvalidInput(format!(
            "{field} must not be empty"
        )));
    }
    Ok(trimmed.to_owned())
}

fn parse_optional_nonempty_string(
    obj: &Map<String, Value>,
    field: &str,
    max_bytes: usize,
) -> Result<Option<String>, MemoryError> {
    let Some(val) = obj.get(field) else {
        return Ok(None);
    };
    let s = val
        .as_str()
        .ok_or_else(|| MemoryError::InvalidInput(format!("{field} must be a string")))?;
    if s.len() > max_bytes {
        return Err(MemoryError::InvalidInput(format!(
            "{field} exceeds maximum length of {max_bytes} bytes"
        )));
    }
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(MemoryError::InvalidInput(format!(
            "{field} must not be empty"
        )));
    }
    Ok(Some(trimmed.to_owned()))
}

fn parse_optional_slug(
    obj: &Map<String, Value>,
    field: &str,
    max_bytes: usize,
) -> Result<Option<EntitySlug>, MemoryError> {
    let Some(val) = obj.get(field) else {
        return Ok(None);
    };
    let s = val
        .as_str()
        .ok_or_else(|| MemoryError::InvalidInput(format!("{field} must be a string")))?;
    if s.len() > max_bytes {
        return Err(MemoryError::InvalidInput(format!(
            "{field} exceeds maximum length of {max_bytes} bytes"
        )));
    }
    let slug = EntitySlug::slugify(s)
        .map_err(|e| MemoryError::InvalidInput(format!("invalid {field}: {e}")))?;
    Ok(Some(slug))
}

fn parse_optional_rfc3339(
    obj: &Map<String, Value>,
    field: &str,
) -> Result<Option<DateTime<Utc>>, MemoryError> {
    let Some(val) = obj.get(field) else {
        return Ok(None);
    };
    let s = val
        .as_str()
        .ok_or_else(|| MemoryError::InvalidInput(format!("{field} must be an RFC3339 string")))?;
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(MemoryError::InvalidInput(format!(
            "{field} must not be empty"
        )));
    }
    let parsed = DateTime::parse_from_rfc3339(trimmed)
        .map_err(|_| {
            MemoryError::InvalidInput(format!("{field} must be a valid RFC3339 timestamp"))
        })?
        .with_timezone(&Utc);
    Ok(Some(parsed))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_store_json() -> Value {
        json!({
            "subject": { "name": "Jack", "kind": "person", "summary": "Creator" },
            "predicate": "works_on",
            "object": { "name": "Tessera", "kind": "project" },
            "statement": "Jack works on Tessera"
        })
    }

    #[test]
    fn memory_placement_accessors_match_variants() {
        let user_lt = MemoryPlacement::UserLongTerm;
        assert_eq!(user_lt.scope(), MemoryScope::User);
        assert_eq!(user_lt.tier(), MemoryTier::LongTerm);
        assert_eq!(user_lt.ttl_seconds(), None);

        let agent_lt = MemoryPlacement::AgentLongTerm;
        assert_eq!(agent_lt.scope(), MemoryScope::Agent);
        assert_eq!(agent_lt.tier(), MemoryTier::LongTerm);
        assert_eq!(agent_lt.ttl_seconds(), None);

        let agent_st = MemoryPlacement::AgentShortTerm { ttl_seconds: 300 };
        assert_eq!(agent_st.scope(), MemoryScope::Agent);
        assert_eq!(agent_st.tier(), MemoryTier::ShortTerm);
        assert_eq!(agent_st.ttl_seconds(), Some(300));
    }

    #[test]
    fn slugify_normalizes_and_rejects_empty_or_oversized() {
        assert_eq!(
            EntitySlug::slugify("  Works_On / V2! ").unwrap().as_str(),
            "works-on-v2"
        );
        assert_eq!(
            EntitySlug::slugify("Hello---World").unwrap().as_str(),
            "hello-world"
        );
        assert!(EntitySlug::slugify("").is_err());
        assert!(EntitySlug::slugify("   ---!!!   ").is_err());
        assert_eq!(
            EntitySlug::slugify(&"a".repeat(MAX_ENTITY_SLUG_BYTES))
                .unwrap()
                .as_str()
                .len(),
            MAX_ENTITY_SLUG_BYTES
        );
        assert!(EntitySlug::slugify(&"a".repeat(MAX_ENTITY_SLUG_BYTES + 1)).is_err());
    }

    #[test]
    fn store_enforces_exact_bounds_placement_and_self_edge_defaults() {
        let mut at_max = valid_store_json();
        at_max["subject"]["name"] = json!("n".repeat(MAX_ENTITY_NAME_BYTES));
        at_max["subject"]["kind"] = json!("k".repeat(MAX_ENTITY_KIND_BYTES));
        at_max["subject"]["summary"] = json!("s".repeat(MAX_ENTITY_SUMMARY_BYTES));
        at_max["object"]["name"] = json!("o".repeat(MAX_ENTITY_NAME_BYTES));
        at_max["object"]["kind"] = json!("k".repeat(MAX_ENTITY_KIND_BYTES));
        at_max["object"]["summary"] = json!("s".repeat(MAX_ENTITY_SUMMARY_BYTES));
        at_max["predicate"] = json!("p".repeat(MAX_PREDICATE_BYTES));
        at_max["statement"] = json!("t".repeat(MAX_STATEMENT_BYTES));
        at_max["valid_from"] = json!("2026-01-02T03:04:05Z");
        at_max["supersedes_predicate"] = json!(true);
        at_max["supersedes_fact_ids"] = json!(
            (0..MAX_SUPERSEDES_FACT_IDS)
                .map(|i| format!("fact:id{i}"))
                .collect::<Vec<_>>()
        );
        at_max["scope"] = json!("agent");
        at_max["tier"] = json!("short_term");
        at_max["ttl_seconds"] = json!(MAX_SHORT_TERM_TTL_SECONDS);

        let parsed = StoreRequest::parse(&at_max).expect("exact bounds must pass");
        assert_eq!(parsed.subject.name.len(), MAX_ENTITY_NAME_BYTES);
        assert_eq!(parsed.subject.kind.len(), MAX_ENTITY_KIND_BYTES);
        assert_eq!(parsed.subject.summary.len(), MAX_ENTITY_SUMMARY_BYTES);
        assert_eq!(parsed.predicate.len(), MAX_PREDICATE_BYTES);
        assert_eq!(parsed.statement.len(), MAX_STATEMENT_BYTES);
        assert_eq!(
            parsed.placement,
            MemoryPlacement::AgentShortTerm {
                ttl_seconds: MAX_SHORT_TERM_TTL_SECONDS
            }
        );
        assert!(parsed.supersedes_predicate);
        assert_eq!(parsed.supersedes_fact_ids.len(), MAX_SUPERSEDES_FACT_IDS);
        assert!(parsed.valid_from.is_some());

        let mut deduped = valid_store_json();
        deduped["supersedes_fact_ids"] = json!(["  fact:a ", "fact:b", "fact:a", " fact:c"]);
        assert_eq!(
            StoreRequest::parse(&deduped).unwrap().supersedes_fact_ids,
            vec!["fact:a", "fact:b", "fact:c"]
        );

        // Agent short-term defaults ttl_seconds to DEFAULT_SHORT_TERM_TTL_SECONDS.
        let mut default_ttl = valid_store_json();
        default_ttl["scope"] = json!("agent");
        default_ttl["tier"] = json!("short_term");
        assert_eq!(
            StoreRequest::parse(&default_ttl).unwrap().placement,
            MemoryPlacement::AgentShortTerm {
                ttl_seconds: DEFAULT_SHORT_TERM_TTL_SECONDS
            }
        );

        // Agent short-term accepts MIN_SHORT_TERM_TTL_SECONDS.
        default_ttl["ttl_seconds"] = json!(MIN_SHORT_TERM_TTL_SECONDS);
        assert_eq!(
            StoreRequest::parse(&default_ttl).unwrap().placement,
            MemoryPlacement::AgentShortTerm {
                ttl_seconds: MIN_SHORT_TERM_TTL_SECONDS
            }
        );

        // Omitting object defaults predicate to "note".
        let note = json!({
            "subject": { "name": "Scratchpad", "kind": "note" },
            "statement": "Remember to check deploy logs",
            "scope": "agent"
        });
        let parsed_note = StoreRequest::parse(&note).unwrap();
        assert!(parsed_note.object.is_none());
        assert_eq!(parsed_note.predicate, "note");
        assert_eq!(parsed_note.placement, MemoryPlacement::AgentLongTerm);

        // Omitting object still allows custom predicate.
        let custom_note = json!({
            "subject": { "name": "Scratchpad", "kind": "note" },
            "predicate": "todo_item",
            "statement": "Re-run migration"
        });
        let parsed_custom_note = StoreRequest::parse(&custom_note).unwrap();
        assert!(parsed_custom_note.object.is_none());
        assert_eq!(parsed_custom_note.predicate, "todo-item");
        assert_eq!(parsed_custom_note.placement, MemoryPlacement::UserLongTerm);

        let cases: &[(&str, Value)] = &[
            ("subject.name", {
                let mut v = valid_store_json();
                v["subject"]["name"] = json!("n".repeat(MAX_ENTITY_NAME_BYTES + 1));
                v
            }),
            ("subject.kind", {
                let mut v = valid_store_json();
                v["subject"]["kind"] = json!("k".repeat(MAX_ENTITY_KIND_BYTES + 1));
                v
            }),
            ("subject.summary", {
                let mut v = valid_store_json();
                v["subject"]["summary"] = json!("s".repeat(MAX_ENTITY_SUMMARY_BYTES + 1));
                v
            }),
            ("object.name", {
                let mut v = valid_store_json();
                v["object"]["name"] = json!("o".repeat(MAX_ENTITY_NAME_BYTES + 1));
                v
            }),
            ("object.kind", {
                let mut v = valid_store_json();
                v["object"]["kind"] = json!("k".repeat(MAX_ENTITY_KIND_BYTES + 1));
                v
            }),
            ("object.summary", {
                let mut v = valid_store_json();
                v["object"]["summary"] = json!("s".repeat(MAX_ENTITY_SUMMARY_BYTES + 1));
                v
            }),
            ("predicate", {
                let mut v = valid_store_json();
                v["predicate"] = json!("p".repeat(MAX_PREDICATE_BYTES + 1));
                v
            }),
            ("object without predicate", {
                let mut v = valid_store_json();
                v.as_object_mut().unwrap().remove("predicate");
                v
            }),
            ("statement", {
                let mut v = valid_store_json();
                v["statement"] = json!("t".repeat(MAX_STATEMENT_BYTES + 1));
                v
            }),
            ("invalid valid_from", {
                let mut v = valid_store_json();
                v["valid_from"] = json!("not-a-timestamp");
                v
            }),
            ("legacy visibility rejected", {
                let mut v = valid_store_json();
                v["visibility"] = json!("shared");
                v
            }),
            ("invalid scope", {
                let mut v = valid_store_json();
                v["scope"] = json!("shared");
                v
            }),
            ("invalid tier", {
                let mut v = valid_store_json();
                v["tier"] = json!("ephemeral");
                v
            }),
            ("user short_term rejected", {
                let mut v = valid_store_json();
                v["scope"] = json!("user");
                v["tier"] = json!("short_term");
                v
            }),
            ("default user short_term rejected", {
                let mut v = valid_store_json();
                v["tier"] = json!("short_term");
                v
            }),
            ("ttl_seconds on user long_term", {
                let mut v = valid_store_json();
                v["ttl_seconds"] = json!(600);
                v
            }),
            ("ttl_seconds on agent long_term", {
                let mut v = valid_store_json();
                v["scope"] = json!("agent");
                v["tier"] = json!("long_term");
                v["ttl_seconds"] = json!(600);
                v
            }),
            ("ttl_seconds below min", {
                let mut v = valid_store_json();
                v["scope"] = json!("agent");
                v["tier"] = json!("short_term");
                v["ttl_seconds"] = json!(MIN_SHORT_TERM_TTL_SECONDS - 1);
                v
            }),
            ("ttl_seconds above max", {
                let mut v = valid_store_json();
                v["scope"] = json!("agent");
                v["tier"] = json!("short_term");
                v["ttl_seconds"] = json!(MAX_SHORT_TERM_TTL_SECONDS + 1);
                v
            }),
            ("ttl_seconds non-integer float", {
                let mut v = valid_store_json();
                v["scope"] = json!("agent");
                v["tier"] = json!("short_term");
                v["ttl_seconds"] = json!(120.5);
                v
            }),
            ("ttl_seconds string", {
                let mut v = valid_store_json();
                v["scope"] = json!("agent");
                v["tier"] = json!("short_term");
                v["ttl_seconds"] = json!("120");
                v
            }),
            ("wrong supersedes_predicate type", {
                let mut v = valid_store_json();
                v["supersedes_predicate"] = json!("yes");
                v
            }),
            ("supersedes_fact_ids non-array", {
                let mut v = valid_store_json();
                v["supersedes_fact_ids"] = json!("fact:abc");
                v
            }),
            ("supersedes_fact_ids non-string entry", {
                let mut v = valid_store_json();
                v["supersedes_fact_ids"] = json!([123]);
                v
            }),
            ("supersedes_fact_ids empty entry", {
                let mut v = valid_store_json();
                v["supersedes_fact_ids"] = json!(["   "]);
                v
            }),
            ("supersedes_fact_ids exceeds max items", {
                let mut v = valid_store_json();
                v["supersedes_fact_ids"] = json!(
                    (0..=MAX_SUPERSEDES_FACT_IDS)
                        .map(|i| format!("fact:id{i}"))
                        .collect::<Vec<_>>()
                );
                v
            }),
            ("supersedes_fact_ids entry exceeds max bytes", {
                let mut v = valid_store_json();
                v["supersedes_fact_ids"] = json!(["f".repeat(MAX_STATEMENT_BYTES + 1)]);
                v
            }),
            ("empty statement", {
                let mut v = valid_store_json();
                v["statement"] = json!("   ");
                v
            }),
            ("unknown nested field", {
                let mut v = valid_store_json();
                v["subject"]["extra"] = json!(1);
                v
            }),
            ("punctuation-only subject name", {
                let mut v = valid_store_json();
                v["subject"]["name"] = json!("!!!");
                v
            }),
            ("punctuation-only object name", {
                let mut v = valid_store_json();
                v["object"]["name"] = json!("東京");
                v
            }),
        ];
        for (label, payload) in cases {
            assert!(
                StoreRequest::parse(payload).is_err(),
                "expected store parse failure for {label}"
            );
        }

        let norm = StoreRequest::parse(&valid_store_json()).unwrap();
        assert_eq!(norm.predicate, "works-on");
        assert_eq!(norm.object.as_ref().unwrap().summary, "");
        assert_eq!(norm.placement, MemoryPlacement::UserLongTerm);
        assert!(!norm.supersedes_predicate);
        assert!(norm.supersedes_fact_ids.is_empty());
        assert!(norm.valid_from.is_none());
    }

    #[test]
    fn spoofed_identity_keys_ignored_and_unknown_keys_rejected() {
        let mut store = valid_store_json();
        store["user_id"] = json!("evil");
        store["sub"] = json!("evil");
        store["agent_id"] = json!("evil");
        store["client_id"] = json!("evil");
        assert!(StoreRequest::parse(&store).is_ok());

        let mut store_unknown = valid_store_json();
        store_unknown["unexpected"] = json!(true);
        assert!(StoreRequest::parse(&store_unknown).is_err());

        let recall = json!({
            "query": "tessera",
            "user_id": "evil",
            "sub": "evil",
            "agent_id": "evil",
            "client_id": "evil"
        });
        assert!(RecallRequest::parse(&recall).is_ok());
        assert!(RecallRequest::parse(&json!({ "query": "tessera", "extra": 1 })).is_err());

        let forget = json!({
            "fact_id": "fact:abc",
            "user_id": "evil",
            "sub": "evil",
            "agent_id": "evil",
            "client_id": "evil"
        });
        assert!(ForgetRequest::parse(&forget).is_ok());
        assert!(ForgetRequest::parse(&json!({ "fact_id": "fact:abc", "extra": 1 })).is_err());
    }

    #[test]
    fn recall_validates_selector_bounds_scope_and_tier() {
        assert!(RecallRequest::parse(&json!({})).is_err());
        assert!(RecallRequest::parse(&json!({ "query": "   " })).is_err());
        assert!(RecallRequest::parse(&json!({ "entity": "!!!" })).is_err());

        let at_max = RecallRequest::parse(&json!({
            "query": "q".repeat(MAX_QUERY_BYTES),
            "entity": "e".repeat(MAX_ENTITY_SLUG_BYTES),
            "hops": MAX_HOPS,
            "limit": MAX_LIMIT,
            "scope": "agent",
            "tier": "short_term",
            "as_of": "2026-06-01T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(at_max.query.as_deref().unwrap().len(), MAX_QUERY_BYTES);
        assert_eq!(
            at_max.entity.as_ref().unwrap().as_str().len(),
            MAX_ENTITY_SLUG_BYTES
        );
        assert_eq!(at_max.hops, MAX_HOPS);
        assert_eq!(at_max.limit, MAX_LIMIT);
        assert_eq!(at_max.scope, RecallScope::Agent);
        assert_eq!(at_max.tier, RecallTier::ShortTerm);

        let at_min = RecallRequest::parse(&json!({
            "entity": "Jack",
            "hops": 0,
            "limit": MIN_LIMIT,
            "scope": "user",
            "tier": "long_term"
        }))
        .unwrap();
        assert_eq!(at_min.hops, 0);
        assert_eq!(at_min.limit, MIN_LIMIT);
        assert_eq!(at_min.scope, RecallScope::User);
        assert_eq!(at_min.tier, RecallTier::LongTerm);

        let all_st = RecallRequest::parse(&json!({
            "query": "temp",
            "scope": "all",
            "tier": "short_term"
        }))
        .unwrap();
        assert_eq!(all_st.scope, RecallScope::All);
        assert_eq!(all_st.tier, RecallTier::ShortTerm);

        for bad in [
            json!({ "query": "q".repeat(MAX_QUERY_BYTES + 1) }),
            json!({ "entity": "e".repeat(MAX_ENTITY_SLUG_BYTES + 1) }),
            json!({ "query": "ok", "hops": MAX_HOPS + 1 }),
            json!({ "query": "ok", "hops": -1 }),
            json!({ "query": "ok", "hops": "1" }),
            json!({ "query": "ok", "limit": 0 }),
            json!({ "query": "ok", "limit": MAX_LIMIT + 1 }),
            json!({ "query": "ok", "limit": "10" }),
            json!({ "query": "ok", "as_of": "yesterday" }),
            json!({ "query": "ok", "as_of": "" }),
            json!({ "query": "ok", "scope": "shared" }),
            json!({ "query": "ok", "scope": "private" }),
            json!({ "query": "ok", "tier": "ephemeral" }),
            json!({ "query": "ok", "scope": "user", "tier": "short_term" }),
            json!({ "query": "ok", "query_extra": 1 }),
        ] {
            assert!(
                RecallRequest::parse(&bad).is_err(),
                "expected recall parse failure for {bad}"
            );
        }
    }

    #[test]
    fn forget_validates_selectors_scope_tier_and_scratchpad_clear() {
        assert!(ForgetRequest::parse(&json!({})).is_err());
        assert!(ForgetRequest::parse(&json!({ "hard": true })).is_err());
        assert!(ForgetRequest::parse(&json!({ "scope": "agent" })).is_err());
        assert!(ForgetRequest::parse(&json!({ "tier": "short_term" })).is_err());
        assert!(ForgetRequest::parse(&json!({ "scope": "user", "tier": "short_term" })).is_err());
        assert!(ForgetRequest::parse(&json!({ "fact_id": "   " })).is_err());
        assert!(ForgetRequest::parse(&json!({ "fact_id": "fact:1", "hard": "yes" })).is_err());
        assert!(
            ForgetRequest::parse(&json!({ "subject": "s".repeat(MAX_ENTITY_SLUG_BYTES + 1) }))
                .is_err()
        );
        assert!(
            ForgetRequest::parse(&json!({ "predicate": "p".repeat(MAX_PREDICATE_BYTES + 1) }))
                .is_err()
        );
        assert!(
            ForgetRequest::parse(&json!({ "object": "o".repeat(MAX_ENTITY_SLUG_BYTES + 1) }))
                .is_err()
        );
        assert!(ForgetRequest::parse(&json!({ "fact_id": "fact:1", "subject": "jack" })).is_err());
        assert!(
            ForgetRequest::parse(&json!({ "fact_id": "fact:1", "predicate": "prefers" })).is_err()
        );
        assert!(ForgetRequest::parse(&json!({ "fact_id": "fact:1", "object": "rust" })).is_err());
        assert!(ForgetRequest::parse(&json!({ "fact_id": "fact:1", "scope": "agent" })).is_err());
        assert!(
            ForgetRequest::parse(&json!({ "fact_id": "fact:1", "tier": "short_term" })).is_err()
        );

        let clear_st = ForgetRequest::parse(&json!({
            "scope": "agent",
            "tier": "short_term",
            "hard": true
        }))
        .unwrap();
        assert_eq!(clear_st.scope, Some(RecallScope::Agent));
        assert_eq!(clear_st.tier, Some(RecallTier::ShortTerm));
        assert!(clear_st.hard);

        let by_id =
            ForgetRequest::parse(&json!({ "fact_id": "fact:abc123", "hard": true })).unwrap();
        assert_eq!(by_id.fact_id.as_deref(), Some("fact:abc123"));
        assert!(by_id.hard);

        let by_selector = ForgetRequest::parse(&json!({
            "subject": "Jack",
            "predicate": "uses_db",
            "object": "SurrealDB",
            "scope": "user",
            "tier": "long_term"
        }))
        .unwrap();
        assert_eq!(by_selector.subject.as_ref().unwrap().as_str(), "jack");
        assert_eq!(by_selector.predicate.as_deref(), Some("uses-db"));
        assert_eq!(by_selector.object.as_ref().unwrap().as_str(), "surrealdb");
        assert_eq!(by_selector.scope, Some(RecallScope::User));
        assert_eq!(by_selector.tier, Some(RecallTier::LongTerm));
        assert!(!by_selector.hard);
    }

    #[test]
    fn memory_tool_schemas_emit_scope_tier_ttl_without_visibility() {
        let schemas = memory_tool_schemas();
        assert_eq!(schemas.len(), 3);
        let names: Vec<&str> = schemas
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            vec!["memory_store", "memory_recall", "memory_forget"]
        );
        for tool in &schemas {
            assert_eq!(tool["inputSchema"]["type"], "object");
            assert_eq!(tool["inputSchema"]["additionalProperties"], false);
            assert!(
                tool["inputSchema"]["properties"]
                    .get("visibility")
                    .is_none(),
                "legacy visibility field must not appear in schema"
            );
        }

        let store_props = &schemas[0]["inputSchema"]["properties"];
        assert_eq!(
            schemas[0]["inputSchema"]["required"],
            json!(["subject", "statement"])
        );
        assert_eq!(store_props["subject"]["additionalProperties"], false);
        assert_eq!(store_props["object"]["additionalProperties"], false);
        assert_eq!(store_props["scope"]["enum"], json!(["user", "agent"]));
        assert_eq!(store_props["scope"]["default"], "user");
        assert_eq!(
            store_props["tier"]["enum"],
            json!(["long_term", "short_term"])
        );
        assert_eq!(store_props["tier"]["default"], "long_term");
        assert_eq!(
            store_props["ttl_seconds"]["minimum"],
            MIN_SHORT_TERM_TTL_SECONDS
        );
        assert_eq!(
            store_props["ttl_seconds"]["maximum"],
            MAX_SHORT_TERM_TTL_SECONDS
        );
        assert!(store_props["ttl_seconds"].get("default").is_none());
        assert_eq!(store_props["supersedes_fact_ids"]["type"], "array");
        assert_eq!(
            store_props["supersedes_fact_ids"]["maxItems"],
            MAX_SUPERSEDES_FACT_IDS
        );
        assert!(
            schemas[0]["description"]
                .as_str()
                .unwrap()
                .contains(r#""name": "user""#)
        );

        let recall_props = &schemas[1]["inputSchema"]["properties"];
        assert!(
            recall_props["entity"]["description"]
                .as_str()
                .unwrap()
                .contains("'user'")
        );
        assert_eq!(recall_props["hops"]["maximum"], MAX_HOPS);
        assert_eq!(recall_props["limit"]["minimum"], MIN_LIMIT);
        assert_eq!(recall_props["limit"]["maximum"], MAX_LIMIT);
        assert_eq!(
            recall_props["scope"]["enum"],
            json!(["all", "user", "agent"])
        );
        assert_eq!(
            recall_props["tier"]["enum"],
            json!(["all", "long_term", "short_term"])
        );

        let forget_props = &schemas[2]["inputSchema"]["properties"];
        assert_eq!(
            forget_props["scope"]["enum"],
            json!(["all", "user", "agent"])
        );
        assert_eq!(
            forget_props["tier"]["enum"],
            json!(["all", "long_term", "short_term"])
        );
    }
}
