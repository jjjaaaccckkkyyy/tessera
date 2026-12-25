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
pub enum Visibility {
    #[default]
    Shared,
    Private,
}

impl Visibility {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Private => "private",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RecallScope {
    #[default]
    All,
    Shared,
    Private,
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
    pub object: EntityInput,
    pub statement: String,
    pub visibility: Visibility,
    pub supersedes_predicate: bool,
    pub valid_from: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecallRequest {
    pub query: Option<String>,
    pub entity: Option<EntitySlug>,
    pub hops: u8,
    pub as_of: Option<DateTime<Utc>>,
    pub scope: RecallScope,
    pub limit: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForgetRequest {
    pub fact_id: Option<String>,
    pub subject: Option<EntitySlug>,
    pub predicate: Option<String>,
    pub object: Option<EntitySlug>,
    pub hard: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StoreResult {
    pub fact_id: String,
    pub subject_slug: String,
    pub object_slug: String,
    pub predicate: String,
    pub visibility: Visibility,
    pub superseded_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct EntityRecord {
    pub slug: String,
    pub name: String,
    pub kind: String,
    pub summary: String,
    pub visibility: Visibility,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FactRecord {
    pub fact_id: String,
    pub subject_slug: String,
    pub predicate: String,
    pub object_slug: String,
    pub statement: String,
    pub visibility: Visibility,
    pub valid_from: String,
    pub invalid_at: Option<String>,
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
                "visibility",
                "supersedes_predicate",
                "valid_from",
            ],
            true,
        )?;

        let subject_val = obj.get("subject").ok_or_else(|| {
            MemoryError::InvalidInput("missing required field: subject".to_owned())
        })?;
        let subject = parse_entity_input(subject_val, "subject")?;

        let raw_predicate = parse_required_string(obj, "predicate", MAX_PREDICATE_BYTES)?;
        let predicate = EntitySlug::slugify(&raw_predicate)
            .map_err(|e| MemoryError::InvalidInput(format!("invalid predicate: {e}")))?
            .as_str()
            .to_owned();
        if predicate.len() > MAX_PREDICATE_BYTES {
            return Err(MemoryError::InvalidInput(format!(
                "predicate exceeds maximum length of {MAX_PREDICATE_BYTES} bytes"
            )));
        }

        let object_val = obj.get("object").ok_or_else(|| {
            MemoryError::InvalidInput("missing required field: object".to_owned())
        })?;
        let object = parse_entity_input(object_val, "object")?;

        let statement = parse_required_string(obj, "statement", MAX_STATEMENT_BYTES)?;

        let visibility = match obj.get("visibility") {
            None => Visibility::Shared,
            Some(v) => match v.as_str() {
                Some("shared") => Visibility::Shared,
                Some("private") => Visibility::Private,
                _ => {
                    return Err(MemoryError::InvalidInput(
                        "visibility must be 'shared' or 'private'".to_owned(),
                    ));
                }
            },
        };

        let supersedes_predicate = match obj.get("supersedes_predicate") {
            None => false,
            Some(v) => v.as_bool().ok_or_else(|| {
                MemoryError::InvalidInput("supersedes_predicate must be a boolean".to_owned())
            })?,
        };

        let valid_from = parse_optional_rfc3339(obj, "valid_from")?;

        Ok(Self {
            subject,
            predicate,
            object,
            statement,
            visibility,
            supersedes_predicate,
            valid_from,
        })
    }
}

impl RecallRequest {
    pub fn parse(raw: &Value) -> Result<Self, MemoryError> {
        let obj = expect_object(raw, "arguments")?;
        reject_unknown_keys(
            obj,
            &["query", "entity", "hops", "as_of", "scope", "limit"],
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

        let scope = match obj.get("scope") {
            None => RecallScope::All,
            Some(v) => match v.as_str() {
                Some("all") => RecallScope::All,
                Some("shared") => RecallScope::Shared,
                Some("private") => RecallScope::Private,
                _ => {
                    return Err(MemoryError::InvalidInput(
                        "scope must be 'all', 'shared', or 'private'".to_owned(),
                    ));
                }
            },
        };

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
            limit,
        })
    }
}

impl ForgetRequest {
    pub fn parse(raw: &Value) -> Result<Self, MemoryError> {
        let obj = expect_object(raw, "arguments")?;
        reject_unknown_keys(
            obj,
            &["fact_id", "subject", "predicate", "object", "hard"],
            true,
        )?;

        let fact_id = parse_optional_nonempty_string(obj, "fact_id", MAX_STATEMENT_BYTES)?;
        let subject = parse_optional_slug(obj, "subject", MAX_ENTITY_SLUG_BYTES)?;
        let predicate = parse_optional_slug(obj, "predicate", MAX_PREDICATE_BYTES)?
            .map(|s| s.as_str().to_owned());
        let object = parse_optional_slug(obj, "object", MAX_ENTITY_SLUG_BYTES)?;

        if fact_id.is_some() && (subject.is_some() || predicate.is_some() || object.is_some()) {
            return Err(MemoryError::InvalidInput(
                "memory_forget does not accept fact_id together with subject, predicate, or object"
                    .to_owned(),
            ));
        }

        if fact_id.is_none() && subject.is_none() && predicate.is_none() && object.is_none() {
            return Err(MemoryError::InvalidInput(
                "memory_forget requires fact_id or at least one of subject, predicate, object"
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
            "description": "Atomically upsert subject and object entities and record a bi-temporal fact edge scoped to the verified caller.",
            "inputSchema": {
                "type": "object",
                "required": ["subject", "predicate", "object", "statement"],
                "properties": {
                    "subject": entity_schema,
                    "predicate": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_PREDICATE_BYTES,
                        "description": "Relationship label normalized to a lowercase hyphenated slug."
                    },
                    "object": entity_schema,
                    "statement": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_STATEMENT_BYTES,
                        "description": "Human-readable sentence describing the fact."
                    },
                    "visibility": {
                        "type": "string",
                        "enum": ["shared", "private"],
                        "default": "shared",
                        "description": "Shared across the user's agents or private to the calling agent."
                    },
                    "supersedes_predicate": {
                        "type": "boolean",
                        "default": false,
                        "description": "When true, soft-invalidates existing active facts with the same subject and predicate."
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
            "description": "Search graph memory by BM25 text or entity slug with optional 0-2 hop expansion and point-in-time as_of.",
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
                        "description": "Entity name or slug to seed graph traversal."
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
                        "enum": ["all", "shared", "private"],
                        "default": "all",
                        "description": "Visibility filter scoped to the verified caller."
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
            "description": "Soft-invalidate (default) or hard-delete fact edges matching fact_id or any provided subject, predicate, and object selector.",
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
    fn store_enforces_exact_bounds_and_normalizes_predicate() {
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
        at_max["visibility"] = json!("private");

        let parsed = StoreRequest::parse(&at_max).expect("exact bounds must pass");
        assert_eq!(parsed.subject.name.len(), MAX_ENTITY_NAME_BYTES);
        assert_eq!(parsed.subject.kind.len(), MAX_ENTITY_KIND_BYTES);
        assert_eq!(parsed.subject.summary.len(), MAX_ENTITY_SUMMARY_BYTES);
        assert_eq!(parsed.predicate.len(), MAX_PREDICATE_BYTES);
        assert_eq!(parsed.statement.len(), MAX_STATEMENT_BYTES);
        assert_eq!(parsed.visibility, Visibility::Private);
        assert!(parsed.supersedes_predicate);
        assert!(parsed.valid_from.is_some());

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
            ("invalid visibility", {
                let mut v = valid_store_json();
                v["visibility"] = json!("internal");
                v
            }),
            ("wrong supersedes_predicate type", {
                let mut v = valid_store_json();
                v["supersedes_predicate"] = json!("yes");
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
        assert_eq!(norm.object.summary, "");
        assert_eq!(norm.visibility, Visibility::Shared);
        assert!(!norm.supersedes_predicate);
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
    fn recall_validates_selector_bounds_and_enums() {
        assert!(RecallRequest::parse(&json!({})).is_err());
        assert!(RecallRequest::parse(&json!({ "query": "   " })).is_err());
        assert!(RecallRequest::parse(&json!({ "entity": "!!!" })).is_err());

        let at_max = RecallRequest::parse(&json!({
            "query": "q".repeat(MAX_QUERY_BYTES),
            "entity": "e".repeat(MAX_ENTITY_SLUG_BYTES),
            "hops": MAX_HOPS,
            "limit": MAX_LIMIT,
            "scope": "private",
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
        assert_eq!(at_max.scope, RecallScope::Private);

        let at_min = RecallRequest::parse(&json!({
            "entity": "Jack",
            "hops": 0,
            "limit": MIN_LIMIT,
            "scope": "shared"
        }))
        .unwrap();
        assert_eq!(at_min.hops, 0);
        assert_eq!(at_min.limit, MIN_LIMIT);
        assert_eq!(at_min.scope, RecallScope::Shared);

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
            json!({ "query": "ok", "scope": "global" }),
            json!({ "query": "ok", "query_extra": 1 }),
        ] {
            assert!(
                RecallRequest::parse(&bad).is_err(),
                "expected recall parse failure for {bad}"
            );
        }
    }

    #[test]
    fn forget_rejects_empty_and_invalid_types() {
        assert!(ForgetRequest::parse(&json!({})).is_err());
        assert!(ForgetRequest::parse(&json!({ "hard": true })).is_err());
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

        let by_id =
            ForgetRequest::parse(&json!({ "fact_id": "fact:abc123", "hard": true })).unwrap();
        assert_eq!(by_id.fact_id.as_deref(), Some("fact:abc123"));
        assert!(by_id.hard);

        let by_selector = ForgetRequest::parse(&json!({
            "subject": "Jack",
            "predicate": "uses_db",
            "object": "SurrealDB"
        }))
        .unwrap();
        assert_eq!(by_selector.subject.as_ref().unwrap().as_str(), "jack");
        assert_eq!(by_selector.predicate.as_deref(), Some("uses-db"));
        assert_eq!(by_selector.object.as_ref().unwrap().as_str(), "surrealdb");
        assert!(!by_selector.hard);
    }

    #[test]
    fn memory_tool_schemas_emit_three_strict_tools() {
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
        }
        assert_eq!(
            schemas[0]["inputSchema"]["properties"]["subject"]["additionalProperties"],
            false
        );
        assert_eq!(
            schemas[0]["inputSchema"]["properties"]["object"]["additionalProperties"],
            false
        );
        assert_eq!(
            schemas[1]["inputSchema"]["properties"]["hops"]["maximum"],
            MAX_HOPS
        );
        assert_eq!(
            schemas[1]["inputSchema"]["properties"]["limit"]["minimum"],
            MIN_LIMIT
        );
        assert_eq!(
            schemas[1]["inputSchema"]["properties"]["limit"]["maximum"],
            MAX_LIMIT
        );
    }
}
