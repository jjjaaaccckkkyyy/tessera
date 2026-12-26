//! SurrealDB 4.1.5 WebSocket implementation of `MemoryBackend`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use chrono::{DateTime, Duration, Utc};
use surrealdb::Surreal;
use surrealdb::engine::remote::ws::{Client, Ws, Wss};
use surrealdb::opt::auth::Root;
use surrealdb::types::{Datetime, RecordId, RecordIdKey, SurrealValue, ToSql};
use url::Url;

use crate::InternalCaller;

use super::schema::SCHEMA_SURQL;
use super::types::{
    EntityRecord, EntitySlug, FactRecord, ForgetRequest, ForgetResult, MAX_HOPS, MAX_LIMIT,
    MIN_LIMIT, MemoryError, MemoryScope, MemoryTier, RecallRequest, RecallResult, RecallScope,
    RecallTier, StoreRequest, StoreResult,
};
use super::{BoxFuture, MemoryBackend};

#[derive(Clone)]
pub struct SurrealConfig {
    pub url: String,
    pub namespace: String,
    pub database: String,
    pub username: String,
    pub password: String,
}

impl fmt::Debug for SurrealConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SurrealConfig")
            .field("url", &self.url)
            .field("namespace", &self.namespace)
            .field("database", &self.database)
            .field("username", &self.username)
            .field("password", &"[redacted]")
            .finish()
    }
}

#[derive(Clone)]
pub struct SurrealMemoryBackend {
    db: Surreal<Client>,
}

pub(crate) enum WsScheme {
    Ws,
    Wss,
}

pub(crate) fn parse_ws_endpoint(raw_url: &str) -> Result<(WsScheme, String), MemoryError> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return Err(MemoryError::InvalidInput(
            "SURREALDB_URL must not be empty when set".to_owned(),
        ));
    }
    let url = Url::parse(trimmed)
        .map_err(|_| MemoryError::InvalidInput("SURREALDB_URL must be a valid URL".to_owned()))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(MemoryError::InvalidInput(
            "SURREALDB_URL must not contain embedded credentials".to_owned(),
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(MemoryError::InvalidInput(
            "SURREALDB_URL must not contain query parameters or fragments".to_owned(),
        ));
    }
    let scheme = match url.scheme() {
        "ws" => WsScheme::Ws,
        "wss" => WsScheme::Wss,
        _ => {
            return Err(MemoryError::InvalidInput(
                "SURREALDB_URL must use ws:// or wss:// scheme".to_owned(),
            ));
        }
    };
    let host = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| MemoryError::InvalidInput("SURREALDB_URL must include a host".to_owned()))?;
    let path = match url.path() {
        "" | "/" => "",
        other => other,
    };
    let endpoint = match url.port() {
        Some(port) => format!("{host}:{port}{path}"),
        None => format!("{host}{path}"),
    };
    Ok((scheme, endpoint))
}

fn scrub_secret(msg: &str, secret: &str) -> String {
    if secret.is_empty() {
        msg.to_owned()
    } else {
        msg.replace(secret, "[redacted]")
    }
}

fn validate_namespace_ident(ns: &str) -> Result<&str, MemoryError> {
    if ns.is_empty()
        || !ns
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(MemoryError::InvalidInput(
            "namespace must be non-empty and contain only [a-zA-Z0-9_-]".to_owned(),
        ));
    }
    Ok(ns)
}

fn user_entity_record_id(user_id: &str, slug: &str) -> RecordId {
    RecordId::new("entity", format!("{user_id}::user::{slug}"))
}

fn agent_entity_record_id(user_id: &str, agent_id: &str, slug: &str) -> RecordId {
    RecordId::new("entity", format!("{user_id}::agent::{agent_id}::{slug}"))
}

fn format_fact_id(id: &RecordId) -> String {
    match &id.key {
        RecordIdKey::String(s)
            if !s.is_empty()
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') =>
        {
            format!("{}:{s}", id.table.as_str())
        }
        _ => id.to_sql(),
    }
}

fn strip_user_prefix(id: &RecordId, user_id: &str) -> String {
    let raw_key = match &id.key {
        RecordIdKey::String(s) => s.clone(),
        other => other.to_sql(),
    };
    let user_prefix = format!("{user_id}::");
    let after_user = raw_key.strip_prefix(&user_prefix).unwrap_or(&raw_key);
    // User entities use `<user_id>::user::<slug>`; agent entities use
    // `<user_id>::agent::<agent_id>::<slug>`. Slugs never contain `:`.
    if let Some(slug) = after_user.strip_prefix("user::") {
        return slug.to_owned();
    }
    if let Some(rest) = after_user.strip_prefix("agent::")
        && let Some((_, slug)) = rest.split_once("::")
    {
        return slug.to_owned();
    }
    after_user.to_owned()
}

fn parse_scope(raw: &str) -> Result<MemoryScope, MemoryError> {
    match raw {
        "user" => Ok(MemoryScope::User),
        "agent" => Ok(MemoryScope::Agent),
        other => Err(MemoryError::Backend(format!(
            "unexpected scope value in memory store: {other}"
        ))),
    }
}

fn parse_tier(raw: &str) -> Result<MemoryTier, MemoryError> {
    match raw {
        "long_term" => Ok(MemoryTier::LongTerm),
        "short_term" => Ok(MemoryTier::ShortTerm),
        other => Err(MemoryError::Backend(format!(
            "unexpected tier value in memory store: {other}"
        ))),
    }
}

fn scope_clause(scope: RecallScope) -> &'static str {
    match scope {
        RecallScope::All => "user_id = $user_id AND (scope = 'user' OR agent_id = $agent_id)",
        RecallScope::User => "user_id = $user_id AND scope = 'user'",
        RecallScope::Agent => "user_id = $user_id AND scope = 'agent' AND agent_id = $agent_id",
    }
}

fn tier_clause(tier: RecallTier) -> &'static str {
    match tier {
        RecallTier::All => "",
        RecallTier::LongTerm => " AND tier = 'long_term'",
        RecallTier::ShortTerm => " AND tier = 'short_term'",
    }
}

fn fact_temporal_clause(has_as_of: bool) -> &'static str {
    if has_as_of {
        "valid_from <= $as_of AND (invalid_at IS NONE OR invalid_at > $as_of) AND (expires_at IS NONE OR expires_at > $as_of)"
    } else {
        "invalid_at IS NONE AND (expires_at IS NONE OR expires_at > $now)"
    }
}

fn entity_temporal_clause(has_as_of: bool) -> &'static str {
    if has_as_of {
        "(expires_at IS NONE OR expires_at > $as_of)"
    } else {
        "(expires_at IS NONE OR expires_at > $now)"
    }
}

#[derive(Clone, Debug, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct EntityRow {
    #[allow(dead_code)]
    id: RecordId,
    scope: String,
    slug: String,
    name: String,
    kind: String,
    summary: String,
    expires_at: Option<Datetime>,
}

#[derive(Clone, Debug, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct FactRow {
    id: RecordId,
    #[surreal(rename = "in")]
    from_id: RecordId,
    #[surreal(rename = "out")]
    to_id: RecordId,
    scope: String,
    tier: String,
    predicate: String,
    statement: String,
    valid_from: Datetime,
    invalid_at: Option<Datetime>,
    expires_at: Option<Datetime>,
}

#[derive(Clone, Debug, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct IdRow {
    #[allow(dead_code)]
    id: RecordId,
}

#[derive(Debug, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct StoreOutcome {
    edges: Vec<FactRow>,
    superseded: Vec<IdRow>,
}

#[derive(Clone, Debug, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct ScoredId {
    id: RecordId,
    #[surreal(rename = "in")]
    from_id: Option<RecordId>,
    #[surreal(rename = "out")]
    to_id: Option<RecordId>,
    score: Option<f64>,
}

struct RankedFact {
    record: FactRecord,
    valid_from_dt: DateTime<Utc>,
}

impl SurrealMemoryBackend {
    pub async fn connect(cfg: &SurrealConfig) -> Result<Self, MemoryError> {
        let (scheme, endpoint) = parse_ws_endpoint(&cfg.url)?;
        if cfg.namespace.trim().is_empty() {
            return Err(MemoryError::InvalidInput(
                "SurrealDB namespace must not be empty".to_owned(),
            ));
        }
        if cfg.database.trim().is_empty() {
            return Err(MemoryError::InvalidInput(
                "SurrealDB database must not be empty".to_owned(),
            ));
        }

        let db = match scheme {
            WsScheme::Ws => Surreal::new::<Ws>(&endpoint).await,
            WsScheme::Wss => Surreal::new::<Wss>(&endpoint).await,
        }
        .map_err(|e| {
            let msg = scrub_secret(&e.to_string(), &cfg.password);
            MemoryError::Backend(format!("connect SurrealDB failed: {msg}"))
        })?;

        db.signin(Root {
            username: cfg.username.clone(),
            password: cfg.password.clone(),
        })
        .await
        .map_err(|_| MemoryError::Backend("SurrealDB signin failed".to_owned()))?;

        db.use_ns(&cfg.namespace)
            .use_db(&cfg.database)
            .await
            .map_err(|e| {
                let msg = scrub_secret(&e.to_string(), &cfg.password);
                MemoryError::Backend(format!("SurrealDB select namespace/database failed: {msg}"))
            })?;

        Ok(Self { db })
    }

    pub async fn init_schema(&self) -> Result<(), MemoryError> {
        self.db
            .query(SCHEMA_SURQL)
            .await
            .map_err(|e| MemoryError::Backend(format!("memory schema query failed: {e}")))?
            .check()
            .map_err(|e| MemoryError::Backend(format!("memory schema check failed: {e}")))?;
        Ok(())
    }

    pub async fn remove_namespace(&self, ns: &str) -> Result<(), MemoryError> {
        let valid = validate_namespace_ident(ns)?;
        let stmt = format!("REMOVE NAMESPACE IF EXISTS `{valid}`;");
        self.db
            .query(stmt)
            .await
            .map_err(|e| MemoryError::Backend(format!("remove namespace query failed: {e}")))?
            .check()
            .map_err(|e| MemoryError::Backend(format!("remove namespace check failed: {e}")))?;
        Ok(())
    }

    async fn store_impl(
        &self,
        caller: &InternalCaller,
        req: StoreRequest,
    ) -> Result<StoreResult, MemoryError> {
        let subj_slug = EntitySlug::slugify(&req.subject.name)
            .map_err(|e| MemoryError::InvalidInput(format!("invalid subject name slug: {e}")))?
            .as_str()
            .to_owned();
        let predicate = EntitySlug::slugify(&req.predicate)
            .map_err(|e| MemoryError::InvalidInput(format!("invalid predicate: {e}")))?
            .as_str()
            .to_owned();

        let (has_object, obj_slug, obj_name, obj_kind, obj_summary) = match req.object {
            Some(obj) => {
                let slug = EntitySlug::slugify(&obj.name)
                    .map_err(|e| {
                        MemoryError::InvalidInput(format!("invalid object name slug: {e}"))
                    })?
                    .as_str()
                    .to_owned();
                (true, slug, obj.name, obj.kind, obj.summary)
            }
            None => (
                false,
                subj_slug.clone(),
                String::new(),
                String::new(),
                String::new(),
            ),
        };

        let from_user_id = user_entity_record_id(&caller.user_id, &subj_slug);
        let from_agent_id = agent_entity_record_id(&caller.user_id, &caller.agent_id, &subj_slug);
        let to_user_id = user_entity_record_id(&caller.user_id, &obj_slug);
        let to_agent_id = agent_entity_record_id(&caller.user_id, &caller.agent_id, &obj_slug);
        let from_ids = vec![from_user_id.clone(), from_agent_id.clone()];

        let mut supersede_ids = Vec::with_capacity(req.supersedes_fact_ids.len());
        for fid in &req.supersedes_fact_ids {
            let rid = RecordId::parse_simple(fid).map_err(|_| {
                MemoryError::InvalidInput(format!("invalid fact_id in supersedes_fact_ids: {fid}"))
            })?;
            supersede_ids.push(rid);
        }

        let scope = req.placement.scope();
        let tier = req.placement.tier();
        let is_agent_scope = scope == MemoryScope::Agent;

        let now = Utc::now();
        let valid_from = req.valid_from.unwrap_or(now);
        let expires_at_chrono = req
            .placement
            .ttl_seconds()
            .map(|s| valid_from + Duration::seconds(s as i64));
        let now_dt = Datetime::from(now);
        let valid_from_dt = Datetime::from(valid_from);
        let expires_at_dt: Option<Datetime> = expires_at_chrono.map(Datetime::from);

        // Separate user (`<user>::user::<slug>`) and agent (`<user>::agent::<agent>::<slug>`)
        // record IDs so another agent can never promote or overwrite an agent-scoped entity.
        let surql = r#"
BEGIN TRANSACTION;
LET $from_has_user = array::len(SELECT VALUE id FROM $from_user_id LIMIT 1) > 0;
LET $from_exists_agent = array::len(SELECT VALUE id FROM $from_agent_id LIMIT 1) > 0;
LET $from_id = IF $is_agent_scope AND !$from_has_user { $from_agent_id } ELSE { $from_user_id };
IF !$is_agent_scope OR !$from_has_user {
    UPSERT $from_id SET
        user_id    = $user_id,
        agent_id   = agent_id ?? $agent_id,
        scope      = $scope,
        slug       = $subj_slug,
        name       = $subj_name,
        kind       = $subj_kind,
        summary    = IF $subj_summary != '' THEN $subj_summary ELSE summary ?? '' END,
        expires_at = IF $expires_at IS NONE THEN NONE
            ELSE IF !$from_exists_agent THEN $expires_at
            ELSE IF expires_at IS NONE THEN NONE
            ELSE IF expires_at > $expires_at THEN expires_at
            ELSE $expires_at END,
        updated_at = $now;
};
LET $to_has_user = IF $has_object { array::len(SELECT VALUE id FROM $to_user_id LIMIT 1) > 0 } ELSE { false };
LET $to_exists_agent = IF $has_object { array::len(SELECT VALUE id FROM $to_agent_id LIMIT 1) > 0 } ELSE { false };
LET $to_candidate_id = IF $is_agent_scope AND !$to_has_user { $to_agent_id } ELSE { $to_user_id };
LET $to_id = IF $has_object { $to_candidate_id } ELSE { $from_id };
IF $has_object AND (!$is_agent_scope OR !$to_has_user) {
    UPSERT $to_id SET
        user_id    = $user_id,
        agent_id   = agent_id ?? $agent_id,
        scope      = $scope,
        slug       = $obj_slug,
        name       = $obj_name,
        kind       = $obj_kind,
        summary    = IF $obj_summary != '' THEN $obj_summary ELSE summary ?? '' END,
        expires_at = IF $expires_at IS NONE THEN NONE
            ELSE IF !$to_exists_agent THEN $expires_at
            ELSE IF expires_at IS NONE THEN NONE
            ELSE IF expires_at > $expires_at THEN expires_at
            ELSE $expires_at END,
        updated_at = $now;
};
LET $superseded = IF $supersedes OR array::len($supersede_ids) > 0 {
    (UPDATE fact SET invalid_at = $now
     WHERE user_id = $user_id
       AND invalid_at IS NONE
       AND (expires_at IS NONE OR expires_at > $now)
       AND (scope = 'user' OR agent_id = $agent_id)
       AND (
           ($supersedes AND `in` IN $from_ids AND predicate = $predicate AND scope = $scope AND tier = $tier)
           OR (array::len($supersede_ids) > 0 AND id IN $supersede_ids)
       )
     RETURN id)
} ELSE {
    []
};
LET $edge = (RELATE $from_id->fact->$to_id SET
    user_id    = $user_id,
    agent_id   = $agent_id,
    scope      = $scope,
    tier       = $tier,
    predicate  = $predicate,
    statement  = $statement,
    valid_from = $valid_from,
    invalid_at = NONE,
    expires_at = $expires_at,
    created_at = $now
);
COMMIT TRANSACTION;
RETURN {
    edges: $edge,
    superseded: $superseded
};
"#;

        let mut resp = self
            .db
            .query(surql)
            .bind(("from_user_id", from_user_id))
            .bind(("from_agent_id", from_agent_id))
            .bind(("to_user_id", to_user_id))
            .bind(("to_agent_id", to_agent_id))
            .bind(("from_ids", from_ids))
            .bind(("is_agent_scope", is_agent_scope))
            .bind(("has_object", has_object))
            .bind(("user_id", caller.user_id.clone()))
            .bind(("agent_id", caller.agent_id.clone()))
            .bind(("scope", scope.as_str().to_owned()))
            .bind(("tier", tier.as_str().to_owned()))
            .bind(("subj_slug", subj_slug.clone()))
            .bind(("subj_name", req.subject.name))
            .bind(("subj_kind", req.subject.kind))
            .bind(("subj_summary", req.subject.summary))
            .bind(("obj_slug", obj_slug.clone()))
            .bind(("obj_name", obj_name))
            .bind(("obj_kind", obj_kind))
            .bind(("obj_summary", obj_summary))
            .bind(("supersedes", req.supersedes_predicate))
            .bind(("supersede_ids", supersede_ids))
            .bind(("predicate", predicate.clone()))
            .bind(("statement", req.statement))
            .bind(("valid_from", valid_from_dt))
            .bind(("expires_at", expires_at_dt))
            .bind(("now", now_dt))
            .await
            .map_err(|e| MemoryError::Backend(format!("memory_store query failed: {e}")))?
            .check()
            .map_err(|e| MemoryError::Backend(format!("memory_store check failed: {e}")))?;

        let last_idx = resp.num_statements().saturating_sub(1);
        let outcome: Option<StoreOutcome> = resp.take(last_idx).map_err(|e| {
            MemoryError::Backend(format!("memory_store decode outcome failed: {e}"))
        })?;
        let outcome = outcome.ok_or_else(|| {
            MemoryError::Backend("memory_store did not return an outcome".to_owned())
        })?;
        let edge = outcome.edges.first().ok_or_else(|| {
            MemoryError::Backend("memory_store did not return a created fact".to_owned())
        })?;

        Ok(StoreResult {
            fact_id: format_fact_id(&edge.id),
            subject_slug: subj_slug,
            object_slug: obj_slug,
            predicate,
            scope,
            tier,
            expires_at: expires_at_chrono.map(|dt| dt.to_rfc3339()),
            superseded_count: outcome.superseded.len(),
        })
    }

    async fn recall_impl(
        &self,
        caller: &InternalCaller,
        req: RecallRequest,
    ) -> Result<RecallResult, MemoryError> {
        if req.hops > MAX_HOPS {
            return Err(MemoryError::InvalidInput(format!(
                "hops must be between 0 and {MAX_HOPS}"
            )));
        }
        if !(MIN_LIMIT..=MAX_LIMIT).contains(&req.limit) {
            return Err(MemoryError::InvalidInput(format!(
                "limit must be between {MIN_LIMIT} and {MAX_LIMIT}"
            )));
        }
        if req.query.is_none() && req.entity.is_none() {
            return Err(MemoryError::InvalidInput(
                "memory_recall requires at least one of 'query' or 'entity'".to_owned(),
            ));
        }
        if req.scope == RecallScope::User && req.tier == RecallTier::ShortTerm {
            return Err(MemoryError::InvalidInput(
                "short_term tier only exists in scope 'agent' or 'all'".to_owned(),
            ));
        }

        let scope_sql = scope_clause(req.scope);
        let tier_sql = tier_clause(req.tier);
        let as_of = req.as_of.map(Datetime::from);
        let now_dt = Datetime::from(Utc::now());
        let fact_temp = fact_temporal_clause(as_of.is_some());
        let ent_temp = entity_temporal_clause(as_of.is_some());

        let mut seed_entities: BTreeMap<String, RecordId> = BTreeMap::new();
        let mut collected_facts: BTreeMap<String, RankedFact> = BTreeMap::new();
        let mut fact_scores: BTreeMap<String, f64> = BTreeMap::new();

        if let Some(ref ent) = req.entity {
            let q = format!(
                "SELECT id, NONE AS `in`, NONE AS `out`, 1.0 AS score FROM entity \
                 WHERE {scope_sql} AND {ent_temp} AND slug = $slug ORDER BY id ASC LIMIT $limit;"
            );
            let mut query = self
                .db
                .query(q)
                .bind(("user_id", caller.user_id.clone()))
                .bind(("agent_id", caller.agent_id.clone()))
                .bind(("slug", ent.as_str().to_owned()))
                .bind(("limit", req.limit));
            if let Some(ref dt) = as_of {
                query = query.bind(("as_of", *dt));
            } else {
                query = query.bind(("now", now_dt));
            }
            let mut resp = query
                .await
                .map_err(|e| MemoryError::Backend(format!("recall entity lookup failed: {e}")))?
                .check()
                .map_err(|e| {
                    MemoryError::Backend(format!("recall entity lookup check failed: {e}"))
                })?;
            let rows: Vec<ScoredId> = resp
                .take(0)
                .map_err(|e| MemoryError::Backend(format!("recall entity decode failed: {e}")))?;
            for r in rows {
                seed_entities.insert(r.id.to_sql(), r.id);
            }
        }

        if let Some(ref query_text) = req.query {
            let eq = format!(
                "SELECT id, NONE AS `in`, NONE AS `out`, \
                 (search::score(0) + search::score(1)) AS score \
                 FROM entity \
                 WHERE {scope_sql} AND {ent_temp} AND (name @0@ $q OR summary @1@ $q) \
                 ORDER BY score DESC, id ASC LIMIT $limit;"
            );
            let mut equery = self
                .db
                .query(eq)
                .bind(("user_id", caller.user_id.clone()))
                .bind(("agent_id", caller.agent_id.clone()))
                .bind(("q", query_text.clone()))
                .bind(("limit", req.limit));
            if let Some(ref dt) = as_of {
                equery = equery.bind(("as_of", *dt));
            } else {
                equery = equery.bind(("now", now_dt));
            }
            let mut eresp = equery
                .await
                .map_err(|e| MemoryError::Backend(format!("recall entity BM25 failed: {e}")))?
                .check()
                .map_err(|e| {
                    MemoryError::Backend(format!("recall entity BM25 check failed: {e}"))
                })?;
            let erows: Vec<ScoredId> = eresp.take(0).map_err(|e| {
                MemoryError::Backend(format!("recall entity BM25 decode failed: {e}"))
            })?;
            for r in erows {
                seed_entities.insert(r.id.to_sql(), r.id);
            }

            let fq = format!(
                "SELECT id, `in`, `out`, \
                 (search::score(0) + search::score(1)) AS score \
                 FROM fact \
                 WHERE {scope_sql}{tier_sql} AND {fact_temp} AND (statement @0@ $q OR predicate @1@ $q) \
                 ORDER BY score DESC, id ASC LIMIT $limit;"
            );
            let mut fquery = self
                .db
                .query(fq)
                .bind(("user_id", caller.user_id.clone()))
                .bind(("agent_id", caller.agent_id.clone()))
                .bind(("q", query_text.clone()))
                .bind(("limit", req.limit));
            if let Some(ref dt) = as_of {
                fquery = fquery.bind(("as_of", *dt));
            } else {
                fquery = fquery.bind(("now", now_dt));
            }
            let mut fresp = fquery
                .await
                .map_err(|e| MemoryError::Backend(format!("recall fact BM25 failed: {e}")))?
                .check()
                .map_err(|e| MemoryError::Backend(format!("recall fact BM25 check failed: {e}")))?;
            let frows: Vec<ScoredId> = fresp.take(0).map_err(|e| {
                MemoryError::Backend(format!("recall fact BM25 decode failed: {e}"))
            })?;

            let mut matched_fact_ids = Vec::new();
            for r in frows {
                let fid = format_fact_id(&r.id);
                fact_scores.insert(fid, r.score.unwrap_or(0.0));
                matched_fact_ids.push(r.id);
                if let Some(from_id) = r.from_id {
                    seed_entities.insert(from_id.to_sql(), from_id);
                }
                if let Some(to_id) = r.to_id {
                    seed_entities.insert(to_id.to_sql(), to_id);
                }
            }

            if !matched_fact_ids.is_empty() {
                let fetch_q = format!(
                    "SELECT id, `in`, `out`, scope, tier, predicate, statement, valid_from, invalid_at, expires_at \
                     FROM $ids WHERE {scope_sql}{tier_sql} AND {fact_temp} ORDER BY valid_from DESC, id ASC;"
                );
                let mut fq2 = self
                    .db
                    .query(fetch_q)
                    .bind(("ids", matched_fact_ids))
                    .bind(("user_id", caller.user_id.clone()))
                    .bind(("agent_id", caller.agent_id.clone()));
                if let Some(ref dt) = as_of {
                    fq2 = fq2.bind(("as_of", *dt));
                } else {
                    fq2 = fq2.bind(("now", now_dt));
                }
                let mut resp2 = fq2
                    .await
                    .map_err(|e| MemoryError::Backend(format!("recall fact hydrate failed: {e}")))?
                    .check()
                    .map_err(|e| {
                        MemoryError::Backend(format!("recall fact hydrate check failed: {e}"))
                    })?;
                let rows: Vec<FactRow> = resp2.take(0).map_err(|e| {
                    MemoryError::Backend(format!("recall fact hydrate decode failed: {e}"))
                })?;
                for row in rows {
                    insert_fact_row(&mut collected_facts, row, &caller.user_id)?;
                }
            }
        }

        // Apply identical scope, tier, and temporal filters at every hop.
        let mut frontier: Vec<RecordId> = seed_entities.values().cloned().collect();
        let mut visited_entities: BTreeSet<String> = seed_entities.keys().cloned().collect();
        let hop_limit = req.limit.saturating_mul(4);

        for _ in 0..req.hops {
            if frontier.is_empty() {
                break;
            }
            let hq = format!(
                "SELECT id, `in`, `out`, scope, tier, predicate, statement, valid_from, invalid_at, expires_at \
                 FROM fact \
                 WHERE {scope_sql}{tier_sql} AND {fact_temp} AND (`in` IN $frontier OR `out` IN $frontier) \
                 ORDER BY valid_from DESC, id ASC LIMIT $limit;"
            );
            let mut q = self
                .db
                .query(hq)
                .bind(("user_id", caller.user_id.clone()))
                .bind(("agent_id", caller.agent_id.clone()))
                .bind(("frontier", frontier.clone()))
                .bind(("limit", hop_limit));
            if let Some(ref dt) = as_of {
                q = q.bind(("as_of", *dt));
            } else {
                q = q.bind(("now", now_dt));
            }
            let mut resp = q
                .await
                .map_err(|e| MemoryError::Backend(format!("recall hop expansion failed: {e}")))?
                .check()
                .map_err(|e| {
                    MemoryError::Backend(format!("recall hop expansion check failed: {e}"))
                })?;
            let rows: Vec<FactRow> = resp.take(0).map_err(|e| {
                MemoryError::Backend(format!("recall hop expansion decode failed: {e}"))
            })?;
            let mut next_frontier = Vec::new();
            for row in rows {
                let in_key = row.from_id.to_sql();
                let out_key = row.to_id.to_sql();
                if visited_entities.insert(in_key.clone()) {
                    next_frontier.push(row.from_id.clone());
                    seed_entities.insert(in_key, row.from_id.clone());
                }
                if visited_entities.insert(out_key.clone()) {
                    next_frontier.push(row.to_id.clone());
                    seed_entities.insert(out_key, row.to_id.clone());
                }
                insert_fact_row(&mut collected_facts, row, &caller.user_id)?;
            }
            frontier = next_frontier;
        }

        // Hydrate visible, unexpired entities only so a user edge cannot expose an agent endpoint.
        let mut entities = Vec::new();
        if !seed_entities.is_empty() {
            let ids: Vec<RecordId> = seed_entities.values().cloned().collect();
            let eq = format!(
                "SELECT id, scope, slug, name, kind, summary, expires_at \
                 FROM $ids WHERE {scope_sql} AND {ent_temp} ORDER BY slug ASC, id ASC;"
            );
            let mut equery = self
                .db
                .query(eq)
                .bind(("ids", ids))
                .bind(("user_id", caller.user_id.clone()))
                .bind(("agent_id", caller.agent_id.clone()));
            if let Some(ref dt) = as_of {
                equery = equery.bind(("as_of", *dt));
            } else {
                equery = equery.bind(("now", now_dt));
            }
            let mut resp = equery
                .await
                .map_err(|e| MemoryError::Backend(format!("recall entity hydrate failed: {e}")))?
                .check()
                .map_err(|e| {
                    MemoryError::Backend(format!("recall entity hydrate check failed: {e}"))
                })?;
            let rows: Vec<EntityRow> = resp.take(0).map_err(|e| {
                MemoryError::Backend(format!("recall entity hydrate decode failed: {e}"))
            })?;
            for row in rows {
                entities.push(EntityRecord {
                    slug: row.slug,
                    name: row.name,
                    kind: row.kind,
                    summary: row.summary,
                    scope: parse_scope(&row.scope)?,
                    expires_at: row
                        .expires_at
                        .map(|dt| DateTime::<Utc>::from(dt).to_rfc3339()),
                });
            }
        }

        let mut ranked: Vec<RankedFact> = collected_facts.into_values().collect();
        ranked.sort_by(|a, b| {
            let sa = fact_scores.get(&a.record.fact_id).copied().unwrap_or(0.0);
            let sb = fact_scores.get(&b.record.fact_id).copied().unwrap_or(0.0);
            sb.total_cmp(&sa)
                .then_with(|| b.valid_from_dt.cmp(&a.valid_from_dt))
                .then_with(|| a.record.fact_id.cmp(&b.record.fact_id))
        });
        let facts = ranked.into_iter().map(|r| r.record).collect();

        Ok(RecallResult { entities, facts })
    }

    async fn forget_impl(
        &self,
        caller: &InternalCaller,
        req: ForgetRequest,
    ) -> Result<ForgetResult, MemoryError> {
        if req.scope == Some(RecallScope::User) && req.tier == Some(RecallTier::ShortTerm) {
            return Err(MemoryError::InvalidInput(
                "short_term tier only exists in scope 'agent' or 'all'".to_owned(),
            ));
        }

        if req.fact_id.is_some()
            && (req.subject.is_some()
                || req.predicate.is_some()
                || req.object.is_some()
                || req.scope.is_some()
                || req.tier.is_some())
        {
            return Err(MemoryError::InvalidInput(
                "memory_forget does not accept fact_id together with subject, predicate, object, scope, or tier"
                    .to_owned(),
            ));
        }

        let clears_agent_short_term =
            req.scope == Some(RecallScope::Agent) && req.tier == Some(RecallTier::ShortTerm);

        if req.fact_id.is_none()
            && req.subject.is_none()
            && req.predicate.is_none()
            && req.object.is_none()
            && !clears_agent_short_term
        {
            return Err(MemoryError::InvalidInput(
                "memory_forget requires fact_id, at least one of subject/predicate/object, or scope 'agent' with tier 'short_term'"
                    .to_owned(),
            ));
        }

        let base_scope = "user_id = $user_id AND (scope = 'user' OR agent_id = $agent_id)";
        let scope_filter = match req.scope {
            Some(RecallScope::User) => " AND scope = 'user'",
            Some(RecallScope::Agent) => " AND scope = 'agent' AND agent_id = $agent_id",
            None | Some(RecallScope::All) => "",
        };
        let tier_filter = tier_clause(req.tier.unwrap_or(RecallTier::All));

        let has_entity_or_pred =
            req.subject.is_some() || req.predicate.is_some() || req.object.is_some();

        let where_clause = if req.fact_id.is_some() {
            format!("{base_scope} AND id = $fid")
        } else if has_entity_or_pred {
            format!(
                "{base_scope}{scope_filter}{tier_filter} AND (`in` IN $from_ids OR $from_ids IS NONE) AND (predicate = $pred OR $pred IS NONE) AND (`out` IN $to_ids OR $to_ids IS NONE)"
            )
        } else {
            format!("{base_scope}{scope_filter}{tier_filter}")
        };

        let surql = if req.hard {
            format!("DELETE fact WHERE {where_clause} RETURN BEFORE;")
        } else {
            format!(
                "UPDATE fact SET invalid_at = $now WHERE {where_clause} AND invalid_at IS NONE RETURN AFTER;"
            )
        };

        let mut q = self
            .db
            .query(surql)
            .bind(("user_id", caller.user_id.clone()))
            .bind(("agent_id", caller.agent_id.clone()));
        if !req.hard {
            q = q.bind(("now", Datetime::from(Utc::now())));
        }

        if let Some(ref fid) = req.fact_id {
            let rid = RecordId::parse_simple(fid)
                .map_err(|_| MemoryError::InvalidInput(format!("invalid fact_id: {fid}")))?;
            q = q.bind(("fid", rid));
        } else if has_entity_or_pred {
            let from_ids = req.subject.as_ref().map(|s| {
                vec![
                    user_entity_record_id(&caller.user_id, s.as_str()),
                    agent_entity_record_id(&caller.user_id, &caller.agent_id, s.as_str()),
                ]
            });
            let to_ids = req.object.as_ref().map(|s| {
                vec![
                    user_entity_record_id(&caller.user_id, s.as_str()),
                    agent_entity_record_id(&caller.user_id, &caller.agent_id, s.as_str()),
                ]
            });
            let pred = match req.predicate.as_deref() {
                Some(p) => Some(
                    EntitySlug::slugify(p)
                        .map_err(|e| MemoryError::InvalidInput(format!("invalid predicate: {e}")))?
                        .as_str()
                        .to_owned(),
                ),
                None => None,
            };
            q = q
                .bind(("from_ids", from_ids))
                .bind(("pred", pred))
                .bind(("to_ids", to_ids));
        }

        let mut resp = q
            .await
            .map_err(|e| MemoryError::Backend(format!("memory_forget query failed: {e}")))?
            .check()
            .map_err(|e| MemoryError::Backend(format!("memory_forget check failed: {e}")))?;
        let affected: Vec<FactRow> = resp
            .take(0)
            .map_err(|e| MemoryError::Backend(format!("memory_forget decode failed: {e}")))?;

        Ok(ForgetResult {
            affected: affected.len(),
            hard: req.hard,
        })
    }
}

fn insert_fact_row(
    out: &mut BTreeMap<String, RankedFact>,
    row: FactRow,
    user_id: &str,
) -> Result<(), MemoryError> {
    let fact_id = format_fact_id(&row.id);
    let valid_from_dt: DateTime<Utc> = row.valid_from.into();
    let invalid_at = row
        .invalid_at
        .map(|dt| DateTime::<Utc>::from(dt).to_rfc3339());
    let expires_at = row
        .expires_at
        .map(|dt| DateTime::<Utc>::from(dt).to_rfc3339());
    let record = FactRecord {
        fact_id: fact_id.clone(),
        subject_slug: strip_user_prefix(&row.from_id, user_id),
        predicate: row.predicate,
        object_slug: strip_user_prefix(&row.to_id, user_id),
        statement: row.statement,
        scope: parse_scope(&row.scope)?,
        tier: parse_tier(&row.tier)?,
        valid_from: valid_from_dt.to_rfc3339(),
        invalid_at,
        expires_at,
    };
    out.insert(
        fact_id,
        RankedFact {
            record,
            valid_from_dt,
        },
    );
    Ok(())
}

impl MemoryBackend for SurrealMemoryBackend {
    fn store<'a>(
        &'a self,
        caller: &'a InternalCaller,
        req: StoreRequest,
    ) -> BoxFuture<'a, Result<StoreResult, MemoryError>> {
        Box::pin(self.store_impl(caller, req))
    }

    fn recall<'a>(
        &'a self,
        caller: &'a InternalCaller,
        req: RecallRequest,
    ) -> BoxFuture<'a, Result<RecallResult, MemoryError>> {
        Box::pin(self.recall_impl(caller, req))
    }

    fn forget<'a>(
        &'a self,
        caller: &'a InternalCaller,
        req: ForgetRequest,
    ) -> BoxFuture<'a, Result<ForgetResult, MemoryError>> {
        Box::pin(self.forget_impl(caller, req))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn surreal_config_debug_redacts_password() {
        let cfg = SurrealConfig {
            url: "wss://db.example.com:8443".to_owned(),
            namespace: "tessera".to_owned(),
            database: "memory".to_owned(),
            username: "root".to_owned(),
            password: "super-secret-password".to_owned(),
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("super-secret-password"));
        assert!(rendered.contains("[redacted]"));
        assert!(rendered.contains("wss://db.example.com:8443"));
    }

    #[test]
    fn parse_ws_endpoint_accepts_ws_wss_and_fails_closed() {
        let (s1, e1) = parse_ws_endpoint("ws://127.0.0.1:8000").unwrap();
        assert!(matches!(s1, WsScheme::Ws));
        assert_eq!(e1, "127.0.0.1:8000");

        let (s2, e2) = parse_ws_endpoint("wss://surreal.internal/rpc").unwrap();
        assert!(matches!(s2, WsScheme::Wss));
        assert_eq!(e2, "surreal.internal/rpc");

        for bad in [
            "http://127.0.0.1:8000",
            "https://127.0.0.1:8000",
            "not a url",
            "ws://",
            "ws://user:secret@127.0.0.1:8000",
            "ws://127.0.0.1:8000?token=secret",
            "ws://127.0.0.1:8000#frag",
        ] {
            let err = parse_ws_endpoint(bad).err().expect("must reject");
            let msg = err.to_string();
            assert!(!msg.contains("secret"));
        }
    }

    #[test]
    fn validate_namespace_ident_enforces_safe_chars() {
        assert_eq!(
            validate_namespace_ident("tessera_test_1").unwrap(),
            "tessera_test_1"
        );
        assert_eq!(validate_namespace_ident("my-ns-01").unwrap(), "my-ns-01");
        for bad in ["", "ns; DROP TABLE fact", "a b", "a`b", "a/b", "a.b"] {
            assert!(
                validate_namespace_ident(bad).is_err(),
                "expected reject for {bad:?}"
            );
        }
    }

    #[test]
    fn record_id_formatting_round_trips_and_strips_user_prefix() {
        let simple = RecordId::new("fact", "abc123def456");
        let formatted = format_fact_id(&simple);
        assert_eq!(formatted, "fact:abc123def456");
        assert_eq!(RecordId::parse_simple(&formatted).unwrap(), simple);

        let spaced = RecordId::new("fact", "has space");
        let formatted_spaced = format_fact_id(&spaced);
        assert_eq!(RecordId::parse_simple(&formatted_spaced).unwrap(), spaced);

        let user_ent = user_entity_record_id("user-alice", "surrealdb");
        assert_eq!(strip_user_prefix(&user_ent, "user-alice"), "surrealdb");
        assert_eq!(
            strip_user_prefix(&user_ent, "user-bob"),
            "user-alice::user::surrealdb"
        );
        let agent_ent = agent_entity_record_id("user-alice", "agent-1", "personal-diary");
        assert_eq!(
            strip_user_prefix(&agent_ent, "user-alice"),
            "personal-diary"
        );
        assert_eq!(
            strip_user_prefix(&agent_ent, "user-bob"),
            "user-alice::agent::agent-1::personal-diary"
        );
    }

    #[test]
    fn scrub_secret_replaces_all_occurrences() {
        assert_eq!(
            scrub_secret("auth failed for s3cr3t (s3cr3t)", "s3cr3t"),
            "auth failed for [redacted] ([redacted])"
        );
        assert_eq!(scrub_secret("unchanged", ""), "unchanged");
    }
}
