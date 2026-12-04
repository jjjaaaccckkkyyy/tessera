//! The per-agent task registry: live generations whose model-supplied work
//! estimate exceeds the operator's admission threshold, plus the intake
//! task-list route's read seam.
//!
//! Storage mirrors the source daemon with Tessera's renames: the index is a
//! set of message ids per agent, each entry a hash. `mindName` becomes the
//! optional `agentName`; the push-scoping `conversationId` (gone with
//! ADR-0007) becomes `interfaceId`. The settling and settled record statuses
//! keep the source semantics: a register loses to either, the lister skips
//! either, and the settle marks retire the entry.

use std::collections::HashMap;
use std::pin::Pin;

use chrono::{SecondsFormat, Utc};
use redis::aio::ConnectionManager;
use serde::Serialize;

use crate::config::RunConfig;
use crate::envelope::Envelope;
use crate::keys::Keys;

/// Estimates at or under this never register; only above-threshold pushes
/// become tasks.
pub const TASK_REGISTER_MIN_TURNS_DEFAULT: u64 = 3;
/// Operator ceiling for model-authored descriptions, in UTF-8 bytes.
pub const TASK_DESCRIPTION_MAX_BYTES_DEFAULT: usize = 512;
/// Static entry TTL backstop: written at registration, never refreshed.
pub const TASK_ENTRY_TTL_SECONDS_DEFAULT: u64 = 160;
/// The lister returns at most this many entries, newest first.
pub const TASK_LIST_MAX_DEFAULT: usize = 10;
/// The generation ceiling in seconds plus the settle margin, so a push never
/// outlives its entry. Explicit `TASK_ENTRY_TTL_SECONDS` values below this
/// floor clamp up at boot.
pub const TASK_SETTLE_MARGIN_SECONDS: u64 = 45;

/// The membership window for the per-agent task index: refreshed only by a
/// fresh registration, never by a revision. It rides its own 600 s rolling
/// window rather than the entry TTL, so the index survives entry expiry
/// and short entries never stretch it.
pub const TASK_INDEX_TTL_SECONDS: u64 = 600;

pub fn task_entry_ttl_floor(generation_total_ceiling_ms: u64) -> u64 {
    generation_total_ceiling_ms.div_ceil(1000) + TASK_SETTLE_MARGIN_SECONDS
}

/// Who supplied the turns estimate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EstimateSource {
    Model,
    System,
}

impl EstimateSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::System => "system",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "model" => Some(Self::Model),
            "system" => Some(Self::System),
            _ => None,
        }
    }
}

/// One registration ask from generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRegistration {
    pub description: String,
    pub estimated_turns: u64,
    pub estimate_source: EstimateSource,
}

/// What a register attempt ran into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegisterOutcome {
    Fresh,
    AlreadySettling,
    AlreadyDone,
}

/// One live task, parsed from its storage hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskEntry {
    pub message_id: String,
    pub interface_id: String,
    pub agent_name: Option<String>,
    pub description: String,
    pub estimated_turns: u64,
    pub estimate_source: EstimateSource,
    pub registered_at: String,
    pub latest_steer: Option<String>,
    pub steers: u64,
}

/// The public `GET /v1/tasks/:agentId` row: the entry projected
/// field-for-field so the storage shape can never leak a future internal
/// field.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskListItem {
    pub message_id: String,
    pub interface_id: String,
    pub agent_name: Option<String>,
    pub description: String,
    pub estimated_turns: u64,
    pub estimate_source: EstimateSource,
    pub registered_at: String,
    pub latest_steer: Option<String>,
    pub steers: u64,
}

impl From<TaskEntry> for TaskListItem {
    fn from(entry: TaskEntry) -> Self {
        Self {
            message_id: entry.message_id,
            interface_id: entry.interface_id,
            agent_name: entry.agent_name,
            description: entry.description,
            estimated_turns: entry.estimated_turns,
            estimate_source: entry.estimate_source,
            registered_at: entry.registered_at,
            latest_steer: entry.latest_steer,
            steers: entry.steers,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TaskError {
    /// Redis failed; the door answers 503 and the drain leaves the message
    /// for redelivery.
    #[error("task registry unavailable: {0}")]
    Unavailable(String),
}

impl From<redis::RedisError> for TaskError {
    fn from(error: redis::RedisError) -> Self {
        Self::Unavailable(error.to_string())
    }
}

/// Bounds a model-authored description to `max_bytes` UTF-8 bytes,
/// codepoint-safe: the cut never splits a character, and overlong text keeps
/// the ` (descriptionTruncated)` marker.
pub fn bounded_description(text: &str, max_bytes: usize) -> String {
    const MARKER: &str = " (descriptionTruncated)";
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut cut = max_bytes
        .saturating_sub(MARKER.len())
        .max(1)
        .min(text.len());
    while !text.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut out = String::with_capacity(cut + MARKER.len());
    out.push_str(&text[..cut]);
    out.push_str(MARKER);
    out
}

fn nonempty(fields: &HashMap<String, String>, key: &str) -> Option<String> {
    fields.get(key).filter(|v| !v.is_empty()).cloned()
}

fn parse_turns(value: Option<&String>) -> Option<u64> {
    value?.parse::<u64>().ok().filter(|turns| *turns > 0)
}

fn parse_steers(value: Option<&String>) -> Option<u64> {
    match value {
        None => Some(0),
        Some(raw) => raw.parse::<u64>().ok(),
    }
}

/// Validates one storage hash. Malformed rows read as absent so one bad hash
/// never fails the list.
pub fn parse_task_entry(fields: &HashMap<String, String>) -> Option<TaskEntry> {
    let registered_at = nonempty(fields, "registeredAt")?;
    if chrono::DateTime::parse_from_rfc3339(&registered_at).is_err() {
        return None;
    }
    let agent_name = match fields.get("agentName") {
        None => None,
        Some(name) if name.is_empty() => return None,
        Some(name) => Some(name.clone()),
    };
    let latest_steer = match fields.get("latestSteer") {
        None => None,
        Some(steer) if steer == "null" => None,
        Some(steer) => Some(steer.clone()),
    };
    Some(TaskEntry {
        message_id: nonempty(fields, "messageId")?,
        interface_id: nonempty(fields, "interfaceId")?,
        agent_name,
        description: fields.get("description")?.clone(),
        estimated_turns: parse_turns(fields.get("estimatedTurns"))?,
        estimate_source: EstimateSource::parse(fields.get("estimateSource")?.as_str())?,
        registered_at,
        latest_steer,
        steers: parse_steers(fields.get("steers"))?,
    })
}

/// Newest `registeredAt` first, then most steers; the filter runs before the
/// slice so settling/finished siblings never crowd live tasks out.
pub fn sort_tasks(entries: &mut [TaskEntry]) {
    entries.sort_by(|a, b| {
        b.registered_at
            .cmp(&a.registered_at)
            .then(b.steers.cmp(&a.steers))
    });
}

#[derive(Clone, Debug)]
pub struct TaskKnobs {
    pub register_min_turns: u64,
    pub description_max_bytes: usize,
    pub entry_ttl_seconds: u64,
    pub list_max: usize,
}

impl TaskKnobs {
    pub fn defaults() -> Self {
        Self {
            register_min_turns: TASK_REGISTER_MIN_TURNS_DEFAULT,
            description_max_bytes: TASK_DESCRIPTION_MAX_BYTES_DEFAULT,
            entry_ttl_seconds: TASK_ENTRY_TTL_SECONDS_DEFAULT,
            list_max: TASK_LIST_MAX_DEFAULT,
        }
    }

    pub fn from_config(config: &RunConfig) -> Self {
        Self {
            register_min_turns: config.worker.task_register_min_turns,
            description_max_bytes: config.worker.task_description_max_bytes,
            entry_ttl_seconds: config.worker.task_entry_ttl_seconds,
            list_max: config.worker.task_list_max,
        }
    }
}

#[derive(Clone)]
pub struct TaskRegistry {
    redis: ConnectionManager,
    keys: Keys,
    knobs: TaskKnobs,
}

impl TaskRegistry {
    pub fn new(redis: ConnectionManager, keys: Keys, knobs: TaskKnobs) -> Self {
        Self { redis, keys, knobs }
    }

    /// The admission knobs this registry was built with.
    pub fn knobs(&self) -> &TaskKnobs {
        &self.knobs
    }

    fn registered_at_now() -> String {
        Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
    }

    /// The push's record status: `settling` or `settled` refuses the write
    /// first, like the source registry, so a task finishing between
    /// generation end and settlement never registers.
    async fn record_status(&self, message_id: &str) -> Result<Option<String>, TaskError> {
        let mut con = self.redis.clone();
        let status: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(self.keys.generation_record(message_id))
            .arg(crate::record::GENERATION_RECORD_STATUS_FIELD)
            .query_async(&mut con)
            .await?;
        Ok(status.into_iter().next().flatten())
    }

    /// Registers the push when its estimate exceeds the admission threshold;
    /// below-threshold revisions remove the entry atomically without
    /// disturbing a live sibling. Loses to a settling or settled record
    /// without writing anything.
    pub async fn write(
        &self,
        env: &Envelope,
        registration: &TaskRegistration,
    ) -> Result<RegisterOutcome, TaskError> {
        let mut con = self.redis.clone();
        let index = self.keys.task_index(env.agent_id());
        let hash = self.keys.task_entry(env.agent_id(), env.message_id());
        match self.record_status(env.message_id()).await?.as_deref() {
            Some(crate::record::GENERATION_RECORD_SETTLING_STATUS) => {
                return Ok(RegisterOutcome::AlreadySettling);
            }
            Some(crate::record::GENERATION_RECORD_SETTLED_STATUS) => {
                return Ok(RegisterOutcome::AlreadyDone);
            }
            _ => {}
        }
        if registration.estimated_turns <= self.knobs.register_min_turns {
            let mut pipe = redis::pipe();
            pipe.atomic()
                .cmd("DEL")
                .arg(&hash)
                .ignore()
                .cmd("SREM")
                .arg(&index)
                .arg(env.message_id())
                .ignore();
            pipe.query_async::<()>(&mut con).await?;
            return Ok(RegisterOutcome::Fresh);
        }
        let mut record: Vec<(String, String)> = vec![
            ("messageId".into(), env.message_id().to_owned()),
            ("interfaceId".into(), env.interface_id().to_owned()),
            (
                "description".into(),
                bounded_description(&registration.description, self.knobs.description_max_bytes),
            ),
            (
                "estimatedTurns".into(),
                registration.estimated_turns.to_string(),
            ),
            (
                "estimateSource".into(),
                registration.estimate_source.as_str().into(),
            ),
            ("registeredAt".into(), Self::registered_at_now()),
            ("latestSteer".into(), "null".into()),
            ("steers".into(), "0".into()),
        ];
        if let Some(name) = env.agent_name() {
            record.push(("agentName".into(), name.to_owned()));
        }
        let mut hset = redis::cmd("HSET");
        hset.arg(&hash);
        for (field, value) in &record {
            hset.arg(field).arg(value);
        }
        let mut pipe = redis::pipe();
        pipe.atomic()
            .add_command(hset)
            .ignore()
            .cmd("EXPIRE")
            .arg(&hash)
            .arg(self.knobs.entry_ttl_seconds)
            .ignore()
            .cmd("SADD")
            .arg(&index)
            .arg(env.message_id())
            .ignore()
            .cmd("EXPIRE")
            .arg(&index)
            .arg(TASK_INDEX_TTL_SECONDS)
            .ignore();
        pipe.query_async::<()>(&mut con).await?;
        Ok(RegisterOutcome::Fresh)
    }

    /// Revises the estimate mid-push: bumps `steers`, sets `latestSteer`,
    /// and never refreshes the TTL. A never-registered push falls back to a
    /// full write; a below-threshold revision removes the entry. A settling
    /// or settled push absorbs the update silently — no write, no key
    /// revival.
    pub async fn update(
        &self,
        env: &Envelope,
        registration: &TaskRegistration,
    ) -> Result<(), TaskError> {
        if registration.estimated_turns <= self.knobs.register_min_turns {
            self.write(env, registration).await?;
            return Ok(());
        }
        let mut con = self.redis.clone();
        let hash = self.keys.task_entry(env.agent_id(), env.message_id());
        // One pipelined guard round trip: the record status plus the entry
        // existence land together.
        let mut guard = redis::pipe();
        guard
            .cmd("HMGET")
            .arg(self.keys.generation_record(env.message_id()))
            .arg(crate::record::GENERATION_RECORD_STATUS_FIELD)
            .cmd("EXISTS")
            .arg(&hash);
        let (status, exists): (Vec<Option<String>>, bool) = guard.query_async(&mut con).await?;
        match status.into_iter().next().flatten().as_deref() {
            Some(crate::record::GENERATION_RECORD_SETTLING_STATUS)
            | Some(crate::record::GENERATION_RECORD_SETTLED_STATUS) => return Ok(()),
            _ => {}
        }
        if !exists {
            let outcome = self.write(env, registration).await?;
            if outcome != RegisterOutcome::Fresh {
                tracing::warn!(
                    message_id = env.message_id(),
                    ?outcome,
                    "task update landed in a settled hash"
                );
            }
            return Ok(());
        }
        // One MULTI: the bump and the revision land together, so a crash
        // between them can never leave a bumped steer count beside a stale
        // description.
        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("HINCRBY")
            .arg(&hash)
            .arg("steers")
            .arg(1)
            .ignore()
            .cmd("HSET")
            .arg(&hash)
            .arg("description")
            .arg(bounded_description(
                &registration.description,
                self.knobs.description_max_bytes,
            ))
            .arg("estimatedTurns")
            .arg(registration.estimated_turns)
            .arg("estimateSource")
            .arg(registration.estimate_source.as_str())
            .arg("latestSteer")
            .arg(Self::registered_at_now())
            .ignore();
        pipe.query_async::<()>(&mut con).await?;
        Ok(())
    }

    pub async fn list(&self, env: &Envelope) -> Result<Vec<TaskEntry>, TaskError> {
        self.list_by_agent(env.agent_id()).await
    }

    /// The live entries for one agent: index members whose hashes are missing
    /// are pruned lazily, settling/done entries are skipped, malformed hashes
    /// are dropped, and the filter runs before the cap slice.
    pub async fn list_by_agent(&self, agent_id: &str) -> Result<Vec<TaskEntry>, TaskError> {
        let mut con = self.redis.clone();
        let index = self.keys.task_index(agent_id);
        let ids: Vec<String> = redis::cmd("SMEMBERS")
            .arg(&index)
            .query_async(&mut con)
            .await?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut live = Vec::new();
        for id in &ids {
            let hash = self.keys.task_entry(agent_id, id);
            let fields: HashMap<String, String> = redis::cmd("HGETALL")
                .arg(&hash)
                .query_async(&mut con)
                .await?;
            if fields.is_empty() {
                let _: () = redis::cmd("SREM")
                    .arg(&index)
                    .arg(id)
                    .query_async(&mut con)
                    .await?;
                continue;
            }
            // A push settling or settled never lists: the settling status
            // lands before the settle MULTI, so a task finishing between
            // generation end and settlement is excluded.
            let status = self.record_status(id).await?;
            if matches!(
                status.as_deref(),
                Some(crate::record::GENERATION_RECORD_SETTLING_STATUS)
                    | Some(crate::record::GENERATION_RECORD_SETTLED_STATUS)
            ) {
                continue;
            }
            match parse_task_entry(&fields) {
                Some(entry) => live.push(entry),
                None => tracing::warn!(
                    message_id = %id,
                    "malformed task entry dropped from the list"
                ),
            }
        }
        sort_tasks(&mut live);
        live.truncate(self.knobs.list_max);
        Ok(live)
    }
}

/// The door's read seam: a scripted lister in hermetic tests, the registry in
/// production and service tiers. Any failure answers 503.
pub trait TaskLister: Send + Sync {
    fn list_live(
        &self,
        agent_id: String,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<TaskListItem>, TaskError>> + Send + '_>>;
}

impl TaskLister for TaskRegistry {
    fn list_live(
        &self,
        agent_id: String,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<TaskListItem>, TaskError>> + Send + '_>> {
        Box::pin(async move {
            Ok(self
                .list_by_agent(&agent_id)
                .await?
                .into_iter()
                .map(TaskListItem::from)
                .collect())
        })
    }
}

/// The built-in working-lines tool: the only writer to the task registry
/// during generation. MCP servers may not bind this name (the catalog
/// rejects it); the responder offers it whenever the tasks seam is wired.
/// The posture is mandatory first-batch: the description tells the model to
/// call it in its first tool batch for multi-step work, while one-shot
/// answers stay unregistered without calling.
pub const REGISTER_TASK_TOOL_NAME: &str = "register_task";

/// The model-facing definition: the first-batch instruction rides the
/// description so it is always accurate — the tool is only offered when the
/// tasks seam is wired.
pub fn register_task_tool_spec() -> crate::generation::ToolSpec {
    crate::generation::ToolSpec {
        name: REGISTER_TASK_TOOL_NAME.into(),
        description: "Register the push's working line before doing multi-step work. Call this in your first batch of tool calls when the request needs several tool calls or a long generation, with a short user-facing description of what you are doing and your estimated turn count. One-shot answers that need no tools stay unregistered: do not call this for them.".into(),
        parameters: serde_json::json!({
            "type": "object",
            "properties": {
                "description": {
                    "type": "string",
                    "description": "Short user-facing description of the planned work, in the Conversation language. Describe the work, not private reasoning, secrets, or the final answer.",
                },
                "estimatedTurns": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Your estimated count of further tool turns to finish the work.",
                },
            },
            "required": ["description", "estimatedTurns"],
            "additionalProperties": false,
        }),
    }
}

/// Validates one `register_task` call's arguments. The daemon always stamps
/// the model as the estimate source; the admission threshold applies at
/// execution, so short estimates parse and then stay unregistered.
pub fn parse_register_task_arguments(args: &serde_json::Value) -> Result<TaskRegistration, String> {
    let description = args
        .get("description")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "description: expected a string".to_owned())?;
    if description.trim().is_empty() {
        return Err("description: must be nonempty text".to_owned());
    }
    let estimated_turns = args
        .get("estimatedTurns")
        .and_then(serde_json::Value::as_u64)
        .filter(|turns| *turns >= 1)
        .ok_or_else(|| "estimatedTurns: expected an integer of at least 1".to_owned())?;
    Ok(TaskRegistration {
        description: description.to_owned(),
        estimated_turns,
        estimate_source: EstimateSource::Model,
    })
}

/// Executes `register_task` calls against the registry inside the tool loop.
/// The first valid call of the attempt writes (registering a long generation
/// or confirming a short one stays unregistered) and opens the responder's
/// first-batch gate; replays are rejected without touching the registry, so
/// no revision mutates the entry and no steers bump lands. A Redis failure
/// keeps the registration and rides an error observation — generation
/// continues, like every other tool failure. A loss to the settling flag or
/// the done tombstone rides an error observation and leaves the gate closed.
#[derive(Clone)]
pub struct TaskToolExecutor {
    registry: TaskRegistry,
    envelope: Envelope,
    registered: std::sync::Arc<std::sync::atomic::AtomicBool>,
    accepted: std::sync::Arc<std::sync::atomic::AtomicBool>,
    estimate: std::sync::Arc<std::sync::Mutex<Option<(u64, EstimateSource)>>>,
}

impl TaskToolExecutor {
    pub fn new(registry: TaskRegistry, envelope: &Envelope) -> Self {
        Self {
            registry,
            envelope: envelope.clone(),
            registered: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            accepted: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            estimate: std::sync::Arc::new(std::sync::Mutex::new(None)),
        }
    }

    fn short(&self, turns: u64) -> bool {
        turns <= self.registry.knobs().register_min_turns
    }

    fn retain(&self, registration: &TaskRegistration) {
        *self.estimate.lock().expect("the task estimate lock holds") =
            Some((registration.estimated_turns, registration.estimate_source));
    }

    /// Whether one registration was accepted for this attempt: the responder
    /// refuses every other tool's work until this turns true.
    pub fn accepted(&self) -> bool {
        use std::sync::atomic::Ordering;

        self.accepted.load(Ordering::SeqCst)
    }

    /// The accepted estimate and its source, when one registration landed:
    /// the loop's batch gate and the steering description revision read it.
    pub fn accepted_estimate(&self) -> Option<(u64, EstimateSource)> {
        *self.estimate.lock().expect("the task estimate lock holds")
    }

    /// Revises the registered description from mid-turn steering, like the
    /// source steer node: a failed commit only warns, generation continues.
    pub async fn steer_update(&self, description: String) {
        let Some((estimated_turns, estimate_source)) = self.accepted_estimate() else {
            return;
        };
        let registration = TaskRegistration {
            description: bounded_description(
                &description,
                self.registry.knobs().description_max_bytes,
            ),
            estimated_turns,
            estimate_source,
        };
        if let Err(error) = self.registry.update(&self.envelope, &registration).await {
            tracing::warn!(%error, "task commit failed; generation continues");
        }
    }
}

impl crate::generation::ToolExecutor for TaskToolExecutor {
    async fn execute(&self, call: &crate::generation::ToolCall) -> crate::generation::ToolOutcome {
        use std::sync::atomic::Ordering;

        if call.name != REGISTER_TASK_TOOL_NAME {
            return crate::generation::ToolOutcome::error(format!(
                "task tool '{name}' is not bound for this push",
                name = call.name,
            ));
        }
        let registration = match parse_register_task_arguments(&call.arguments) {
            Ok(registration) => registration,
            Err(detail) => {
                return crate::generation::ToolOutcome::error(format!(
                    "invalid register_task arguments: {detail}"
                ));
            }
        };
        let short = self.short(registration.estimated_turns);
        if self.registered.swap(true, Ordering::SeqCst) {
            return crate::generation::ToolOutcome::error(
                "task already registered; do not call register_task again. The original full-task estimate is unchanged.",
            );
        }
        match self.registry.write(&self.envelope, &registration).await {
            Ok(RegisterOutcome::Fresh) => {
                self.accepted.store(true, Ordering::SeqCst);
                self.retain(&registration);
            }
            Ok(RegisterOutcome::AlreadySettling) => {
                return crate::generation::ToolOutcome::error(
                    "register_task lost: the push is settling, so the working line stays unregistered",
                );
            }
            Ok(RegisterOutcome::AlreadyDone) => {
                return crate::generation::ToolOutcome::error(
                    "register_task lost: the push already settled, so the working line stays unregistered",
                );
            }
            Err(error) => {
                // The source keeps the registration on a failed write and
                // reports it: the gate opens, generation continues.
                self.accepted.store(true, Ordering::SeqCst);
                self.retain(&registration);
                return crate::generation::ToolOutcome::error(format!(
                    "task registry unavailable: {error}"
                ));
            }
        }
        if short {
            crate::generation::ToolOutcome::ok(
                "{\"registered\":false,\"reason\":\"short generation stays unregistered\"}",
            )
        } else {
            crate::generation::ToolOutcome::ok(format!(
                "{{\"registered\":true,\"messageId\":{message_id},\"estimatedTurns\":{turns}}}",
                message_id = serde_json::to_string(self.envelope.message_id())
                    .unwrap_or_else(|_| "\"\"".into()),
                turns = registration.estimated_turns,
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn stored() -> HashMap<String, String> {
        fields(&[
            ("messageId", "msg-1"),
            ("interfaceId", "web"),
            ("agentName", "Atlas"),
            ("description", "triage inbox"),
            ("estimatedTurns", "5"),
            ("estimateSource", "model"),
            ("registeredAt", "2026-11-18T10:00:00.000Z"),
            ("latestSteer", "null"),
            ("steers", "0"),
        ])
    }

    #[test]
    fn short_descriptions_pass_through_untouched() {
        assert_eq!(
            bounded_description("write the report", 512),
            "write the report"
        );
    }

    #[test]
    fn overlong_descriptions_truncate_codepoint_safe_with_marker() {
        let out = bounded_description(&"🌉".repeat(1000), 512);
        assert!(out.len() <= 512, "bytes: {}", out.len());
        assert!(out.ends_with(" (descriptionTruncated)"));
        assert!(!out.contains('�'));
        assert!(out.starts_with(&"🌉".repeat(122)));
    }

    #[test]
    fn tiny_budgets_keep_at_least_one_byte_plus_marker() {
        assert_eq!(bounded_description("abcdef", 1), "a (descriptionTruncated)");
    }

    #[test]
    fn a_complete_stored_hash_parses_with_null_steer() {
        let entry = parse_task_entry(&stored()).expect("parses");
        assert_eq!(entry.message_id, "msg-1");
        assert_eq!(entry.interface_id, "web");
        assert_eq!(entry.agent_name.as_deref(), Some("Atlas"));
        assert_eq!(entry.estimated_turns, 5);
        assert_eq!(entry.estimate_source, EstimateSource::Model);
        assert_eq!(entry.latest_steer, None);
        assert_eq!(entry.steers, 0);
    }

    #[test]
    fn an_absent_agent_name_parses_to_none() {
        let mut hash = stored();
        hash.remove("agentName");
        assert_eq!(parse_task_entry(&hash).expect("parses").agent_name, None);
    }

    #[test]
    fn malformed_hashes_read_as_absent() {
        for (field, value) in [
            ("messageId", ""),
            ("interfaceId", ""),
            ("agentName", ""),
            ("estimatedTurns", "not-a-number"),
            ("estimatedTurns", "0"),
            ("estimatedTurns", "1.5"),
            ("estimateSource", "untrusted"),
            ("registeredAt", "not-a-date"),
            ("steers", "-1"),
            ("steers", "NaN"),
        ] {
            let mut hash = stored();
            hash.insert(field.into(), value.into());
            assert_eq!(parse_task_entry(&hash), None, "{field}={value}");
        }
        for missing in ["messageId", "interfaceId", "description", "estimatedTurns"] {
            let mut hash = stored();
            hash.remove(missing);
            assert_eq!(parse_task_entry(&hash), None, "missing {missing}");
        }
    }

    #[test]
    fn missing_steers_default_to_zero_and_system_provenance_parses() {
        let mut hash = stored();
        hash.remove("steers");
        hash.insert("estimateSource".into(), "system".into());
        let entry = parse_task_entry(&hash).expect("parses");
        assert_eq!(entry.steers, 0);
        assert_eq!(entry.estimate_source, EstimateSource::System);
    }

    fn entry(id: &str, registered_at: &str, steers: u64) -> TaskEntry {
        let mut entry = parse_task_entry(&stored()).unwrap();
        entry.message_id = id.into();
        entry.registered_at = registered_at.into();
        entry.steers = steers;
        entry
    }

    #[test]
    fn sort_is_newest_first_then_most_steers() {
        let mut entries = vec![
            entry("old", "2026-01-01T00:00:00.000Z", 99),
            entry("tied-low", "2026-01-02T00:00:00.000Z", 2),
            entry("tied-high", "2026-01-02T00:00:00.000Z", 10),
            entry("newest", "2026-01-03T00:00:00.000Z", 0),
        ];
        sort_tasks(&mut entries);
        let order = entries
            .iter()
            .map(|entry| entry.message_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(order, ["newest", "tied-high", "tied-low", "old"]);
    }

    #[test]
    fn the_dto_projects_field_for_field_with_no_storage_leakage() {
        let item = TaskListItem::from(parse_task_entry(&stored()).unwrap());
        assert_eq!(
            serde_json::to_value(&item).unwrap(),
            serde_json::json!({
                "messageId": "msg-1",
                "interfaceId": "web",
                "agentName": "Atlas",
                "description": "triage inbox",
                "estimatedTurns": 5,
                "estimateSource": "model",
                "registeredAt": "2026-11-18T10:00:00.000Z",
                "latestSteer": null,
                "steers": 0
            })
        );
    }

    #[test]
    fn knob_defaults_match_the_spec() {
        let knobs = TaskKnobs::defaults();
        assert_eq!(knobs.register_min_turns, 3);
        assert_eq!(knobs.description_max_bytes, 512);
        assert_eq!(knobs.entry_ttl_seconds, 160);
        assert_eq!(knobs.list_max, 10);
        assert_eq!(task_entry_ttl_floor(115_000), 160);
    }
}
