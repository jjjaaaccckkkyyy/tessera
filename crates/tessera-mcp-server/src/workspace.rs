//! Workspace REST API (`/v1/workspace/*`), settlement watcher, group mention
//! handoff dispatcher, and background routine tick scheduler.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, patch, post};
use chrono::Utc;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use tessera_auth::VerifiedIdentity;
use tessera_core::effort::Effort;
use tessera_core::envelope::{
    AgentIdentity, InferenceSettingsDefaults, PrepareEnvelopeInput, RouteService,
    incompatible_effort_for, missing_enabled_provider, prepare_envelope, resolve_route_settings,
};
use tessera_core::types::{
    AGENT_PROMPT_MAX_BYTES, AgentPromptOrigin, AgentPromptStatus, PROMPT_GENERATION_STALE_MS,
    PROMPT_GUIDANCE_MAX_BYTES, PromptGenerationState, SYSTEM_INTERFACE_ID, SystemTask,
    prompt_generation_session_id,
};
use tessera_core::workspace::{
    BotRecord, BotSkill, GenerationStatus, MAX_HANDOFF_DISPATCHES_PER_ROOT, MessageUsage,
    RoutineRecord, ThreadKind, ThreadMessageMeta, ThreadRecord, ToolCallSummary,
    clamp_handoff_hops, derive_bot_handle, handoff_generation_id, normalize_bot_handle,
    resolve_group_mentions, routine_generation_id, routine_tick_bucket,
    validate_group_participants, validate_routine_interval,
};
use tessera_store::agent_prompt::{AgentPromptRecord, AgentPromptStore, AgentPromptStoreError};
use tessera_store::context::{ContextKey, ContextStore};
use tessera_store::steering::{AppendOutcome, validate_steering_body};
use tessera_store::workspace::{WorkspaceStore, WorkspaceStoreError};
use tessera_transport::LiveSignal;
use tokio_util::sync::CancellationToken;

use crate::intake::{Inlet, InletOutcome, Push};
use crate::server::{
    AppState, authenticate, bad_request_json, event_generation_id, fallback_poll_delay,
    forbidden_json, service_unavailable, subscribe_or_fallback,
};

const DEFAULT_SETTLE_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_PREVIEW_CHARS: usize = 120;
const MAX_TOOL_SUMMARIES: usize = 50;
const MAX_PLAN_STEPS: usize = 64;
const DEFAULT_ROUTINE_CLIENT_ID: &str = "tessera-web";
const DEFAULT_AVATAR_COLORS: &[&str] = &[
    "#f59e0b", "#10b981", "#6366f1", "#ec4899", "#0ea5e9", "#f97316",
];

/// In-memory dispatch target captured when a user creates or updates a routine.
///
/// `RoutineRecord` does not store `sub` or `client_id`. Capturing them at
/// create/update time ensures background routine ticks push onto the exact
/// canonical outlet used by the creator's `GET /v1/events` stream. After a
/// restart, the scheduler falls back to `sub = agent_id` (per ADR-0012) and
/// `client_id = "tessera-web"`.
#[derive(Clone, Debug)]
pub struct RoutineDispatchTarget {
    pub sub: String,
    pub client_id: String,
    pub agent_name: Option<String>,
}

/// Workspace dependencies injected into `build_router_with_workspace`.
#[derive(Clone)]
pub struct WorkspaceDeps {
    pub workspace: WorkspaceStore,
    pub context: ContextStore,
    pub agent_prompts: AgentPromptStore,
    pub routine_min_interval_secs: u64,
    pub routine_poll_interval_ms: u64,
    pub routine_targets: Arc<Mutex<HashMap<String, RoutineDispatchTarget>>>,
}

impl WorkspaceDeps {
    pub fn new(
        workspace: WorkspaceStore,
        context: ContextStore,
        agent_prompts: AgentPromptStore,
        routine_min_interval_secs: u64,
        routine_poll_interval_ms: u64,
    ) -> Self {
        Self {
            workspace,
            context,
            agent_prompts,
            routine_min_interval_secs: routine_min_interval_secs.max(1),
            routine_poll_interval_ms: routine_poll_interval_ms.max(100),
            routine_targets: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn record_routine_target(&self, agent_id: &str, routine_id: &str, identity: &VerifiedIdentity) {
        let key = format!("{agent_id}#{routine_id}");
        let mut guard = self.routine_targets.lock().expect("routine targets lock");
        guard.insert(
            key,
            RoutineDispatchTarget {
                sub: identity.principal.sub.clone(),
                client_id: identity.principal.client_id.clone(),
                agent_name: identity.agent_name.clone(),
            },
        );
    }

    fn remove_routine_target(&self, agent_id: &str, routine_id: &str) {
        let key = format!("{agent_id}#{routine_id}");
        let mut guard = self.routine_targets.lock().expect("routine targets lock");
        guard.remove(&key);
    }

    fn lookup_routine_target(&self, agent_id: &str, routine_id: &str) -> RoutineDispatchTarget {
        let key = format!("{agent_id}#{routine_id}");
        let guard = self.routine_targets.lock().expect("routine targets lock");
        guard.get(&key).cloned().unwrap_or(RoutineDispatchTarget {
            sub: agent_id.to_owned(),
            client_id: DEFAULT_ROUTINE_CLIENT_ID.to_owned(),
            agent_name: None,
        })
    }
}

pub(crate) fn workspace_routes<I: Inlet>() -> Router<Arc<AppState<I>>> {
    Router::new()
        .route("/v1/workspace/me", get(get_me::<I>))
        .route(
            "/v1/workspace/bots",
            get(list_bots::<I>).post(create_bot::<I>),
        )
        .route("/v1/workspace/bots/seed", post(seed_bots::<I>))
        .route(
            "/v1/workspace/bots/{bot_id}",
            patch(update_bot::<I>).delete(delete_bot::<I>),
        )
        .route(
            "/v1/workspace/bots/{bot_id}/prompt",
            get(get_bot_prompt::<I>).put(put_bot_prompt::<I>),
        )
        .route(
            "/v1/workspace/bots/{bot_id}/prompt/reset",
            post(reset_bot_prompt::<I>),
        )
        .route(
            "/v1/workspace/bots/{bot_id}/prompt/generate",
            post(generate_bot_prompt::<I>),
        )
        .route(
            "/v1/workspace/threads",
            get(list_threads::<I>).post(create_thread::<I>),
        )
        .route(
            "/v1/workspace/threads/{thread_id}",
            patch(update_thread::<I>).delete(delete_thread::<I>),
        )
        .route(
            "/v1/workspace/threads/{thread_id}/messages",
            get(get_thread_messages::<I>).post(send_thread_message::<I>),
        )
        .route(
            "/v1/workspace/generations/{generation_id}/steer",
            post(steer_generation::<I>),
        )
        .route("/v1/workspace/tasks", get(list_tasks::<I>))
        .route(
            "/v1/workspace/routines",
            get(list_routines::<I>).post(create_routine::<I>),
        )
        .route(
            "/v1/workspace/routines/{routine_id}",
            patch(update_routine::<I>).delete(delete_routine::<I>),
        )
        .route(
            "/v1/workspace/routines/{routine_id}/run",
            post(run_routine_now::<I>),
        )
}

fn now_ms() -> u64 {
    Utc::now().timestamp_millis().max(0) as u64
}

enum WorkspaceScope {
    Read,
    Write,
    Tasks,
    Steer,
}

impl WorkspaceScope {
    fn check(self, identity: &VerifiedIdentity) -> Result<(), WorkspaceError> {
        let (ok, msg) = match self {
            Self::Read => (
                identity.principal.has_scope("tasks:read")
                    || identity.principal.has_scope("outlets:read")
                    || identity.principal.has_scope("prompts:write"),
                "missing read scope",
            ),
            Self::Write => (
                identity.principal.has_scope("prompts:write"),
                "missing scope prompts:write",
            ),
            Self::Tasks => (
                identity.principal.has_scope("tasks:read"),
                "missing scope tasks:read",
            ),
            Self::Steer => (
                identity.principal.has_scope("steering:write"),
                "missing scope steering:write",
            ),
        };
        if ok {
            Ok(())
        } else {
            Err(WorkspaceError::Response(Box::new(forbidden_json(msg))))
        }
    }
}

enum WorkspaceError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    Store(WorkspaceStoreError),
    Response(Box<Response>),
}

impl From<WorkspaceStoreError> for WorkspaceError {
    fn from(err: WorkspaceStoreError) -> Self {
        Self::Store(err)
    }
}

impl From<Box<Response>> for WorkspaceError {
    fn from(resp: Box<Response>) -> Self {
        Self::Response(resp)
    }
}

impl IntoResponse for WorkspaceError {
    fn into_response(self) -> Response {
        match self {
            Self::BadRequest(msg) => bad_request_json(&msg),
            Self::NotFound(msg) => {
                (StatusCode::NOT_FOUND, Json(json!({"error": msg}))).into_response()
            }
            Self::Conflict(msg) => {
                (StatusCode::CONFLICT, Json(json!({"error": msg}))).into_response()
            }
            Self::Store(WorkspaceStoreError::NotFound(msg)) => {
                (StatusCode::NOT_FOUND, Json(json!({"error": msg}))).into_response()
            }
            Self::Store(WorkspaceStoreError::Invalid(msg)) => bad_request_json(&msg),
            Self::Store(WorkspaceStoreError::Unavailable(msg)) => {
                log::warn!(error:% = msg; "workspace store unavailable");
                service_unavailable()
            }
            Self::Response(resp) => *resp,
        }
    }
}

async fn authorize<I: Inlet>(
    state: &AppState<I>,
    headers: &HeaderMap,
    scope: WorkspaceScope,
) -> Result<VerifiedIdentity, WorkspaceError> {
    let identity = authenticate(state, headers).await?;
    scope.check(&identity)?;
    Ok(identity)
}

async fn authorize_workspace<'a, I: Inlet>(
    state: &'a AppState<I>,
    headers: &HeaderMap,
    scope: WorkspaceScope,
) -> Result<(VerifiedIdentity, &'a WorkspaceDeps), WorkspaceError> {
    let identity = authorize(state, headers, scope).await?;
    let ws = state
        .workspace
        .as_ref()
        .ok_or_else(|| WorkspaceError::Response(Box::new(service_unavailable())))?;
    Ok((identity, ws))
}

fn trimmed_non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn require_non_empty<'a>(raw: &'a str, msg: &str) -> Result<&'a str, WorkspaceError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Err(WorkspaceError::BadRequest(msg.into()))
    } else {
        Ok(trimmed)
    }
}

fn parse_optional_service(raw: Option<&str>) -> Result<Option<RouteService>, WorkspaceError> {
    trimmed_non_empty(raw)
        .map(|s| parse_route_service(&s))
        .transpose()
        .map_err(WorkspaceError::BadRequest)
}

fn not_found_json(message: &str) -> Response {
    (StatusCode::NOT_FOUND, Json(json!({"error": message}))).into_response()
}

fn map_ws_err(err: WorkspaceStoreError) -> Response {
    WorkspaceError::Store(err).into_response()
}

fn deserialize_patch<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

fn parse_route_service(raw: &str) -> Result<RouteService, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "openrouter" => Ok(RouteService::OpenRouter),
        "isoquant" => Ok(RouteService::Isoquant),
        other => Err(format!(
            "invalid service '{other}': expected 'openrouter' or 'isoquant'"
        )),
    }
}

fn truncate_preview(text: &str) -> String {
    let trimmed = text.trim();
    let mut chars = trimmed.chars();
    let mut out: String = chars.by_ref().take(MAX_PREVIEW_CHARS).collect();
    if chars.next().is_some() {
        out.push('…');
    }
    out
}

fn validate_route_fields<I>(
    state: &AppState<I>,
    service: Option<RouteService>,
    model: Option<&str>,
    effort: Option<&str>,
) -> Result<(), String> {
    let admission = &state.deps.inference;
    let default_route = admission.default_route.first();

    let (eff_service, eff_model) = match (service, model) {
        (Some(s), Some(m)) if !m.trim().is_empty() => (Some(s), Some(m.trim().to_owned())),
        (Some(s), _) => (
            Some(s),
            default_route
                .filter(|r| r.service == s)
                .map(|r| r.model.clone()),
        ),
        (None, Some(m)) if !m.trim().is_empty() => {
            (default_route.map(|r| r.service), Some(m.trim().to_owned()))
        }
        _ => (None, None),
    };

    let inference = match (eff_service, eff_model) {
        (Some(s), Some(m)) => Some(json!([{ "service": s.as_str(), "model": m }])),
        (Some(s), None) => {
            // Check provider enablement even if caller only picked service.
            let enabled = match s {
                RouteService::OpenRouter => admission.openrouter_enabled,
                RouteService::Isoquant => admission.isoquant_enabled,
            };
            if !enabled {
                return Err(format!(
                    "provider '{}' is not enabled on this gateway",
                    s.as_str()
                ));
            }
            None
        }
        _ => None,
    };

    if inference.is_some() || effort.is_some() {
        let identity = AgentIdentity {
            agent_id: "validation".to_owned(),
            agent_name: None,
        };
        let env = prepare_envelope(
            &identity,
            PrepareEnvelopeInput {
                prompt: "validation".to_owned(),
                inference,
                effort: effort.map(str::to_owned),
                ..PrepareEnvelopeInput::default()
            },
            &admission.default_route,
            Utc::now(),
        )?;
        validate_envelope_route_admission(admission, &env)?;
    }
    Ok(())
}

fn validate_envelope_route_admission(
    admission: &crate::config::InferenceAdmission,
    envelope: &tessera_core::envelope::Envelope,
) -> Result<(), String> {
    let policy = envelope.inference_policy();
    if let Some(missing) = missing_enabled_provider(
        &policy,
        admission.openrouter_enabled,
        admission.isoquant_enabled,
    ) {
        return Err(format!("inference: {missing}"));
    }
    let asked_effort = envelope
        .effort()
        .and_then(|word| word.parse::<Effort>().ok());
    let defaults = InferenceSettingsDefaults {
        effort_default: admission.effort_default,
        effort_max: admission.effort_max,
        max_output_tokens: admission.max_output_tokens,
        temperature: admission.temperature,
    };
    if let Some(issue) = incompatible_effort_for(&policy, |route| {
        resolve_route_settings(
            route,
            asked_effort,
            envelope.max_output_tokens(),
            envelope.temperature(),
            defaults,
        )
        .effort
    }) {
        return Err(format!("inference: {issue}"));
    }
    Ok(())
}

struct ResolvedBotRoute {
    inference: Option<Value>,
    effort: Option<String>,
}

fn resolve_bot_inference_and_validate<I>(
    state: &AppState<I>,
    bot: &BotRecord,
    override_service: Option<RouteService>,
    override_model: Option<&str>,
    override_effort: Option<&str>,
) -> Result<ResolvedBotRoute, String> {
    let admission = &state.deps.inference;
    let default_route = admission.default_route.first();

    let eff_service = override_service.or(bot.service);
    let eff_model = override_model
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            bot.model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    let eff_effort = override_effort
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            bot.effort
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(str::to_owned);

    let inference = if eff_service.is_some() || eff_model.is_some() {
        let svc = eff_service
            .or_else(|| default_route.map(|r| r.service))
            .unwrap_or(RouteService::OpenRouter);
        let mdl = eff_model
            .map(str::to_owned)
            .or_else(|| {
                default_route
                    .filter(|r| r.service == svc)
                    .map(|r| r.model.clone())
            })
            .ok_or_else(|| {
                format!(
                    "model is required when overriding service to '{}'",
                    svc.as_str()
                )
            })?;
        Some(json!([{ "service": svc.as_str(), "model": mdl }]))
    } else {
        None
    };

    let identity = AgentIdentity {
        agent_id: "validation".to_owned(),
        agent_name: None,
    };
    let env = prepare_envelope(
        &identity,
        PrepareEnvelopeInput {
            prompt: "validation".to_owned(),
            inference: inference.clone(),
            effort: eff_effort.clone(),
            ..PrepareEnvelopeInput::default()
        },
        &admission.default_route,
        Utc::now(),
    )?;
    validate_envelope_route_admission(admission, &env)?;

    Ok(ResolvedBotRoute {
        inference,
        effort: eff_effort,
    })
}

// ---------------------------------------------------------------------------
// Identity / Me
// ---------------------------------------------------------------------------

async fn get_me<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let identity = authorize(&state, &headers, WorkspaceScope::Read).await?;
    let default_route = state.deps.inference.default_route.first();
    let default_service = default_route
        .map(|r| r.service.as_str())
        .unwrap_or("openrouter");
    let default_model = default_route.map(|r| r.model.as_str()).unwrap_or("");
    Ok((
        StatusCode::OK,
        Json(json!({
            "agentId": identity.agent_id,
            "agentName": identity.agent_name,
            "sub": identity.principal.sub,
            "clientId": identity.principal.client_id,
            "scopes": identity.principal.scopes,
            "defaultService": default_service,
            "defaultModel": default_model,
            "openrouterEnabled": state.deps.inference.openrouter_enabled,
            "isoquantEnabled": state.deps.inference.isoquant_enabled,
        })),
    )
        .into_response())
}

// ---------------------------------------------------------------------------
// Bots CRUD + Seed
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateBotRequest {
    #[serde(default)]
    handle: Option<String>,
    name: String,
    #[serde(default)]
    role: String,
    #[serde(default)]
    service: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    effort: Option<String>,
    #[serde(default)]
    skills: Vec<BotSkill>,
    #[serde(default)]
    avatar_color: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateBotRequest {
    #[serde(default)]
    handle: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default, deserialize_with = "deserialize_patch")]
    service: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_patch")]
    model: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_patch")]
    effort: Option<Option<String>>,
    #[serde(default)]
    skills: Option<Vec<BotSkill>>,
    #[serde(default)]
    avatar_color: Option<String>,
}

async fn list_bots<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Read).await?;
    let bots = ws.workspace.list_bots(&identity.agent_id).await?;
    Ok((StatusCode::OK, Json(json!({ "bots": bots }))).into_response())
}

async fn create_bot<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
    Json(req): Json<CreateBotRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let name = require_non_empty(&req.name, "name must not be empty")?;
    let service = parse_optional_service(req.service.as_deref())?;
    let model = trimmed_non_empty(req.model.as_deref());
    let effort = trimmed_non_empty(req.effort.as_deref());
    validate_route_fields(&state, service, model.as_deref(), effort.as_deref())
        .map_err(WorkspaceError::BadRequest)?;

    let existing = ws.workspace.list_bots(&identity.agent_id).await?;
    let handle = match req.handle {
        Some(raw) => {
            let normalized = normalize_bot_handle(&raw).map_err(WorkspaceError::BadRequest)?;
            if existing.iter().any(|b| b.handle == normalized) {
                return Err(WorkspaceError::Conflict(format!(
                    "bot handle '@{normalized}' already exists"
                )));
            }
            normalized
        }
        None => derive_bot_handle(name, existing.iter().map(|b| b.handle.as_str())),
    };

    let now = now_ms();
    let avatar_color = trimmed_non_empty(req.avatar_color.as_deref()).unwrap_or_else(|| {
        DEFAULT_AVATAR_COLORS[existing.len() % DEFAULT_AVATAR_COLORS.len()].to_owned()
    });
    let bot = BotRecord {
        bot_id: format!("bot-{}", uuid::Uuid::new_v4().simple()),
        handle,
        name: name.to_owned(),
        role: req.role.trim().to_owned(),
        service,
        model,
        effort,
        skills: req.skills,
        avatar_color,
        created_at_ms: now,
        updated_at_ms: now,
    };
    ws.workspace.put_bot(&identity.agent_id, &bot).await?;
    Ok((StatusCode::CREATED, Json(json!({ "bot": bot }))).into_response())
}

async fn seed_bots<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let seeded = ws.workspace.list_bots(&identity.agent_id).await?.is_empty();
    let bots = ws
        .workspace
        .seed_starter_bots(&identity.agent_id, now_ms())
        .await?;
    Ok((
        StatusCode::OK,
        Json(json!({ "bots": bots, "seeded": seeded })),
    )
        .into_response())
}

async fn update_bot<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(bot_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<UpdateBotRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let mut bot = ws
        .workspace
        .get_bot(&identity.agent_id, &bot_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("bot not found".into()))?;

    if let Some(raw_handle) = req.handle {
        let normalized = normalize_bot_handle(&raw_handle).map_err(WorkspaceError::BadRequest)?;
        if normalized != bot.handle {
            let all = ws.workspace.list_bots(&identity.agent_id).await?;
            if all
                .iter()
                .any(|b| b.bot_id != bot.bot_id && b.handle == normalized)
            {
                return Err(WorkspaceError::Conflict(format!(
                    "bot handle '@{normalized}' already exists"
                )));
            }
            bot.handle = normalized;
        }
    }
    if let Some(name) = req.name {
        bot.name = require_non_empty(&name, "name must not be empty")?.to_owned();
    }
    if let Some(role) = req.role {
        bot.role = role.trim().to_owned();
    }
    if let Some(service_patch) = req.service {
        bot.service = parse_optional_service(service_patch.as_deref())?;
    }
    if let Some(model_patch) = req.model {
        bot.model = trimmed_non_empty(model_patch.as_deref());
    }
    if let Some(effort_patch) = req.effort {
        bot.effort = trimmed_non_empty(effort_patch.as_deref());
    }
    validate_route_fields(
        &state,
        bot.service,
        bot.model.as_deref(),
        bot.effort.as_deref(),
    )
    .map_err(WorkspaceError::BadRequest)?;
    if let Some(skills) = req.skills {
        bot.skills = skills;
    }
    if let Some(color) = trimmed_non_empty(req.avatar_color.as_deref()) {
        bot.avatar_color = color;
    }
    bot.updated_at_ms = now_ms();
    ws.workspace.put_bot(&identity.agent_id, &bot).await?;
    Ok((StatusCode::OK, Json(json!({ "bot": bot }))).into_response())
}

async fn delete_bot<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(bot_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    ws.workspace
        .get_bot(&identity.agent_id, &bot_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("bot not found".into()))?;
    ws.agent_prompts
        .delete(&identity.agent_id, &bot_id)
        .await
        .map_err(|e| map_agent_prompt_err(bot_id.clone(), e))?;
    ws.workspace.delete_bot(&identity.agent_id, &bot_id).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct AgentPromptResponse {
    bot_id: String,
    status: AgentPromptStatus,
    body: String,
    origin: Option<AgentPromptOrigin>,
    revision: u64,
    updated_at_ms: u64,
    max_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pending_generation: Option<PromptGenerationState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_generation_error: Option<String>,
}

impl AgentPromptResponse {
    fn from_record(bot_id: String, record: AgentPromptRecord) -> Self {
        Self {
            bot_id,
            status: record.status,
            body: record.body,
            origin: record.origin,
            revision: record.revision,
            updated_at_ms: record.updated_at_ms,
            max_bytes: AGENT_PROMPT_MAX_BYTES,
            pending_generation: record.pending_generation,
            last_generation_error: record.last_generation_error,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PutBotPromptRequest {
    body: String,
    expected_revision: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResetBotPromptRequest {
    expected_revision: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GenerateBotPromptRequest {
    expected_revision: u64,
    #[serde(default)]
    guidance: Option<String>,
}

fn map_agent_prompt_err(bot_id: String, err: AgentPromptStoreError) -> WorkspaceError {
    match err {
        AgentPromptStoreError::TooLarge(_)
        | AgentPromptStoreError::GuidanceTooLarge(_)
        | AgentPromptStoreError::BlankBody => WorkspaceError::BadRequest(err.to_string()),
        AgentPromptStoreError::Invalid(msg) => WorkspaceError::BadRequest(msg),
        AgentPromptStoreError::AlreadyInitialized | AgentPromptStoreError::GenerationSuperseded => {
            WorkspaceError::Conflict(err.to_string())
        }
        AgentPromptStoreError::GenerationInProgress(current) => {
            let body = json!({
                "error": "prompt generation already in progress",
                "code": "generation_in_progress",
                "current": AgentPromptResponse::from_record(bot_id, *current),
            });
            WorkspaceError::Response(Box::new((StatusCode::CONFLICT, Json(body)).into_response()))
        }
        AgentPromptStoreError::Conflict(current) => {
            let body = json!({
                "error": "agent prompt revision conflict",
                "code": "revision_conflict",
                "current": AgentPromptResponse::from_record(bot_id, *current),
            });
            WorkspaceError::Response(Box::new((StatusCode::CONFLICT, Json(body)).into_response()))
        }
        AgentPromptStoreError::Unavailable(msg) => {
            log::warn!(error:% = msg; "agent prompt store unavailable");
            WorkspaceError::Response(Box::new(service_unavailable()))
        }
    }
}

fn build_bot_prompt_generation_system_message(bot: &BotRecord) -> String {
    let mut parts = vec![format!("Teammate profile: {} (@{}).", bot.name, bot.handle)];
    if !bot.role.trim().is_empty() {
        parts.push(format!("Role: {}.", bot.role.trim()));
    }
    if !bot.skills.is_empty() {
        let skills: Vec<String> = bot
            .skills
            .iter()
            .filter(|s| !s.name.trim().is_empty() || !s.description.trim().is_empty())
            .map(|s| {
                let name = s.name.trim();
                let desc = s.description.trim();
                if !name.is_empty() && !desc.is_empty() {
                    format!("- {name}: {desc}")
                } else if !name.is_empty() {
                    format!("- {name}")
                } else {
                    format!("- {desc}")
                }
            })
            .collect();
        if !skills.is_empty() {
            parts.push(format!("Skills:\n{}", skills.join("\n")));
        }
    }
    parts.join("\n\n")
}

fn build_bot_prompt_generation_user_prompt(
    record: &AgentPromptRecord,
    guidance: Option<&str>,
) -> String {
    let has_current = record.status == AgentPromptStatus::Set && !record.body.trim().is_empty();
    let mut sections = Vec::new();
    if has_current {
        sections.push(
            "Revise this teammate's durable system prompt based on its profile and the steering below, then save the updated prompt by calling `set_agent_prompt`."
                .to_owned(),
        );
        sections.push(format!(
            "<current_prompt>\n{}\n</current_prompt>",
            record.body
        ));
    } else {
        sections.push(
            "Draft this teammate's durable system prompt from its profile and any steering below, then save it by calling `set_agent_prompt`."
                .to_owned(),
        );
    }
    if let Some(g) = guidance {
        sections.push(format!("<user_steering>\n{g}\n</user_steering>"));
    }
    sections.join("\n\n")
}

async fn get_bot_prompt<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(bot_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Read).await?;
    ws.workspace
        .get_bot(&identity.agent_id, &bot_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("bot not found".into()))?;
    let record = ws
        .agent_prompts
        .get(&identity.agent_id, &bot_id)
        .await
        .map_err(|e| map_agent_prompt_err(bot_id.clone(), e))?;
    Ok((
        StatusCode::OK,
        Json(AgentPromptResponse::from_record(bot_id, record)),
    )
        .into_response())
}

async fn put_bot_prompt<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(bot_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<PutBotPromptRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    ws.workspace
        .get_bot(&identity.agent_id, &bot_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("bot not found".into()))?;
    let record = ws
        .agent_prompts
        .set_by_user(
            &identity.agent_id,
            &bot_id,
            &req.body,
            req.expected_revision,
            now_ms(),
        )
        .await
        .map_err(|e| map_agent_prompt_err(bot_id.clone(), e))?;
    Ok((
        StatusCode::OK,
        Json(AgentPromptResponse::from_record(bot_id, record)),
    )
        .into_response())
}

async fn reset_bot_prompt<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(bot_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<ResetBotPromptRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    ws.workspace
        .get_bot(&identity.agent_id, &bot_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("bot not found".into()))?;
    let record = ws
        .agent_prompts
        .reset(&identity.agent_id, &bot_id, req.expected_revision, now_ms())
        .await
        .map_err(|e| map_agent_prompt_err(bot_id.clone(), e))?;
    Ok((
        StatusCode::OK,
        Json(AgentPromptResponse::from_record(bot_id, record)),
    )
        .into_response())
}

async fn generate_bot_prompt<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(bot_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<GenerateBotPromptRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let bot = ws
        .workspace
        .get_bot(&identity.agent_id, &bot_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("bot not found".into()))?;

    let guidance = trimmed_non_empty(req.guidance.as_deref());
    if let Some(ref g) = guidance
        && g.len() > PROMPT_GUIDANCE_MAX_BYTES
    {
        return Err(WorkspaceError::BadRequest(
            AgentPromptStoreError::GuidanceTooLarge(g.len()).to_string(),
        ));
    }

    let route = resolve_bot_inference_and_validate(&state, &bot, None, None, None)
        .map_err(WorkspaceError::BadRequest)?;

    let generation_id = format!("pgen-{}", uuid::Uuid::new_v4().simple());
    let record = ws
        .agent_prompts
        .start_generation(
            &identity.agent_id,
            &bot_id,
            req.expected_revision,
            &generation_id,
            guidance.as_deref(),
            now_ms(),
            PROMPT_GENERATION_STALE_MS,
        )
        .await
        .map_err(|e| map_agent_prompt_err(bot_id.clone(), e))?;

    let rollback = |err_msg: String| {
        let store = ws.agent_prompts.clone();
        let owner_id = identity.agent_id.clone();
        let bot_id = bot_id.clone();
        let generation_id = generation_id.clone();
        async move {
            let _ = store
                .clear_generation_failed(&owner_id, &bot_id, &generation_id, &err_msg, now_ms())
                .await;
        }
    };

    let admission = &state.deps.inference;
    let agent_identity = AgentIdentity {
        agent_id: identity.agent_id.clone(),
        agent_name: identity.agent_name.clone(),
    };
    let mut envelope = match prepare_envelope(
        &agent_identity,
        PrepareEnvelopeInput {
            prompt: build_bot_prompt_generation_user_prompt(&record, guidance.as_deref()),
            generation_id: Some(generation_id.clone()),
            session_id: Some(prompt_generation_session_id(&bot_id)),
            interface_id: Some(SYSTEM_INTERFACE_ID.to_owned()),
            report_plan: Some(false),
            inference: route.inference,
            effort: route.effort,
            bot_id: Some(bot_id.clone()),
            system_task: Some(SystemTask::GenerateAgentPrompt),
            allow_agent_prompt_setup: None,
            search: Some(json!({ "provider": [] })),
            fetch: Some(json!({ "off": true })),
            system_message: Some(build_bot_prompt_generation_system_message(&bot)),
            ..PrepareEnvelopeInput::default()
        },
        &admission.default_route,
        Utc::now(),
    ) {
        Ok(env) => env,
        Err(detail) => {
            rollback(detail.clone()).await;
            return Err(WorkspaceError::BadRequest(detail));
        }
    };

    if let Err(detail) = validate_envelope_route_admission(admission, &envelope) {
        rollback(detail.clone()).await;
        return Err(WorkspaceError::BadRequest(detail));
    }

    let outlet_id = match state
        .deps
        .streams
        .ensure_for_agent(
            &identity.agent_id,
            &identity.principal.sub,
            &identity.principal.client_id,
        )
        .await
    {
        Ok(id) => id,
        Err(error) => {
            log::warn!(error:%, agent_id:% = identity.agent_id; "failed to ensure canonical outlet");
            rollback("failed to ensure canonical outlet".to_owned()).await;
            return Err(WorkspaceError::Response(Box::new(service_unavailable())));
        }
    };

    match state
        .deps
        .owners
        .bind_generation(
            &identity.principal.sub,
            &identity.principal.client_id,
            &identity.agent_id,
            &generation_id,
        )
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            rollback("generationId belongs to another principal".to_owned()).await;
            return Err(WorkspaceError::Response(Box::new(forbidden_json(
                "generationId belongs to another principal",
            ))));
        }
        Err(error) => {
            log::warn!(
                error:%,
                generation_id:% = generation_id,
                agent_id:% = identity.agent_id;
                "failed to bind generation ownership"
            );
            rollback("failed to bind generation ownership".to_owned()).await;
            return Err(WorkspaceError::Response(Box::new(service_unavailable())));
        }
    }

    envelope.set_sse_outlet_id(outlet_id.clone());

    let push = Push {
        generation_id: generation_id.clone(),
        agent_id: identity.agent_id.clone(),
        interface_id: SYSTEM_INTERFACE_ID.to_owned(),
        envelope_json: envelope.to_json(),
    };
    let duplicate = match state.deps.inlet.push(push).await {
        InletOutcome::Accepted { .. } => false,
        InletOutcome::Duplicate => true,
        _ => {
            rollback("inlet rejected generation".to_owned()).await;
            return Err(WorkspaceError::Response(Box::new(service_unavailable())));
        }
    };

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "prompt": AgentPromptResponse::from_record(bot_id, record),
            "generationId": generation_id,
            "outletId": outlet_id,
            "duplicate": duplicate,
        })),
    )
        .into_response())
}

// ---------------------------------------------------------------------------
// Threads CRUD + Messages
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateThreadRequest {
    #[serde(default)]
    title: Option<String>,
    kind: ThreadKind,
    participant_bot_ids: Vec<String>,
    #[serde(default)]
    max_handoff_hops: Option<u8>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateThreadRequest {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    participant_bot_ids: Option<Vec<String>>,
    #[serde(default)]
    max_handoff_hops: Option<u8>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendThreadMessageRequest {
    prompt: String,
    #[serde(default)]
    bot_id: Option<String>,
    #[serde(default)]
    generation_id: Option<String>,
    #[serde(default)]
    report_plan: Option<bool>,
    #[serde(default)]
    effort: Option<String>,
    #[serde(default)]
    service: Option<String>,
    #[serde(default)]
    model: Option<String>,
}

async fn validate_and_load_participants(
    ws: &WorkspaceDeps,
    agent_id: &str,
    kind: ThreadKind,
    raw_ids: &[String],
) -> Result<Vec<BotRecord>, Box<Response>> {
    let ids = match kind {
        ThreadKind::Direct => {
            if raw_ids.len() != 1 {
                return Err(Box::new(bad_request_json(
                    "direct threads require exactly 1 participant bot id",
                )));
            }
            let id = raw_ids[0].trim();
            if id.is_empty() {
                return Err(Box::new(bad_request_json(
                    "participant bot id must not be empty",
                )));
            }
            vec![id.to_owned()]
        }
        ThreadKind::Group => {
            validate_group_participants(raw_ids).map_err(|m| Box::new(bad_request_json(&m)))?
        }
    };
    let mut bots = Vec::with_capacity(ids.len());
    for id in ids {
        match ws.workspace.get_bot(agent_id, &id).await {
            Ok(Some(bot)) => bots.push(bot),
            Ok(None) => return Err(Box::new(not_found_json(&format!("bot '{id}' not found")))),
            Err(err) => return Err(Box::new(map_ws_err(err))),
        }
    }
    Ok(bots)
}

async fn list_threads<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Read).await?;
    let threads = ws.workspace.list_threads(&identity.agent_id).await?;
    Ok((StatusCode::OK, Json(json!({ "threads": threads }))).into_response())
}

async fn create_thread<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
    Json(req): Json<CreateThreadRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let bots =
        validate_and_load_participants(ws, &identity.agent_id, req.kind, &req.participant_bot_ids)
            .await?;
    let title = trimmed_non_empty(req.title.as_deref()).unwrap_or_else(|| {
        if req.kind == ThreadKind::Direct {
            bots[0].name.clone()
        } else {
            bots.iter()
                .map(|b| b.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        }
    });
    let max_handoff_hops = clamp_handoff_hops(req.max_handoff_hops);
    let now = now_ms();
    let thread = ThreadRecord {
        thread_id: format!("thr-{}", uuid::Uuid::new_v4().simple()),
        title,
        kind: req.kind,
        participant_bot_ids: bots.into_iter().map(|b| b.bot_id).collect(),
        max_handoff_hops,
        created_at_ms: now,
        updated_at_ms: now,
        last_message_at_ms: None,
        last_preview: None,
    };
    ws.workspace.put_thread(&identity.agent_id, &thread).await?;
    Ok((StatusCode::CREATED, Json(json!({ "thread": thread }))).into_response())
}

async fn update_thread<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(thread_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<UpdateThreadRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let mut thread = ws
        .workspace
        .get_thread(&identity.agent_id, &thread_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("thread not found".into()))?;
    if let Some(title) = req.title {
        thread.title = require_non_empty(&title, "title must not be empty")?.to_owned();
    }
    if let Some(ids) = req.participant_bot_ids {
        let bots =
            validate_and_load_participants(ws, &identity.agent_id, thread.kind, &ids).await?;
        thread.participant_bot_ids = bots.into_iter().map(|b| b.bot_id).collect();
    }
    if let Some(hops) = req.max_handoff_hops {
        thread.max_handoff_hops = clamp_handoff_hops(Some(hops));
    }
    thread.updated_at_ms = now_ms();
    ws.workspace.put_thread(&identity.agent_id, &thread).await?;
    Ok((StatusCode::OK, Json(json!({ "thread": thread }))).into_response())
}

async fn delete_thread<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(thread_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    ws.workspace
        .get_thread(&identity.agent_id, &thread_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("thread not found".into()))?;
    ws.workspace
        .delete_thread(&identity.agent_id, &thread_id)
        .await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn get_thread_messages<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(thread_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Read).await?;
    let thread = ws
        .workspace
        .get_thread(&identity.agent_id, &thread_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("thread not found".into()))?;
    let loaded = ws
        .context
        .load(&ContextKey::new(&identity.agent_id, &thread_id))
        .await
        .map_err(|err| {
            log::warn!(
                error:% = err,
                agent_id:% = identity.agent_id,
                thread_id:% = thread_id;
                "failed to load thread context"
            );
            WorkspaceError::Response(Box::new(service_unavailable()))
        })?;
    let generations = ws
        .workspace
        .list_message_meta(&identity.agent_id, &thread_id)
        .await?;
    Ok((
        StatusCode::OK,
        Json(json!({
            "thread": thread,
            "summary": loaded.context.summary,
            "messages": loaded.context.messages,
            "generations": generations,
        })),
    )
        .into_response())
}

fn build_bot_system_message(
    bot: &BotRecord,
    thread: &ThreadRecord,
    participants: &[BotRecord],
) -> String {
    let mut parts = vec![format!("You are {} (@{}).", bot.name, bot.handle)];
    if !bot.role.trim().is_empty() {
        parts.push(format!("Role: {}.", bot.role.trim()));
    }
    if thread.kind == ThreadKind::Group && participants.len() > 1 {
        let roster: Vec<String> = participants
            .iter()
            .filter(|p| p.bot_id != bot.bot_id)
            .map(|p| {
                if p.role.trim().is_empty() {
                    format!("@{} ({})", p.handle, p.name)
                } else {
                    format!("@{} ({} — {})", p.handle, p.name, p.role.trim())
                }
            })
            .collect();
        parts.push(format!(
            "Group thread teammates: {}. Only @handle a teammate when handing off work to them.",
            roster.join(", ")
        ));
    }
    parts.join("\n\n")
}

struct DispatchRequest<'a> {
    agent_id: &'a str,
    agent_name: Option<&'a str>,
    sub: &'a str,
    client_id: &'a str,
    thread: &'a ThreadRecord,
    participants: &'a [BotRecord],
    bot: &'a BotRecord,
    prompt: &'a str,
    display_prompt: &'a str,
    generation_id: String,
    root_generation_id: String,
    parent_generation_id: Option<String>,
    hop: u8,
    report_plan: bool,
    allow_agent_prompt_setup: bool,
    override_service: Option<RouteService>,
    override_model: Option<&'a str>,
    override_effort: Option<&'a str>,
}

struct DispatchSuccess {
    generation_id: String,
    outlet_id: String,
    duplicate: bool,
}

async fn dispatch_bot_turn<I: Inlet>(
    state: Arc<AppState<I>>,
    ws: WorkspaceDeps,
    req: DispatchRequest<'_>,
) -> Result<DispatchSuccess, Box<Response>> {
    let admission = &state.deps.inference;
    let route = resolve_bot_inference_and_validate(
        &state,
        req.bot,
        req.override_service,
        req.override_model,
        req.override_effort,
    )
    .map_err(|detail| Box::new(bad_request_json(&detail)))?;

    let system_message = build_bot_system_message(req.bot, req.thread, req.participants);
    let agent_identity = AgentIdentity {
        agent_id: req.agent_id.to_owned(),
        agent_name: req.agent_name.map(str::to_owned),
    };
    let mut envelope = prepare_envelope(
        &agent_identity,
        PrepareEnvelopeInput {
            prompt: req.prompt.to_owned(),
            generation_id: Some(req.generation_id.clone()),
            session_id: Some(req.thread.thread_id.clone()),
            interface_id: Some("web".to_owned()),
            report_plan: Some(req.report_plan),
            inference: route.inference,
            effort: route.effort,
            bot_id: Some(req.bot.bot_id.clone()),
            allow_agent_prompt_setup: Some(req.allow_agent_prompt_setup),
            system_message: Some(system_message),
            ..PrepareEnvelopeInput::default()
        },
        &admission.default_route,
        Utc::now(),
    )
    .map_err(|detail| Box::new(bad_request_json(&detail)))?;

    validate_envelope_route_admission(admission, &envelope)
        .map_err(|detail| Box::new(bad_request_json(&detail)))?;

    let outlet_id = state
        .deps
        .streams
        .ensure_for_agent(req.agent_id, req.sub, req.client_id)
        .await
        .map_err(|error| {
            log::warn!(error:%, agent_id:% = req.agent_id; "failed to ensure canonical outlet");
            Box::new(service_unavailable())
        })?;

    match state
        .deps
        .owners
        .bind_generation(req.sub, req.client_id, req.agent_id, &req.generation_id)
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            return Err(Box::new(forbidden_json(
                "generationId belongs to another principal",
            )));
        }
        Err(error) => {
            log::warn!(
                error:%,
                generation_id:% = req.generation_id,
                agent_id:% = req.agent_id;
                "failed to bind generation ownership"
            );
            return Err(Box::new(service_unavailable()));
        }
    }

    envelope.set_sse_outlet_id(outlet_id.clone());

    // Subscribe BEFORE persisting/enqueueing so zero fast events are missed.
    let sub = subscribe_or_fallback(&state.deps.streams, &outlet_id).await;

    let now = now_ms();
    let existing_meta = ws
        .workspace
        .get_message_meta(req.agent_id, &req.thread.thread_id, &req.generation_id)
        .await
        .map_err(|e| Box::new(map_ws_err(e)))?;
    if existing_meta.is_none() {
        let meta = ThreadMessageMeta {
            generation_id: req.generation_id.clone(),
            root_generation_id: req.root_generation_id.clone(),
            thread_id: req.thread.thread_id.clone(),
            bot_id: req.bot.bot_id.clone(),
            bot_handle: req.bot.handle.clone(),
            bot_name: req.bot.name.clone(),
            prompt: req.display_prompt.to_owned(),
            reply_text: None,
            status: GenerationStatus::Running,
            error: None,
            hop: req.hop,
            parent_generation_id: req.parent_generation_id.clone(),
            tool_calls: Vec::new(),
            plan_steps: Vec::new(),
            usage: None,
            created_at_ms: now,
            settled_at_ms: None,
        };
        ws.workspace
            .put_message_meta(req.agent_id, &meta)
            .await
            .map_err(|e| Box::new(map_ws_err(e)))?;
        let _ = ws
            .workspace
            .touch_thread_preview(
                req.agent_id,
                &req.thread.thread_id,
                now,
                Some(truncate_preview(req.display_prompt)),
                now,
            )
            .await;
    }

    let push = Push {
        generation_id: req.generation_id.clone(),
        agent_id: req.agent_id.to_owned(),
        interface_id: "web".to_owned(),
        envelope_json: envelope.to_json(),
    };
    let duplicate = match state.deps.inlet.push(push).await {
        InletOutcome::Accepted { .. } => false,
        InletOutcome::Duplicate => true,
        _ => {
            if existing_meta.is_none() {
                let _ = ws
                    .workspace
                    .update_message_settled(
                        req.agent_id,
                        &req.thread.thread_id,
                        &req.generation_id,
                        GenerationStatus::Failed,
                        None,
                        Some("inlet rejected generation".to_owned()),
                        Vec::new(),
                        Vec::new(),
                        None,
                        now_ms(),
                    )
                    .await;
            }
            return Err(Box::new(service_unavailable()));
        }
    };

    if !duplicate {
        spawn_settlement_watcher(
            state,
            ws,
            SettlementContext {
                agent_id: req.agent_id.to_owned(),
                agent_name: req.agent_name.map(str::to_owned),
                sub: req.sub.to_owned(),
                client_id: req.client_id.to_owned(),
                thread: req.thread.clone(),
                participants: req.participants.to_vec(),
                bot: req.bot.clone(),
                outlet_id: outlet_id.clone(),
                generation_id: req.generation_id.clone(),
                root_generation_id: req.root_generation_id,
                hop: req.hop,
                report_plan: req.report_plan,
            },
            sub,
        );
    }

    Ok(DispatchSuccess {
        generation_id: req.generation_id,
        outlet_id,
        duplicate,
    })
}

struct SettlementContext {
    agent_id: String,
    agent_name: Option<String>,
    sub: String,
    client_id: String,
    thread: ThreadRecord,
    participants: Vec<BotRecord>,
    bot: BotRecord,
    outlet_id: String,
    generation_id: String,
    root_generation_id: String,
    hop: u8,
    report_plan: bool,
}

fn spawn_settlement_watcher<I: Inlet>(
    state: Arc<AppState<I>>,
    ws: WorkspaceDeps,
    ctx: SettlementContext,
    live_sub: tessera_transport::LiveSubscription,
) {
    let fut: Pin<Box<dyn Future<Output = ()> + Send>> =
        Box::pin(watch_generation_settlement(state, ws, ctx, live_sub));
    tessera_core::log_context::spawn_with_context(fut);
}

fn extract_plan_text(payload: &Value) -> Option<String> {
    if let Some(text) = payload.get("text").and_then(Value::as_str) {
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    if let Some(lines) = payload.get("lines").and_then(Value::as_array) {
        let joined: Vec<&str> = lines
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if !joined.is_empty() {
            return Some(joined.join(" · "));
        }
    }
    None
}

async fn watch_generation_settlement<I: Inlet>(
    state: Arc<AppState<I>>,
    ws: WorkspaceDeps,
    ctx: SettlementContext,
    mut live_sub: tessera_transport::LiveSubscription,
) {
    let streams = state.deps.streams.clone();
    let shutdown = state.deps.shutdown.clone();
    let deadline = tokio::time::Instant::now() + DEFAULT_SETTLE_TIMEOUT;
    let mut after = "0-0".to_owned();
    let mut plan_steps: Vec<String> = Vec::new();
    let mut tool_calls: Vec<ToolCallSummary> = Vec::new();

    loop {
        if shutdown.is_cancelled() || tokio::time::Instant::now() >= deadline {
            break;
        }
        if let Ok(batch) = streams.read(&ctx.outlet_id, &after).await {
            for event in batch {
                after = event.id;
                if event_generation_id(&event.payload) != Some(ctx.generation_id.as_str()) {
                    continue;
                }
                if event.kind == "plan" {
                    if let Some(step) = extract_plan_text(&event.payload)
                        && plan_steps.len() < MAX_PLAN_STEPS
                        && plan_steps.last().map(String::as_str) != Some(step.as_str())
                    {
                        plan_steps.push(step);
                    }
                } else if event.kind == "reply" {
                    let outcome = event
                        .payload
                        .get("outcome")
                        .and_then(Value::as_str)
                        .unwrap_or("delivered");
                    let status = if outcome == "delivered" {
                        GenerationStatus::Delivered
                    } else {
                        GenerationStatus::Failed
                    };
                    let reply_text = event
                        .payload
                        .get("replyText")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let error = event
                        .payload
                        .get("error")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let usage = event
                        .payload
                        .get("usage")
                        .and_then(|v| serde_json::from_value::<MessageUsage>(v.clone()).ok());
                    let settled_at = now_ms();

                    if let Err(err) = ws
                        .workspace
                        .update_message_settled(
                            &ctx.agent_id,
                            &ctx.thread.thread_id,
                            &ctx.generation_id,
                            status,
                            reply_text.clone(),
                            error.clone(),
                            tool_calls,
                            plan_steps,
                            usage,
                            settled_at,
                        )
                        .await
                    {
                        log::debug!(
                            error:% = err,
                            generation_id:% = ctx.generation_id;
                            "failed to persist settled message metadata"
                        );
                    }

                    let preview_src = reply_text
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .or(error.as_deref())
                        .unwrap_or("");
                    if !preview_src.is_empty() {
                        let _ = ws
                            .workspace
                            .touch_thread_preview(
                                &ctx.agent_id,
                                &ctx.thread.thread_id,
                                settled_at,
                                Some(truncate_preview(preview_src)),
                                settled_at,
                            )
                            .await;
                    }

                    // Group bot-to-bot handoff routing with strict hop + root-dispatch caps.
                    if ctx.thread.kind == ThreadKind::Group
                        && status == GenerationStatus::Delivered
                        && ctx.hop < ctx.thread.max_handoff_hops
                        && let Some(text) = reply_text.as_deref()
                    {
                        dispatch_group_handoffs(&state, &ws, &ctx, text).await;
                    }
                    return;
                }
            }
        }

        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            _ = tokio::time::sleep_until(deadline) => break,
            sig = live_sub.recv(), if live_sub.is_live() => {
                if let Some(LiveSignal::Delta { generation_id: gid, kind, text }) = sig
                    && gid == ctx.generation_id
                    && kind == "tool"
                    && tool_calls.len() < MAX_TOOL_SUMMARIES
                {
                    let summary = match serde_json::from_str::<Value>(&text) {
                        Ok(parsed) => {
                            let name = parsed
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("tool")
                                .to_owned();
                            let status = parsed
                                .get("status")
                                .and_then(Value::as_str)
                                .unwrap_or("event")
                                .to_owned();
                            let detail = parsed
                                .get("detail")
                                .and_then(Value::as_str)
                                .map(truncate_preview);
                            ToolCallSummary {
                                name,
                                status,
                                detail,
                            }
                        }
                        Err(_) => ToolCallSummary {
                            name: "tool".to_owned(),
                            status: "event".to_owned(),
                            detail: Some(truncate_preview(&text)),
                        },
                    };
                    tool_calls.push(summary);
                }
            }
            _ = tokio::time::sleep(fallback_poll_delay(100, 25)), if !live_sub.is_live() => {}
        }
    }
}

async fn dispatch_group_handoffs<I: Inlet>(
    state: &Arc<AppState<I>>,
    ws: &WorkspaceDeps,
    ctx: &SettlementContext,
    reply_text: &str,
) {
    let targets = resolve_group_mentions(
        reply_text,
        &ctx.participants,
        Some(&ctx.bot.bot_id),
        ctx.hop,
        ctx.thread.max_handoff_hops,
    );
    if targets.is_empty() {
        return;
    }

    let existing_metas = match ws
        .workspace
        .list_message_meta(&ctx.agent_id, &ctx.thread.thread_id)
        .await
    {
        Ok(m) => m,
        Err(err) => {
            log::debug!(error:% = err, thread_id:% = ctx.thread.thread_id; "failed to load metas for handoff cap");
            return;
        }
    };
    let mut handoff_count = existing_metas
        .iter()
        .filter(|m| m.root_generation_id == ctx.root_generation_id && m.hop > 0)
        .count();

    for target_bot_id in targets {
        if handoff_count >= MAX_HANDOFF_DISPATCHES_PER_ROOT {
            log::debug!(
                root_generation_id:% = ctx.root_generation_id,
                thread_id:% = ctx.thread.thread_id;
                "group handoff capped at MAX_HANDOFF_DISPATCHES_PER_ROOT"
            );
            break;
        }
        let Some(target_bot) = ctx.participants.iter().find(|b| b.bot_id == target_bot_id) else {
            continue;
        };
        let next_hop = ctx.hop + 1;
        let next_gen_id = handoff_generation_id(&ctx.generation_id, next_hop, &target_bot_id);
        if existing_metas
            .iter()
            .any(|m| m.generation_id == next_gen_id)
        {
            continue;
        }
        let handoff_prompt = format!(
            "[bot @{} | gen={}] {}",
            ctx.bot.handle, ctx.generation_id, reply_text
        );
        handoff_count += 1;
        let res = dispatch_bot_turn(
            Arc::clone(state),
            ws.clone(),
            DispatchRequest {
                agent_id: &ctx.agent_id,
                agent_name: ctx.agent_name.as_deref(),
                sub: &ctx.sub,
                client_id: &ctx.client_id,
                thread: &ctx.thread,
                participants: &ctx.participants,
                bot: target_bot,
                prompt: &handoff_prompt,
                display_prompt: &handoff_prompt,
                generation_id: next_gen_id,
                root_generation_id: ctx.root_generation_id.clone(),
                parent_generation_id: Some(ctx.generation_id.clone()),
                hop: next_hop,
                report_plan: ctx.report_plan,
                allow_agent_prompt_setup: false,
                override_service: None,
                override_model: None,
                override_effort: None,
            },
        )
        .await;
        if let Err(resp) = res {
            log::debug!(
                status:% = resp.status(),
                thread_id:% = ctx.thread.thread_id,
                target_bot_id:% = target_bot_id;
                "group handoff dispatch skipped"
            );
        }
    }
}

async fn send_thread_message<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(thread_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<SendThreadMessageRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let ws = ws.clone();
    let prompt = require_non_empty(&req.prompt, "prompt must not be empty")?;
    let thread = ws
        .workspace
        .get_thread(&identity.agent_id, &thread_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("thread not found".into()))?;

    let mut participants = Vec::with_capacity(thread.participant_bot_ids.len());
    for bot_id in &thread.participant_bot_ids {
        if let Ok(Some(bot)) = ws.workspace.get_bot(&identity.agent_id, bot_id).await {
            participants.push(bot);
        }
    }
    if participants.is_empty() {
        return Err(WorkspaceError::BadRequest(
            "thread has no available participant bots".into(),
        ));
    }

    let override_service = parse_optional_service(req.service.as_deref())?;
    let asked_bot_id = trimmed_non_empty(req.bot_id.as_deref());

    let target_bots: Vec<&BotRecord> = match thread.kind {
        ThreadKind::Direct => {
            let bot = &participants[0];
            if asked_bot_id.as_deref().is_some_and(|id| id != bot.bot_id) {
                return Err(WorkspaceError::BadRequest(
                    "botId does not match direct thread participant".into(),
                ));
            }
            vec![bot]
        }
        ThreadKind::Group => {
            let mentioned =
                resolve_group_mentions(prompt, &participants, None, 0, thread.max_handoff_hops);
            if !mentioned.is_empty() {
                mentioned
                    .into_iter()
                    .filter_map(|id| participants.iter().find(|b| b.bot_id == id))
                    .collect()
            } else if let Some(asked_id) = asked_bot_id.as_deref() {
                vec![
                    participants
                        .iter()
                        .find(|b| b.bot_id == asked_id)
                        .ok_or_else(|| {
                            WorkspaceError::BadRequest(
                                "botId is not a participant in this thread".into(),
                            )
                        })?,
                ]
            } else {
                vec![&participants[0]]
            }
        }
    };

    let root_generation_id = match req.generation_id.as_deref().map(str::trim) {
        Some("") => {
            return Err(WorkspaceError::BadRequest(
                "generationId must be a non-empty string".into(),
            ));
        }
        Some(id) => id.to_owned(),
        None => uuid::Uuid::new_v4().to_string(),
    };
    let report_plan = req.report_plan.unwrap_or(true);
    let mut dispatched = Vec::with_capacity(target_bots.len());
    let mut last_outlet_id = String::new();

    for (idx, bot) in target_bots.iter().enumerate() {
        let gen_id = if idx == 0 {
            root_generation_id.clone()
        } else {
            handoff_generation_id(&root_generation_id, 0, &bot.bot_id)
        };
        let ok = dispatch_bot_turn(
            Arc::clone(&state),
            ws.clone(),
            DispatchRequest {
                agent_id: &identity.agent_id,
                agent_name: identity.agent_name.as_deref(),
                sub: &identity.principal.sub,
                client_id: &identity.principal.client_id,
                thread: &thread,
                participants: &participants,
                bot,
                prompt,
                display_prompt: prompt,
                generation_id: gen_id,
                root_generation_id: root_generation_id.clone(),
                parent_generation_id: None,
                hop: 0,
                report_plan,
                allow_agent_prompt_setup: thread.kind == ThreadKind::Direct,
                override_service,
                override_model: req.model.as_deref(),
                override_effort: req.effort.as_deref(),
            },
        )
        .await?;
        last_outlet_id = ok.outlet_id;
        dispatched.push(json!({
            "generationId": ok.generation_id,
            "botId": bot.bot_id,
            "botHandle": bot.handle,
            "botName": bot.name,
            "duplicate": ok.duplicate,
            "hop": 0,
        }));
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "generationId": root_generation_id,
            "rootGenerationId": root_generation_id,
            "threadId": thread.thread_id,
            "outletId": last_outlet_id,
            "eventsUrl": "/v1/events",
            "dispatched": dispatched,
        })),
    )
        .into_response())
}

// ---------------------------------------------------------------------------
// Steering & Tasks
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SteerRequest {
    text: String,
    #[serde(default)]
    steering_id: Option<String>,
}

async fn steer_generation<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(generation_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<SteerRequest>,
) -> Result<Response, WorkspaceError> {
    let identity = authorize(&state, &headers, WorkspaceScope::Steer).await?;
    require_non_empty(&generation_id, "generationId is required")?;
    let owned = state
        .deps
        .owners
        .owns_generation(
            &identity.principal.sub,
            &identity.principal.client_id,
            &generation_id,
        )
        .await
        .map_err(|error| {
            log::warn!(
                error:%,
                generation_id,
                agent_id:% = identity.agent_id;
                "failed to verify generation ownership for workspace steering"
            );
            WorkspaceError::Response(Box::new(service_unavailable()))
        })?;
    if !owned {
        return Err(WorkspaceError::Response(Box::new(forbidden_json(
            "generation not owned by principal",
        ))));
    }
    let deps = state
        .deps
        .steering
        .as_ref()
        .ok_or_else(|| WorkspaceError::Response(Box::new(service_unavailable())))?;
    let steering_id = req
        .steering_id
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let entry = validate_steering_body(
        &json!({ "steeringId": steering_id, "text": req.text }),
        deps.knobs.max_text_bytes,
    )
    .map_err(WorkspaceError::BadRequest)?;
    match tessera_store::steering::append(
        &mut deps.redis.clone(),
        &deps.keys,
        &generation_id,
        &entry,
        &deps.knobs,
    )
    .await
    {
        Ok(AppendOutcome::Accepted | AppendOutcome::Duplicate) => Ok((
            StatusCode::OK,
            Json(json!({ "accepted": true, "generationId": generation_id })),
        )
            .into_response()),
        Ok(AppendOutcome::Settled) => Err(WorkspaceError::Conflict(
            "generation already settled".into(),
        )),
        Ok(AppendOutcome::Overflow) => Ok((
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": "steering cap exceeded" })),
        )
            .into_response()),
        Err(error) => {
            log::warn!(
                error:%,
                generation_id,
                agent_id:% = identity.agent_id;
                "failed to append workspace steering entry"
            );
            Err(WorkspaceError::Response(Box::new(service_unavailable())))
        }
    }
}

async fn list_tasks<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let identity = authorize(&state, &headers, WorkspaceScope::Tasks).await?;
    let Some((lister, max)) = &state.deps.tasks else {
        return Ok((StatusCode::OK, Json(json!({ "tasks": [] }))).into_response());
    };
    let mut items = lister
        .list_live(identity.agent_id.clone())
        .await
        .map_err(|error| {
            log::warn!(error:%, agent_id:% = identity.agent_id; "failed to list workspace tasks");
            WorkspaceError::Response(Box::new(service_unavailable()))
        })?;
    items.truncate(*max);
    Ok((StatusCode::OK, Json(json!({ "tasks": items }))).into_response())
}

// ---------------------------------------------------------------------------
// Routines CRUD + Manual Trigger + Background Scheduler
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateRoutineRequest {
    name: String,
    bot_id: String,
    thread_id: String,
    prompt: String,
    interval_secs: u64,
    #[serde(default)]
    enabled: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateRoutineRequest {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    bot_id: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    prompt: Option<String>,
    #[serde(default)]
    interval_secs: Option<u64>,
    #[serde(default)]
    enabled: Option<bool>,
}

async fn list_routines<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Read).await?;
    let routines = ws.workspace.list_routines(&identity.agent_id).await?;
    Ok((StatusCode::OK, Json(json!({ "routines": routines }))).into_response())
}

async fn create_routine<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
    Json(req): Json<CreateRoutineRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let name = require_non_empty(&req.name, "name must not be empty")?;
    let prompt = require_non_empty(&req.prompt, "prompt must not be empty")?;
    let interval_secs = validate_routine_interval(req.interval_secs, ws.routine_min_interval_secs)
        .map_err(WorkspaceError::BadRequest)?;
    ws.workspace
        .get_bot(&identity.agent_id, &req.bot_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("bot not found".into()))?;
    ws.workspace
        .get_thread(&identity.agent_id, &req.thread_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("thread not found".into()))?;

    let now = now_ms();
    let routine = RoutineRecord {
        routine_id: format!("rt-{}", uuid::Uuid::new_v4().simple()),
        name: name.to_owned(),
        bot_id: req.bot_id,
        thread_id: req.thread_id,
        prompt: prompt.to_owned(),
        interval_secs,
        enabled: req.enabled.unwrap_or(true),
        next_run_at_ms: now.saturating_add(interval_secs.saturating_mul(1000)),
        last_run_at_ms: None,
        last_generation_id: None,
        created_at_ms: now,
        updated_at_ms: now,
    };
    ws.workspace
        .put_routine(&identity.agent_id, &routine)
        .await?;
    ws.record_routine_target(&identity.agent_id, &routine.routine_id, &identity);
    Ok((StatusCode::CREATED, Json(json!({ "routine": routine }))).into_response())
}

async fn update_routine<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(routine_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<UpdateRoutineRequest>,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let mut routine = ws
        .workspace
        .get_routine(&identity.agent_id, &routine_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("routine not found".into()))?;

    if let Some(name) = req.name {
        routine.name = require_non_empty(&name, "name must not be empty")?.to_owned();
    }
    if let Some(prompt) = req.prompt {
        routine.prompt = require_non_empty(&prompt, "prompt must not be empty")?.to_owned();
    }
    if let Some(bot_id) = req.bot_id {
        ws.workspace
            .get_bot(&identity.agent_id, &bot_id)
            .await?
            .ok_or_else(|| WorkspaceError::NotFound("bot not found".into()))?;
        routine.bot_id = bot_id;
    }
    if let Some(thread_id) = req.thread_id {
        ws.workspace
            .get_thread(&identity.agent_id, &thread_id)
            .await?
            .ok_or_else(|| WorkspaceError::NotFound("thread not found".into()))?;
        routine.thread_id = thread_id;
    }
    let now = now_ms();
    let mut reset_next = false;
    if let Some(interval_secs) = req.interval_secs {
        let v = validate_routine_interval(interval_secs, ws.routine_min_interval_secs)
            .map_err(WorkspaceError::BadRequest)?;
        if v != routine.interval_secs {
            routine.interval_secs = v;
            reset_next = true;
        }
    }
    if let Some(enabled) = req.enabled {
        if enabled && !routine.enabled {
            reset_next = true;
        }
        routine.enabled = enabled;
    }
    if reset_next {
        routine.next_run_at_ms = now.saturating_add(routine.interval_secs.saturating_mul(1000));
    }
    routine.updated_at_ms = now;
    ws.workspace
        .put_routine(&identity.agent_id, &routine)
        .await?;
    ws.record_routine_target(&identity.agent_id, &routine.routine_id, &identity);
    Ok((StatusCode::OK, Json(json!({ "routine": routine }))).into_response())
}

async fn delete_routine<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(routine_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    ws.workspace
        .get_routine(&identity.agent_id, &routine_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("routine not found".into()))?;
    ws.workspace
        .delete_routine(&identity.agent_id, &routine_id)
        .await?;
    ws.remove_routine_target(&identity.agent_id, &routine_id);
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn run_routine_now<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(routine_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, WorkspaceError> {
    let (identity, ws) = authorize_workspace(&state, &headers, WorkspaceScope::Write).await?;
    let ws = ws.clone();
    let mut routine = ws
        .workspace
        .get_routine(&identity.agent_id, &routine_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("routine not found".into()))?;
    let bot = ws
        .workspace
        .get_bot(&identity.agent_id, &routine.bot_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("routine bot not found".into()))?;
    let thread = ws
        .workspace
        .get_thread(&identity.agent_id, &routine.thread_id)
        .await?
        .ok_or_else(|| WorkspaceError::NotFound("routine thread not found".into()))?;

    let mut participants = Vec::new();
    for id in &thread.participant_bot_ids {
        if let Ok(Some(b)) = ws.workspace.get_bot(&identity.agent_id, id).await {
            participants.push(b);
        }
    }
    if !participants.iter().any(|b| b.bot_id == bot.bot_id) {
        participants.push(bot.clone());
    }

    let now = now_ms();
    let tick_bucket = routine_tick_bucket(now, routine.interval_secs);
    let generation_id = routine_generation_id(&routine.routine_id, tick_bucket);

    let ok = dispatch_bot_turn(
        Arc::clone(&state),
        ws.clone(),
        DispatchRequest {
            agent_id: &identity.agent_id,
            agent_name: identity.agent_name.as_deref(),
            sub: &identity.principal.sub,
            client_id: &identity.principal.client_id,
            thread: &thread,
            participants: &participants,
            bot: &bot,
            prompt: &routine.prompt,
            display_prompt: &routine.prompt,
            generation_id: generation_id.clone(),
            root_generation_id: generation_id.clone(),
            parent_generation_id: None,
            hop: 0,
            report_plan: true,
            allow_agent_prompt_setup: false,
            override_service: None,
            override_model: None,
            override_effort: None,
        },
    )
    .await?;

    routine.last_run_at_ms = Some(now);
    routine.last_generation_id = Some(generation_id.clone());
    routine.updated_at_ms = now;
    let _ = ws.workspace.put_routine(&identity.agent_id, &routine).await;
    ws.record_routine_target(&identity.agent_id, &routine.routine_id, &identity);

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "generationId": ok.generation_id,
            "threadId": routine.thread_id,
            "outletId": ok.outlet_id,
            "eventsUrl": "/v1/events",
            "duplicate": ok.duplicate,
        })),
    )
        .into_response())
}

/// Runs a single scheduler pass over due routines, CAS-advancing each tick
/// before dispatching so only one gateway replica wins per tick.
pub(crate) async fn run_due_routines_once<I: Inlet>(
    state: &Arc<AppState<I>>,
    ws: &WorkspaceDeps,
) -> usize {
    let now = now_ms();
    let due = match ws.workspace.list_due_routines(now).await {
        Ok(items) => items,
        Err(err) => {
            log::warn!(error:% = err; "routine scheduler failed to list due routines");
            return 0;
        }
    };
    let mut dispatched = 0usize;
    for (agent_id, routine) in due {
        let tick_bucket = routine_tick_bucket(now, routine.interval_secs);
        let generation_id = routine_generation_id(&routine.routine_id, tick_bucket);
        let new_next = now.saturating_add(routine.interval_secs.max(1).saturating_mul(1000));

        // CAS-advance FIRST so concurrent replicas never double-dispatch a tick.
        match ws
            .workspace
            .advance_routine_tick(
                &agent_id,
                &routine.routine_id,
                routine.next_run_at_ms,
                new_next,
                now,
                &generation_id,
            )
            .await
        {
            Ok(true) => {}
            Ok(false) => continue,
            Err(err) => {
                log::warn!(error:% = err, routine_id:% = routine.routine_id; "routine CAS advance failed");
                continue;
            }
        }

        let Some(bot) = ws
            .workspace
            .get_bot(&agent_id, &routine.bot_id)
            .await
            .ok()
            .flatten()
        else {
            log::debug!(agent_id:% = agent_id, routine_id:% = routine.routine_id; "routine bot missing; skipped");
            continue;
        };
        let Some(thread) = ws
            .workspace
            .get_thread(&agent_id, &routine.thread_id)
            .await
            .ok()
            .flatten()
        else {
            log::debug!(agent_id:% = agent_id, routine_id:% = routine.routine_id; "routine thread missing; skipped");
            continue;
        };

        let mut participants = Vec::new();
        for id in &thread.participant_bot_ids {
            if let Ok(Some(b)) = ws.workspace.get_bot(&agent_id, id).await {
                participants.push(b);
            }
        }
        if !participants.iter().any(|b| b.bot_id == bot.bot_id) {
            participants.push(bot.clone());
        }

        let target = ws.lookup_routine_target(&agent_id, &routine.routine_id);
        match dispatch_bot_turn(
            Arc::clone(state),
            ws.clone(),
            DispatchRequest {
                agent_id: &agent_id,
                agent_name: target.agent_name.as_deref(),
                sub: &target.sub,
                client_id: &target.client_id,
                thread: &thread,
                participants: &participants,
                bot: &bot,
                prompt: &routine.prompt,
                display_prompt: &routine.prompt,
                generation_id: generation_id.clone(),
                root_generation_id: generation_id,
                parent_generation_id: None,
                hop: 0,
                report_plan: true,
                allow_agent_prompt_setup: false,
                override_service: None,
                override_model: None,
                override_effort: None,
            },
        )
        .await
        {
            Ok(_) => dispatched += 1,
            Err(resp) => {
                log::warn!(
                    status:% = resp.status(),
                    agent_id:% = agent_id,
                    routine_id:% = routine.routine_id;
                    "scheduled routine dispatch failed"
                );
            }
        }
    }
    dispatched
}

/// Spawns the periodic background routine scheduler, cancelled cleanly on `shutdown`.
pub(crate) fn spawn_routine_scheduler<I: Inlet>(
    state: Arc<AppState<I>>,
    ws: WorkspaceDeps,
    shutdown: CancellationToken,
) {
    let interval_ms = ws.routine_poll_interval_ms.max(100);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                _ = ticker.tick() => {
                    let count = run_due_routines_once(&state, &ws).await;
                    if count > 0 {
                        log::debug!(dispatched = count; "routine scheduler fired due routines");
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_bot(id: &str, handle: &str, name: &str, role: &str) -> BotRecord {
        BotRecord {
            bot_id: id.to_owned(),
            handle: handle.to_owned(),
            name: name.to_owned(),
            role: role.to_owned(),
            service: None,
            model: None,
            effort: None,
            skills: Vec::new(),
            avatar_color: "#f59e0b".to_owned(),
            created_at_ms: 1,
            updated_at_ms: 1,
        }
    }

    fn test_thread(kind: ThreadKind, participant_bot_ids: Vec<&str>) -> ThreadRecord {
        ThreadRecord {
            thread_id: "t-1".to_owned(),
            title: "Main".to_owned(),
            kind,
            participant_bot_ids: participant_bot_ids.into_iter().map(str::to_owned).collect(),
            max_handoff_hops: 3,
            created_at_ms: 1,
            updated_at_ms: 1,
            last_message_at_ms: None,
            last_preview: None,
        }
    }

    #[test]
    fn build_bot_system_message_keeps_identity_role_and_group_roster() {
        let chief = test_bot("b1", "chief", "Chief of Staff", "Coordinator");
        let builder = test_bot("b2", "builder", "Systems Builder", "Architecture");
        let direct = test_thread(ThreadKind::Direct, vec!["b1"]);
        let group = test_thread(ThreadKind::Group, vec!["b1", "b2"]);

        let direct_msg = build_bot_system_message(&chief, &direct, std::slice::from_ref(&chief));
        assert_eq!(
            direct_msg,
            "You are Chief of Staff (@chief).\n\nRole: Coordinator."
        );

        let group_msg = build_bot_system_message(&chief, &group, &[chief.clone(), builder]);
        assert!(group_msg.starts_with("You are Chief of Staff (@chief).\n\nRole: Coordinator."));
        assert!(
            group_msg
                .contains("Group thread teammates: @builder (Systems Builder — Architecture).")
        );
    }
}
