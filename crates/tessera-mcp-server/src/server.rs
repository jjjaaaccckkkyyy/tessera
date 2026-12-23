//! Inbound MCP Streamable HTTP (`POST`/`GET`/`DELETE /mcp`) + canonical per-agent SSE routes.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use crate::config::InferenceAdmission;
use crate::intake::{Inlet, InletOutcome, Owners, Push};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post};
use chrono::Utc;
use redis::aio::ConnectionManager;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_auth::{
    JwtVerifier, PUBLIC_SCOPES, VerifiedIdentity, protected_resource_metadata_router,
    www_authenticate_header,
};
use tessera_core::effort::Effort;
use tessera_core::envelope::{
    AgentIdentity, InferenceSettingsDefaults, PrepareEnvelopeInput, incompatible_effort_for,
    missing_enabled_provider, prepare_envelope, resolve_route_settings,
};
use tessera_store::steering::{AppendOutcome, SteeringDeps, validate_steering_body};
use tessera_store::task::TaskLister;
use tessera_transport::{LiveSignal, Streams};
use tokio_util::sync::CancellationToken;

use crate::session::{McpSession, SessionRegistry};
use crate::workspace::{WorkspaceDeps, spawn_routine_scheduler, workspace_routes};

pub const SUPPORTED_MCP_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26"];
const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(60);
const CORS_ALLOW_METHODS: &str = "GET, POST, PATCH, DELETE, OPTIONS";
const CORS_ALLOW_HEADERS: &str = "authorization, x-id-token, content-type, last-event-id, mcp-session-id, mcp-protocol-version, x-request-id";
const CORS_EXPOSE_HEADERS: &str = "x-outlet-id, mcp-session-id";

pub struct McpServerDeps<I> {
    pub public_url: String,
    pub oauth_issuer_url: String,
    pub allowed_origins: Vec<String>,
    pub verifier: JwtVerifier,
    pub owners: Owners,
    pub streams: Streams,
    pub inlet: I,
    pub inference: InferenceAdmission,
    pub tasks: Option<(Arc<dyn TaskLister>, usize)>,
    pub steering: Option<SteeringDeps>,
    pub readiness: Option<ConnectionManager>,
    pub shutdown: CancellationToken,
}

pub(crate) struct AppState<I> {
    pub(crate) deps: McpServerDeps<I>,
    pub(crate) workspace: Option<WorkspaceDeps>,
    sessions: SessionRegistry,
}

#[derive(Deserialize)]
struct JsonRpcRequest {
    jsonrpc: String,
    #[serde(default)]
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

/// Builds the standalone MCP + SSE gateway router including RFC 9728 protected-resource
/// metadata (`/.well-known/oauth-protected-resource`), `/healthz`, and `/readyz`.
pub fn build_router<I: Inlet>(deps: McpServerDeps<I>) -> Router {
    build_router_inner(deps, None, false)
}

/// Builds the MCP + SSE + Workspace (`/v1/workspace/*`) gateway router.
/// Does not spawn the background routine ticker (use
/// [`build_router_with_workspace_and_scheduler`] in production servers).
pub fn build_router_with_workspace<I: Inlet>(
    deps: McpServerDeps<I>,
    workspace: WorkspaceDeps,
) -> Router {
    build_router_inner(deps, Some(workspace), false)
}

/// Builds the MCP + SSE + Workspace gateway router and starts the background
/// routine tick scheduler cancelled on `deps.shutdown`.
pub fn build_router_with_workspace_and_scheduler<I: Inlet>(
    deps: McpServerDeps<I>,
    workspace: WorkspaceDeps,
) -> Router {
    build_router_inner(deps, Some(workspace), true)
}

fn build_router_inner<I: Inlet>(
    deps: McpServerDeps<I>,
    workspace: Option<WorkspaceDeps>,
    start_scheduler: bool,
) -> Router {
    let scopes = PUBLIC_SCOPES.iter().map(|s| (*s).to_owned()).collect();
    let prm_router = protected_resource_metadata_router(
        deps.public_url.clone(),
        vec![deps.oauth_issuer_url.clone()],
        scopes,
    );
    let readiness = deps.readiness.clone();
    let allowed_origins = Arc::new(deps.allowed_origins.clone());
    let shutdown = deps.shutdown.clone();
    let state = Arc::new(AppState {
        deps,
        workspace: workspace.clone(),
        sessions: SessionRegistry::default(),
    });
    if start_scheduler && let Some(ws) = workspace {
        spawn_routine_scheduler(Arc::clone(&state), ws, shutdown);
    }
    let router = Router::new()
        .route(
            "/mcp",
            post(mcp_post::<I>)
                .get(mcp_get::<I>)
                .delete(mcp_delete::<I>),
        )
        .route("/v1/events", get(canonical_events::<I>))
        .route("/v1/outlets/{outlet_id}/events", get(outlet_events::<I>));
    let router = if state.workspace.is_some() {
        router.merge(workspace_routes::<I>())
    } else {
        router
    };
    router
        .with_state(state)
        .route("/healthz", get(healthz))
        .route(
            "/readyz",
            get(move || {
                let readiness = readiness.clone();
                async move { readyz_with(readiness).await }
            }),
        )
        .merge(prm_router)
        .layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let allowed_origins = Arc::clone(&allowed_origins);
                async move { cors_layer(request, next, &allowed_origins).await }
            },
        ))
        .layer(axum::middleware::from_fn(http_request_span))
}

fn origin_allowed(allowed_origins: &[String], origin_str: &str) -> Option<String> {
    let normalized = origin_str.trim().trim_end_matches('/');
    if normalized.is_empty() || normalized == "*" {
        return None;
    }
    if allowed_origins.iter().any(|o| o == normalized) {
        return Some(normalized.to_owned());
    }
    if let Ok(parsed) = url::Url::parse(normalized)
        && matches!(parsed.scheme(), "http" | "https")
        && matches!(parsed.host_str(), Some("localhost" | "127.0.0.1"))
    {
        return Some(normalized.to_owned());
    }
    None
}

async fn cors_layer(
    request: axum::extract::Request,
    next: axum::middleware::Next,
    allowed_origins: &[String],
) -> Response {
    let origin_header = request.headers().get(header::ORIGIN).cloned();
    let allowed = match &origin_header {
        None => None,
        Some(raw) => raw
            .to_str()
            .ok()
            .and_then(|s| origin_allowed(allowed_origins, s)),
    };

    if request.method() == Method::OPTIONS {
        return match (origin_header, allowed) {
            (Some(_), Some(origin)) => {
                let mut resp = StatusCode::NO_CONTENT.into_response();
                let headers = resp.headers_mut();
                if let Ok(hv) = HeaderValue::from_str(&origin) {
                    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, hv);
                }
                headers.insert(
                    header::ACCESS_CONTROL_ALLOW_METHODS,
                    HeaderValue::from_static(CORS_ALLOW_METHODS),
                );
                headers.insert(
                    header::ACCESS_CONTROL_ALLOW_HEADERS,
                    HeaderValue::from_static(CORS_ALLOW_HEADERS),
                );
                headers.insert(
                    header::ACCESS_CONTROL_EXPOSE_HEADERS,
                    HeaderValue::from_static(CORS_EXPOSE_HEADERS),
                );
                headers.insert(header::VARY, HeaderValue::from_static("Origin"));
                resp
            }
            (None, _) => {
                let mut resp = StatusCode::NO_CONTENT.into_response();
                resp.headers_mut()
                    .insert(header::VARY, HeaderValue::from_static("Origin"));
                resp
            }
            (Some(_), None) => {
                let mut resp = forbidden_json("origin not allowed");
                resp.headers_mut()
                    .insert(header::VARY, HeaderValue::from_static("Origin"));
                resp
            }
        };
    }

    let mut resp = next.run(request).await;
    let headers = resp.headers_mut();
    headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    if let Some(origin) = allowed
        && let Ok(hv) = HeaderValue::from_str(&origin)
    {
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, hv);
        headers.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static(CORS_EXPOSE_HEADERS),
        );
    }
    resp
}

async fn http_request_span(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let request_id = request
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_graphic()))
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string()[..12].to_owned());
    let method = request.method().to_string();
    let path = request.uri().path().to_owned();
    tessera_core::log_context::with_fields(
        [
            ("request_id", request_id),
            ("method", method),
            ("path", path),
        ],
        next.run(request),
    )
    .await
}

async fn healthz() -> Response {
    (StatusCode::OK, Json(json!({"status": "ok"}))).into_response()
}

async fn readyz_with(readiness: Option<ConnectionManager>) -> Response {
    let Some(mut con) = readiness else {
        return (StatusCode::OK, Json(json!({"status": "ready"}))).into_response();
    };
    match redis::cmd("PING").query_async::<String>(&mut con).await {
        Ok(_) => (StatusCode::OK, Json(json!({"status": "ready"}))).into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "unavailable"})),
        )
            .into_response(),
    }
}

pub(crate) fn check_origin<I>(
    state: &AppState<I>,
    headers: &HeaderMap,
) -> Result<(), Box<Response>> {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return Ok(());
    };
    let Ok(origin_str) = origin.to_str() else {
        return Err(Box::new(forbidden_json("invalid origin")));
    };
    if origin_allowed(&state.deps.allowed_origins, origin_str).is_some() {
        return Ok(());
    }
    let normalized = origin_str.trim().trim_end_matches('/');
    log::debug!(origin = normalized; "mcp origin rejected");
    Err(Box::new(forbidden_json("origin not allowed")))
}

fn check_protocol_version(headers: &HeaderMap) -> Result<&'static str, Box<Response>> {
    let Some(raw) = headers.get("mcp-protocol-version") else {
        return Ok(SUPPORTED_MCP_VERSIONS[0]);
    };
    let Ok(val) = raw.to_str() else {
        return Err(Box::new(bad_request_json(
            "invalid MCP-Protocol-Version header",
        )));
    };
    SUPPORTED_MCP_VERSIONS
        .iter()
        .copied()
        .find(|v| *v == val.trim())
        .ok_or_else(|| {
            log::debug!(version = val.trim(); "mcp protocol version rejected");
            Box::new(bad_request_json("unsupported MCP-Protocol-Version"))
        })
}

pub(crate) async fn authenticate<I>(
    state: &AppState<I>,
    headers: &HeaderMap,
) -> Result<VerifiedIdentity, Box<Response>> {
    check_origin(state, headers)?;
    if let Some(identity) = state.deps.verifier.authenticate_identity(headers).await {
        log::debug!(
            subject:% = identity.principal.sub,
            client_id:% = identity.principal.client_id,
            agent_id:% = identity.agent_id;
            "mcp request authenticated"
        );
        return Ok(identity);
    }
    log::debug!("mcp request unauthorized");
    let metadata_url = format!(
        "{}/.well-known/oauth-protected-resource",
        state.deps.public_url
    );
    let mut resp = (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": "unauthorized"})),
    )
        .into_response();
    resp.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        www_authenticate_header(&metadata_url),
    );
    resp.headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    Err(Box::new(resp))
}

fn accepts_sse(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| {
            v.split(',').any(|part| {
                part.trim()
                    .to_ascii_lowercase()
                    .starts_with("text/event-stream")
            })
        })
}

fn parse_last_event_seq(headers: &HeaderMap) -> u64 {
    headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn parse_stream_cursor(headers: &HeaderMap) -> Result<String, Box<Response>> {
    let mut ids = headers.get_all("last-event-id").iter();
    let Some(raw) = ids.next() else {
        return Ok("0-0".to_owned());
    };
    let Ok(raw) = raw.to_str() else {
        return Err(Box::new(bad_request_json("invalid Last-Event-ID")));
    };
    let Some((ms, seq)) = raw.split_once('-') else {
        return Err(Box::new(bad_request_json("invalid Last-Event-ID")));
    };
    if ids.next().is_some()
        || [ms, seq]
            .iter()
            .any(|v| v.parse::<u64>().ok().is_none_or(|n| n.to_string() != *v))
    {
        return Err(Box::new(bad_request_json("invalid Last-Event-ID")));
    }
    Ok(raw.to_owned())
}

fn remaining_until_expiry(expires_epoch_secs: u64) -> Duration {
    let now_ms = Utc::now().timestamp_millis();
    let exp_ms = i128::from(expires_epoch_secs) * 1000;
    let remaining_ms = exp_ms - i128::from(now_ms);
    if remaining_ms <= 0 {
        Duration::ZERO
    } else {
        Duration::from_millis(remaining_ms.min(i128::from(u64::MAX)) as u64)
    }
}

async fn wait_for_expiry(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(ts) => tokio::time::sleep_until(ts).await,
        None => std::future::pending::<()>().await,
    }
}

fn is_expired(expires_epoch_secs: u64) -> bool {
    Utc::now().timestamp() as u64 >= expires_epoch_secs
}

pub(crate) fn event_generation_id(payload: &Value) -> Option<&str> {
    payload.get("generationId").and_then(Value::as_str)
}

async fn mcp_post<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(id) => id,
        Err(resp) => return *resp,
    };
    let negotiated_header_version = match check_protocol_version(&headers) {
        Ok(v) => v,
        Err(resp) => return *resp,
    };
    let req = match serde_json::from_slice::<JsonRpcRequest>(&body) {
        Ok(r) if r.jsonrpc == "2.0" => r,
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(rpc_error(
                    Value::Null,
                    -32600,
                    "Invalid JSON-RPC 2.0 request",
                )),
            )
                .into_response();
        }
    };

    log::debug!(
        subject:% = identity.principal.sub,
        client_id:% = identity.principal.client_id,
        agent_id:% = identity.agent_id,
        method:% = req.method;
        "mcp json-rpc dispatch"
    );
    if req.method == "initialize" {
        let asked = req
            .params
            .get("protocolVersion")
            .and_then(Value::as_str)
            .and_then(|v| SUPPORTED_MCP_VERSIONS.iter().copied().find(|s| *s == v))
            .unwrap_or(negotiated_header_version);
        let session = state.sessions.create(
            &identity.principal.sub,
            &identity.principal.client_id,
            asked,
        );
        let id = req.id.unwrap_or(Value::Null);
        let body = rpc_result(
            id,
            json!({
                "protocolVersion": asked,
                "capabilities": {
                    "tools": { "listChanged": false },
                    "resources": { "subscribe": true, "listChanged": false },
                    "logging": {}
                },
                "serverInfo": {
                    "name": "tessera-mcp-server",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        );
        let mut resp = (StatusCode::OK, Json(body)).into_response();
        if let Ok(hv) = HeaderValue::from_str(&session.id) {
            resp.headers_mut()
                .insert(HeaderName::from_static("mcp-session-id"), hv);
        }
        resp.headers_mut().insert(
            HeaderName::from_static("mcp-protocol-version"),
            HeaderValue::from_static(asked),
        );
        return resp;
    }

    // Optional session binding: if `Mcp-Session-Id` is sent, enforce strict owner binding.
    let session = if let Some(raw_sid) = headers.get("mcp-session-id").and_then(|v| v.to_str().ok())
    {
        match state.sessions.get_owned(
            raw_sid,
            &identity.principal.sub,
            &identity.principal.client_id,
        ) {
            Ok(Some(s)) => Some(s),
            Ok(None) => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({"error": "unknown session"})),
                )
                    .into_response();
            }
            Err(_) => return forbidden_json("session belongs to another principal"),
        }
    } else {
        None
    };

    if req.method == "notifications/initialized" || req.id.is_none() {
        return StatusCode::ACCEPTED.into_response();
    }

    let id = req.id.unwrap_or(Value::Null);
    match req.method.as_str() {
        "ping" => (StatusCode::OK, Json(rpc_result(id, json!({})))).into_response(),
        "tools/list" => {
            (StatusCode::OK, Json(rpc_result(id, tools_list_payload()))).into_response()
        }
        "resources/list" => {
            let resources: Vec<Value> = session
                .as_ref()
                .map(|s| {
                    s.list_outlets()
                        .into_iter()
                        .map(|(agent_id, outlet_id)| {
                            json!({
                                "uri": format!("tessera://outlets/{outlet_id}"),
                                "name": format!("Agent {agent_id} SSE stream"),
                                "mimeType": "application/json",
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            (
                StatusCode::OK,
                Json(rpc_result(id, json!({ "resources": resources }))),
            )
                .into_response()
        }
        "resources/read" => handle_resource_read(&state, &identity, id, &req.params).await,
        "tools/call" => {
            let wants_sse = accepts_sse(&headers);
            handle_tool_call(&state, &identity, session, id, &req.params, wants_sse).await
        }
        _ => (
            StatusCode::OK,
            Json(rpc_error(id, -32601, "Method not found")),
        )
            .into_response(),
    }
}

async fn mcp_get<I: Inlet>(State(state): State<Arc<AppState<I>>>, headers: HeaderMap) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(id) => id,
        Err(resp) => return *resp,
    };
    let Some(raw_sid) = headers.get("mcp-session-id").and_then(|v| v.to_str().ok()) else {
        return bad_request_json("Mcp-Session-Id header is required for GET /mcp");
    };
    let session = match state.sessions.get_owned(
        raw_sid,
        &identity.principal.sub,
        &identity.principal.client_id,
    ) {
        Ok(Some(s)) => s,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error": "unknown session"})),
            )
                .into_response();
        }
        Err(_) => return forbidden_json("session belongs to another principal"),
    };

    let after_seq = parse_last_event_seq(&headers);
    let mut rx = session.subscribe();
    let replay = session.replay_after(after_seq);
    let shutdown = state.deps.shutdown.clone();
    let expires = identity.effective_exp();
    let expiry_deadline = tokio::time::Instant::now().checked_add(remaining_until_expiry(expires));

    let stream = async_stream::stream! {
        let mut last_seq = after_seq;
        for frame in replay {
            if shutdown.is_cancelled() || is_expired(expires) {
                return;
            }
            last_seq = frame.seq;
            yield Ok::<_, Infallible>(
                Event::default()
                    .id(frame.seq.to_string())
                    .event("message")
                    .data(frame.payload.to_string()),
            );
        }
        loop {
            if shutdown.is_cancelled() || is_expired(expires) {
                break;
            }
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = wait_for_expiry(expiry_deadline) => break,
                res = rx.recv() => match res {
                    Ok(frame) if frame.seq > last_seq => {
                        last_seq = frame.seq;
                        yield Ok::<_, Infallible>(
                            Event::default()
                                .id(frame.seq.to_string())
                                .event("message")
                                .data(frame.payload.to_string()),
                        );
                    }
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        for frame in session.replay_after(last_seq) {
                            last_seq = frame.seq;
                            yield Ok::<_, Infallible>(
                                Event::default()
                                    .id(frame.seq.to_string())
                                    .event("message")
                                    .data(frame.payload.to_string()),
                            );
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    };

    (
        [
            ("x-accel-buffering", "no"),
            ("cache-control", "private, no-store"),
        ],
        Sse::new(stream).keep_alive(KeepAlive::default()),
    )
        .into_response()
}

async fn mcp_delete<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(id) => id,
        Err(resp) => return *resp,
    };
    let Some(raw_sid) = headers.get("mcp-session-id").and_then(|v| v.to_str().ok()) else {
        return bad_request_json("Mcp-Session-Id header is required");
    };
    match state.sessions.remove_owned(
        raw_sid,
        &identity.principal.sub,
        &identity.principal.client_id,
    ) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "unknown session"})),
        )
            .into_response(),
        Err(_) => forbidden_json("session belongs to another principal"),
    }
}

/// Canonical per-agent SSE endpoint: resolves/refreshes the owner's stable
/// `Streams::ensure_for_agent` outlet and streams deltas, `plan`, and `reply`
/// events across generations, closing cleanly at `min(access_token.exp, id_token.exp)`.
async fn canonical_events<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(id) => id,
        Err(resp) => return *resp,
    };
    if !identity.principal.has_scope("outlets:read") {
        return forbidden_json("missing scope outlets:read");
    }
    let after = match parse_stream_cursor(&headers) {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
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
            log::warn!(
                error:%,
                agent_id:% = identity.agent_id;
                "failed to ensure canonical outlet stream"
            );
            return service_unavailable();
        }
    };
    let mut resp = stream_outlet_sse(
        state.deps.streams.clone(),
        outlet_id.clone(),
        after,
        identity.effective_exp(),
        state.deps.shutdown.clone(),
    )
    .await;
    if let Ok(hv) = HeaderValue::from_str(&outlet_id) {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-outlet-id"), hv);
    }
    resp
}

async fn outlet_events<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(outlet_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(id) => id,
        Err(resp) => return *resp,
    };
    if !identity.principal.has_scope("outlets:read") {
        return forbidden_json("missing scope outlets:read");
    }
    let after = match parse_stream_cursor(&headers) {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
    match state
        .deps
        .streams
        .agent(
            &outlet_id,
            &identity.principal.sub,
            &identity.principal.client_id,
        )
        .await
    {
        Ok(Some(registered_agent)) if registered_agent == identity.agent_id => {}
        Ok(Some(_)) | Ok(None) => return forbidden_json("outlet not owned by principal"),
        Err(error) => {
            log::warn!(
                error:%,
                outlet_id:% = outlet_id,
                agent_id:% = identity.agent_id;
                "failed to check outlet ownership"
            );
            return service_unavailable();
        }
    }
    stream_outlet_sse(
        state.deps.streams.clone(),
        outlet_id,
        after,
        identity.effective_exp(),
        state.deps.shutdown.clone(),
    )
    .await
}

pub(crate) async fn subscribe_or_fallback(
    streams: &Streams,
    outlet_id: &str,
) -> tessera_transport::LiveSubscription {
    match streams.subscribe(outlet_id).await {
        Ok(sub) => sub,
        Err(error) => {
            log::warn!(
                error:%,
                outlet_id;
                "outlet live subscribe failed; falling back to polling"
            );
            tessera_transport::LiveSubscription::none()
        }
    }
}

pub(crate) fn fallback_poll_delay(base_ms: u64, jitter_ms: u64) -> Duration {
    let jitter = if jitter_ms == 0 {
        0
    } else {
        (uuid::Uuid::new_v4().as_u128() as u64) % jitter_ms
    };
    Duration::from_millis(base_ms + jitter)
}

async fn stream_outlet_sse(
    streams: Streams,
    outlet_id: String,
    after: String,
    expires: u64,
    shutdown: CancellationToken,
) -> Response {
    // Subscribe BEFORE reading durable history so zero live signals or fast writes are missed.
    let mut sub = subscribe_or_fallback(&streams, &outlet_id).await;
    let expiry_deadline = tokio::time::Instant::now().checked_add(remaining_until_expiry(expires));
    let events = async_stream::stream! {
        let mut after = after;
        'outer: loop {
            if shutdown.is_cancelled() || is_expired(expires) {
                break;
            }
            loop {
                let Ok(batch) = streams.read(&outlet_id, &after).await else {
                    break 'outer;
                };
                if batch.is_empty() {
                    break;
                }
                for event in batch {
                    after = event.id;
                    yield Ok::<_, Infallible>(
                        Event::default()
                            .id(&after)
                            .event(event.kind)
                            .data(event.payload.to_string()),
                    );
                }
            }
            loop {
                if shutdown.is_cancelled() || is_expired(expires) {
                    break 'outer;
                }
                if sub.is_live() {
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => break 'outer,
                        () = wait_for_expiry(expiry_deadline) => break 'outer,
                        sig = sub.recv() => match sig {
                            Some(LiveSignal::DurableWake { .. }) | None => break,
                            Some(LiveSignal::Delta { generation_id, kind, text }) => {
                                yield Ok::<_, Infallible>(
                                    Event::default()
                                        .event(kind)
                                        .data(json!({"generationId": generation_id, "text": text}).to_string()),
                                );
                            }
                        },
                    }
                } else {
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => break 'outer,
                        () = wait_for_expiry(expiry_deadline) => break 'outer,
                        _ = tokio::time::sleep(fallback_poll_delay(250, 50)) => break,
                    }
                }
            }
        }
    };
    (
        [
            ("x-accel-buffering", "no"),
            ("cache-control", "private, no-store"),
        ],
        Sse::new(events).keep_alive(KeepAlive::default()),
    )
        .into_response()
}

async fn handle_resource_read<I: Inlet>(
    state: &AppState<I>,
    identity: &VerifiedIdentity,
    id: Value,
    params: &Value,
) -> Response {
    if !identity.principal.has_scope("outlets:read") {
        return forbidden_json("missing scope outlets:read");
    }
    let Some(uri) = params.get("uri").and_then(Value::as_str) else {
        return (StatusCode::OK, Json(rpc_error(id, -32602, "missing uri"))).into_response();
    };
    let Some(outlet_id) = uri.strip_prefix("tessera://outlets/") else {
        return (
            StatusCode::OK,
            Json(rpc_error(id, -32602, "unsupported resource URI")),
        )
            .into_response();
    };
    match state
        .deps
        .streams
        .agent(
            outlet_id,
            &identity.principal.sub,
            &identity.principal.client_id,
        )
        .await
    {
        Ok(Some(registered_agent)) if registered_agent == identity.agent_id => {}
        Ok(Some(_)) | Ok(None) => return forbidden_json("outlet not owned by principal"),
        Err(error) => {
            log::warn!(
                error:%,
                outlet_id,
                agent_id:% = identity.agent_id;
                "failed to check outlet ownership for resource read"
            );
            return service_unavailable();
        }
    }
    let events = match state.deps.streams.read(outlet_id, "0-0").await {
        Ok(ev) => ev,
        Err(error) => {
            log::warn!(
                error:%,
                outlet_id,
                agent_id:% = identity.agent_id;
                "failed to read outlet stream for resource read"
            );
            return service_unavailable();
        }
    };
    let body = json!({
        "contents": [{
            "uri": uri,
            "mimeType": "application/json",
            "text": serde_json::to_string(&events).unwrap_or_else(|_| "[]".into()),
        }]
    });
    (StatusCode::OK, Json(rpc_result(id, body))).into_response()
}

async fn handle_tool_call<I: Inlet>(
    state: &Arc<AppState<I>>,
    identity: &VerifiedIdentity,
    session: Option<Arc<McpSession>>,
    id: Value,
    params: &Value,
    wants_sse: bool,
) -> Response {
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return (
            StatusCode::OK,
            Json(rpc_error(id, -32602, "missing tool name")),
        )
            .into_response();
    };
    log::debug!(
        subject:% = identity.principal.sub,
        client_id:% = identity.principal.client_id,
        agent_id:% = identity.agent_id,
        tool = name,
        wants_sse;
        "mcp tool call"
    );
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    match name {
        "list_tasks" => {
            if !identity.principal.has_scope("tasks:read") {
                return forbidden_json("missing scope tasks:read");
            }
            if !args.is_object() {
                return tool_error(id, "arguments must be an object");
            }
            if args.get("agentId").is_some() {
                return tool_error(id, "agentId is not accepted; it is derived from X-Id-Token");
            }
            let Some((lister, max)) = &state.deps.tasks else {
                return tool_json_ok(id, json!({ "tasks": [] }));
            };
            match lister.list_live(identity.agent_id.clone()).await {
                Ok(mut items) => {
                    items.truncate(*max);
                    tool_json_ok(id, json!({ "tasks": items }))
                }
                Err(error) => {
                    log::warn!(
                        error:%,
                        agent_id:% = identity.agent_id;
                        "failed to list live tasks"
                    );
                    service_unavailable()
                }
            }
        }
        "steer_generation" => {
            if !identity.principal.has_scope("steering:write") {
                return forbidden_json("missing scope steering:write");
            }
            let Some(obj) = args.as_object() else {
                return tool_error(id, "arguments must be an object");
            };
            if let Some(unknown) = obj
                .keys()
                .find(|k| !matches!(k.as_str(), "generationId" | "text" | "steeringId"))
            {
                return tool_error(id, &format!("(root): Unrecognized key: \"{unknown}\""));
            }
            let Some(generation_id) = args
                .get("generationId")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            else {
                return tool_error(id, "generationId is required");
            };
            let Some(text) = args.get("text").and_then(Value::as_str) else {
                return tool_error(id, "text is required");
            };
            let steering_id = match args.get("steeringId") {
                None => uuid::Uuid::new_v4().to_string(),
                Some(Value::String(s)) => s.clone(),
                Some(_) => return tool_error(id, "steeringId must be a string"),
            };
            match state
                .deps
                .owners
                .owns_generation(
                    &identity.principal.sub,
                    &identity.principal.client_id,
                    generation_id,
                )
                .await
            {
                Ok(true) => {}
                Ok(false) => return forbidden_json("generation not owned by principal"),
                Err(error) => {
                    log::warn!(
                        error:%,
                        generation_id,
                        agent_id:% = identity.agent_id;
                        "failed to verify generation ownership for steering"
                    );
                    return service_unavailable();
                }
            }
            let Some(deps) = &state.deps.steering else {
                log::warn!(
                    generation_id,
                    agent_id:% = identity.agent_id;
                    "steering store is not configured"
                );
                return service_unavailable();
            };
            let entry = match validate_steering_body(
                &json!({"steeringId": steering_id, "text": text}),
                deps.knobs.max_text_bytes,
            ) {
                Ok(e) => e,
                Err(detail) => return tool_error(id, &detail),
            };
            match tessera_store::steering::append(
                &mut deps.redis.clone(),
                &deps.keys,
                generation_id,
                &entry,
                &deps.knobs,
            )
            .await
            {
                Ok(AppendOutcome::Accepted | AppendOutcome::Duplicate) => tool_json_ok(
                    id,
                    json!({ "accepted": true, "generationId": generation_id }),
                ),
                Ok(AppendOutcome::Settled) => tool_error(id, "generation already settled"),
                Ok(AppendOutcome::Overflow) => tool_error(id, "steering cap exceeded"),
                Err(error) => {
                    log::warn!(
                        error:%,
                        generation_id,
                        agent_id:% = identity.agent_id;
                        "failed to append steering entry"
                    );
                    service_unavailable()
                }
            }
        }
        "send_prompt" => handle_send_prompt(state, identity, session, id, &args, wants_sse).await,
        _ => (
            StatusCode::OK,
            Json(rpc_error(id, -32602, &format!("unknown tool: {name}"))),
        )
            .into_response(),
    }
}

fn optional_string(args: &Value, key: &str) -> Result<Option<String>, String> {
    match args.get(key) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(format!("{key} must be a string")),
    }
}

fn optional_bool(args: &Value, key: &str) -> Result<Option<bool>, String> {
    match args.get(key) {
        None => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(format!("{key} must be a boolean")),
    }
}

async fn handle_send_prompt<I: Inlet>(
    state: &Arc<AppState<I>>,
    identity: &VerifiedIdentity,
    session: Option<Arc<McpSession>>,
    id: Value,
    args: &Value,
    wants_sse: bool,
) -> Response {
    if !identity.principal.has_scope("prompts:write") {
        return forbidden_json("missing scope prompts:write");
    }
    if !args.is_object() {
        return tool_error(id, "arguments must be an object");
    }
    if args.get("agentId").is_some() {
        return tool_error(id, "agentId is not accepted; it is derived from X-Id-Token");
    }
    if args.get("agentName").is_some() {
        return tool_error(
            id,
            "agentName is not accepted; it is derived from X-Id-Token",
        );
    }
    let Some(prompt) = args
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    else {
        return tool_error(id, "prompt (non-empty string) is required");
    };

    let generation_id_arg = match optional_string(args, "generationId") {
        Ok(v) => v,
        Err(msg) => return tool_error(id, &msg),
    };
    let session_id = match optional_string(args, "sessionId") {
        Ok(v) => v,
        Err(msg) => return tool_error(id, &msg),
    };
    let interface_id = match optional_string(args, "interfaceId") {
        Ok(v) => v,
        Err(msg) => return tool_error(id, &msg),
    };
    let explicit_outlet_id = match optional_string(args, "outletId") {
        Ok(Some(s)) if s.trim().is_empty() => {
            return tool_error(id, "outletId must be a non-empty string");
        }
        Ok(v) => v,
        Err(msg) => return tool_error(id, &msg),
    };
    let wait_for_reply = match optional_bool(args, "waitForReply") {
        Ok(v) => v.unwrap_or(true),
        Err(msg) => return tool_error(id, &msg),
    };
    let report_plan = match optional_bool(args, "reportPlan") {
        Ok(v) => v,
        Err(msg) => return tool_error(id, &msg),
    };
    let effort = match optional_string(args, "effort") {
        Ok(v) => v,
        Err(msg) => return tool_error(id, &msg),
    };
    let max_output_tokens = match args.get("maxOutputTokens") {
        None => None,
        Some(Value::Number(n)) => match n.as_u64() {
            Some(v) => Some(v),
            None => return tool_error(id, "maxOutputTokens must be a non-negative integer"),
        },
        Some(_) => return tool_error(id, "maxOutputTokens must be a non-negative integer"),
    };
    let temperature = match args.get("temperature") {
        None => None,
        Some(Value::Number(n)) => match n.as_f64() {
            Some(v) => Some(v),
            None => return tool_error(id, "temperature must be a number"),
        },
        Some(_) => return tool_error(id, "temperature must be a number"),
    };
    let inference = args.get("inference").cloned();

    let agent_identity = AgentIdentity {
        agent_id: identity.agent_id.clone(),
        agent_name: identity.agent_name.clone(),
    };
    let input = PrepareEnvelopeInput {
        prompt: prompt.to_owned(),
        generation_id: generation_id_arg,
        session_id,
        interface_id,
        report_plan,
        inference,
        effort,
        max_output_tokens,
        temperature,
        ..PrepareEnvelopeInput::default()
    };
    let mut envelope = match prepare_envelope(
        &agent_identity,
        input,
        &state.deps.inference.default_route,
        Utc::now(),
    ) {
        Ok(env) => env,
        Err(detail) => return tool_error(id, &detail),
    };

    // Enforce fleet provider and effort admission rules before binding ownership or streams.
    let admission = &state.deps.inference;
    let policy = envelope.inference_policy();
    if let Some(missing) = missing_enabled_provider(
        &policy,
        admission.openrouter_enabled,
        admission.isoquant_enabled,
    ) {
        return tool_error(id, &format!("inference: {missing}"));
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
        return tool_error(id, &format!("inference: {issue}"));
    }

    let agent_id = envelope.agent_id().to_owned();
    let generation_id = envelope.generation_id().to_owned();
    let interface_id_final = envelope.interface_id().to_owned();
    let session_id_log = envelope.session_id().to_owned();

    // Resolve explicit owned outlet or idempotent canonical per-agent SSE stream.
    let (outlet_id, events_url) = if let Some(explicit) = explicit_outlet_id {
        match state
            .deps
            .streams
            .authorized(
                &explicit,
                &agent_id,
                &identity.principal.sub,
                &identity.principal.client_id,
            )
            .await
        {
            Ok(true) => {
                let url = format!("/v1/outlets/{explicit}/events");
                (explicit, url)
            }
            Ok(false) => return forbidden_json("outlet not owned by principal"),
            Err(error) => {
                log::warn!(
                    error:%,
                    outlet_id:% = explicit,
                    agent_id:% = agent_id;
                    "failed to verify explicit outlet ownership"
                );
                return service_unavailable();
            }
        }
    } else {
        match state
            .deps
            .streams
            .ensure_for_agent(
                &agent_id,
                &identity.principal.sub,
                &identity.principal.client_id,
            )
            .await
        {
            Ok(oid) => (oid, "/v1/events".to_owned()),
            Err(error) => {
                log::warn!(
                    error:%,
                    agent_id:% = agent_id;
                    "failed to ensure canonical outlet stream"
                );
                return service_unavailable();
            }
        }
    };

    match state
        .deps
        .owners
        .bind_generation(
            &identity.principal.sub,
            &identity.principal.client_id,
            &agent_id,
            &generation_id,
        )
        .await
    {
        Ok(true) => {}
        Ok(false) => return forbidden_json("generationId belongs to another principal"),
        Err(error) => {
            log::warn!(
                error:%,
                generation_id:% = generation_id,
                agent_id:% = agent_id;
                "failed to bind generation ownership"
            );
            return service_unavailable();
        }
    }

    envelope.set_sse_outlet_id(outlet_id.clone());
    if let Some(sess) = &session {
        sess.record_outlet(agent_id.clone(), outlet_id.clone());
    }

    tessera_core::log_context::with_fields(
        [
            ("generation_id", generation_id.clone()),
            ("agent_id", agent_id.clone()),
            ("session_id", session_id_log),
            ("interface_id", interface_id_final.clone()),
            ("outlet_service", "sse".to_owned()),
            ("outlet_id", outlet_id.clone()),
            ("wait_for_reply", wait_for_reply.to_string()),
            ("wants_sse", wants_sse.to_string()),
        ],
        async move {
            // Subscribe BEFORE enqueue so zero live deltas or fast replies are missed.
            let mut sub = subscribe_or_fallback(&state.deps.streams, &outlet_id).await;

            let push = Push {
                generation_id: generation_id.clone(),
                agent_id: agent_id.clone(),
                interface_id: interface_id_final,
                envelope_json: envelope.to_json(),
            };
            let duplicate = match state.deps.inlet.push(push).await {
                InletOutcome::Accepted { .. } => {
                    log::debug!("mcp send_prompt accepted by inlet");
                    false
                }
                InletOutcome::Duplicate => {
                    log::debug!("mcp send_prompt duplicate absorbed by inlet");
                    true
                }
                _ => {
                    log::debug!("mcp send_prompt rejected by inlet");
                    return service_unavailable();
                }
            };

            if !wait_for_reply {
                if let Some(sess) = session {
                    let streams = state.deps.streams.clone();
                    let oid = outlet_id.clone();
                    let gid = generation_id.clone();
                    let shutdown = state.deps.shutdown.clone();
                    tessera_core::log_context::spawn_with_context(async move {
                        forward_outlet_to_session(streams, sub, oid, gid, sess, shutdown).await;
                    });
                }
                return tool_json_ok(
                    id,
                    json!({
                        "accepted": true,
                        "duplicate": duplicate,
                        "agentId": agent_id,
                        "generationId": generation_id,
                        "outletId": outlet_id,
                        "eventsUrl": events_url,
                    }),
                );
            }

            if wants_sse {
                let streams = state.deps.streams.clone();
                let shutdown = state.deps.shutdown.clone();
                let deadline = tokio::time::Instant::now() + DEFAULT_WAIT_TIMEOUT;
                let stream = async_stream::stream! {
                    let mut after = "0-0".to_owned();
                    let mut progress: u64 = 0;
                    'outer: loop {
                        if shutdown.is_cancelled() || tokio::time::Instant::now() >= deadline {
                            let err_payload = rpc_error(id.clone(), -32000, "timed out waiting for agent reply");
                            yield Ok::<_, Infallible>(Event::default().event("message").data(err_payload.to_string()));
                            break;
                        }
                        if let Ok(batch) = streams.read(&outlet_id, &after).await {
                            for event in batch {
                                after = event.id.clone();
                                let matches_gen = event_generation_id(&event.payload) == Some(generation_id.as_str());
                                if event.kind == "plan" && matches_gen {
                                    progress += 1;
                                    let notif = json!({
                                        "jsonrpc": "2.0",
                                        "method": "notifications/progress",
                                        "params": {
                                            "progressToken": generation_id,
                                            "progress": progress,
                                            "message": event.payload.get("text").and_then(Value::as_str).unwrap_or(""),
                                            "kind": "plan"
                                        }
                                    });
                                    if let Some(sess) = &session {
                                        sess.emit(notif.clone());
                                    }
                                    yield Ok::<_, Infallible>(Event::default().id(&after).event("message").data(notif.to_string()));
                                } else if event.kind == "reply" && matches_gen {
                                    let final_body = json!({
                                        "agentId": agent_id,
                                        "generationId": generation_id,
                                        "outletId": outlet_id,
                                        "eventsUrl": events_url,
                                        "duplicate": duplicate,
                                        "outcome": event.payload.get("outcome").cloned().unwrap_or(json!("delivered")),
                                        "replyText": event.payload.get("replyText").cloned().unwrap_or(Value::Null),
                                        "error": event.payload.get("error").cloned().unwrap_or(Value::Null),
                                    });
                                    let result_rpc = rpc_result(
                                        id.clone(),
                                        json!({
                                            "content": [{ "type": "text", "text": final_body.to_string() }],
                                            "structuredContent": final_body,
                                            "isError": false
                                        }),
                                    );
                                    if let Some(sess) = &session {
                                        sess.emit(json!({
                                            "jsonrpc": "2.0",
                                            "method": "notifications/message",
                                            "params": { "level": "info", "data": final_body }
                                        }));
                                    }
                                    yield Ok::<_, Infallible>(Event::default().id(&after).event("message").data(result_rpc.to_string()));
                                    break 'outer;
                                }
                            }
                        }
                        tokio::select! {
                            biased;
                            () = shutdown.cancelled() => break 'outer,
                            _ = tokio::time::sleep_until(deadline) => continue,
                            sig = sub.recv(), if sub.is_live() => match sig {
                                Some(LiveSignal::Delta { generation_id: gid, kind, text }) if gid == generation_id => {
                                    progress += 1;
                                    let notif = json!({
                                        "jsonrpc": "2.0",
                                        "method": "notifications/progress",
                                        "params": {
                                            "progressToken": generation_id,
                                            "progress": progress,
                                            "message": text,
                                            "kind": kind
                                        }
                                    });
                                    if let Some(sess) = &session {
                                        sess.emit(notif.clone());
                                    }
                                    yield Ok::<_, Infallible>(Event::default().event("message").data(notif.to_string()));
                                }
                                Some(LiveSignal::DurableWake { .. }) | None => {}
                                _ => {}
                            },
                            _ = tokio::time::sleep(fallback_poll_delay(150, 30)), if !sub.is_live() => {}
                        }
                    }
                };
                return (
                    [
                        ("x-accel-buffering", "no"),
                        ("cache-control", "private, no-store"),
                    ],
                    Sse::new(stream).keep_alive(KeepAlive::default()),
                )
                    .into_response();
            }

            // Synchronous JSON response waiting for terminal reply on the outlet.
            let deadline = tokio::time::Instant::now() + DEFAULT_WAIT_TIMEOUT;
            let mut after = "0-0".to_owned();
            loop {
                if state.deps.shutdown.is_cancelled() || tokio::time::Instant::now() >= deadline {
                    return (
                        StatusCode::OK,
                        Json(rpc_error(id, -32000, "timed out waiting for agent reply")),
                    )
                        .into_response();
                }
                if let Ok(batch) = state.deps.streams.read(&outlet_id, &after).await {
                    for event in batch {
                        after = event.id;
                        if event.kind == "reply"
                            && event_generation_id(&event.payload) == Some(generation_id.as_str())
                        {
                            let final_body = json!({
                                "agentId": agent_id,
                                "generationId": generation_id,
                                "outletId": outlet_id,
                                "eventsUrl": events_url,
                                "duplicate": duplicate,
                                "outcome": event.payload.get("outcome").cloned().unwrap_or(json!("delivered")),
                                "replyText": event.payload.get("replyText").cloned().unwrap_or(Value::Null),
                                "error": event.payload.get("error").cloned().unwrap_or(Value::Null),
                            });
                            return tool_json_ok(id, final_body);
                        }
                    }
                }
                tokio::select! {
                    biased;
                    () = state.deps.shutdown.cancelled() => continue,
                    _ = tokio::time::sleep_until(deadline) => continue,
                    sig = sub.recv(), if sub.is_live() => {
                        if let Some(LiveSignal::Delta { generation_id: gid, kind, text }) = sig
                            && gid == generation_id
                            && let Some(sess) = &session
                        {
                            sess.emit(json!({
                                "jsonrpc": "2.0",
                                "method": "notifications/progress",
                                "params": {
                                    "progressToken": generation_id,
                                    "message": text,
                                    "kind": kind
                                }
                            }));
                        }
                    }
                    _ = tokio::time::sleep(fallback_poll_delay(150, 30)), if !sub.is_live() => {}
                }
            }
        },
    )
    .await
}

async fn forward_outlet_to_session(
    streams: Streams,
    mut sub: tessera_transport::LiveSubscription,
    outlet_id: String,
    generation_id: String,
    session: Arc<McpSession>,
    shutdown: CancellationToken,
) {
    let deadline = tokio::time::Instant::now() + DEFAULT_WAIT_TIMEOUT;
    let mut after = "0-0".to_owned();
    let mut progress: u64 = 0;
    loop {
        if shutdown.is_cancelled() || tokio::time::Instant::now() >= deadline {
            break;
        }
        if let Ok(batch) = streams.read(&outlet_id, &after).await {
            for event in batch {
                after = event.id;
                let matches = event_generation_id(&event.payload) == Some(generation_id.as_str());
                if event.kind == "plan" && matches {
                    progress += 1;
                    session.emit(json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/progress",
                        "params": {
                            "progressToken": generation_id,
                            "progress": progress,
                            "message": event.payload.get("text").and_then(Value::as_str).unwrap_or(""),
                            "kind": "plan"
                        }
                    }));
                } else if event.kind == "reply" && matches {
                    session.emit(json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/message",
                        "params": {
                            "level": "info",
                            "data": {
                                "outletId": outlet_id,
                                "generationId": generation_id,
                                "reply": event.payload
                            }
                        }
                    }));
                    return;
                }
            }
        }
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            _ = tokio::time::sleep_until(deadline) => break,
            sig = sub.recv(), if sub.is_live() => {
                if let Some(LiveSignal::Delta { generation_id: gid, kind, text }) = sig
                    && gid == generation_id
                {
                    progress += 1;
                    session.emit(json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/progress",
                        "params": {
                            "progressToken": generation_id,
                            "progress": progress,
                            "message": text,
                            "kind": kind
                        }
                    }));
                }
            }
            _ = tokio::time::sleep(fallback_poll_delay(150, 30)), if !sub.is_live() => {}
        }
    }
}

fn tools_list_payload() -> Value {
    json!({
        "tools": [
            {
                "name": "send_prompt",
                "description": "Send a prompt to the authenticated Tessera agent, defaulting to the canonical per-agent SSE stream (GET /v1/events).",
                "inputSchema": {
                    "type": "object",
                    "required": ["prompt"],
                    "additionalProperties": false,
                    "properties": {
                        "prompt": { "type": "string", "description": "Prompt text for the agent." },
                        "sessionId": { "type": "string", "description": "Agent-scoped session key (defaults to 'default')." },
                        "interfaceId": { "type": "string", "description": "Conversation interface key (defaults to 'mcp')." },
                        "generationId": { "type": "string", "description": "Idempotent generation ID (UUID v4 generated if omitted)." },
                        "outletId": { "type": "string", "description": "Existing owned outletId override (canonical per-agent stream if omitted)." },
                        "waitForReply": { "type": "boolean", "description": "Wait/stream until terminal reply (default true)." },
                        "reportPlan": { "type": "boolean", "description": "Opt in/out of plan progress events for this generation." },
                        "inference": { "type": "array", "description": "Optional fallback-ordered inference routing policy." },
                        "effort": { "type": "string", "description": "Optional reasoning effort selection." },
                        "maxOutputTokens": { "type": "integer", "minimum": 1, "description": "Optional output token cap." },
                        "temperature": { "type": "number", "description": "Optional sampling temperature." }
                    }
                }
            },
            {
                "name": "steer_generation",
                "description": "Append steering text to an in-flight generation owned by the caller.",
                "inputSchema": {
                    "type": "object",
                    "required": ["generationId", "text"],
                    "additionalProperties": false,
                    "properties": {
                        "generationId": { "type": "string" },
                        "text": { "type": "string" },
                        "steeringId": { "type": "string" }
                    }
                }
            },
            {
                "name": "list_tasks",
                "description": "List live registered tasks for the authenticated Tessera agent.",
                "inputSchema": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false
                }
            }
        ]
    })
}

fn rpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn rpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn tool_json_ok(id: Value, payload: Value) -> Response {
    (
        StatusCode::OK,
        Json(rpc_result(
            id,
            json!({
                "content": [{ "type": "text", "text": payload.to_string() }],
                "structuredContent": payload,
                "isError": false
            }),
        )),
    )
        .into_response()
}

fn tool_error(id: Value, message: &str) -> Response {
    (
        StatusCode::OK,
        Json(rpc_result(
            id,
            json!({
                "content": [{ "type": "text", "text": message }],
                "isError": true
            }),
        )),
    )
        .into_response()
}

pub(crate) fn bad_request_json(message: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": message}))).into_response()
}

pub(crate) fn forbidden_json(message: &str) -> Response {
    (StatusCode::FORBIDDEN, Json(json!({"error": message}))).into_response()
}

pub(crate) fn service_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error": "service unavailable"})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn forward_outlet_to_session_with_non_live_sub_delivers_reply_via_bounded_polling() {
        let streams = Streams::memory();
        let outlet_id = streams
            .register("alice", "alice", "mcp-client")
            .await
            .unwrap();
        let registry = SessionRegistry::default();
        let session = registry.create("alice", "mcp-client", "2025-03-26");
        let mut rx = session.subscribe();
        let shutdown = CancellationToken::new();

        let task = tokio::spawn(forward_outlet_to_session(
            streams.clone(),
            tessera_transport::LiveSubscription::none(),
            outlet_id.clone(),
            "gen-fallback-1".to_owned(),
            session,
            shutdown,
        ));

        // Let the task execute its initial read and arm the 150ms fallback timer at t=0.
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;
        assert!(
            rx.try_recv().is_err(),
            "must not emit anything before durable reply is published"
        );
        assert!(!task.is_finished(), "fallback poll loop must keep waiting");

        streams
            .publish(
                &outlet_id,
                "alice",
                "gen-fallback-1",
                "reply",
                &json!({"generationId": "gen-fallback-1", "outcome": "delivered", "replyText": "polled-ok"}),
            )
            .await
            .unwrap();

        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("fallback poll task should complete promptly after reply")
            .unwrap();
        let frame = rx.try_recv().expect("expected polled reply notification");
        assert_eq!(
            frame.payload["params"]["data"]["reply"]["replyText"],
            "polled-ok"
        );
    }
}
