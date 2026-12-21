//! Inbound MCP Streamable HTTP (`POST`/`GET`/`DELETE /mcp`) + agent SSE routes.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post};
use chrono::{SecondsFormat, Utc};
use redis::aio::ConnectionManager;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_auth::{
    JwtVerifier, PUBLIC_SCOPES, Principal, protected_resource_metadata_router,
    www_authenticate_header,
};
use tessera_core::envelope::validate_envelope;
use tessera_http::config::InferenceAdmission;
use tessera_http::intake::{Inlet, InletOutcome, Owners, Push};
use tessera_store::steering::{AppendOutcome, SteeringDeps, validate_steering_body};
use tessera_store::task::TaskLister;
use tessera_transport::{LiveSignal, Streams};
use tokio_util::sync::CancellationToken;

use crate::session::{McpSession, SessionRegistry};

pub const SUPPORTED_MCP_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26"];
const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(60);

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

struct AppState<I> {
    deps: McpServerDeps<I>,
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

pub fn build_router<I: Inlet>(deps: McpServerDeps<I>) -> Router {
    let scopes = PUBLIC_SCOPES.iter().map(|s| (*s).to_owned()).collect();
    let prm_router = protected_resource_metadata_router(
        deps.public_url.clone(),
        vec![deps.oauth_issuer_url.clone()],
        scopes,
    );
    let state = Arc::new(AppState {
        deps,
        sessions: SessionRegistry::default(),
    });
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz::<I>))
        .route(
            "/mcp",
            post(mcp_post::<I>)
                .get(mcp_get::<I>)
                .delete(mcp_delete::<I>),
        )
        .route("/v1/outlets/{outlet_id}/events", get(outlet_events::<I>))
        .route("/v1/agents/{agent_id}/events", get(agent_events::<I>))
        .with_state(state)
        .merge(prm_router)
        .layer(axum::middleware::from_fn(http_request_span))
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

async fn readyz<I>(State(state): State<Arc<AppState<I>>>) -> Response {
    let Some(con) = &state.deps.readiness else {
        return (StatusCode::OK, Json(json!({"status": "ready"}))).into_response();
    };
    let mut con = con.clone();
    match redis::cmd("PING").query_async::<String>(&mut con).await {
        Ok(_) => (StatusCode::OK, Json(json!({"status": "ready"}))).into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "unavailable"})),
        )
            .into_response(),
    }
}

fn check_origin<I>(state: &AppState<I>, headers: &HeaderMap) -> Result<(), Box<Response>> {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return Ok(());
    };
    let Ok(origin_str) = origin.to_str() else {
        return Err(Box::new(forbidden_json("invalid origin")));
    };
    let normalized = origin_str.trim().trim_end_matches('/');
    if state.deps.allowed_origins.iter().any(|o| o == normalized) {
        return Ok(());
    }
    if let Ok(parsed) = url::Url::parse(normalized)
        && matches!(parsed.host_str(), Some("localhost" | "127.0.0.1"))
    {
        return Ok(());
    }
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

async fn authenticate<I>(
    state: &AppState<I>,
    headers: &HeaderMap,
) -> Result<Principal, Box<Response>> {
    check_origin(state, headers)?;
    if let Some(principal) = state.deps.verifier.authenticate(headers).await {
        log::debug!(subject:% = principal.sub, client_id:% = principal.client_id; "mcp request authenticated");
        return Ok(principal);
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
            .any(|v| v.parse::<u64>().map_or(true, |n| n.to_string() != *v))
    {
        return Err(Box::new(bad_request_json("invalid Last-Event-ID")));
    }
    Ok(raw.to_owned())
}

async fn mcp_post<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let principal = match authenticate(&state, &headers).await {
        Ok(p) => p,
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
        subject:% = principal.sub,
        client_id:% = principal.client_id,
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
        let session = state
            .sessions
            .create(&principal.sub, &principal.client_id, asked);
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
        match state
            .sessions
            .get_owned(raw_sid, &principal.sub, &principal.client_id)
        {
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
        "resources/read" => handle_resource_read(&state, &principal, id, &req.params).await,
        "tools/call" => {
            let wants_sse = accepts_sse(&headers);
            handle_tool_call(&state, &principal, session, id, &req.params, wants_sse).await
        }
        _ => (
            StatusCode::OK,
            Json(rpc_error(id, -32601, "Method not found")),
        )
            .into_response(),
    }
}

async fn mcp_get<I: Inlet>(State(state): State<Arc<AppState<I>>>, headers: HeaderMap) -> Response {
    let principal = match authenticate(&state, &headers).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let Some(raw_sid) = headers.get("mcp-session-id").and_then(|v| v.to_str().ok()) else {
        return bad_request_json("Mcp-Session-Id header is required for GET /mcp");
    };
    let session = match state
        .sessions
        .get_owned(raw_sid, &principal.sub, &principal.client_id)
    {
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
    let expires = principal.exp;

    let stream = async_stream::stream! {
        let mut last_seq = after_seq;
        for frame in replay {
            if shutdown.is_cancelled() || chrono::Utc::now().timestamp() as u64 >= expires {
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
            if shutdown.is_cancelled() || chrono::Utc::now().timestamp() as u64 >= expires {
                break;
            }
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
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
    let principal = match authenticate(&state, &headers).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    let Some(raw_sid) = headers.get("mcp-session-id").and_then(|v| v.to_str().ok()) else {
        return bad_request_json("Mcp-Session-Id header is required");
    };
    match state
        .sessions
        .remove_owned(raw_sid, &principal.sub, &principal.client_id)
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "unknown session"})),
        )
            .into_response(),
        Err(_) => forbidden_json("session belongs to another principal"),
    }
}

async fn outlet_events<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(outlet_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let principal = match authenticate(&state, &headers).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    if !principal.has_scope("outlets:read") {
        return forbidden_json("missing scope outlets:read");
    }
    let after = match parse_stream_cursor(&headers) {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
    let agent_id = match state
        .deps
        .streams
        .agent(&outlet_id, &principal.sub, &principal.client_id)
        .await
    {
        Ok(Some(a)) => a,
        Ok(None) => return forbidden_json("outlet not owned by principal"),
        Err(_) => return service_unavailable(),
    };
    match state
        .deps
        .owners
        .owns_agent(&principal.sub, &principal.client_id, &agent_id)
        .await
    {
        Ok(true) => {}
        Ok(false) => return forbidden_json("agent not owned by principal"),
        Err(_) => return service_unavailable(),
    }
    stream_outlet_sse(
        state.deps.streams.clone(),
        outlet_id,
        after,
        principal.exp,
        state.deps.shutdown.clone(),
    )
    .await
}

/// Direct agent SSE endpoint: provisions a fresh SSE outlet for an owned agent
/// and immediately streams events on it (returning `X-Outlet-Id` header so
/// callers can target it in subsequent `send_message` calls).
async fn agent_events<I: Inlet>(
    State(state): State<Arc<AppState<I>>>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let principal = match authenticate(&state, &headers).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };
    if !principal.has_scope("outlets:read") || !principal.has_scope("outlets:write") {
        return forbidden_json("missing required outlet scopes");
    }
    match state
        .deps
        .owners
        .owns_agent(&principal.sub, &principal.client_id, &agent_id)
        .await
    {
        Ok(true) => {}
        Ok(false) => return forbidden_json("agent not owned by principal"),
        Err(_) => return service_unavailable(),
    }
    let outlet_id = match state
        .deps
        .streams
        .register(&agent_id, &principal.sub, &principal.client_id)
        .await
    {
        Ok(id) => id,
        Err(_) => return service_unavailable(),
    };
    let mut resp = stream_outlet_sse(
        state.deps.streams.clone(),
        outlet_id.clone(),
        "0-0".to_owned(),
        principal.exp,
        state.deps.shutdown.clone(),
    )
    .await;
    if let Ok(hv) = HeaderValue::from_str(&outlet_id) {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-outlet-id"), hv);
    }
    resp
}

async fn stream_outlet_sse(
    streams: Streams,
    outlet_id: String,
    after: String,
    expires: u64,
    shutdown: CancellationToken,
) -> Response {
    let mut sub = streams.subscribe(&outlet_id).await.unwrap_or_else(|_| {
        // Fall back to non-live polling when Pub/Sub is temporarily unreachable.
        futures::executor::block_on(Streams::memory().subscribe("")).unwrap()
    });
    let poll = if sub.is_live() {
        Duration::from_secs(5)
    } else {
        Duration::from_millis(250)
    };
    let events = async_stream::stream! {
        let mut after = after;
        'outer: loop {
            if shutdown.is_cancelled() || chrono::Utc::now().timestamp() as u64 >= expires {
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
                if shutdown.is_cancelled() || chrono::Utc::now().timestamp() as u64 >= expires {
                    break 'outer;
                }
                if sub.is_live() {
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => break 'outer,
                        sig = sub.recv() => match sig {
                            Some(LiveSignal::DurableWake { .. }) | None => break,
                            Some(LiveSignal::Delta { generation_id: message_id, kind, text }) => {
                                yield Ok::<_, Infallible>(
                                    Event::default()
                                        .event(kind)
                                        .data(json!({"messageId": message_id, "text": text}).to_string()),
                                );
                            }
                        },
                        _ = tokio::time::sleep(poll) => break,
                    }
                } else {
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => break 'outer,
                        _ = tokio::time::sleep(poll) => break,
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
    principal: &Principal,
    id: Value,
    params: &Value,
) -> Response {
    if !principal.has_scope("outlets:read") {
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
        .agent(outlet_id, &principal.sub, &principal.client_id)
        .await
    {
        Ok(Some(_)) => {}
        Ok(None) => return forbidden_json("outlet not owned by principal"),
        Err(_) => return service_unavailable(),
    }
    let events = match state.deps.streams.read(outlet_id, "0-0").await {
        Ok(ev) => ev,
        Err(_) => return service_unavailable(),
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
    principal: &Principal,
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
        subject:% = principal.sub,
        client_id:% = principal.client_id,
        tool = name,
        wants_sse;
        "mcp tool call"
    );
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    match name {
        "create_agent" => {
            if !principal.has_scope("agents:write") {
                return forbidden_json("missing scope agents:write");
            }
            match state
                .deps
                .owners
                .create_agent(&principal.sub, &principal.client_id)
                .await
            {
                Ok(agent_id) => tool_json_ok(id, json!({ "agentId": agent_id })),
                Err(_) => service_unavailable(),
            }
        }
        "list_tasks" => {
            if !principal.has_scope("tasks:read") {
                return forbidden_json("missing scope tasks:read");
            }
            let Some(agent_id) = args.get("agentId").and_then(Value::as_str) else {
                return tool_error(id, "agentId is required");
            };
            match state
                .deps
                .owners
                .owns_agent(&principal.sub, &principal.client_id, agent_id)
                .await
            {
                Ok(true) => {}
                Ok(false) => return forbidden_json("agent not owned by principal"),
                Err(_) => return service_unavailable(),
            }
            let Some((lister, max)) = &state.deps.tasks else {
                return tool_json_ok(id, json!({ "tasks": [] }));
            };
            match lister.list_live(agent_id.to_owned()).await {
                Ok(mut items) => {
                    items.truncate(*max);
                    tool_json_ok(id, json!({ "tasks": items }))
                }
                Err(_) => service_unavailable(),
            }
        }
        "steer_message" => {
            if !principal.has_scope("steering:write") {
                return forbidden_json("missing scope steering:write");
            }
            let Some(message_id) = args.get("messageId").and_then(Value::as_str) else {
                return tool_error(id, "messageId is required");
            };
            let Some(text) = args.get("text").and_then(Value::as_str) else {
                return tool_error(id, "text is required");
            };
            match state
                .deps
                .owners
                .owns_message(&principal.sub, &principal.client_id, message_id)
                .await
            {
                Ok(true) => {}
                Ok(false) => return forbidden_json("message not owned by principal"),
                Err(_) => return service_unavailable(),
            }
            let Some(deps) = &state.deps.steering else {
                return service_unavailable();
            };
            let steering_id = args
                .get("steeringId")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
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
                message_id,
                &entry,
                &deps.knobs,
            )
            .await
            {
                Ok(AppendOutcome::Accepted | AppendOutcome::Duplicate) => {
                    tool_json_ok(id, json!({ "accepted": true }))
                }
                Ok(AppendOutcome::Settled) => tool_error(id, "message already settled"),
                Ok(AppendOutcome::Overflow) => tool_error(id, "steering cap exceeded"),
                Err(_) => service_unavailable(),
            }
        }
        "send_message" => {
            handle_send_message(state, principal, session, id, &args, wants_sse).await
        }
        _ => (
            StatusCode::OK,
            Json(rpc_error(id, -32602, &format!("unknown tool: {name}"))),
        )
            .into_response(),
    }
}

async fn handle_send_message<I: Inlet>(
    state: &Arc<AppState<I>>,
    principal: &Principal,
    session: Option<Arc<McpSession>>,
    id: Value,
    args: &Value,
    wants_sse: bool,
) -> Response {
    if !principal.has_scope("envelopes:write") {
        return forbidden_json("missing scope envelopes:write");
    }
    let Some(message_text) = args
        .get("message")
        .or_else(|| args.get("prompt"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    else {
        return tool_error(id, "message (non-empty string) is required");
    };

    let agent_id = match args.get("agentId").and_then(Value::as_str) {
        Some(aid) => {
            match state
                .deps
                .owners
                .owns_agent(&principal.sub, &principal.client_id, aid)
                .await
            {
                Ok(true) => aid.to_owned(),
                Ok(false) => return forbidden_json("agent not owned by principal"),
                Err(_) => return service_unavailable(),
            }
        }
        None => {
            if !principal.has_scope("agents:write") {
                return forbidden_json("missing scope agents:write to auto-create agent");
            }
            match state
                .deps
                .owners
                .create_agent(&principal.sub, &principal.client_id)
                .await
            {
                Ok(aid) => aid,
                Err(_) => return service_unavailable(),
            }
        }
    };

    let message_id = args
        .get("messageId")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let interface_id = args
        .get("interfaceId")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("mcp")
        .to_owned();
    let session_id = match args.get("sessionId") {
        None => None,
        Some(Value::String(raw)) => Some(raw.clone()),
        Some(_) => return tool_error(id, "sessionId must be a string"),
    };
    let wait_for_reply = args
        .get("waitForReply")
        .and_then(Value::as_bool)
        .unwrap_or(true);

    // Bind message ownership first, then resolve or idempotently provision SSE outlet.
    match state
        .deps
        .owners
        .bind_message(&principal.sub, &principal.client_id, &agent_id, &message_id)
        .await
    {
        Ok(true) => {}
        Ok(false) => return forbidden_json("messageId belongs to another principal"),
        Err(_) => return service_unavailable(),
    }

    let outlet_id = if let Some(explicit) = args.get("outletId").and_then(Value::as_str) {
        match state
            .deps
            .streams
            .authorized(explicit, &agent_id, &principal.sub, &principal.client_id)
            .await
        {
            Ok(true) => explicit.to_owned(),
            Ok(false) => return forbidden_json("outlet not owned by principal"),
            Err(_) => return service_unavailable(),
        }
    } else {
        match state
            .deps
            .streams
            .ensure_for_message(&agent_id, &principal.sub, &principal.client_id, &message_id)
            .await
        {
            Ok(oid) => oid,
            Err(_) => return service_unavailable(),
        }
    };

    if let Some(sess) = &session {
        sess.record_outlet(agent_id.clone(), outlet_id.clone());
    }

    let session_id_log = session_id.as_deref().unwrap_or("default").to_owned();
    tessera_core::log_context::with_fields(
        [
            ("message_id", message_id.clone()),
            ("agent_id", agent_id.clone()),
            ("session_id", session_id_log),
            ("interface_id", interface_id.clone()),
            ("outlet_service", "sse".to_owned()),
            ("outlet_id", outlet_id.clone()),
            ("wait_for_reply", wait_for_reply.to_string()),
            ("wants_sse", wants_sse.to_string()),
        ],
        async move {
            // Subscribe BEFORE enqueue so zero live deltas or fast replies are missed.
            let mut sub = state
                .deps
                .streams
                .subscribe(&outlet_id)
                .await
                .unwrap_or_else(|_| futures::executor::block_on(Streams::memory().subscribe("")).unwrap());

            let queued_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
            let mut wire = json!({
                "v": 1,
                "agentId": agent_id,
                "interfaceId": interface_id,
                "messageId": message_id,
                "messageText": message_text,
                "queuedAt": queued_at,
                "outlet": {
                    "service": "sse",
                    "target": {
                        "outletId": outlet_id
                    }
                },
                "triage": { "confidence": 1, "gate": 0.5, "questions": [] }
            });
            if let Some(sid) = session_id {
                wire["sessionId"] = Value::String(sid);
            }
            let envelope = match validate_envelope(&wire, &state.deps.inference.default_route) {
                Ok(e) => e,
                Err(detail) => return tool_error(id, &detail),
            };
            let push = Push {
                message_id: envelope.message_id().to_owned(),
                agent_id: envelope.agent_id().to_owned(),
                interface_id: envelope.interface_id().to_owned(),
                envelope_json: envelope.to_json(),
            };
            let duplicate = match state.deps.inlet.push(push).await {
                InletOutcome::Accepted { .. } => {
                    log::debug!("mcp send_message accepted by inlet");
                    false
                }
                InletOutcome::Duplicate => {
                    log::debug!("mcp send_message duplicate absorbed by inlet");
                    true
                }
                _ => {
                    log::debug!("mcp send_message rejected by inlet");
                    return service_unavailable();
                }
            };

            let events_url = format!("/v1/outlets/{outlet_id}/events");
            if !wait_for_reply {
                // Forward background events to the MCP session's GET /mcp SSE stream if present.
                if let Some(sess) = session {
                    let streams = state.deps.streams.clone();
                    let oid = outlet_id.clone();
                    let mid = message_id.clone();
                    let shutdown = state.deps.shutdown.clone();
                    tessera_core::log_context::spawn_with_context(async move {
                        forward_outlet_to_session(streams, sub, oid, mid, sess, shutdown).await;
                    });
                }
                return tool_json_ok(
                    id,
                    json!({
                        "accepted": true,
                        "duplicate": duplicate,
                        "agentId": agent_id,
                        "messageId": message_id,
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
                                let matches_msg = event.payload.get("messageId").and_then(Value::as_str) == Some(message_id.as_str());
                                if event.kind == "plan" && matches_msg {
                                    progress += 1;
                                    let notif = json!({
                                        "jsonrpc": "2.0",
                                        "method": "notifications/progress",
                                        "params": {
                                            "progressToken": message_id,
                                            "progress": progress,
                                            "message": event.payload.get("text").and_then(Value::as_str).unwrap_or(""),
                                            "kind": "plan"
                                        }
                                    });
                                    if let Some(sess) = &session {
                                        sess.emit(notif.clone());
                                    }
                                    yield Ok::<_, Infallible>(Event::default().id(&after).event("message").data(notif.to_string()));
                                } else if event.kind == "reply" && matches_msg {
                                    let final_body = json!({
                                        "agentId": agent_id,
                                        "messageId": message_id,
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
                        let poll = if sub.is_live() { Duration::from_secs(2) } else { Duration::from_millis(150) };
                        tokio::select! {
                            biased;
                            () = shutdown.cancelled() => break 'outer,
                            _ = tokio::time::sleep_until(deadline) => continue,
                            sig = sub.recv(), if sub.is_live() => match sig {
                                Some(LiveSignal::Delta { generation_id: mid, kind, text }) if mid == message_id => {
                                    progress += 1;
                                    let notif = json!({
                                        "jsonrpc": "2.0",
                                        "method": "notifications/progress",
                                        "params": {
                                            "progressToken": message_id,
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
                            _ = tokio::time::sleep(poll) => {}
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
                            && event.payload.get("messageId").and_then(Value::as_str)
                                == Some(message_id.as_str())
                        {
                            let final_body = json!({
                                "agentId": agent_id,
                                "messageId": message_id,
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
                let poll = if sub.is_live() {
                    Duration::from_secs(2)
                } else {
                    Duration::from_millis(150)
                };
                tokio::select! {
                    biased;
                    () = state.deps.shutdown.cancelled() => continue,
                    _ = tokio::time::sleep_until(deadline) => continue,
                    sig = sub.recv(), if sub.is_live() => {
                        if let Some(LiveSignal::Delta { generation_id: mid, kind, text }) = sig
                            && mid == message_id
                            && let Some(sess) = &session
                        {
                            sess.emit(json!({
                                "jsonrpc": "2.0",
                                "method": "notifications/progress",
                                "params": {
                                    "progressToken": message_id,
                                    "message": text,
                                    "kind": kind
                                }
                            }));
                        }
                    }
                    _ = tokio::time::sleep(poll) => {}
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
    message_id: String,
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
                let matches = event.payload.get("messageId").and_then(Value::as_str)
                    == Some(message_id.as_str());
                if event.kind == "plan" && matches {
                    progress += 1;
                    session.emit(json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/progress",
                        "params": {
                            "progressToken": message_id,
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
                                "messageId": message_id,
                                "reply": event.payload
                            }
                        }
                    }));
                    return;
                }
            }
        }
        let poll = if sub.is_live() {
            Duration::from_secs(2)
        } else {
            Duration::from_millis(150)
        };
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            _ = tokio::time::sleep_until(deadline) => break,
            sig = sub.recv(), if sub.is_live() => {
                if let Some(LiveSignal::Delta { generation_id: mid, kind, text }) = sig
                    && mid == message_id
                {
                    progress += 1;
                    session.emit(json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/progress",
                        "params": {
                            "progressToken": message_id,
                            "progress": progress,
                            "message": text,
                            "kind": kind
                        }
                    }));
                }
            }
            _ = tokio::time::sleep(poll) => {}
        }
    }
}

fn tools_list_payload() -> Value {
    json!({
        "tools": [
            {
                "name": "create_agent",
                "description": "Create a new owner-bound Tessera agent.",
                "inputSchema": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false
                }
            },
            {
                "name": "send_message",
                "description": "Send a user prompt to a Tessera agent, provisioning a default SSE outlet and streaming live deltas and the durable terminal reply.",
                "inputSchema": {
                    "type": "object",
                    "required": ["message"],
                    "properties": {
                        "agentId": { "type": "string", "description": "Owned agentId (auto-created if omitted)." },
                        "message": { "type": "string", "description": "Prompt text for the agent." },
                        "interfaceId": { "type": "string", "description": "Conversation interface key (defaults to 'mcp')." },
                        "sessionId": { "type": "string", "description": "Agent-scoped session key (defaults to 'default')." },
                        "messageId": { "type": "string", "description": "Idempotent message ID (UUID generated if omitted)." },
                        "outletId": { "type": "string", "description": "Existing owned outletId (auto-provisioned SSE outlet if omitted)." },
                        "waitForReply": { "type": "boolean", "description": "Wait/stream until terminal reply (default true)." }
                    }
                }
            },
            {
                "name": "steer_message",
                "description": "Append steering text to an in-flight agent message owned by the caller.",
                "inputSchema": {
                    "type": "object",
                    "required": ["messageId", "text"],
                    "properties": {
                        "messageId": { "type": "string" },
                        "text": { "type": "string" },
                        "steeringId": { "type": "string" }
                    }
                }
            },
            {
                "name": "list_tasks",
                "description": "List live registered tasks for an owned Tessera agent.",
                "inputSchema": {
                    "type": "object",
                    "required": ["agentId"],
                    "properties": {
                        "agentId": { "type": "string" }
                    }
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

fn bad_request_json(message: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": message}))).into_response()
}

fn forbidden_json(message: &str) -> Response {
    (StatusCode::FORBIDDEN, Json(json!({"error": message}))).into_response()
}

fn service_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error": "service unavailable"})),
    )
        .into_response()
}
