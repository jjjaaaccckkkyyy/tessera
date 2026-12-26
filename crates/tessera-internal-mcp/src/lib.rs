//! Stateless OAuth-protected internal MCP Streamable HTTP resource server.

pub mod config;
pub mod memory;
pub mod run;

use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_auth::{
    JwtVerifier, Principal, protected_resource_metadata_router, www_authenticate_header,
};
use tessera_core::mcp_protocol::{
    CacheScope, HEADER_MISMATCH, LEGACY_SERVER_VERSIONS, ProtocolEra, SERVER_SUPPORTED_VERSIONS,
    finalize_cacheable_result, finalize_result, validate_incoming_request,
};
use tokio_util::sync::CancellationToken;

pub use config::{DEFAULT_INTERNAL_MCP_PORT, InternalMcpArgs, InternalMcpConfig};
pub use run::run;

use crate::memory::{
    ForgetRequest, MemoryBackend, MemoryError, RecallRequest, StoreRequest, memory_tool_schemas,
};

pub const SUPPORTED_MCP_VERSIONS: &[&str] = SERVER_SUPPORTED_VERSIONS;
pub const DEFAULT_REQUIRED_SCOPE: &str = "internal:tools";
const SERVER_NAME: &str = "tessera-internal-mcp";
const CATALOG_TTL_MS: u64 = 300_000;

/// Verified OAuth user identity extracted at the internal MCP HTTP boundary.
/// Tool handlers must derive identity exclusively from this struct.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InternalCaller {
    pub user_id: String,
    pub agent_id: String,
    pub client_id: String,
    pub act_sub: Option<String>,
    pub scopes: Vec<String>,
}

impl TryFrom<Principal> for InternalCaller {
    type Error = ();

    fn try_from(principal: Principal) -> Result<Self, Self::Error> {
        let agent_id = principal
            .agent_id
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or(())?;
        Ok(Self {
            user_id: principal.sub,
            agent_id,
            client_id: principal.client_id,
            act_sub: principal.act_sub,
            scopes: principal.scopes,
        })
    }
}

pub struct InternalMcpDeps {
    pub public_url: String,
    pub oauth_issuer_url: String,
    pub required_scope: String,
    pub allowed_origins: Vec<String>,
    pub verifier: JwtVerifier,
    pub memory: Option<Arc<dyn MemoryBackend>>,
    pub shutdown: CancellationToken,
}

struct AppState {
    deps: InternalMcpDeps,
    metadata_url: String,
    prm_body: Value,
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

/// Builds the internal MCP Streamable HTTP router with RFC 9728 metadata,
/// `/healthz`, `/readyz`, and fail-closed OAuth Bearer verification.
pub fn build_router(deps: InternalMcpDeps) -> Router {
    let public_url = deps.public_url.trim_end_matches('/').to_owned();
    let metadata_url = format!("{public_url}/.well-known/oauth-protected-resource");
    let prm_body = json!({
        "resource": public_url,
        "authorization_servers": [deps.oauth_issuer_url],
        "scopes_supported": [deps.required_scope],
        "bearer_methods_supported": ["header"],
    });
    let prm_router = protected_resource_metadata_router(
        public_url.clone(),
        vec![deps.oauth_issuer_url.clone()],
        vec![deps.required_scope.clone()],
    );
    let state = Arc::new(AppState {
        deps,
        metadata_url,
        prm_body,
    });
    Router::new()
        .route("/mcp", post(mcp_post))
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(protected_resource_metadata_mcp),
        )
        .with_state(state)
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .merge(prm_router)
}

async fn healthz() -> Response {
    (StatusCode::OK, Json(json!({ "status": "ok" }))).into_response()
}

async fn readyz() -> Response {
    (StatusCode::OK, Json(json!({ "status": "ready" }))).into_response()
}

async fn protected_resource_metadata_mcp(State(state): State<Arc<AppState>>) -> Response {
    (StatusCode::OK, Json(state.prm_body.clone())).into_response()
}

fn check_origin(state: &AppState, headers: &HeaderMap) -> Result<(), Box<Response>> {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return Ok(());
    };
    let Ok(origin_str) = origin.to_str() else {
        return Err(Box::new(
            (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "invalid origin" })),
            )
                .into_response(),
        ));
    };
    let normalized = origin_str.trim().trim_end_matches('/');
    let allowed = !normalized.is_empty()
        && normalized != "*"
        && state
            .deps
            .allowed_origins
            .iter()
            .any(|o| o.eq_ignore_ascii_case(normalized));
    if !allowed {
        return Err(Box::new(
            (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "origin not allowed" })),
            )
                .into_response(),
        ));
    }
    Ok(())
}

async fn authenticate(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<InternalCaller, Box<Response>> {
    check_origin(state, headers)?;
    let Some(principal) = state.deps.verifier.authenticate(headers).await else {
        let mut resp = (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response();
        resp.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            www_authenticate_header(&state.metadata_url),
        );
        resp.headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
        return Err(Box::new(resp));
    };
    if !principal.has_scope(&state.deps.required_scope) {
        return Err(Box::new(
            (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "error": "insufficient_scope",
                    "required_scope": state.deps.required_scope,
                })),
            )
                .into_response(),
        ));
    }
    let Ok(caller) = InternalCaller::try_from(principal) else {
        log::debug!(reason = "missing_agent_id"; "internal mcp rejected token without agent_id");
        let mut resp = (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response();
        resp.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            www_authenticate_header(&state.metadata_url),
        );
        resp.headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
        return Err(Box::new(resp));
    };
    Ok(caller)
}

fn header_utf8<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, Box<Response>> {
    let Some(raw) = headers.get(name) else {
        return Ok(None);
    };
    raw.to_str().map(Some).map_err(|_| {
        Box::new(
            (
                StatusCode::BAD_REQUEST,
                Json(rpc_error(
                    Value::Null,
                    HEADER_MISMATCH,
                    &format!("Header mismatch: invalid {name} header"),
                )),
            )
                .into_response(),
        )
    })
}

fn with_protocol_header(mut resp: Response, era: ProtocolEra) -> Response {
    if era.is_modern() {
        resp.headers_mut().insert(
            HeaderName::from_static("mcp-protocol-version"),
            HeaderValue::from_static(era.version()),
        );
    }
    resp
}

async fn mcp_post(State(state): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> Response {
    let caller = match authenticate(&state, &headers).await {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
    let header_version = match header_utf8(&headers, "mcp-protocol-version") {
        Ok(v) => v,
        Err(resp) => return *resp,
    };
    let header_method = match header_utf8(&headers, "mcp-method") {
        Ok(v) => v,
        Err(resp) => return *resp,
    };
    let header_name = match header_utf8(&headers, "mcp-name") {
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
    let id = req.id.clone().unwrap_or(Value::Null);
    let era = match validate_incoming_request(
        header_version,
        header_method,
        header_name,
        &req.method,
        &req.params,
        SUPPORTED_MCP_VERSIONS,
    ) {
        Ok(era) => era,
        Err(rej) => {
            let status = StatusCode::from_u16(rej.status).unwrap_or(StatusCode::BAD_REQUEST);
            let mut err_obj = json!({
                "code": rej.code,
                "message": rej.message,
            });
            if let Some(data) = rej.data {
                err_obj["data"] = data;
            }
            return (
                status,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": err_obj,
                })),
            )
                .into_response();
        }
    };

    log::debug!(
        user_id:% = caller.user_id,
        agent_id:% = caller.agent_id,
        client_id:% = caller.client_id,
        act_sub = caller.act_sub.as_deref().unwrap_or(""),
        method:% = req.method,
        version:% = era.version();
        "internal mcp json-rpc dispatch"
    );

    if era.is_modern() {
        let resp = match req.method.as_str() {
            "server/discover" => (
                StatusCode::OK,
                Json(rpc_result(
                    id,
                    finalize_cacheable_result(
                        era,
                        json!({
                            "supportedVersions": SUPPORTED_MCP_VERSIONS,
                            "capabilities": {
                                "tools": { "listChanged": false }
                            }
                        }),
                        CATALOG_TTL_MS,
                        CacheScope::Public,
                        SERVER_NAME,
                        env!("CARGO_PKG_VERSION"),
                    ),
                )),
            )
                .into_response(),
            "tools/list" => (
                StatusCode::OK,
                Json(rpc_result(
                    id,
                    finalize_cacheable_result(
                        era,
                        tools_list_payload(state.deps.memory.is_some()),
                        CATALOG_TTL_MS,
                        CacheScope::Public,
                        SERVER_NAME,
                        env!("CARGO_PKG_VERSION"),
                    ),
                )),
            )
                .into_response(),
            "tools/call" => {
                handle_tool_call(&caller, era, id, &req.params, state.deps.memory.as_deref()).await
            }
            "initialize" => (
                StatusCode::NOT_FOUND,
                Json(rpc_error(
                    id,
                    -32601,
                    &format!(
                        "Method not found: initialize is removed in 2026-07-28; supported versions: {}",
                        SUPPORTED_MCP_VERSIONS.join(", ")
                    ),
                )),
            )
                .into_response(),
            _ => (
                StatusCode::NOT_FOUND,
                Json(rpc_error(id, -32601, "Method not found")),
            )
                .into_response(),
        };
        return with_protocol_header(resp, era);
    }

    if req.method == "initialize" {
        let asked = req
            .params
            .get("protocolVersion")
            .and_then(Value::as_str)
            .and_then(|v| LEGACY_SERVER_VERSIONS.iter().copied().find(|s| *s == v))
            .unwrap_or_else(|| {
                if LEGACY_SERVER_VERSIONS.contains(&era.version()) {
                    era.version()
                } else {
                    LEGACY_SERVER_VERSIONS[0]
                }
            });
        let payload = rpc_result(
            id,
            json!({
                "protocolVersion": asked,
                "capabilities": {
                    "tools": { "listChanged": false }
                },
                "serverInfo": {
                    "name": SERVER_NAME,
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        );
        let mut resp = (StatusCode::OK, Json(payload)).into_response();
        resp.headers_mut().insert(
            HeaderName::from_static("mcp-protocol-version"),
            HeaderValue::from_static(asked),
        );
        return resp;
    }

    if req.method == "notifications/initialized" || req.id.is_none() {
        return StatusCode::ACCEPTED.into_response();
    }

    match req.method.as_str() {
        "ping" => (StatusCode::OK, Json(rpc_result(id, json!({})))).into_response(),
        "tools/list" => (
            StatusCode::OK,
            Json(rpc_result(
                id,
                tools_list_payload(state.deps.memory.is_some()),
            )),
        )
            .into_response(),
        "tools/call" => {
            handle_tool_call(&caller, era, id, &req.params, state.deps.memory.as_deref()).await
        }
        _ => (
            StatusCode::OK,
            Json(rpc_error(id, -32601, "Method not found")),
        )
            .into_response(),
    }
}

fn tools_list_payload(has_memory: bool) -> Value {
    let mut tools = vec![json!({
        "name": "whoami",
        "description": "Return the verified OAuth user and agent identity for the current request",
        "inputSchema": {
            "type": "object",
            "properties": {},
            "additionalProperties": false
        }
    })];
    if has_memory {
        tools.extend(memory_tool_schemas());
    }
    json!({ "tools": tools })
}

async fn handle_tool_call(
    caller: &InternalCaller,
    era: ProtocolEra,
    id: Value,
    params: &Value,
    memory: Option<&dyn MemoryBackend>,
) -> Response {
    let tool_name = params.get("name").and_then(Value::as_str).unwrap_or("");
    match tool_name {
        "whoami" => {
            // Identity comes strictly from the verified JWT; tool arguments are ignored.
            let body = json!({
                "userId": caller.user_id,
                "sub": caller.user_id,
                "agentId": caller.agent_id,
                "clientId": caller.client_id,
                "actSub": caller.act_sub,
                "scopes": caller.scopes,
                "service": SERVER_NAME,
            });
            let result = finalize_result(
                era,
                json!({
                    "content": [{ "type": "text", "text": body.to_string() }],
                    "structuredContent": body,
                    "isError": false
                }),
                SERVER_NAME,
                env!("CARGO_PKG_VERSION"),
            );
            (StatusCode::OK, Json(rpc_result(id, result))).into_response()
        }
        "memory_store" | "memory_recall" | "memory_forget" => {
            let Some(backend) = memory else {
                return (StatusCode::OK, Json(rpc_error(id, -32602, "Unknown tool")))
                    .into_response();
            };
            let empty_args = json!({});
            let args = params.get("arguments").unwrap_or(&empty_args);
            if tool_name == "memory_store" {
                let outcome = match StoreRequest::parse(args) {
                    Ok(req) => backend.store(caller, req).await,
                    Err(e) => Err(e),
                };
                format_memory_result(era, id, outcome)
            } else if tool_name == "memory_recall" {
                let outcome = match RecallRequest::parse(args) {
                    Ok(req) => backend.recall(caller, req).await,
                    Err(e) => Err(e),
                };
                format_memory_result(era, id, outcome)
            } else {
                let outcome = match ForgetRequest::parse(args) {
                    Ok(req) => backend.forget(caller, req).await,
                    Err(e) => Err(e),
                };
                format_memory_result(era, id, outcome)
            }
        }
        _ => (StatusCode::OK, Json(rpc_error(id, -32602, "Unknown tool"))).into_response(),
    }
}

fn format_memory_result<T: serde::Serialize>(
    era: ProtocolEra,
    id: Value,
    outcome: Result<T, MemoryError>,
) -> Response {
    match outcome {
        Ok(res) => match serde_json::to_value(res) {
            Ok(body) => {
                let result = finalize_result(
                    era,
                    json!({
                        "content": [{ "type": "text", "text": body.to_string() }],
                        "structuredContent": body,
                        "isError": false
                    }),
                    SERVER_NAME,
                    env!("CARGO_PKG_VERSION"),
                );
                (StatusCode::OK, Json(rpc_result(id, result))).into_response()
            }
            Err(e) => {
                let result = finalize_result(
                    era,
                    json!({
                        "content": [{ "type": "text", "text": format!("failed to serialize memory result: {e}") }],
                        "isError": true
                    }),
                    SERVER_NAME,
                    env!("CARGO_PKG_VERSION"),
                );
                (StatusCode::OK, Json(rpc_result(id, result))).into_response()
            }
        },
        Err(MemoryError::InvalidInput(msg)) => {
            (StatusCode::OK, Json(rpc_error(id, -32602, &msg))).into_response()
        }
        Err(MemoryError::Backend(msg)) => {
            let result = finalize_result(
                era,
                json!({
                    "content": [{ "type": "text", "text": msg }],
                    "isError": true
                }),
                SERVER_NAME,
                env!("CARGO_PKG_VERSION"),
            );
            (StatusCode::OK, Json(rpc_result(id, result))).into_response()
        }
    }
}

fn rpc_result(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn rpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use axum::body::Body;
    use axum::http::{Method, Request};
    use chrono::{Duration, Utc};
    use tessera_auth::{Auth, test_auth_config, test_token_with_claims};
    use tower::ServiceExt;

    use crate::memory::{
        BoxFuture, EntityInput, EntityRecord, EntitySlug, FactRecord, ForgetResult,
        MemoryPlacement, MemoryScope, MemoryTier, RecallResult, RecallScope, RecallTier,
        StoreResult,
    };

    const RESOURCE_BASE: &str = "http://127.0.0.1:18093";
    const ISSUER: &str = "https://tessera.test";

    #[derive(Default)]
    struct StubState {
        last_caller: Option<InternalCaller>,
        backend_error: Option<String>,
    }

    #[derive(Clone, Default)]
    struct StubMemoryBackend {
        state: Arc<Mutex<StubState>>,
    }

    impl StubMemoryBackend {
        fn with_error(msg: &str) -> Self {
            Self {
                state: Arc::new(Mutex::new(StubState {
                    last_caller: None,
                    backend_error: Some(msg.to_owned()),
                })),
            }
        }

        fn last_caller(&self) -> Option<InternalCaller> {
            self.state.lock().unwrap().last_caller.clone()
        }
    }

    impl MemoryBackend for StubMemoryBackend {
        fn store<'a>(
            &'a self,
            caller: &'a InternalCaller,
            req: StoreRequest,
        ) -> BoxFuture<'a, Result<StoreResult, MemoryError>> {
            let mut st = self.state.lock().unwrap();
            st.last_caller = Some(caller.clone());
            let err = st.backend_error.clone();
            Box::pin(async move {
                if let Some(msg) = err {
                    return Err(MemoryError::Backend(msg));
                }
                let subject_slug = EntitySlug::slugify(&req.subject.name)?.as_str().to_owned();
                let object_entity: Option<EntityInput> = req.object;
                let object_slug = match object_entity {
                    Some(obj) => EntitySlug::slugify(&obj.name)?.as_str().to_owned(),
                    None => subject_slug.clone(),
                };
                let (scope, tier, expires_at) = match req.placement {
                    MemoryPlacement::UserLongTerm => {
                        (MemoryScope::User, MemoryTier::LongTerm, None)
                    }
                    MemoryPlacement::AgentLongTerm => {
                        (MemoryScope::Agent, MemoryTier::LongTerm, None)
                    }
                    MemoryPlacement::AgentShortTerm { ttl_seconds } => (
                        MemoryScope::Agent,
                        MemoryTier::ShortTerm,
                        Some((Utc::now() + Duration::seconds(ttl_seconds as i64)).to_rfc3339()),
                    ),
                };
                Ok(StoreResult {
                    fact_id: "fact:stub1".to_owned(),
                    subject_slug,
                    object_slug,
                    predicate: req.predicate,
                    scope,
                    tier,
                    expires_at,
                    superseded_count: req.supersedes_fact_ids.len(),
                })
            })
        }

        fn recall<'a>(
            &'a self,
            caller: &'a InternalCaller,
            req: RecallRequest,
        ) -> BoxFuture<'a, Result<RecallResult, MemoryError>> {
            let mut st = self.state.lock().unwrap();
            st.last_caller = Some(caller.clone());
            let err = st.backend_error.clone();
            Box::pin(async move {
                if let Some(msg) = err {
                    return Err(MemoryError::Backend(msg));
                }
                let (scope, tier, expires_at) = match (req.scope, req.tier) {
                    (RecallScope::Agent, RecallTier::ShortTerm) => (
                        MemoryScope::Agent,
                        MemoryTier::ShortTerm,
                        Some("2026-01-02T00:00:00+00:00".to_owned()),
                    ),
                    (RecallScope::Agent, _) => (MemoryScope::Agent, MemoryTier::LongTerm, None),
                    _ => (MemoryScope::User, MemoryTier::LongTerm, None),
                };
                Ok(RecallResult {
                    entities: vec![EntityRecord {
                        slug: "tessera".to_owned(),
                        name: "Tessera".to_owned(),
                        kind: "project".to_owned(),
                        summary: "Agent platform".to_owned(),
                        scope,
                        expires_at: expires_at.clone(),
                    }],
                    facts: vec![FactRecord {
                        fact_id: "fact:stub1".to_owned(),
                        subject_slug: "jack".to_owned(),
                        predicate: "builds".to_owned(),
                        object_slug: "tessera".to_owned(),
                        statement: "Jack builds Tessera".to_owned(),
                        scope,
                        tier,
                        valid_from: "2026-01-01T00:00:00+00:00".to_owned(),
                        invalid_at: None,
                        expires_at,
                    }],
                })
            })
        }

        fn forget<'a>(
            &'a self,
            caller: &'a InternalCaller,
            req: ForgetRequest,
        ) -> BoxFuture<'a, Result<ForgetResult, MemoryError>> {
            let mut st = self.state.lock().unwrap();
            st.last_caller = Some(caller.clone());
            let err = st.backend_error.clone();
            Box::pin(async move {
                if let Some(msg) = err {
                    return Err(MemoryError::Backend(msg));
                }
                Ok(ForgetResult {
                    affected: 1,
                    hard: req.hard,
                })
            })
        }
    }

    fn test_app(memory: Option<Arc<dyn MemoryBackend>>) -> (Router, String) {
        let auth = Auth::memory(test_auth_config()).unwrap();
        let resource_url = format!("{RESOURCE_BASE}/mcp");
        let verifier = JwtVerifier::from_jwks_value(
            ISSUER,
            vec![RESOURCE_BASE.to_owned(), resource_url.clone()],
            &auth.jwks_json(),
        )
        .unwrap();
        let app = build_router(InternalMcpDeps {
            public_url: RESOURCE_BASE.to_owned(),
            oauth_issuer_url: ISSUER.to_owned(),
            required_scope: DEFAULT_REQUIRED_SCOPE.to_owned(),
            allowed_origins: Vec::new(),
            verifier,
            memory,
            shutdown: CancellationToken::new(),
        });
        let token = test_token_with_claims(
            "user-alice",
            "tessera-worker",
            &resource_url,
            DEFAULT_REQUIRED_SCOPE,
            Some("tessera-worker"),
            Some("bot-123"),
            120,
        );
        (app, token)
    }

    async fn call_mcp_full(
        app: &Router,
        token: &str,
        era: &str,
        method: &str,
        tool_name: Option<&str>,
        mut params: Value,
    ) -> (StatusCode, HeaderMap, Value) {
        if era == "2026-07-28" {
            params["_meta"] = tessera_core::mcp_protocol::build_request_meta(era, "t", "1");
        }
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header("mcp-protocol-version", era);
        if era == "2026-07-28" {
            builder = builder.header("mcp-method", method);
            if let Some(name) = tool_name {
                builder = builder.header("mcp-name", name);
            }
        }
        let req = builder
            .body(Body::from(
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": method,
                    "params": params,
                })
                .to_string(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        (status, headers, serde_json::from_slice(&bytes).unwrap())
    }

    async fn call_mcp(
        app: &Router,
        token: &str,
        era: &str,
        method: &str,
        tool_name: Option<&str>,
        params: Value,
    ) -> (StatusCode, Value) {
        let (status, _, body) = call_mcp_full(app, token, era, method, tool_name, params).await;
        (status, body)
    }

    fn valid_store_args() -> Value {
        json!({
            "subject": { "name": "Jack", "kind": "person" },
            "predicate": "builds",
            "object": { "name": "Tessera", "kind": "project" },
            "statement": "Jack builds Tessera",
            "user_id": "user-mallory",
            "agent_id": "bot-evil"
        })
    }

    #[tokio::test]
    async fn whoami_returns_verified_user_and_agent_id_and_ignores_spoof_args() {
        let auth = Auth::memory(test_auth_config()).unwrap();
        let resource_url = format!("{RESOURCE_BASE}/mcp");
        let verifier = JwtVerifier::from_jwks_value(
            ISSUER,
            vec![RESOURCE_BASE.to_owned(), resource_url.clone()],
            &auth.jwks_json(),
        )
        .unwrap();
        let app = build_router(InternalMcpDeps {
            public_url: RESOURCE_BASE.to_owned(),
            oauth_issuer_url: ISSUER.to_owned(),
            required_scope: DEFAULT_REQUIRED_SCOPE.to_owned(),
            allowed_origins: Vec::new(),
            verifier,
            memory: None,
            shutdown: CancellationToken::new(),
        });

        for (agent_id, expected_status) in [
            (Some("bot-123"), StatusCode::OK),
            (None, StatusCode::UNAUTHORIZED),
        ] {
            let token = test_token_with_claims(
                "user-alice",
                "tessera-worker",
                &resource_url,
                DEFAULT_REQUIRED_SCOPE,
                Some("tessera-worker"),
                agent_id,
                120,
            );
            let (status, headers, payload) = call_mcp_full(
                &app,
                &token,
                "2026-07-28",
                "tools/call",
                Some("whoami"),
                json!({
                    "name": "whoami",
                    "arguments": {
                        "user_id": "user-mallory",
                        "sub": "user-mallory",
                        "agent_id": "bot-evil"
                    }
                }),
            )
            .await;
            assert_eq!(status, expected_status);
            if expected_status == StatusCode::UNAUTHORIZED {
                assert!(headers.contains_key(header::WWW_AUTHENTICATE));
                continue;
            }
            let body = &payload["result"]["structuredContent"];
            assert_eq!(body["userId"], "user-alice");
            assert_eq!(body["sub"], "user-alice");
            assert_eq!(body["agentId"], "bot-123");
            assert_eq!(body["clientId"], "tessera-worker");
            assert_eq!(body["actSub"], "tessera-worker");
        }
    }

    #[tokio::test]
    async fn tools_list_toggles_memory_tools_and_preserves_public_cache_scope() {
        let (app_no_mem, token) = test_app(None);
        for era in ["2026-07-28", "2025-11-25"] {
            let (status, payload) =
                call_mcp(&app_no_mem, &token, era, "tools/list", None, json!({})).await;
            assert_eq!(status, StatusCode::OK);
            let names: Vec<&str> = payload["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap())
                .collect();
            assert_eq!(names, vec!["whoami"]);
            if era == "2026-07-28" {
                assert_eq!(payload["result"]["cacheScope"], "public");
            }
        }

        let (app_mem, token) = test_app(Some(Arc::new(StubMemoryBackend::default())));
        for era in ["2026-07-28", "2025-11-25"] {
            let (status, payload) =
                call_mcp(&app_mem, &token, era, "tools/list", None, json!({})).await;
            assert_eq!(status, StatusCode::OK);
            let names: Vec<&str> = payload["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap())
                .collect();
            assert_eq!(
                names,
                vec!["whoami", "memory_store", "memory_recall", "memory_forget"]
            );
            if era == "2026-07-28" {
                assert_eq!(payload["result"]["cacheScope"], "public");
            }
        }
    }

    #[tokio::test]
    async fn memory_tools_work_in_both_eras_and_use_verified_caller() {
        let stub = StubMemoryBackend::default();
        let (app, token) = test_app(Some(Arc::new(stub.clone())));

        for era in ["2026-07-28", "2025-11-25"] {
            let (status, store_resp) = call_mcp(
                &app,
                &token,
                era,
                "tools/call",
                Some("memory_store"),
                json!({ "name": "memory_store", "arguments": valid_store_args() }),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(store_resp["result"]["isError"], false);
            assert_eq!(
                store_resp["result"]["structuredContent"]["fact_id"],
                "fact:stub1"
            );
            assert_eq!(store_resp["result"]["structuredContent"]["scope"], "user");
            assert_eq!(
                store_resp["result"]["structuredContent"]["tier"],
                "long_term"
            );
            assert!(store_resp["result"]["structuredContent"]["expires_at"].is_null());
            let caller = stub.last_caller().expect("caller recorded");
            assert_eq!(caller.user_id, "user-alice");
            assert_eq!(caller.agent_id, "bot-123");

            let (status, recall_resp) = call_mcp(
                &app,
                &token,
                era,
                "tools/call",
                Some("memory_recall"),
                json!({
                    "name": "memory_recall",
                    "arguments": {
                        "query": "tessera",
                        "user_id": "user-mallory",
                        "agent_id": "bot-evil"
                    }
                }),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(recall_resp["result"]["isError"], false);
            assert_eq!(
                recall_resp["result"]["structuredContent"]["entities"][0]["slug"],
                "tessera"
            );
            assert_eq!(
                recall_resp["result"]["structuredContent"]["entities"][0]["scope"],
                "user"
            );
            assert_eq!(
                recall_resp["result"]["structuredContent"]["facts"][0]["scope"],
                "user"
            );
            assert_eq!(
                recall_resp["result"]["structuredContent"]["facts"][0]["tier"],
                "long_term"
            );
            let caller = stub.last_caller().expect("caller recorded");
            assert_eq!(caller.user_id, "user-alice");
            assert_eq!(caller.agent_id, "bot-123");

            let (status, forget_resp) = call_mcp(
                &app,
                &token,
                era,
                "tools/call",
                Some("memory_forget"),
                json!({
                    "name": "memory_forget",
                    "arguments": {
                        "fact_id": "fact:stub1",
                        "hard": true,
                        "user_id": "user-mallory",
                        "agent_id": "bot-evil"
                    }
                }),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(forget_resp["result"]["isError"], false);
            assert_eq!(forget_resp["result"]["structuredContent"]["affected"], 1);
            assert_eq!(forget_resp["result"]["structuredContent"]["hard"], true);
            let caller = stub.last_caller().expect("caller recorded");
            assert_eq!(caller.user_id, "user-alice");
            assert_eq!(caller.agent_id, "bot-123");
        }
    }

    #[tokio::test]
    async fn memory_tools_handle_invalid_input_backend_error_and_disabled() {
        let (app_disabled, token) = test_app(None);
        let (status, disabled_resp) = call_mcp(
            &app_disabled,
            &token,
            "2026-07-28",
            "tools/call",
            Some("memory_store"),
            json!({ "name": "memory_store", "arguments": valid_store_args() }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(disabled_resp["error"]["code"], -32602);
        assert_eq!(disabled_resp["error"]["message"], "Unknown tool");

        let (app_ok, token) = test_app(Some(Arc::new(StubMemoryBackend::default())));
        let (status, invalid_resp) = call_mcp(
            &app_ok,
            &token,
            "2026-07-28",
            "tools/call",
            Some("memory_store"),
            json!({ "name": "memory_store", "arguments": {} }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(invalid_resp["error"]["code"], -32602);
        assert!(
            invalid_resp["error"]["message"]
                .as_str()
                .unwrap()
                .contains("subject")
        );

        let (app_err, token) = test_app(Some(Arc::new(StubMemoryBackend::with_error("db down"))));
        let (status, backend_resp) = call_mcp(
            &app_err,
            &token,
            "2026-07-28",
            "tools/call",
            Some("memory_store"),
            json!({ "name": "memory_store", "arguments": valid_store_args() }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(backend_resp["result"]["isError"], true);
        assert_eq!(backend_resp["result"]["content"][0]["text"], "db down");
    }

    #[tokio::test]
    async fn memory_store_agent_short_term_notepad_defaults_predicate_and_self_edge() {
        let (app, token) = test_app(Some(Arc::new(StubMemoryBackend::default())));
        let (status, resp) = call_mcp(
            &app,
            &token,
            "2026-07-28",
            "tools/call",
            Some("memory_store"),
            json!({
                "name": "memory_store",
                "arguments": {
                    "subject": { "name": "Scratch Pad", "kind": "note" },
                    "statement": "Remember to check deploy logs",
                    "scope": "agent",
                    "tier": "short_term",
                    "ttl_seconds": 3600
                }
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resp["result"]["isError"], false);
        let body = &resp["result"]["structuredContent"];
        assert_eq!(body["scope"], "agent");
        assert_eq!(body["tier"], "short_term");
        assert_eq!(body["predicate"], "note");
        assert_eq!(body["subject_slug"], "scratch-pad");
        assert_eq!(body["object_slug"], body["subject_slug"]);
        let expires_at = body["expires_at"]
            .as_str()
            .expect("expires_at should be present for short_term");
        assert!(chrono::DateTime::parse_from_rfc3339(expires_at).is_ok());
    }

    #[tokio::test]
    async fn memory_store_rejects_user_short_term_and_legacy_visibility() {
        let (app, token) = test_app(Some(Arc::new(StubMemoryBackend::default())));

        let (status, user_short_resp) = call_mcp(
            &app,
            &token,
            "2026-07-28",
            "tools/call",
            Some("memory_store"),
            json!({
                "name": "memory_store",
                "arguments": {
                    "subject": { "name": "Jack", "kind": "person" },
                    "predicate": "prefers",
                    "object": { "name": "Tea", "kind": "preference" },
                    "statement": "Jack prefers tea",
                    "scope": "user",
                    "tier": "short_term"
                }
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(user_short_resp["error"]["code"], -32602);

        let (status, legacy_vis_resp) = call_mcp(
            &app,
            &token,
            "2026-07-28",
            "tools/call",
            Some("memory_store"),
            json!({
                "name": "memory_store",
                "arguments": {
                    "subject": { "name": "Jack", "kind": "person" },
                    "predicate": "builds",
                    "object": { "name": "Tessera", "kind": "project" },
                    "statement": "Jack builds Tessera",
                    "visibility": "shared"
                }
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(legacy_vis_resp["error"]["code"], -32602);
    }

    #[tokio::test]
    async fn memory_store_forwards_and_validates_supersedes_fact_ids() {
        let (app, token) = test_app(Some(Arc::new(StubMemoryBackend::default())));

        let (status, resp) = call_mcp(
            &app,
            &token,
            "2026-07-28",
            "tools/call",
            Some("memory_store"),
            json!({
                "name": "memory_store",
                "arguments": {
                    "subject": { "name": "SpringChicken", "kind": "person" },
                    "predicate": "has-name",
                    "object": { "name": "SpringChicken", "kind": "person" },
                    "statement": "User's name is SpringChicken",
                    "supersedes_fact_ids": ["fact:old1", "fact:old1", "fact:old2"]
                }
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resp["result"]["isError"], false);
        assert_eq!(resp["result"]["structuredContent"]["superseded_count"], 2);

        let (status, bad_resp) = call_mcp(
            &app,
            &token,
            "2026-07-28",
            "tools/call",
            Some("memory_store"),
            json!({
                "name": "memory_store",
                "arguments": {
                    "subject": { "name": "SpringChicken", "kind": "person" },
                    "statement": "User's name is SpringChicken",
                    "supersedes_fact_ids": ["   "]
                }
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bad_resp["error"]["code"], -32602);
    }
}
