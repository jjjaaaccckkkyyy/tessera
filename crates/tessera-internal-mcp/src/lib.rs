//! Stateless OAuth-protected internal MCP Streamable HTTP resource server.

pub mod config;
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
                        tools_list_payload(),
                        CATALOG_TTL_MS,
                        CacheScope::Public,
                        SERVER_NAME,
                        env!("CARGO_PKG_VERSION"),
                    ),
                )),
            )
                .into_response(),
            "tools/call" => handle_tool_call(&caller, era, id, &req.params),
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
        "tools/list" => {
            (StatusCode::OK, Json(rpc_result(id, tools_list_payload()))).into_response()
        }
        "tools/call" => handle_tool_call(&caller, era, id, &req.params),
        _ => (
            StatusCode::OK,
            Json(rpc_error(id, -32601, "Method not found")),
        )
            .into_response(),
    }
}

fn tools_list_payload() -> Value {
    json!({
        "tools": [{
            "name": "whoami",
            "description": "Return the verified OAuth user and agent identity for the current request",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }
        }]
    })
}

fn handle_tool_call(
    caller: &InternalCaller,
    era: ProtocolEra,
    id: Value,
    params: &Value,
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
        _ => (StatusCode::OK, Json(rpc_error(id, -32602, "Unknown tool"))).into_response(),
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
    use axum::body::Body;
    use axum::http::{Method, Request};
    use tessera_auth::{Auth, test_auth_config, test_token_with_claims};
    use tower::ServiceExt;

    #[tokio::test]
    async fn whoami_returns_verified_user_and_agent_id_and_ignores_spoof_args() {
        let auth = Auth::memory(test_auth_config()).unwrap();
        let resource_base = "http://127.0.0.1:18093";
        let resource_url = format!("{resource_base}/mcp");
        let verifier = JwtVerifier::from_jwks_value(
            "https://tessera.test",
            vec![resource_base.to_owned(), resource_url.clone()],
            &auth.jwks_json(),
        )
        .unwrap();
        let app = build_router(InternalMcpDeps {
            public_url: resource_base.to_owned(),
            oauth_issuer_url: "https://tessera.test".to_owned(),
            required_scope: DEFAULT_REQUIRED_SCOPE.to_owned(),
            allowed_origins: Vec::new(),
            verifier,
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
            let req = Request::builder()
                .method(Method::POST)
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "tools/call")
                .header("mcp-name", "whoami")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "whoami",
                            "arguments": {
                                "user_id": "user-mallory",
                                "sub": "user-mallory",
                                "agent_id": "bot-evil",
                                "bot_id": "bot-evil"
                            },
                            "_meta": tessera_core::mcp_protocol::build_request_meta(
                                "2026-07-28",
                                "t",
                                "1",
                            )
                        }
                    })
                    .to_string(),
                ))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), expected_status);
            if expected_status == StatusCode::UNAUTHORIZED {
                assert!(resp.headers().contains_key(header::WWW_AUTHENTICATE));
                continue;
            }
            let bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024)
                .await
                .unwrap();
            let payload: Value = serde_json::from_slice(&bytes).unwrap();
            let body = &payload["result"]["structuredContent"];
            assert_eq!(body["userId"], "user-alice");
            assert_eq!(body["sub"], "user-alice");
            assert_eq!(body["agentId"], "bot-123");
            assert_eq!(body["clientId"], "tessera-worker");
            assert_eq!(body["actSub"], "tessera-worker");
        }
    }
}
