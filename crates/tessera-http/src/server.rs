//! Standalone OAuth 2.1 / OIDC identity and authorization server router and
//! graceful-shutdown runner (`Auth::router()` + `/healthz` + `/readyz`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::Router;
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use tessera_auth::{AgentOwnershipChecker, Auth};
use tessera_core::keys::Keys;
use tessera_store::workspace::WorkspaceStore;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct WorkspaceAgentOwnershipChecker(WorkspaceStore);

impl AgentOwnershipChecker for WorkspaceAgentOwnershipChecker {
    fn owns_agent<'a>(
        &'a self,
        user_id: &'a str,
        agent_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<bool>> + Send + 'a>> {
        Box::pin(async move {
            self.0
                .get_agent(user_id, agent_id)
                .await
                .map(|bot| bot.is_some())
                .map_err(anyhow::Error::from)
        })
    }
}

use crate::config::{HttpArgs, HttpConfig};

pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

const CORS_ALLOW_METHODS: &str = "GET, POST, PATCH, DELETE, OPTIONS";
const CORS_ALLOW_HEADERS: &str =
    "content-type, authorization, x-csrf-token, x-id-token, x-request-id";

/// Builds the standalone `tessera-http` router serving strictly `Auth::router()`,
/// `/healthz`, and `/readyz`. Every retired REST intake route falls through to `404`.
///
/// Allows credentialed CORS for loopback origins (`http(s)://localhost[:port]`,
/// `http(s)://127.0.0.1[:port]`) and `auth.origin()`.
pub fn build_router(auth: Auth, draining: CancellationToken) -> Router {
    let origin = auth.origin().to_owned();
    build_router_with_origin(auth, draining, Some(origin))
}

/// Builds the standalone `tessera-http` router with an explicit optional
/// allowed CORS origin (normalized without trailing slash), in addition to
/// loopback origins.
pub fn build_router_with_origin(
    auth: Auth,
    draining: CancellationToken,
    allowed_origin: Option<String>,
) -> Router {
    let normalized_origin = allowed_origin
        .map(|o| normalize_origin(&o))
        .filter(|o| !o.is_empty());
    auth.router()
        .route(
            "/healthz",
            get(|| async { respond(StatusCode::OK, json!({"status": "ok"})) }),
        )
        .route(
            "/readyz",
            get(|| async { respond(StatusCode::OK, json!({"status": "ready"})) }),
        )
        .fallback(|| async {
            log::debug!("tessera-http route not found");
            closing(StatusCode::NOT_FOUND, json!({"error": "not found"}))
        })
        .layer(axum::middleware::from_fn(request_timeout))
        .layer(axum::middleware::from_fn(
            move |request: Request, next: axum::middleware::Next| {
                let draining = draining.clone();
                async move {
                    if draining.is_cancelled() {
                        log::debug!("tessera-http rejected request while draining");
                        return closing(
                            StatusCode::SERVICE_UNAVAILABLE,
                            json!({"error": "draining"}),
                        );
                    }
                    next.run(request).await
                }
            },
        ))
        .layer(axum::middleware::from_fn(
            move |request: Request, next: axum::middleware::Next| {
                let normalized_origin = normalized_origin.clone();
                async move { cors_layer(request, next, normalized_origin.as_deref()).await }
            },
        ))
        .layer(axum::middleware::from_fn(http_request_span))
}

fn normalize_origin(raw: &str) -> String {
    raw.trim().trim_end_matches('/').to_owned()
}

fn is_loopback_origin(origin: &str) -> bool {
    let rest = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"));
    let Some(authority) = rest else {
        return false;
    };
    if authority.contains(['/', '?', '#', '@']) {
        return false;
    }
    let host = match authority.split_once(':') {
        Some((h, port)) => {
            if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
            h
        }
        None => authority,
    };
    matches!(host, "localhost" | "127.0.0.1")
}

fn check_allowed_origin(headers: &HeaderMap, allowed_origin: Option<&str>) -> OriginCheck {
    let Some(raw) = headers.get(header::ORIGIN) else {
        return OriginCheck::Absent;
    };
    let Ok(origin_str) = raw.to_str() else {
        return OriginCheck::Rejected;
    };
    let normalized = normalize_origin(origin_str);
    if normalized.is_empty() || normalized == "*" {
        return OriginCheck::Rejected;
    }
    if is_loopback_origin(&normalized) || allowed_origin == Some(normalized.as_str()) {
        OriginCheck::Allowed(normalized)
    } else {
        OriginCheck::Rejected
    }
}

enum OriginCheck {
    Absent,
    Allowed(String),
    Rejected,
}

async fn cors_layer(
    request: Request,
    next: axum::middleware::Next,
    allowed_origin: Option<&str>,
) -> Response {
    let check = check_allowed_origin(request.headers(), allowed_origin);
    if request.method() == Method::OPTIONS {
        return match check {
            OriginCheck::Allowed(origin) => {
                let mut resp = StatusCode::NO_CONTENT.into_response();
                let headers = resp.headers_mut();
                if let Ok(hv) = HeaderValue::from_str(&origin) {
                    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, hv);
                    headers.insert(
                        header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                        HeaderValue::from_static("true"),
                    );
                }
                headers.insert(
                    header::ACCESS_CONTROL_ALLOW_METHODS,
                    HeaderValue::from_static(CORS_ALLOW_METHODS),
                );
                headers.insert(
                    header::ACCESS_CONTROL_ALLOW_HEADERS,
                    HeaderValue::from_static(CORS_ALLOW_HEADERS),
                );
                headers.insert(header::VARY, HeaderValue::from_static("Origin"));
                resp
            }
            OriginCheck::Absent => {
                let mut resp = StatusCode::NO_CONTENT.into_response();
                resp.headers_mut()
                    .insert(header::VARY, HeaderValue::from_static("Origin"));
                resp
            }
            OriginCheck::Rejected => {
                let mut resp = respond(
                    StatusCode::FORBIDDEN,
                    json!({"error": "origin not allowed"}),
                );
                resp.headers_mut()
                    .insert(header::VARY, HeaderValue::from_static("Origin"));
                resp
            }
        };
    }

    let mut resp = next.run(request).await;
    let headers = resp.headers_mut();
    headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    if let OriginCheck::Allowed(origin) = check
        && let Ok(hv) = HeaderValue::from_str(&origin)
    {
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, hv);
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
            HeaderValue::from_static("true"),
        );
    }
    resp
}

pub async fn run(args: HttpArgs) -> anyhow::Result<()> {
    let config = HttpConfig::from_args(&args)?;

    tessera_observability::init_logging(tessera_observability::DEFAULT_LOG_FILTER)?;

    let mut auth_config: tessera_auth::AuthConfig = serde_json::from_slice(
        &tokio::fs::read(&config.auth_config_file)
            .await
            .context("reading AUTH_CONFIG_FILE")?,
    )
    .map_err(|_| anyhow::anyhow!("invalid AUTH_CONFIG_FILE"))?;
    config.apply_overrides(&mut auth_config);

    let mut aws_loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(endpoint) = &config.endpoint_url {
        aws_loader = aws_loader.endpoint_url(endpoint);
    }
    let sdk = aws_loader.load().await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);

    let kms = if let Some(kms_endpoint) = &config.kms_endpoint_url {
        let kms_sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .endpoint_url(kms_endpoint)
            .load()
            .await;
        aws_sdk_kms::Client::new(&kms_sdk)
    } else {
        aws_sdk_kms::Client::new(&sdk)
    };

    let workspace_store = WorkspaceStore::dynamodb(
        db.clone(),
        &config.context_table,
        Keys::with_prefix(&config.redis_key_prefix),
    );
    let auth = tessera_auth::Auth::new_with_kms(auth_config, db, kms)
        .await?
        .with_agent_ownership_checker(Arc::new(WorkspaceAgentOwnershipChecker(workspace_store)));

    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.set_keepalive(true)?;
    socket.bind(format!("0.0.0.0:{}", config.port).parse()?)?;
    let listener = socket
        .listen(1024)
        .with_context(|| format!("binding tessera-http port {}", config.port))?;
    let port = listener.local_addr()?.port();
    log::info!(port; "tessera-http listening");

    serve(listener, auth, shutdown_signal())
        .await
        .context("serving tessera-http")
}

async fn shutdown_signal() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
    log::info!("shutdown requested; draining tessera-http");
}

pub async fn serve(
    listener: TcpListener,
    auth: Auth,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let draining = CancellationToken::new();
    let trigger = draining.clone();
    let router = build_router(auth, draining.clone());
    let serving = axum::serve(listener, router).with_graceful_shutdown(async move {
        shutdown.await;
        trigger.cancel();
    });
    let mut server = std::pin::pin!(std::future::IntoFuture::into_future(serving));
    tokio::select! {
        result = &mut server => return result,
        _ = draining.cancelled() => (),
    }
    match tokio::time::timeout(SHUTDOWN_TIMEOUT, server).await {
        Ok(result) => result,
        Err(_) => {
            log::warn!("tessera-http shutdown exceeded its cap; open connections are abandoned");
            Ok(())
        }
    }
}

pub async fn http_request_span(request: Request, next: axum::middleware::Next) -> Response {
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

pub async fn request_timeout(request: Request, next: axum::middleware::Next) -> Response {
    match tokio::time::timeout(REQUEST_TIMEOUT, next.run(request)).await {
        Ok(response) => response,
        Err(_) => {
            log::debug!("http request timed out");
            respond(
                StatusCode::REQUEST_TIMEOUT,
                json!({"error": "request timeout"}),
            )
        }
    }
}

fn respond(status: StatusCode, body: Value) -> Response {
    (status, axum::Json(body)).into_response()
}

fn closing(status: StatusCode, body: Value) -> Response {
    let mut response = respond(status, body);
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use tessera_core::workspace::AgentRecord;

    #[tokio::test]
    async fn workspace_agent_ownership_checker_enforces_user_isolation() {
        let store = WorkspaceStore::memory(Keys::with_prefix("test-http:"));
        let bot = |id: &str| AgentRecord {
            agent_id: id.to_owned(),
            handle: id.to_owned(),
            name: id.to_owned(),
            role: "assistant".to_owned(),
            service: None,
            model: None,
            effort: None,
            avatar_color: "#89b4fa".to_owned(),
            created_at_ms: 1,
            updated_at_ms: 1,
        };
        store
            .put_agent("user-alice", &bot("bot-alpha"))
            .await
            .unwrap();
        store.put_agent("user-bob", &bot("bot-bob")).await.unwrap();

        let checker = WorkspaceAgentOwnershipChecker(store);
        assert!(checker.owns_agent("user-alice", "bot-alpha").await.unwrap());
        assert!(!checker.owns_agent("user-alice", "bot-bob").await.unwrap());
        assert!(
            !checker
                .owns_agent("user-alice", "bot-missing")
                .await
                .unwrap()
        );
    }
}
