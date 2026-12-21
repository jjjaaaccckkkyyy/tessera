//! Standalone OAuth 2.1 / OIDC identity and authorization server router and
//! graceful-shutdown runner (`Auth::router()` + `/healthz` + `/readyz`).

use std::future::Future;
use std::time::Duration;

use axum::Router;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use tessera_auth::Auth;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// Builds the standalone `tessera-http` router serving strictly `Auth::router()`,
/// `/healthz`, and `/readyz`. Every retired REST intake route falls through to `404`.
pub fn build_router(auth: Auth, draining: CancellationToken) -> Router {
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
        .layer(axum::middleware::from_fn(http_request_span))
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
