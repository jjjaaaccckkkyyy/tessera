//! Dedicated HTTP/1.1 + HTTP/2 SSE gateway router serving `GET /v1/events` and
//! `GET /v1/outlets/{outlet_id}/events` with admission caps and staggered drain.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use chrono::Utc;
use serde_json::json;
use tessera_auth::{
    JwtVerifier, PUBLIC_SCOPES, VerifiedIdentity, protected_resource_metadata_router,
    www_authenticate_header,
};
use tessera_transport::{LiveSignal, LiveSubscription, Streams};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

const CORS_ALLOW_METHODS: &str = "GET, OPTIONS";
const CORS_ALLOW_HEADERS: &str = "authorization, x-id-token, last-event-id, x-request-id";
const CORS_EXPOSE_HEADERS: &str = "x-outlet-id, retry-after";
const RETRY_AFTER_SATURATED: &str = "5";

pub struct SseGatewayDeps {
    pub public_url: String,
    pub oauth_issuer_url: String,
    pub allowed_origins: Vec<String>,
    pub verifier: JwtVerifier,
    pub streams: Streams,
    pub max_connections: usize,
    pub drain_window: Duration,
    pub shutdown: CancellationToken,
}

struct AppState {
    deps: SseGatewayDeps,
    permits: Arc<Semaphore>,
    active_connections: Arc<AtomicUsize>,
}

struct ConnectionGuard {
    active: Arc<AtomicUsize>,
    _permit: OwnedSemaphorePermit,
}

impl ConnectionGuard {
    fn new(active: Arc<AtomicUsize>, permit: OwnedSemaphorePermit) -> Self {
        active.fetch_add(1, Ordering::Relaxed);
        Self {
            active,
            _permit: permit,
        }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Builds the standalone SSE gateway router including RFC 9728 metadata,
/// `/healthz`, and shutdown-aware `/readyz`.
pub fn build_router(deps: SseGatewayDeps) -> Router {
    let scopes = PUBLIC_SCOPES.iter().map(|s| (*s).to_owned()).collect();
    let prm_router = protected_resource_metadata_router(
        deps.public_url.clone(),
        vec![deps.oauth_issuer_url.clone()],
        scopes,
    );
    let allowed_origins = Arc::new(deps.allowed_origins.clone());
    let readiness_shutdown = deps.shutdown.clone();
    let max_connections = deps.max_connections.max(1);
    let state = Arc::new(AppState {
        deps,
        permits: Arc::new(Semaphore::new(max_connections)),
        active_connections: Arc::new(AtomicUsize::new(0)),
    });

    Router::new()
        .route("/v1/events", get(canonical_events))
        .route("/v1/outlets/{outlet_id}/events", get(outlet_events))
        .with_state(state)
        .route("/healthz", get(healthz))
        .route(
            "/readyz",
            get(move || {
                let shutdown = readiness_shutdown.clone();
                async move {
                    if shutdown.is_cancelled() {
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({"status": "draining"})),
                        )
                            .into_response()
                    } else {
                        (StatusCode::OK, Json(json!({"status": "ready"}))).into_response()
                    }
                }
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

async fn healthz() -> Response {
    (StatusCode::OK, Json(json!({"status": "ok"}))).into_response()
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

fn check_origin(state: &AppState, headers: &HeaderMap) -> Result<(), Box<Response>> {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return Ok(());
    };
    let Ok(origin_str) = origin.to_str() else {
        return Err(Box::new(forbidden_json("invalid origin")));
    };
    if origin_allowed(&state.deps.allowed_origins, origin_str).is_some() {
        return Ok(());
    }
    Err(Box::new(forbidden_json("origin not allowed")))
}

async fn authenticate(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<VerifiedIdentity, Box<Response>> {
    check_origin(state, headers)?;
    if let Some(identity) = state.deps.verifier.authenticate_identity(headers).await {
        return Ok(identity);
    }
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

fn acquire_connection_guard(state: &AppState) -> Result<ConnectionGuard, Box<Response>> {
    if state.deps.shutdown.is_cancelled() {
        return Err(Box::new(draining_response()));
    }
    match Arc::clone(&state.permits).try_acquire_owned() {
        Ok(permit) => Ok(ConnectionGuard::new(
            Arc::clone(&state.active_connections),
            permit,
        )),
        Err(_) => {
            log::warn!(
                max_connections = state.deps.max_connections,
                active = state.active_connections.load(Ordering::Relaxed);
                "sse gateway admission cap reached; rejecting connection with 503"
            );
            let mut resp = (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "server_saturated"})),
            )
                .into_response();
            resp.headers_mut().insert(
                header::RETRY_AFTER,
                HeaderValue::from_static(RETRY_AFTER_SATURATED),
            );
            Err(Box::new(resp))
        }
    }
}

async fn canonical_events(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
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
    let guard = match acquire_connection_guard(&state) {
        Ok(g) => g,
        Err(resp) => return *resp,
    };
    let outlet_id = match state
        .deps
        .streams
        .ensure_for_user(
            &identity.user_id,
            &identity.principal.sub,
            &identity.principal.client_id,
        )
        .await
    {
        Ok(id) => id,
        Err(error) => {
            log::warn!(
                error:%,
                user_id:% = identity.user_id;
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
        state.deps.drain_window,
        state.deps.shutdown.clone(),
        guard,
    )
    .await;
    if let Ok(hv) = HeaderValue::from_str(&outlet_id) {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-outlet-id"), hv);
    }
    resp
}

async fn outlet_events(
    State(state): State<Arc<AppState>>,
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
    let guard = match acquire_connection_guard(&state) {
        Ok(g) => g,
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
        Ok(Some(registered_agent)) if registered_agent == identity.user_id => {}
        Ok(Some(_)) | Ok(None) => return forbidden_json("outlet not owned by principal"),
        Err(error) => {
            log::warn!(
                error:%,
                outlet_id:% = outlet_id,
                user_id:% = identity.user_id;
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
        state.deps.drain_window,
        state.deps.shutdown.clone(),
        guard,
    )
    .await
}

async fn subscribe_or_fallback(streams: &Streams, outlet_id: &str) -> LiveSubscription {
    match streams.subscribe(outlet_id).await {
        Ok(sub) => sub,
        Err(error) => {
            log::warn!(
                error:%,
                outlet_id;
                "outlet live subscribe failed; falling back to polling"
            );
            LiveSubscription::none()
        }
    }
}

fn jitter_duration(max: Duration) -> Duration {
    let max_ms = max.as_millis() as u64;
    if max_ms == 0 {
        return Duration::ZERO;
    }
    let sampled = (uuid::Uuid::new_v4().as_u128() as u64) % (max_ms + 1);
    Duration::from_millis(sampled)
}

fn fallback_poll_delay(base_ms: u64, jitter_ms: u64) -> Duration {
    let jitter = if jitter_ms == 0 {
        0
    } else {
        (uuid::Uuid::new_v4().as_u128() as u64) % jitter_ms
    };
    Duration::from_millis(base_ms + jitter)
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

async fn wait_for_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(ts) => tokio::time::sleep_until(ts).await,
        None => std::future::pending::<()>().await,
    }
}

fn drain_retry_event() -> Event {
    let retry_ms = 250 + (uuid::Uuid::new_v4().as_u128() as u64) % 1_750;
    Event::default()
        .retry(Duration::from_millis(retry_ms))
        .comment("draining")
}

fn is_expired(expires_epoch_secs: u64) -> bool {
    Utc::now().timestamp() as u64 >= expires_epoch_secs
}

async fn stream_outlet_sse(
    streams: Streams,
    outlet_id: String,
    after: String,
    expires: u64,
    drain_window: Duration,
    shutdown: CancellationToken,
    guard: ConnectionGuard,
) -> Response {
    // Subscribe BEFORE reading durable history so zero live signals or fast writes are missed.
    let sub = subscribe_or_fallback(&streams, &outlet_id).await;
    stream_outlet_sse_with_sub(
        streams,
        sub,
        outlet_id,
        after,
        expires,
        drain_window,
        shutdown,
        guard,
    )
}

#[allow(clippy::too_many_arguments)]
fn stream_outlet_sse_with_sub(
    streams: Streams,
    mut sub: LiveSubscription,
    outlet_id: String,
    after: String,
    expires: u64,
    drain_window: Duration,
    shutdown: CancellationToken,
    guard: ConnectionGuard,
) -> Response {
    let expiry_deadline = tokio::time::Instant::now().checked_add(remaining_until_expiry(expires));
    let events = async_stream::stream! {
        let _guard = guard;
        let mut after = after;
        let mut drain_deadline: Option<tokio::time::Instant> = None;
        'outer: loop {
            if is_expired(expires) {
                break;
            }
            if shutdown.is_cancelled() && drain_deadline.is_none() {
                drain_deadline = Some(tokio::time::Instant::now() + jitter_duration(drain_window));
            }
            if drain_deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                yield Ok::<_, Infallible>(drain_retry_event());
                break 'outer;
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
                if is_expired(expires) {
                    break 'outer;
                }
                if shutdown.is_cancelled() && drain_deadline.is_none() {
                    drain_deadline = Some(tokio::time::Instant::now() + jitter_duration(drain_window));
                }
                if drain_deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                    yield Ok::<_, Infallible>(drain_retry_event());
                    break 'outer;
                }
                if sub.is_live() {
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled(), if drain_deadline.is_none() => {
                            drain_deadline = Some(tokio::time::Instant::now() + jitter_duration(drain_window));
                        }
                        () = wait_for_deadline(drain_deadline) => {
                            yield Ok::<_, Infallible>(drain_retry_event());
                            break 'outer;
                        }
                        () = wait_for_deadline(expiry_deadline) => break 'outer,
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
                        () = shutdown.cancelled(), if drain_deadline.is_none() => {
                            drain_deadline = Some(tokio::time::Instant::now() + jitter_duration(drain_window));
                        }
                        () = wait_for_deadline(drain_deadline) => {
                            yield Ok::<_, Infallible>(drain_retry_event());
                            break 'outer;
                        }
                        () = wait_for_deadline(expiry_deadline) => break 'outer,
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

fn bad_request_json(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error": "invalid_request", "message": message})),
    )
        .into_response()
}

fn forbidden_json(message: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({"error": "forbidden", "message": message})),
    )
        .into_response()
}

fn service_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error": "service_unavailable"})),
    )
        .into_response()
}

fn draining_response() -> Response {
    let mut resp = (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error": "draining"})),
    )
        .into_response();
    resp.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt as _;

    #[tokio::test(start_paused = true)]
    async fn stream_outlet_sse_with_non_live_sub_delivers_reply_via_bounded_polling() {
        let streams = Streams::memory();
        let outlet_id = streams
            .register("alice", "alice", "mcp-client")
            .await
            .unwrap();
        let expires = chrono::Utc::now().timestamp().max(0) as u64 + 300;
        let shutdown = CancellationToken::new();
        let permits = Arc::new(Semaphore::new(1));
        let permit = permits.try_acquire_owned().unwrap();
        let guard = ConnectionGuard::new(Arc::new(AtomicUsize::new(0)), permit);

        let resp = stream_outlet_sse_with_sub(
            streams.clone(),
            LiveSubscription::none(),
            outlet_id.clone(),
            "0-0".to_owned(),
            expires,
            Duration::ZERO,
            shutdown.clone(),
            guard,
        );
        let mut body = resp.into_body().into_data_stream();
        let mut next_fut = std::pin::pin!(body.next());

        // Advance past the initial read and first jittered fallback poll window (250..=299ms).
        tokio::task::yield_now().await;
        tokio::select! {
            item = &mut next_fut => panic!("unexpected SSE frame before reply: {item:?}"),
            _ = tokio::time::sleep(Duration::from_millis(320)) => {}
        }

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

        tokio::time::sleep(Duration::from_millis(320)).await;
        let chunk = next_fut
            .await
            .expect("expected polled SSE stream item")
            .expect("SSE body error");
        let text = std::str::from_utf8(&chunk).unwrap();
        assert!(text.contains("event: reply"), "got: {text}");
        assert!(text.contains("\"replyText\":\"polled-ok\""), "got: {text}");
        shutdown.cancel();
    }
}
