//! The intake door: `POST /v1/envelopes` authenticated by `x-api-key`,
//! validated into a normalized Envelope, and handed to an [`Inlet`], plus
//! `GET /v1/tasks/:agentId` listing the agent's live tasks and
//! `POST /v1/envelopes/:messageId/steering` storing caller steering sets.
//!
//! Early rejects run before the body is read, in this order: draining 503,
//! 404, 401, declared or streamed 413. They all answer `Connection: close`
//! because the unread body makes the connection unusable for keep-alive.
//! The tasks route never reads a body: after auth it lists (or answers an
//! empty list when no task seam is wired).
mod inlet;

use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;

use crate::claim_check::{CLAIM_CHECK_MAX_BODY_BYTES, SQS_INLINE_BYTES};
use crate::config::{InferenceConfig, IntakeConfig, IntakeKey};
use crate::envelope::validate_envelope;
use crate::steering::{AppendOutcome, STEERING_CAP, SteeringDeps, validate_steering_body};
use crate::task::TaskLister;

pub use inlet::{Inlet, InletKnobs, InletOutcome, Push, SqsInlet, release_claim};

pub const ENVELOPES_PATH: &str = "/v1/envelopes";
/// The tasks route prefix; the agent id is the single segment after it.
/// Unlike the source daemon (which 404s non-UUID mind ids), any non-empty
/// decoded segment lists: Tessera agent ids are opaque, not UUIDs.
pub const TASKS_PREFIX: &str = "/v1/tasks/";
/// How far ahead of the door's clock a producer's `queuedAt` may be.
pub const QUEUED_AT_MAX_SKEW_MS: i64 = 60_000;
const INFLIGHT_RETRY_AFTER: &str = "1";
const SATURATED_RETRY_AFTER: &str = "5";

pub struct Door<I> {
    inner: Arc<DoorInner<I>>,
}

impl<I> Clone for Door<I> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct DoorInner<I> {
    config: IntakeConfig,
    inference: InferenceConfig,
    inlet: I,
    key_digests: Vec<[u8; 32]>,
    draining: AtomicBool,
    tasks: Mutex<Option<TasksSeam>>,
    steering: Mutex<Option<SteeringDeps>>,
}

/// The door's task-list read seam: a lister plus the door-level cap. The
/// registry already caps at its own limit; the door re-slices so scripted
/// listers stay bounded too.
#[derive(Clone)]
struct TasksSeam {
    lister: Arc<dyn TaskLister>,
    max: usize,
}

fn digest(value: &[u8]) -> [u8; 32] {
    Sha256::digest(value).into()
}

impl<I: Inlet> Door<I> {
    pub fn new(config: IntakeConfig, inference: InferenceConfig, inlet: I) -> Self {
        let key_digests = config
            .keys
            .iter()
            .map(|k| digest(k.key.as_bytes()))
            .collect();
        Self {
            inner: Arc::new(DoorInner {
                config,
                inference,
                inlet,
                key_digests,
                draining: AtomicBool::new(false),
                tasks: Mutex::new(None),
                steering: Mutex::new(None),
            }),
        }
    }

    /// Wires the task-list read seam: `GET /v1/tasks/:agentId` lists through
    /// it (capped at `max`), and lister failures answer 503. Without a seam
    /// the route answers an empty list.
    pub fn with_tasks(&self, lister: Arc<dyn TaskLister>, max: usize) -> Self {
        *self.inner.tasks.lock().expect("tasks seam lock") = Some(TasksSeam { lister, max });
        self.clone()
    }

    /// Wires the steering write seam: `POST /v1/envelopes/:messageId/steering`
    /// appends through it. Without a seam the route fails closed with 503.
    pub fn with_steering(&self, deps: SteeringDeps) -> Self {
        *self.inner.steering.lock().expect("steering seam lock") = Some(deps);
        self.clone()
    }

    pub fn router(&self) -> Router {
        Router::new()
            .fallback(handle::<I>)
            .layer(axum::middleware::from_fn(request_timeout))
            .with_state(self.clone())
    }

    /// From now on every request answers `503 draining`.
    pub fn start_draining(&self) {
        self.inner.draining.store(true, Ordering::SeqCst);
    }

    pub fn is_draining(&self) -> bool {
        self.inner.draining.load(Ordering::SeqCst)
    }

    fn body_cap(&self) -> usize {
        if self.inner.inlet.claim_check_enabled() {
            CLAIM_CHECK_MAX_BODY_BYTES
        } else {
            SQS_INLINE_BYTES
        }
    }

    /// Exactly one `x-api-key`, compared by digest in constant time against
    /// every registered key so neither the match nor its index leaks.
    fn authenticate(&self, headers: &HeaderMap) -> Option<&IntakeKey> {
        let mut presented = headers.get_all("x-api-key").iter();
        let (Some(value), None) = (presented.next(), presented.next()) else {
            return None;
        };
        let presented = digest(value.as_bytes());
        let mut found = None;
        for (i, key) in self.inner.key_digests.iter().enumerate() {
            if bool::from(key.ct_eq(&presented)) {
                found = Some(i);
            }
        }
        found.map(|i| &self.inner.config.keys[i])
    }

    async fn answer(&self, request: Request) -> Response {
        if self.is_draining() {
            return closing(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "draining"}),
            );
        }
        if request.method() == Method::POST
            && request.uri().query().is_none()
            && let Some(route) = steering_route(request.uri().path())
        {
            return self.answer_steering(route, request).await;
        }
        if let Some(route) = tasks_route(request.uri()) {
            return self.answer_tasks(route, request).await;
        }
        let uri = request.uri();
        if request.method() != Method::POST || uri.path() != ENVELOPES_PATH || uri.query().is_some()
        {
            return closing(StatusCode::NOT_FOUND, json!({"error": "not found"}));
        }
        let Some(caller) = self.authenticate(request.headers()) else {
            return closing(StatusCode::UNAUTHORIZED, json!({"error": "unauthorized"}));
        };
        let cap = self.body_cap();
        let declared = request
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        if declared.is_some_and(|len| len > cap as u64) {
            return closing(StatusCode::PAYLOAD_TOO_LARGE, self.body_cap_detail());
        }
        let body = match read_capped(request.into_body(), cap).await {
            Ok(body) => body,
            Err(BodyError::TooLarge) => {
                return closing(StatusCode::PAYLOAD_TOO_LARGE, self.body_cap_detail());
            }
            Err(BodyError::Broken(error)) => {
                tracing::debug!(%error, "intake request body could not be read");
                return closing(StatusCode::BAD_REQUEST, json!({"error": "bad request"}));
            }
        };
        let threshold = self.inner.config.body_warn_bytes;
        if body.len() > threshold {
            tracing::warn!(bytes = body.len(), threshold, caller = %caller.name, "intake body exceeds warn threshold");
        }
        self.admit(caller, &body).await
    }

    fn body_cap_detail(&self) -> Value {
        if self.inner.inlet.claim_check_enabled() {
            payload_too_large(&format!(
                "request body exceeds maximum size of {CLAIM_CHECK_MAX_BODY_BYTES} bytes"
            ))
        } else {
            inline_bound_detail()
        }
    }

    async fn admit(&self, caller: &IntakeKey, body: &[u8]) -> Response {
        let wire: Value = match serde_json::from_slice(body) {
            Ok(wire) => wire,
            Err(error) => return schema_error(&error.to_string()),
        };
        let mut envelope = match validate_envelope(&wire, &self.inner.inference.default_route) {
            Ok(envelope) => envelope,
            Err(detail) => return schema_error(&detail),
        };
        // Ferry the intake span into the envelope when the producer did not
        // bring its own: the drain parents the attempt root onto it so one
        // trace spans intake, generation, and settle.
        if envelope.traceparent().is_none() {
            use opentelemetry::trace::TraceContextExt as _;
            let context = opentelemetry::Context::current()
                .span()
                .span_context()
                .clone();
            if context.is_valid() {
                envelope.set_traceparent(format!(
                    "00-{}-{}-{:02x}",
                    context.trace_id(),
                    context.span_id(),
                    context.trace_flags().to_u8()
                ));
            }
        }
        if let Some(path) = envelope.actor_path()
            && !caller.actor
        {
            return schema_error(&format!(
                "{path}: caller '{}' is not actor-enabled",
                caller.name
            ));
        }
        if queued_in_future(envelope.queued_at(), Utc::now()) {
            return schema_error("queuedAt: queuedAt must be at most 60 seconds in the future");
        }
        // Every selected leg needs its key, and every selected Isoquant
        // model must take the effective effort: per-leg 400s, like the
        // source intake, never a blanket service rejection.
        let inference = &self.inner.inference;
        let policy = envelope.inference_policy();
        if let Some(missing) = crate::envelope::missing_route_credential(
            &policy,
            inference.openrouter_api_key.as_deref(),
            inference.isoquant_api_key.as_deref(),
        ) {
            return schema_error(&format!("inference: {missing}"));
        }
        let asked_effort = envelope
            .effort()
            .and_then(|word| word.parse::<crate::generation::Effort>().ok());
        let defaults = crate::envelope::InferenceSettingsDefaults {
            effort_default: inference.effort_default,
            effort_max: inference.effort_max,
            max_output_tokens: inference.max_output_tokens,
            temperature: inference.temperature,
        };
        if let Some(issue) = crate::envelope::incompatible_effort_for(&policy, |route| {
            crate::envelope::resolve_route_settings(
                route,
                asked_effort,
                envelope.max_output_tokens(),
                envelope.temperature(),
                defaults,
            )
            .effort
        }) {
            return schema_error(&format!("inference: {issue}"));
        }
        let envelope_json = envelope.to_json();
        let bytes = envelope_json.len();
        if self.inner.inlet.claim_check_enabled() && bytes > CLAIM_CHECK_MAX_BODY_BYTES {
            return respond(
                StatusCode::PAYLOAD_TOO_LARGE,
                payload_too_large(&format!(
                    "normalized envelope exceeds maximum size of {CLAIM_CHECK_MAX_BODY_BYTES} bytes"
                )),
            );
        }
        let push = Push {
            message_id: envelope.message_id().to_owned(),
            agent_id: envelope.agent_id().to_owned(),
            interface_id: envelope.interface_id().to_owned(),
            envelope_json,
        };
        let (message_id, agent_id, interface_id) = (
            push.message_id.clone(),
            push.agent_id.clone(),
            push.interface_id.clone(),
        );
        let outcome = self.inner.inlet.push(push).await;
        let span = tracing::info_span!("intake", %message_id, %agent_id, %interface_id, bytes);
        let _entered = span.enter();
        match outcome {
            InletOutcome::Accepted { promote_failed } => {
                if promote_failed {
                    tracing::warn!(
                        "intake seen-mark promote failed; retries inside the claim lease answer inflight"
                    );
                }
                tracing::info!(caller = %caller.name, "intake accepted envelope");
                respond(StatusCode::ACCEPTED, json!({"duplicate": false}))
            }
            InletOutcome::Duplicate => {
                tracing::info!(caller = %caller.name, "intake absorbed duplicate envelope");
                respond(StatusCode::ACCEPTED, json!({"duplicate": true}))
            }
            InletOutcome::Inflight => retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "inlet unreachable"}),
                INFLIGHT_RETRY_AFTER,
            ),
            InletOutcome::Saturated { depth } => {
                tracing::warn!(
                    depth,
                    max_backlog = self.inner.config.max_backlog,
                    "intake backlog saturated"
                );
                retry_after(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": "backlog saturated"}),
                    SATURATED_RETRY_AFTER,
                )
            }
            InletOutcome::Oversize => respond(StatusCode::PAYLOAD_TOO_LARGE, inline_bound_detail()),
            InletOutcome::Unreachable {
                rollback_failed_key,
            } => {
                if let Some(key) = rollback_failed_key {
                    tracing::warn!(%key, "intake claim-check rollback failed; the object is orphaned");
                }
                respond(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": "inlet unreachable"}),
                )
            }
        }
    }
    /// Answers `GET /v1/tasks/:agentId`. Order mirrors the envelopes path:
    /// malformed route and wrong method 404 before auth, unknown agents read
    /// as empty, and a lister failure is a 503.
    async fn answer_tasks(&self, route: TasksRoute, request: Request) -> Response {
        let TasksRoute::Agent(agent_id) = route else {
            return closing(StatusCode::NOT_FOUND, json!({"error": "not found"}));
        };
        if request.method() != Method::GET {
            return closing(StatusCode::NOT_FOUND, json!({"error": "not found"}));
        }
        if self.authenticate(request.headers()).is_none() {
            return closing(StatusCode::UNAUTHORIZED, json!({"error": "unauthorized"}));
        }
        let Some(seam) = self.inner.tasks.lock().expect("tasks seam lock").clone() else {
            return respond(StatusCode::OK, json!({"tasks": []}));
        };
        match seam.lister.list_live(agent_id).await {
            Ok(mut items) => {
                items.truncate(seam.max);
                respond(StatusCode::OK, json!({"tasks": items}))
            }
            Err(error) => {
                tracing::warn!(%error, "task lister failed");
                respond(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": "inlet unreachable"}),
                )
            }
        }
    }

    /// Answers `POST /v1/envelopes/:messageId/steering`. Order mirrors the
    /// envelopes path: malformed route 404s and bad keys 401 before the body
    /// is read; the 400 table, the settled/cap 409s, and the 202 accept ride
    /// the same voices as the source door. The append and its expiry are one
    /// Lua step, and anything Redis refuses fails closed with 503.
    async fn answer_steering(&self, route: SteeringRoute, request: Request) -> Response {
        let SteeringRoute::Message(message_id) = route else {
            return closing(StatusCode::NOT_FOUND, json!({"error": "not found"}));
        };
        let Some(caller) = self.authenticate(request.headers()) else {
            return closing(StatusCode::UNAUTHORIZED, json!({"error": "unauthorized"}));
        };
        let declared = request
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        if declared.is_some_and(|len| len > SQS_INLINE_BYTES as u64) {
            return closing(StatusCode::PAYLOAD_TOO_LARGE, steering_too_large());
        }
        let body = match read_capped(request.into_body(), SQS_INLINE_BYTES).await {
            Ok(body) => body,
            Err(BodyError::TooLarge) => {
                return closing(StatusCode::PAYLOAD_TOO_LARGE, steering_too_large());
            }
            Err(BodyError::Broken(error)) => {
                tracing::debug!(%error, "intake request body could not be read");
                return closing(StatusCode::BAD_REQUEST, json!({"error": "bad request"}));
            }
        };
        let threshold = self.inner.config.body_warn_bytes;
        if body.len() > threshold {
            tracing::warn!(bytes = body.len(), threshold, caller = %caller.name, "intake body exceeds warn threshold");
        }
        let wire: Value = match serde_json::from_slice(&body) {
            Ok(wire) => wire,
            Err(error) => return schema_error(&error.to_string()),
        };
        let Some(deps) = self
            .inner
            .steering
            .lock()
            .expect("steering seam lock")
            .clone()
        else {
            tracing::error!("steering route has no write seam — failing closed");
            return respond(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "inlet unreachable"}),
            );
        };
        let entry = match validate_steering_body(&wire, deps.knobs.max_text_bytes) {
            Ok(entry) => entry,
            Err(detail) => return schema_error(&detail),
        };
        match crate::steering::append(
            &mut deps.redis.clone(),
            &deps.keys,
            &message_id,
            &entry,
            &deps.knobs,
        )
        .await
        {
            Ok(AppendOutcome::Accepted) | Ok(AppendOutcome::Duplicate) => {
                tracing::info!(message_id = %message_id, steering_id = %entry.steering_id, bytes = entry.text.len(), "intake accepted steering");
                respond(StatusCode::ACCEPTED, json!({"accepted": true}))
            }
            Ok(AppendOutcome::Settled) => {
                tracing::warn!(message_id = %message_id, steering_id = %entry.steering_id, "intake refused steering: push settled");
                respond(StatusCode::CONFLICT, json!({"error": "settled"}))
            }
            Ok(AppendOutcome::Overflow) => {
                tracing::warn!(message_id = %message_id, steering_id = %entry.steering_id, cap = STEERING_CAP, "steering set cap reached — rejecting steer");
                respond(
                    StatusCode::CONFLICT,
                    json!({"error": "steering cap exceeded"}),
                )
            }
            Err(error) => {
                tracing::error!(%error, "intake could not reach the inlet");
                respond(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": "inlet unreachable"}),
                )
            }
        }
    }
}

async fn handle<I: Inlet>(State(door): State<Door<I>>, request: Request) -> Response {
    door.answer(request).await
}

/// One request's ceiling: a slowloris body or a wedged downstream answers
/// 408 instead of holding a connection forever. Past the cap the handler
/// future is dropped; a claim already taken expires on its own lease, so a
/// retry lands clean.
async fn request_timeout(request: Request, next: axum::middleware::Next) -> Response {
    match tokio::time::timeout(INTAKE_REQUEST_TIMEOUT, next.run(request)).await {
        Ok(response) => response,
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            axum::Json(json!({"error": "request timeout"})),
        )
            .into_response(),
    }
}

/// One request's ceiling: slowloris bodies and wedged downstreams answer
/// 408 instead of holding a connection forever. Above the claim-check PUT
/// cap so a slow 16 MiB upload still fits.
pub const INTAKE_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
/// How long the door waits for in-flight requests after shutdown starts
/// before abandoning open connections. Uploads already cancel at shutdown,
/// so this only bounds slow bodies draining.
pub const INTAKE_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// What the tasks path parsed to: one decoded agent id, or a route that can
/// only 404 (malformed encoding, an empty id, a nested path, or a query).
enum TasksRoute {
    Agent(String),
    Malformed,
}

/// Matches `/v1/tasks/:agentId` shapes: exactly one segment under the
/// prefix, no query string. Anything else is not a tasks route at all and
/// falls through to the envelopes 404.
fn tasks_route(uri: &axum::http::Uri) -> Option<TasksRoute> {
    let path = uri.path();
    if path == "/v1/tasks" || path == "/v1/tasks/" {
        return None;
    }
    let rest = path.strip_prefix(TASKS_PREFIX)?;
    if rest.is_empty() || rest.contains('/') || uri.query().is_some() {
        return Some(TasksRoute::Malformed);
    }
    match percent_decode(rest) {
        Some(agent_id) if !agent_id.is_empty() => Some(TasksRoute::Agent(agent_id)),
        _ => Some(TasksRoute::Malformed),
    }
}

/// What the steering path parsed to: one decoded message id, or a route
/// that can only 404 (malformed encoding, an empty id, or a nested path).
/// Query strings never reach the matcher: they fall through to the
/// envelopes 404.
enum SteeringRoute {
    Message(String),
    Malformed,
}

/// Matches `POST /v1/envelopes/:messageId/steering` shapes on the raw path.
/// Dots ride through without normalization; anything else is not a steering
/// route at all and falls through to the envelopes 404.
fn steering_route(path: &str) -> Option<SteeringRoute> {
    let rest = path.strip_prefix("/v1/envelopes/")?;
    let segment = rest.strip_suffix("/steering")?;
    if segment.is_empty() || segment.contains('/') {
        return None;
    }
    Some(match percent_decode(segment) {
        Some(message_id) if !message_id.is_empty() => SteeringRoute::Message(message_id),
        _ => SteeringRoute::Malformed,
    })
}

fn steering_too_large() -> Value {
    payload_too_large(&format!(
        "request body exceeds maximum size of {SQS_INLINE_BYTES} bytes"
    ))
}

/// Percent-decodes one path segment; `+` stays literal (this is a path, not
/// a query). Returns `None` on malformed encoding or non-UTF-8 bytes.
fn percent_decode(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let hi = hex_val(*bytes.get(i + 1)?)?;
                let lo = hex_val(*bytes.get(i + 2)?)?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Serves the door until `shutdown` resolves, then drains: new requests on
/// open connections answer 503 while in-flight ones finish.
pub async fn serve<I: Inlet>(
    listener: TcpListener,
    door: Door<I>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let draining = door.clone();
    let serving = axum::serve(listener, door.router()).with_graceful_shutdown(async move {
        shutdown.await;
        draining.start_draining();
    });
    match tokio::time::timeout(INTAKE_SHUTDOWN_TIMEOUT, serving).await {
        Ok(result) => result,
        Err(_) => {
            tracing::warn!("intake shutdown exceeded its cap; open connections are abandoned");
            Ok(())
        }
    }
}

/// True when `queued_at` is more than 60 s ahead of `now`. An unparseable
/// value has already passed the schema's ISO check, so it is not refused here.
fn queued_in_future(queued_at: &str, now: DateTime<Utc>) -> bool {
    DateTime::parse_from_rfc3339(queued_at)
        .is_ok_and(|at| (at.with_timezone(&Utc) - now).num_milliseconds() > QUEUED_AT_MAX_SKEW_MS)
}

enum BodyError {
    TooLarge,
    Broken(axum::Error),
}

async fn read_capped(body: Body, cap: usize) -> Result<Vec<u8>, BodyError> {
    let mut stream = body.into_data_stream();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(BodyError::Broken)?;
        if out.len() + chunk.len() > cap {
            return Err(BodyError::TooLarge);
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn payload_too_large(detail: &str) -> Value {
    json!({"error": "payload too large", "detail": detail})
}

fn inline_bound_detail() -> Value {
    payload_too_large(&format!(
        "envelope exceeds the SQS inline bound of {SQS_INLINE_BYTES} bytes — configure a claim-check store"
    ))
}

fn schema_error(detail: &str) -> Response {
    respond(
        StatusCode::BAD_REQUEST,
        json!({"error": "schema", "detail": detail}),
    )
}

fn respond(status: StatusCode, body: Value) -> Response {
    (status, axum::Json(body)).into_response()
}

fn retry_after(status: StatusCode, body: Value, seconds: &'static str) -> Response {
    let mut response = respond(status, body);
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static(seconds));
    response
}

fn closing(status: StatusCode, body: Value) -> Response {
    let mut response = respond(status, body);
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}
