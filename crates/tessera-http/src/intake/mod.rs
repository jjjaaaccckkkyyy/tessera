//! The intake door: `POST /v1/envelopes` and `POST /v1/prompts` authenticated
//! by OAuth, defaulting to an SSE streaming outlet on the same HTTP server,
//! plus `POST /v1/agents`, `POST /v1/outlets`, `GET /v1/outlets/:id/events`,
//! `GET /v1/tasks/:agentId`, `POST /v1/envelopes/:messageId/steering`,
//! `/healthz`, and `/readyz`.
//!
//! Early rejects run before the body is read, in this order: draining 503,
//! 404, 401, declared or streamed 413. They all answer `Connection: close`
//! because the unread body makes the connection unusable for keep-alive.
mod access;
mod inlet;
mod outlets;
mod ownership;

use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, SecondsFormat, Utc};
use futures::StreamExt;
use redis::aio::ConnectionManager;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::config::{InferenceAdmission, IntakeConfig};
use tessera_core::effort::Effort;
use tessera_core::envelope::{
    InferenceSettingsDefaults, incompatible_effort_for, missing_enabled_provider,
    resolve_route_settings, validate_envelope,
};
use tessera_core::outlet::{DEFAULT_OUTLET_SERVICE, OutletCatalog, OutletDescriptor};
use tessera_queue::claim_check::{CLAIM_CHECK_MAX_BODY_BYTES, SQS_INLINE_BYTES};
use tessera_store::steering::{AppendOutcome, STEERING_CAP, SteeringDeps, validate_steering_body};
use tessera_store::task::TaskLister;

pub use access::Access;
use access::{Caller, forbidden, unavailable};
pub use inlet::{Inlet, InletKnobs, InletOutcome, Push, SqsInlet, release_claim};
pub use ownership::Owners;

pub const ENVELOPES_PATH: &str = "/v1/envelopes";
pub const PROMPTS_PATH: &str = "/v1/prompts";
pub const TASKS_PREFIX: &str = "/v1/tasks/";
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
    inference: InferenceAdmission,
    outlet_catalog: Mutex<OutletCatalog>,
    inlet: I,
    access: Access,
    draining: CancellationToken,
    tasks: Mutex<Option<TasksSeam>>,
    steering: Mutex<Option<SteeringDeps>>,
    readiness: Mutex<Option<ConnectionManager>>,
}

#[derive(Clone)]
struct TasksSeam {
    lister: Arc<dyn TaskLister>,
    max: usize,
}

struct AcceptedEnvelope<'a> {
    caller: &'a Caller,
    duplicate: bool,
    message_id: &'a str,
    agent_id: &'a str,
    outlet: OutletDescriptor,
    outlet_id: Option<String>,
    wants_sse: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct PromptSubmission {
    prompt: String,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    interface_id: Option<String>,
    #[serde(default)]
    message_id: Option<String>,
    #[serde(default)]
    outlet: Option<OutletDescriptor>,
    #[serde(default)]
    report_plan: Option<bool>,
    #[serde(default)]
    inference: Option<Value>,
    #[serde(default)]
    effort: Option<String>,
    #[serde(default)]
    max_output_tokens: Option<u64>,
    #[serde(default)]
    temperature: Option<f64>,
}

impl<I: Inlet> Door<I> {
    pub fn new(
        config: IntakeConfig,
        inference: impl Into<InferenceAdmission>,
        inlet: I,
        access: Access,
    ) -> Self {
        Self {
            inner: Arc::new(DoorInner {
                config,
                inference: inference.into(),
                outlet_catalog: Mutex::new(OutletCatalog::default()),
                inlet,
                access,
                draining: CancellationToken::new(),
                tasks: Mutex::new(None),
                steering: Mutex::new(None),
                readiness: Mutex::new(None),
            }),
        }
    }

    pub fn with_outlet_catalog(&self, catalog: OutletCatalog) -> Self {
        *self
            .inner
            .outlet_catalog
            .lock()
            .expect("outlet catalog lock") = catalog;
        self.clone()
    }

    pub fn with_tasks(&self, lister: Arc<dyn TaskLister>, max: usize) -> Self {
        *self.inner.tasks.lock().expect("tasks seam lock") = Some(TasksSeam { lister, max });
        self.clone()
    }

    pub fn with_steering(&self, deps: SteeringDeps) -> Self {
        *self.inner.steering.lock().expect("steering seam lock") = Some(deps);
        self.clone()
    }

    pub fn with_readiness(&self, redis: ConnectionManager) -> Self {
        *self.inner.readiness.lock().expect("readiness seam lock") = Some(redis);
        self.clone()
    }

    pub fn router(&self) -> Router {
        let draining = self.inner.draining.clone();
        self.inner
            .access
            .router()
            .merge(Router::new().fallback(handle::<I>).with_state(self.clone()))
            .layer(axum::middleware::from_fn(request_timeout))
            .layer(axum::middleware::from_fn(
                move |request: Request, next: axum::middleware::Next| {
                    let draining = draining.clone();
                    async move {
                        if draining.is_cancelled() {
                            log::debug!("intake rejected request while draining");
                            return closing(
                                StatusCode::SERVICE_UNAVAILABLE,
                                json!({"error":"draining"}),
                            );
                        }
                        next.run(request).await
                    }
                },
            ))
            .layer(axum::middleware::from_fn(http_request_span))
    }

    pub fn start_draining(&self) {
        self.inner.draining.cancel();
    }

    pub fn is_draining(&self) -> bool {
        self.inner.draining.is_cancelled()
    }

    fn body_cap(&self) -> usize {
        if self.inner.inlet.claim_check_enabled() {
            CLAIM_CHECK_MAX_BODY_BYTES
        } else {
            SQS_INLINE_BYTES
        }
    }

    async fn answer(&self, request: Request) -> Response {
        if request.method() == Method::GET && request.uri().query().is_none() {
            match request.uri().path() {
                "/healthz" => return respond(StatusCode::OK, json!({"status": "ok"})),
                "/readyz" => return self.answer_readyz().await,
                _ => {}
            }
        }
        if let Some(route) = outlets::Route::parse(&request) {
            return self
                .outlet_request(route, request)
                .await
                .unwrap_or_else(|response| *response);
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
        if request.method() == Method::POST && uri.path() == PROMPTS_PATH && uri.query().is_none() {
            return self.answer_prompt(request).await;
        }
        if request.method() != Method::POST || uri.path() != ENVELOPES_PATH || uri.query().is_some()
        {
            log::debug!(method:% = request.method(), path:% = uri.path(); "intake route not found");
            return closing(StatusCode::NOT_FOUND, json!({"error": "not found"}));
        }
        let wants_sse = accepts_sse(request.headers());
        let caller = match self
            .inner
            .access
            .authorize(request.headers(), "envelopes:write")
            .await
        {
            Ok(caller) => caller,
            Err(response) => return *response,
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
                log::debug!(error:%; "intake request body could not be read");
                return closing(StatusCode::BAD_REQUEST, json!({"error": "bad request"}));
            }
        };
        let threshold = self.inner.config.body_warn_bytes;
        if body.len() > threshold {
            log::warn!(bytes = body.len(), threshold, caller:% = caller.name; "intake body exceeds warn threshold");
        }
        let wire: Value = match serde_json::from_slice(&body) {
            Ok(wire) => wire,
            Err(error) => return schema_error(&error.to_string()),
        };
        self.admit(&caller, wire, wants_sse).await
    }

    async fn answer_readyz(&self) -> Response {
        let maybe_redis = self
            .inner
            .readiness
            .lock()
            .expect("readiness seam lock")
            .clone();
        let Some(mut con) = maybe_redis else {
            return respond(StatusCode::OK, json!({"status": "ready"}));
        };
        match redis::cmd("PING").query_async::<String>(&mut con).await {
            Ok(_) => respond(StatusCode::OK, json!({"status": "ready"})),
            Err(error) => {
                log::warn!(error:%; "readiness redis ping failed");
                respond(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"status": "unavailable"}),
                )
            }
        }
    }

    async fn answer_prompt(&self, request: Request) -> Response {
        let wants_sse = accepts_sse(request.headers());
        let caller = match self
            .inner
            .access
            .authorize(request.headers(), "envelopes:write")
            .await
        {
            Ok(caller) => caller,
            Err(response) => return *response,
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
            Err(BodyError::Broken(_)) => {
                return closing(StatusCode::BAD_REQUEST, json!({"error": "bad request"}));
            }
        };
        let submission: PromptSubmission = match serde_json::from_slice(&body) {
            Ok(s) => s,
            Err(error) => return schema_error(&error.to_string()),
        };
        if submission.prompt.trim().is_empty() {
            return schema_error("prompt: must be a non-empty string");
        }
        let auto_created_agent = submission.agent_id.is_none();
        let agent_id = match submission.agent_id {
            Some(id) if !id.trim().is_empty() => id,
            Some(_) => return schema_error("agentId: must be non-empty when provided"),
            None => {
                let Some(registry) = &self.inner.access.registry else {
                    return schema_error("agentId: required");
                };
                match registry
                    .owners
                    .create_agent(&caller.subject, &caller.name)
                    .await
                {
                    Ok(id) => id,
                    Err(error) => return unavailable(error),
                }
            }
        };
        let interface_id = submission
            .interface_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "http".to_owned());
        let message_id = submission
            .message_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let outlet_service = submission
            .outlet
            .as_ref()
            .map(|o| o.service.as_str())
            .unwrap_or(DEFAULT_OUTLET_SERVICE);
        let session_id_log = submission.session_id.as_deref().unwrap_or("default");
        log::debug!(
            message_id:% = message_id,
            agent_id:% = agent_id,
            session_id:% = session_id_log,
            interface_id:% = interface_id,
            outlet_service:% = outlet_service,
            auto_created_agent,
            wants_sse,
            prompt_bytes = submission.prompt.len();
            "prompt submission normalized"
        );
        let queued_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut wire = json!({
            "v": 1,
            "agentId": agent_id,
            "interfaceId": interface_id,
            "messageId": message_id,
            "messageText": submission.prompt,
            "queuedAt": queued_at,
            "triage": { "confidence": 1, "gate": 0.5, "questions": [] },
        });
        if let Value::Object(map) = &mut wire {
            if let Some(outlet) = submission.outlet {
                map.insert(
                    "outlet".into(),
                    serde_json::to_value(outlet).expect("OutletDescriptor serializes"),
                );
            }
            if let Some(session_id) = submission.session_id {
                map.insert("sessionId".into(), Value::String(session_id));
            }
            if let Some(rp) = submission.report_plan {
                map.insert("reportPlan".into(), Value::Bool(rp));
            }
            if let Some(inf) = submission.inference {
                map.insert("inference".into(), inf);
            }
            if let Some(effort) = submission.effort {
                map.insert("effort".into(), Value::String(effort));
            }
            if let Some(max_tokens) = submission.max_output_tokens {
                map.insert("maxOutputTokens".into(), json!(max_tokens));
            }
            if let Some(temp) = submission.temperature {
                map.insert("temperature".into(), json!(temp));
            }
        }
        self.admit(&caller, wire, wants_sse).await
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

    async fn admit(&self, caller: &Caller, wire: Value, wants_sse: bool) -> Response {
        let mut envelope = match validate_envelope(&wire, &self.inner.inference.default_route) {
            Ok(envelope) => envelope,
            Err(detail) => {
                log::debug!(reason = "schema_invalid"; "intake envelope rejected");
                return schema_error(&detail);
            }
        };
        let requested_outlet = envelope.outlet();
        let catalog = self
            .inner
            .outlet_catalog
            .lock()
            .expect("outlet catalog lock")
            .clone();
        if let Err(detail) = catalog.validate(&requested_outlet) {
            log::debug!(
                message_id:% = envelope.message_id(),
                agent_id:% = envelope.agent_id(),
                outlet_service:% = requested_outlet.service,
                reason = "outlet_invalid";
                "intake envelope rejected"
            );
            return schema_error(&detail);
        }
        if wants_sse && requested_outlet.service != DEFAULT_OUTLET_SERVICE {
            log::debug!(
                message_id:% = envelope.message_id(),
                agent_id:% = envelope.agent_id(),
                outlet_service:% = requested_outlet.service,
                reason = "inline_sse_unsupported";
                "intake envelope rejected"
            );
            return respond(
                StatusCode::NOT_ACCEPTABLE,
                json!({
                    "error": "not acceptable",
                    "detail": format!(
                        "inline text/event-stream is only supported when outlet.service is \"{DEFAULT_OUTLET_SERVICE}\" (got \"{}\")",
                        requested_outlet.service
                    ),
                }),
            );
        }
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
            log::debug!(
                message_id:% = envelope.message_id(),
                agent_id:% = envelope.agent_id(),
                client_id:% = caller.name,
                reason = "actor_scope_missing";
                "intake envelope rejected"
            );
            return schema_error(&format!(
                "{path}: caller '{}' is not actor-enabled",
                caller.name
            ));
        }
        if queued_in_future(envelope.queued_at(), Utc::now()) {
            log::debug!(
                message_id:% = envelope.message_id(),
                agent_id:% = envelope.agent_id(),
                reason = "queued_at_future_skew";
                "intake envelope rejected"
            );
            return schema_error("queuedAt: queuedAt must be at most 60 seconds in the future");
        }
        let inference = &self.inner.inference;
        let policy = envelope.inference_policy();
        if let Some(missing) = missing_enabled_provider(
            &policy,
            inference.openrouter_enabled,
            inference.isoquant_enabled,
        ) {
            log::debug!(
                message_id:% = envelope.message_id(),
                agent_id:% = envelope.agent_id(),
                reason = "provider_disabled";
                "intake envelope rejected"
            );
            return schema_error(&format!("inference: {missing}"));
        }
        let asked_effort = envelope
            .effort()
            .and_then(|word| word.parse::<Effort>().ok());
        let defaults = InferenceSettingsDefaults {
            effort_default: inference.effort_default,
            effort_max: inference.effort_max,
            max_output_tokens: inference.max_output_tokens,
            temperature: inference.temperature,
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
            log::debug!(
                message_id:% = envelope.message_id(),
                agent_id:% = envelope.agent_id(),
                reason = "incompatible_effort";
                "intake envelope rejected"
            );
            return schema_error(&format!("inference: {issue}"));
        }

        // Enforce ownership for every service and resolve/provision SSE `outletId`
        // BEFORE serializing `envelope_json`, checking size bounds, and enqueueing to SQS.
        let resolved_outlet_id = match self.inner.access.admit(caller, &mut envelope).await {
            Ok(id) => id,
            Err(response) => return *response,
        };
        let outlet = envelope.outlet();
        let session_id = envelope.session_id().to_owned();

        let envelope_json = envelope.to_json();
        let bytes = envelope_json.len();
        if self.inner.inlet.claim_check_enabled() && bytes > CLAIM_CHECK_MAX_BODY_BYTES {
            log::debug!(
                message_id:% = envelope.message_id(),
                agent_id:% = envelope.agent_id(),
                bytes,
                cap = CLAIM_CHECK_MAX_BODY_BYTES;
                "intake normalized envelope exceeded claim-check cap"
            );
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
        let outlet_service = outlet.service.clone();
        let mut log_fields = vec![
            ("message_id", message_id.clone()),
            ("agent_id", agent_id.clone()),
            ("session_id", session_id),
            ("interface_id", interface_id.clone()),
            ("outlet_service", outlet_service.clone()),
            ("bytes", bytes.to_string()),
        ];
        if outlet_service == DEFAULT_OUTLET_SERVICE
            && let Some(outlet_id) = resolved_outlet_id.as_deref()
        {
            log_fields.push(("outlet_id", outlet_id.to_owned()));
        }
        tessera_core::log_context::with_fields(
            log_fields,
            async {
                let outcome = self.inner.inlet.push(push).await;
                match outcome {
                    InletOutcome::Accepted { promote_failed } => {
                        if promote_failed {
                            log::warn!(
                                "intake seen-mark promote failed; retries inside the claim lease answer inflight"
                            );
                        }
                        log::info!(caller:% = caller.name; "intake accepted envelope");
                        self.accepted_response(AcceptedEnvelope {
                            caller,
                            duplicate: false,
                            message_id: &message_id,
                            agent_id: &agent_id,
                            outlet,
                            outlet_id: resolved_outlet_id,
                            wants_sse,
                        })
                        .await
                    }
                    InletOutcome::Duplicate => {
                        log::info!(caller:% = caller.name; "intake absorbed duplicate envelope");
                        self.accepted_response(AcceptedEnvelope {
                            caller,
                            duplicate: true,
                            message_id: &message_id,
                            agent_id: &agent_id,
                            outlet,
                            outlet_id: resolved_outlet_id,
                            wants_sse,
                        })
                        .await
                    }
                    InletOutcome::Inflight => {
                        log::debug!("intake push returned inflight");
                        retry_after(
                            StatusCode::SERVICE_UNAVAILABLE,
                            json!({"error": "inlet unreachable"}),
                            INFLIGHT_RETRY_AFTER,
                        )
                    }
                    InletOutcome::Saturated { depth } => {
                        log::warn!(
                            depth,
                            max_backlog = self.inner.config.max_backlog;
                            "intake backlog saturated"
                        );
                        retry_after(
                            StatusCode::SERVICE_UNAVAILABLE,
                            json!({"error": "backlog saturated"}),
                            SATURATED_RETRY_AFTER,
                        )
                    }
                    InletOutcome::Oversize => {
                        log::debug!("intake push rejected oversize inline envelope");
                        respond(StatusCode::PAYLOAD_TOO_LARGE, inline_bound_detail())
                    }
                    InletOutcome::Unreachable {
                        rollback_failed_key,
                    } => {
                        if let Some(key) = rollback_failed_key {
                            log::warn!(key:%; "intake claim-check rollback failed; the object is orphaned");
                        }
                        log::debug!("intake push unreachable");
                        respond(
                            StatusCode::SERVICE_UNAVAILABLE,
                            json!({"error": "inlet unreachable"}),
                        )
                    }
                }
            },
        )
        .await
    }

    async fn accepted_response(&self, accepted: AcceptedEnvelope<'_>) -> Response {
        let AcceptedEnvelope {
            caller,
            duplicate,
            message_id,
            agent_id,
            outlet,
            outlet_id,
            wants_sse,
        } = accepted;
        if wants_sse
            && outlet.service == DEFAULT_OUTLET_SERVICE
            && let Some(outlet_id) = outlet_id.clone()
            && let Some(registry) = &self.inner.access.registry
        {
            let events_url = format!("/v1/outlets/{outlet_id}/events");
            log::debug!(duplicate, outlet_id:% = outlet_id, mode = "inline_sse"; "intake response mode");
            let mut headers = Vec::new();
            if let Ok(v) = HeaderValue::from_str(&outlet_id) {
                headers.push((HeaderName::from_static("x-outlet-id"), v));
            }
            if let Ok(v) = HeaderValue::from_str(message_id) {
                headers.push((HeaderName::from_static("x-message-id"), v));
            }
            if let Ok(v) = HeaderValue::from_str(agent_id) {
                headers.push((HeaderName::from_static("x-agent-id"), v));
            }
            if let Ok(v) = HeaderValue::from_str(&events_url) {
                headers.push((header::LOCATION, v));
            }
            return outlets::build_sse_response(
                registry.streams.clone(),
                outlet_id,
                "0-0".to_owned(),
                caller.expires,
                self.inner.draining.clone(),
                headers,
            )
            .await;
        }
        let mut outlet_json = serde_json::Map::new();
        let service = outlet.service;
        outlet_json.insert("service".into(), Value::String(service.clone()));
        outlet_json.insert("target".into(), Value::Object(outlet.target));
        if service == DEFAULT_OUTLET_SERVICE
            && let Some(outlet_id) = &outlet_id
        {
            outlet_json.insert(
                "events".into(),
                Value::String(format!("/v1/outlets/{outlet_id}/events")),
            );
        }
        log::debug!(duplicate, outlet_service:% = service, mode = "json_202"; "intake response mode");
        respond(
            StatusCode::ACCEPTED,
            json!({
                "duplicate": duplicate,
                "messageId": message_id,
                "agentId": agent_id,
                "outlet": Value::Object(outlet_json),
            }),
        )
    }

    async fn answer_tasks(&self, route: TasksRoute, request: Request) -> Response {
        let TasksRoute::Agent(agent_id) = route else {
            return closing(StatusCode::NOT_FOUND, json!({"error": "not found"}));
        };
        if request.method() != Method::GET {
            return closing(StatusCode::NOT_FOUND, json!({"error": "not found"}));
        }
        let caller = match self
            .inner
            .access
            .authorize(request.headers(), "tasks:read")
            .await
        {
            Ok(caller) => caller,
            Err(response) => return *response,
        };
        if let Some(registry) = &self.inner.access.registry {
            match registry
                .owners
                .owns_agent(&caller.subject, &caller.name, &agent_id)
                .await
            {
                Ok(true) => (),
                Ok(false) => return forbidden(),
                Err(error) => return unavailable(error),
            }
        }
        let Some(seam) = self.inner.tasks.lock().expect("tasks seam lock").clone() else {
            return respond(StatusCode::OK, json!({"tasks": []}));
        };
        match seam.lister.list_live(agent_id.clone()).await {
            Ok(mut items) => {
                items.truncate(seam.max);
                log::debug!(agent_id:% = agent_id, count = items.len(); "tasks listed");
                respond(StatusCode::OK, json!({"tasks": items}))
            }
            Err(error) => {
                log::warn!(error:%; "task lister failed");
                respond(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": "inlet unreachable"}),
                )
            }
        }
    }

    async fn answer_steering(&self, route: SteeringRoute, request: Request) -> Response {
        let SteeringRoute::Message(message_id) = route else {
            return closing(StatusCode::NOT_FOUND, json!({"error": "not found"}));
        };
        let caller = match self
            .inner
            .access
            .authorize(request.headers(), "steering:write")
            .await
        {
            Ok(caller) => caller,
            Err(response) => return *response,
        };
        let declared = request
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        if declared.is_some_and(|len| len > SQS_INLINE_BYTES as u64) {
            return closing(StatusCode::PAYLOAD_TOO_LARGE, steering_too_large());
        }
        if let Some(registry) = &self.inner.access.registry {
            match registry
                .owners
                .owns_message(&caller.subject, &caller.name, &message_id)
                .await
            {
                Ok(true) => (),
                Ok(false) => return forbidden(),
                Err(error) => return unavailable(error),
            }
        }
        let body = match read_capped(request.into_body(), SQS_INLINE_BYTES).await {
            Ok(body) => body,
            Err(BodyError::TooLarge) => {
                return closing(StatusCode::PAYLOAD_TOO_LARGE, steering_too_large());
            }
            Err(BodyError::Broken(error)) => {
                log::debug!(error:%; "intake request body could not be read");
                return closing(StatusCode::BAD_REQUEST, json!({"error": "bad request"}));
            }
        };
        let threshold = self.inner.config.body_warn_bytes;
        if body.len() > threshold {
            log::warn!(bytes = body.len(), threshold, caller:% = caller.name; "intake body exceeds warn threshold");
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
            log::error!("steering route has no write seam — failing closed");
            return respond(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "inlet unreachable"}),
            );
        };
        let entry = match validate_steering_body(&wire, deps.knobs.max_text_bytes) {
            Ok(entry) => entry,
            Err(detail) => return schema_error(&detail),
        };
        match tessera_store::steering::append(
            &mut deps.redis.clone(),
            &deps.keys,
            &message_id,
            &entry,
            &deps.knobs,
        )
        .await
        {
            Ok(AppendOutcome::Accepted) | Ok(AppendOutcome::Duplicate) => {
                log::info!(message_id:% = message_id, steering_id:% = entry.steering_id, bytes = entry.text.len(); "intake accepted steering");
                respond(StatusCode::ACCEPTED, json!({"accepted": true}))
            }
            Ok(AppendOutcome::Settled) => {
                log::warn!(message_id:% = message_id, steering_id:% = entry.steering_id; "intake refused steering: push settled");
                respond(StatusCode::CONFLICT, json!({"error": "settled"}))
            }
            Ok(AppendOutcome::Overflow) => {
                log::warn!(message_id:% = message_id, steering_id:% = entry.steering_id, cap = STEERING_CAP; "steering set cap reached — rejecting steer");
                respond(
                    StatusCode::CONFLICT,
                    json!({"error": "steering cap exceeded"}),
                )
            }
            Err(error) => {
                log::error!(error:%; "intake could not reach the inlet");
                respond(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": "inlet unreachable"}),
                )
            }
        }
    }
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

async fn handle<I: Inlet>(State(door): State<Door<I>>, request: Request) -> Response {
    door.answer(request).await
}

async fn http_request_span(request: Request, next: axum::middleware::Next) -> Response {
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

async fn request_timeout(request: Request, next: axum::middleware::Next) -> Response {
    match tokio::time::timeout(INTAKE_REQUEST_TIMEOUT, next.run(request)).await {
        Ok(response) => response,
        Err(_) => {
            log::debug!("intake request timed out");
            (
                StatusCode::REQUEST_TIMEOUT,
                axum::Json(json!({"error": "request timeout"})),
            )
                .into_response()
        }
    }
}

pub const INTAKE_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
pub const INTAKE_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

enum TasksRoute {
    Agent(String),
    Malformed,
}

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

enum SteeringRoute {
    Message(String),
    Malformed,
}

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

pub async fn serve<I: Inlet>(
    listener: TcpListener,
    door: Door<I>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let signal = door.inner.draining.clone();
    let draining = door.clone();
    let serving = axum::serve(listener, door.router()).with_graceful_shutdown(async move {
        shutdown.await;
        draining.start_draining();
    });
    let mut server = std::pin::pin!(std::future::IntoFuture::into_future(serving));
    tokio::select! {
        result = &mut server => return result,
        _ = signal.cancelled() => (),
    }
    match tokio::time::timeout(INTAKE_SHUTDOWN_TIMEOUT, server).await {
        Ok(result) => result,
        Err(_) => {
            log::warn!("intake shutdown exceeded its cap; open connections are abandoned");
            Ok(())
        }
    }
}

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
