use std::convert::Infallible;
use std::time::Duration;

use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;
use tessera_transport::{LiveSignal, Streams};
use tokio_util::sync::CancellationToken;

use super::access::{forbidden, unavailable};
use super::{BodyError, Door, Inlet, closing, read_capped, respond, schema_error};

/// Safety-net re-read interval when a live Pub/Sub channel is active (or
/// fallback poll when `Streams::redis` was constructed without Pub/Sub).
const LIVE_SAFETY_POLL: Duration = Duration::from_secs(5);
const FALLBACK_POLL: Duration = Duration::from_millis(250);

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Registration {
    agent_id: String,
}

pub(super) enum Route {
    CreateAgent,
    Register,
    Events(String),
}

impl Route {
    pub fn parse(request: &Request) -> Option<Self> {
        if request.uri().query().is_some() {
            return None;
        }
        match (request.method(), request.uri().path()) {
            (&Method::POST, "/v1/agents") => Some(Self::CreateAgent),
            (&Method::POST, "/v1/outlets") => Some(Self::Register),
            (&Method::GET, path) => {
                let id = path.strip_prefix("/v1/outlets/")?.strip_suffix("/events")?;
                (!id.is_empty() && !id.contains('/')).then(|| Self::Events(id.to_owned()))
            }
            _ => None,
        }
    }

    fn scope(&self) -> &'static str {
        match self {
            Self::CreateAgent => "agents:write",
            Self::Register => "outlets:write",
            Self::Events(_) => "outlets:read",
        }
    }
}

pub(super) fn cursor(headers: &HeaderMap) -> Option<String> {
    let mut ids = headers.get_all("last-event-id").iter();
    let Some(raw) = ids.next() else {
        return Some("0-0".into());
    };
    let raw = raw.to_str().ok()?;
    let (ms, seq) = raw.split_once('-')?;
    if ids.next().is_some()
        || [ms, seq]
            .iter()
            .any(|v| v.parse::<u64>().map_or(true, |n| n.to_string() != *v))
    {
        return None;
    }
    Some(raw.to_owned())
}

/// Builds an SSE response streaming both live ephemeral deltas and durable 24h
/// replayable `plan`/`reply` events starting strictly after `after`.
///
/// Subscribes to the live channel BEFORE reading durable history so no event
/// can be missed between catch-up and live streaming.
pub(super) async fn build_sse_response(
    streams: Streams,
    outlet_id: String,
    after: String,
    caller_expires: u64,
    shutdown: CancellationToken,
    extra_headers: Vec<(header::HeaderName, HeaderValue)>,
) -> Response {
    let mut subscription = match streams.subscribe(&outlet_id).await {
        Ok(sub) => sub,
        Err(error) => {
            log::warn!(error:%, outlet_id; "live outlet subscribe failed; falling back to polling");
            tessera_transport::Streams::memory()
                .subscribe("")
                .await
                .unwrap_or_else(|_| unreachable!())
        }
    };
    let poll_interval = if subscription.is_live() {
        LIVE_SAFETY_POLL
    } else {
        FALLBACK_POLL
    };
    log::debug!(
        outlet_id:% = outlet_id,
        after:% = after,
        live = subscription.is_live();
        "outlet sse stream opened"
    );

    let events = async_stream::stream! {
        let mut after = after;
        let exit_reason;
        'outer: loop {
            if shutdown.is_cancelled() || chrono::Utc::now().timestamp() as u64 >= caller_expires {
                exit_reason = if shutdown.is_cancelled() { "shutdown" } else { "token_expired" };
                break;
            }
            // Drain all available durable replay pages first.
            loop {
                if shutdown.is_cancelled() || chrono::Utc::now().timestamp() as u64 >= caller_expires {
                    exit_reason = if shutdown.is_cancelled() { "shutdown" } else { "token_expired" };
                    break 'outer;
                }
                let Ok(batch) = streams.read(&outlet_id, &after).await else {
                    log::warn!("outlet read failed; closing stream for reconnect");
                    exit_reason = "read_error";
                    break 'outer;
                };
                if batch.is_empty() {
                    break;
                }
                log::trace!(outlet_id:% = outlet_id, after:% = after, count = batch.len(); "outlet sse replay batch");
                for event in batch {
                    if shutdown.is_cancelled() || chrono::Utc::now().timestamp() as u64 >= caller_expires {
                        exit_reason = if shutdown.is_cancelled() { "shutdown" } else { "token_expired" };
                        break 'outer;
                    }
                    after = event.id;
                    yield Ok::<_, Infallible>(
                        Event::default()
                            .id(&after)
                            .event(event.kind)
                            .data(event.payload.to_string()),
                    );
                }
            }

            // Wait for the next live delta, durable wake, shutdown, or safety poll.
            loop {
                if shutdown.is_cancelled() || chrono::Utc::now().timestamp() as u64 >= caller_expires {
                    exit_reason = if shutdown.is_cancelled() { "shutdown" } else { "token_expired" };
                    break 'outer;
                }
                if subscription.is_live() {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => {
                            exit_reason = "shutdown";
                            break 'outer;
                        }
                        sig = subscription.recv() => match sig {
                            Some(LiveSignal::DurableWake { .. }) => break,
                            Some(LiveSignal::Delta { generation_id: message_id, kind, text }) => {
                                // Ephemeral deltas intentionally omit SSE `id:` so
                                // `Last-Event-ID` stays anchored on durable stream IDs.
                                let payload = json!({
                                    "messageId": message_id,
                                    "text": text,
                                });
                                yield Ok::<_, Infallible>(
                                    Event::default()
                                        .event(kind)
                                        .data(payload.to_string()),
                                );
                            }
                            None => {
                                // Live channel dropped; re-read durable stream before fallback sleep.
                                log::trace!(outlet_id:% = outlet_id; "outlet live channel closed");
                                break;
                            }
                        },
                        _ = tokio::time::sleep(poll_interval) => break,
                    }
                } else {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => {
                            exit_reason = "shutdown";
                            break 'outer;
                        }
                        _ = tokio::time::sleep(poll_interval) => break,
                    }
                }
            }
        }
        log::debug!(outlet_id:% = outlet_id, last_id:% = after, exit_reason; "outlet sse stream closed");
    };

    let mut response = (
        [
            ("x-accel-buffering", "no"),
            ("cache-control", "private, no-store"),
        ],
        Sse::new(events).keep_alive(KeepAlive::default()),
    )
        .into_response();
    for (name, value) in extra_headers {
        response.headers_mut().insert(name, value);
    }
    response
}

impl<I: Inlet> Door<I> {
    pub(super) async fn outlet_request(
        &self,
        route: Route,
        request: Request,
    ) -> Result<Response, Box<Response>> {
        let Some(registry) = &self.inner.access.registry else {
            return Err(closing(StatusCode::NOT_FOUND, json!({"error":"not found"})).into());
        };
        let caller = self
            .inner
            .access
            .authorize(request.headers(), route.scope())
            .await?;
        let (sub, client) = (&caller.subject, &caller.name);
        if let Route::Events(id) = route {
            let after =
                cursor(request.headers()).ok_or_else(|| schema_error("invalid Last-Event-ID"))?;
            let agent = registry
                .streams
                .agent(&id, sub, client)
                .await
                .map_err(unavailable)?
                .ok_or_else(forbidden)?;
            if !registry
                .owners
                .owns_agent(sub, client, &agent)
                .await
                .map_err(unavailable)?
            {
                return Err(forbidden().into());
            }
            return Ok(build_sse_response(
                registry.streams.clone(),
                id,
                after,
                caller.expires,
                self.inner.draining.clone(),
                Vec::new(),
            )
            .await);
        }
        let bytes = read_capped(request.into_body(), 4096)
            .await
            .map_err(|err| match err {
                BodyError::TooLarge => closing(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    json!({"error":"payload too large"}),
                ),
                BodyError::Broken(_) => {
                    closing(StatusCode::BAD_REQUEST, json!({"error":"bad request"}))
                }
            })?;
        if matches!(route, Route::CreateAgent) {
            if !bytes.is_empty()
                && serde_json::from_slice::<serde_json::Value>(&bytes).ok() != Some(json!({}))
            {
                return Err(schema_error("agent creation takes no arguments").into());
            }
            let id = registry
                .owners
                .create_agent(sub, client)
                .await
                .map_err(unavailable)?;
            return Ok(respond(StatusCode::CREATED, json!({"agentId": id})));
        }
        let Registration { agent_id } =
            serde_json::from_slice(&bytes).map_err(|_| schema_error("expected agentId"))?;
        if !registry
            .owners
            .owns_agent(sub, client, &agent_id)
            .await
            .map_err(unavailable)?
        {
            return Err(forbidden().into());
        }
        let id = registry
            .streams
            .register(&agent_id, sub, client)
            .await
            .map_err(unavailable)?;
        Ok(respond(
            StatusCode::CREATED,
            json!({"outletId":id,"events":format!("/v1/outlets/{id}/events")}),
        ))
    }
}
