use serde_json::Value;
use tessera_transport::{Streams, TransportError};

use super::{
    BoxFuture, CallbackBody, DEFAULT_OUTLET_SERVICE, OutletError, OutletEvent, OutletService,
    OutletSink, OutletTarget, StreamOpen, TerminalReceipt,
};
use crate::envelope::OUTLET_ID_MAX;

/// Shared SSE target shape check used by both `SseService` and `OutletCatalog`.
pub(crate) fn validate_sse_target(target: &OutletTarget) -> Result<(), String> {
    for (key, value) in &target.params {
        if key != "outletId" {
            return Err(format!("outlet.target.{key}: unknown field"));
        }
        let Some(raw) = value.as_str() else {
            return Err("outlet.target.outletId: expected string".into());
        };
        if raw.trim().is_empty() {
            return Err("outlet.target.outletId: must not be empty or whitespace-only".into());
        }
        if raw.len() > OUTLET_ID_MAX {
            return Err(format!(
                "outlet.target.outletId: must not exceed {OUTLET_ID_MAX} bytes"
            ));
        }
    }
    Ok(())
}

/// Built-in replayable SSE outlet backed by `tessera_transport::Streams`.
#[derive(Clone, Debug)]
pub struct SseService {
    streams: Streams,
}

impl SseService {
    pub fn new(streams: Streams) -> Self {
        Self { streams }
    }
}

impl OutletService for SseService {
    fn name(&self) -> &str {
        DEFAULT_OUTLET_SERVICE
    }

    fn validate_target(&self, target: &OutletTarget) -> Result<(), OutletError> {
        validate_sse_target(target).map_err(|reason| OutletError::Permanent {
            code: "invalid_target",
            reason,
        })
    }

    fn open_sink<'a>(
        &'a self,
        open: &'a StreamOpen,
    ) -> BoxFuture<'a, Result<Box<dyn OutletSink>, OutletError>> {
        Box::pin(async move {
            let Some(outlet_id) = open.target.str_param("outletId") else {
                return Err(OutletError::Permanent {
                    code: "missing_outlet_id",
                    reason: "outlet.target.outletId: sse target requires non-empty outletId".into(),
                });
            };
            match self.streams.registered_agent(outlet_id).await {
                Ok(Some(owner)) if owner == open.agent_id => Ok(Box::new(SseSink {
                    streams: self.streams.clone(),
                    outlet_id: outlet_id.to_owned(),
                    agent_id: open.agent_id.clone(),
                    attempt_id: open.attempt_id.clone(),
                })
                    as Box<dyn OutletSink>),
                Ok(Some(_)) => Err(OutletError::Permanent {
                    code: "agent_mismatch",
                    reason: format!(
                        "outlet.target.outletId: stream {outlet_id:?} belongs to another agent"
                    ),
                }),
                Ok(None) => Err(OutletError::Permanent {
                    code: "stream_not_found",
                    reason: format!("outlet.target.outletId: stream {outlet_id:?} not found"),
                }),
                Err(err) => Err(classify_transport_error(err)),
            }
        })
    }
}

struct SseSink {
    streams: Streams,
    outlet_id: String,
    agent_id: String,
    attempt_id: String,
}

impl OutletSink for SseSink {
    fn send<'a>(&'a mut self, event: OutletEvent) -> BoxFuture<'a, Result<(), OutletError>> {
        Box::pin(async move {
            match event {
                OutletEvent::Delta(text) => {
                    self.streams
                        .publish_delta(
                            &self.outlet_id,
                            &self.agent_id,
                            &self.attempt_id,
                            "delta",
                            &text,
                        )
                        .await
                        .map_err(classify_transport_error)?;
                }
                OutletEvent::Reasoning(text) => {
                    self.streams
                        .publish_delta(
                            &self.outlet_id,
                            &self.agent_id,
                            &self.attempt_id,
                            "reasoning",
                            &text,
                        )
                        .await
                        .map_err(classify_transport_error)?;
                }
                OutletEvent::Tool(tool) => {
                    let payload =
                        serde_json::to_string(&tool).map_err(|err| OutletError::Retryable {
                            reason: format!("tool event serialization failed: {err}"),
                        })?;
                    self.streams
                        .publish_delta(
                            &self.outlet_id,
                            &self.agent_id,
                            &self.attempt_id,
                            "tool",
                            &payload,
                        )
                        .await
                        .map_err(classify_transport_error)?;
                }
                OutletEvent::Plan(plan) => {
                    let payload: Value =
                        serde_json::to_value(&plan).expect("a plan event serializes");
                    self.streams
                        .publish(
                            &self.outlet_id,
                            &self.agent_id,
                            &plan.generation_id,
                            "plan",
                            &payload,
                        )
                        .await
                        .map_err(classify_transport_error)?;
                }
            }
            Ok(())
        })
    }

    fn finish<'a>(
        &'a mut self,
        body: &'a CallbackBody,
    ) -> BoxFuture<'a, Result<TerminalReceipt, OutletError>> {
        Box::pin(async move {
            let (canonical, event_id) =
                sse_publish_and_readback(&self.streams, &self.outlet_id, body).await?;
            Ok(TerminalReceipt {
                canonical: Some(canonical),
                external_id: Some(event_id),
                dropped_events: 0,
                terminal_attempts: 1,
            })
        })
    }
}

async fn sse_publish_and_readback(
    streams: &Streams,
    outlet_id: &str,
    body: &CallbackBody,
) -> Result<(CallbackBody, String), OutletError> {
    let payload = serde_json::to_value(body).expect("a callback body serializes");
    let event_id = streams
        .publish(
            outlet_id,
            &body.agent_id,
            &body.generation_id,
            "reply",
            &payload,
        )
        .await
        .map_err(classify_transport_error)?;
    let mut cursor = cursor_before(&event_id);
    loop {
        let page = streams
            .read(outlet_id, &cursor)
            .await
            .map_err(classify_transport_error)?;
        if let Some(found) = page.iter().find(|event| event.id == event_id) {
            let stored: CallbackBody =
                serde_json::from_value(found.payload.clone()).map_err(|err| {
                    OutletError::Retryable {
                        reason: format!("stored reply event is malformed: {err}"),
                    }
                })?;
            return Ok((stored, event_id));
        }
        match page.last() {
            Some(last) => cursor = last.id.clone(),
            None => {
                return Err(OutletError::Retryable {
                    reason: "published reply missing from replay stream".into(),
                });
            }
        }
    }
}

fn classify_transport_error(err: anyhow::Error) -> OutletError {
    if let Some(transport) = err.downcast_ref::<TransportError>() {
        match transport {
            TransportError::StreamNotFound => OutletError::Permanent {
                code: "stream_not_found",
                reason: transport.to_string(),
            },
            TransportError::AgentMismatch => OutletError::Permanent {
                code: "agent_mismatch",
                reason: transport.to_string(),
            },
            TransportError::InvalidKind { .. }
            | TransportError::InvalidStreamId { .. }
            | TransportError::InvalidInput { .. } => OutletError::Permanent {
                code: "invalid_stream_input",
                reason: transport.to_string(),
            },
            TransportError::ReplyAlreadyPublished => OutletError::Retryable {
                reason: transport.to_string(),
            },
        }
    } else {
        OutletError::Retryable {
            reason: err.to_string(),
        }
    }
}

fn cursor_before(event_id: &str) -> String {
    let Some((ms_str, seq_str)) = event_id.split_once('-') else {
        return "0-0".to_owned();
    };
    let (Ok(ms), Ok(seq)) = (ms_str.parse::<u64>(), seq_str.parse::<u64>()) else {
        return "0-0".to_owned();
    };
    if seq > 0 {
        format!("{ms}-{}", seq - 1)
    } else if ms > 0 {
        format!("{}-0", ms - 1)
    } else {
        "0-0".to_owned()
    }
}
