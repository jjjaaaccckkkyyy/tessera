use std::time::Duration;

use serde_json::Value;
use tessera_transport::{DeltaPublisher, Streams, TransportError};
use tokio::time::Instant;

use super::{
    BoxFuture, CallbackBody, DEFAULT_OUTLET_SERVICE, OutletError, OutletEvent, OutletService,
    OutletSink, OutletTarget, StreamOpen, TerminalReceipt,
};
use crate::envelope::OUTLET_ID_MAX;

/// Default window for coalescing contiguous ephemeral `Delta` or `Reasoning` chunks.
pub const DEFAULT_COALESCE_WINDOW: Duration = Duration::from_millis(40);
/// Default payload cap triggering an immediate flush of coalesced ephemeral chunks.
pub const DEFAULT_COALESCE_MAX_BYTES: usize = 4096;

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
    coalesce_window: Duration,
    coalesce_max_bytes: usize,
}

impl SseService {
    pub fn new(streams: Streams) -> Self {
        Self {
            streams,
            coalesce_window: DEFAULT_COALESCE_WINDOW,
            coalesce_max_bytes: DEFAULT_COALESCE_MAX_BYTES,
        }
    }

    /// Overrides the coalescing window for contiguous `Delta`/`Reasoning` chunks.
    /// Passing `Duration::ZERO` disables coalescing.
    pub fn with_coalesce_window(mut self, window: Duration) -> Self {
        self.coalesce_window = window;
        self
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
            let delta_pub = match self
                .streams
                .open_delta_publisher(outlet_id, &open.agent_id)
                .await
            {
                Ok(publisher) => publisher,
                Err(err) => match err.downcast_ref::<TransportError>() {
                    Some(TransportError::StreamNotFound) => {
                        return Err(OutletError::Permanent {
                            code: "stream_not_found",
                            reason: format!(
                                "outlet.target.outletId: stream {outlet_id:?} not found"
                            ),
                        });
                    }
                    Some(TransportError::AgentMismatch) => {
                        return Err(OutletError::Permanent {
                            code: "agent_mismatch",
                            reason: format!(
                                "outlet.target.outletId: stream {outlet_id:?} belongs to another agent"
                            ),
                        });
                    }
                    _ => return Err(classify_transport_error(err)),
                },
            };
            Ok(Box::new(SseSink {
                streams: self.streams.clone(),
                delta_pub,
                outlet_id: outlet_id.to_owned(),
                agent_id: open.agent_id.clone(),
                attempt_id: open.attempt_id.clone(),
                coalesce_window: self.coalesce_window,
                coalesce_max_bytes: self.coalesce_max_bytes,
                pending: None,
            }) as Box<dyn OutletSink>)
        })
    }
}

struct PendingDelta {
    kind: &'static str,
    text: String,
    deadline: Instant,
}

struct SseSink {
    streams: Streams,
    delta_pub: DeltaPublisher,
    outlet_id: String,
    agent_id: String,
    attempt_id: String,
    coalesce_window: Duration,
    coalesce_max_bytes: usize,
    pending: Option<PendingDelta>,
}

impl SseSink {
    async fn flush_pending(&mut self) -> Result<(), OutletError> {
        let Some(pending) = self.pending.take() else {
            return Ok(());
        };
        self.delta_pub
            .publish_delta(&self.attempt_id, pending.kind, &pending.text)
            .await
            .map_err(classify_transport_error)
    }

    async fn flush_pending_before(&mut self, boundary: &'static str) {
        if let Err(err) = self.flush_pending().await {
            log::warn!(error:% = err, boundary; "outlet coalesced delta flush failed");
        }
    }

    async fn send_ephemeral(
        &mut self,
        kind: &'static str,
        text: String,
    ) -> Result<(), OutletError> {
        if self.coalesce_window.is_zero() {
            return self
                .delta_pub
                .publish_delta(&self.attempt_id, kind, &text)
                .await
                .map_err(classify_transport_error);
        }
        if self.pending.as_ref().is_some_and(|p| p.kind != kind) {
            self.flush_pending().await?;
        }
        match self.pending.as_mut() {
            Some(pending) => pending.text.push_str(&text),
            None => {
                self.pending = Some(PendingDelta {
                    kind,
                    text,
                    deadline: Instant::now() + self.coalesce_window,
                });
            }
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|p| p.text.len() >= self.coalesce_max_bytes)
        {
            self.flush_pending().await?;
        }
        Ok(())
    }
}

impl OutletSink for SseSink {
    fn send<'a>(&'a mut self, event: OutletEvent) -> BoxFuture<'a, Result<(), OutletError>> {
        Box::pin(async move {
            match event {
                OutletEvent::Delta(text) => {
                    self.send_ephemeral("delta", text).await?;
                }
                OutletEvent::Reasoning(text) => {
                    self.send_ephemeral("reasoning", text).await?;
                }
                OutletEvent::Tool(tool) => {
                    self.flush_pending_before("tool").await;
                    let payload =
                        serde_json::to_string(&tool).map_err(|err| OutletError::Retryable {
                            reason: format!("tool event serialization failed: {err}"),
                        })?;
                    self.delta_pub
                        .publish_delta(&self.attempt_id, "tool", &payload)
                        .await
                        .map_err(classify_transport_error)?;
                }
                OutletEvent::Plan(plan) => {
                    self.flush_pending_before("plan").await;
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
            self.flush_pending_before("finish").await;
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

    fn next_flush_deadline(&self) -> Option<Instant> {
        self.pending.as_ref().map(|p| p.deadline)
    }

    fn flush<'a>(&'a mut self) -> BoxFuture<'a, Result<(), OutletError>> {
        Box::pin(self.flush_pending())
    }

    fn abort(mut self: Box<Self>) -> BoxFuture<'static, ()> {
        self.pending = None;
        Box::pin(async {})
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
