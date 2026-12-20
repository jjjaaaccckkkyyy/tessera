//! The idle watchdog over a model stream.
//!
//! Text, reasoning, and tool argument fragments restart the idle window.
//! SSE keepalive comments never surface as stream items, and other items
//! (start/end markers, unknown frames) do not count as progress, so a stream
//! that only pings is treated as silent.

use std::time::Duration;

use futures::{Stream, StreamExt};
use rig_core::error::ProviderError;
use rig_core::streaming::{Item, StreamEvent};
use tokio::time::Instant;

use crate::{Delta, GenError};

/// Drain `stream` into `(text, reasoning)`, failing with [`GenError::Idle`]
/// once `idle` passes without progress. On expiry the caller drops the stream,
/// which drops the HTTP body and cancels the request.
pub(crate) async fn drain<S>(
    stream: &mut S,
    idle: Duration,
    on_delta: &mut impl FnMut(Delta<'_>),
) -> Result<(String, String), Box<GenError>>
where
    S: Stream<Item = Result<Item<StreamEvent>, ProviderError>> + Unpin,
{
    let mut text = String::new();
    let mut reasoning = String::new();
    let mut deadline = Instant::now() + idle;
    loop {
        let Ok(next) = tokio::time::timeout_at(deadline, stream.next()).await else {
            log::debug!(
                idle_ms = idle.as_millis() as u64,
                text_bytes = text.len(),
                reasoning_bytes = reasoning.len();
                "llm stream idle timeout"
            );
            return Err(Box::new(GenError::Idle(idle)));
        };
        match next {
            None => {
                log::trace!(
                    text_bytes = text.len(),
                    reasoning_bytes = reasoning.len();
                    "llm stream eof"
                );
                return Ok((text, reasoning));
            }
            Some(Err(err)) => {
                log::debug!(
                    text_bytes = text.len(),
                    reasoning_bytes = reasoning.len();
                    "llm stream error"
                );
                return Err(Box::new(err.into()));
            }
            Some(Ok(Item::Event(StreamEvent::Text { text: t, .. }))) => {
                deadline = Instant::now() + idle;
                on_delta(Delta::Text(&t));
                text.push_str(&t);
            }
            Some(Ok(Item::Event(StreamEvent::Reasoning { text: t, .. }))) => {
                deadline = Instant::now() + idle;
                on_delta(Delta::Reasoning(&t));
                reasoning.push_str(&t);
            }
            Some(Ok(Item::Event(StreamEvent::Arguments { json, .. }))) if !json.is_empty() => {
                deadline = Instant::now() + idle;
            }
            Some(Ok(_)) => {}
        }
    }
}
