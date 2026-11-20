//! The generation seam: the drain hands a validated Envelope to a
//! [`Responder`] and settles whatever it answers. The stub answers a fixed
//! canned reply; the real responder wraps `tessera::generation`.

use std::future::Future;
use std::time::Duration;

use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use crate::envelope::Envelope;

pub const STUB_REPLY_TEXT: &str = "Tessera received your message.";

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Reply {
    pub reply_text: String,
    /// Extra delivered-callback fields (usage, effective bounds, ...), merged
    /// into the outcome body after `replyText`.
    pub extra: Map<String, Value>,
}

impl Reply {
    pub fn text(reply_text: impl Into<String>) -> Self {
        Self {
            reply_text: reply_text.into(),
            extra: Map::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AttemptError {
    /// Leave the message for visibility expiry; a redelivery tries again.
    #[error("{0}")]
    Retryable(String),
    /// Settle `failed-deterministic` with this error; retrying cannot help.
    #[error("{0}")]
    Permanent(String),
}

impl AttemptError {
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable(_))
    }
}

pub trait Responder: Send + Sync + 'static {
    /// `cancel` fires when the hold is lost or the daemon gives up on the
    /// attempt; the drain then discards the answer, so stop early.
    fn respond(
        &self,
        envelope: &Envelope,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<Reply, AttemptError>> + Send;
}

impl<T: Responder> Responder for std::sync::Arc<T> {
    fn respond(
        &self,
        envelope: &Envelope,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<Reply, AttemptError>> + Send {
        T::respond(self, envelope, cancel)
    }
}

/// Answers [`STUB_REPLY_TEXT`] after an optional delay.
#[derive(Clone, Debug, Default)]
pub struct StubResponder {
    delay: Duration,
}

impl StubResponder {
    pub fn with_delay(delay: Duration) -> Self {
        Self { delay }
    }
}

impl Responder for StubResponder {
    async fn respond(
        &self,
        _envelope: &Envelope,
        cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(AttemptError::Retryable("attempt cancelled".into())),
            () = tokio::time::sleep(self.delay) => Ok(Reply::text(STUB_REPLY_TEXT)),
        }
    }
}
