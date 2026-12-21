//! Shared intake substrate exported for `tessera-mcp-server` and all-in-one
//! `tessera run`: [`Inlet`], [`SqsInlet`], and generation-only [`Owners`].
//!
//! REST intake endpoints (`Door`, `Access`, `outlets`) are retired; the
//! standalone `tessera-http` binary serves strictly OAuth 2.1 / OIDC plus
//! `/healthz` and `/readyz`.

mod inlet;
mod ownership;

pub use inlet::{Inlet, InletKnobs, InletOutcome, Push, SqsInlet, release_claim};
pub use ownership::Owners;
