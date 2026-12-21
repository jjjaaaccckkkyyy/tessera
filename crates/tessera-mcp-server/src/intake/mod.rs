//! Shared intake module owned by `tessera-mcp-server` and reused by all-in-one
//! `tessera run`: [`Inlet`], [`SqsInlet`], and generation-only [`Owners`].

mod inlet;
mod ownership;

pub use inlet::{Inlet, InletKnobs, InletOutcome, Push, SqsInlet, release_claim};
pub use ownership::Owners;
