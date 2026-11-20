//! Tessera: the agent daemon. `main.rs` is a thin shell over this library so
//! integration tests drive the same code paths the binary runs.

pub mod claim_check;
pub mod cli;
pub mod config;
pub mod daemon;
pub mod envelope;
pub mod generation;
pub mod intake;
pub mod keys;
pub mod redis_client;
pub mod sqs;
