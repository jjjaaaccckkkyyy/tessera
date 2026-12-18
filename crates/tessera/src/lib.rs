//! Tessera: the agent daemon. `main.rs` is a thin shell over this library so
//! integration tests drive the same code paths the binary runs.

pub mod claim_check;
pub mod cli;
pub mod compaction;
pub mod config;
pub mod context;
pub mod daemon;
pub mod digest_proof;
pub mod drain;
pub mod envelope;
pub mod generation;
pub mod intake;
pub mod keys;
pub mod observability;
pub mod outlet;
pub mod postprocess;
pub mod record;
pub mod redis_client;
pub mod simulate;
pub mod simulate_attachments;
pub mod sqs;
pub mod steering;
pub mod task;
pub mod usage;
