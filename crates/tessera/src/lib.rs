//! Tessera: the agent daemon. `main.rs` is a thin shell over this library so
//! integration tests drive the same code paths the binary runs.

pub use tessera_core::{digest_proof, envelope, keys, outlet};
pub use tessera_http::intake;
pub use tessera_observability as observability;
pub use tessera_queue::{claim_check, sqs};
pub use tessera_store::{context, record, redis_client, steering, task, usage};
pub use tessera_worker::{compaction, drain};

pub mod cli;
pub mod config;
pub mod daemon;
pub mod generation;
pub mod simulate;
pub use tessera_sim::attachments as simulate_attachments;
