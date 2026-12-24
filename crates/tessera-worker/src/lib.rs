//! Tessera SQS drain worker: polls envelopes, hydrates server-owned DynamoDB
//! context, runs multi-turn LLM generation with tools and outbound MCP, streams
//! live agent deltas, and publishes durable 24-hour SSE replies before SQS
//! settlement.
//!
//! This crate intentionally has zero dependency on `axum` or `tessera-auth`.

pub use tessera_core::{digest_proof, envelope, keys, outlet};
pub use tessera_observability as observability;
pub use tessera_queue::{claim_check, sqs};
pub use tessera_store::{agent_prompt, context, record, redis_client, steering, task, usage};

pub mod compaction;
pub mod config;
pub mod drain;
pub mod generation;
pub mod health;
pub mod run;

pub use run::run;
