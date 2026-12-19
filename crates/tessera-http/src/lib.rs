//! Tessera HTTP edge: OAuth 2.1 authorization server, prompt/envelope intake
//! defaulting to SSE outlets on the same HTTP server, live agent SSE streaming,
//! and health/readiness endpoints.
//!
//! This crate intentionally has zero dependency on `tessera-llm`, `rig-*`, or
//! LLM provider API keys.

pub mod config;
pub mod intake;
