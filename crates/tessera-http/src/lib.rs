//! Tessera standalone OAuth 2.1 / OIDC identity and authorization server.
//!
//! This crate intentionally has zero dependency on `tessera-llm`, `rig-*`,
//! `tessera-queue`, `tessera-store`, `tessera-transport`, or LLM provider API keys.

pub mod config;
pub mod server;

pub use server::run;
