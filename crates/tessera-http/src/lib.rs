//! Tessera OAuth 2.1 / OIDC identity and authorization server (`server`) plus
//! shared intake substrate (`intake::Inlet`, `intake::SqsInlet`, `intake::Owners`)
//! and admission config types (`config::IntakeConfig`, `config::InferenceAdmission`).
//!
//! This crate intentionally has zero dependency on `tessera-llm`, `rig-*`, or
//! LLM provider API keys.

pub mod config;
pub mod intake;
pub mod server;
