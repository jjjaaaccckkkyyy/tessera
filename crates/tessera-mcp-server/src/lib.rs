//! OAuth/OIDC-protected inbound MCP Streamable HTTP server (`POST`/`GET`/`DELETE /mcp`)
//! and canonical per-agent SSE gateway (`GET /v1/events`, `GET /v1/outlets/{outlet_id}/events`).
//!
//! Verifies Bearer access tokens and `X-Id-Token` OIDC identity tokens statelessly via
//! public JWKS (`tessera_auth::JwtVerifier::authenticate_identity`), holds zero private
//! signing keys, zero LLM API keys, and zero `tessera-llm` / `rig-*` / `rmcp` dependencies.

pub mod config;
pub mod intake;
mod run;
pub mod server;
pub mod session;
pub mod workspace;

pub use run::run;
