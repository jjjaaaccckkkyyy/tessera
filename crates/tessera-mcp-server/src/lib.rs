//! OAuth/OIDC-protected stateless inbound MCP Streamable HTTP server (`POST /mcp`).
//!
//! Verifies Bearer access tokens and `X-Id-Token` OIDC identity tokens statelessly via
//! public JWKS (`tessera_auth::JwtVerifier::authenticate_identity`), holds zero private
//! signing keys, zero LLM API keys, and zero `tessera-llm` / `rig-*` / `rmcp` dependencies.

pub mod config;
pub mod intake;
mod run;
pub mod server;
pub mod workspace;

pub use run::run;
