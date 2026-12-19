//! OAuth-protected inbound MCP Streamable HTTP server (`POST`/`GET`/`DELETE /mcp`)
//! and agent SSE gateway.
//!
//! Verifies Bearer JWTs statelessly via public JWKS (`tessera_auth::JwtVerifier`),
//! holds zero private signing keys, zero LLM API keys, and zero `tessera-llm` /
//! `rig-*` / `rmcp` dependencies.

pub mod config;
pub mod server;
pub mod session;
