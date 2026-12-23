//! Redis-backed MCP log capture tests. Isolated from `it_redis` because `log` installs one global logger.

#![cfg(feature = "it-redis")]

#[path = "../it_support/mod.rs"]
mod it_support;
#[path = "../support/mod.rs"]
mod support;

mod mcp_logging;
