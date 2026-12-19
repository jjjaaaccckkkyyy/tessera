//! Re-exports generation policies, built-in tools, and outbound MCP client.

pub use tessera_generation::*;
pub use tessera_mcp as mcp;
pub use tessera_tools::{
    FetchConfig, SearchConfig, fetch, fetch_content, fetch_retry, search, search_providers, shrink,
};
