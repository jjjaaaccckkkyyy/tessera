# `tessera-mcp`

This crate discovers and invokes remote tools over Model Context Protocol (MCP) Streamable HTTP. It does not run the agent loop or launch local tool processes.

## Follow a tool call

1. [Configuration](./src/lib.rs) defines `McpConfig`, server entries, supported protocol revisions and tool limits. [`McpHandle`](./src/registry.rs) resolves servers and binds the tools available to an attempt.
2. The [Redis catalog](./src/catalog.rs) caches tool definitions. Inspect `CatalogKeyContext` when changing which requests may share a catalog entry. `McpExecutor` dispatches calls to bound tools.
3. [`McpClient`](./src/client.rs) manages sessions and sends JSON-RPC requests. [Egress policy](./src/egress.rs) checks destinations. [Outbound OAuth](./src/oauth.rs) resolves server credentials, builds client assertions and caches access tokens.

Outbound MCP authentication is separate from [tessera-auth](../tessera-auth/README.md), which verifies callers at Intake. A remote tool's timeout or output limit belongs in the MCP configuration and execution path, not the LLM provider client.

Run `cargo test -p tessera --test mcp_config --test mcp_transport --test mcp_allowlist_timeouts`. With [test Redis](../../README.md#test-tiers), `it_redis_catalog` exercises the shared catalog.
