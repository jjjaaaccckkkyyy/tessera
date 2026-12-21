# `tessera`

The daemon connects the workspace crates. Start at [CLI dispatch](./src/cli.rs) for `tessera run`. [Daemon startup](./src/daemon.rs) merges `Auth::router()` with `tessera_mcp_server::server::build_embedded_router` (omitting duplicate `/.well-known/oauth-protected-resource`, `/healthz`, and `/readyz`) and passes shared clients to the MCP gateway and Drain. [Configuration](./src/config/mod.rs) resolves operator settings and rejects retired names. See the [configuration reference](../../docs/configuration.md) for flags and environment variables.

## Follow one generation

1. The [MCP gateway](../tessera-mcp-server/src/server.rs) verifies Bearer + `X-Id-Token` credentials, calls [`prepare_envelope`](../tessera-core/src/envelope/prepare.rs), and checks [generation ownership](../tessera-mcp-server/src/intake/ownership.rs). The [Inlet](../tessera-mcp-server/src/intake/inlet.rs) handles deduplication, backlog limits and enqueueing through [tessera-queue](../tessera-queue/README.md).
2. The [Drain](../tessera-worker/src/drain/mod.rs) receives the message and keeps it invisible while a worker runs. The [responder](../tessera-worker/src/drain/responder/mod.rs) loads Agent context, assembles tools and tries inference routes. Each leg calls [tessera-generation](../tessera-generation/README.md), which supplies policies to the [agent loop](../tessera-llm/README.md).
3. [Settlement](../tessera-worker/src/drain/settle.rs) saves the terminal reply, appends a delivered pair to context, records settlement and clears steering before deleting the SQS message. An unsuccessful stream write leaves the message for redelivery. [Post-settlement compaction](../tessera-worker/src/compaction.rs) runs separately from inline compaction.
4. Canonical `GET /v1/events` and `GET /v1/outlets/{outlet_id}/events` on the [MCP gateway](../tessera-mcp-server/src/server.rs) serve saved events over SSE. Clients can disconnect during generation and reconnect after settlement or token expiry using `Last-Event-ID`.

## Other entry points

- [tessera-spike](./src/bin/tessera-spike.rs) runs a single model request with canned context.
- [Integration tests](./tests) cover the public HTTP and CLI interfaces. [Shared fixtures](./tests/support) provide loopback servers; [service fixtures](./tests/it_support) provision isolated Redis and LocalStack resources.

Run `cargo test -p tessera --test cli --test registered_outlets --test drain_units` without external services. For a live queue, see the [service tiers](../../README.md#test-tiers).
