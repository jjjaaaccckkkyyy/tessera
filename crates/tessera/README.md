# `tessera`

The daemon connects the workspace crates. Start at [CLI dispatch](./src/cli.rs) for `tessera run` or `tessera simulate`. [Daemon startup](./src/daemon.rs) builds the clients and passes them to Intake and the Drain. [Configuration](./src/config/mod.rs) resolves operator settings and rejects retired names. See the [configuration reference](../../docs/configuration.md) for flags and environment variables.

## Follow one message

1. [Intake](../tessera-http/src/intake/mod.rs) authenticates the request, validates the Envelope and checks [ownership](../tessera-http/src/intake/ownership.rs). The [Inlet](../tessera-http/src/intake/inlet.rs) handles deduplication, backlog limits and enqueueing through [tessera-queue](../tessera-queue/README.md).
2. The [Drain](../tessera-worker/src/drain/mod.rs) receives the message and keeps it invisible while a worker runs. The [responder](../tessera-worker/src/drain/responder/mod.rs) loads Agent context, assembles tools and tries inference routes. Each leg calls [tessera-generation](../tessera-generation/README.md), which supplies policies to the [agent loop](../tessera-llm/README.md).
3. [Settlement](../tessera-worker/src/drain/settle.rs) saves the terminal reply, appends a delivered pair to context, records settlement and clears steering before deleting the SQS message. An unsuccessful stream write leaves the message for redelivery. [Post-settlement compaction](../tessera-worker/src/compaction.rs) runs separately from inline compaction.
4. [Outlet routes](../tessera-http/src/intake/outlets.rs) serve saved events over SSE. Clients can disconnect during generation and reconnect after settlement. See the [registration sequence](../../README.md#registering-an-outlet).

## Other entry points

- [Simulator wiring](./src/simulate.rs) builds the local loopback path or starts an external [simulator session](../tessera-sim/README.md).
- [tessera-spike](./src/bin/tessera-spike.rs) runs a single model request with canned context.
- [Integration tests](./tests) cover the public HTTP and CLI interfaces. [Shared fixtures](./tests/support) provide loopback servers; [service fixtures](./tests/it_support) provision isolated Redis and LocalStack resources.

Run `cargo test -p tessera --test cli --test registered_outlets --test drain_units` without external services. For a live queue, see the [service tiers](../../README.md#test-tiers).
