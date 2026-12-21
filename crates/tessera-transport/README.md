# `tessera-transport`

This crate stores registered Outlet streams and the events clients can replay. It does **not** serve HTTP or send model requests. The [MCP gateway](../tessera-mcp-server/src/server.rs) serves the SSE connection. [tessera-llm](../tessera-llm/README.md) handles model providers.

## From registration to replay

1. [`Streams::register`](./src/lib.rs) binds an opaque `outletId` to an Agent, subject and OAuth client. Intake calls `authorized` for submission and `agent` for reading after it verifies the caller's credential and scope.
2. [`SseService`](../tessera-core/src/outlet/sse.rs) calls `publish`. A message may produce multiple `plan` events. Publishing a terminal `reply` again for the same Outlet and message returns the original event ID. Later plans for that message are refused.
3. `read` returns a bounded page **after** a Redis stream ID. `0-0` starts at the oldest retained event. The HTTP handler maps `Last-Event-ID` to this cursor. Save the ID only after processing the full event.

The [Redis backend](./src/redis.rs) enforces a rolling 24-hour replay window by default. Registration expiry is separate: successful ownership checks and publication refresh the registration, not the age of old events. The [memory backend](./src/memory.rs) supports tests without Redis.

Run `cargo test -p tessera-transport` for local checks. With [test Redis](../../README.md#test-tiers), run `cargo test -p tessera-transport --features it-redis`. The [HTTP tests](../tessera/tests/registered_outlets.rs) cover ownership and reconnects.
