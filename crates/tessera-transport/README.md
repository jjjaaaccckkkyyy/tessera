# `tessera-transport`

This crate stores registered Outlet streams and the events clients can replay. It does **not** serve HTTP or send model requests. The [MCP gateway](../tessera-mcp-server/src/server.rs) serves the SSE connection. [tessera-llm](../tessera-llm/README.md) handles model providers.

## From registration to replay

1. [`Streams::ensure_for_agent`](./src/lib.rs) provisions and refreshes a canonical per-`(sub, client_id, agent_id)` SSE outlet keyed under `{prefix}outlet:agent:{binding_hash}` for `GET /v1/events`. [`Streams::register`](./src/lib.rs) also supports explicit opaque `outletId` registrations.
2. [`SseService`](../tessera-core/src/outlet/sse.rs) calls `publish`. A generation may produce multiple `plan` events. Publishing a terminal `reply` again for the same Outlet and `generationId` returns the original event ID. Later plans for that generation are refused.
3. `read` returns a bounded page **after** a Redis stream ID. `0-0` starts at the oldest retained event. The HTTP handler maps `Last-Event-ID` to this cursor. Save the ID only after processing the full event.

The [Redis backend](./src/redis.rs) enforces a rolling 24-hour replay window by default. Registration expiry is separate: successful ownership checks and publication refresh the registration, not the age of old events. The [memory backend](./src/memory.rs) supports tests without Redis.

Live subscriptions on Redis share a single per-replica multiplexed [Pub/Sub actor](./src/redis/pubsub.rs) that fans out messages over per-channel broadcast queues, automatically reconnects with batched `SUBSCRIBE` and bounded backoff on drop, and emits a `"catchup"` `DurableWake` so consumers replay any missed durable events. Ephemeral deltas use [`Streams::open_delta_publisher`](./src/lib.rs) to validate ownership once at open time and issue lean `PUBLISH` calls without per-token TTL refreshes.

Run `cargo test -p tessera-transport` for local checks. With [test Redis](../../README.md#test-tiers), run `cargo test -p tessera-transport --features it-redis`. The [HTTP tests](../tessera/tests/hermetic/registered_outlets.rs) cover ownership and reconnects.
