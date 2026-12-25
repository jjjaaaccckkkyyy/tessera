# `tessera-transport`

This crate stores registered Outlet streams, 24-hour durable replay history, and live HTTP/2 push routing. It does **not** serve public HTTP or send model requests. The dedicated [SSE gateway](../tessera-sse-gateway/src/server.rs) serves `GET /v1/events` and `GET /v1/outlets/{outlet_id}/events`. [tessera-llm](../tessera-llm/README.md) handles model providers.

## From registration to replay

1. [`Streams::ensure_for_user`](./src/lib.rs) provisions and refreshes a canonical per-`(sub, client_id, user_id)` SSE outlet keyed under `{prefix}outlet:bind:agent:{binding_hash}` for `GET /v1/events`. [`Streams::register`](./src/lib.rs) also supports explicit opaque `outletId` registrations.
2. [`SseService`](../tessera-core/src/outlet/sse.rs) calls `publish`. Terminal `"reply"` events are committed atomically and idempotently in DynamoDB (`TransactWriteItems`, chunked safely above 300 KiB). Ephemeral `"plan"`, `"delta"`, `"reasoning"`, and `"tool"` signals travel exclusively over the live bus via [`Streams::open_delta_publisher`](./src/lib.rs).
3. `read` returns a bounded page strictly **after** a canonical `<ms>-<seq>` cursor (`0-0` starts at the oldest retained event inside the exact rolling 24-hour window). The HTTP handler maps `Last-Event-ID` to this cursor.

The [DynamoDB backend](./src/dynamodb.rs) reuses the shared `context` table (`pk`, `sk`, TTL `expires_at`) with isolated `outlet:` prefixes. The [Direct Rust HTTP/2 live push bus](./src/http2_bus.rs) micro-batches outbound `POST /internal/live/push` calls (`h2c` on internal `http://`, ALPN `h2` on `https://`) with constant-time bearer auth, jittered SWR route caching, and `410 Gone` stale-replica pruning. The [memory backend](./src/memory.rs) supports hermetic tests without external services.

Run `cargo test -p tessera-transport` for local checks. With LocalStack DynamoDB, run `cargo test --release -p tessera-transport --features it-dynamodb --test it_dynamodb`.
