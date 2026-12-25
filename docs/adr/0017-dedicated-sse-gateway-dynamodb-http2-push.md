# ADR-0017: Dedicated SSE gateway backed by DynamoDB replay and Direct Rust HTTP/2 push

- **Status**: Accepted
- **Date**: 2026-12-25
- **Supersedes (streaming transport only)**: Redis Streams + Pub/Sub SSE path in ADR-0009, ADR-0012, ADR-0013

## Context

Previously, `tessera-mcp-server` served both stateless MCP/workspace RPC traffic and long-lived SSE connections (`GET /v1/events`, `GET /v1/outlets/{outlet_id}/events`) backed by Redis Streams (24-hour replay) and Redis Pub/Sub (live wake and ephemeral delta fan-out).

This created two scaling bottlenecks:

1. **Redis fan-out & memory coupling**: every active SSE stream lived inside the MCP RPC process and depended on Redis Pub/Sub plus Redis Stream key retention (`76.26 KiB/conn` RSS and `p99=31.73ms`, `max=39.07ms` at 500 concurrent connections in the PR-0 trunk baseline).
2. **Read amplification & thundering herds**: ephemeral delta signals triggered redundant durable stream reads across waiters, and client reconnects lacked equal jitter.

## Decision

Split SSE delivery into a dedicated stateless gateway service (`crates/tessera-sse-gateway`, `tessera sse` subcommand) with zero Redis dependency:

- **Durable 24-hour replay on DynamoDB**: reuse the existing `context` table (`pk`, `sk`, TTL `expires_at`) with isolated `outlet:` prefixes (`reg`, `bind`, `stream`, `sub`). Terminal `"reply"` events use atomic conditional `TransactWriteItems` for idempotent publication and `CHUNK#` splitting (>300 KiB UTF-8 safe).
- **Direct Rust HTTP/2 live push**: micro-batched `POST /internal/live/push` (`h2c` prior knowledge for internal `http://`, ALPN `h2` for `https://`, bearer secret verified in constant time) keyed by `(replica_id, push_url)`, paired with jittered Stale-While-Revalidate (SWR) route caching and `410 Gone` stale-replica pruning. Zero external broker (no NATS, Zenoh, or Redis Pub/Sub).
- **Gateway boundary controls**: per-replica `Semaphore` admission cap returning `503` + `Retry-After: 5`, shutdown-aware `/readyz` (`503 draining`), and staggered graceful drain that keeps forwarding live events during a jittered window before emitting `retry:` + `: draining` and closing.
- **Least-privilege IAM**: `tessera_sse` receives only DynamoDB actions on the `context` table (no SQS, S3, KMS, or auth table access).
- **Broadcast buffer sizing**: `BROADCAST_CAPACITY = 64` per subscribed outlet (with `RecvError::Lagged` emitting `LiveSignal::catchup()`), keeping per-connection RSS well under 64 KiB.

## Verified Results

| Metric | PR-0 Trunk (`tessera mcp` + Redis, 500 conns / 50 gens) | PR-3 `tessera sse` (DynamoDB + HTTP/2 push, 2,000 conns / 100 gens) |
| --- | --- | --- |
| Connections OK / failed | 500 / 0 | 2,000 / 0 |
| Deltas received / dropped | 1,250 / 0 | 2,500 / 0 |
| Latency p50 / p95 / p99 / max | 9.01 / 30.30 / 31.73 / 39.07 ms | 9.69 / 16.34 / 18.51 / 21.82 ms |
| RSS per connection | 76.26 KiB | **51.43 KiB** |
| Redis Pub/Sub clients | 1 | **0** |

## Consequences

- `crates/tessera-transport/src/redis/` and `tessera-transport`'s `redis` dependency are deleted; `cargo tree -p tessera-sse-gateway -i redis` is empty.
- Local dev (`xtask dev`) runs `tessera sse` on `:18094` (internal push `:18095`) and `tessera mcp` internal push on `:18096`; Vite proxies `/v1/events` and `/v1/outlets` to `TESSERA_SSE_URL`.
- `tessera-worker` still uses Redis for tasks, steering, and ephemeral usage ledger; only the SSE streaming path moved off Redis.
- Moving `watch_generation_settlement` from `tessera-mcp-server` to `tessera-worker` remains a separate follow-up PR.
