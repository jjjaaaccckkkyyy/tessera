# Outlets and transport

This page documents Tessera's operator-owned outlet service registry, split-channel stream ownership, Redis-backed canonical per-agent SSE replay, and HMAC-SHA3-512 push callback delivery. See [Index](README.md) for the full documentation map. The design follows [ADR-0009](../adr/0009-oauth-and-registered-outlets.md), [ADR-0010](../adr/0010-outlet-service-registry.md), and [ADR-0012](../adr/0012-oidc-identity-mcp-gateway-and-generation-id.md).

## Registry separation and split-channel ownership

Internal envelope preparation and Worker enforce different trust boundaries over outlet services. `OutletCatalog` validates `outlet.service` slugs and `outlet.target` keys from `OUTLET_CATALOG_JSON`, rejecting URL-shaped keys in `FORBIDDEN_TARGET_URL_KEYS`. Non-SSE `OutletDescriptor` values remain supported internally via `prepare_envelope`, while MCP `send_prompt` defaults to `sse`. `tessera worker` (`tessera-worker`) owns `OutletRegistry` directly; `OutletCatalog::from_registry` remains available in `tessera-core::outlet` for internal catalog validation.

`OutletRegistry` runs inside `tessera-worker` and owns the concrete `OutletService` implementations and any sink credentials. When Drain calls `open_stream`, the registry wraps the sequential `OutletSink` in a concrete `OutletStream` driven by a single background `pump_loop` task.

Generation receives a cloneable, synchronous `OutletEmitter`. Intermediate frames flow through a bounded FIFO `mpsc` channel sized by `OUTLET_CHANNEL_CAPACITY_DEFAULT` (256). When the channel fills, `emit` drops the frame and increments the dropped counter instead of blocking generation. Terminal delivery uses a separate `oneshot` channel via `finish(self, body)`. Consuming `self` prevents double-finish at compile time, drains queued frames up to `OUTLET_FLUSH_TIMEOUT_MS_DEFAULT` (250 ms), and applies centralized retry, backoff, and `CancellationToken` rules.

```mermaid
flowchart LR
  subgraph Intake["Internal preparation (secret-free)"]
    Req["prepare_envelope (internal)"]
    Cat["OutletCatalog"]
    UrlCheck{"Key in forbidden URL list?"}
    Reject["HTTP 400 rejection"]
  end

  subgraph Worker["Worker (owns secrets)"]
    Reg["OutletRegistry"]
    Emit["OutletEmitter (sync, cloneable)"]
    Mpsc["Bounded mpsc (cap 256, drop on full)"]
    Ctrl["oneshot ControlCmd (finish or abort)"]
    Stream["OutletStream (owned by Drain)"]
    Pump["pump_loop (drain within 250 ms)"]
    Retry{"Retryable finish error?"}
    Sink["OutletSink (SseService or CallbackService)"]
  end

  Req --> Cat
  Cat --> UrlCheck
  UrlCheck -->|Yes| Reject
  UrlCheck -->|No| Reg
  Reg --> Stream
  Stream --> Emit
  Emit -->|"Delta, Reasoning, Tool, Plan"| Mpsc
  Stream -->|"finish(self, body)"| Ctrl
  Mpsc --> Pump
  Ctrl --> Pump
  Pump -->|"send() best-effort"| Sink
  Pump -->|"finish() with backoff"| Retry
  Retry -->|Yes| Pump
  Retry -->|No| Sink
```

## SSE replay, live pub/sub, and push callbacks

The built-in `SseService` persists durable `"plan"` and `"reply"` events in `tessera_transport::Streams`. Redis stores registrations in `{prefix}outlet:reg:{id}`, canonical per-agent bindings in `{prefix}outlet:agent:{binding_hash}` (`Streams::ensure_for_agent`), events in `{prefix}outlet:stream:{id}`, idempotent reply pointers in `{prefix}outlet:reply:{id}:{generation_id}`, and live notifications on `{prefix}outlet:live:{id}`.

When a client opens canonical `GET /v1/events` (or `GET /v1/outlets/{outlet_id}/events`), `stream_outlet_sse` subscribes to the live channel before reading durable history. That ordering closes the gap between replay catch-up and live streaming. `GET /v1/events` closes cleanly at `min(access_token.exp, id_token.exp)` so callers reconnect cleanly after token rotation with zero `X-Outlet-Id` threading. Ephemeral deltas (`"delta"`, `"reasoning"`, `"tool"`) travel only on the live channel and omit the SSE `id` field so `Last-Event-ID` stays anchored on durable `<ms>-<seq>` Redis stream IDs. Durable writes emit `LiveSignal::DurableWake` and trigger an immediate replay read, backed by a 5-second safety poll (`LIVE_SAFETY_POLL`) or a 250 ms fallback poll (`FALLBACK_POLL`).

Both Redis and in-memory backends enforce a rolling 24-hour (`DEFAULT_EVENT_RETENTION_SECONDS`) window via `MINID =` on `XADD` and cutoff clamping in `READ_SCRIPT`. Only successful owner checks and publishes refresh `DEFAULT_REGISTRATION_TTL_SECONDS`. Terminal `"reply"` publication is atomic and idempotent per `(id, generation_id)`.

The opt-in `CallbackService` rejects all `outlet.target` parameters and disables HTTP redirects. Each outbound POST carries `x-timestamp` and `x-digest`, computed by `build_digest_proof` as lowercase hex HMAC-SHA3-512 of `"<timestamp>:<hex(SHA3-512(body))>"`. Receivers validate proofs with `verify_digest_proof` in constant time within `DIGEST_FRESHNESS_SECONDS` (300 seconds) and reject timestamps above `MAX_SAFE_SECONDS`.

```mermaid
sequenceDiagram
  participant Client as "HTTP Client"
  participant Intake as "Intake (outlets.rs)"
  participant Redis as "Redis (Streams)"
  participant Worker as "Worker (OutletSink)"
  participant Receiver as "Callback Receiver"

  Client->>Intake: "GET /v1/events (Bearer + X-Id-Token, Last-Event-ID)"
  Intake->>Redis: "SUBSCRIBE outlet:live:{id}"
  Intake->>Redis: "READ_SCRIPT (XRANGE after cursor, 24h cutoff)"
  Redis-->>Intake: "Durable plan/reply page (limit 100)"
  Intake-->>Client: "SSE replay with id: <ms>-<seq>"

  Worker->>Redis: "PUBLISH_DELTA (ephemeral, TTL refresh)"
  Redis-->>Intake: "LiveSignal::Delta"
  Intake-->>Client: "SSE event without id:"

  Worker->>Redis: "PUBLISH_SCRIPT (XADD MINID=, idempotent reply)"
  Redis-->>Worker: "event_id (existing or new)"
  Redis-->>Intake: "LiveSignal::DurableWake"
  Intake->>Redis: "READ_SCRIPT (drain strictly after cursor)"
  Intake-->>Client: "SSE reply with id: event_id"

  Worker->>Receiver: "POST body + x-timestamp + x-digest (HMAC-SHA3-512)"
  Receiver-->>Worker: "2xx accept (401/403/3xx permanent refuse)"
```

## Bounds and defaults

| Constant or setting | Value | Source | Role |
| --- | --- | --- | --- |
| `DEFAULT_OUTLET_SERVICE` | `"sse"` | `crates/tessera-core/src/outlet/mod.rs` | Default outlet service slug |
| `OUTLET_ID_MAX` | `256` bytes | `crates/tessera-core/src/envelope/mod.rs` | Maximum SSE outlet ID length |
| `OUTLET_ATTEMPTS_DEFAULT` | `3` | `crates/tessera-core/src/outlet/mod.rs` | Default terminal `finish` attempts |
| `OUTLET_ATTEMPTS_MAX` | `10` | `crates/tessera-core/src/outlet/mod.rs` | Operator upper bound on terminal attempts |
| `OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT` | `5_000` ms | `crates/tessera-core/src/outlet/mod.rs` | Default per-attempt `finish` timeout |
| `OUTLET_BACKOFF_BASE_MS_DEFAULT` | `200` ms | `crates/tessera-core/src/outlet/mod.rs` | Base exponential backoff between attempts |
| `OUTLET_FLUSH_TIMEOUT_MS_DEFAULT` | `250` ms | `crates/tessera-core/src/outlet/mod.rs` | Frame drain budget before terminal `finish` |
| `OUTLET_CHANNEL_CAPACITY_DEFAULT` | `256` | `crates/tessera-core/src/outlet/mod.rs` | Bounded FIFO `mpsc` buffer for intermediate frames |
| `FORBIDDEN_TARGET_URL_KEYS` | `url`, `callbackurl`, `webhookurl`, `replyto` | `crates/tessera-core/src/outlet/catalog.rs` | Case-insensitive forbidden target keys |
| `TIMESTAMP_HEADER` / `DIGEST_HEADER` | `"x-timestamp"` / `"x-digest"` | `crates/tessera-core/src/digest_proof.rs` | Callback proof headers |
| `DIGEST_FRESHNESS_SECONDS` | `300` s | `crates/tessera-core/src/digest_proof.rs` | Accepted clock skew window for proofs |
| `MAX_SAFE_SECONDS` | `(1 << 53) - 1` | `crates/tessera-core/src/digest_proof.rs` | Upper bound for parsed unix seconds |
| `DEFAULT_EVENT_RETENTION_SECONDS` | `86_400` s (24 h) | `crates/tessera-transport/src/lib.rs` | Rolling retention window for replayable events |
| `DEFAULT_REGISTRATION_TTL_SECONDS` | `86_400` s (24 h) | `crates/tessera-transport/src/lib.rs` | Idle TTL for outlet registrations |
| `DEFAULT_READ_LIMIT` | `100` | `crates/tessera-transport/src/lib.rs` | Maximum events returned per `Streams::read` page |
| `BROADCAST_CAPACITY` | `512` | `crates/tessera-transport/src/memory.rs` | In-memory live broadcast channel capacity |
| `LIVE_SAFETY_POLL` / `FALLBACK_POLL` | `5` s / `250` ms | `crates/tessera-mcp-server/src/server.rs` | Safety re-read interval with and without pub/sub |

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| Outlet contracts and knobs | `crates/tessera-core/src/outlet/mod.rs` | `DEFAULT_OUTLET_SERVICE`, `OUTLET_ATTEMPTS_DEFAULT`, `OUTLET_ATTEMPTS_MAX`, `OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT`, `OUTLET_BACKOFF_BASE_MS_DEFAULT`, `OUTLET_FLUSH_TIMEOUT_MS_DEFAULT`, `OUTLET_CHANNEL_CAPACITY_DEFAULT`, `CallbackBody`, `OutletDescriptor`, `OutletTarget`, `StreamOpen`, `OutletEvent`, `OutletError`, `StreamKnobs`, `OutletService`, `OutletSink` |
| Intake outlet catalog | `crates/tessera-core/src/outlet/catalog.rs` | `OutletCatalog`, `OutletCatalogEntry`, `FORBIDDEN_TARGET_URL_KEYS`, `from_json`, `from_registry`, `validate` |
| Registry and pump loop | `crates/tessera-core/src/outlet/registry.rs` | `OutletRegistry`, `OutletStream`, `OutletEmitter`, `open_stream`, `emit`, `finish`, `abort`, `pump_loop` |
| Built-in SSE service | `crates/tessera-core/src/outlet/sse.rs` | `SseService`, `validate_sse_target`, `SseSink`, `sse_publish_and_readback` |
| Opt-in callback service | `crates/tessera-core/src/outlet/callback.rs` | `CallbackService`, `CallbackSink`, `post_callback_once` |
| Digest proof signing and check | `crates/tessera-core/src/digest_proof.rs` | `TIMESTAMP_HEADER`, `DIGEST_HEADER`, `DIGEST_FRESHNESS_SECONDS`, `MAX_SAFE_SECONDS`, `DigestProof`, `build_digest_proof`, `verify_digest_proof` |
| Transport facade | `crates/tessera-transport/src/lib.rs` | `Streams`, `LiveSignal`, `LiveSubscription`, `TransportError`, `DEFAULT_EVENT_RETENTION_SECONDS`, `DEFAULT_REGISTRATION_TTL_SECONDS`, `DEFAULT_READ_LIMIT` |
| Redis transport backend | `crates/tessera-transport/src/redis.rs` | `RedisBackend`, `PUBLISH_SCRIPT`, `PUBLISH_DELTA_SCRIPT`, `READ_SCRIPT`, `AUTHORIZED_SCRIPT`, `ENSURE_BOUND_OUTLET_SCRIPT` |
| Memory transport backend | `crates/tessera-transport/src/memory.rs` | `MemoryBackend`, `BROADCAST_CAPACITY` |
| Gateway SSE HTTP route | `crates/tessera-mcp-server/src/server.rs` | `canonical_events`, `outlet_events`, `stream_outlet_sse` |
