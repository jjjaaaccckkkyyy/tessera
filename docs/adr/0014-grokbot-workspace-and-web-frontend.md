# Grok Bot workspace and web frontend over the 3-service architecture

This extends Tessera with a single-owner multi-bot workspace (direct and multi-bot group chats with bounded `@mention` handoffs, idempotent scheduled routines, reusable skills, and a live Activity drawer) and a web frontend (`web/`), without voice-to-voice. It preserves the privilege-separated 3-service architecture (`tessera http`, `tessera mcp`, `tessera worker`) and the invariants of ADR-0001 through ADR-0013.

## Context

Under ADR-0012 and ADR-0013, Tessera runs as three separated processes: `tessera http` (OAuth 2.1 / OIDC identity), `tessera mcp` (dual-token MCP + SSE gateway), and `tessera worker` (SQS Drain, LLM generation, tools, and outbound MCP). That baseline exposed raw MCP tool calls and a single per-agent SSE stream, but lacked:

- Persistent workspace metadata for multiple bot teammates, reusable skills, direct vs. group threads, and recurring routines.
- Safe multi-bot handoff routing inside group threads without runaway echo storms.
- A browser-ready auth, CORS/proxy, SSE reconnect, and event-reduction contract backed by empirical testing against the live binaries.
- A pending-prompt persistence seam so mid-stream page reloads never orphan an in-flight AI reply before `ContextStore` commits.

Three throwaway prototypes (Proto 1: auth + SSE token-expiry reconnect; Proto 2: multi-bot group routing & loop cap; Proto 3: SSE event reducer) were run against `target/debug/tessera-http`, `target/debug/tessera-mcp-server`, Docker `redis:7-alpine`, and `localstack/localstack:4.14.0` (`sqs,s3,dynamodb`) with Node `v24.21.0`, `access_token_ttl_secs=5`, `id_token_ttl_secs=5`, `refresh_token_ttl_secs=3600`, and `REDIS_KEY_PREFIX=tessera-proto:`.

## Decision

1. **Workspace domain model without voice-to-voice (`tessera-core`, `tessera-store`).**
   - Add single-owner workspace entities in `crates/tessera-core/src/workspace.rs`: `BotRecord` (with `BotSkill` templates and optional route override), `ThreadRecord` (`ThreadKind::Direct` or `ThreadKind::Group`, 2 to 6 unique participants via `MIN_GROUP_BOTS` / `MAX_GROUP_BOTS`), `ThreadMessageMeta`, and `RoutineRecord`.
   - Seed three starter teammates (`@chief`, `@researcher`, `@builder`) for a new user via `starter_bots` with unset route overrides so they inherit the gateway's active default route.
   - Persist workspace records in `WorkspaceStore` (`crates/tessera-store/src/workspace.rs`), sharing the existing DynamoDB `CONTEXT_TABLE` (`pk: S, sk: S`) with zero new tables using prefixed partitions: `{prefix}ws:bots:{agent_id}`, `{prefix}ws:threads:{agent_id}`, `{prefix}ws:thread-meta:{agent_id}:{thread_id}`, `{prefix}ws:routines:{agent_id}`, and `{prefix}ws:routine-index`.
   - Scope voice-to-voice explicitly out of this ADR.

2. **Preserve ADR-0001 through ADR-0013 invariants and the 3-service split.**
   - **`tessera http`:** retains sole ownership of Ed25519 signing keys, OAuth 2.1 / OIDC token issuance, passkeys/OTP, and BFF sessions (ADR-0012, ADR-0013).
   - **`tessera mcp`:** remains the sole caller gateway (holding no signing keys or LLM provider keys), preparing Envelopes strictly through internal `prepare_envelope` (ADR-0012) and serving canonical `GET /v1/events` plus workspace HTTP routes backed by `WorkspaceStore` and the routine scheduler.
   - **`tessera worker`:** remains the sole SQS Drain, LLM, tool, outbound MCP, and compaction runtime.
   - **Session reuse:** map each workspace thread 1:1 to `session_id = thread_id`, reusing `ContextStore` (ADR-0001, ADR-0005, ADR-0008, ADR-0011) with no duplicate transcript store.
   - **Idempotency via `generationId`:** feed deterministic SHA-256-prefixed IDs into Tessera's existing `intake:seen:{generationId}` deduplication (ADR-0012):
     - Bot-to-bot handoffs: `handoff_generation_id` -> `hoff-<first 32 hex chars of sha256("handoff:{parent_generation_id}:{hop}:{target_bot_id}")>`.
     - Routine ticks: `routine_generation_id` -> `rt-<first 32 hex chars of sha256("routine:{routine_id}:{tick_bucket}")>`.
   - **Activity / "Computer" drawer:** surface live `plan`, `reasoning`, and `tool` frames from canonical `GET /v1/events` (backed by Tessera's built-in search/fetch tools and outbound MCP registry) alongside persisted `ToolCallSummary` and `plan_steps` in `ThreadMessageMeta`.

3. **Bounded multi-bot group routing (`resolve_group_mentions`).**
   - Strip fenced code blocks (`` ``` `` and `~~~`) and multi-backtick inline code spans, mask URLs (`http://`, `https://`, `www.`), skip email local-parts, match `@handle` case-insensitively with punctuation/possessive boundaries, exclude `sender_bot_id`, and deduplicate preserving first-seen order.
   - Restrict `@everyone` expansion to human senders (`sender_bot_id.is_none()`).
   - Enforce both a per-thread hop limit (`DEFAULT_HANDOFF_HOPS = 3`, clamped to `1..=6` via `MAX_HANDOFF_HOPS`) and a per-root-turn dispatch cap (`MAX_HANDOFF_DISPATCHES_PER_ROOT = 12`) to prevent `O(N^H)` echo storms.

4. **Pending human prompt persistence (`ThreadMessageMeta`).**
   - Write `ThreadMessageMeta` (human `prompt`, `generation_id`, `root_generation_id`, `bot_id`, `hop`, `parent_generation_id`, initial `GenerationStatus`) at send time before `ContextStore` commits on reply, so mid-stream page reloads recover both the human prompt bubble and the in-flight AI bubble.

5. **Isoquant wire defaults (`crates/tessera-llm/src/wire.rs`, `crates/tessera-llm/src/providers.rs`).**
   - On `RouteService::Isoquant` legs, send the `Isoquant-ZDR: required` HTTP header in `TesseraWire::encode` (omitted on OpenRouter) and serialize effort as top-level `reasoning_effort` (whereas OpenRouter continues to serialize `reasoning: { "effort": ... }`).

6. **Browser transport, token refresh serialization, and SSE reducer contract (`web/`).**
   - Support browser cross-origin access via same-origin proxy (Vite dev proxy / production BFF or reverse proxy) and/or explicit CORS allowing `Authorization`, `X-Id-Token`, `Last-Event-ID`, `Content-Type`, and `Mcp-Session-Id` (exposing `X-Outlet-Id` and `Mcp-Session-Id`) with `check_origin` aligned to allowed web origins.
   - Stream `GET /v1/events` via `fetch()` + `ReadableStream` (not `EventSource`, which cannot attach custom auth headers).
   - Refresh proactively before `effective_exp = min(access_token.exp, id_token.exp)` (e.g., `exp - 2s` for short test TTLs or `min(exp - 30s, exp * 0.8)` for longer TTLs) and serialize `refresh_token` rotation across browser tabs (`navigator.locks` + `BroadcastChannel`, or server-side in a BFF).
   - Validate and send only canonical `<u64>-<u64>` values for `Last-Event-ID`.
   - Reduce SSE frames by `{role}:{generationId}`, track `seenDurableIds` + monotonic `lastDurableEventId`, ignore durable `plan`/`reply` and ephemeral frames once a generation reaches terminal `delivered`/`failed`, and treat `reply.replyText` as authoritative.

## Empirical prototype findings

All measurements below are taken directly from the Phase 1 prototype run (`RESULTS.md`):

- **CORS preflight `405` and origin checks (Proto 1):** Neither `tessera-http` nor `tessera-mcp-server` installed a CORS layer:
  - `OPTIONS /oauth/token`, `OPTIONS /identity/otp/start`, and `OPTIONS /v1/events` (from `http://localhost:5173` and `https://app.tessera.example`) all returned `405` with `ACAO: null` (`Allow: POST` for the first two; `Allow: GET,HEAD` for `/v1/events`).
  - `POST /mcp` and `GET /v1/events` from `https://app.tessera.example` returned `403` (`{"error":"origin not allowed"}`).
  - `GET /v1/events` from `http://localhost:5173` returned `200` (`x-outlet-id` returned via loopback bypass in `check_origin`, still with `ACAO: null`).
- **`refresh_token` rotation & replay family revocation (Proto 1, LocalStack DynamoDB):**
  - First rotation returned `200 OK` in `42.24 ms`; `id_token` `nonce` was `"proto-nonce-1"` on initial `authorization_code` grant and `null` on `refresh_token` grant.
  - Replaying an old single-use `refresh_token` returned `400` (`refresh token replay detected; token family revoked`), and immediately using the newly rotated token also returned `400` (`invalid, expired, or revoked refresh_token`). Unserialized multi-tab refreshes therefore log out every tab.
- **Reactive vs. proactive SSE reconnect (Proto 1, 12.5s run, 100ms delta / 1s plan / 4s reply cadence, 5s token TTL):**
  - Reactive (wait for close): `12,588.4 ms` duration, `3` connections, `2` rotations, refresh latency `88.05 – 100.25 ms`, reconnect gap **`+109.78 ms`, `+100.76 ms`**, max inter-delta gap **`210.74 ms`**, durable `17 / 17 / 0` dropped (`0` raw dups), ephemeral deltas `122 / 119 / 3` dropped (`0` raw dups).
  - Proactive (`exp - 2s`, 100ms overlap): `12,927.2 ms` duration, `5` connections, `4` rotations, refresh latency `77.77 – 94.45 ms`, new stream open to `200` headers `6.37 – 9.74 ms`, reconnect gap **`-101.55 ms` to `-100.85 ms`** (`0 ms` dead window), max inter-delta gap **`108.22 ms`**, durable `17 / 17 / 0` dropped (`0` raw dups), ephemeral deltas `122 / 121 / 1` dropped (initial `d#1` at boot; `0` lost across all 4 rotations) with `4` raw duplicates (`1` per overlap window).
- **Ephemeral frames carry no `id:`, `id_token` expiry race, and `Last-Event-ID` (Proto 1):**
  - Durable `plan`/`reply` frames carried `id:` (`<ms>-<seq>`, e.g. `1797871374637-0`): `17 / 17` in both modes.
  - Ephemeral `delta` frames carried no `id:` (`id: null`): `119 / 119` (reactive) and `125 / 125` (proactive), so identical adjacent chunks cannot be deduplicated by `(generationId, text)` during proactive overlap.
  - Connecting with a fresh `access_token` (`exp = T+3s`) and older `id_token` (`exp = T`) closed cleanly (`200 OK` EOF) at `1,752.1 ms`; reconnecting with the expired `id_token` returned `401 Unauthorized`.
  - Non-canonical `Last-Event-ID` values `"123"` and `"01-0"` returned `400` (`{"error":"invalid Last-Event-ID"}`).
- **Mention parsing, ping-pong, and `@everyone` `O(N^H)` echo storm (Proto 2):**
  - Mention parser passed `10/10` suites (case-insensitive matching, self-exclusion, punctuation/possessive `@botA's`, hyphenated `@bot-a`, and ignoring emails, URLs, inline code spans, and `` ``` `` / `~~~` fenced blocks).
  - Adversarial `@botA` ↔ `@botB` ping-pong (`max_handoff_hops=4`) terminated in `9` messages (`1 + 2×4`, hops `0..4`), `2` hop-5 dispatches blocked, `8` self-mentions ignored, `17` duplicate retries rejected.
  - `@everyone` broadcast (`N=4` bots, `max_handoff_hops=2`) produced `17` messages (`1 + N + N×(N-1)`), `36` hop-3 dispatches blocked, `33` duplicate retries rejected — demonstrating that `max_handoff_hops` alone permits `O(N^H)` fan-out (`161` messages at `N=4, H=4`).
- **SSE reducer & pending prompt reload (Proto 3):**
  - All 5 scenarios passed (normal streaming, mid-stream reconnect, mid-stream page reload, deterministic failure + replay, interleaved concurrent generations `ga`/`gb`) with `0` duplicate bubbles and `0` dropped durable replies.
  - Because `ContextStore` appends the `(human, ai)` pair only when `reply` commits, a mid-stream page reload for an in-flight turn (`g11`) recovered the AI bubble from SSE replay but lost the human prompt bubble until persisted in `ThreadMessageMeta` at send time.

## Considered options

- **Collapse `tessera mcp` and `tessera worker` into `tessera http` for the web app.** Rejected because it breaks ADR-0013 privilege boundaries (signing keys, gateway surface, and LLM/MCP credentials must stay in separate processes).
- **Use browser `EventSource` for `GET /v1/events`.** Rejected because `EventSource` cannot send custom `Authorization`, `X-Id-Token`, or `Last-Event-ID` headers.
- **Create a separate DynamoDB table for workspace entities.** Rejected because reusing `CONTEXT_TABLE` with `{prefix}ws:*` partition keys avoids extra table provisioning and TTL wiring while keeping auth isolation intact (`AUTH_TABLE_NAME != CONTEXT_TABLE`).
- **Bound group threads solely by `max_handoff_hops`.** Rejected after Proto 2 showed `O(N^H)` fan-out on `@everyone` echoes (`161` messages at `N=4, H=4`); human-only `@everyone` plus `MAX_HANDOFF_DISPATCHES_PER_ROOT` caps worst-case work deterministically.
- **Include voice-to-voice streaming.** Explicitly out of scope for this workspace design.

## Relationship to earlier ADRs

- **ADR-0001, ADR-0005, ADR-0008, ADR-0011:** Preserved unchanged. `ContextStore` remains the sole owner of rolling conversation history, keyed by `ContextKey { agent_id, session_id }` with `session_id = thread_id`; `WorkspaceStore` shares `CONTEXT_TABLE` under distinct `{prefix}ws:*` partitions.
- **ADR-0012:** Dual-token OIDC identity, internal `prepare_envelope`, canonical `GET /v1/events`, and `generationId` idempotency remain intact and now also deduplicate `hoff-…` handoffs and `rt-…` routine ticks.
- **ADR-0013:** Separate `tessera http`, `tessera mcp`, and `tessera worker` processes and disjoint credential boundaries remain unchanged.

## Consequences

- `tessera mcp` gains workspace metadata access (`CONTEXT_TABLE`), routine polling knobs (`ROUTINE_POLL_INTERVAL_MS`, `ROUTINE_MIN_INTERVAL_SECS`), and optional default inference routing (`GENERATION_INFERENCE_ROUTING`).
- Browser clients must serialize `refresh_token` rotations across tabs, use `fetch()` streaming with proactive refresh at `min(access_token.exp, id_token.exp)`, validate canonical `<u64>-<u64>` `Last-Event-ID` cursors, and reconcile replies from `reply.replyText`.
- Ephemeral delta overlap deduplication remains a known follow-up if exact per-chunk ordering is needed across proactive reconnect windows (adding a per-generation monotonic `seq` to `LiveSignal::Delta` or switching active delta sinks atomically).
- Voice-to-voice remains excluded.
