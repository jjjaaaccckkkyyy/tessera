# Tessera Architecture

Tessera is a Rust (edition 2024, Rust 1.98) agent daemon and separated-service runtime. It authenticates callers with OAuth 2.1 access tokens and first-party OIDC `id_token` JWTs, accepts prompts over MCP Streamable HTTP, prepares SQS Envelopes internally via `prepare_envelope`, buffers work on SQS with S3 claim-check, hydrates server-owned conversation context from DynamoDB, executes multi-turn LLM generation with tools and mid-turn steering on Tokio, streams replies over canonical per-agent Redis-backed SSE streams (`GET /v1/events`) or internal operator-registered outlets, and compacts long conversations asynchronously.

Vocabulary is defined in `GLOSSARY.md`. Durable decisions live in `docs/adr/`. Runtime configuration knobs live in `docs/configuration.md`.

## 1. Runtime Topology and Binaries

Tessera builds five binaries from one acyclic 14-crate Cargo workspace (`Cargo.toml`):

| Binary | Entry point | Role | External dependencies |
| --- | --- | --- | --- |
| `tessera` (`http`, `mcp`, `worker`) | `crates/tessera/src/main.rs` | Unified CLI dispatcher invoking the shared `tessera_http::run`, `tessera_mcp_server::run`, and `tessera_worker::run` entry points | Same per-subcommand dependencies as the standalone service binary it invokes |
| `tessera-http` | `crates/tessera-http/src/main.rs` | Standalone OAuth 2.1 / OIDC identity and authorization server (`Auth::router()`, `/healthz`, `/readyz`, exported `tessera_http::run`) | DynamoDB (auth), mail bridge |
| `tessera-worker` | `crates/tessera-worker/src/main.rs` | Standalone SQS Drain worker, LLM generation runtime, tool/MCP execution, compaction, and zero-Axum `/healthz` + `/readyz` probe (exported `tessera_worker::run`) | Redis, DynamoDB (context), SQS, optional S3, LLM providers, outbound MCP, optional Langfuse |
| `tessera-mcp-server` | `crates/tessera-mcp-server/src/main.rs` | Sole external caller gateway: OAuth+OIDC-protected inbound MCP Streamable HTTP server (`/mcp`) and canonical `GET /v1/events` + `GET /v1/outlets/{outlet_id}/events` SSE gateway (exported `tessera_mcp_server::run`) | Redis, DynamoDB (auth `generation#` ownership), SQS, optional S3, JWKS from `tessera-http` |
| `tessera-spike` | `crates/tessera/src/bin/tessera-spike.rs` | Minimal single-reply OpenRouter/OpenAI-compatible smoke binary | LLM endpoint only |

Splitting `tessera-http`, `tessera-worker`, and `tessera-mcp-server` separates privilege boundaries: `tessera-http` holds OAuth/OIDC signing keys only; `tessera-worker` never compiles Axum or holds signing keys; and `tessera-mcp-server` holds no signing keys, LLM provider credentials, or `rig-core` code.

```mermaid
flowchart LR
    Client[Browser / Auth Client] -->|HTTPS OAuth/OIDC + Passkey/OTP| HTTP[tessera-http]
    McpClient[MCP / Caller Client] -->|Bearer + X-Id-Token /mcp + /v1/events| MCPS[tessera-mcp-server]

    HTTP -->|Users, tokens, keys| AuthDB[(DynamoDB Auth)]
    MCPS -->|JWKS fetch| HTTP
    MCPS -->|generation# ownership| AuthDB
    MCPS -->|prepare_envelope + Enqueue| SQS[(SQS + S3)]

    SQS -->|Long-poll + Heartbeat| Worker[tessera-worker]
    Worker -->|Hydrate + Append| CtxDB[(DynamoDB Context)]
    Worker -->|Steering + Tasks + Catalog| Redis[(Redis >= 7)]
    Worker -->|Publish deltas / reply| Redis
    Worker -->|LLM Stream| LLM[OpenRouter / Isoquant]
    Worker -->|Outbound Tools| Tools[Search / Fetch / MCP]
    Worker -.->|OTLP Traces| Langfuse[Langfuse]

    Redis -->|SSE Replay + Live PubSub| MCPS
```

## 2. Workspace Crate Dependency Graph

All 14 workspace crates form a strict DAG with downward-only dependencies (verified from `cargo metadata --no-deps`):

```mermaid
flowchart TB
    tessera[tessera]
    http[tessera-http]
    worker[tessera-worker]
    mcps[tessera-mcp-server]

    gen[tessera-generation]
    llm[tessera-llm]
    mcp[tessera-mcp]
    obs[tessera-observability]
    store[tessera-store]
    tools[tessera-tools]
    queue[tessera-queue]
    auth[tessera-auth]
    core[tessera-core]
    transport[tessera-transport]

    tessera --> http
    tessera --> mcps
    tessera --> worker
    tessera --> auth
    tessera --> gen
    tessera --> mcp
    tessera --> obs
    tessera --> queue
    tessera --> store
    tessera --> tools
    tessera --> core
    tessera --> transport

    mcps --> auth
    mcps --> obs
    mcps --> queue
    mcps --> store
    mcps --> core
    mcps --> transport

    http --> auth
    http --> obs
    http --> core

    worker --> gen
    worker --> mcp
    worker --> obs
    worker --> queue
    worker --> store
    worker --> tools
    worker --> core
    worker --> transport

    gen --> llm
    gen --> tools
    gen --> core

    llm --> core
    mcp --> tools
    mcp --> core
    obs --> core
    store --> core
    tools --> core
    core --> transport
```

| Crate | Primary responsibility | Key source files |
| --- | --- | --- |
| `tessera-transport` | Outlet registration, canonical per-agent SSE streams (`Streams::ensure_for_agent`), Redis stream event retention (24h rolling TTL), deduplication, and live pub/sub + replay | `crates/tessera-transport/src/lib.rs` |
| `tessera-core` | Internal-only v1 `Envelope` schema (`generationId`, `prompt`, `systemPromptTemplate`, `sessionId`, `outlet`) and `prepare_envelope` builder, workspace domain types and bounded mention routing (`BotRecord`, `ThreadRecord`, `ThreadMessageMeta`, `RoutineRecord`, `resolve_group_mentions`, `handoff_generation_id`, `routine_generation_id`), effort vocabulary, HMAC-SHA3-512 digest proofs, `OutletRegistry` / `OutletStream` / `OutletCatalog` / `OutletEmitter`, Redis key layout, tool traits, and async `log_context` | `crates/tessera-core/src/envelope/mod.rs`, `crates/tessera-core/src/envelope/prepare.rs`, `crates/tessera-core/src/workspace.rs`, `crates/tessera-core/src/log_context.rs`, `crates/tessera-core/src/outlet/mod.rs`, `crates/tessera-core/src/outlet/registry.rs`, `crates/tessera-core/src/outlet/catalog.rs`, `crates/tessera-core/src/outlet/sse.rs`, `crates/tessera-core/src/outlet/callback.rs` |
| `tessera-auth` | OAuth 2.1 + OIDC authorization server, `id_token` issuance (`id_token_ttl_secs`), PKCE, device flow, email OTP, WebAuthn passkeys (`displayName`), `PATCH /identity/profile`, browser sessions, and dual-token `JwtVerifier::authenticate_identity` (`typ != "at+jwt"`) | `crates/tessera-auth/src/oauth.rs`, `crates/tessera-auth/src/verifier.rs`, `crates/tessera-auth/src/identity/routes.rs` |
| `tessera-queue` | SQS Standard fabric, visibility heartbeat extender, and S3 claim-check pointer store (with 5s delete abort) | `crates/tessera-queue/src/sqs.rs`, `crates/tessera-queue/src/claim_check.rs` |
| `tessera-store` | Redis client/version floor (>= 7.0), session-scoped DynamoDB Agent context store (`ContextKey`, `ContextLoader`), `WorkspaceStore` (bots, threads, thread message metadata, routines sharing `CONTEXT_TABLE`), steering queue, task registry, and usage ledger | `crates/tessera-store/src/context.rs`, `crates/tessera-store/src/workspace.rs`, `crates/tessera-store/src/record.rs`, `crates/tessera-store/src/steering.rs`, `crates/tessera-store/src/task.rs` |
| `tessera-tools` | Built-in `web_search` ladder (Brave, Exa, Firecrawl, Octen), SSRF-guarded `web_fetch`, HTML extraction, and output shrinking | `crates/tessera-tools/src/search.rs`, `crates/tessera-tools/src/fetch.rs` |
| `tessera-mcp` | Outbound Streamable-HTTP MCP registry, egress allowlist, OAuth2 private-key-jwt, actor assertions, and single-flight Redis tool catalog | `crates/tessera-mcp/src/registry.rs`, `crates/tessera-mcp/src/oauth.rs` |
| `tessera-observability` | `.env` loading (`dotenvy`), `log` + `env_logger` setup with `serde_json` formatting, direct OpenTelemetry/Langfuse spans (`generationId` trace metadata, `providerGenerationId` observation metadata), and `MaskingProcessor` | `crates/tessera-observability/src/dotenv.rs`, `crates/tessera-observability/src/logging.rs`, `crates/tessera-observability/src/tracing.rs`, `crates/tessera-observability/src/mask.rs` |
| `tessera-llm` | Sole `rig-core` / `rig-agent` (`=0.46.0`) crate: `AgentRun` loop driver, `RunSession`, `TurnPolicy`, OpenRouter and Isoquant providers, prompt caching, and stream watchdog | `crates/tessera-llm/src/runner.rs`, `crates/tessera-llm/src/providers.rs`, `crates/tessera-llm/src/isoquant.rs` |
| `tessera-generation` | Rig-free domain policies: prompt resolution, inference ceilings, tool admission, `report_plan` hooks, mid-turn steering, and inline compaction | `crates/tessera-generation/src/policies.rs`, `crates/tessera-generation/src/prompt_source.rs`, `crates/tessera-generation/src/resolve.rs` |
| `tessera-http` | Standalone OAuth 2.1 / OIDC identity and authorization server (`Auth::router()`, `/healthz`, `/readyz`, `pub use server::run`) | `crates/tessera-http/src/lib.rs`, `crates/tessera-http/src/server.rs`, `crates/tessera-http/src/config.rs` |
| `tessera-worker` | Multi-loop SQS Drain, visibility `Hold`, `OutletRegistry` stream lifecycle, post-SQS `ContextLoader` hydration, `GenerationResponder` route fallback, `terminalBodyJson` settle-once delivery, post-settle compaction, raw-TCP health probe, canonical worker config, and shared `run` (`pub use run::run`) | `crates/tessera-worker/src/lib.rs`, `crates/tessera-worker/src/run.rs`, `crates/tessera-worker/src/config/mod.rs`, `crates/tessera-worker/src/config/args.rs`, `crates/tessera-worker/src/drain/mod.rs`, `crates/tessera-worker/src/drain/settle.rs`, `crates/tessera-worker/src/drain/responder/mod.rs`, `crates/tessera-worker/src/compaction.rs`, `crates/tessera-worker/src/health.rs` |
| `tessera-mcp-server` | Sole external caller gateway: dual-token-protected `/mcp` Streamable HTTP server (`send_prompt`, `steer_generation`, `list_tasks`), shared `Inlet`/`SqsInlet`/`Owners` (`generation#`) and admission config types, session registry, canonical `GET /v1/events`, `GET /v1/outlets/{outlet_id}/events` SSE streams, and shared `run` (`pub use run::run`) | `crates/tessera-mcp-server/src/lib.rs`, `crates/tessera-mcp-server/src/run.rs`, `crates/tessera-mcp-server/src/server.rs`, `crates/tessera-mcp-server/src/session.rs`, `crates/tessera-mcp-server/src/config.rs`, `crates/tessera-mcp-server/src/intake/mod.rs`, `crates/tessera-mcp-server/src/intake/inlet.rs`, `crates/tessera-mcp-server/src/intake/ownership.rs` |
| `tessera` | Unified CLI dispatcher (`tessera http`, `tessera mcp`, `tessera worker`), `tessera-spike`, re-export facade, and workspace integration test suites | `crates/tessera/src/cli.rs`, `crates/tessera/src/config/mod.rs` |

## 3. End-to-End Message Lifecycle

Callers authenticate with both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>`, then invoke MCP `send_prompt` with string `prompt` and optional `generationId`, `sessionId` (default `"default"`), `interfaceId` (default `"mcp"`), and `systemPromptTemplate`. `prepare_envelope` stamps `agentId` and optional `agentName` strictly from the verified `id_token` (`AgentIdentity`) and builds the internal v1 SQS `Envelope`. Tessera owns conversation history ([ADR-0001](docs/adr/0001-tessera-owns-context.md), [ADR-0011](docs/adr/0011-session-scoped-context-hydration.md), [ADR-0012](docs/adr/0012-oidc-identity-mcp-gateway-and-generation-id.md)).

```mermaid
sequenceDiagram
    participant Caller
    participant MCPS as tessera-mcp-server
    participant Inlet as SQS + S3 + Redis
    participant Drain as tessera-worker Drain
    participant Context as DynamoDB Context
    participant Responder as GenerationResponder
    participant LLM as LLM + Tools
    participant Outlet as OutletStream / Sink

    Caller->>MCPS: POST /mcp tools/call send_prompt (Bearer + X-Id-Token)
    MCPS->>MCPS: Dual-token verify, scope prompts:write, prepare_envelope
    MCPS->>Inlet: Ensure canonical SSE, Redis NX claim, SQS Send (S3 if > 1 MiB)
    MCPS-->>Caller: JSON-RPC accepted (generationId) or SSE progress

    Drain->>Inlet: Long-poll SQS + start visibility Hold
    Drain->>Inlet: Rehydrate S3 claim-check if pointer
    Drain->>Inlet: HMGET status, terminalBodyJson
    Drain->>Outlet: OutletRegistry::open_stream(attempt_id)
    Drain->>Context: ContextLoader::load(ContextKey)
    Drain->>Responder: respond(envelope, loaded, emitter, cancel)
    Responder->>LLM: Run AgentRun legs with fallback, tools, steering
    LLM-->>Outlet: OutletEmitter deltas + plan events
    LLM-->>Responder: Terminal reply + usage + providerGenerationId

    Drain->>Outlet: stream.finish(CallbackBody)
    Drain->>Inlet: HSETNX terminalBodyJson + EXPIRE
    Drain->>Context: Append settled exchange (3 MiB limit)
    Drain->>Inlet: Settle-once Redis MULTI + delete SQS + S3
    Drain->>Context: Post-settle async compaction if over cap
    Outlet-->>Caller: GET /v1/events replay or registered push delivery
```

Key operational invariants:

- **Internal Envelope preparation and canonical SSE:** `prepare_envelope` defaults `outlet` to `sse` (`Streams::ensure_for_agent`) while preserving operator-registered non-SSE `OutletDescriptor` values internally per [ADR-0010](docs/adr/0010-outlet-service-registry.md). `OutletCatalog` remains in `tessera-core::outlet` (`OutletCatalog::from_registry`) to reject forbidden URL-shaped target keys; `OUTLET_CATALOG_JSON` and the `OutletCatalog` config field are not wired into `tessera-http/src/config.rs` or `tessera-worker/src/run.rs` (`OutletRegistry` lives in `tessera-worker` / `tessera worker`).
- **Stream ownership and backpressure:** `OutletRegistry::open_stream` wraps each sequential `Box<dyn OutletSink>` in a concrete `OutletStream` owned by Drain and hands a cloneable synchronous `OutletEmitter` to generation. Intermediate frames flow through a bounded FIFO `mpsc` (`OUTLET_CHANNEL_CAPACITY`, default `256`) and drop when full instead of stalling generation. Terminal `finish(self, body)` uses a dedicated `oneshot` control channel and drains queued frames within `OUTLET_FLUSH_TIMEOUT_MS` (default `250` ms).
- **Idempotency, rolling deploys, and delivery cap:** `SqsInlet` claims `generationId` in Redis with NX semantics; retries after settlement absorb as `duplicate`. On redelivery, Drain checks `status == "settled"` (SQS and S3 cleanup only) and saved `terminalBodyJson` (resume post-finish settlement without re-running the LLM). `OutletError::UnknownService` on open abandons the SQS message for rolling-deploy redelivery; `OutletError::Permanent` marks poison and deletes immediately. Up to 8 deliveries run normally; the 9th delivery settles `delivery-cap-exceeded` and leaves the message for SQS DLQ redrive (`maxReceiveCount = 9`).
- **Post-SQS context hydration:** Drain calls `ContextLoader::load(&ContextKey)` after redelivery checks and `open_stream`, under the active heartbeat `Hold` and `CancellationToken`. A load failure aborts the opened `OutletStream` and abandons the SQS message for visibility redelivery rather than falling back to empty context.
- **Settle-once delivery:** Before finishing the terminal outcome, `settle()` writes `status = "settling"` (with TTL refresh), calls `stream.finish(body)`, latches `terminalBodyJson` with `HSETNX` and `EXPIRE`, appends delivered context keyed by `ContextKey { agent_id, session_id }`, commits Redis settled marks atomically in one `MULTI`, and deletes the SQS message and S3 object. `OutletError::Cancelled` and `OutletError::Retryable` return early without settling; `OutletError::Exhausted` settles only when `capabilities().settle_on_exhausted` is true.
- **Graceful shutdown:** `SIGTERM` or `Ctrl-C` cancels a `CancellationToken` (`tokio_util::sync::CancellationToken`), rejects new Intake requests with `503 draining`, and waits up to `SHUTDOWN_GRACE_MS` for in-flight attempts to settle once before exiting.

## 4. Generation Loop and Rig Isolation ([ADR-0003](docs/adr/0003-rig-generation-loop.md))

All `rig-core` and `rig-agent` (`=0.46.0`) imports are strictly isolated inside `crates/tessera-llm/src/`, enforced both by Cargo's crate graph and by `crates/tessera/tests/rig_isolation.rs`.

- **`tessera-llm`** owns provider dialects (`OpenRouter`, `Isoquant`), multimodal wire encoding (`crates/tessera-llm/src/wire.rs`), Anthropic/OpenRouter prompt-cache anchors, stream idle watchdogs, and the sans-IO `AgentRun` loop (`crates/tessera-llm/src/runner.rs`) parameterized by `TurnPolicy`.
- **`tessera-generation`** implements `TesseraTurnPolicy` (`crates/tessera-generation/src/policies.rs`) with zero Rig imports: task gating, `report_plan` hooks, concurrent tool batch execution (`join_all` with declaration-order settlement and a 1 MiB per-attempt tool-output budget), mid-turn steering drain between tool rounds, and inline transcript compaction.
- **`tessera-worker`** owns route selection and forward-only fallback legs in `GenerationResponder` (`crates/tessera-worker/src/drain/responder/mod.rs`), preserving answered tool rounds across fallback legs via `LoopResume`.

## 5. Storage and Transport Substrates

| Store | Owners | What it holds | Key invariants |
| --- | --- | --- | --- |
| **DynamoDB Auth table** (`pk`) | `tessera-auth`, `tessera-http`, `tessera-mcp-server` | Users (`display_name`), email OTPs, WebAuthn passkeys, OAuth clients/codes/refresh tokens, browser sessions, `generation#<sha256>` ownership bindings | Separate table from Context (boot fails if equal); numeric `expires_at` TTL |
| **DynamoDB Context table** (`pk`, `sk`) | `tessera-store`, `tessera-worker`, `tessera-mcp-server` | Server-owned `{summary, messages[]}` keyed by `ContextKey { agent_id, session_id }` (`{prefix}context:{agent_id}:{session_id}`), plus `WorkspaceStore` `{prefix}ws:*` partitions for bots, threads, thread message metadata, and routines | 30-day idle TTL on context; 3 MiB per-exchange UTF-8 cap; 300 KiB summary cap ([ADR-0008](docs/adr/0008-dynamodb-agent-context.md), [ADR-0011](docs/adr/0011-session-scoped-context-hydration.md), [ADR-0014](docs/adr/0014-grokbot-workspace-and-web-frontend.md)) |
| **Redis (>= 7.0)** | `tessera-transport`, `tessera-store`, `tessera-mcp`, `tessera-worker`, `tessera-mcp-server` | SSE outlet streams & pub/sub, generation records (`status`, `verdict`, `terminalBodyJson`, steering, usage), task registry, and MCP tool catalogs | `noeviction` + persistence; 24h rolling stream retention; atomic Lua / `MULTI` updates |
| **SQS Standard + S3** | `tessera-queue`, `tessera-worker`, `tessera-mcp-server` | Queued normalized envelopes and S3 claim-check objects for payloads over 1 MiB | Home-region resolved at boot; 5s abort on S3 delete so wedged deletes never stall settle ([ADR-0004](docs/adr/0004-queue-substrate-sqs-s3.md)) |

## 6. Runtime Stack, Logging, and Observability

Tessera's cross-cutting runtime stack centers on **`tokio`**, **`serde_json`** (with `preserve_order` to preserve normalized `Envelope` field order on the wire), **`log`** (with `kv` + `kv_std`), and **`env_logger`**:

- **Startup `.env` loading (`crates/tessera-observability/src/dotenv.rs`):** All five binaries call `load_dotenv()` before CLI parsing so `.env` (or `TESSERA_ENV_FILE`) fills unset variables without overriding process env or CLI flags. `TESSERA_NO_DOTENV=1` disables it.
- **Structured `log` + `env_logger` (`crates/tessera-observability/src/logging.rs`):**
  - Strictly validates `RUST_LOG` before passing it to `env_logger::Builder::parse_filters` (preventing `env_logger`'s default silent warning on typos).
  - Supports `LOG_FORMAT=text` (compact single-line output with trailing `key=value` fields) and `LOG_FORMAT=json` (one `serde_json` object per line on `stderr`).
- **Async correlation without `tracing` (`crates/tessera-core/src/log_context.rs`):**
  - Uses `tokio::task_local!` (`with_fields` and `spawn_with_context`) to propagate `request_id`, `generation_id`, `agent_id`, `session_id`, `interface_id`, `outlet_service`, SSE-only `outlet_id`, `loop_index`, `attempt`, and `model` across `.await` points and spawned tasks. Raw `outlet.target` maps are never auto-logged.
  - `with_fields` returns `TaskLocalFuture` directly (non-`async fn`) so nested scopes do not duplicate future state on debug stacks.
  - `crates/tessera/tests/debug_logging_contract.rs` verifies single-`generation_id` JSON timeline reconstruction across intake, transport, worker, LLM/tools, and outlet delivery, enforces an `info`-vs-`debug` signal budget, and proves zero leakage of sentinel API keys, JWTs, callback secrets, or prompt text at `RUST_LOG=trace`.
- **Langfuse / OpenTelemetry traces (`crates/tessera-observability/src/tracing.rs`):**
  - Uses `opentelemetry` + `opentelemetry_sdk` + `opentelemetry-otlp` directly (no `tracing` or `tracing-opentelemetry` crate dependency).
  - Exports `tessera.generation` root spans (with `session.id` set to `{agent_id}:{session_id}`, `session_id`, `outlet.service`, and `langfuse.trace.metadata.interfaceId`) plus child `tessera.generation.inference`, `tessera.generation.tool_round`, `tessera.generation.tool`, and `tessera.compaction` spans through `MaskingProcessor` (`crates/tessera-observability/src/mask.rs`), which unconditionally redacts base64 data URLs and masks ambient fact values when `LANGFUSE_MASK_AMBIENT=on`. Raw `outlet.target` payloads are never attached to spans.

## 7. Architecture Decision Records

| ADR | Decision |
| --- | --- |
| [ADR-0001](docs/adr/0001-tessera-owns-context.md) | Tessera owns agent context; envelopes carry IDs only |
| [ADR-0002](docs/adr/0002-single-agent-identity.md) | Single opaque `agentId` plus `interfaceId` (no mind/human split) |
| [ADR-0003](docs/adr/0003-rig-generation-loop.md) | Generation loop on pinned `rig` isolated inside `tessera-llm` |
| [ADR-0004](docs/adr/0004-queue-substrate-sqs-s3.md) | Queue substrate is SQS Standard plus S3 claim-check |
| [ADR-0005](docs/adr/0005-context-store-schema.md) | Context store is append-on-deliver, trim-on-compact, lock-free |
| [ADR-0006](docs/adr/0006-wire-identity.md) | Wire identity uses `agentId` plus optional `agentName` (updated by [ADR-0012](docs/adr/0012-oidc-identity-mcp-gateway-and-generation-id.md)) |
| [ADR-0007](docs/adr/0007-context-keyed-by-interface.md) | Agent context keyed by `agentId + interfaceId`; no `conversationId` (superseded by [ADR-0011](docs/adr/0011-session-scoped-context-hydration.md)) |
| [ADR-0008](docs/adr/0008-dynamodb-agent-context.md) | Store Agent context in DynamoDB |
| [ADR-0009](docs/adr/0009-oauth-and-registered-outlets.md) | Authorize Intake via OAuth 2.1 / sessions and save replies for SSE replay (amended by [ADR-0010](docs/adr/0010-outlet-service-registry.md); REST intake and multi-agent parts superseded by [ADR-0012](docs/adr/0012-oidc-identity-mcp-gateway-and-generation-id.md)) |
| [ADR-0010](docs/adr/0010-outlet-service-registry.md) | Operator-owned Outlet service registry over stream sinks (updated by [ADR-0012](docs/adr/0012-oidc-identity-mcp-gateway-and-generation-id.md)) |
| [ADR-0011](docs/adr/0011-session-scoped-context-hydration.md) | Session-scoped Agent context hydrated post-SQS in Drain (updated by [ADR-0012](docs/adr/0012-oidc-identity-mcp-gateway-and-generation-id.md)) |
| [ADR-0012](docs/adr/0012-oidc-identity-mcp-gateway-and-generation-id.md) | OIDC identity tokens, MCP-only caller gateway, internal Envelope preparation, and `generationId` rename (all-in-one daemon composition superseded by [ADR-0013](docs/adr/0013-separate-cli-subcommands-http-mcp-worker.md)) |
| [ADR-0013](docs/adr/0013-separate-cli-subcommands-http-mcp-worker.md) | Separate CLI subcommands (`http`, `mcp`, `worker`) replacing the all-in-one daemon |
| [ADR-0014](docs/adr/0014-grokbot-workspace-and-web-frontend.md) | Grok Bot workspace (bots, direct/group threads, bounded handoffs, routines, `WorkspaceStore`) and `web/` frontend over the 3-service architecture |

### Grok Bot workspace and `web/` frontend ([ADR-0014](docs/adr/0014-grokbot-workspace-and-web-frontend.md))

The workspace layer adds single-owner multi-bot teammates (**Bot**), **Thread (Direct / Group)** conversations mapped 1:1 to `session_id = thread_id` in `ContextStore`, bounded `@mention` **Handoff** dispatches (`DEFAULT_HANDOFF_HOPS = 3`, `MAX_HANDOFF_HOPS = 6`, `MAX_HANDOFF_DISPATCHES_PER_ROOT = 12`, human-only `@everyone`), idempotent scheduled **Routine** ticks (`rt-<sha256>`), reusable skills, and a live Activity drawer fed by canonical `GET /v1/events` (`plan`, `reasoning`, `tool` frames). All workspace metadata lives in `WorkspaceStore` (`crates/tessera-store/src/workspace.rs`) sharing `CONTEXT_TABLE` with zero extra DynamoDB tables. The browser client (`web/`) runs against the unchanged `tessera http`, `tessera mcp`, and `tessera worker` processes using PKCE public client `tessera-web`, serialized token refresh, and `fetch()` SSE streaming (voice-to-voice is out of scope).

## 8. Deep-dive architecture diagrams

Detailed component and logic diagrams live under [docs/architecture/README.md](docs/architecture/README.md), grounded directly in `cargo metadata --no-deps`, Rust source files, and contract tests:

- [01. Topology and crates](docs/architecture/01-topology-and-crates.md)
- [02. Auth and intake](docs/architecture/02-auth-and-intake.md)
- [03. Queue and drain](docs/architecture/03-queue-and-drain.md)
- [04. Settlement and recovery](docs/architecture/04-settlement-and-recovery.md)
- [05. Context and compaction](docs/architecture/05-context-and-compaction.md)
- [06. Generation loop and LLM](docs/architecture/06-generation-loop-and-llm.md)
- [07. Outlets and transport](docs/architecture/07-outlets-and-transport.md)
- [08. Tools and MCP](docs/architecture/08-tools-and-mcp.md)
- [09. Observability and runtime](docs/architecture/09-observability-and-runtime.md)

## 9. Verification and CI Gates

Every pull request into `main` must pass `CI Gate` (`.github/workflows/ci.yml`):

- **Doc guards:** `scripts/check-adr-ledger/run.ts`, `scripts/check-cli-commands/run.ts`, `scripts/check-config-doc/run.ts`, `scripts/check-flags-doc/run.ts`, `scripts/check-mermaid/run.ts`, `scripts/check-paths/run.ts`, and `scripts/check-section-refs/run.ts` mechanically validate this file, `README.md`, `docs/`, and Mermaid diagrams against live source code.
- **Format and lint:** `cargo fmt --check`, `cargo check --workspace --all-targets`, and `cargo clippy --workspace --all-targets --features tessera/it-sqs -- -D warnings`.
- **Tests:** `cargo nextest run --workspace --profile ci --features tessera/it-sqs` (hermetic + Redis + LocalStack SQS/S3/DynamoDB) and `cargo test --workspace --doc --features tessera/it-sqs`.
