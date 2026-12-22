# Topology and crates

This reference page maps Tessera's five binaries, privilege boundaries, and 14-crate workspace dependency DAG. Return to the [Index](README.md) for the other architecture pages.

## Runtime topology and privilege boundaries

Tessera splits its runtime across three standalone service runtimes (also dispatched via `tessera http`, `tessera mcp`, and `tessera worker`) and one smoke binary. That split keeps OAuth signing keys out of the generation worker and keeps LLM provider credentials and `rig-core` out of the HTTP and inbound MCP edge binaries.

```mermaid
flowchart LR
    Client["Browser or auth client"]
    McpClient["Caller / MCP client"]

    subgraph Edge["Edge and identity boundary"]
        HTTP["tessera-http / tessera http (signing keys)"]
        MCPS["tessera-mcp-server / tessera mcp (JWKS)"]
    end

    subgraph Runtime["Execution boundary"]
        Worker["tessera-worker / tessera worker (LLM keys, no prod Axum)"]
        Spike["tessera-spike (single-reply smoke)"]
    end

    AuthDB[("DynamoDB Auth")]
    CtxDB[("DynamoDB Context")]
    Redis[("Redis >= 7")]
    SQS[("SQS + S3")]
    LLM["LLM providers (OpenRouter, Isoquant)"]
    OutMCP["Outbound MCP servers"]
    Langfuse["Langfuse (OTLP)"]

    Client -->|"HTTPS OAuth/OIDC or cookie"| HTTP
    McpClient -->|"Bearer + X-Id-Token /mcp + /v1/events"| MCPS
    MCPS -->|"prepare_envelope + enqueue"| SQS
    HTTP -->|"Users, tokens, keys"| AuthDB
    MCPS -->|"generation# ownership check"| AuthDB
    MCPS -->|"JWKS fetch"| HTTP
    SQS -->|"Long-poll and heartbeat"| Worker
    Worker -->|"Hydrate and append"| CtxDB
    Worker -->|"Streams, steering, tasks"| Redis
    Worker -->|"Completion stream"| LLM
    Worker -->|"Tool discovery and calls"| OutMCP
    Worker -.->|"OTLP traces"| Langfuse
    Redis -->|"SSE replay and Pub/Sub"| MCPS
    Spike -->|"Single completion"| LLM
```

Key privilege rules enforce separation across binaries.

- `tessera-http` and `tessera http` load `AUTH_CONFIG_FILE` (default `config/auth.json`) plus env/CLI overrides and hold P-256 (`ES256`) OAuth/OIDC signing keys (typically AWS KMS via `KMS_SIGNING_KEY_ID`) through `tessera_auth::Auth`.
- `tessera-mcp-server` and `tessera mcp` hold no private signing keys and verify both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>` against public JWKS through `tessera_auth::JwtVerifier::authenticate_identity`.
- `tessera-worker` and `tessera worker` hold LLM provider keys (`openrouter_api_key` and optional `isoquant_api_key`), run outbound MCP through `McpHandle`, and run built-in `web_search` and `web_fetch` tools.
- `tessera-llm` is the sole workspace crate allowed to depend on or import `rig-core`, `rig-agent`, `rig_rmcp`, or `rmcp`, as recorded in [ADR-0003](../adr/0003-rig-generation-loop.md) and enforced by `crates/tessera/tests/rig_isolation.rs`.
- `tessera-worker` compiles zero Axum code in production `[dependencies]`. It lists `axum` only under `[dev-dependencies]` in `crates/tessera-worker/Cargo.toml` and serves `/healthz` and `/readyz` over raw Tokio TCP sockets in `crates/tessera-worker/src/health.rs`.
- Local development infrastructure in `docker-compose.yml` provides Redis 7, LocalStack (`sqs`, `s3`, `dynamodb`), Mailpit, and `mail-bridge`.

## Binaries

The workspace builds five binary targets from `Cargo.toml`.

| Binary | Entry point | Role | Credentials held | External stores and services |
| --- | --- | --- | --- | --- |
| `tessera` (`http`, `mcp`, `worker`) | `crates/tessera/src/main.rs` | Unified CLI dispatcher invoking shared `tessera_http::run`, `tessera_mcp_server::run`, or `tessera_worker::run` per subcommand | Only the credentials of the selected subcommand | Same external stores and services as the selected standalone binary |
| `tessera-http` | `crates/tessera-http/src/main.rs` | Standalone OAuth 2.1, OIDC `id_token`, passkey (`displayName`), email OTP, `PATCH /identity/profile`, and BFF session server (exported `tessera_http::run`) | P-256 (`ES256`) OAuth/OIDC signing keys (`KMS_SIGNING_KEY_ID` or `AUTH_CONFIG_FILE`), cookie secret (`COOKIE_SECRET`), mail bridge token (`MAIL_TOKEN`) | DynamoDB Auth, AWS KMS, mail bridge |
| `tessera-worker` | `crates/tessera-worker/src/main.rs` | Standalone SQS drain worker, LLM generation runtime, tool and outbound MCP executor, compactor, and raw TCP `/healthz` plus `/readyz` probe (exported `tessera_worker::run`) | LLM provider keys, outbound MCP credentials, optional callback secret, optional Langfuse credentials | Redis, DynamoDB Context, SQS, optional S3, LLM providers, outbound MCP servers, optional callback URL, optional Langfuse |
| `tessera-mcp-server` | `crates/tessera-mcp-server/src/main.rs` | Standalone dual-token-protected inbound MCP Streamable HTTP server (`/mcp`) and canonical `GET /v1/events` + `GET /v1/outlets/{outlet_id}/events` SSE gateway (exported `tessera_mcp_server::run`) | None for token signing or LLM inference (public JWKS verification only) | Redis, DynamoDB Auth (`generation#` ownership), SQS, optional S3, JWKS endpoint from `tessera-http` |
| `tessera-spike` | `crates/tessera/src/bin/tessera-spike.rs` | Minimal single-reply smoke binary exercising `tessera::generation` against canned context | `OPENROUTER_API_KEY` only | LLM endpoint only |

## Workspace crate dependency DAG

The graph below matches all 14 workspace crates and all 39 normal (`dep.kind === null`) workspace edges from `cargo metadata --no-deps --format-version 1`. `tessera` depends on `tessera-http`, `tessera-mcp-server`, and `tessera-worker` to dispatch `tessera http`, `tessera mcp`, and `tessera worker` to their shared `run` functions ([ADR-0013](../adr/0013-separate-cli-subcommands-http-mcp-worker.md)).

```mermaid
%% cargo-metadata-crate-dag
flowchart TB
    tessera["tessera"]
    tessera-auth["tessera-auth"]
    tessera-core["tessera-core"]
    tessera-generation["tessera-generation"]
    tessera-http["tessera-http"]
    tessera-llm["tessera-llm"]
    tessera-mcp["tessera-mcp"]
    tessera-mcp-server["tessera-mcp-server"]
    tessera-observability["tessera-observability"]
    tessera-queue["tessera-queue"]
    tessera-store["tessera-store"]
    tessera-tools["tessera-tools"]
    tessera-transport["tessera-transport"]
    tessera-worker["tessera-worker"]

    tessera --> tessera-auth
    tessera --> tessera-core
    tessera --> tessera-generation
    tessera --> tessera-http
    tessera --> tessera-mcp
    tessera --> tessera-mcp-server
    tessera --> tessera-observability
    tessera --> tessera-queue
    tessera --> tessera-store
    tessera --> tessera-tools
    tessera --> tessera-transport
    tessera --> tessera-worker
    tessera-core --> tessera-transport
    tessera-generation --> tessera-core
    tessera-generation --> tessera-llm
    tessera-generation --> tessera-tools
    tessera-http --> tessera-auth
    tessera-http --> tessera-core
    tessera-http --> tessera-observability
    tessera-llm --> tessera-core
    tessera-mcp --> tessera-core
    tessera-mcp --> tessera-tools
    tessera-mcp-server --> tessera-auth
    tessera-mcp-server --> tessera-core
    tessera-mcp-server --> tessera-observability
    tessera-mcp-server --> tessera-queue
    tessera-mcp-server --> tessera-store
    tessera-mcp-server --> tessera-transport
    tessera-observability --> tessera-core
    tessera-store --> tessera-core
    tessera-tools --> tessera-core
    tessera-worker --> tessera-core
    tessera-worker --> tessera-generation
    tessera-worker --> tessera-mcp
    tessera-worker --> tessera-observability
    tessera-worker --> tessera-queue
    tessera-worker --> tessera-store
    tessera-worker --> tessera-tools
    tessera-worker --> tessera-transport
```

## Crate reference

Every symbol in the last column appears verbatim in at least one file listed on its row.

| Crate | Responsibility | Key files | Key symbols |
| --- | --- | --- | --- |
| `tessera-transport` | Registered SSE outlet streams, rolling 24h replay storage, idempotent reply publication, and live Pub/Sub wakes | `crates/tessera-transport/src/lib.rs` | `Streams`, `Event`, `LiveSignal`, `LiveSubscription`, `TransportError`, `DEFAULT_EVENT_RETENTION_SECONDS` |
| `tessera-core` | Internal-only v1 envelope schema, `prepare_envelope`, digest proofs, key layout, outlet registry and catalog, tool traits, and async log context | `crates/tessera-core/src/envelope/mod.rs`, `crates/tessera-core/src/envelope/prepare.rs`, `crates/tessera-core/src/digest_proof.rs`, `crates/tessera-core/src/keys.rs`, `crates/tessera-core/src/outlet/registry.rs`, `crates/tessera-core/src/outlet/catalog.rs`, `crates/tessera-core/src/tools.rs`, `crates/tessera-core/src/log_context.rs` | `Envelope`, `AgentIdentity`, `PrepareEnvelopeInput`, `prepare_envelope`, `RouteService`, `DigestProof`, `Keys`, `OutletRegistry`, `OutletCatalog`, `ToolExecutor`, `ToolSpec`, `TaskGate`, `LogContext` |
| `tessera-auth` | OAuth 2.1 + OIDC server, `id_token` issuance, P-256 (`ES256`) signing keyring, BFF sessions, identity routes (`PATCH /identity/profile`), and dual-token `JwtVerifier` | `crates/tessera-auth/src/lib.rs`, `crates/tessera-auth/src/oauth.rs`, `crates/tessera-auth/src/verifier.rs` | `Auth`, `AuthConfig`, `SigningKeyConfig`, `Principal`, `VerifiedIdentity`, `JwtVerifier`, `ID_TOKEN_HEADER`, `oauth_router`, `protected_resource_metadata_router` |
| `tessera-queue` | SQS Standard queue operations, batched visibility heartbeats, and S3 claim-check offloading for oversized envelopes | `crates/tessera-queue/src/sqs.rs`, `crates/tessera-queue/src/claim_check.rs` | `SqsFabric`, `VisibilityExtender`, `HEARTBEAT_BATCH_CHUNK`, `ClaimCheckStore`, `ClaimCheckPointer`, `SQS_INLINE_BYTES`, `CLAIM_CHECK_MAX_BODY_BYTES` |
| `tessera-observability` | Langfuse OTLP tracing, ambient masking processor, `.env` loading, and structured logging | `crates/tessera-observability/src/lib.rs`, `crates/tessera-observability/src/tracing.rs`, `crates/tessera-observability/src/mask.rs`, `crates/tessera-observability/src/logging.rs` | `Tracer`, `Attempt`, `MaskingProcessor`, `mask_ambient_block_text`, `mask_attribute_value`, `init_logging`, `DEFAULT_LOG_FILTER`, `load_dotenv` |
| `tessera-store` | DynamoDB conversation context store plus Redis-backed steering queues, task registries, and usage ledgers | `crates/tessera-store/src/context.rs`, `crates/tessera-store/src/steering.rs`, `crates/tessera-store/src/task.rs`, `crates/tessera-store/src/usage.rs` | `ContextStore`, `ContextLoader`, `SteeringDeps`, `TaskRegistry`, `TaskKnobs`, `UsageLedger` |
| `tessera-tools` | Built-in `web_search` provider ladder, guarded `web_fetch` extraction, and oversized tool-output shrinking | `crates/tessera-tools/src/search.rs`, `crates/tessera-tools/src/fetch.rs`, `crates/tessera-tools/src/shrink.rs` | `SearchConfig`, `execute_search`, `web_search`, `FetchConfig`, `web_fetch`, `marked_cut`, `marked_markdown` |
| `tessera-mcp` | Outbound MCP Streamable HTTP discovery, egress checks, Redis tool catalog caching, and tool execution | `crates/tessera-mcp/src/lib.rs`, `crates/tessera-mcp/src/registry.rs`, `crates/tessera-mcp/src/client.rs`, `crates/tessera-mcp/src/egress.rs`, `crates/tessera-mcp/src/catalog.rs` | `McpConfig`, `RESERVED_TOOL_NAMES`, `McpHandle`, `McpExecutor`, `BoundTools`, `McpClient`, `CallResult`, `ListedTool`, `EgressPolicy`, `Catalog` |
| `tessera-llm` | Sole `rig-core` and `rig-agent` boundary ([ADR-0003](../adr/0003-rig-generation-loop.md)), OpenRouter and Isoquant clients, and generic agent loop | `crates/tessera-llm/src/lib.rs`, `crates/tessera-llm/src/providers.rs`, `crates/tessera-llm/src/runner.rs`, `crates/tessera-llm/src/isoquant.rs` | `GenSpec`, `GenOutcome`, `GenError`, `LoopResume`, `LlmClient`, `OpenRouterConfig`, `TurnPolicy`, `PendingCall`, `IsoquantConfig` |
| `tessera-generation` | Composable turn policies, route resolution, prompt serving from Langfuse or fallbacks, attachments, and summarization | `crates/tessera-generation/src/lib.rs`, `crates/tessera-generation/src/prompt_source.rs`, `crates/tessera-generation/src/resolve.rs`, `crates/tessera-generation/src/policies.rs` | `Generator`, `LoopLimits`, `BetweenTurns`, `PromptSource`, `ResolvedPrompts`, `GenerationConfig`, `ResolvedRoute`, `TesseraTurnPolicy` |
| `tessera-http` | Standalone OAuth 2.1 / OIDC identity and authorization server (`/healthz`, `/readyz`, shared `run`) | `crates/tessera-http/src/lib.rs`, `crates/tessera-http/src/main.rs`, `crates/tessera-http/src/config.rs`, `crates/tessera-http/src/server.rs` | `HttpArgs`, `HttpConfig`, `build_router`, `serve`, `run` |
| `tessera-worker` | SQS drain pool, canonical worker config, generation responder, conversation compaction, raw TCP health probe without production Axum, and shared `run` | `crates/tessera-worker/src/lib.rs`, `crates/tessera-worker/src/main.rs`, `crates/tessera-worker/src/run.rs`, `crates/tessera-worker/src/config/mod.rs`, `crates/tessera-worker/src/config/args.rs`, `crates/tessera-worker/src/drain/mod.rs`, `crates/tessera-worker/src/drain/responder/mod.rs`, `crates/tessera-worker/src/compaction.rs`, `crates/tessera-worker/src/health.rs` | `WorkerArgs`, `WorkerConfig`, `DrainParts`, `DrainKnobs`, `start`, `GenerationResponder`, `Compactor`, `serve_health_probe`, `run` |
| `tessera-mcp-server` | Dual-token-protected inbound MCP Streamable HTTP server (`/mcp`), owner-bound sessions, shared `Inlet`, `SqsInlet`, generation-only `Owners`, canonical `GET /v1/events` SSE gateway, and shared `run` | `crates/tessera-mcp-server/src/lib.rs`, `crates/tessera-mcp-server/src/main.rs`, `crates/tessera-mcp-server/src/run.rs`, `crates/tessera-mcp-server/src/config.rs`, `crates/tessera-mcp-server/src/server.rs`, `crates/tessera-mcp-server/src/session.rs`, `crates/tessera-mcp-server/src/intake/mod.rs`, `crates/tessera-mcp-server/src/intake/inlet.rs`, `crates/tessera-mcp-server/src/intake/ownership.rs` | `McpServerArgs`, `McpServerConfig`, `IntakeConfig`, `InferenceAdmission`, `McpServerDeps`, `build_router`, `McpSession`, `SessionFrame`, `Owners`, `SqsInlet`, `InletKnobs`, `run` |
| `tessera` | Unified CLI (`tessera http`, `tessera mcp`, `tessera worker`), re-export facade, and the `tessera-spike` binary | `crates/tessera/src/main.rs`, `crates/tessera/src/cli.rs`, `crates/tessera/src/config/mod.rs`, `crates/tessera/src/bin/tessera-spike.rs` | `Cli`, `Command`, `dispatch`, `aws_config`, `canned` |

## How to verify

Run this command from the repository root to inspect the authoritative crate and dependency graph.

```sh
cargo metadata --no-deps --format-version 1
```
