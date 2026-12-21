# Separate CLI subcommands (`http`, `mcp`, `worker`) replacing `tessera run`

This supersedes the all-in-one `tessera run` daemon composition in ADR-0012 while keeping OIDC `id_token` verification, the MCP-only caller gateway, internal `prepare_envelope`, SQS Standard, S3 claim checks, visibility heartbeats, the delivery cap of 8, operator-registered Outlet services, session-scoped DynamoDB Agent context, and 24-hour SSE replay unchanged.

## Context

Under ADR-0012, the `tessera` binary still shipped an all-in-one `tessera run` subcommand (`crates/tessera/src/daemon.rs`) that merged `Auth::router()` with `tessera_mcp_server::server::build_embedded_router` alongside the SQS Drain worker. That kept three distinct trust boundaries inside one process and duplicated startup, config parsing, and flag definitions between `crates/tessera/src/config/{args,migrations,rings}.rs` and the standalone service crates (`tessera-http`, `tessera-mcp-server`, `tessera-worker`).

## Decision

1. **Retire `tessera run` and `build_embedded_router`.**
   - Remove `crates/tessera/src/daemon.rs`, `crates/tessera/src/config/{args,migrations,rings}.rs`, and `tessera_mcp_server::server::build_embedded_router`.
   - `tessera/src/cli.rs` dispatches three explicit subcommands directly to the shared crate entry points:
     - `tessera http` -> `tessera_http::run` (`crates/tessera-http/src/server.rs`, re-exported from `crates/tessera-http/src/lib.rs`)
     - `tessera mcp` -> `tessera_mcp_server::run` (`crates/tessera-mcp-server/src/run.rs`, re-exported from `crates/tessera-mcp-server/src/lib.rs`)
     - `tessera worker` -> `tessera_worker::run` (`crates/tessera-worker/src/run.rs`, re-exported from `crates/tessera-worker/src/lib.rs`)
   - The standalone `tessera-http`, `tessera-mcp-server`, and `tessera-worker` binaries invoke those exact same `run` functions, so single-binary and multi-binary invocations share identical behavior.

2. **Per-service configuration ownership and privilege boundaries.**
   - `crates/tessera-http/src/config.rs` (`HttpArgs`, `HttpConfig`) owns `AUTH_CONFIG_FILE`, `INTAKE_PORT`, and `RUN_SQS_S3_ENDPOINT_URL`. Only `tessera http` / `tessera-http` holds Ed25519 OAuth/OIDC signing keys.
   - `crates/tessera-mcp-server/src/config.rs` (`McpServerArgs`, `McpServerConfig`) owns MCP/SSE gateway, JWKS verification, Redis, SQS, and `AUTH_TABLE_NAME` settings. It holds no signing keys or LLM provider keys.
   - `crates/tessera-worker/src/config/{mod.rs,args.rs,migrations.rs,rings.rs}` (`WorkerArgs`, `WorkerConfig`) owns the canonical Drain, LLM, tool, outbound MCP, compaction, Langfuse, and outlet configuration, including `CONTEXT_TABLE` and optional `CALLBACK_URL` / `CALLBACK_SECRET` (accepted as a valid pair, rejected if half-configured).
   - `crates/tessera/src/config/mod.rs` remains a thin re-export facade over the three service crates' config modules.

## Considered options

- **Keep `tessera run` alongside `http`/`mcp`/`worker`.** Rejected because preserving a combined daemon forces `build_embedded_router` route-omission special cases, blurs credential boundaries, and duplicates config maintenance and subprocess test coverage.
- **Drop the `tessera` binary entirely.** Rejected because keeping a single unified CLI entry point (`tessera http`, `tessera mcp`, `tessera worker`) preserves ergonomics while enforcing process-level separation between identity, gateway, and worker roles.

## Relationship to earlier ADRs

- **ADR-0010:** Operator-owned `OutletRegistry`, `OutletStream`, `OutletCatalog`, `SseService`, and opt-in `CallbackService` remain unchanged; `CALLBACK_URL` and `CALLBACK_SECRET` are now configured exclusively on `tessera worker` / `tessera-worker` as a matched pair.
- **ADR-0012:** Dual-token OIDC verification, the MCP-only caller gateway, canonical `GET /v1/events`, internal `prepare_envelope`, and `generationId` / `providerGenerationId` remain in effect. The all-in-one `tessera run` daemon (`crates/tessera/src/daemon.rs`) and `build_embedded_router` are superseded by the three separate CLI subcommands.

## Consequences

- Operators and integration tests start three separate processes (`tessera http`, `tessera mcp`, `tessera worker` or their standalone binary equivalents) with disjoint environment variables.
- Bare `tessera` and retired subcommands (`tessera run`, `tessera serve`, `tessera simulate`) are rejected by CLI parsing.
- Configuration guards (`scripts/check-flags-doc/run.ts`, `scripts/check-config-doc/run.ts`) scan `crates/tessera/src/cli.rs`, `crates/tessera-http/src/config.rs`, `crates/tessera-mcp-server/src/config.rs`, and `crates/tessera-worker/src/config/args.rs`.
