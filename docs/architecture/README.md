# Tessera architecture diagrams

This multi-page reference maps Tessera's components, trust boundaries, storage schemas, and runtime state machines to live Rust source files and contract tests. It pairs with [ARCHITECTURE.md](../../ARCHITECTURE.md), [GLOSSARY.md](../../GLOSSARY.md), and accepted decisions in `docs/adr/`.

## Page index

Each page covers one bounded runtime flow, including failure, retry, cancellation, and cap branches.

| Page | Focus | Primary crates | Diagrams |
| --- | --- | --- | --- |
| [01. Topology and crates](01-topology-and-crates.md) | Runtime topology across 5 binaries, privilege boundaries, and exact 14-crate workspace DAG (43 edges) | All 14 workspace crates | 2 |
| [02. Auth and intake](02-auth-and-intake.md) | OAuth 2.1, OIDC `id_token`, PKCE, device flow, email OTP, passkeys (`displayName`), `PATCH /identity/profile`, dual-token verification, MCP gateway (`send_prompt`, `steer_generation`, `list_tasks`), and internal `prepare_envelope` | `tessera-auth`, `tessera-http`, `tessera-mcp-server`, `tessera-core` | 3 |
| [03. Queue and drain](03-queue-and-drain.md) | SQS Standard, S3 claim-check, visibility `Hold`, receive-count cap, `open_stream`, and context hydration gate | `tessera-queue`, `tessera-worker`, `tessera-store`, `tessera-core` | 3 |
| [04. Settlement and recovery](04-settlement-and-recovery.md) | `settle()` decision tree, `terminalBodyJson` latching, `OutletError` handling, and post-finish durability order | `tessera-worker`, `tessera-store`, `tessera-core` | 3 |
| [05. Context and compaction](05-context-and-compaction.md) | Session-scoped DynamoDB context, idle TTL, 3 MiB pair cap, inline compaction, and post-settle compaction | `tessera-store`, `tessera-worker`, `tessera-generation`, `tessera-llm` | 3 |
| [06. Generation loop and LLM](06-generation-loop-and-llm.md) | Rig isolation, forward-only fallback with `LoopResume`, sans-IO `AgentRun`, tool batches, steering, and dialects | `tessera-llm`, `tessera-generation`, `tessera-worker`, `tessera-store` | 3 |
| [07. Outlets and transport](07-outlets-and-transport.md) | `OutletCatalog` versus `OutletRegistry`, split channels, Redis Streams SSE replay, and digest-proof callbacks | `tessera-core`, `tessera-transport`, `tessera-http`, `tessera-worker` | 2 |
| [08. Tools and MCP](08-tools-and-mcp.md) | Built-in `web_search` ladder, SSRF-guarded `web_fetch`, output shrinking, outbound MCP, and task registry | `tessera-tools`, `tessera-mcp`, `tessera-store` | 2 |
| [09. Observability and runtime](09-observability-and-runtime.md) | Startup `.env` loading, `RUST_LOG` validation, task-local log context, OpenTelemetry masking, and health probes | `tessera-observability`, `tessera-core`, `tessera-worker` | 2 |

## Diagram conventions

A throwaway side-by-side prototype compared `stateDiagram-v2` and `flowchart TD` for `crates/tessera-worker/src/drain/settle.rs` in headless Chrome before these pages were written. The rendered output established three rules.

- Use `flowchart TD`, `flowchart LR`, or `flowchart TB` for decision trees, multi-guard branches, topology, and dependency graphs. Diamond nodes separate boolean guards cleanly without overlapping arrow labels. Cap flowcharts at 16 nodes (except the 14-crate DAG tagged with `%% cargo-metadata-crate-dag`).
- Use `sequenceDiagram` for cross-actor wire and commit protocols. Cap sequence diagrams at 8 participants.
- Use `stateDiagram-v2` only for pure status lifecycles with short edge labels. Cap state diagrams at 10 states.

Every page quotes Mermaid labels that contain spaces, parentheses, brackets, or colons. Every symbol reference table pairs verbatim Rust identifiers with the exact `crates/.../*.rs` files that define or use them.

## Source discrepancies noted during authoring

Reading raw source code surfaced a few places where older comments or docs lagged behind live behavior.

- `tessera` now depends directly on `tessera-mcp-server` (43 normal workspace edges) so `tessera run` mounts `build_embedded_router` alongside `Auth::router()` per [ADR-0012](../adr/0012-oidc-identity-mcp-gateway-and-generation-id.md).
- `ARCHITECTURE.md` section 1 omits outbound MCP (`McpHandle` in `crates/tessera/src/daemon.rs`) and built-in `web_search` and `web_fetch` tools from the `tessera` (`tessera run`) row.
- `crates/tessera-worker/src/compaction.rs` comments still mention atomic Lua and agent-plus-interface conversations, while code writes to DynamoDB keyed by `ContextKey { agent_id, session_id }` per [ADR-0011](../adr/0011-session-scoped-context-hydration.md).
- `crates/tessera-core/src/keys.rs` says "Redis key layout" in its module comment, though `Keys::context` produces DynamoDB partition keys since [ADR-0008](../adr/0008-dynamodb-agent-context.md).
- `crates/tessera-store/src/usage.rs` writes to the shared `{}gen:{generation_id}` hash.
- [ADR-0001](../adr/0001-tessera-owns-context.md) describes an out-of-band postprocess consumer, while live code runs post-settle compaction in-process inside `resume_post_finish_settle` in `crates/tessera-worker/src/drain/settle.rs`.

## Verification commands

Run the 7 existing CI doc guards from the repository root.

```sh
for guard in check-adr-ledger check-cli-commands check-config-doc check-flags-doc check-mermaid check-paths check-section-refs; do
	npx --yes tsx scripts/$guard/run.ts
done
```
