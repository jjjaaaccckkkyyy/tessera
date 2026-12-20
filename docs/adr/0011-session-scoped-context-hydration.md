# Session-scoped Agent context hydrated post-SQS in Drain

This supersedes ADR-0007 (`agentId` plus `interfaceId`, with no `conversationId`). ADR-0001 (server-owned context), ADR-0002 (single `agentId` plus metadata `interfaceId`), and ADR-0008 (DynamoDB storage) still apply.

One Owner can create multiple **Agents**, and each **Agent** now needs multiple independent **Sessions** with separate **Agent context** per session. Envelopes and `PromptSubmission` accept an optional non-empty `sessionId` that defaults to `"default"` (`DEFAULT_SESSION_ID` in `crates/tessera-core/src/envelope/mod.rs`). Sessions are agent-scoped and created lazily under `owns_agent(sub, client, agentId)` with no extra Auth-table registration call. `ContextStore`, `ContextLoader`, and `Compactor` key DynamoDB partitions by `ContextKey { agent_id, session_id }` (`{prefix}context:{agent_id}:{session_id}` from `Keys::context` in `crates/tessera-core/src/keys.rs`). `interfaceId` returns to prompt and trace metadata.

Previously, hydrating context inside `GenerationResponder::respond` opened Langfuse and OTLP traces and bound MCP, search, and fetch tools before hitting a transient DynamoDB read failure. It also split `ContextStore` ownership between Drain and Responder. Drain now calls `ContextLoader::load(&key)` inside `run_generation` (`crates/tessera-worker/src/drain/mod.rs`), after redelivery short-circuit checks and `OutletRegistry::open_stream`, under the active SQS heartbeat `Hold` and `CancellationToken`. Drain passes `LoadedContext` and `OutletEmitter` into `Responder::respond`.

## Considered options

- Keeping `agentId` plus `interfaceId` keying from ADR-0007. Dropped because one Agent could not hold multiple isolated sessions on the same surface.
- Keying by `(agent_id, interface_id, session_id)`. Rejected because a Session already isolates the thread and surface partitioning would duplicate state.
- Requiring explicit `POST /v1/agents/{agentId}/sessions` Auth-table registration. Rejected because `owns_agent` already proves ownership and extra registration would add round trips and writes.

## Consequences

- `GenerationResponder` drops `with_context(ContextStore)` and `PlanDeps.outlet`, keeping `with_plans(enabled: bool)`. Drain owns both pre-run hydration (`ContextLoader`) and settle-time persistence (`ContextStore`).
- A context load failure is strictly transient. Drain aborts the opened `OutletStream` and abandons the SQS message for visibility redelivery instead of falling back to empty context. The delivery cap of 8 bounds retries.
- Existing `agentId:interfaceId` DynamoDB partitions are not migrated automatically. Operators must drain queues or migrate partitions before cutover, as in ADR-0008.
- `log_context` binds `session_id` and `outlet_service` (plus `outlet_id` only for `sse`) and never auto-logs raw `outlet.target`. `tessera.generation` spans record `session.id` (`{agent_id}:{session_id}`), `session_id`, and `outlet.service`, and keep `interfaceId` in metadata.
