# ADR-0018: Back internal MCP graph memory with SurrealDB 4.1.5

- **Status**: Accepted
- **Date**: 2026-12-25

## Context

Tessera needs durable per-**User** **Graph memory** accessible to workspace **Agents** over the internal MCP boundary (`tessera-internal-mcp`). Existing **Agent context** in DynamoDB tracks rolling conversation summaries and recent messages per **Session**, not structured entities and time-varying facts across **Threads**.

Delegated OAuth identity from [ADR-0016](0016-user-id-and-agent-id-domain-identity.md) now supplies both `user_id` and `agent_id` on every `tessera-internal-mcp` request. The memory layer must enforce tenant isolation at the MCP boundary, preserve historical truth when facts change, and avoid adding heavy embedded database engines to production Rust binaries.

## Decision

Back `tessera-internal-mcp` **Graph memory** with an external SurrealDB 4.1.5 service (`surrealdb/surrealdb:v4.1.5`) connected over `ws://` or `wss://`. See [GLOSSARY.md](../../GLOSSARY.md) for the canonical domain definitions.

### Transport and dependency footprint

The production `tessera-internal-mcp` crate depends on the `surrealdb` client with `protocol-ws`, `rustls`, and `regex-unicode` features. It omits embedded storage features such as `kv-mem` and `kv-surrealkv` so production builds stay lean and compile fast. Integration tests gated behind the `it-surreal` Cargo feature run against a real Docker `surrealdb/surrealdb:v4.1.5` container.

### MCP tool surface (Variant B)

`tessera-internal-mcp` exposes three memory tools.

- `memory_store` creates or updates **Memory entities** in the target `scope` and writes directed **Memory facts** linking them. When `object` is omitted, it stores a self-edge notepad note looping on the subject entity with `predicate` defaulting to `"note"`.
- `memory_recall` queries current or point-in-time **Memory facts** and related **Memory entities** with optional `scope` and `tier` filters inside the caller's accessible partitions.
- `memory_forget` removes or invalidates matching **Memory facts** using soft invalidation or hard deletion, filtered by `scope`, `tier`, and fact selectors. It allows `memory_forget(scope: "agent", tier: "short_term")` to clear the agent's short-term scratchpad while rejecting an empty `{}` filter so callers cannot wipe all memory accidentally.

When `--surrealdb-url` (`SURREALDB_URL`) is unset, the memory tools stay disabled and the service continues serving `whoami`.

### Scope, tier, and tenant isolation

Every memory handler derives tenant identity exclusively from the verified OAuth `InternalCaller` struct (`user_id`, `agent_id`, `client_id`, `act_sub`, `scopes`). Tool arguments never supply `user_id`, `sub`, `agent_id`, or `client_id`, and any spoofed identity fields are ignored.

The memory model defines three domain types.

- `MemoryScope` partitions memory into `user` (shared across all teammate **Agents** owned by the same **User**) and `agent` (the calling **Agent**'s own notepad).
- `MemoryTier` separates durable `long_term` entries from TTL-bound `short_term` entries carrying `expires_at` (default 24 hours, bounded between 60 seconds and 30 days).
- `MemoryPlacement` combines them as `UserLongTerm`, `AgentLongTerm`, or `AgentShortTerm { ttl_seconds }`, making `user` combined with `short_term` unrepresentable in the type system.

Entity keys keep both scopes disjoint.

- Entities in `user` scope use `<user_id>::user::<slug>`.
- Entities in `agent` scope use `<user_id>::agent::<agent_id>::<slug>`.

An agent writing a `user`-scope fact cannot overwrite or promote another agent's notepad entity. SurrealDB remains strictly unexposed on the private network behind `tessera-internal-mcp`. SurrealDB 4.1.5 ships with `allow_mcp=all`, so operators must never expose its HTTP or WebSocket port directly to agents, browsers, or public clients.

### Bi-temporal model, TTL expiry, and forget semantics

Each **Memory fact** edge links two **Memory entities** (or loops on one entity for a self-edge note) and carries `scope`, `tier`, `predicate`, `statement`, `valid_from`, optional `invalid_at`, and optional `expires_at`.

- Superseding matches `(user_id, subject, predicate, scope, tier)`. It stamps `invalid_at` on the prior edge and inserts a new edge with `valid_from` set to the same timestamp by default (or the caller-supplied `valid_from`), so short-term notes never invalidate long-term or `user`-scope facts.
- `short_term` agent facts stamp `expires_at` on both the edge and any newly created agent-scoped entity. Queries filter out expired records automatically at every graph hop and during entity hydration.
- When a `long_term` agent write references an existing `short_term` agent entity, it promotes that entity by setting `expires_at = NONE` so the durable fact never points at an expiring node.
- Point-in-time recall accepts an `as_of` timestamp and returns non-expired facts where `valid_from <= as_of` and either `invalid_at` is unset or `invalid_at > as_of`.
- Soft forget stamps `invalid_at` so the fact disappears from current recall while preserving audit history and earlier `as_of` queries.
- Hard forget deletes the edge record permanently when the caller requests irreversible removal.

### Licensing

SurrealDB 4.1.5 uses the Business Source License 1.1 (BSL 1.1). Internal use and commercial SaaS use are permitted without restriction. BSL 1.1 blocks offering SurrealDB itself as a competing hosted database-as-a-service. Each release converts to Apache-2.0 four years after publication.

## Alternatives considered

| Alternative | Reason rejected |
| --- | --- |
| Variant A (2 tools) | Forces store and forget semantics into one overloaded mutation tool, making schemas and agent prompts harder to validate. |
| Variant C (4 tools) | Splits entity and fact management into extra round-trips without improving recall precision over the 3-tool Variant B surface. |
| FalkorDB | Adds a Redis-protocol dependency and a separate graph query dialect after ADR-0017 moved streaming off Redis. |
| Postgres with pgvector and AGE | Requires operating a full relational cluster plus two extensions whose Cypher and SQL ergonomics lag SurrealDB graph edges. |
| Embedded `kv-mem` or `kv-surrealkv` in `tessera-internal-mcp` | Bloats production binaries and compile times, prevents stateless multi-replica sharing, and diverges from the real server transport. |

## Consequences

- `tessera-internal-mcp` remains stateless across replicas while sharing one SurrealDB **Graph memory** store per deployment.
- Production builds stay small because embedded database engines (`kv-mem`, `kv-surrealkv`) stay out of the Rust dependency graph.
- `it-surreal` tests verify real SurrealDB 4.1.5 wire behavior, schema constraints, bi-temporal queries, and tenant isolation against Docker.
- Operators must run SurrealDB inside a private network segment, override default `root`/`root` credentials outside local development, and keep SurrealDB's built-in MCP endpoint unreachable from callers.
- If Tessera ever plans to resell a standalone hosted database product, operators must re-evaluate the BSL 1.1 restriction before doing so.
