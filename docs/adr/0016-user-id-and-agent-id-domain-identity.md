# ADR-0016: Standardize `user_id` for user accounts and `agent_id` for workspace agents

- **Status**: Accepted
- **Date**: 2026-12-25
- **Supersedes (naming only)**: ADR-0002, ADR-0012, ADR-0014, ADR-0015 legacy `agentId` / `botId` vocabulary
- **Issue**: https://github.com/jjjaaaccckkkyyy/tessera/issues/94

## Context

Early Tessera assumed a single agent entity per tenant and named the tenant identifier `agentId` (ADR-0002). When OAuth/OIDC was introduced (ADR-0012), `agent_id` was mapped 1:1 to the authenticated human user's `sub`. When multi-teammate workspaces (ADR-0014) and per-agent stored system prompts (ADR-0015) landed, individual AI teammates had to be called `botId` while their system prompts were called "Agent prompts."

This terminology inversion broke down directly when building delegated OAuth for `tessera-internal-mcp`: a delegated access token must identify both the human account (`user_id` / `sub`) and the specific workspace AI agent (`agent_id`) acting on that user's behalf, and `tessera-auth` must verify the `agent_id <> user_id` ownership relationship at token-exchange time.

## Decision

Adopt one unambiguous identity model across all crates, wire formats, storage keys, HTTP routes, and the web UI:

- **`user_id` / `userId` (`== OAuth sub`)**: The human user account and workspace owner (UUID v4 minted on account creation). Optional display name is `user_name` / `userName`.
- **`agent_id` / `agentId` (replacing `bot_id` / `botId`)**: A workspace AI agent/teammate owned by one **User** (`agent-<hex>` for newly created agents).

### Canonical Mapping

| Surface | Previous | New |
| --- | --- | --- |
| OIDC `X-Id-Token` claims | `agent_id`, `agent_name` | `user_id`, `user_name` |
| `tessera-auth` `VerifiedIdentity` | `agent_id`, `agent_name` | `user_id`, `user_name` |
| `tessera-auth` delegated access token | `sub` (user) + optional `agent_id` | `sub` (user) + **required** `agent_id` (verified via `AgentOwnershipChecker`) |
| `Envelope` JSON & accessors | `agentId`, `agentName`, `botId` | `userId`, `userName`, `agentId` |
| `PrepareEnvelopeInput` identity | `AgentIdentity { agent_id, agent_name }` | `UserIdentity { user_id, user_name }` |
| `tessera-core::workspace` types | `BotRecord`, `bot_id`, `participant_bot_ids`, `bot_handle`, `bot_name` | `AgentRecord`, `agent_id`, `participant_agent_ids`, `agent_handle`, `agent_name` |
| Workspace HTTP API | `/v1/workspace/bots...`, `{ "bots" }`, `{ "bot" }` | `/v1/workspace/agents...`, `{ "agents" }`, `{ "agent" }` |
| `WorkspaceStore` DynamoDB PK | `{prefix}ws:bots:{agent_id}` | `{prefix}ws:agents:{user_id}` |
| `AgentPromptStore` DynamoDB SK | `BOT#{bot_id}` | `AGENT#{agent_id}` |
| `Streams` canonical helper | `ensure_for_agent` | `ensure_for_user` |
| `tessera-internal-mcp` `InternalCaller` | `user_id`, `agent_id: Option<String>` | `user_id`, `agent_id: String` (fail closed `401` if missing) |

## Ownership Enforcement for Internal MCP Delegation

- `tessera-auth` exposes a decoupled `AgentOwnershipChecker` trait so it does not depend on `tessera-store`.
- `tessera-http` implements `AgentOwnershipChecker` backed by read-only `WorkspaceStore::get_agent(user_id, agent_id)` (granted `dynamodb:GetItem` on the context table in OpenTofu).
- `POST /oauth/token` (`token-exchange`) requires `actor_token_type=urn:tessera:params:oauth:token-type:agent-id` and `actor_token=<agent_id>`, verifies `owns_agent(subject_token, agent_id)`, and fails closed on missing params (`400 invalid_request`), unowned agents (`400 access_denied`), checker errors (`503 temporarily_unavailable`), or unconfigured checkers (`500 server_error`).

## Consequences

- Zero throwaway dual-read/compatibility shims are retained; every crate, test fixture, and web client converges on the target schema in one stacked PR.
- Existing dev DynamoDB items written under `ws:bots:*` or `BOT#*` are not migrated automatically and should be re-seeded in local environments.
- Domain language in `GLOSSARY.md` matches the actual ownership hierarchy (`User` owns `Agents`, `Sessions/Threads`, `Tasks`, and canonical `Outlet` streams).
