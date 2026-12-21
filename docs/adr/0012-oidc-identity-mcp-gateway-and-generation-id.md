# OIDC identity tokens, MCP-only caller gateway, internal Envelope preparation, and generationId rename

This supersedes the REST intake routes and multi-agent `agent#` ownership model in ADR-0009, updates identity and gateway references in ADR-0006, ADR-0010, and ADR-0011, and keeps SQS Standard, S3 claim checks, visibility heartbeats, the delivery cap of 8, operator-registered Outlet services, session-scoped DynamoDB Agent context, and 24-hour SSE replay in place.

## Context

Previously, Tessera exposed two overlapping caller surfaces: a REST intake door on `tessera-http` (`POST /v1/envelopes`, `POST /v1/prompts`, `POST /v1/agents`, steering, tasks, and outlets) and an inbound MCP server on `tessera-mcp-server`. That duplication exposed raw internal SQS Envelope fields over HTTP, required separate `POST /v1/agents` / `create_agent` registration and `agent#` DynamoDB ownership rows even though `agent_id` corresponds 1:1 to the authenticated user (`sub`), forced callers to thread random per-connection `outletId` values across short-lived token reconnects, and overloaded `messageId` (push lifecycle ID), `messageText` (user prompt text), and `prompt` (Langfuse system prompt template selector).

## Decision

1. **First-party OIDC `id_token` identity and dual-token verification (`tessera-auth`).**
   - `tessera-auth` mints short-lived EdDSA `id_token` JWTs alongside OAuth 2.1 access tokens when the `openid` scope is granted. Lifetime is configured by `AuthConfig.id_token_ttl_secs` (default `900` seconds).
   - Claims carry `agent_id` (equal to `sub`) and optional `agent_name` (from the persisted user `display_name`). Passkey registration captures optional `display_name` on `PasskeyRegChallenge` during `start_register` and persists it on `UserRecord` only inside `finish_register` after WebAuthn attestation succeeds. Users update their profile name through `PATCH /identity/profile`.
   - Every agent endpoint requires both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>`. Because both tokens are signed with the same Ed25519 `KeyRing`, `JwtVerifier::authenticate_identity` prevents access-token-as-`id_token` confusion by rejecting `typ: "at+jwt"` on `X-Id-Token` (accepting `JWT` only when `typ` is present) and enforcing `id_token.iss == issuer`, `id_token.sub == access_token.sub`, `id_token.aud == access_token.client_id`, `id_token.agent_id == access_token.sub`, `now < exp`, and `nbf <= now`.
   - Callers no longer pass `agentId` or `agentName`, and `POST /v1/agents`, `create_agent`, and DynamoDB `agent#` / `message#` ownership rows are retired in favor of `generation#<sha256>` bindings (`crates/tessera-mcp-server/src/intake/ownership.rs`).

2. **Service split between `tessera-http` and `tessera-mcp-server`.**
   - Standalone `tessera-http` serves strictly OAuth 2.1 / OIDC identity, discovery, JWKS, BFF sessions, `PATCH /identity/profile`, `/healthz`, and `/readyz` (`crates/tessera-http/src/server.rs`). `Owners`, `Inlet`, `SqsInlet`, and admission config types (`IntakeConfig`, `InferenceAdmission`) live in `tessera-mcp-server` (`crates/tessera-mcp-server/src/intake/` and `crates/tessera-mcp-server/src/config.rs`), so `tessera-mcp-server` has no dependency on `tessera-http` and `tessera-http` has no dependency on Redis, SQS, S3, or `tessera-transport`.
   - `tessera-mcp-server` is the sole external caller gateway, exposing `/mcp` (`send_prompt`, `steer_generation`, `list_tasks`), canonical `GET /v1/events`, and `GET /v1/outlets/{outlet_id}/events`.
   - Scopes drop `envelopes:write` and `agents:write` and use `openid`, `prompts:write`, `tasks:read`, `steering:write`, `outlets:write`, `outlets:read`, and privileged `actor`.
   - All-in-one `tessera run` (`crates/tessera/src/daemon.rs`) merges `Auth::router()` with `tessera_mcp_server::server::build_embedded_router`, which omits `/.well-known/oauth-protected-resource`, `/healthz`, and `/readyz` so Axum does not panic on duplicate route registration.

3. **Canonical per-agent SSE stream (`tessera-transport`).**
   - `Streams::ensure_for_agent` provisions and refreshes a deterministic per-`(sub, client_id, agent_id)` SSE outlet keyed under `{prefix}outlet:agent:{binding_hash}`.
   - `GET /v1/events` requires `outlets:read` plus dual-token identity, replays durable events after `Last-Event-ID`, streams ephemeral live deltas across generations, and closes cleanly at `min(access_token.exp, id_token.exp)` so clients reconnect seamlessly with fresh tokens and zero `X-Outlet-Id` threading.

4. **Internal-only Envelope preparation (`tessera-core`).**
   - `prepare_envelope` (`crates/tessera-core/src/envelope/prepare.rs`, re-exported from `tessera_core::envelope`) builds and validates v1 SQS `Envelope` values from a verified `AgentIdentity` and minimal `PrepareEnvelopeInput`.
   - External HTTP routes (`POST /v1/envelopes`, `POST /v1/prompts`, `POST /v1/envelopes/{id}/steering`, `GET /v1/tasks/{agentId}`, `POST /v1/outlets`) are removed. `prepare_envelope` defaults `outlet` to `sse` while continuing to accept operator-registered non-SSE `OutletDescriptor` values internally per ADR-0010.

5. **Clean-break identifier and provider-ID renames.**
   - Tessera's push lifecycle identifier is renamed everywhere from `messageId` / `message_id` / `x-message-id` to `generationId` / `generation_id` (Envelope JSON, MCP tool inputs/outputs, Redis keys `intake:seen:<generationId>`, `gen:<generationId>`, `task:<agentId>:<generationId>`, `outlet:reply:{id}:{generation_id}`, DynamoDB `generation#<sha256>`, S3 claim-check pointers, `CallbackBody`, `PlanEvent`, `LiveSignal`, `LogContext`, and `langfuse.trace.metadata.generationId`).
   - Envelope `messageText` is renamed to string `prompt`, and the optional Langfuse template selector object `prompt` is renamed to `systemPromptTemplate`.
   - To avoid colliding with Tessera's push-level `generationId`, the LLM provider's completion/response ID is renamed from `generationId` / `generation_id` to `providerGenerationId` / `provider_generation_id` in delivered `CallbackBody.extra`, Langfuse/OTel observation metadata (`langfuse.observation.metadata.providerGenerationId` and `leg_json["providerGenerationId"]`), worker compaction/responder structs, and the `"llm turn finished"` debug log in `crates/tessera-llm/src/runner.rs`.

## Considered options

- **Keep REST intake routes alongside MCP.** Rejected because maintaining duplicate admission, ownership, and normalization paths drifted across clients and kept raw queue fields on the public HTTP surface.
- **Keep `messageId` and disambiguate `prompt` by JSON type permanently.** Rejected after the expand phase (`#48`) in favor of a clean break (`#52`) so schemas, logs, traces, and Redis keys have one unambiguous name per concept.
- **Require separate `POST /v1/agents` registration.** Rejected because `agent_id` equals the authenticated user's `sub`, so dual-token verification already proves agent identity without extra DynamoDB rows or round trips.

## Relationship to earlier ADRs

- **ADR-0006:** Identity still uses `agentId` plus optional `agentName` on Envelopes and traces, but both values are now stamped strictly from verified OIDC `id_token` claims inside `prepare_envelope` rather than caller-supplied JSON. The REST `GET /v1/tasks/:agentId` route is replaced by the MCP `list_tasks` tool.
- **ADR-0009:** Email OTP, passkeys, OAuth 2.1 PKCE/device/refresh grants, BFF sessions, SSRF-safe server-owned outlets, 24-hour SSE replay, and settle-before-delete ordering remain in effect. REST Intake routes, `envelopes:write`, `agents:write`, `POST /v1/agents`, and `agent#` / `message#` ownership bindings are superseded.
- **ADR-0010:** `OutletRegistry`, `OutletStream`, `OutletCatalog`, `SseService`, `CallbackService`, `terminalBodyJson`, and `OutletError` settlement rules remain unchanged. Non-SSE `OutletDescriptor` values are still accepted internally via `prepare_envelope`, though public REST `POST /v1/envelopes` and `PromptSubmission` are retired.
- **ADR-0011:** Session-scoped DynamoDB context (`ContextKey { agent_id, session_id }`, default `"default"`) and post-SQS `ContextLoader` hydration in Drain remain unchanged. `agent_id` is now derived from `id_token` rather than `owns_agent`.

## Consequences

- External callers must adopt OAuth 2.1 + OIDC (`openid`, `prompts:write`), send both `Authorization: Bearer` and `X-Id-Token`, call MCP tools (`send_prompt`, `steer_generation`, `list_tasks`), and subscribe to `GET /v1/events`.
- Legacy wire keys (`messageId`, `messageText`, object `prompt`) and retired scopes (`envelopes:write`, `agents:write`) are rejected.
- `tessera` now depends directly on `tessera-mcp-server` (bringing the workspace DAG to 43 normal edges across 14 crates) so `tessera run` hosts the embedded MCP gateway alongside `Auth::router()` without duplicating `/.well-known/oauth-protected-resource`.
