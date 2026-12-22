# Auth and intake

This reference maps Tessera's identity, OAuth 2.1, OIDC `id_token`, inbound MCP caller gateway, and internal v1 `Envelope` preparation paths. Return to the [Index](README.md) for the full architecture set.

Key design decisions live in [ADR-0002](../adr/0002-single-agent-identity.md), [ADR-0006](../adr/0006-wire-identity.md), [ADR-0009](../adr/0009-oauth-and-registered-outlets.md), [ADR-0010](../adr/0010-outlet-service-registry.md), and [ADR-0012](../adr/0012-oidc-identity-mcp-gateway-and-generation-id.md).

## Auth, OIDC `id_token`, and dual-token verification

`tessera-auth` handles passwordless identity (including passkey `displayName` persistence on `finish_register` and `PATCH /identity/profile`), OAuth 2.1 token issuance, `ES256` OIDC `id_token` issuance (`id_token_ttl_secs`, default `900`), BFF browser sessions, and P-256 (`ES256`) JWT verification. Signing keys can be backed either by AWS KMS `Sign` (`ECDSA_SHA_256`, `MessageType::Raw` via `KMS_SIGNING_KEY_ID` or `signingKeys[].kmsKeyId`, fetched via `GetPublicKey` at boot/rotation, converting DER signatures to IEEE P1363 `r || s`) or bare local P-256 PKCS#8 PEMs for dev/tests, keeping JWT headers, claims, and `/.well-known/jwks.json` compatible across both paths. Standalone `tessera-http` embeds `Auth::router()` only. `tessera-mcp-server` verifies both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>` statelessly through `JwtVerifier::authenticate_identity` against static public keys or `/.well-known/jwks.json`, holding zero signing keys and no user-identity write path.

```mermaid
flowchart TD
    U["User or client"] --> OTP["Email OTP (/identity/otp/*)"]
    U --> PK["WebAuthn passkey (/identity/passkey/*)"]
    U --> OAuth["OAuth 2.1 / OIDC (/oauth/authorize, token, device_authorization)"]
    OTP -->|"verified code"| BFF["BFF cookies (tessera_session + tessera_csrf)"]
    PK -->|"verified assertion"| BFF
    BFF -->|"cookie auth"| OAuth
    OTP --> Store["AuthStore and IdentityStore (DynamoDB or memory)"]
    PK --> Store
    OAuth --> Store
    OAuth --> Keys["KeyRing (P-256 ES256 and /.well-known/jwks.json)"]
    Keys -->|"access_token + id_token (openid)"| Dual["Bearer access_token + X-Id-Token"]
    Dual --> Req["Protected MCP or SSE request"]
    Req --> VerifyJwt{"JwtVerifier::authenticate_identity valid?"}
    VerifyJwt -->|"typ=at+jwt on X-Id-Token, mismatch, or expired"| R401["401 Unauthorized (WWW-Authenticate)"]
    VerifyJwt -->|"Yes (agent_id == sub)"| Own{"Scope and Owners match generation#?"}
    Own -->|"No"| R403["403 Forbidden"]
    Own -->|"Yes"| OK["VerifiedIdentity admitted"]
```

Important enforcement invariants verified in source and tests include the following rules.

- Presence of an `Authorization` header disables BFF cookie fallback even when the Bearer token fails verification.
- Multiple `Authorization` or `X-Id-Token` headers are rejected with `401`.
- Because `tessera-auth` signs both access tokens and `id_token` with the same P-256 (`ES256`) `KeyRing`, `JwtVerifier::authenticate_identity` rejects `typ: "at+jwt"` on `X-Id-Token` and enforces `id_token.iss == issuer`, `id_token.sub == access_token.sub`, `id_token.aud == access_token.client_id`, `id_token.agent_id == access_token.sub`, `now < exp`, and `nbf <= now`.
- Passkey registration captures optional `display_name` on `PasskeyRegChallenge` during `start_register` and persists it on `UserRecord` only inside `finish_register` once WebAuthn attestation succeeds; `PATCH /identity/profile` updates it later.
- BFF sessions use client namespace `"bff-session"`, which OAuth client registration forbids.
- `actor` is never granted by default when `scope` is omitted or on BFF sessions.
- Auth-code replay and refresh-token replay revoke the entire token family.
- Email OTP caps requests at 3 per 300-second window (`429` with `Retry-After`) and locks a challenge after 5 failed attempts (`401`).
- Unknown emails on passkey login start receive decoy assertion challenges to prevent enumeration.
- `KeyRing` keeps old verification keys in JWKS during rotation until `retire_verifying_key` removes them.
- `Auth`, `tessera-http`, and `tessera-mcp-server` hold zero `tessera-llm` dependencies or LLM API keys.

## MCP caller gateway and internal `prepare_envelope` flow

`tessera-http` (and `tessera http`) serves strictly OAuth 2.1 / OIDC routes, `/healthz`, and `/readyz` via `tessera_http::run`. `tessera-mcp-server` (and `tessera mcp`) is the sole external caller gateway, exposing `POST /mcp`, `GET /mcp`, `DELETE /mcp` (`send_prompt`, `steer_generation`, `list_tasks`), canonical `GET /v1/events`, and `GET /v1/outlets/{outlet_id}/events` via `tessera_mcp_server::run` using the shared `Owners`, `Streams`, `Inlet`, and `prepare_envelope` primitives. Per [ADR-0013](../adr/0013-separate-cli-subcommands-http-mcp-worker.md), there is no combined daemon router.

```mermaid
sequenceDiagram
    participant C as Caller / MCP Client
    participant M as tessera-mcp-server
    participant A as JwtVerifier
    participant O as Owners (generation#)
    participant R as Redis (Streams + seen)
    participant S as S3
    participant Q as SQS

    C->>M: POST /mcp tools/call send_prompt (Bearer + X-Id-Token)
    M->>A: authenticate_identity + require prompts:write
    A-->>M: VerifiedIdentity (agent_id, agent_name) or 401/403
    M->>M: Reject caller agentId/agentName, call prepare_envelope
    M->>O: bind_generation (generation#<sha256>)
    O-->>M: Bound or 403 or 503
    M->>R: Streams::ensure_for_agent (canonical SSE)
    M->>R: GET seen key (intake:seen:<generationId>)
    R-->>M: duplicate, inflight, or miss
    M->>Q: read queue depth (503 if >= max_backlog)
    M->>R: SET seen claim NX EX 60
    alt Normalized bytes > 1048576 and claim-check enabled
        M->>S: PUT ClaimCheckPointer target object
        M->>Q: SendMessage pointer JSON
    else Inline bytes <= 1048576
        M->>Q: SendMessage normalized envelope JSON
    end
    M->>R: SET seen committed EX seen_ttl_seconds
    M-->>C: 200 JSON-RPC result (generationId) or SSE progress
```

`SqsInlet` rolls back uploaded S3 objects when `SQS` send fails and calls `release_claim` with `WATCH`, `GET`, and `MULTI`/`DEL` so an expired attempt never deletes a newer owner's claim. If `SqsInlet` loses the `SET NX` race, a re-read of `"1"` maps to `InletOutcome::Duplicate`, while any other value maps to `InletOutcome::Inflight`.

## Internal `Envelope` validation and normalization rules

`prepare_envelope` (`crates/tessera-core/src/envelope/prepare.rs`) builds v1 SQS `Envelope` values from verified `AgentIdentity` plus `PrepareEnvelopeInput` and runs `validate_envelope`. `validate_envelope` enforces zod 4 compatible issue ordering, abort semantics, and error text formatted as `<path>: <message>`. Root validation strips unrecognized top-level keys, while nested objects enforce strict key checks.

```mermaid
flowchart TD
    In["PrepareEnvelopeInput + AgentIdentity"] --> Prep["Stamp v=1, agentId, agentName, generationId, prompt, outlet"]
    Prep --> Pre{"Removed root keys or model+inference?"}
    Pre -->|"Yes"| E400["Validation error (first Issue detail)"]
    Pre -->|"No"| Req{"Required fields valid (v=1, agentId, interfaceId, generationId, prompt, triage, queuedAt)?"}
    Req -->|"No"| E400
    Req -->|"Yes"| Def["Apply defaults (retries=0, sessionId=default, outlet=sse)"]
    Def --> Sid{"sessionId non-blank and <= 256 UTF-16 units?"}
    Sid -->|"No"| E400
    Sid -->|"Yes"| Out{"outlet strict keys and valid service slug?"}
    Out -->|"No"| E400
    Out -->|"Yes"| Nest{"Nested strict objects valid (systemPromptTemplate, model, inference, search, fetch, generation, mcp, ambient)?"}
    Nest -->|"No"| E400
    Nest -->|"Yes"| Opt{"Optional fields valid (reportPlan, effort, temperature, maxOutputTokens, systemMessage, traceparent, actor)?"}
    Opt -->|"No"| E400
    Opt -->|"Yes"| Att{"attachments present?"}
    Att -->|"No"| Fold["Strip unknown root keys and fold model or default_route into inference"]
    Att -->|"Yes"| AttOk{"1..10 strict items, MIME, canonical base64, size, magic or UTF-8 valid?"}
    AttOk -->|"No"| E400
    AttOk -->|"Yes"| Fold
    Fold --> Canon["canonical_numbers (integral floats to int)"]
    Canon --> Done["Normalized Envelope"]
```

Legacy root keys (`messageId`, `messageText`, `bundle`, `provider`, `persona`, `context`, `conversationId`, `outletId`, `PreferredOutlet`, `preferredOutlet`, and `replyTo`) and object-shaped `prompt` values are rejected. Langfuse prompt template selection uses `systemPromptTemplate`. Legacy `model` cannot be combined with `inference`. Nested preprocessors also reject `providers`, `quantization`, and `allowFallbacks` inside `model`, `maxRounds` inside `search`/`fetch`/`generation`/`mcp`, and operator-only `tokenEnv`/`auth` keys on inline MCP servers.

`attachments` enforces these hard bounds.

- Array count between 1 and 10 items, with strict keys `filename`, `contentType`, and `data`.
- `filename` non-empty, not whitespace-only, no control characters, at most 255 characters.
- `contentType` bare lowercase `type/subtype` without parameters.
- `data` canonical padded RFC 4648 base64 with zeroed unused trailing bits.
- Text attachments (`text/*`, listed structured types, `+json`, `+xml`, `+yaml`) at most 256 KiB decoded, valid UTF-8, and free of NUL bytes.
- Image (`image/jpeg`, `image/png`, `image/gif`, `image/webp`) and PDF (`application/pdf`) attachments at most 10 MiB decoded, with magic bytes matching `contentType`.
- Combined decoded payload across all attachments at most 11 MiB.

`OutletCatalog::from_json` rejects URL-shaped target keys (`url`, `callbackUrl`, `webhookUrl`, `replyTo`, matched case-insensitively) per [ADR-0009](../adr/0009-oauth-and-registered-outlets.md) and [ADR-0010](../adr/0010-outlet-service-registry.md).

## Route and HTTP status table

Status codes below are verified directly from handler code and contract tests. In `tessera-http`, draining middleware (`503`) and `request_timeout` (`408`) wrap all merged routes including auth endpoints.

| Surface | Route | Method | Verified status codes | Notes |
| --- | --- | --- | --- | --- |
| Identity | `/identity/otp/start` | `POST` | `200`, `400`, `429`, `500`, `502` | Throttles at 3 per 300s (`Retry-After`); mail errors return `502`. |
| Identity | `/identity/otp/verify` | `POST` | `200`, `400`, `401`, `500` | Sets BFF cookies and returns `enrollmentToken`. |
| Identity | `/identity/passkey/register/start` | `POST` | `200`, `400`, `401`, `409`, `500` | `409` on `passkey_limit_reached`. |
| Identity | `/identity/passkey/register/finish` | `POST` | `201`, `400`, `401`, `409`, `500` | `409` on duplicate credential ID. |
| Identity | `/identity/passkey/login/start` | `POST` | `200`, `400`, `429`, `500` | Issues decoy challenge for unknown emails. |
| Identity | `/identity/passkey/login/finish` | `POST` | `200`, `400`, `401`, `500` | Sets BFF cookies on valid assertion. |
| Identity | `/identity/profile` | `PATCH` | `200`, `400`, `401`, `500` | Updates authenticated user's persisted `displayName`. |
| OAuth | `/.well-known/oauth-authorization-server` | `GET` | `200` | Advertises S256 PKCE, device, and refresh grants. |
| OAuth | `/.well-known/oauth-protected-resource` | `GET` | `200` | RFC 9728 metadata served by both `Auth` and MCP server. |
| OAuth | `/.well-known/jwks.json` | `GET` | `200` | Public P-256 (`EC` / `ES256`) keys (`max-age=300`). |
| OAuth | `/oauth/authorize` | `GET`, `POST` | `302`, `400`, `401`, `500` | Bad `client_id` or `redirect_uri` returns `400` directly. |
| OAuth | `/oauth/token` | `POST` | `200`, `400`, `500`, `503` | `503` if replay family revocation fails. |
| OAuth | `/oauth/device_authorization` | `POST` | `200`, `400`, `500` | Returns `device_code` and `user_code`. |
| OAuth | `/oauth/device` | `GET` | `200` | Returns session status and `verify_endpoint`. |
| OAuth | `/oauth/device`, `/oauth/device/verify` | `POST` | `200`, `400`, `401`, `404`, `500` | Requires BFF session, Origin, and CSRF token. |
| OAuth | `/oauth/revoke` | `POST` | `200`, `400`, `500` | Revokes refresh token family when client matches. |
| OAuth | `/oauth/session` | `GET` | `200`, `401` | Reports BFF session metadata without `actor`. |
| OAuth | `/oauth/logout` | `POST` | `200`, `401`, `503` | Clears session cookies; `503` if delete fails. |
| HTTP | `/healthz` | `GET` | `200` | Liveness probe without auth (`tessera-http`). |
| HTTP | `/readyz` | `GET` | `200`, `503` | Readiness probe (`tessera-http`). |
| HTTP | Unmatched route or method | Any | `404`, `408`, `503` | Returns `Connection: close` before auth. |
| MCP | `/healthz` | `GET` | `200` | Liveness probe without auth (standalone `tessera-mcp-server`). |
| MCP | `/readyz` | `GET` | `200`, `503` | Pings Redis when configured (standalone `tessera-mcp-server`). |
| MCP | `/mcp` | `POST` | `200`, `202`, `400`, `401`, `403`, `404`, `503` | `send_prompt` (`prompts:write`), `steer_generation` (`steering:write`), `list_tasks` (`tasks:read`). |
| MCP | `/mcp` | `GET` | `200`, `400`, `401`, `403`, `404` | Requires `Mcp-Session-Id`; streams session SSE. |
| MCP | `/mcp` | `DELETE` | `204`, `400`, `401`, `403`, `404` | Removes owner-bound session. |
| MCP | `/v1/events` | `GET` | `200`, `401`, `403`, `503` | Scope `outlets:read` + dual-token; canonical per-agent SSE replay closing at `min(access_token.exp, id_token.exp)`. |
| MCP | `/v1/outlets/{outlet_id}/events` | `GET` | `200`, `400`, `401`, `403`, `503` | Scope `outlets:read` + dual-token; SSE replay via `Last-Event-ID`. |

## Key gateway notes

- Standalone `tessera-http` serves only `Auth::router()`, `/healthz`, and `/readyz`; REST intake routes (`POST /v1/envelopes`, `POST /v1/prompts`, `POST /v1/agents`, `POST /v1/outlets`, `GET /v1/tasks/{agentId}`, `POST /v1/envelopes/{id}/steering`) are retired per [ADR-0012](../adr/0012-oidc-identity-mcp-gateway-and-generation-id.md).
- `tessera-mcp-server` requires both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>` via `JwtVerifier::authenticate_identity` and does not accept BFF session cookies.
- `send_prompt` rejects caller-supplied `agentId` or `agentName` and stamps both from the verified `id_token` via `prepare_envelope`.
- `tessera http` and `tessera mcp` run as separate processes via `tessera_http::run` and `tessera_mcp_server::run`, eliminating the former combined daemon router per [ADR-0013](../adr/0013-separate-cli-subcommands-http-mcp-worker.md).

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| Auth facade and config | `crates/tessera-auth/src/lib.rs`, `crates/tessera-auth/src/config.rs` | `Auth`, `Principal`, `AuthConfig`, `OAuthClientConfig`, `SigningKeyConfig`, `GrantType`, `PUBLIC_SCOPES`, `DEFAULT_SCOPES`, `ACTOR_SCOPE`, `DEFAULT_AUTH_TABLE` |
| OAuth 2.1 authorization server | `crates/tessera-auth/src/oauth.rs`, `crates/tessera-auth/src/store.rs` | `AuthCore`, `oauth_router`, `AuthStore`, `ensure_auth_table`, `ConsumeAuthCodeOutcome`, `ApproveDeviceOutcome`, `PollDeviceOutcome`, `RotateRefreshOutcome`, `DeviceStatus` |
| Keys, verifier, and sessions | `crates/tessera-auth/src/keys.rs`, `crates/tessera-auth/src/verifier.rs`, `crates/tessera-auth/src/session.rs` | `KeyRing`, `TokenSpec`, `JwtVerifier`, `VerifiedIdentity`, `ID_TOKEN_HEADER`, `authenticate_identity`, `www_authenticate_header`, `protected_resource_metadata_router`, `authenticate_bff_with_csrf`, `authenticate_browser_navigation`, `validate_request_origin`, `BFF_CLIENT_ID`, `CSRF_HEADER_NAME` |
| Passwordless identity | `crates/tessera-auth/src/identity.rs`, `crates/tessera-auth/src/identity/otp.rs`, `crates/tessera-auth/src/identity/passkey.rs`, `crates/tessera-auth/src/identity/routes.rs`, `crates/tessera-auth/src/identity/store.rs` | `Identity`, `IdentityError`, `start_otp`, `verify_otp`, `OTP_EMAIL_MAX_REQUESTS`, `OTP_MAX_ATTEMPTS`, `build_webauthn`, `start_register`, `finish_register`, `start_login`, `finish_login`, `build_router`, `IdentityStore`, `SaveCredentialOutcome` |
| HTTP OAuth/OIDC server and config | `crates/tessera-http/src/config.rs`, `crates/tessera-http/src/server.rs` | `HttpArgs`, `HttpConfig`, `build_router`, `REQUEST_TIMEOUT`, `SHUTDOWN_TIMEOUT`, `serve` |
| Shared ownership and inlet | `crates/tessera-mcp-server/src/config.rs`, `crates/tessera-mcp-server/src/intake/mod.rs`, `crates/tessera-mcp-server/src/intake/ownership.rs`, `crates/tessera-mcp-server/src/intake/inlet.rs` | `IntakeConfig`, `InferenceAdmission`, `Owners`, `Inlet`, `InletKnobs`, `InletOutcome`, `Push`, `SqsInlet`, `CLAIM_LEASE_SECONDS`, `release_claim` |
| Inbound MCP server | `crates/tessera-mcp-server/src/server.rs`, `crates/tessera-mcp-server/src/session.rs`, `crates/tessera-mcp-server/src/run.rs` | `McpServerDeps`, `SUPPORTED_MCP_VERSIONS`, `build_router`, `canonical_events`, `McpSession`, `SessionRegistry`, `SessionFrame`, `SessionForbidden`, `run` |
| Envelope preparation and schema | `crates/tessera-core/src/envelope/mod.rs`, `crates/tessera-core/src/envelope/prepare.rs`, `crates/tessera-core/src/envelope/schema.rs`, `crates/tessera-core/src/envelope/attachments.rs` | `Envelope`, `AgentIdentity`, `PrepareEnvelopeInput`, `prepare_envelope`, `validate_envelope`, `DEFAULT_SESSION_ID`, `AGENT_ID_MAX`, `SESSION_ID_MAX`, `Schema`, `Keys`, `Issue`, `canonical_numbers`, `EnvelopeAttachment`, `ATTACHMENT_MAX_COUNT`, `ATTACHMENT_TEXT_MAX_RAW_BYTES`, `ATTACHMENT_MAX_RAW_BYTES`, `ATTACHMENT_MAX_TOTAL_RAW_BYTES`, `is_canonical_base64`, `sniff_magic_mime`, `decode_utf8_attachment` |
| Outlet catalog and SSE validation | `crates/tessera-core/src/outlet/catalog.rs`, `crates/tessera-core/src/outlet/sse.rs` | `OutletCatalog`, `OutletCatalogEntry`, `SseService`, `validate_sse_target` |
| Claim-check bounds | `crates/tessera-queue/src/claim_check.rs` | `SQS_INLINE_BYTES`, `CLAIM_CHECK_MAX_BODY_BYTES`, `ClaimCheckPointer`, `ClaimCheckStore`, `claim_check_key` |
| Contract tests | `crates/tessera-auth/tests/oauth_flows.rs`, `crates/tessera-http/tests/default_sse_intake.rs`, `crates/tessera/tests/intake_door.rs`, `crates/tessera/tests/envelope.rs`, `crates/tessera/tests/attachments.rs` | `test_auth`, `test_token`, `OutletCatalog`, `validate_envelope`, `InletOutcome`, `summarize_attachments` |
