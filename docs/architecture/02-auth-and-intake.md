# Auth and intake

This reference maps Tessera's identity, OAuth 2.1, HTTP intake, inbound MCP server, and v1 `Envelope` validation paths. Return to the [Index](README.md) for the full architecture set.

Key design decisions live in [ADR-0002](../adr/0002-single-agent-identity.md), [ADR-0006](../adr/0006-wire-identity.md), [ADR-0009](../adr/0009-oauth-and-registered-outlets.md), and [ADR-0010](../adr/0010-outlet-service-registry.md).

## Auth and identity verification flows

`tessera-auth` handles passwordless identity, OAuth 2.1 token issuance, BFF browser sessions, and Ed25519 JWT verification. `tessera-http` embeds `Auth` directly. `tessera-mcp-server` verifies Bearer JWTs statelessly through `JwtVerifier` against static public keys or `/.well-known/jwks.json`, holding zero signing keys and no auth table handle.

```mermaid
flowchart TD
    U["User or client"] --> OTP["Email OTP (/identity/otp/*)"]
    U --> PK["WebAuthn passkey (/identity/passkey/*)"]
    U --> OAuth["OAuth 2.1 (/oauth/authorize, token, device_authorization)"]
    OTP -->|"verified code"| BFF["BFF cookies (tessera_session + tessera_csrf)"]
    PK -->|"verified assertion"| BFF
    BFF -->|"cookie auth"| OAuth
    OTP --> Store["AuthStore and IdentityStore (DynamoDB or memory)"]
    PK --> Store
    OAuth --> Store
    OAuth --> Keys["KeyRing (Ed25519 EdDSA and /.well-known/jwks.json)"]
    Keys -->|"minted JWT"| JWT["Bearer JWT (Authorization header)"]
    BFF --> Req["Protected HTTP or MCP request"]
    JWT --> Req
    Req --> Mode{"Authorization header present?"}
    Mode -->|"Yes"| VerifyJwt{"Auth or JwtVerifier checks iss, aud, kid, exp, sig?"}
    Mode -->|"No"| VerifyBff{"Origin and double-submit CSRF valid?"}
    VerifyJwt -->|"No (no cookie fallback)"| R401["401 Unauthorized (WWW-Authenticate)"]
    VerifyBff -->|"No"| R401
    VerifyJwt -->|"Yes"| Own{"Scope and Owners match sub + client_id?"}
    VerifyBff -->|"Yes"| Own
    Own -->|"No"| R403["403 Forbidden"]
    Own -->|"Yes"| OK["Principal admitted"]
```

Important enforcement invariants verified in source and tests include the following rules.

- Presence of an `Authorization` header disables BFF cookie fallback even when the Bearer token fails verification.
- Multiple `Authorization` headers are rejected with `401`.
- BFF sessions use client namespace `"bff-session"`, which OAuth client registration forbids.
- `actor` is never granted by default when `scope` is omitted or on BFF sessions.
- Auth-code replay and refresh-token replay revoke the entire token family.
- Email OTP caps requests at 3 per 300-second window (`429` with `Retry-After`) and locks a challenge after 5 failed attempts (`401`).
- Unknown emails on passkey login start receive decoy assertion challenges to prevent enumeration.
- `KeyRing` keeps old verification keys in JWKS during rotation until `retire_verifying_key` removes them.
- `Auth` and `tessera-http` hold zero `tessera-llm` dependencies or LLM API keys.

## Intake admission and normalization sequence

`Door` serves `POST /v1/envelopes`, `POST /v1/prompts`, agent and outlet registration, live SSE streams, task lists, and steering. `tessera-mcp-server` serves `POST /mcp`, `GET /mcp`, `DELETE /mcp`, and agent SSE routes using the same `Owners`, `Streams`, `Inlet`, and `validate_envelope` primitives.

The draining `503` middleware runs before routing and auth in `tessera-http`. `validate_envelope` runs before `OutletCatalog::validate` and the `406` SSE check. `Access::admit` verifies ownership and provisions default SSE outlets after schema, `406`, `actor`, `queuedAt`, and inference checks, but before `Inlet::push`.

```mermaid
sequenceDiagram
    participant C as Client
    participant D as tessera-http
    participant M as tessera-mcp-server
    participant A as Auth
    participant O as Owners
    participant R as Redis
    participant S as S3
    participant Q as SQS

    C->>D: POST /v1/envelopes or /v1/prompts
    D-->>C: 503 draining (if shutting down)
    D->>A: authenticate and require envelopes:write
    A-->>D: Principal or 401 or 403
    D->>D: read capped body and run validate_envelope (400 or 413)
    D->>D: OutletCatalog.validate (400)
    D-->>C: 406 if Accept text/event-stream and service != sse
    D->>D: check actor scope, queuedAt skew, provider, effort (400)
    D->>O: owns_agent, bind_message, ensure_for_message (sse only)
    O-->>D: resolved outletId or 403 or 503

    C->>M: POST /mcp tools/call send_message
    M->>A: check Origin (403), JwtVerifier (401), version (400)
    M->>O: owns_agent, bind_message, ensure_for_message (sse)
    M->>O: subscribe before enqueue
    M->>M: validate_envelope with sse outlet target

    D->>R: GET seen key
    R-->>D: duplicate, inflight, or miss
    D->>Q: read queue depth (503 if >= max_backlog)
    D->>R: SET seen claim NX EX 60
    alt Normalized bytes > 1048576 and claim-check enabled
        D->>S: PUT ClaimCheckPointer target object
        D->>Q: SendMessage pointer JSON
    else Inline bytes <= 1048576
        D->>Q: SendMessage normalized envelope JSON
    end
    D->>R: SET seen committed EX seen_ttl_seconds
    alt Inline SSE requested for sse service
        D-->>C: 200 text/event-stream (X-Outlet-Id, Location)
    else JSON response
        D-->>C: 202 duplicate, messageId, agentId, outlet
    end
    M-->>C: 200 JSON-RPC result or SSE progress stream
```

When `POST /v1/envelopes` or `POST /v1/prompts` accepts a non-`sse` outlet service, the `202` response carries `outlet.service` and `outlet.target` without `outlet.events` and without a top-level `outletId`. For `sse`, `outlet.events` points to `/v1/outlets/{outletId}/events`. Inline SSE streaming on `POST /v1/envelopes` and `POST /v1/prompts` responds `200` with `X-Outlet-Id`, `X-Message-Id`, `X-Agent-Id`, and `Location` headers.

`SqsInlet` rolls back uploaded S3 objects when `SQS` send fails and calls `release_claim` with `WATCH`, `GET`, and `MULTI`/`DEL` so an expired attempt never deletes a newer owner's claim. If `SqsInlet` loses the `SET NX` race, a re-read of `"1"` maps to `InletOutcome::Duplicate` (`202`), while any other value maps to `InletOutcome::Inflight` (`503` with `Retry-After: 1`). Queue saturation maps to `503` with `Retry-After: 5`.

## Envelope validation and normalization rules

`validate_envelope` enforces zod 4 compatible issue ordering, abort semantics, and error text formatted as `<path>: <message>`. Root validation runs a preprocessor before field checks and strips unrecognized top-level keys, while nested objects enforce strict key checks.

```mermaid
flowchart TD
    In["Raw JSON body"] --> Pre{"Removed root keys or model+inference?"}
    Pre -->|"Yes"| E400["400 schema (first Issue detail)"]
    Pre -->|"No"| Req{"Required fields valid (v=1, agentId, interfaceId, messageId, messageText, triage, queuedAt)?"}
    Req -->|"No"| E400
    Req -->|"Yes"| Def["Apply defaults (retries=0, sessionId=default, outlet=sse)"]
    Def --> Sid{"sessionId non-blank and <= 256 UTF-16 units?"}
    Sid -->|"No"| E400
    Sid -->|"Yes"| Out{"outlet strict keys and valid service slug?"}
    Out -->|"No"| E400
    Out -->|"Yes"| Nest{"Nested strict objects valid (model, inference, openrouter_provider, search, fetch, generation, mcp, ambient)?"}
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

Root removed keys rejected with pointed `400` messages are `bundle`, `provider`, `persona`, `context`, `conversationId`, `outletId`, `PreferredOutlet`, `preferredOutlet`, and `replyTo`. Legacy `model` cannot be combined with `inference`. Nested preprocessors also reject `providers`, `quantization`, and `allowFallbacks` inside `model`, `maxRounds` inside `search`/`fetch`/`generation`/`mcp`, and operator-only `tokenEnv`/`auth` keys on inline MCP servers.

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
| OAuth | `/.well-known/oauth-authorization-server` | `GET` | `200` | Advertises S256 PKCE, device, and refresh grants. |
| OAuth | `/.well-known/oauth-protected-resource` | `GET` | `200` | RFC 9728 metadata served by both `Auth` and MCP server. |
| OAuth | `/.well-known/jwks.json` | `GET` | `200` | Public Ed25519 OKP keys (`max-age=300`). |
| OAuth | `/oauth/authorize` | `GET`, `POST` | `302`, `400`, `401`, `500` | Bad `client_id` or `redirect_uri` returns `400` directly. |
| OAuth | `/oauth/token` | `POST` | `200`, `400`, `500`, `503` | `503` if replay family revocation fails. |
| OAuth | `/oauth/device_authorization` | `POST` | `200`, `400`, `500` | Returns `device_code` and `user_code`. |
| OAuth | `/oauth/device` | `GET` | `200` | Returns session status and `verify_endpoint`. |
| OAuth | `/oauth/device`, `/oauth/device/verify` | `POST` | `200`, `400`, `401`, `404`, `500` | Requires BFF session, Origin, and CSRF token. |
| OAuth | `/oauth/revoke` | `POST` | `200`, `400`, `500` | Revokes refresh token family when client matches. |
| OAuth | `/oauth/session` | `GET` | `200`, `401` | Reports BFF session metadata without `actor`. |
| OAuth | `/oauth/logout` | `POST` | `200`, `401`, `503` | Clears session cookies; `503` if delete fails. |
| Intake | `/healthz` | `GET` | `200` | Liveness probe without auth. |
| Intake | `/readyz` | `GET` | `200`, `503` | Pings Redis when configured. |
| Intake | `/v1/agents` | `POST` | `201`, `400`, `401`, `403`, `408`, `413`, `503` | Scope `agents:write`; body cap 4096 bytes. |
| Intake | `/v1/outlets` | `POST` | `201`, `400`, `401`, `403`, `408`, `413`, `503` | Scope `outlets:write`; body cap 4096 bytes. |
| Intake | `/v1/outlets/{id}/events` | `GET` | `200`, `400`, `401`, `403`, `408`, `503` | Scope `outlets:read`; SSE replay via `Last-Event-ID`. |
| Intake | `/v1/tasks/{agentId}` | `GET` | `200`, `401`, `403`, `404`, `408`, `503` | Scope `tasks:read`; `404` on malformed path. |
| Intake | `/v1/envelopes/{messageId}/steering` | `POST` | `202`, `400`, `401`, `403`, `404`, `408`, `409`, `413`, `503` | Scope `steering:write`; `409` on settled or overflow. |
| Intake | `/v1/envelopes` | `POST` | `200`, `202`, `400`, `401`, `403`, `406`, `408`, `413`, `503` | Scope `envelopes:write`; `200` for inline SSE. |
| Intake | `/v1/prompts` | `POST` | `200`, `202`, `400`, `401`, `403`, `406`, `408`, `413`, `503` | Normalizes `PromptSubmission` into v1 `Envelope`. |
| Intake | Unmatched route or method | Any | `404`, `408`, `503` | Returns `Connection: close` before auth. |
| MCP | `/healthz` | `GET` | `200` | Liveness probe without auth. |
| MCP | `/readyz` | `GET` | `200`, `503` | Pings Redis when configured. |
| MCP | `/mcp` | `POST` | `200`, `202`, `400`, `401`, `403`, `404`, `503` | `202` for notifications; `404` for unknown session. |
| MCP | `/mcp` | `GET` | `200`, `400`, `401`, `403`, `404` | Requires `Mcp-Session-Id`; streams session SSE. |
| MCP | `/mcp` | `DELETE` | `204`, `400`, `401`, `403`, `404` | Removes owner-bound session. |
| MCP | `/v1/outlets/{outlet_id}/events` | `GET` | `200`, `400`, `401`, `403`, `503` | Scope `outlets:read`; SSE replay via `Last-Event-ID`. |
| MCP | `/v1/agents/{agent_id}/events` | `GET` | `200`, `401`, `403`, `503` | Requires `outlets:read` and `outlets:write`. |

## Discrepancies noted between assumptions and source

- `Door::router` applies draining `503` middleware before routing, auth, and body reading.
- `validate_envelope` executes before `OutletCatalog::validate` and the `406` check.
- `Access::admit` (ownership and SSE `outletId` resolution) executes after `406`, `actor`, `queuedAt`, and inference checks, before `Inlet::push`.
- Inline SSE responses on `POST /v1/envelopes` and `POST /v1/prompts` return `200`, not `202`.
- Missing `actor` scope on `actor` or `mcp.servers.*.actor` returns `400` (`schema`), not `403`.
- `tessera-mcp-server` always constructs an `sse` outlet envelope in `send_message` and never runs `OutletCatalog::validate` or returns `406`.
- `tessera-mcp-server` accepts Bearer JWTs via `JwtVerifier` only and does not accept BFF session cookies.

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| Auth facade and config | `crates/tessera-auth/src/lib.rs`, `crates/tessera-auth/src/config.rs` | `Auth`, `Principal`, `AuthConfig`, `OAuthClientConfig`, `SigningKeyConfig`, `GrantType`, `PUBLIC_SCOPES`, `DEFAULT_SCOPES`, `ACTOR_SCOPE`, `DEFAULT_AUTH_TABLE` |
| OAuth 2.1 authorization server | `crates/tessera-auth/src/oauth.rs`, `crates/tessera-auth/src/store.rs` | `AuthCore`, `oauth_router`, `AuthStore`, `ensure_auth_table`, `ConsumeAuthCodeOutcome`, `ApproveDeviceOutcome`, `PollDeviceOutcome`, `RotateRefreshOutcome`, `DeviceStatus` |
| Keys, verifier, and sessions | `crates/tessera-auth/src/keys.rs`, `crates/tessera-auth/src/verifier.rs`, `crates/tessera-auth/src/session.rs` | `KeyRing`, `TokenSpec`, `JwtVerifier`, `www_authenticate_header`, `protected_resource_metadata_router`, `authenticate_bff_with_csrf`, `authenticate_browser_navigation`, `validate_request_origin`, `BFF_CLIENT_ID`, `CSRF_HEADER_NAME` |
| Passwordless identity | `crates/tessera-auth/src/identity.rs`, `crates/tessera-auth/src/identity/otp.rs`, `crates/tessera-auth/src/identity/passkey.rs`, `crates/tessera-auth/src/identity/routes.rs`, `crates/tessera-auth/src/identity/store.rs` | `Identity`, `IdentityError`, `start_otp`, `verify_otp`, `OTP_EMAIL_MAX_REQUESTS`, `OTP_MAX_ATTEMPTS`, `build_webauthn`, `start_register`, `finish_register`, `start_login`, `finish_login`, `build_router`, `IdentityStore`, `SaveCredentialOutcome` |
| HTTP intake door and config | `crates/tessera-http/src/config.rs`, `crates/tessera-http/src/intake/mod.rs` | `HttpArgs`, `HttpConfig`, `IntakeConfig`, `InferenceAdmission`, `Door`, `ENVELOPES_PATH`, `PROMPTS_PATH`, `TASKS_PREFIX`, `QUEUED_AT_MAX_SKEW_MS`, `INTAKE_REQUEST_TIMEOUT`, `INTAKE_SHUTDOWN_TIMEOUT`, `serve` |
| Intake access, ownership, inlet, outlets | `crates/tessera-http/src/intake/access.rs`, `crates/tessera-http/src/intake/ownership.rs`, `crates/tessera-http/src/intake/inlet.rs`, `crates/tessera-http/src/intake/outlets.rs` | `Access`, `Owners`, `Inlet`, `InletKnobs`, `InletOutcome`, `Push`, `SqsInlet`, `CLAIM_LEASE_SECONDS`, `release_claim`, `build_sse_response` |
| Inbound MCP server | `crates/tessera-mcp-server/src/server.rs`, `crates/tessera-mcp-server/src/session.rs` | `McpServerDeps`, `SUPPORTED_MCP_VERSIONS`, `build_router`, `McpSession`, `SessionRegistry`, `SessionFrame`, `SessionForbidden` |
| Envelope schema and attachments | `crates/tessera-core/src/envelope/mod.rs`, `crates/tessera-core/src/envelope/schema.rs`, `crates/tessera-core/src/envelope/attachments.rs` | `Envelope`, `validate_envelope`, `DEFAULT_SESSION_ID`, `AGENT_ID_MAX`, `SESSION_ID_MAX`, `Schema`, `Keys`, `Issue`, `canonical_numbers`, `EnvelopeAttachment`, `ATTACHMENT_MAX_COUNT`, `ATTACHMENT_TEXT_MAX_RAW_BYTES`, `ATTACHMENT_MAX_RAW_BYTES`, `ATTACHMENT_MAX_TOTAL_RAW_BYTES`, `is_canonical_base64`, `sniff_magic_mime`, `decode_utf8_attachment` |
| Outlet catalog and SSE validation | `crates/tessera-core/src/outlet/catalog.rs`, `crates/tessera-core/src/outlet/sse.rs` | `OutletCatalog`, `OutletCatalogEntry`, `SseService`, `validate_sse_target` |
| Claim-check bounds | `crates/tessera-queue/src/claim_check.rs` | `SQS_INLINE_BYTES`, `CLAIM_CHECK_MAX_BODY_BYTES`, `ClaimCheckPointer`, `ClaimCheckStore`, `claim_check_key` |
| Contract tests | `crates/tessera-auth/tests/oauth_flows.rs`, `crates/tessera-http/tests/default_sse_intake.rs`, `crates/tessera/tests/intake_door.rs`, `crates/tessera/tests/envelope.rs`, `crates/tessera/tests/attachments.rs` | `test_auth`, `test_token`, `OutletCatalog`, `validate_envelope`, `InletOutcome`, `summarize_attachments` |
