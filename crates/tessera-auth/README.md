# `tessera-auth`

This crate authenticates users and first-party clients. It issues OAuth tokens, OIDC `id_token` JWTs, and browser sessions. The [MCP gateway](../tessera-mcp-server/src/server.rs) verifies Bearer + `X-Id-Token` credentials, checks the required scope, and enforces [generation ownership](../tessera-mcp-server/src/intake/ownership.rs).

## Where to start

- For email codes and passkeys, follow the [identity API](IDENTITY.md) into the [identity routes](./src/identity/routes.rs).
- For grants and token rotation, start with the [OAuth handlers](./src/oauth.rs) and [grant store](./src/store.rs). [Signing keys](./src/keys.rs) and [browser sessions](./src/session.rs) have separate verification paths.
- For outbound credentials used to call remote tools, see [tessera-mcp](../tessera-mcp/README.md).

Run `cargo test -p tessera-auth` for local identity, OAuth, OIDC, and KMS tests (`dev-dependencies` enables `test-support` automatically). Add `--features it-dynamodb` to exercise a [DynamoDB test endpoint](../../README.md#test-tiers).

## Public Rust interface

- `AuthConfig`: Deserializable operator JSON configuration with redacted `Debug` (`mail_token`, `signing_keys[].private_key_pem`, and `cookie_secret` never print; `signing_keys[].kms_key_id` is non-secret and printed).
- `Auth::new(config: AuthConfig, client: aws_sdk_dynamodb::Client) -> anyhow::Result<Self>`: Synchronous boot for bare-key configs against a preprovisioned DynamoDB table.
- `Auth::new_with_kms(config: AuthConfig, client: aws_sdk_dynamodb::Client, kms: aws_sdk_kms::Client) -> anyhow::Result<Self>`: Async boot supporting AWS KMS P-256 (`ES256`) signing keys (`kmsKeyId`) against a preprovisioned DynamoDB table.
- `Auth::memory(config: AuthConfig) -> anyhow::Result<Self>`: Hermetic in-memory backend for bare-key unit and integration tests.
- `Auth::memory_with_kms(config: AuthConfig, kms: aws_sdk_kms::Client) -> anyhow::Result<Self>`: Hermetic in-memory backend with an AWS KMS client for `kmsKeyId` tests.
- `Auth::router(&self) -> axum::Router`: State-resolved Axum router combining OAuth 2.1, discovery, JWKS, BFF session, and `identity::router` routes.
- `Auth::authenticate(&self, headers: &axum::http::HeaderMap) -> Option<Principal>`: Authenticates `Authorization: Bearer <jwt>` statelessly (zero DynamoDB calls) or BFF session cookies with Origin/Referer and double-submit `X-CSRF-Token` validation.
- `JwtVerifier::authenticate_identity(&self, headers: &axum::http::HeaderMap) -> Option<VerifiedIdentity>`: Verifies both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>`, rejecting `typ: "at+jwt"` on `X-Id-Token` and enforcing `id_token.iss == issuer`, `id_token.sub == access_token.sub`, `id_token.aud == access_token.client_id`, and `id_token.agent_id == access_token.sub`.
- `Auth::rotate_signing_key(&self, kid, private_key_pem)`, `Auth::rotate_kms_signing_key(&self, kid, kms_key_id)`, and `Auth::retire_verifying_key(&self, kid)`: Live P-256 (`ES256`) signing key rotation (local PEM or AWS KMS) and verification key retirement.
- `Principal`: `{ sub: String, client_id: String, exp: u64, scopes: Vec<String> }` with `Principal::has_scope(&self, scope: &str) -> bool`.
- `AUTH_SUB_GSI_NAME`: Constant `"sub-pk-index"` naming the GSI used for per-user listing and revocation.
- `ensure_auth_table(client, table_name)`: Test/setup helper provisioning the DynamoDB table with `sub-pk-index` (and idempotently upgrading legacy tables missing the GSI).
- Feature `test-support`: Exports `test_auth() -> Auth`, `test_auth_config() -> AuthConfig`, and `test_token(sub: &str, client_id: &str, scope: &str) -> String`.

## DynamoDB table schema

`Auth::new` expects `config.table` to be preprovisioned with:

- Primary key: `pk` (`S`, String) hash key only (no sort key).
- Global secondary index `sub-pk-index` (`AUTH_SUB_GSI_NAME`): `sub` (`S`, HASH), `pk` (`S`, RANGE), `ProjectionType::All`, `PAY_PER_REQUEST`. Used via `Query` (`sub = :sub AND begins_with(pk, :prefix)`) for per-user refresh-family and BFF session listing and revocation (no table `Scan`).
- TTL attribute: `expires_at` (`N`, Unix epoch seconds). All read paths also enforce `expires_at > now` in code.

Key namespaces in `config.table`:

- `identity#*`: Email verification, user records (including optional `display_name`), passkeys, challenges and throttling. See [the identity API](IDENTITY.md).
- `generation#<sha256>`: Persistent owner bindings for generations (`crates/tessera-mcp-server/src/intake/ownership.rs`). The client ID `bff-session` is reserved for server-managed browser sessions.
- `auth_code#<sha256>`: Single-use PKCE S256 authorization code record (tracks `used` and `family_id` for replay detection).
- `device_code#<sha256>`: Device authorization state machine (`pending`, `approved`, `denied`, `consumed`).
- `user_code#<normalized>`: Single-use normalized user code lookup pointing to `device_code_hash`.
- `refresh_family#<family_id>`: Refresh token family tracking `active_token_hash`, `generation`, `created_at` (defaults to `0` for legacy items), and `revoked`.
- `refresh#<sha256>`: Refresh token lookup pointing to `family_id` and `generation`.
- `session#<sha256>`: Server-side BFF session storing `sub`, `csrf_hash`, and `expires_at`.

## Operator JSON configuration (`AuthConfig`)

Both camelCase and snake_case field names are accepted on deserialization. The checked-in default [`config/auth.json`](../../config/auth.json) contains only the public `clients` list; [`config/auth.example.json`](../../config/auth.example.json) shows all fields. Scalar and secret fields (`origin`, `rpId`, `issuer`, `audience`, `table`, `mailUrl`, `mailToken`, `cookieSecret`, and the active KMS signing key) are normally supplied via `.env` or `tessera http` CLI flags (`flag > env > JSON > default`).

```json
{
  "origin": "https://auth.tessera.example",
  "rpId": "auth.tessera.example",
  "mailUrl": "https://mail.tessera.example/send",
  "mailToken": "redacted-mail-api-token",
  "table": "tessera-auth",
  "issuer": "https://auth.tessera.example",
  "audience": "https://auth.tessera.example",
  "cookieSecret": "at-least-32-bytes-secret-for-csrf-binding",
  "sessionCookieName": "tessera_session",
  "csrfCookieName": "tessera_csrf",
  "accessTokenTtlSecs": 900,
  "idTokenTtlSecs": 900,
  "refreshTokenTtlSecs": 2592000,
  "authCodeTtlSecs": 120,
  "deviceCodeTtlSecs": 600,
  "devicePollIntervalSecs": 5,
  "sessionTtlSecs": 604800,
  "signingKeys": [
    {
      "kid": "key-2026-01",
      "privateKeyPem": "-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----",
      "active": true
    }
  ],
  "clients": [
    {
      "clientId": "tessera-web",
      "name": "Tessera Web",
      "redirectUris": ["https://auth.tessera.example/callback"],
      "allowedGrants": ["authorization_code", "refresh_token"],
      "allowedScopes": [
        "openid",
        "prompts:write",
        "tasks:read",
        "steering:write",
        "outlets:write",
        "outlets:read"
      ]
    },
    {
      "clientId": "tessera-cli",
      "name": "Tessera CLI",
      "redirectUris": ["http://127.0.0.1/callback"],
      "allowedGrants": [
        "authorization_code",
        "urn:ietf:params:oauth:grant-type:device_code",
        "refresh_token"
      ],
      "allowedScopes": [
        "openid",
        "prompts:write",
        "tasks:read",
        "steering:write",
        "actor",
        "outlets:write",
        "outlets:read"
      ]
    }
  ]
}
```

Configuration invariants enforced at boot:

- `origin` must be an HTTPS origin with no path, query or fragment. WebAuthn permits plain HTTP only for `localhost`.
- `issuer` defaults to normalized `origin`; `audience` defaults to `issuer`.
- `signingKeys` must contain at least one P-256 (`ES256`) key (`privateKeyPem` or `kmsKeyId`); an entry cannot set both, and at most one key may set `active: true`. KMS keys use AWS KMS `GetPublicKey` at boot/rotation and `Sign` (`ECDSA_SHA_256`, `RAW`) per token while producing byte-identical JWKS and JWT output (with DER signatures converted to fixed 64-byte IEEE P1363 `r || s`).
- `cookieSecret` is optional; when non-empty, it must be at least 32 bytes.
- `redirectUris` forbid fragments and non-loopback `http://` schemes; RFC 8252 loopback dynamic ports are permitted only when the registered URI uses `127.0.0.1` or `[::1]` without an explicit port.

## Scopes

Public scopes:

- `openid`
- `prompts:write`
- `tasks:read`
- `steering:write`
- `actor` (privileged; never granted by default and never granted to BFF cookie sessions)
- `outlets:write`
- `outlets:read`

Omitting `scope` in authorization requests grants the client's `allowedScopes` excluding `actor`. Obtaining `actor` requires explicit `actor` in both `client.allowedScopes` and the requested `scope` parameter.

## HTTP endpoints

### Discovery and keys

- `GET /.well-known/oauth-authorization-server`: OAuth 2.1 authorization server metadata (`code_challenge_methods_supported: ["S256"]`, `grant_types_supported: ["authorization_code", "refresh_token", "urn:ietf:params:oauth:grant-type:device_code"]`; password and client credentials grants are omitted and rejected).
- `GET /.well-known/oauth-protected-resource`: Protected resource metadata pointing to `issuer`.
- `GET /.well-known/jwks.json`: P-256 (`EC` / `P-256` / `ES256`) public key set for active and non-retired verification keys.

### Authorization code + PKCE S256

1. Browser initiates `GET /oauth/authorize` (or CSRF-protected `POST /oauth/authorize`) with `response_type=code`, `client_id`, registered `redirect_uri`, `code_challenge`, and `code_challenge_method=S256`.
2. Unauthenticated `GET` returns `401` JSON (`login_required`) or `302` to `<origin>/login?next=...` when `Accept` includes `text/html`.
3. Authenticated first-party requests issue a single-use authorization code (`auth_code#<sha256>`) and redirect `302` to `redirect_uri?code=...&state=...` with `Cache-Control: no-store` and `Referrer-Policy: no-referrer`.
4. Client exchanges `POST /oauth/token` (`application/x-www-form-urlencoded`) with `grant_type=authorization_code`, `code`, `redirect_uri`, `client_id`, and `code_verifier`. Replaying a used code returns `invalid_grant` and revokes the associated refresh token family.

### Device authorization grant (RFC 8628)

1. Device calls `POST /oauth/device_authorization` with `client_id` and optional `scope`, receiving `device_code`, `user_code`, `verification_uri`, `verification_uri_complete`, `expires_in`, and `interval`.
2. Device polls `POST /oauth/token` with `grant_type=urn:ietf:params:oauth:grant-type:device_code`, `device_code`, and `client_id`. Unapproved polls return `authorization_pending`, or `slow_down` when polling faster than `interval`.
3. Authenticated user visits `GET /oauth/device` and submits `POST /oauth/device/verify` (or `POST /oauth/device`) with `user_code` and optional `approve` (`true`/`false`), authenticated by BFF session cookie + `Origin` + `X-CSRF-Token`.
4. Once approved, the next poll atomically consumes the device code and returns an `ES256` `access_token` and `refresh_token`. Denied requests return `access_denied`.

### Refresh rotation and revocation

- `POST /oauth/token` with `grant_type=refresh_token` validates `client_id` and optional narrowed `scope`, rotates the refresh token in place (`generation + 1`), and issues a new `ES256` JWT `access_token` and `refresh_token`.
- Presenting any previously rotated-out refresh token revokes the entire `refresh_family#<family_id>` so even the latest token stops working (`invalid_grant`).
- `POST /oauth/revoke` (`token`, `client_id`) revokes the token's family.
- `grant_type=password` and `grant_type=client_credentials` are rejected with `400 unsupported_grant_type`.
- `PATCH /identity/profile` updates the authenticated user's persisted `displayName`, surfaced as `agent_name` in subsequent OIDC `id_token` JWTs.

### OIDC `id_token` and dual-token verification

- When `openid` is granted, `POST /oauth/token` also issues a short-lived `ES256` `id_token` (`typ: "JWT"`, TTL configured by `idTokenTtlSecs` / `id_token_ttl_secs`, default `900` seconds) carrying `agent_id` (`sub`) and optional `agent_name` (`display_name`).
- `JwtVerifier::authenticate_identity` verifies both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>`, rejecting `typ: "at+jwt"` on `X-Id-Token` to prevent token confusion, and enforcing `id_token.iss == issuer`, `id_token.sub == access_token.sub`, `id_token.aud == access_token.client_id`, `id_token.agent_id == access_token.sub`, `now < exp`, and `nbf <= now`.

### BFF cookie sessions

- Verified users receive two `Set-Cookie` headers from the `SessionIssuer`: an `HttpOnly; SameSite=Lax; Path=/` session cookie (`Secure` on `https://` origins) and a readable `SameSite=Lax; Path=/` CSRF cookie bound to the server-side session's `csrf_hash`.
- `Auth::authenticate` verifies `Origin` (or `Referer` origin when `Origin` is absent, rejecting `Sec-Fetch-Site: cross-site` or `same-site`), constant-time equality between the CSRF cookie and `X-CSRF-Token`, and constant-time equality against the server-side session binding.
- `GET /oauth/session` returns current session state (`401` when unauthenticated).
- `GET /oauth/sessions` (`Cache-Control: no-store`) accepts either a Bearer JWT or a BFF session cookie and returns `{ sub, refreshFamilies: [{ familyId, clientId, scopes, generation, createdAt, expiresAt }], activeBrowserSessions }`. Token hashes and CSRF bindings are never exposed.
- `DELETE /oauth/sessions/{family_id}` requires either a Bearer JWT or a BFF session cookie with valid `Origin` + `X-CSRF-Token`. Revokes the caller's refresh token family idempotently (`200 { revoked: true, familyId }`), or returns `404 not_found` when missing or owned by another user.
- `POST /oauth/sessions/revoke-all` requires either a Bearer JWT or a BFF session cookie with valid `Origin` + `X-CSRF-Token`. Revokes all active refresh token families and deletes all active browser sessions for the caller (`200 { revokedFamilies, revokedBrowserSessions }`). When authenticated via BFF cookie, the current session is also explicitly deleted and both cookies are cleared.
- `POST /oauth/logout` requires valid BFF Origin + CSRF headers, deletes the server-side session, and expires both cookies.

### Stateless JWT verification

- `Auth::authenticate` verifies `Authorization: Bearer <jwt>` completely in memory without hitting DynamoDB.
- Enforces `alg == "ES256"`, `typ` (`at+jwt` or `JWT` if present), pinned `kid` lookup in the JWKS keyring, strict P-256 ECDSA signature verification, pinned `iss`, pinned `aud`, `now < exp`, and `nbf <= now` if present.
