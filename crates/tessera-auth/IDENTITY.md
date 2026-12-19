# First-party passwordless and passkey identity

`crates/tessera-auth/src/identity.rs` implements passwordless email OTP registration/login and WebAuthn passkey enrollment/assertion backed by DynamoDB or an in-memory store. No passwords exist anywhere in the flow.

## Module contract

- `Identity::new(origin, rp_id, mail_url, mail_token, client, table) -> anyhow::Result<Self>` builds a synchronous handle. Passing `client: None` selects the hermetic in-memory store; passing `Some(client)` selects DynamoDB.
- `origin` must be an `https` origin (or `http://localhost[:port]` for local development) with no path, query, fragment, or userinfo. `rp_id` must be an effective domain of `origin`.
- `mail_url` must be `https` (loopback `http` allowed for local tests), and `mail_token` must be non-empty.
- `router(identity, session)` mounts the six `POST` identity routes and invokes `session(sub).await` to attach login cookies on verified OTP and passkey assertions.

## Endpoints and payloads

All request bodies reject unknown JSON fields (`400 Bad Request` with `{"error": "invalid_request", "message": "..."}`).

### `POST /identity/otp/start`

Starts email OTP registration or login with anti-enumeration. Returns the same `200 OK` shape for registered and unregistered addresses.

Request:

```json
{
  "email": "alice@example.com"
}
```

Response (`200 OK`):

```json
{
  "challengeId": "base64url-token",
  "expiresInSeconds": 600
}
```

Errors:

- `400 Bad Request` (`invalid_email`): malformed, empty, or over-254-byte email.
- `429 Too Many Requests` (`too_many_requests`, plus `Retry-After` header): exceeded 3 OTP requests per 300 seconds for the normalized email.
- `502 Bad Gateway` (`mail_delivery_failed`): authenticated mail sender request failed or returned non-2xx.

Outbound mail request (`POST <mail_url>` with `Authorization: Bearer <mail_token>`, redirects disabled, 10s timeout):

```json
{
  "to": "alice@example.com",
  "subject": "Your Tessera verification code",
  "text": "Your verification code is 123456. It expires in 10 minutes.",
  "code": "123456",
  "expiresInSeconds": 600
}
```

### `POST /identity/otp/verify`

Verifies a single-use OTP challenge, creates or loads the user by normalized email, invokes `session(sub).await` to attach login `Set-Cookie` headers, and returns a single-use `enrollmentToken` for optional passkey enrollment.

Request:

```json
{
  "challengeId": "base64url-token",
  "code": "123456"
}
```

Response (`200 OK`, plus `session(sub)` headers):

```json
{
  "sub": "550e8400-e29b-41d4-a716-446655440000",
  "email": "alice@example.com",
  "enrollmentToken": "base64url-token",
  "enrollmentExpiresInSeconds": 600
}
```

Errors:

- `400 Bad Request` (`invalid_challenge_id` or `invalid_code`): missing or oversized field.
- `401 Unauthorized` (`invalid_or_expired_challenge`): unknown, expired, consumed, wrong-code, or locked-out (5 failed attempts) challenge. Identical error code prevents challenge probing.

### `POST /identity/passkey/register/start`

Starts WebAuthn passkey registration bound to a fresh, unconsumed `enrollmentToken` issued by `POST /identity/otp/verify`. Excludes the user's existing credential IDs.

Request:

```json
{
  "enrollmentToken": "base64url-token",
  "displayName": "Alice"
}
```

`displayName` is optional and defaults to the email local part.

Response (`200 OK`):

```json
{
  "challengeId": "base64url-token",
  "options": {
    "publicKey": {
      "rp": { "name": "Tessera", "id": "example.com" },
      "user": { "id": "...", "name": "alice@example.com", "displayName": "Alice" },
      "challenge": "...",
      "pubKeyCredParams": []
    }
  }
}
```

Errors:

- `400 Bad Request` (`invalid_enrollment_token`)
- `401 Unauthorized` (`invalid_or_expired_enrollment`)
- `409 Conflict` (`passkey_limit_reached`): user already holds 32 passkeys.

### `POST /identity/passkey/register/finish`

Consumes the single-use registration challenge, verifies the WebAuthn attestation (`clientDataJSON.origin`, `rpIdHash`, challenge, user verification), consumes `enrollmentToken`, and commits the globally unique credential atomically.

Request:

```json
{
  "challengeId": "base64url-token",
  "credential": {
    "id": "...",
    "rawId": "...",
    "type": "public-key",
    "response": {
      "attestationObject": "...",
      "clientDataJSON": "...",
      "transports": ["internal"]
    },
    "clientExtensionResults": {}
  }
}
```

Response (`201 Created`):

```json
{
  "sub": "550e8400-e29b-41d4-a716-446655440000",
  "email": "alice@example.com",
  "credentialId": "base64url-credential-id"
}
```

Errors:

- `400 Bad Request` (`invalid_challenge_id`)
- `401 Unauthorized` (`invalid_or_expired_challenge`, `registration_verification_failed`, or `invalid_or_expired_enrollment`)
- `409 Conflict` (`credential_already_registered`): credential ID already exists on any account.

### `POST /identity/passkey/login/start`

Starts WebAuthn passkey assertion for an email address. When the email has no account or no passkeys, returns a structurally identical decoy challenge containing one deterministic synthetic `allowCredentials` entry to prevent user enumeration.

Request:

```json
{
  "email": "alice@example.com"
}
```

Response (`200 OK`):

```json
{
  "challengeId": "base64url-token",
  "options": {
    "publicKey": {
      "challenge": "...",
      "rpId": "example.com",
      "allowCredentials": [
        { "type": "public-key", "id": "..." }
      ],
      "userVerification": "required"
    }
  }
}
```

Errors:

- `400 Bad Request` (`invalid_email`)
- `429 Too Many Requests` (`too_many_requests`, plus `Retry-After` header): exceeded 20 requests per 300 seconds for the normalized email.

### `POST /identity/passkey/login/finish`

Atomically consumes the single-use authentication challenge before verification, verifies the WebAuthn assertion (`clientDataJSON.origin`, `rpIdHash`, challenge, signature, user verification, and signature counter monotonicity), persists counter updates if needed, and invokes `session(sub).await` to attach login `Set-Cookie` headers.

Request:

```json
{
  "challengeId": "base64url-token",
  "credential": {
    "id": "...",
    "rawId": "...",
    "type": "public-key",
    "response": {
      "authenticatorData": "...",
      "clientDataJSON": "...",
      "signature": "..."
    },
    "clientExtensionResults": {}
  }
}
```

Response (`200 OK`, plus `session(sub)` headers):

```json
{
  "sub": "550e8400-e29b-41d4-a716-446655440000",
  "email": "alice@example.com"
}
```

Errors:

- `400 Bad Request` (`invalid_challenge_id`)
- `401 Unauthorized` (`invalid_or_expired_challenge` or `authentication_failed`)

## DynamoDB single-key schema

All records live in a single table whose sole key is partition key `pk` (String), prefixed with `identity#`. Ephemeral records carry a numeric `expires_at` (Unix epoch seconds) attribute for DynamoDB TTL, and every read and conditional update also enforces `expires_at > now`.

| Key pattern | Purpose | TTL (`expires_at`) | Uniqueness / atomicity |
| --- | --- | --- | --- |
| `identity#user#<sub>` | User profile and `credIds` list | None | `attribute_not_exists(pk)` in user creation transaction |
| `identity#email#<email>` | Unique email-to-`sub` index | None | `attribute_not_exists(pk)` in `TransactWriteItems` |
| `identity#otp#<challengeId>` | Hashed single-use OTP challenge | `now + 600` | Conditional `consumed = :false`, `codeHash`, `attempts < 5`, `expires_at > :now` |
| `identity#enroll#<tokenHash>` | Fresh OTP passkey enrollment grant | `now + 600` | Consumed atomically inside passkey commit `TransactWriteItems` |
| `identity#pkreg#<challengeId>` | Serialized `PasskeyRegistration` state | `now + 300` | Conditional `consumed = :false` consumed before verification |
| `identity#pkauth#<challengeId>` | Serialized `PasskeyAuthentication` or decoy state | `now + 300` | Conditional `consumed = :false` consumed before verification |
| `identity#cred#<credId>` | Serialized `Passkey` and `counter` | None | `attribute_not_exists(pk)` in commit transaction; monotonic `#counter <= :new_counter` on update |
| `identity#throttle#<scope>#<key>` | Fixed-window rate limiter | `now + 300` | Conditional `count < :max` increment or expired-window reset |
