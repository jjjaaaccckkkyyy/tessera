# Auth configuration files

- **`auth.json`** — Checked-in non-secret default loaded by `tessera http` (`--auth-config-file` / `AUTH_CONFIG_FILE`, default `config/auth.json`). Contains only the public OAuth `clients` list.
- **`auth.example.json`** — Full valid JSON example showing every `AuthConfig` field (including TTLs, cookie names, and optional `signingKeys` for AWS KMS or verify-only P-256 rotation).

Supply scalar and secret fields via `.env` or `tessera http` CLI flags (precedence: **flag > env > JSON > default**):

| JSON field | Env var | CLI flag |
| --- | --- | --- |
| `origin` | `PUBLIC_HTTP_ORIGIN` | `--public-http-origin` |
| `rpId` | `PUBLIC_RP_ID` | `--public-rp-id` |
| `issuer` | `OAUTH_ISSUER_URL` | `--oauth-issuer-url` |
| `audience` | `OAUTH_AUDIENCE` | `--oauth-audience` |
| `table` | `AUTH_TABLE_NAME` | `--auth-table-name` |
| `mailUrl` | `MAIL_URL` | `--mail-url` |
| `mailToken` | `MAIL_TOKEN` | `--mail-token` |
| `cookieSecret` | `COOKIE_SECRET` | `--cookie-secret` |
| `signingKeys[]` (active KMS entry) | `KMS_SIGNING_KEY_ID`, `KMS_SIGNING_KID` | `--kms-signing-key-id`, `--kms-signing-kid` |

Keep `signingKeys` in JSON only when you need additional verify-only keys during rotation (or a local P-256 `privateKeyPem` in isolated tests). Never commit real secrets to `auth.json`.
