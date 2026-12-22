# Local development environment

Run the full Tessera stack locally (Redis, LocalStack provisioned via OpenTofu, Mailpit, `tessera http`, `tessera mcp`, `tessera worker`, and the `web/` frontend) against a real LLM provider.

## Prerequisites

- **Rust** `1.98+` (`rustup` toolchain)
- **Docker** with Compose v2 (`docker compose`)
- **Node.js** `24+` (runs doc guards natively and builds `web/`)
- **Python 3** and **`openssl`** (used by local setup scripts)
- **OpenTofu** `1.9+` (optional; `scripts/local/setup-localstack.sh` falls back automatically to `ghcr.io/opentofu/opentofu:1.11` in Docker when `tofu` is not on `PATH`)

## Quick start

### 1. Configure `.env`

Copy [`.env.example`](../.env.example) to `.env` and set an LLM API key:

```sh
cp .env.example .env
```

Set either:

- `ISOQUANT_API_KEY` (preferred default; selects `deepseek-v4.1-flash` with `effort: "low"`)
- `OPENROUTER_API_KEY` (fallback when `ISOQUANT_API_KEY` is unset)

All binaries (`tessera`, `tessera-http`, `tessera-mcp-server`, `tessera-worker`, `tessera-spike`) auto-load `.env` without overriding explicit process environment variables or CLI flags. Never commit `.env`.

### 2. Start backing services

```sh
docker compose up -d --wait
```

Services bound to loopback only:

| Service | Host address | Purpose |
| --- | --- | --- |
| `redis` | `127.0.0.1:16382` (db `24`) | SSE streams, seen marks, steering, tasks (db `25` is used by integration tests) |
| `localstack` | `127.0.0.1:14566` | Emulated AWS `sqs`, `s3`, `dynamodb`, `iam`, `sts`, `kms` (`PERSISTENCE: "0"`) |
| `mailpit` | `http://127.0.0.1:8025` (UI), `127.0.0.1:11025` (SMTP) | Captures local OTP sign-in emails |
| `mail-bridge` | `127.0.0.1:8026` | HTTP-to-SMTP bridge used by `tessera http` for OTP delivery |

### 3. Bootstrap hooks and LocalStack resources

```sh
./scripts/local/setup.sh
```

This idempotent script does two things:

1. Configures `core.hooksPath` to `.githooks`.
2. Runs [`scripts/local/setup-localstack.sh`](../scripts/local/setup-localstack.sh) to apply [`infra/opentofu/`](../infra/opentofu/README.md) against LocalStack (`enable_kms_signing = true`). It creates the SQS envelope queue plus DLQ (`maxReceiveCount = 9`), the S3 claim-check bucket, the DynamoDB `tessera-auth` table (with `sub-pk-index` GSI and `expires_at` TTL), the DynamoDB `tessera-context` table (with `expires_at` TTL), the P-256 (`ECC_NIST_P256`) KMS signing key alias `alias/tessera-auth-signing`, and least-privilege IAM policies (`tessera-http`, `tessera-mcp`, `tessera-worker`). State and provider cache live under gitignored `.local/opentofu/`.

OAuth client definitions live in the checked-in non-secret [`config/auth.json`](../config/auth.json) (registering `tessera-local-cli`, `tessera-mcp-client`, and the public PKCE `tessera-web` client). Scalar and secret settings (`PUBLIC_HTTP_ORIGIN`, `PUBLIC_RP_ID`, `OAUTH_ISSUER_URL`, `OAUTH_AUDIENCE`, `AUTH_TABLE_NAME`, `MAIL_URL`, `MAIL_TOKEN`, `COOKIE_SECRET`, `KMS_SIGNING_KEY_ID`, `KMS_SIGNING_KID`) live in `.env` or `tessera http` CLI flags (`flag > env > JSON > default`). See [`config/auth.example.json`](../config/auth.example.json) for all available JSON fields.

### 4. Install frontend dependencies (first time only)

```sh
cd web && npm install && cd ..
```

### 5. Start the 3-service stack and web UI

```sh
./scripts/local/dev-stack.sh
```

To run only the three backend services without Vite:

```sh
./scripts/local/dev-stack.sh --no-web
# or
DEV_SKIP_WEB=1 ./scripts/local/dev-stack.sh
```

`dev-stack.sh` builds `target/debug/tessera` if missing, exports local defaults for `config/auth.json` and the `tessera http` env overrides (including `KMS_ENDPOINT_URL`, `KMS_SIGNING_KEY_ID`, `MAIL_TOKEN`, and `COOKIE_SECRET`), verifies LocalStack and Redis are reachable, and starts:

| Process | Address | Role |
| --- | --- | --- |
| `tessera http` | `http://localhost:18090` | OAuth 2.1 / OIDC identity, discovery, JWKS, BFF sessions |
| `tessera mcp` | `http://localhost:18091` | Protected MCP server, workspace API, canonical SSE gateway |
| `tessera worker` | `http://127.0.0.1:18092` (health) | SQS Drain loop, LLM generation, tool execution, compaction |
| `web/` (Vite) | `http://localhost:5173` | React workspace frontend |

Press `Ctrl-C` to stop all child processes started by `dev-stack.sh`.

### 6. Sign in locally

1. Open `http://localhost:5173`.
2. Enter any email address to request an OTP sign-in code.
3. Open Mailpit at `http://localhost:8025` to read the 6-digit verification code.
4. Complete sign-in (and optional passkey enrollment). Active refresh-token families and browser sessions can be inspected and revoked from the Profile modal.

## Running individual services manually

Each service can run on its own with `.env` loaded automatically:

```sh
cargo run --bin tessera -- http
cargo run --bin tessera -- mcp
cargo run --bin tessera -- worker
```

Useful environment overrides (see [configuration.md](configuration.md) for the full reference):

- `TESSERA_ENV_FILE=/path/to/file.env` loads an alternate env file.
- `TESSERA_NO_DOTENV=1` disables `.env` auto-loading.
- `RUST_LOG` controls log level (default `info`). A quiet debug preset is commented in [`.env.example`](../.env.example).
- `LOG_FORMAT` accepts `text` or `json`.

## Running tests and checks locally

Run the applicable checks before committing or pushing:

```sh
# Hermetic Rust tests (no Docker services required)
cargo test --workspace

# Full integration suite with isolated ephemeral Redis (db 25) and LocalStack containers
./scripts/local/test-it.sh

# Targeted tessera-auth tests (KMS mock, byte-identical parity, and live LocalStack DynamoDB)
TEST_DYNAMODB_ENDPOINT_URL=http://127.0.0.1:14566 \
  cargo test -p tessera-auth --features it-dynamodb,test-support

# Web frontend checks
cd web && npm run typecheck && npm test && npm run build && npm run test:e2e

# Formatting and all 7 native Node doc guards
./.githooks/pre-commit
```

## Local signing and AWS KMS

LocalStack `4.14.0` supports AWS KMS `ECC_NIST_P256` keys and `ECDSA_SHA_256` (`ES256`) signing. [`infra/opentofu/environments/localstack.tfvars`](../infra/opentofu/environments/localstack.tfvars) sets `enable_kms_signing = true`, so local development uses the same KMS signing path as production (`KMS_SIGNING_KEY_ID=alias/tessera-auth-signing`, `KMS_SIGNING_KID=local-kms-1`, and `KMS_ENDPOINT_URL=http://127.0.0.1:14566`).

In AWS deployments, keep `enable_kms_signing = true` in OpenTofu and set `KMS_SIGNING_KEY_ID` / `KMS_SIGNING_KID` (or `signingKeys[].kmsKeyId` in JSON for additional verify-only keys during rotation). Both local PEM and KMS paths produce compatible `ES256` JWTs and `/.well-known/jwks.json` output. See [`infra/opentofu/README.md`](../infra/opentofu/README.md) and [`crates/tessera-auth/README.md`](../crates/tessera-auth/README.md) for details.

## Stopping, resetting, and troubleshooting

- **Stop app processes:** press `Ctrl-C` in the terminal running `dev-stack.sh`.
- **Restart backing services:** because LocalStack runs with `PERSISTENCE: "0"`, queues, buckets, tables, and IAM policies reset whenever the container is recreated. After `docker compose down && docker compose up -d --wait`, re-run `./scripts/local/setup-localstack.sh` (or `./scripts/local/setup.sh`).
- **Full clean reset:** wipes Redis data and OpenTofu state:

  ```sh
  docker compose down -v
  rm -rf .local/opentofu
  ```

- **Mail bridge token:** [`docker/mail_bridge.py`](../docker/mail_bridge.py) reads `MAIL_TOKEN` from its environment (configured via `docker-compose.yml` from `.env`). Restart `mail-bridge` (`docker compose up -d mail-bridge`) after changing `MAIL_TOKEN`.
- **OpenTofu state drift against a wiped LocalStack:** if OpenTofu errors because LocalStack restarted with empty state, remove `.local/opentofu/localstack.tfstate` and re-run `./scripts/local/setup-localstack.sh`.
- **Missing API key error in `dev-stack.sh`:** ensure `ISOQUANT_API_KEY` or `OPENROUTER_API_KEY` is set in `.env` (or exported in your shell).
