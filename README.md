# Tessera

Rust port of the HelloMinds daemon agent. System architecture lives in [ARCHITECTURE.md](ARCHITECTURE.md); vocabulary in `GLOSSARY.md`; decisions in `docs/adr/`.

## Pinned rig version

Generation runs on **rig 0.46.0**, pinned exactly (`rig-core = "=0.46.0"` with feature `reqwest`, plus `rig-agent = "=0.46.0"` for `AgentRun`) in the workspace `Cargo.toml`. rig is pre-1.0, so upgrade every rig crate (`rig-core`, `rig-agent`, and later `rig-rmcp`) together, in one change. ADR-0003 confines all rig imports to `crates/tessera-llm/src/`; both Cargo's crate graph and `crates/tessera/tests/rig_isolation.rs` fail the build if any other crate imports rig or rmcp.

## Workspace guide

For the agent loop, start in [the LLM runner](crates/tessera-llm/src/runner.rs). It drives Rig's `AgentRun` for one inference leg. [Generation policies](crates/tessera-generation/src/policies.rs) decide which tools can run and when to apply steering or compact the transcript. The [worker responder](crates/tessera-worker/src/drain/responder/mod.rs) selects routes and handles fallback between legs.

| Crate | Where to make a change |
| --- | --- |
| [tessera](crates/tessera/README.md) | Unified CLI dispatcher (`tessera http`, `tessera mcp`, `tessera worker`), `tessera-spike`, and integration tests |
| [tessera-auth](crates/tessera-auth/README.md) | Email codes, passkeys, OAuth grants, browser sessions and token verification |
| [tessera-core](crates/tessera-core/README.md) | Envelope validation, shared tool contracts, key names and Outlet delivery |
| [tessera-queue](crates/tessera-queue/README.md) | SQS operations, visibility extensions and S3 claim checks |
| [tessera-store](crates/tessera-store/README.md) | DynamoDB Agent context and Redis generation state |
| [tessera-generation](crates/tessera-generation/README.md) | Prompts, inference settings, tool admission, plans, steering and inline compaction |
| [tessera-llm](crates/tessera-llm/README.md) | Agent loop, transcript, Rig integration, OpenRouter and Isoquant |
| [tessera-tools](crates/tessera-tools/README.md) | Built-in web search, guarded fetch, content extraction and result limits |
| [tessera-mcp](crates/tessera-mcp/README.md) | Remote tool discovery, outbound authentication and MCP calls |
| [tessera-transport](crates/tessera-transport/README.md) | Outlet registration, event retention, deduplication and replay |
| [tessera-observability](crates/tessera-observability/README.md) | OpenTelemetry traces, Langfuse export and masking |
| `xtask/` | Local workspace task runner (`cargo xtask setup`, `setup-localstack`, `dev`, `test-it`) |
| `web/` | Grok Bot–style workspace frontend over `tessera http` and `tessera mcp` ([ADR-0014](docs/adr/0014-grokbot-workspace-and-web-frontend.md); no voice-to-voice) |

[Cargo.toml](Cargo.toml) lists workspace members and shared dependency versions. Run the commands in the crate guides from the workspace root. Many integration suites live under [the daemon's tests](crates/tessera/tests), even when they exercise another crate.

## Commands

```sh
cargo build
cargo test                                    # hermetic; no network or services
cargo test --workspace --features tessera/it-sqs  # + Redis and LocalStack
cargo clippy --all-targets -- -D warnings
cargo fmt --check

cargo run --bin tessera -- --help
OPENROUTER_API_KEY=... cargo run --bin tessera-spike -- \
  --model openai/gpt-5.5 --effort low --temperature 0.3 --idle-ms 30000
```

The spike prints the reply on stdout and a usage summary on stderr. `--base-url` (or `OPENROUTER_BASE_URL`) points it at another OpenAI-compatible endpoint.

## Test tiers

| Tier | Selection | Needs |
|---|---|---|
| Hermetic | `cargo test` | nothing |
| Redis | `--features it-redis` | `TEST_REDIS_URL` (db 25..=31) |
| LocalStack | `--features tessera/it-sqs` | `TEST_REDIS_URL` + `TEST_SQS_ENDPOINT_URL` serving SQS, S3 and DynamoDB |

`.cargo/config.toml` points the service tiers at the shared dev servers (Redis `localhost:6382` db 25, LocalStack `localhost:4566`); a real environment variable overrides it. A selected tier fails, never skips, when its variable is missing. Service tests never flush a db or purge a queue: each test uses a unique `tessera-test-<run>:` key prefix and its own `tessera-it-<run>` queue and bucket, removed in teardown. Dbs 0..=24 belong to other projects and are refused.

## Running the daemon locally

Copy `.env.example` to `.env` to pre-populate local service variables. All five binaries (`tessera`, `tessera-http`, `tessera-worker`, `tessera-mcp-server`, `tessera-spike`) auto-load `.env` from the current directory or parent directories without overriding existing process environment variables or CLI flags. Set `TESSERA_ENV_FILE` to load a specific file instead, or `TESSERA_NO_DOTENV=1` to skip `.env` loading. Control stderr logs with `RUST_LOG` (default `info`, or `warn` in `tessera-spike`) and `LOG_FORMAT` (`text` or `json`).

Use a dedicated Redis database and provision two DynamoDB tables. The [auth table](crates/tessera-auth/README.md) uses string partition key `pk` only. The [context table](crates/tessera-store/CONTEXT.md) uses string partition key `pk` and string sort key `sk`. Enable TTL on numeric `expires_at` on both. The daemon uses the AWS credential chain. `RUN_SQS_S3_ENDPOINT_URL` overrides the endpoint for all three AWS services. Keep the [auth configuration](crates/tessera-auth/README.md) outside the repository and restrict file permissions. Configure a mail endpoint for [OTP and passkey enrollment](crates/tessera-auth/IDENTITY.md).

```sh
AUTH_CONFIG_FILE=config/auth.json \
PUBLIC_HTTP_ORIGIN=http://localhost:5173 \
PUBLIC_RP_ID=localhost \
MAIL_URL=http://127.0.0.1:8026/send \
MAIL_TOKEN=local-dev-mail-token-0123456789abcdef \
COOKIE_SECRET=local-dev-cookie-secret-0123456789abcdef0123456789abcdef \
KMS_SIGNING_KEY_ID=alias/tessera-auth-signing \
KMS_SIGNING_KID=local-kms-1 \
RUN_SQS_S3_ENDPOINT_URL=http://localhost:4566 AWS_REGION=us-east-1 \
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
cargo run --bin tessera -- http

ENVELOPE_QUEUE_URL=http://localhost:4566/000000000000/tessera-envelopes \
RUN_SQS_S3_ENDPOINT_URL=http://localhost:4566 AWS_REGION=us-east-1 \
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
cargo run --bin tessera -- mcp

CONTEXT_TABLE=tessera-context \
ENVELOPE_QUEUE_URL=http://localhost:4566/000000000000/tessera-envelopes \
RUN_SQS_S3_ENDPOINT_URL=http://localhost:4566 AWS_REGION=us-east-1 \
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
OPENROUTER_API_KEY=... cargo run --bin tessera -- worker
```

Give the queue a dead-letter queue and set `maxReceiveCount` to 9. The Drain settles the ninth delivery as `delivery-cap-exceeded` and leaves the message for SQS redrive. SIGTERM or Ctrl-C stops Intake, then waits up to `SHUTDOWN_GRACE_MS` for in-flight attempts.

## Local 3-service workspace stack (`web/` + Isoquant default)

For the full step-by-step guide (prerequisites, ports, Mailpit login, test tiers, and resets), see [docs/local-development.md](docs/local-development.md).

```sh
cp .env.example .env                         # set ISOQUANT_API_KEY (preferred) or OPENROUTER_API_KEY
docker compose up -d                         # Redis:16382, LocalStack:14566, Mailpit:8025, mail-bridge:8026
cargo xtask setup                            # git hooks + OpenTofu LocalStack apply (DynamoDB, SQS, S3, KMS)
cd web && npm install && cd ..               # first time only
cargo xtask dev                              # starts http:18090, mcp:18091, worker:18092 + web:5173
cargo xtask dev --no-web                     # backend 3-service stack only
```

Open `http://localhost:5173` and read OTP sign-in codes in Mailpit at `http://localhost:8025`.

`cargo xtask setup` configures `.githooks` and runs `setup-localstack`, which applies the declarative OpenTofu stack in [infra/opentofu/](infra/opentofu/README.md) against LocalStack (`enable_kms_signing = true`, state stored under `.local/opentofu/`), including the P-256 (`ECC_NIST_P256`) KMS signing key alias `alias/tessera-auth-signing`. The same stack provisions real AWS resources identically.

`cargo xtask dev` loads `.env` if present, uses the checked-in non-secret [`config/auth.json`](config/auth.json) (with scalar/secret overrides such as `PUBLIC_HTTP_ORIGIN`, `MAIL_TOKEN`, `COOKIE_SECRET`, and `KMS_SIGNING_KEY_ID` supplied via `.env` / CLI flags), and selects **Isoquant** (`deepseek-v4.1-flash`, `effort: "low"`, `INTAKE_ENABLED_PROVIDERS=isoquant`, `GENERATION_INFERENCE_ROUTING='[{"service":"isoquant","model":"deepseek-v4.1-flash","effort":"low"}]'`) automatically whenever `ISOQUANT_API_KEY` is non-empty, falling back to **OpenRouter** when only `OPENROUTER_API_KEY` is set. Worker requests on `isoquant` legs automatically include `Isoquant-ZDR: required` (`crates/tessera-llm/src/wire.rs`) and top-level `reasoning_effort` (`crates/tessera-llm/src/providers.rs`).

## Registering an Outlet

Send `Authorization: Bearer <access token>` or a browser session with its CSRF header. All calls must use the same subject and client. Never put credentials in the URL. Browser clients should use streaming `fetch` to send headers.

1. Create an Agent once with `POST /v1/agents` and `{}` (`agents:write`). Save the returned `agentId`.
2. `POST /v1/outlets` with `{"agentId":"..."}` (`outlets:write`). The response contains `outletId` and the relative `events` URL.
3. Submit `POST /v1/envelopes` with that `agentId`, `"outlet": {"service": "sse", "target": {"outletId": "..."}}`, an optional `sessionId` (defaults to `"default"`), a unique `messageId`, and the usual Envelope fields (`envelopes:write`). Do not send `replyTo`, root `outletId`, or conversation history. An actor assertion also needs `actor`.
4. Read `GET /v1/outlets/{outletId}/events` (`outlets:read`). The SSE `data` is JSON. Match `plan` and `reply` events by `messageId`. On reconnect send `Last-Event-ID` with the last fully processed ID. Without it the stream starts with the oldest retained event. Renew the credential when it expires.

The Drain saves a terminal reply before settlement, even with no client connected. Redis retains events for 24 hours. Registrations expire after 24 hours of inactivity. Configure Redis persistence and avoid eviction.

**Storage limits:** a single human text and reply together must fit within 3 MiB of UTF-8. A rolling summary can use up to 300 KiB. These limits apply to context writes, not the total conversation or attachment bytes. If the context write fails, a reply may already be available for replay, but the queue message remains unsettled.

**Cutover:** drain pre-migration messages before switching. Shared Intake keys are retired, and the all-in-one daemon subcommand is replaced by `tessera http`, `tessera mcp`, and `tessera worker` ([ADR-0013](docs/adr/0013-separate-cli-subcommands-http-mcp-worker.md)). `CALLBACK_URL` and `CALLBACK_SECRET` are opt-in as a matched pair on `tessera worker` / `tessera-worker` only (rejected if half-configured, and never accepted on `tessera http` or `tessera mcp`). Agent context now keys on `agentId` plus `sessionId` (ADR-0011). A new DynamoDB table starts with empty histories, and existing `agentId:interfaceId` partitions are not migrated automatically.

`REDIS_URI` defaults to `redis://:password@localhost:6382/24`. `tessera http --help`, `tessera mcp --help`, and `tessera worker --help` list every knob with its env twin.
