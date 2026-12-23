# Coding standards

Project engineering standards for Tessera (`crates/tessera/`, Rust edition 2024, Rust 1.98). Domain terms follow [GLOSSARY.md](GLOSSARY.md). Recorded architectural decisions live in [docs/adr/](docs/adr/), served operator settings live in [docs/configuration.md](docs/configuration.md), and web UI design tokens live in [docs/design-tokens.md](docs/design-tokens.md).

## Verification gates

Run every applicable gate before committing or opening a pull request. Never bypass `.githooks/pre-commit` with `git commit --no-verify`.

| Gate | Command | Scope |
| --- | --- | --- |
| CI parity | `cargo xtask ci-check [cargo args...]` | Runs `cargo fmt --check`, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets --features tessera/it-sqs -- -D warnings`, and `cargo xtask test-it` |
| Typecheck | `cargo check --workspace --all-targets` | All workspace crates, binaries, and integration targets (`rust-toolchain.toml` pins Rust `1.98.0` to match CI) |
| Lint | `cargo clippy --workspace --all-targets --features tessera/it-sqs -- -D warnings` | Zero warnings allowed across all targets |
| Formatting | `cargo fmt --check` | Standard rustfmt formatting across the tree |
| Hermetic tests | `cargo test --workspace` | Pure tables, generation loop, intake, observability |
| Redis tests | `cargo nextest run -p tessera-transport --features it-redis` | Real Redis via `TEST_REDIS_URL` (dbs `25..=31` only; dbs `0..=24` fail closed); `.config/nextest.toml` isolates Pub/Sub introspection tests |
| SQS, S3, and DynamoDB tests | `cargo nextest run --workspace --profile ci --features tessera/it-sqs` | Real Redis plus LocalStack via `TEST_SQS_ENDPOINT_URL` and `TEST_DYNAMODB_ENDPOINT_URL` (matches CI) |
| Local ephemeral runner | `cargo xtask test-it [cargo args...]` | Spawns isolated Redis (db `25`) and LocalStack (including `kms`) containers, runs `--features tessera/it-sqs`, and cleans up on exit |
| Rig isolation | `cargo test -p tessera --test rig_isolation` | Verifies ADR-0003 (`rig` crates stay inside `crates/tessera-llm/src/`) |
| Web | `npm --prefix web run typecheck && npm --prefix web test && npm --prefix web run build` | TypeScript check, Vitest unit/component tests, and Vite production build |
| E2E | `npm --prefix web run test:e2e` | Full-stack Playwright run over Docker Redis/LocalStack, the 3 Rust binaries, and Vite preview (override paths via `CHROME_PATH` and `E2E_SCREENSHOT_DIR`) |

`.github/workflows/ci.yml` runs all gates and all test tiers (`CI Gate`) with a JUnit and Markdown test report before merge to `main`.

## Architecture and module layout

- **Group by domain capability.** Organize the workspace and `crates/tessera/src/` by what each crate or module owns (`intake`, `drain`, `envelope`, `generation`, `context`, `compaction`, `steering`, `task`, `usage`, `record`, `outlet`, `observability`). Never add generic `utils`, `helpers`, or `types` folders.
- **Promote to a subfolder at two or more modules.** Single modules stay flat files. External callers enter a bounded area through its entry module (`mod.rs`), never by importing its internal submodules directly.
- **Earn every extraction.** Do not pre-extract abstractions for a single caller. Extract shared modules when the second real consumer arrives.
- **Keep one composition root per service role.** Each service crate's `run` function (`crates/tessera-http/src/server.rs`, `crates/tessera-mcp-server/src/run.rs`, `crates/tessera-worker/src/run.rs`) is the sole composition root for its role, shared by both its standalone binary and `tessera http`, `tessera mcp`, or `tessera worker`. Domain modules receive collaborators through explicit parameters or constructors rather than importing the composition root or global singletons.
- **Keep dependencies flowing downward.** Dependencies move from `cli` to each service's `run` function, then to domain modules, then to shared modules (`keys`, `sqs`, `claim_check`, `redis_client`, `digest_proof`, `envelope`). Keep `observability` cross-cutting without depending upward on execution callers. Keep sibling domain modules decoupled, and never add upward imports such as `drain` importing `run`.
- **Isolate `rig` behind one seam (ADR-0003).** Pin `rig-core` and `rig-agent` to exact versions in `Cargo.toml`. Keep all `rig`, `rig_core`, `rig_agent`, `rig_rmcp`, and `rmcp` imports inside `crates/tessera-llm/src/`, and never re-export `rig_core` or `rig_agent` types from `crates/tessera-llm/src/lib.rs`.

## Type safety and boundary parsing

- **Parse at system seams.** Parse external wire payloads (`Envelope`, `SteeringEntry`, `PlanEvent`), persisted Redis hashes, environment variables, and CLI flags into typed Rust structs and enums at the seam.
- **Honor explicit caller values.** Distinguish unset values from explicit empty strings, empty arrays, explicit `false`, and explicit `0`. Reject invalid explicit values with a pointed error naming the offending field, flag, or env var instead of falling back silently to a default.
- **Enforce canonical configuration.** Precedence is CLI flag over environment variable over default. Retired flag and environment variable names must refuse boot rather than aliasing silently. Keep `docs/configuration.md` and `--help` output aligned.
- **Model states with exhaustive enums.** Represent mutually exclusive states and outcomes as Rust enums, and match exhaustively so adding a variant fails compilation at every unhandled call site.
- **Validate shape at Intake and enforce policy at execution.** Validate grammar, types, strict keys, and compound invariants at Intake (`400`). Clamp valid over-ceiling `Effort selection`, `Generation bounds`, and `Idle watchdog` requests during execution with a structured `WARN` naming the request id, asked value, ceiling, and effective value. Fail boot when operator defaults themselves violate hard invariants.

## Storage, queues, and Redis hygiene

- **Consolidate per-push state in one Generation record.** Store usage counters, pending steering, settle status, verdict, and `settledAtMs` in one Redis hash keyed through `crates/tessera-core/src/keys.rs` (`Keys::generation_record`). Read selectively with field-scoped `HMGET`, never `HGETALL`.
- **Pair every state write with expiry inside `MULTI` / `EXEC`.** Put `EXPIRE` after the mutation inside the same atomic Redis transaction so a mid-write crash never leaves TTL-less keys. Enforce short windows (such as the post-settlement steering window) in code from `settledAtMs` rather than short key expiries.
- **Preserve at-least-once settlement order (ADR-0004, ADR-0009, ADR-0010).** Hold SQS messages invisible with a `Heartbeat` (`ChangeMessageVisibility`). Settle a 9th receive as `delivery-cap-exceeded` and keep it for DLQ redrive. Finish the terminal Outlet event and latch `terminalBodyJson` before appending context, marking settlement, or deleting the SQS message.
- **Own Agent context on the server (ADR-0001, ADR-0008, ADR-0011).** Key DynamoDB context by `agentId` plus `sessionId`. Load context post-SQS in Drain through `ContextLoader`. Append delivered pairs atomically, trim only during Compaction with a matching revision, and enforce idle expiry on read.
- **Authorize resources (ADR-0009, ADR-0010).** Verify OAuth credentials before reading an Envelope. Check both subject and client ownership and require the operation's scope. Never accept an Intake shared key, query token, or caller-supplied callback URL.

## Review discipline

- **Never swallow operational failures.** Propagate errors or log them with scrubbed context. Limit best-effort swallow paths strictly to documented cleanup (socket teardown, trace flush, best-effort plan notifications).
- **Keep credentials out of logs and errors.** Omit API keys, OAuth secrets, bearer tokens, callback secrets, raw `outlet.target` values, and Redis URIs at the log or error construction site instead of relying solely on downstream scrubbing.
- **Enforce every documented bound.** Every concurrency cap, byte ceiling, retry limit, delivery cap, and TTL documented in prose must be enforced in code and covered by a named test, including the lawful workload at the bound.
- **Pin third-party contracts.** Verify upstream HTTP, queue, S3, Redis, and MCP wire shapes against real dependencies or wire-exact loopback servers before branching on response shapes.
- **Delete dead code cleanly.** Remove obsolete shims, duplicate validators, and unused exports in the same change instead of leaving parallel paths.
- **Update documentation in the same diff.** Update `GLOSSARY.md`, `README.md`, `docs/configuration.md`, `docs/design-tokens.md`, or `CODING_STANDARDS.md` whenever behavior, flags, design tokens, or architecture change. Keep accepted ADRs in `docs/adr/` immutable, and record changes via supersession rather than editing history.

## Testing standards

- **Test observable behavior at the module interface.** Assert outcomes that callers can observe so tests catch contract regressions and survive internal refactors. Avoid mock echoes, brittle wiring assertions, and tautologies. Assert a positive baseline (`before >= 1`) before asserting zero delta (`after == before`) so counter tests cannot pass vacuously.
- **Pair hermetic tables with tiered service suites.** Keep pure decision tables hermetic (inside `src/` modules when touching `rig` types so `crates/tessera/tests/rig_isolation.rs` passes). Group integration tests into category folders (`hermetic/`, `logging/`, `it_redis/`, `it_redis_logging/`, `it_sqs/`, and `integration/`) so binaries stay consolidated. Use `--features it-redis` and `--features it-sqs` for Redis and LocalStack SQS/S3/DynamoDB integration proofs.
- **Isolate integration runs.** Never flush a shared Redis DB or purge a shared queue. Use unique per-run key prefixes (`tessera-test-<run>:`), dedicated queues and buckets cleaned in teardown, and Redis dbs `25..=31` only. Integration tests must pass under parallel `cargo nextest` without `--test-threads=1`; isolate server-global Redis introspection (`CLIENT LIST`, `INFO commandstats`) via per-harness scoping or `.config/nextest.toml` test groups. Fail loudly rather than skipping when a selected service tier lacks its environment configuration.
- **Do not pin live-synced prompt prose.** Test prompt provenance, omission, and rendering invariants rather than exact substrings of Langfuse-synced bundled templates.
- **Report verification gaps honestly.** State clearly in PR descriptions and verification reports any touched path that local checks did not exercise.

## Code and documentation style

- **Comment why, not what.** Keep comments only for non-obvious invariants, protocol constraints, or ordering rules. Remove narrating comments, ASCII banners, commented-out code, and inline ticket histories.
- **Write plain technical prose.** Use active voice, short declarative sentences, sentence-case headings, and exact symbol, file, flag, and command names.
- **Include verification evidence in PRs.** State gate results (`cargo check`, `cargo clippy`, `cargo fmt --check`, test tiers) and blast radius in every PR body.
