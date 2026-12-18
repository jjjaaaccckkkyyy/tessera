# Coding standards

Project engineering standards for Tessera (`crates/tessera/`, Rust edition 2024, Rust 1.98). Domain terms follow [GLOSSARY.md](GLOSSARY.md). Recorded architectural decisions live in [docs/adr/](docs/adr/), and served operator settings live in [docs/configuration.md](docs/configuration.md).

## Verification gates

Run every applicable gate before committing or opening a pull request. Never bypass `.githooks/pre-commit` with `git commit --no-verify`.

| Gate | Command | Scope |
| --- | --- | --- |
| Typecheck | `cargo check --all-targets --features it-sqs` | Full crate, binaries, and integration targets |
| Lint | `cargo clippy --all-targets --features it-sqs -- -D warnings` | Zero warnings allowed across all targets |
| Formatting | `cargo fmt --check` | Standard rustfmt formatting across the tree |
| Hermetic tests | `cargo test` | Pure tables, generation loop, intake, observability |
| Redis tests | `cargo test --features it-redis` | Real Redis via `TEST_REDIS_URL` (dbs `25..=31` only; dbs `0..=24` fail closed) |
| SQS and S3 tests | `cargo test --features it-sqs` | Real Redis plus LocalStack via `TEST_SQS_ENDPOINT_URL` |
| Rig isolation | `cargo test --test rig_isolation` | Verifies ADR-0003 (`rig` crates stay inside `crates/tessera/src/generation/`) |
| Doc guards | `npx --yes tsx scripts/check-*/run.ts` | Runs all 7 scripts wired in `.githooks/pre-commit` and `.github/workflows/ci.yml` |

`.github/workflows/ci.yml` runs all gates and all test tiers (`CI Gate`) with a JUnit and Markdown test report before merge to `main`.

The 7 doc guards enforce live documentation integrity:

- `scripts/check-adr-ledger/run.ts` checks dense ADR numbering from `0001` and valid `ADR-NNNN` links.
- `scripts/check-cli-commands/run.ts` checks that every backticked `tessera <word>` in current docs is a registered command.
- `scripts/check-config-doc/run.ts` checks clap flag and env-twin formatting and uniqueness.
- `scripts/check-flags-doc/run.ts` checks served flags against `docs/configuration.md`.
- `scripts/check-mermaid/run.ts` checks Mermaid diagram syntax in Markdown files.
- `scripts/check-paths/run.ts` checks that cited `crates/`, `src/`, `tests/`, and `scripts/` code paths exist on disk.
- `scripts/check-section-refs/run.ts` checks numbered `§N` references.

## Architecture and module layout

- **Group by domain capability.** Organize `crates/tessera/src/` by what a module owns (`intake`, `drain`, `envelope`, `generation`, `postprocess`, `context`, `compaction`, `steering`, `task`, `usage`, `record`, `outlet`, `observability`). Never add generic `utils`, `helpers`, or `types` folders.
- **Promote to a subfolder at two or more modules.** Single modules stay flat files. External callers enter a bounded area through its entry module (`mod.rs`), never by importing its internal submodules directly.
- **Earn every extraction.** Do not pre-extract abstractions for a single caller. Extract shared modules when the second real consumer arrives.
- **Keep one composition root.** `crates/tessera/src/daemon.rs` is the sole composition root for `tessera run`, imported only by `crates/tessera/src/cli.rs`. Domain modules receive collaborators through explicit parameters or constructors rather than importing the composition root or global singletons.
- **Keep dependencies flowing downward.** Dependencies move from `cli` to composition roots (`daemon`, `postprocess`, `simulate`), then to domain modules, then to shared substrate (`keys`, `sqs`, `claim_check`, `redis_client`, `digest_proof`, `envelope`). Keep `observability` cross-cutting without depending upward on execution callers. Keep sibling domain modules decoupled, and never add upward imports such as `drain` importing `simulate`.
- **Keep independent worker loops decoupled.** Keep `tessera run` (the Drain) and `tessera postprocess` (the postprocess consumer) as separate worker loops with independent adapters.
- **Isolate `rig` behind one seam (ADR-0003).** Pin `rig-core` to an exact version in `Cargo.toml`. Keep all `rig`, `rig_core`, `rig_agent`, `rig_rmcp`, and `rmcp` imports inside `crates/tessera/src/generation/`, and never re-export `rig_core` types from `crates/tessera/src/generation/mod.rs`.

## Type safety and boundary parsing

- **Parse at system seams.** Parse external wire payloads (`Envelope`, `SteeringEntry`, `PostprocessJob`, `PlanEvent`), persisted Redis hashes, environment variables, and CLI flags into typed Rust structs and enums at the seam.
- **Honor explicit caller values.** Distinguish unset values from explicit empty strings, empty arrays, explicit `false`, and explicit `0`. Reject invalid explicit values with a pointed error naming the offending field, flag, or env var instead of falling back silently to a default.
- **Enforce canonical configuration.** Precedence is CLI flag over environment variable over default. Retired flag and environment variable names must refuse boot rather than aliasing silently. Keep `docs/configuration.md` and `--help` output aligned.
- **Model states with exhaustive enums.** Represent mutually exclusive states and outcomes as Rust enums, and match exhaustively so adding a variant fails compilation at every unhandled call site.
- **Validate shape at Intake and enforce policy at execution.** Validate grammar, types, strict keys, and compound invariants at Intake (`400`). Clamp valid over-ceiling `Effort selection`, `Generation bounds`, and `Idle watchdog` requests during execution with a structured `WARN` naming the request id, asked value, ceiling, and effective value. Fail boot when operator defaults themselves violate hard invariants.

## Storage, queues, and Redis hygiene

- **Consolidate per-push state in one Generation record.** Store usage counters, pending steering, settle status, verdict, and `settledAtMs` in one Redis hash keyed through `crates/tessera/src/keys.rs` (`Keys::generation_record`). Read selectively with field-scoped `HMGET`, never `HGETALL`.
- **Pair every state write with expiry inside `MULTI` / `EXEC`.** Put `EXPIRE` after the mutation inside the same atomic Redis transaction so a mid-write crash never leaves TTL-less keys. Enforce short windows (such as the post-settlement steering window) in code from `settledAtMs` rather than short key expiries.
- **Preserve at-least-once settlement order (ADR-0004).** Hold SQS messages invisible with a `Heartbeat` (`ChangeMessageVisibility`). Settle a 9th receive as `delivery-cap-exceeded` and keep it for DLQ redrive. Post the `Outlet` callback before writing settled marks and deleting the SQS message. Keep postprocess job publishing best-effort so it never blocks settlement.
- **Own Agent context on the server (ADR-0001, ADR-0005, ADR-0007).** Key Agent context by `agentId` plus `interfaceId`. Append only settled delivered pairs lock-free, and trim only during Compaction via atomic rewrite.

## Review discipline

- **Never swallow operational failures.** Propagate errors or log them with scrubbed context. Limit best-effort swallow paths strictly to documented cleanup (socket teardown, trace flush, best-effort plan or postprocess notifications).
- **Keep credentials out of logs and errors.** Omit API keys, OAuth secrets, bearer tokens, callback secrets, `replyTo` credentials, and Redis URIs at the log or error construction site instead of relying solely on downstream scrubbing.
- **Enforce every documented bound.** Every concurrency cap, byte ceiling, retry limit, delivery cap, and TTL documented in prose must be enforced in code and covered by a named test, including the lawful workload at the bound.
- **Pin third-party contracts.** Verify upstream HTTP, queue, S3, Redis, and MCP wire shapes against real dependencies or wire-exact loopback servers before branching on response shapes.
- **Delete dead code cleanly.** Remove obsolete shims, duplicate validators, and unused exports in the same change instead of leaving parallel paths.
- **Update documentation in the same diff.** Update `GLOSSARY.md`, `README.md`, `docs/configuration.md`, or `CODING_STANDARDS.md` whenever behavior, flags, or architecture change. Keep accepted ADRs in `docs/adr/` immutable, and record changes via supersession rather than editing history.

## Testing standards

- **Test observable behavior at the module interface.** Assert outcomes that callers can observe so tests catch contract regressions and survive internal refactors. Avoid mock echoes, brittle wiring assertions, and tautologies.
- **Pair hermetic tables with tiered service suites.** Keep pure decision tables hermetic (inside `src/` modules when touching `rig` types so `crates/tessera/tests/rig_isolation.rs` passes). Use `--features it-redis` and `--features it-sqs` for Redis and LocalStack SQS/S3 integration proofs.
- **Isolate integration runs.** Never flush a shared Redis DB or purge a shared queue. Use unique per-run key prefixes (`tessera-test-<run>:`), dedicated queues and buckets cleaned in teardown, and Redis dbs `25..=31` only. Fail loudly rather than skipping when a selected service tier lacks its environment configuration.
- **Do not pin live-synced prompt prose.** Test prompt provenance, omission, and rendering invariants rather than exact substrings of Langfuse-synced bundled templates.
- **Report verification gaps honestly.** State clearly in PR descriptions and verification reports any touched path that local checks did not exercise.

## Code and documentation style

- **Comment why, not what.** Keep comments only for non-obvious invariants, protocol constraints, or ordering rules. Remove narrating comments, ASCII banners, commented-out code, and inline ticket histories.
- **Write plain technical prose.** Use active voice, short declarative sentences, sentence-case headings, and exact symbol, file, flag, and command names.
- **Include verification evidence in PRs.** State gate results (`cargo check`, `cargo clippy`, `cargo fmt --check`, test tiers, doc guards) and blast radius in every PR body.
