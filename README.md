# Tessera

Rust port of the HelloMinds daemon agent. Vocabulary lives in `GLOSSARY.md`; decisions in `docs/adr/`.

## Pinned rig version

Generation runs on **rig 0.46.0**, pinned exactly (`rig-core = "=0.46.0"`, feature `reqwest`) in the workspace `Cargo.toml`. rig is pre-1.0, so upgrade every rig crate (`rig-core`, and later `rig-agent` and `rig-rmcp`) together, in one change. ADR-0003 confines all rig imports to `crates/tessera/src/generation/`; `crates/tessera/tests/rig_isolation.rs` fails the build if any other Rust file imports rig or rmcp.

## Layout

```
Cargo.toml                    workspace; shared dependency versions
crates/tessera/
  src/main.rs                 `tessera` binary: parse CLI, dispatch
  src/lib.rs                  library root; one module per area
  src/cli.rs                  clap commands: run, postprocess, simulate
  src/generation/             the only rig contact (ADR-0003)
    mod.rs                    plain types: GenSpec, GenOutcome, GenError, Generator
    effort.rs                 effort vocabulary none < minimal < ... < max
    openrouter.rs             OpenRouter client and request mapping
    watchdog.rs               idle watchdog over the model stream
  src/bin/tessera-spike.rs    one reply from canned context (rig spike)
  tests/                      integration tests; tests/support holds fakes
```

New areas (intake, drain, outlet, store, ...) are added as sibling modules under `crates/tessera/src/`, declared in `lib.rs`, and talk to generation only through `tessera::generation`'s public types.

## Commands

```sh
cargo build
cargo test                                    # hermetic; no network or services
cargo clippy --all-targets -- -D warnings
cargo fmt --check

cargo run --bin tessera -- --help
OPENROUTER_API_KEY=... cargo run --bin tessera-spike -- \
  --model openai/gpt-5.5 --effort low --temperature 0.3 --idle-ms 30000
```

The spike prints the reply on stdout and a usage summary on stderr. `--base-url` (or `OPENROUTER_BASE_URL`) points it at another OpenAI-compatible endpoint.
