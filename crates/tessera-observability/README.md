# `tessera-observability`

This crate provides shared `.env` loading, environment-controlled `log` + `env_logger` initialization (with `serde_json` structured output and `tokio::task_local!` correlation), attempt traces to Langfuse over OpenTelemetry, and ambient payload masking.

## Startup env and logging

- [dotenv](./src/dotenv.rs) loads `.env` (or `TESSERA_ENV_FILE`, unless `TESSERA_NO_DOTENV` disables it) before CLI parsing without overwriting existing process environment variables.
- [logging](./src/logging.rs) strictly validates `RUST_LOG`, parses `LOG_FORMAT` (`text`, `compact`, or `json`), and installs a stderr `env_logger::Logger`. Every log record merges active task-local correlation fields from [log_context](../tessera-core/src/log_context.rs) (`request_id`, `generation_id`, `agent_id`, `interface_id`, `outlet_id`, `loop_index`) with the call's `log::kv` fields. `text` emits compact single-line output with trailing `key=value` pairs; `json` emits one `serde_json` object per line (`timestamp`, `level`, `target`, `fields`) for `jq` correlation. `init_test_logging()` enables test-writer logs only when `RUST_LOG` is set.

## Follow a trace

- [Daemon startup](../tessera/src/daemon.rs) and [worker startup](../tessera-worker/src/main.rs) construct `Tracer` directly from `LangfuseConfig`. `Tracer::disabled` supports runs without an exporter.
- In [tracing](./src/tracing.rs), `Tracer` writes OpenTelemetry spans directly through `opentelemetry_sdk` (`tessera.generation`, `tessera.generation.inference`, `tessera.generation.tool_round`, `tessera.generation.tool`, and `tessera.compaction`) without depending on the `tracing` crate. An attempt can settle or be abandoned.
- `Tracer::write_compaction` records compaction separately, parenting onto the attempt's OpenTelemetry `SpanContext` when present. Use the [public exports](./src/lib.rs) rather than importing the private tracing module.

## What gets masked

[Masking](./src/mask.rs) handles ambient context and base64 data URLs before OTLP export. `LANGFUSE_MASK_AMBIENT` defaults to `on`. Export masking is not a general log scrubber. Keep credentials and message bodies out of log fields and errors at the source.

Run `cargo test -p tessera --test env_and_logging --test debug_logging_contract --test observability_tracing --test observability_mask --test responder_tracing` to verify logging, correlation, trace relationships, and masking without a live Langfuse account.
