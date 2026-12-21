# Observability and runtime

This page documents Tessera's startup `.env` loading, strict `RUST_LOG` validation, task-local log correlation, direct OpenTelemetry/Langfuse tracing with ambient masking, and the worker raw-TCP health probe. See [Index](README.md) for the full documentation map.

## Startup configuration, logging, and log context propagation

`tessera-observability` deliberately omits the `tracing` crate and pairs `log` with `env_logger` for structured logs alongside direct `opentelemetry` SDK calls for Langfuse spans.

At process boot, `load_dotenv` checks `TESSERA_NO_DOTENV` (`NO_DOTENV_ENV`). When disabled (`1`, `true`, `on`), it returns `DotenvOutcome::Disabled`. Otherwise it loads an explicit `TESSERA_ENV_FILE` (`ENV_FILE_ENV`) or discovers `.env` from the current directory via `dotenvy`, filling only unset variables so existing process environment variables and CLI flags retain precedence.

Next, `init_logging` validates `LOG_FORMAT` (`text`, `compact`, or `json`) and runs `validate_rust_log` on `RUST_LOG` (default `DEFAULT_LOG_FILTER = "info"`). Strict validation rejects typos and bad levels immediately because `env_logger` otherwise ignores malformed directives with only a warning.

Correlation fields propagate asynchronously through `tokio::task_local!` in `tessera_core::log_context`. Callers attach scrubbed fields (`generation_id`, `agent_id`, `session_id`, `interface_id`, `outlet_service`, `outlet_id` for SSE only, `delivery`, `delivery_attempt`) with `with_fields` and carry them across spawned tasks with `spawn_with_context`. Raw `outlet.target` maps and bearer secrets are never added to `LogContext`.

```mermaid
flowchart TD
  Boot["Process startup"]
  NoEnv{"TESSERA_NO_DOTENV truthy?"}
  SkipEnv["DotenvOutcome::Disabled"]
  EnvFile{"TESSERA_ENV_FILE set?"}
  LoadExplicit["dotenvy::from_path (no overwrite)"]
  LoadDefault["dotenvy::dotenv (no overwrite)"]
  FmtCheck{"LOG_FORMAT valid? (text, compact, json)"}
  FilterCheck{"validate_rust_log passes?"}
  ErrExit["Return DotenvError or LogInitError"]
  Logger["env_logger::Builder on stderr"]
  Ctx["tokio::task_local! LogContext"]
  Scopes["with_fields / spawn_with_context (scrubbed IDs, no outlet.target)"]
  Format["format_record_text or format_record_json"]

  Boot --> NoEnv
  NoEnv -->|Yes| SkipEnv
  NoEnv -->|No| EnvFile
  EnvFile -->|Yes| LoadExplicit
  EnvFile -->|No| LoadDefault
  SkipEnv --> FmtCheck
  LoadExplicit --> FmtCheck
  LoadDefault --> FmtCheck
  FmtCheck -->|No| ErrExit
  FmtCheck -->|Yes| FilterCheck
  FilterCheck -->|No| ErrExit
  FilterCheck -->|Yes| Logger
  Ctx --> Scopes
  Scopes --> Format
  Logger --> Format
```

## OpenTelemetry span tree, masking processor, and worker health probe

When Langfuse keys are configured, `Tracer::new` builds an OTLP HTTP protobuf exporter with Basic auth targeting `/api/public/otel/v1/traces` behind a `BatchSpanProcessor` wrapped by `MaskingProcessor`. Without keys, `Tracer::disabled` makes every span method a no-op. Export failures never fail a generation reply.

Each attempt opens one root span `tessera.generation` (`SPAN_NAME`) tagged `TRACE_TAG` (`"tessera"`) under service `SERVICE_NAME` (`"tessera"`). Child spans cover each inference leg (`tessera.generation.inference`), each tool batch (`tessera.generation.tool_round`), each tool execution (`tessera.generation.tool`), and post-settle compaction (`tessera.compaction`).

Every ended span passes through `MaskingProcessor::on_end` before export. Inline `data:<mime>;base64,<payload>` URLs are redacted unconditionally across input, output, message, system-instruction, and tool attributes even when `LANGFUSE_MASK_AMBIENT=off`. When masking is enabled (default `LANGFUSE_MASK_AMBIENT=on`), `mask_attribute_value` redacts `ambient` objects, location places, and `FACT_MEMBERS` (`timezone`, `locale`) values to `MASKED` (`"[masked]"`). Unrecognized ambient structures fail closed to `"[masked]"`.

Separately, `tessera-worker` exposes `/healthz` and `/readyz` from a minimal raw-TCP HTTP/1.1 listener (`serve_health_probe`) to avoid compiling an HTTP framework into the worker binary. Each accepted socket uses a 2-second read timeout and a 512-byte buffer. `/healthz` returns `200 OK` immediately, while `/readyz` issues Redis `PING` and returns `200 OK` or `503 Service Unavailable`.

```mermaid
flowchart TB
  subgraph Spans["Direct OpenTelemetry span tree (tracing.rs)"]
    Root["tessera.generation (SPAN_NAME)"]
    Inf["tessera.generation.inference (INFERENCE_SPAN_NAME)"]
    Round["tessera.generation.tool_round (TOOL_ROUND_SPAN_NAME)"]
    Tool["tessera.generation.tool (TOOL_SPAN_NAME)"]
    Compact["tessera.compaction (COMPACTION_SPAN_NAME)"]
  end

  subgraph Pipeline["Export pipeline (mask.rs)"]
    Proc["MaskingProcessor::on_end"]
    DataUrl["Unconditional data-URL redaction"]
    Ambient{"LANGFUSE_MASK_AMBIENT=on?"}
    Mask["mask_attribute_value -> [masked] (fail closed)"]
    Otlp["BatchSpanProcessor -> OTLP HTTP/protobuf"]
  end

  subgraph Probe["Worker health listener (health.rs)"]
    Tcp["Raw TCP listener (2s timeout, 512B buf)"]
    Route{"Request path?"}
    Health["/healthz -> 200 OK"]
    Ready["/readyz -> Redis PING (200 or 503)"]
    NotFound["Other -> 404 Not Found"]
  end

  Root --> Inf
  Root --> Round
  Round --> Tool
  Root --> Compact
  Spans --> Proc
  Proc --> DataUrl
  DataUrl --> Ambient
  Ambient -->|Yes| Mask
  Ambient -->|No| Otlp
  Mask --> Otlp
  Tcp --> Route
  Route -->|"/healthz"| Health
  Route -->|"/readyz"| Ready
  Route -->|Other| NotFound
```

## Logged fields, span attributes, and redaction policy

| Surface | Key or constant | Value or behavior | Source |
| --- | --- | --- | --- |
| Dotenv control | `NO_DOTENV_ENV` / `ENV_FILE_ENV` | `"TESSERA_NO_DOTENV"` / `"TESSERA_ENV_FILE"` | `crates/tessera-observability/src/dotenv.rs` |
| Log filter and format | `RUST_LOG_ENV` / `LOG_FORMAT_ENV` / `DEFAULT_LOG_FILTER` | `"RUST_LOG"` / `"LOG_FORMAT"` / `"info"` | `crates/tessera-observability/src/logging.rs` |
| Attempt log context | `generation_id`, `agent_id`, `session_id`, `interface_id`, `outlet_service`, `outlet_id`, `delivery`, `delivery_attempt` | Propagated via `LogContext`; raw `outlet.target` is never attached | `crates/tessera-worker/src/drain/mod.rs` |
| LLM provider ID | `providerGenerationId` / `provider_generation_id` | Distinct from Tessera's `generationId`; logged on `"llm turn finished"` and exported on `langfuse.observation.metadata.providerGenerationId` (while `langfuse.trace.metadata.generationId` holds Tessera's push ID) | `crates/tessera-llm/src/runner.rs`, `crates/tessera-observability/src/tracing.rs` |
| Span names | `SPAN_NAME`, `INFERENCE_SPAN_NAME`, `TOOL_ROUND_SPAN_NAME`, `TOOL_SPAN_NAME`, `COMPACTION_SPAN_NAME` | `tessera.generation`, `.inference`, `.tool_round`, `.tool`, `tessera.compaction` | `crates/tessera-observability/src/tracing.rs` |
| Service and tag | `SERVICE_NAME` / `TRACE_TAG` | `"tessera"` / `"tessera"` | `crates/tessera-observability/src/tracing.rs` |
| Ambient masking | `MASKED` / `FACT_MEMBERS` | `"[masked]"` / `["timezone", "locale"]`; fails closed on unknown ambient text | `crates/tessera-observability/src/mask.rs` |
| Data-URL redaction | `redact_data_url_attribute` | Always replaces `data:<mime>;base64,...` even when `LANGFUSE_MASK_AMBIENT=off` | `crates/tessera-observability/src/mask.rs` |
| Traced attributes | `langfuse.observation.input`, `output`, `gen_ai.input.messages`, `gen_ai.output.messages`, `gen_ai.system_instructions`, `gen_ai.tool.call.arguments`, `gen_ai.tool.call.result` | Data-URL redacted always; first five also ambient-masked when enabled | `crates/tessera-observability/src/tracing.rs` |
| Trace identity | `session.id`, `session_id`, `outlet.service`, `user.id`, `langfuse.tags` | Set on `tessera.generation` root span | `crates/tessera-observability/src/tracing.rs` |
| Worker probes | `/healthz`, `/readyz` | Raw TCP HTTP/1.1, 2 s read timeout, 512-byte buffer, Redis `PING` on `/readyz` | `crates/tessera-worker/src/health.rs` |

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| Startup dotenv loader | `crates/tessera-observability/src/dotenv.rs` | `NO_DOTENV_ENV`, `ENV_FILE_ENV`, `DotenvOutcome`, `DotenvError`, `parse_disable_flag`, `load_dotenv` |
| Structured logging | `crates/tessera-observability/src/logging.rs` | `RUST_LOG_ENV`, `LOG_FORMAT_ENV`, `DEFAULT_LOG_FILTER`, `LogFormat`, `LogInitOutcome`, `LogInitError`, `validate_rust_log`, `format_record_json`, `format_record_text`, `build_logger`, `init_logging`, `init_test_logging` |
| Async log context | `crates/tessera-core/src/log_context.rs` | `LogContext`, `current_fields`, `scope`, `with_fields`, `spawn_with_context` |
| Langfuse OTLP tracer | `crates/tessera-observability/src/tracing.rs` | `SPAN_NAME`, `INFERENCE_SPAN_NAME`, `TOOL_SPAN_NAME`, `TOOL_ROUND_SPAN_NAME`, `COMPACTION_SPAN_NAME`, `TRACE_TAG`, `SERVICE_NAME`, `MaskingProcessor`, `Tracer`, `Attempt`, `GenerationSpan`, `ToolRound`, `CompactionOutcome`, `CompactionWrite` |
| Ambient and data-URL mask | `crates/tessera-observability/src/mask.rs` | `MASKED`, `FACT_MEMBERS`, `mask_ambient_block_text`, `mask_attribute_value`, `redact_data_url_string`, `redact_json_data_urls`, `redact_data_url_attribute` |
| Drain correlation fields | `crates/tessera-worker/src/drain/mod.rs` | `envelope_log_fields` |
| Worker health probe | `crates/tessera-worker/src/health.rs` | `serve_health_probe` |
| Logging contract test | `crates/tessera/tests/debug_logging_contract.rs` | `TARGETED_DEBUG_FILTER`, `debug_logging_contracts_timeline_redaction_and_signal_budget` |
