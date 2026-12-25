# Generation loop and LLM runtime

This reference page documents the Rig isolation boundary, route fallback with `LoopResume`, the sans-IO `AgentRun` loop parameterized by `TurnPolicy`, and the provider wire layer. Return to [Index](README.md) for the full documentation set.

## Rig isolation boundary and route fallback

Per [ADR-0003](../adr/0003-rig-generation-loop.md), `tessera-llm` is the sole crate allowed to depend on or import `rig-core` and `rig-agent`. Both crates are pinned to `=0.46.0` in the workspace `Cargo.toml` and referenced from `crates/tessera-llm/Cargo.toml`. The integration test `crates/tessera/tests/rig_isolation.rs` scans the workspace for `RIG_CRATES` (`["rig", "rig_core", "rig_agent", "rig_rmcp", "rmcp"]`) and fails CI if any import appears outside `crates/tessera-llm/src`.

```mermaid
flowchart LR
    subgraph Upper["Rig-free crates"]
        Resp["GenerationResponder (tessera-worker)"]
        Gen["Generator & TesseraTurnPolicy (tessera-generation)"]
        Core["Tessera types (tessera-core)"]
    end

    subgraph Gate["CI isolation gate"]
        Test["rig_isolation.rs (RIG_CRATES)"]
    end

    subgraph Sole["tessera-llm"]
        Llm["LlmClient & run_agent_loop"]
        Rig["rig-core & rig-agent (=0.46.0)"]
    end

    Resp -->|"Route 0 (GenSpec)"| Gen
    Gen -->|"run_agent(policy)"| Llm
    Resp -.->|"Forward-only fallback + LoopResume"| Gen
    Llm -->|"Err(GenError::Resume)"| Resp
    Gen --> Core
    Llm --> Core
    Llm --> Rig
    Test -.->|"Enforces boundary"| Sole
```

`GenerationResponder::respond` (`crates/tessera-worker/src/drain/responder/mod.rs`) iterates through `resolved.routes` in forward-only order. A retryable error (`GenError::Idle`, retryable `GenError::Provider`, or `GenError::Resume`) returns a `LoopResume` containing the `TranscriptSnapshot`, accumulated reasoning, executed `ToolCallReport` entries, `tool_budget_used`, `steps`, and `usage_steps`. Before moving to the next route, the responder bills completed steps from `LoopResume::take_usage_steps` and passes the snapshot forward so answered tool rounds never re-execute. A permanent error or empty `reply_text` stops fallback immediately and settles `failed-deterministic`.

## Sans-IO multi-turn loop

`run_agent_loop` (`crates/tessera-llm/src/runner.rs`) drives Rig's sans-IO `AgentRun` state machine inside `RunSession` (`crates/tessera-llm/src/session.rs`). Domain rules stay outside `tessera-llm` behind the `TurnPolicy` trait. `TesseraTurnPolicy` (`crates/tessera-generation/src/policies.rs`) composes task gating, plan reporting, steering drains, inline compaction, recursion limits, and the tool-context budget.

```mermaid
flowchart TD
    Start["Resolve bounds (resolve.rs) & prompts (prompt_source.rs)"] --> Step{"RunSession::next_step()"}
    Step -->|"CallModel"| Before["before_model (filter tools + turn_hint)"]
    Before --> Stream["model.stream + watchdog::drain"]
    Stream --> Calls{"terminal or no ToolCall?"}
    Calls -->|"Yes"| Done["Return GenOutcome"]
    Calls -->|"No"| Record["model_response -> CallTools"]
    Record --> Step
    Step -->|"CallTools"| Reg["Optional register_task (runs first)"]
    Reg --> Plan["PlanHook::on_tool_round (report_plan)"]
    Plan --> Batch["join_all tool batch (CombinedExecutor)"]
    Batch --> Budget["Clamp <= TOOL_CONTEXT_MAX_BYTES (1,048,576)"]
    Budget --> Commit
    Commit --> After["after_tools (MidTurnSteering + inline compact)"]
    After --> Step
    Step -->|"Done"| Done
```

### Prompt resolution and assembly

Before the first model request, `GenerationResponder` loads the per-Agent prompt via `AgentPromptStore` (`crates/tessera-store/src/agent_prompt.rs`) when `agentId` is present (injecting bundled setup guidance and arming one-shot `set_agent_prompt` when uninitialized and `allowAgentPromptSetup` is `true`) and calls `PromptSource::resolve` (`crates/tessera-generation/src/prompt_source.rs`) to resolve `core`, `persona`, `tools_guide`, and `identity` prompts against Langfuse with a `CACHE_TTL` of `60s`.

`assemble_with_anchors` (`crates/tessera-generation/src/prompts.rs`) orders messages as core (plus `TOOL_GUIDANCE_BLOCK` when tools are bound), persona, tools guide, identity, per-Agent `agent_prompt`, caller `systemMessage`, summary, replayed exchanges, and incoming human turn. It emits the ambient reminder as the first `<system-reminder type="ambient">` part on the incoming human message and returns `PromptCacheAnchors` pointing at `global_system_idx`, `agent_system_idx`, and `current_turn_idx`.

### Effort, bound clamping, and step ceilings

`resolve` (`crates/tessera-generation/src/resolve.rs`) clamps every envelope ask against operator ceilings in `GenerationConfig`:

- Effort clamps downward to `effort_max` with a warning.
- Output tokens take the minimum with `max_output_tokens`.
- Temperature rides verbatim, including an explicit `0.0`.
- Total deadline (`total_ms`) clamps downward to `total_ceiling_ms`.
- Stream idle window (`idle_ms`) only tightens `idle_timeout_ms` and folds under `total_ms`.
- Recursion limit clamps downward to the operator ceiling and raises upward to `RECURSION_FLOOR` (`17`). Advisory `maxTurn` only feeds `runtime_turn_hint` text and never stops the loop.

### Concurrent tool batch and budget clamping

`TesseraTurnPolicy::execute_tools` runs any `register_task` call first (rejecting duplicates once accepted), then executes remaining pending calls concurrently through `futures::future::join_all`. `register_task` is a preference, not a hard dependency: substantive calls run even without an accepted registration, and a lone `register_task` keeps all remaining tools offered on the next turn. Results are stored by original index in `by_index` and committed in declaration order. `CombinedExecutor` (`crates/tessera-worker/src/drain/responder/tools.rs`) dispatches `register_task`, `report_plan`, `web_search`, `web_fetch`, and bound MCP tools.

After execution, `clamp_tool_budget` checks each answer against `TOOL_CONTEXT_MAX_BYTES` (`1_048_576` bytes, 1 MiB) remaining across the attempt. Oversized outputs clamp into a `tool_context_budget_exceeded` error observation so the model synthesizes from existing evidence or narrows its query. MCP results can shrink beforehand through `ToolResultSummarizer` (`crates/tessera-generation/src/summarize.rs`), which allows at most `MAX_CONCURRENT` (`2`) calls, trims input to `MAX_INPUT_BYTES` (`16_384`), caps output at `MAX_OUTPUT_BYTES` (`2_048`) and `MAX_OUTPUT_TOKENS` (`384`), and times out after `TIMEOUT` (`2s`).

### Plan reporting and mid-turn steering

Before dispatching a batch, `PlanPolicy` invokes `PlanHook::on_tool_round` (`crates/tessera-generation/src/plan.rs`). `PlanReporter` emits `OutletEvent::Tool` frames unconditionally and deduplicates `OutletEvent::Plan` lines per 1-based iteration. For MCP-only rounds with no `web_search` or `web_fetch` line source, `PlanPolicy::notify_and_reconcile` upgrades the first valid `report_plan` call outcome to accepted.

After committing each tool round, `TesseraTurnPolicy::after_tools` calls `MidTurnSteering::between_turns` (`crates/tessera-worker/src/drain/responder/tools.rs`). That boundary drains Redis steering via `drain` (`crates/tessera-store/src/steering.rs`) inside one atomic `MULTI` (`HMGET` plus `HDEL`), updates the registered task description if present, and appends `[caller steering]` user turns to `RunSession`. Appending marks `RunSession` dirty so `next_step` re-anchors `AgentRun` before the next model request. A Redis failure fails open with one warning.

## Provider dialect and wire layer

`LlmClient::model` (`crates/tessera-llm/src/providers.rs`) wraps either Rig's built-in `OPENROUTER` dialect or Tessera's `ISOQUANT` dialect inside `TesseraWire` (`crates/tessera-llm/src/wire.rs`). Rig's own stall timer uses `DEFAULT_STALL_BACKSTOP` (`300s`), while `watchdog::drain` (`crates/tessera-llm/src/watchdog.rs`) enforces the real `GenSpec::idle` window.

```mermaid
flowchart TD
    Req["CompletionRequest + turn_hint"] --> Select{"RouteService?"}
    Select -->|"OpenRouter"| OR["OPENROUTER dialect + sticky session_id"]
    Select -->|"Isoquant"| IQ["ISOQUANT dialect (reasoning_content replay)"]
    OR --> Wire["TesseraWire::encode (wire.rs)"]
    IQ --> Wire
    Wire --> Parts["Splice PROMPT_PARTS_SENTINEL (images & PDFs)"]
    Parts --> Cache{"supports_explicit_cache_control?"}
    Cache -->|"Yes (OpenRouter allowlist)"| Ephemeral["Attach ephemeral cache_control (up to 4)"]
    Cache -->|"No"| Send["HTTP SSE stream (stall_backstop = 300s)"]
    Ephemeral --> Send
    Send --> Watch["watchdog::drain (GenSpec::idle)"]
    Watch --> Usage["turn_usage (measured or estimate_cost_details)"]
```

Key wire-layer behaviors:

- `inject_turn_hint` (`crates/tessera-llm/src/providers.rs`) attaches transient `<system-reminder>` turn hints onto the typed `CompletionRequest` without storing them in `RunSession`.
- `patch_prompt_parts` (`crates/tessera-llm/src/wire.rs`) replaces `PROMPT_PARTS_SENTINEL` right before HTTP transmission so PDFs retain exact filenames and image URLs omit extra detail fields.
- `apply_prompt_cache_breakpoints` (`crates/tessera-llm/src/prompt_cache.rs`) attaches `cache_control: { "type": "ephemeral" }` to up to 4 anchors (`global_system_idx`, `agent_system_idx`, `current_turn_idx - 1`, and the latest `tool` message after `current_turn_idx`). Only OpenRouter routes matching `anthropic/`, `EXPLICIT_QWEN_MODELS`, or `openai/gpt-5.6+` receive explicit markers.
- `ISOQUANT` (`crates/tessera-llm/src/isoquant.rs`) sets `Quirks::reasoning_field = Some("reasoning_content")` and `request_id_header = Some("x-request-id")`. When Isoquant omits response cost, `turn_usage` computes fallback pricing via `estimate_cost_details`.
- `watchdog::drain` resets its deadline only on `StreamEvent::Text`, `StreamEvent::Reasoning`, or non-empty `StreamEvent::Arguments`. SSE keepalive pings never reset the idle timer.

## Bounds and policy constants

| Constant | Value | Scope | Source |
| --- | --- | --- | --- |
| `RECURSION_FLOOR` | `17` | Minimum hard tool-round step ceiling | `crates/tessera-generation/src/resolve.rs` |
| `TOOL_CONTEXT_MAX_BYTES` | `1_048_576` (1 MiB) | Per-attempt accumulated tool-output budget | `crates/tessera-generation/src/policies.rs` |
| `DEFAULT_STALL_BACKSTOP` | `300s` | Rig transport backstop stall timeout | `crates/tessera-llm/src/providers.rs` |
| `MAX_CONCURRENT` | `2` | Max concurrent MCP result summaries | `crates/tessera-generation/src/summarize.rs` |
| `MAX_INPUT_BYTES` | `16_384` (16 KiB) | Input cap for `ToolResultSummarizer` | `crates/tessera-generation/src/summarize.rs` |
| `MAX_OUTPUT_BYTES` | `2_048` (2 KiB) | Output byte cap for `ToolResultSummarizer` | `crates/tessera-generation/src/summarize.rs` |
| `MAX_OUTPUT_TOKENS` | `384` | Output token cap for `ToolResultSummarizer` | `crates/tessera-generation/src/summarize.rs` |
| `TIMEOUT` | `2s` | Inference timeout for `ToolResultSummarizer` | `crates/tessera-generation/src/summarize.rs` |
| `CACHE_TTL` | `60s` | Langfuse prompt cache TTL | `crates/tessera-generation/src/prompt_source.rs` |
| `STEERING_CAP` | `64` | Max pending steers per push | `crates/tessera-store/src/steering.rs` |
| `DEFAULT_STEERING_MAX_TEXT_BYTES` | `8192` | Max UTF-8 bytes per steering text | `crates/tessera-store/src/steering.rs` |
| `DEFAULT_STEERING_SETTLED_WINDOW_SECONDS` | `300` | Post-settle window rejecting late steers (`409`) | `crates/tessera-store/src/steering.rs` |
| `PROVIDER_NAME` | `"isoquant"` | Isoquant dialect key and telemetry name | `crates/tessera-llm/src/isoquant.rs` |
| `DEFAULT_ISOQUANT_BASE_URL` | `"https://api.isoquant.ai/v1"` | Default Isoquant Chat Completions URL | `crates/tessera-llm/src/isoquant.rs` |
| `RIG_CRATES` | `["rig", "rig_core", "rig_agent", "rig_rmcp", "rmcp"]` | Crates banned outside `tessera-llm` | `crates/tessera/tests/rig_isolation.rs` |

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| Rig isolation gate | `crates/tessera/tests/rig_isolation.rs`, `crates/tessera-llm/src/lib.rs` | `RIG_CRATES`, `names_rig`, `GenSpec`, `GenOutcome`, `GenError`, `LoopResume` |
| Responder & route fallback | `crates/tessera-worker/src/drain/responder/mod.rs`, `crates/tessera-worker/src/drain/responder/settler.rs` | `GenerationResponder`, `Responder`, `Reply`, `AttemptError`, `map_generation_error`, `build_delivered_extra` |
| Tool dispatch & steering bridge | `crates/tessera-worker/src/drain/responder/tools.rs`, `crates/tessera-store/src/steering.rs` | `CombinedExecutor`, `SearchExecutor`, `FetchExecutor`, `MidTurnSteering`, `drain`, `SteeringSession`, `STEERING_CAP`, `DEFAULT_STEERING_MAX_TEXT_BYTES`, `DEFAULT_STEERING_SETTLED_WINDOW_SECONDS` |
| Sans-IO loop driver | `crates/tessera-llm/src/runner.rs`, `crates/tessera-llm/src/session.rs` | `TurnPolicy`, `PendingCall`, `BeforeModelCtx`, `ToolBatchCtx`, `ToolBatchDecision`, `run_agent_loop`, `RunSession`, `TranscriptSnapshot` |
| Turn policies & budget | `crates/tessera-generation/src/lib.rs`, `crates/tessera-generation/src/policies.rs` | `Generator`, `LoopLimits`, `BetweenTurns`, `TesseraTurnPolicy`, `TaskGatePolicy`, `PlanPolicy`, `SteeringPolicy`, `InlineCompactPolicy`, `TOOL_CONTEXT_MAX_BYTES`, `clamp_tool_budget` |
| Resolution & ceilings | `crates/tessera-generation/src/resolve.rs` | `GenerationConfig`, `EffectiveBounds`, `ResolvedRoute`, `Resolved`, `RECURSION_FLOOR`, `resolve`, `resolve_effort` |
| Prompt serving & assembly | `crates/tessera-generation/src/prompt_source.rs`, `crates/tessera-generation/src/prompts.rs`, `crates/tessera-store/src/agent_prompt.rs` | `PromptSource`, `PromptServingConfig`, `ResolvedPrompts`, `CACHE_TTL`, `AgentPromptStore`, `assemble_with_anchors`, `AGENT_PROMPT_SETUP_GUIDANCE`, `TOOL_GUIDANCE_BLOCK`, `runtime_turn_hint` |
| Plan hooks | `crates/tessera-generation/src/plan.rs` | `PlanHook`, `PlanReporter`, `PlanToolExecutor`, `ToolRound`, `REPORT_PLAN_TOOL_NAME`, `round_line`, `emit_tool_round` |
| Tool-result summarizer | `crates/tessera-generation/src/summarize.rs` | `ToolResultSummarizer`, `SummaryRoute`, `MAX_CONCURRENT`, `MAX_INPUT_BYTES`, `MAX_OUTPUT_BYTES`, `MAX_OUTPUT_TOKENS`, `TIMEOUT` |
| Providers, dialects & wire | `crates/tessera-llm/src/providers.rs`, `crates/tessera-llm/src/isoquant.rs`, `crates/tessera-llm/src/wire.rs`, `crates/tessera-llm/src/prompt_cache.rs`, `crates/tessera-llm/src/watchdog.rs` | `LlmClient`, `OpenRouterConfig`, `DEFAULT_STALL_BACKSTOP`, `inject_turn_hint`, `Isoquant`, `ISOQUANT`, `PROVIDER_NAME`, `DEFAULT_ISOQUANT_BASE_URL`, `estimate_cost_details`, `TesseraWire`, `PROMPT_PARTS_SENTINEL`, `PromptCacheAnchors`, `supports_explicit_cache_control`, `apply_prompt_cache_breakpoints`, `drain` |
