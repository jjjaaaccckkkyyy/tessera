# `tessera-generation`

This crate decides **what Tessera does on each turn**. [tessera-llm](../tessera-llm/README.md) drives the loop and handles provider requests. Neither the Rig state machine nor the daemon's queue lifecycle belongs here.

## From request to turn policy

[`Generator::generate_with_tools_resumed`](./src/lib.rs) assembles `TesseraTurnPolicy` from `GenerateWithToolsParams` and passes it to `LlmClient::run_agent`. `generate_with_tools` starts without a previous `LoopResume`. The [responder](../tessera-worker/src/drain/responder/mod.rs) supplies the executor, task gate, plan hook and between-turn boundary.

The [policy implementation](./src/policies.rs) combines four decisions:

| Policy | Responsibility |
| --- | --- |
| `TaskGatePolicy` | Select offered tools and check task registration before substantive work runs. |
| `PlanPolicy` | Report eligible tool rounds through the [plan hook](./src/plan.rs). |
| `SteeringPolicy` | Read caller steering through `BetweenTurns` and append it to the session. |
| `InlineCompactPolicy` | Check transcript size and replace older turns with a validated summary when needed. |

After a normal tool round, steering runs before inline compaction. The short-circuit hook drains steering without running compaction. Inline compaction affects the current `RunSession`; [post-settlement compaction](../tessera-worker/src/compaction.rs) rewrites stored Agent context.

For model inputs, start with [route resolution](./src/resolve.rs), [prompt selection](./src/prompt_source.rs), [prompt assembly](./src/prompts.rs) or [attachments](./src/attachments.rs). [Tool result summarization](./src/summarize.rs) reduces one tool result rather than the conversation history.

Run `cargo test -p tessera --test generation_loop --test generation_inflight --test plan_hook`.
