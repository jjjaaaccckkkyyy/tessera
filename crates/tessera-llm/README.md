# `tessera-llm`

This crate **runs the agent loop** and talks to OpenRouter and Isoquant. It is the only workspace crate that imports Rig. Callers use `GenSpec`, `TurnPolicy`, `GenOutcome` and `GenError` from the [public API](./src/lib.rs).

## Follow one inference leg

1. [`LlmClient::run_agent`](./src/providers.rs) takes a model specification, optional `LoopResume`, a turn policy and a streaming callback. It calls [`run_agent_loop`](./src/runner.rs).
2. The runner asks Rig's `AgentRun` for the next step. Before a model call, `TurnPolicy::before_model` selects the tools and turn hint. The provider streams deltas and returns the model response.
3. For tool calls, the runner passes `PendingCall` values to `TurnPolicy::execute_tools`. It pairs results with calls, updates the session and invokes the appropriate policy hook before continuing. A completed run returns `GenOutcome`.
4. [`RunSession`](./src/session.rs) keeps the transcript and Rig state together. When steering appends user turns or compaction replaces history, the next step rebuilds Rig's view from the updated transcript. `LoopResume` carries state between fallback legs in memory, not across daemon restarts.

## Where to change behavior

- Change the step sequence in [the runner](./src/runner.rs). Change task admission, steering or compaction in [tessera-generation](../tessera-generation/README.md). The [worker responder](../tessera-worker/src/drain/responder/mod.rs) owns route fallback.
- Change typed request preparation in [providers](./src/providers.rs), provider-specific behavior in [Isoquant](./src/isoquant.rs), and outgoing HTTP adaptations in [wire](./src/wire.rs). [Prompt caching](./src/prompt_cache.rs) and [idle detection](./src/watchdog.rs) have separate modules.

Run `cargo test -p tessera --test hermetic generation_loop generation_isoquant` and `cargo test -p tessera --test rig_isolation`. The isolation test enforces [ADR-0003](../../docs/adr/0003-rig-generation-loop.md).
