# Single agentId identity (plus interfaceId); no mind/human split

The source keys state and traces by `mindId` (persona) with an optional trace-only `humanId`. Tessera collapses both into one `agentId` string used everywhere: envelope field, Redis task keys, Langfuse userId. A separate `interfaceId` names the surface the agent is interacting through (e.g. `web`); it keys Agent context alongside `agentId` (ADR-0007) and is otherwise metadata for prompts and traces.
