# Single agentId identity (plus interfaceId); no mind/human split

The source keys state and traces by `mindId` (persona) with an optional trace-only `humanId`. Tessera collapses both into one `agentId` string used everywhere: envelope field, Redis task keys, Langfuse userId. A separate `interfaceId` names the surface the agent is interacting through (e.g. `web`) and is metadata only — it never scopes stored state.
