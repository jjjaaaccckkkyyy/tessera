# Generation loop on rig (pinned, isolated behind one module)

The source generation loop is LangGraph + LangChain. Tessera uses `rig` (exact version pinned): its `AgentRunner` multi-turn loop, typed tools, `rmcp` MCP integration, and OTel/Langfuse tracing cover the port's needs. All `rig` contact lives behind one module so a hand-rolled (`async-openai`) or `genai`-leg swap stays possible, and an early spike must prove the OpenRouter effort/routing fields and the idle-watchdog-over-stream pattern before the core slice commits to it.

## Considered Options

`rig` vs `genai` as a thin inference leg vs hand-rolled `async-openai` loop. `rig` won on tool-loop + MCP + tracing coverage; the isolation module caps its pre-1.0 churn risk.
