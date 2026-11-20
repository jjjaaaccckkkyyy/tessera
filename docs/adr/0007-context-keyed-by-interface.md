# Agent context keyed by agentId + interfaceId; no conversationId

Producers no longer send a `conversationId`, so the envelope carries only agent, interface, and message ids. Each agent keeps one rolling Agent context per Interface, stored under `agentId` + `interfaceId`, so `interfaceId` now scopes stored state where ADR-0002 originally made it metadata only. We chose this over a single per-agent context because surfaces such as web and discord carry different exchanges that should not interleave, and over keeping `conversationId` because producers would otherwise have to mint and track thread ids that tessera never needed beyond the store key.

## Consequences

A producer that wants separate threads on one surface must use distinct agents or interfaces; there is no cross-interface join. Concurrency on one agent + interface follows ADR-0005 (lock-free, undefined order).
