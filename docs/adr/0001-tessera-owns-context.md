# Tessera owns agent context (load + store); envelopes carry ids only

The source daemon never stores conversation state: producers attach `context` (summary + messages) to every envelope (its ADR-0012). Tessera instead loads context from and stores it back to Redis keyed by `agentId` + `interfaceId` (ADR-0007); producers send ids plus the new human text, and tessera hydrates the rest.

## Considered Options

Carried-context envelopes (source parity, stateless daemon) vs server-owned context store.

## Consequences

Producers get simpler and envelopes get smaller, but tessera becomes stateful: context availability is now tessera's SLA, and compaction writes go straight to the store instead of a sink callback.
