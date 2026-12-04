# Tessera owns agent context (load + store); envelopes carry ids only

The source daemon never stores conversation state: producers attach `context` (summary + messages) to every envelope (its ADR-0012). Tessera instead loads context from and stores it back to Redis keyed by `agentId` + `interfaceId` (ADR-0007); producers send ids plus the new human text, and tessera hydrates the rest.

## Considered Options

Carried-context envelopes (source parity, stateless daemon) vs server-owned context store.

## Consequences

Producers get simpler and envelopes get smaller, but tessera becomes stateful: context availability is now tessera's SLA, and compaction writes go straight to the store instead of a sink callback.

## Postprocess queue (queue_and_sink, #18)

Settled attempts also mint a `PostprocessJobV1` onto `POSTPROCESS_QUEUE_URL` (claim-check lift past the SQS inline bound, best-effort: settle never waits). The `tessera postprocess` consumer owns the token/message triggers (keep=20, token=150000, message=200) and POSTs the v2 summary delivery to the digest-proved sink. Inline settle compaction stays as the count-trigger fast path; the sink is the durable record, not a second writer — the consumer rewrites the same store key, so the two paths converge rather than fork.
