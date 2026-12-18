# Context store: append-on-deliver, trim-on-compact, lock-free

The Redis value per `agentId` + `interfaceId` (ADR-0007) mirrors the assembler input `{summary, messages[]}`. Only settled delivered pairs (human + AI) append; failed or stale attempts never touch the store. The 200-message cap is enforced by compaction, not on write — writes append freely. Contexts expire after 30 idle days; both cap and TTL are operator knobs. Concurrent generations on one agent + interface append independently with no locking and undefined interleave order, extending the no-ordering ruling to the store.

Postprocess (#18) rewrites the same key through the consumer's gate → compact → sink path; the store never holds two summaries for one pair, and the sink delivery echoes the stored split (anchor index, evicted/kept counts).
