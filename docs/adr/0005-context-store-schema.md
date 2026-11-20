# Context store: append-on-deliver, trim-on-compact, lock-free

The Redis value per `agentId` + `conversationId` mirrors the assembler input `{summary, messages[]}`. Only settled delivered pairs (human + AI) append; failed or stale attempts never touch the store. The 200-message cap is enforced by compaction, not on write — writes append freely. Conversations expire after 30 idle days; both cap and TTL are operator knobs. Concurrent generations on one conversation append independently with no locking and undefined interleave order, extending the no-ordering ruling to the store.
