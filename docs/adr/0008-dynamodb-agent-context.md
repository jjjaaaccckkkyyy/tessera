# Store Agent context in DynamoDB

This supersedes the Redis storage decisions in ADR-0001 and ADR-0005. Server ownership and the `agentId` + `interfaceId` key in ADR-0007 still apply. No producer supplies or reads Agent context on Intake.

One item cannot hold a conversation reliably. DynamoDB limits each item to 400 KiB, and even a single turn can exceed that. Store metadata and the rolling summary separately from chunked turns in one partition. Commit both halves of a delivered pair and the metadata update in a transaction. A revision check prevents compaction from discarding a concurrent append. Expired metadata behaves as missing without waiting for DynamoDB's asynchronous TTL cleanup. An epoch isolates a recreated context from its previous turns.

Only compaction trims the history. Failed and stale outcomes never append. Redis still stores short-lived generation state, not conversation history. Switching the daemon does not copy old Redis histories. Operators must drain the old queue and migrate any required histories before cutover.
