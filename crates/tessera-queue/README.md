# `tessera-queue`

This crate moves messages through SQS Standard and stores oversized payloads in S3. It provides queue operations, not the policy for accepting or settling a message.

## Message lifecycle

- [`SqsFabric`](./src/sqs.rs) sends and receives messages, reads queue depth, changes visibility and deletes receipts. `VisibilityExtender` lets a worker renew a hold. `HeartbeatBatcher` groups visibility updates.
- [Claim checks](./src/claim_check.rs) let a large Envelope travel as a small `ClaimCheckPointer`. The [Inlet](../tessera-mcp-server/src/intake/inlet.rs) uploads the normalized bytes through `ClaimCheckStore` before enqueueing the pointer. Without a configured bucket, an oversized push is rejected.
- The [Drain](../tessera-worker/src/drain/mod.rs) resolves a pointer before generation. It owns redelivery decisions and cleanup. The [settlement path](../tessera-worker/src/drain/settle.rs) decides when to delete the object and receipt, or keep them for dead-letter redrive.

Run `cargo test -p tessera --test claim_check --test drain_units` for the local contracts. The `it_sqs_intake` and `it_sqs_drain` suites exercise [Redis and LocalStack](../../README.md#test-tiers).
