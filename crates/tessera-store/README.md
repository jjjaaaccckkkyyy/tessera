# `tessera-store`

Use this crate for conversation history and the state shared by Intake and Drain workers. Choose the store by the lifetime and identity of the data.

| State | Key and behavior |
| --- | --- |
| [Agent context](./src/context.rs) | `ContextStore::dynamodb` loads the summary and recent turns by `agentId` plus `interfaceId`. A delivered human and AI pair appends atomically. Compaction checks the revision before trimming. |
| [Generation record](./src/record.rs) | A Redis hash per `messageId` holds settlement status, pending steering and usage fields. |
| [Steering](./src/steering.rs) | Intake appends caller instructions; generation drains them at a turn boundary. |
| [Task registry](./src/task.rs) | Redis indexes active tasks by Agent. `TaskToolExecutor` implements the registration tool and the shared `TaskGate` contract. |
| [Usage ledger](./src/usage.rs) | Accumulates billed steps across attempts. A missing usage frame prevents reporting a partial total as complete. |

`SessionMemory` keeps local simulator exchanges in process. It is not a persistent backend. [tessera-auth](../tessera-auth/README.md) stores identities and grants in a separate table. [tessera-transport](../tessera-transport/README.md) owns replayable Outlet events.

See [the context storage guide](CONTEXT.md) for table keys, chunking, transaction limits and idle expiry. The [Redis client](./src/redis_client.rs) checks server compatibility at startup.

Run `cargo test -p tessera-store --lib` for local checks. With a [LocalStack endpoint](../../README.md#test-tiers), run `cargo test -p tessera-store --features it-dynamodb --test dynamodb_context`.
