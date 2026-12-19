# `tessera-core`

This crate defines the data that Intake, generation, tools and settlement exchange. Start with the [module list](./src/lib.rs) when a change affects more than one crate.

## Shared contracts

- [Envelope](./src/envelope/mod.rs): `validate_envelope` checks and normalizes a v1 payload. The resulting `Envelope` exposes IDs, message content and inference settings. [Attachment validation](./src/envelope/attachments.rs) is separate. Producers never supply Agent context.
- [Tool contracts](./src/tools.rs): `ToolSpec` describes a tool, `ToolExecutor` runs calls and `ToolOutcome` carries results. `TaskGate` answers registration questions independently of tool execution.
- [Shared types](./src/types.rs), [effort](./src/effort.rs) and [keys](./src/keys.rs) define values and key names used across crates. Persistence lives in [tessera-store](../tessera-store/README.md).

## Delivery

[`Outlet`](./src/outlet.rs) turns plan events and terminal `CallbackBody` values into deliveries. `Outlet::streaming` uses [tessera-transport](../tessera-transport/README.md) and reads back the saved reply on retries. `Outlet::new` uses [signed HTTP callbacks](./src/digest_proof.rs) for local simulation and tests. The shared schema supports both paths, but [HTTP Intake](../tessera-http/src/intake/access.rs) defaults to a streaming SSE `outletId` and rejects `replyTo`.

Run `cargo test -p tessera --test envelope --test attachments --test sse_delivery`. The [schema oracle](../../scripts/envelope-oracle/schema.ts) supplies the reference behavior for the [Envelope cases](../tessera/tests/fixtures/envelope_cases.json).
