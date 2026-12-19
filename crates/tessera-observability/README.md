# `tessera-observability`

This crate records attempts, inference legs, tool rounds and compaction in OpenTelemetry traces for Langfuse. It also masks sensitive parts of exported model inputs.

## Follow a trace

- [Daemon startup](../tessera/src/daemon.rs) constructs `Tracer` and installs its tracing layer. `Tracer::disabled` supports runs without an exporter.
- In [tracing](./src/tracing.rs), `Tracer::begin_attempt` creates the parent attempt. The [responder](../tessera-worker/src/drain/responder/mod.rs) uses `Attempt::attach_to_tracing_span` to put the generation leg and Rig spans under it. An attempt can settle or be abandoned.
- `Tracer::write_compaction` records compaction separately. Use the [public exports](./src/lib.rs) rather than importing the private tracing module.

## What gets masked

[Masking](./src/mask.rs) handles ambient context and data URLs. `LANGFUSE_MASK_AMBIENT` defaults to `on`. Export masking is not a general log scrubber. Keep credentials out of span fields, logs and errors at the source.

Run `cargo test -p tessera --test observability_tracing --test observability_mask --test responder_tracing` to check trace relationships and masking without a live Langfuse account.
