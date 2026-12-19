# `tessera-sim`

This crate runs one-shot and interactive `tessera simulate` sessions. The executable lives in [tessera](../tessera/README.md). Its [simulator entry point](../tessera/src/simulate.rs) chooses the mode and supplies the local runtime when needed.

| Mode | Request and reply path |
| --- | --- |
| Local | With no Intake URL, the daemon crate starts a loopback Intake and a private callback receiver. `SessionMemory` holds conversation history in process. No Redis, SQS or DynamoDB is required. Model requests still need a provider or a test server. |
| External | Supply `SIMULATOR_INTAKE_URL`, `SIMULATOR_ACCESS_TOKEN` and the ID of an Agent owned by that caller. The simulator registers an Outlet and consumes SSE from the daemon. It does not need a local model key or callback port. |

## Where to start

- [Arguments](./src/args.rs) define `SimulateArgs`. [Session handling](./src/lib.rs) validates the launch settings, parses slash commands, submits Envelopes and displays results.
- [Attachments](./src/attachments.rs) manages local files for a push. [SSE handling](./src/sse.rs) parses event frames and resumes from the last complete event on reconnect.
- See the [CLI reference](../../docs/configuration.md#tessera-simulate) for options and the [Outlet guide](../tessera-transport/README.md) for replay semantics.

Run `cargo test -p tessera-sim` for session and protocol tests. Run `cargo test -p tessera --test simulate --test cli` for the executable and loopback behavior.
