# Operator-owned Outlet service registry over stream sinks

This amends ADR-0009. OAuth 2.1 and session Intake authorization, SQS Standard, S3 claim checks, visibility heartbeats, the delivery cap, and 24-hour SSE replay stay in place.

Replacing the hardcoded two-variant `Outlet` with an operator-owned **Outlet registry** lets operators plug in streaming delivery backends, including non-replayable push sinks, without opening caller-supplied URLs or breaking the SSRF boundary. Envelopes select a registered service by name with `outlet: { service, target? }` and default to `sse`. This replaces `outletId`, `PreferredOutlet`, and `replyTo`.

`tessera-http` validates `outlet.service` and `outlet.target` at Intake against a secret-free **Outlet catalog** configured by `OUTLET_CATALOG_JSON` (`crates/tessera-core/src/outlet/catalog.rs`, `crates/tessera-http/src/config.rs`). The `sse` service is always enabled, and catalog target rules forbid URL-shaped keys (`url`, `callbackUrl`, `webhookUrl`, `replyTo`). Worker-only sink credentials stay out of `tessera-http`. Sending `Accept: text/event-stream` for a non-`sse` service fails fast with HTTP `406`. All-in-one `tessera run` builds its catalog with `OutletCatalog::from_registry` so Intake and Worker cannot drift.

Inside `tessera-worker`, `OutletRegistry::open_stream` wraps each sequential `Box<dyn OutletSink>` in a concrete `OutletStream` owned by Drain (`crates/tessera-core/src/outlet/registry.rs`). Drain passes a cloneable synchronous `OutletEmitter` into generation for `FnMut(Delta)` and `PlanHook`. Intermediate frames use a bounded FIFO `mpsc` channel (`OUTLET_CHANNEL_CAPACITY`, default `256`) and drop when full instead of stalling generation. A dedicated `oneshot` control channel lets `finish(self, body)` drain queued frames within `flush_timeout` (`OUTLET_FLUSH_TIMEOUT_MS`, default `250` ms) and apply `reportPlan`, retry, backoff, and `CancellationToken` rules once in one place.

Intermediate `send()` errors are best-effort. Terminal errors follow fixed settlement rules in `crates/tessera-worker/src/drain/mod.rs` and `crates/tessera-worker/src/drain/settle.rs`. `OutletError::UnknownService` on open abandons the SQS message for rolling-deploy redelivery, and the delivery cap of 8 still poisons stuck messages to the DLQ. `OutletError::Permanent` on open or finish skips context append, marks the record poisoned, and deletes the SQS message. `OutletError::Cancelled` and `OutletError::Retryable` return early without writing `terminalBodyJson`, appending context, marking settled, or deleting SQS. `OutletError::Exhausted` settles only when `capabilities().settle_on_exhausted` is true.

To keep redeliveries safe across replayable and push-only services, Drain saves `terminalBodyJson` with `HSETNX` and `EXPIRE` in `tessera:gen:<messageId>` (`crates/tessera-store/src/record.rs`) after `finish()` succeeds. A later redelivery short-circuits when `status` is `settled` (SQS and S3 cleanup only) or when `terminalBodyJson` is present (resume post-finish settlement without re-running the LLM). `StreamOpen` carries `attempt_id` only, and terminal `CallbackBody` keeps `message_id`.

## Considered options

- Direct `Box<dyn OutletStream>` async trait pair. Rejected after prototyping because slow-consumer flush timeouts lost stream ownership inside the caller pump task and duplicated retry policy in each backend.
- Single-method `run_stream(rx, cancel)` channel actor. Rejected after prototyping because sharing one bounded `mpsc` between deltas and terminal finish stalled terminal delivery behind slow buffered frames.
- Caller-supplied webhook URLs or `replyTo`. Rejected because they violate the ADR-0009 SSRF boundary.

## Consequences

- `POST /v1/envelopes` and `PromptSubmission` take `outlet: { service, target? }` and reject removed root keys `outletId`, `PreferredOutlet`, `preferredOutlet`, and `replyTo` with HTTP `400`. `202 Accepted` returns the normalized `outlet` object without top-level `outletId`.
- If a worker crashes after a push-only sink accepts `finish()` and before `HSETNX terminalBodyJson` commits in Redis, SQS redelivery re-runs generation.
- Legacy loopback `callback` stays opt-in on `tessera-worker` via `CALLBACK_URL` and `CALLBACK_SECRET` (or test registration through `OutletRegistry::register`) and supports `OutletCapabilities::settle_on_exhausted`. `tessera run` still refuses `CALLBACK_URL` and `CALLBACK_SECRET` as retired unified-daemon settings.
