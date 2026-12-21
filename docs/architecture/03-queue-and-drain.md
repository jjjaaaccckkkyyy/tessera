# Queue and drain

This reference documents the SQS Standard queue, S3 claim-check offloading, Drain receive loops, visibility heartbeat holds, and pre-generation gates.
See [Index](README.md) for the full documentation map and [Settlement and recovery](04-settlement-and-recovery.md) for post-generation commit behavior.
The shipped SQS and S3 substrate is recorded in [ADR-0004](../adr/0004-queue-substrate-sqs-s3.md).

## SQS Standard and S3 claim-check flow

The Inlet sends normalized envelopes up to `SQS_INLINE_BYTES` (`1_048_576` bytes) directly to SQS Standard.
Larger envelopes up to `CLAIM_CHECK_MAX_BODY_BYTES` (`16_777_216` bytes) upload to S3 under `CLAIM_CHECK_PREFIX` (`"tessera-envelopes/"`), and a compact `ClaimCheckPointer` rides SQS instead.
Both `ClaimCheckStore::put` and `ClaimCheckStore::get` share an SDK retry cap of `3` attempts (`RetryConfig::standard().with_max_attempts(3)`).
`ClaimCheckStore::delete` enforces `CLAIM_CHECK_DELETE_TIMEOUT` (`5s`) and lets the bucket lifecycle reap leftovers when S3 stalls.

The wire shape of `ClaimCheckPointer` uses camelCase keys.

```json
{
  "v": 1,
  "claimCheck": true,
  "bucket": "example-bucket",
  "key": "tessera-envelopes/<encoded-or-sha256>.json",
  "generationId": "gen-123",
  "agentId": "agent-1",
  "interfaceId": "web",
  "bytes": 1572864
}
```

`claim_check_key` encodes the `generationId` with URI-component escaping, or switches to `sha256-<hex>` when the encoded string exceeds `512` bytes (`ENCODED_ID_MAX`) or equals `"."` or `".."`.

```mermaid
flowchart TD
    A["Inlet receives normalized envelope"] --> B{"bytes > SQS_INLINE_BYTES (1_048_576)?"}
    B -->|No| C["Send inline JSON body to SQS Standard"]
    B -->|Yes| D{"ClaimCheckStore configured?"}
    D -->|No| E["Return InletOutcome::Oversize"]
    D -->|Yes| F["S3 PutObject (30s timeout, max 3 retries)"]
    F --> G["Send ClaimCheckPointer (v=1, claimCheck=true) to SQS"]
    C --> H["Drain receives SQS message"]
    G --> H
    H --> I{"Valid pointer schema and key?"}
    I -->|No| J["Delete SQS pointer"]
    I -->|Yes| K{"Store configured and bucket matches?"}
    K -->|No| L["Abandon SQS for redelivery"]
    K -->|Yes| M["S3 GetObject (15s timeout, max 16_777_216 bytes)"]
    M --> N{"Fetch and hydrate succeed?"}
    N -->|"Oversize or hydrate mismatch"| O["Delete S3 (5s timeout) and SQS"]
    N -->|"Transient fetch error"| P["Abandon SQS or mark_poison past cap"]
```

In `process_pointer`, Drain handles claim-check pointer and fetch failures with four distinct outcomes.

- Schema failures (`parse_pointer` returns `None`) and key mismatches (`pointer.key != claim_check_key(&pointer.generation_id)`) delete the SQS pointer immediately.
- Missing `shared.store` or bucket mismatch abandons the SQS message with no delete so a correctly configured worker can redrive it.
- Oversize objects (`ClaimCheckFetchError::Oversize`) and hydration failures (byte-length mismatch, invalid JSON, invalid envelope, or `generationId`/`agentId`/`interfaceId` mismatch) delete both the S3 object (best-effort `5s` timeout) and the SQS message.
- Transient fetch failures (`ClaimCheckFetchError::Transient`, including `CLAIM_CHECK_FETCH_TIMEOUT` at `15s`) abandon the SQS message while `delivery <= DELIVERY_CAP`, and call `mark_poison` once `delivery > DELIVERY_CAP`.

`mark_poison` writes `status = "settled"`, `verdict = "failed"`, `settledAtMs`, and `EXPIRE` directly to Redis.
It posts nothing to any outlet and leaves the SQS pointer undeleted so the queue redrive policy sends it to the DLQ.

## Drain loop, heartbeat hold, and redelivery gate

`start` spawns `DRAIN_LOOPS` (`4`) polling tasks sharing one `DispatchPool` semaphore sized to `generation_concurrency` (default `4`).
Each loop acquires a permit before calling `SqsFabric::receive`, so a saturated pool leaves excess messages on SQS rather than holding them invisible in memory.

While an attempt executes, `Hold` refreshes message visibility every `SQS_HEARTBEAT_INTERVAL` (`10s`) via `HeartbeatBatcher`, which coalesces up to `HEARTBEAT_BATCH_CHUNK` (`10`) distinct handles over `HEARTBEAT_BATCH_WINDOW` (`50ms`).
A `seconds == 0` release flushes the batch immediately without waiting for the window.
The hold starts before the S3 fetch for claim-check messages and right before `run_generation` for inline messages.

```mermaid
flowchart TD
    L1["4 drain loops acquire DispatchPool permit (default 4)"] --> L2["SQS long-poll receive (wait 10s, visibility 30s)"]
    L2 --> L3{"Stale by queuedAt or SentTimestamp (> 120s)?"}
    L3 -->|Yes| L4["settle_without_generation (Disposition::Delete)"]
    L3 -->|No| L5{"receive_count > DELIVERY_CAP (8)?"}
    L5 -->|Yes| L6["9th receive settles delivery-cap-exceeded (KeepForRedrive)"]
    L5 -->|No| L7["If delivery > 1, clear_stale_steering"]
    L7 --> L8["Start Hold (beat 10s, deadline 210s, cancel token)"]
    L8 --> L9["HMGET gen:<generationId> status terminalBodyJson"]
    L9 --> L10{"Redelivery state?"}
    L10 -->|"status == settled"| L11["Delete S3 (if any) and SQS only"]
    L10 -->|"terminalBodyJson valid"| L12["resume_post_finish_settle (skip LLM)"]
    L10 -->|"Redis error"| L13["Abandon SQS and release Hold"]
    L10 -->|Fresh| L14["Open stream, load context, run Responder"]
    L8 -.->|"HoldLoss or 15s grace expired"| L15["Cancel attempt and release visibility 0"]
```

`stale_bound` checks both the producer `queuedAt` RFC 3339 timestamp and the SQS `SentTimestamp` attribute against `envelope_max_age_ms` (default `120_000`).
Checking both prevents producer clock skew from bypassing expiry.

`SQS_MAX_RECEIVE_COUNT` is `9` (`DELIVERY_CAP + 1`).
Deliveries `1` through `8` execute generation normally.
Delivery `9` settles `delivery-cap-exceeded` with `Disposition::KeepForRedrive` so SQS moves the message to the DLQ for audit after settlement.

`Hold` cancels its `on_lost` token and refuses settlement under any of three `HoldLoss` conditions.

- `HoldLoss::Deadline` fires when elapsed time reaches `hold_deadline` (`generation_total_ceiling_ms + 30_000`, default `210_000` ms).
- `HoldLoss::SenderFault` fires on a non-throttled 4xx SQS response (for example an expired receipt handle).
- `HoldLoss::VisibilityMargin` fires when a failed heartbeat leaves less than one `SQS_HEARTBEAT_INTERVAL` (`10s`) before visibility expires.

During shutdown, `DrainHandle::shutdown` cancels polling, awaits loop exit, and waits up to `shutdown_grace_ms` (default `15_000`) for `DispatchPool::quiesce`.
Past the grace window, it cancels in-flight attempts and releases every tracked receipt in `unsettled` at visibility `0` within `CANCEL_RELEASE_BUDGET` (`3s`).

## Stream open and context load gate

After `read_redelivery_state` returns `RedeliveryState::Fresh`, `run_generation` opens an `OutletStream` before loading DynamoDB context.
If `ContextLoader::load` fails, Drain aborts the opened stream and abandons SQS instead of falling back to an empty context.

```mermaid
flowchart TD
    G1["Fresh delivery enters run_generation"] --> G2["outlet_registry.open_stream(StreamOpen, cancel)"]
    G2 --> G3{"open_stream result?"}
    G3 -->|"Err(UnknownService)"| G4["Abandon SQS for rolling-deploy redelivery"]
    G3 -->|"Err(Permanent)"| G5["mark_poison_and_cleanup (Disposition::Delete)"]
    G3 -->|"Err(other)"| G6["Abandon SQS for redelivery"]
    G3 -->|Ok| G7["context_loader.load(ContextKey)"]
    G7 --> G8{"load result?"}
    G8 -->|"Err or cancelled"| G9["stream.abort() and abandon SQS (no empty context)"]
    G8 -->|Ok| G10["responder.respond with LoadedContext and emitter"]
```

In `run_generation`, `OutletError::UnknownService` abandons the SQS message so a worker running a newer build can pick it up during a rolling deploy.
In `settle_without_generation` (stale drop and 9th-delivery cap), `OutletError::UnknownService` calls `mark_poison_and_cleanup` instead so the expired message does not loop through another `8` deliveries.

A corrupt `terminalBodyJson` value in Redis is logged and treated as `RedeliveryState::Fresh`.
If `clear_stale_steering` fails on a redelivery (`delivery > 1`), Drain abandons the message before starting a `Hold` (or releases the existing `Hold` on the claimed path).

## Bounds and Redis generation record fields

| Constant or field | Value | Purpose | Source file |
| --- | --- | --- | --- |
| `SQS_INLINE_BYTES` | `1_048_576` | Max inline SQS message body in bytes | `crates/tessera-queue/src/claim_check.rs` |
| `CLAIM_CHECK_MAX_BODY_BYTES` | `16_777_216` | Max claim-check envelope body in bytes | `crates/tessera-queue/src/claim_check.rs` |
| `CLAIM_CHECK_PREFIX` | `"tessera-envelopes/"` | S3 key prefix for uploaded envelopes | `crates/tessera-queue/src/claim_check.rs` |
| `ENCODED_ID_MAX` | `512` | Max URI-encoded ID length before SHA-256 fallback | `crates/tessera-queue/src/claim_check.rs` |
| `CLAIM_CHECK_PUT_TIMEOUT` | `30s` | S3 upload timeout | `crates/tessera-queue/src/claim_check.rs` |
| `CLAIM_CHECK_FETCH_TIMEOUT` | `15s` | S3 download timeout | `crates/tessera-queue/src/claim_check.rs` |
| `CLAIM_CHECK_DELETE_TIMEOUT` | `5s` | Best-effort S3 delete timeout | `crates/tessera-queue/src/claim_check.rs` |
| `CLAIM_CHECK_REGION_PROBE_TIMEOUT` | `5s` | `GetBucketLocation` startup probe timeout | `crates/tessera-queue/src/claim_check.rs` |
| `HEARTBEAT_BATCH_CHUNK` | `10` | Max handles per `ChangeMessageVisibilityBatch` | `crates/tessera-queue/src/sqs.rs` |
| `HEARTBEAT_BATCH_WINDOW` | `50ms` | Batcher linger window for non-urgent beats | `crates/tessera-queue/src/sqs.rs` |
| `DELIVERY_CAP` | `8` | Deliveries allowed to run generation | `crates/tessera-worker/src/drain/mod.rs` |
| `SQS_MAX_RECEIVE_COUNT` | `9` | Queue redrive `maxReceiveCount` (`DELIVERY_CAP + 1`) | `crates/tessera-worker/src/drain/mod.rs` |
| `SQS_VISIBILITY_TIMEOUT_SECONDS` | `30` | SQS visibility window per receive or beat | `crates/tessera-worker/src/drain/mod.rs` |
| `SQS_HEARTBEAT_INTERVAL` | `10s` | Interval between `Hold` visibility extensions | `crates/tessera-worker/src/drain/mod.rs` |
| `SQS_RECEIVE_WAIT_SECONDS` | `10` | SQS long-poll wait seconds | `crates/tessera-worker/src/drain/mod.rs` |
| `DRAIN_LOOPS` | `4` | Concurrent long-poll receiver tasks | `crates/tessera-worker/src/drain/mod.rs` |
| `DRAIN_ERROR_BACKOFF` | `1s` | Sleep after a failed SQS receive pass | `crates/tessera-worker/src/drain/mod.rs` |
| `CANCEL_RELEASE_BUDGET` | `3s` | Budget to release receipts at visibility `0` on grace expiry | `crates/tessera-worker/src/drain/mod.rs` |
| `generation_concurrency` | `4` | Default `DispatchPool` capacity | `crates/tessera-worker/src/config/args.rs` |
| `envelope_max_age_ms` | `120_000` | Default `stale_envelope_ms` cutoff | `crates/tessera-worker/src/config/args.rs` |
| `message_state_ttl_seconds` | `3600` | Default `record_ttl_seconds` (`DEFAULT_SEEN_TTL_SECONDS`) | `crates/tessera-worker/src/config/args.rs` |
| `context_idle_ttl_seconds` | `2_592_000` | Default 30-day context idle TTL | `crates/tessera-worker/src/config/args.rs` |
| `generation_total_ceiling_ms` | `180_000` | Default total generation ceiling (`hold_deadline` is `210_000` ms) | `crates/tessera-worker/src/config/args.rs` |
| `shutdown_grace_ms` | `15_000` | Default grace period before force-cancelling attempts | `crates/tessera-worker/src/config/args.rs` |

All Redis keys use `DEFAULT_KEY_PREFIX` (`"tessera:"`) in production.

| Key or hash field | Pattern or name | Purpose | Source file |
| --- | --- | --- | --- |
| `seen` | `<prefix>intake:seen:<generationId>` | Intake dedupe claim (`claim:<token>`) or committed mark (`1`) | `crates/tessera-core/src/keys.rs` |
| `generation_record` | `<prefix>gen:<generationId>` | Per-push hash for usage, steering, and settle state | `crates/tessera-core/src/keys.rs` |
| `task_index` | `<prefix>task:<agentId>` | Set of active `generationId` values for an agent | `crates/tessera-core/src/keys.rs` |
| `task_entry` | `<prefix>task:<agentId>:<generationId>` | Per-task metadata entry retired at settle | `crates/tessera-core/src/keys.rs` |
| `context` | `<prefix>context:<agentId>:<sessionId>` | Session-scoped agent context key | `crates/tessera-core/src/keys.rs` |
| `GENERATION_RECORD_USAGE_FIELDS` | `inputTokens`, `outputTokens`, `totalTokens`, `steps`, `costNanoUsd`, `costedSteps`, `cachedInputTokens`, `estimatedSteps`, `missingSteps` | Nine usage counter fields | `crates/tessera-store/src/record.rs` |
| `GENERATION_RECORD_STEERING_COUNT_FIELD` | `steeringCount` | Pending steering entry count | `crates/tessera-store/src/record.rs` |
| `GENERATION_RECORD_STEERING_JSON_FIELD` | `steeringJson` | JSON array of pending steering entries | `crates/tessera-store/src/record.rs` |
| `GENERATION_RECORD_STATUS_FIELD` | `status` | Absent while live, then `settling`, then `settled` | `crates/tessera-store/src/record.rs` |
| `GENERATION_RECORD_VERDICT_FIELD` | `verdict` | Outcome string (`accomplished`, `expired`, `failed`) | `crates/tessera-store/src/record.rs` |
| `GENERATION_RECORD_SETTLED_AT_FIELD` | `settledAtMs` | Epoch ms written when settled | `crates/tessera-store/src/record.rs` |
| `GENERATION_RECORD_TERMINAL_BODY_FIELD` | `terminalBodyJson` | Canonical `CallbackBody` JSON latched via `HSETNX` | `crates/tessera-store/src/record.rs` |

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| SQS fabric and batcher | `crates/tessera-queue/src/sqs.rs` | `SqsFabric`, `HeartbeatBatcher`, `VisibilityExtender`, `VisibilityError`, `Received`, `HEARTBEAT_BATCH_CHUNK`, `HEARTBEAT_BATCH_WINDOW` |
| S3 claim check | `crates/tessera-queue/src/claim_check.rs` | `ClaimCheckStore`, `ClaimCheckPointer`, `ClaimCheckFetchError`, `claim_check_key`, `SQS_INLINE_BYTES`, `CLAIM_CHECK_MAX_BODY_BYTES`, `CLAIM_CHECK_PREFIX`, `CLAIM_CHECK_DELETE_TIMEOUT`, `CLAIM_CHECK_FETCH_TIMEOUT`, `CLAIM_CHECK_PUT_TIMEOUT`, `CLAIM_CHECK_REGION_PROBE_TIMEOUT` |
| Drain loop and gates | `crates/tessera-worker/src/drain/mod.rs` | `DrainParts`, `DrainHandle`, `DrainKnobs`, `start`, `stale_bound`, `process_pointer`, `hydrate`, `mark_poison`, `settle_without_generation`, `read_redelivery_state`, `run_generation`, `DELIVERY_CAP`, `SQS_MAX_RECEIVE_COUNT`, `DRAIN_LOOPS` |
| Dispatch pool | `crates/tessera-worker/src/drain/pool.rs` | `DispatchPool`, `acquire`, `quiesce` |
| Visibility hold | `crates/tessera-worker/src/drain/hold.rs` | `Hold`, `HoldKnobs`, `HoldLoss`, `start`, `loss`, `release` |
| Worker config | `crates/tessera-worker/src/config/mod.rs` | `WorkerArgs`, `WorkerConfig`, `from_args` |
| Redis keys and record | `crates/tessera-core/src/keys.rs`, `crates/tessera-store/src/record.rs` | `Keys`, `DEFAULT_KEY_PREFIX`, `GENERATION_RECORD_STATUS_FIELD`, `GENERATION_RECORD_SETTLING_STATUS`, `GENERATION_RECORD_SETTLED_STATUS`, `GENERATION_RECORD_VERDICT_FIELD`, `GENERATION_RECORD_SETTLED_AT_FIELD`, `GENERATION_RECORD_TERMINAL_BODY_FIELD`, `GENERATION_RECORD_USAGE_FIELDS` |
