# Settlement and recovery

This reference documents the settle-once commit sequence, crash recovery from `terminalBodyJson`, generation record states, and `OutletError` handling.
See [Index](README.md) for the full documentation map and [Queue and drain](03-queue-and-drain.md) for pre-generation gating.
Relevant ADRs are [ADR-0004](../adr/0004-queue-substrate-sqs-s3.md) and [ADR-0005](../adr/0005-context-store-schema.md).

## `settle()` decision tree

`settle()` in `crates/tessera-worker/src/drain/settle.rs` marks the generation record `settling` before invoking `OutletStream::finish`, latches the canonical terminal body with `HSETNX` when `finish` succeeds, and delegates durability and cleanup to `resume_post_finish_settle`.
If `stream.finish` returns `OutletError::Exhausted` and the outlet service declares `settle_on_exhausted == true`, Drain proceeds to `resume_post_finish_settle` with `body` directly and skips the `terminalBodyJson` `HSETNX` write.

```mermaid
flowchart TD
    S1["MULTI HSET status=settling + EXPIRE"] --> S2{"settling MULTI ok?"}
    S2 -->|No| S3["stream.abort() and leave SQS"]
    S2 -->|Yes| S4["stream.finish(body)"]
    S4 --> S5{"finish result?"}
    S5 -->|Ok| S6["canonical = terminal.canonical or body"]
    S6 --> S7["MULTI HSETNX terminalBodyJson + EXPIRE (warn on err)"]
    S5 -->|"Cancelled, Retryable, or UnknownService"| S8["Return and leave SQS for redelivery"]
    S5 -->|Permanent| S9["mark_poison_and_cleanup"]
    S5 -->|Exhausted| S10{"capabilities.settle_on_exhausted?"}
    S10 -->|No| S11["Return and leave SQS for redelivery"]
    S10 -->|Yes| S12["Continue with body (skip HSETNX)"]
    S7 --> S13["append_settled_pair (delivered only; err leaves SQS)"]
    S12 --> S13
    S13 --> S14["settle_marks MULTI (err leaves SQS)"]
    S14 --> S15["Delete S3 (5s) and SQS if Disposition::Delete"]
    S15 --> S16["compact_settled (best-effort)"]
```

When `disposition` is `Disposition::KeepForRedrive` (the 9th-delivery cap settle), `resume_post_finish_settle` skips both the S3 delete and the SQS delete so the queue redrive policy moves the message and pointer to the DLQ.
`Compactor::compact_settled` runs after cleanup on a best-effort basis and logs a warning without failing settlement if compaction errors.

`settle_marks` runs inside one atomic Redis `MULTI` and executes six commands together.

- `HMGET` reads `steeringJson` so the drained entry count reflects entries rather than deleted hash fields.
- `HSET` writes `status = "settled"`, `verdict`, and `settledAtMs`.
- `HDEL` removes `steeringCount` and `steeringJson`.
- `SREM` removes `generationId` from `task:<agentId>`.
- `DEL` removes `task:<agentId>:<generationId>`.
- `EXPIRE` refreshes the generation record TTL (`record_ttl_seconds`, default `3600`).

## Settle-once commit and crash recovery sequence

A replayable outlet such as `SseService` returns `TerminalReceipt { canonical: Some(stored), .. }` so every redelivery converges on the exact stored `CallbackBody`.
`CallbackService` returns `canonical: None`, so Drain latches the `CallbackBody` it sent.
If the worker crashes after `HSETNX terminalBodyJson` commits and before `settle_marks` completes, the next SQS delivery sees `RedeliveryState::ResumePostFinish` and jumps straight to `resume_post_finish_settle` without re-running generation.

```mermaid
sequenceDiagram
    participant Drain
    participant Redis as "Redis (gen record)"
    participant Outlet as "OutletStream"
    participant DynamoDB as "DynamoDB (ContextStore)"
    participant S3 as "S3 (ClaimCheckStore)"
    participant SQS as "SQS (SqsFabric)"
    participant Compactor

    alt Happy path (fresh settle)
        Drain->>Redis: "MULTI HSET status=settling + EXPIRE"
        Drain->>Outlet: "stream.finish(body)"
        Outlet-->>Drain: "TerminalReceipt (canonical)"
        Drain->>Redis: "MULTI HSETNX terminalBodyJson + EXPIRE"
    else Crash resume (terminalBodyJson already latched)
        Drain->>Redis: "HMGET gen:<generationId> status terminalBodyJson"
        Redis-->>Drain: "status != settled, canonical JSON"
        Note over Drain,Outlet: "Skips LLM generation and stream.finish"
    end

    Drain->>DynamoDB: "append_settled_pair (delivered only)"
    Drain->>Redis: "settle_marks MULTI (status=settled, verdict, steering, task, EXPIRE)"
    opt Disposition::Delete
        Drain->>S3: "delete(key) (best-effort, 5s timeout)"
        Drain->>SQS: "delete(receipt_handle)"
    end
    opt compactor configured
        Drain->>Compactor: "compact_settled (best-effort)"
    end
```

If `append_settled_pair` returns an error, Drain returns early without running `settle_marks` or deleting SQS.
Because `terminalBodyJson` is already latched, the redelivery retries only the DynamoDB append and Redis `settle_marks` commit.
If `HSETNX terminalBodyJson` fails with a Redis error, Drain logs a warning and still attempts `resume_post_finish_settle` so a transient blip does not force LLM re-generation.
If Redis stays down, `settle_marks` fails and leaves SQS for redelivery.

## Generation record status lifecycle

`status` is absent until `settle()` or a poison path writes to `gen:<generationId>`.
`TaskDoneVerdict::of` maps `Outcome::Delivered` to `"accomplished"`, `STALE_ENVELOPE_DROPPED` to `"expired"`, and every other outcome to `"failed"`.

```mermaid
stateDiagram-v2
    [*] --> unseen
    unseen --> settling : settle() MULTI
    unseen --> failed : mark_poison or poison cleanup
    settling --> settling : retryable finish
    settling --> accomplished : Outcome Delivered
    settling --> expired : stale-envelope-dropped
    settling --> failed : Permanent or failed
    state "settled" as settled {
        accomplished
        expired
        failed
    }
    settled --> [*] : EXPIRE 3600s
```

In `settled_within_window` (`crates/tessera-store/src/record.rs`), a `status` of `"settling"` does not block incoming steering because `settle_marks` executes shortly after.
Once `status` equals `"settled"`, a missing, empty, non-integer, or out-of-range `settledAtMs` (outside `MAX_SAFE_INTEGER`) fails closed and blocks steering rather than risking a duplicate context entry.

## `OutletError` and `Disposition` matrix

`OutletError` is defined in `crates/tessera-core/src/outlet/mod.rs`.
Handling differs by phase because `settle_without_generation` handles messages that are already stale or past `DELIVERY_CAP`.

| `OutletError` variant | `open_stream` in `run_generation` | `open_stream` in `settle_without_generation` | `stream.finish` in `settle` |
| --- | --- | --- | --- |
| `UnknownService` | Abandon SQS for rolling-deploy redelivery | `mark_poison_and_cleanup` with caller `Disposition` | Leave SQS for redelivery |
| `Permanent` | `mark_poison_and_cleanup` with `Disposition::Delete` | `mark_poison_and_cleanup` with caller `Disposition` | `mark_poison_and_cleanup` with caller `Disposition` |
| `Retryable` | Abandon SQS for redelivery | Leave SQS for redelivery | Leave SQS for redelivery |
| `Exhausted` | Abandon SQS for redelivery | Leave SQS for redelivery | If `settle_on_exhausted`, continue post-finish with `body` (no `HSETNX`); else leave SQS |
| `Cancelled` | Abandon SQS for redelivery | Leave SQS for redelivery | Leave SQS for redelivery |

`Disposition` controls whether S3 and SQS cleanup execute after `settle_marks` or `mark_poison_and_cleanup`.

| `Disposition` variant | Used by | S3 claim-check delete | SQS `DeleteMessage` |
| --- | --- | --- | --- |
| `Disposition::Delete` | Normal settle, `stale-envelope-dropped`, `open_stream` `Permanent` error, `ResumePostFinish` | Yes (best-effort, `5s` timeout) | Yes |
| `Disposition::KeepForRedrive` | `delivery-cap-exceeded` (9th receive) | No (kept with pointer for DLQ audit) | No (left for redrive policy) |

Separate from `OutletError`, a claim-check S3 fetch failure past `DELIVERY_CAP` calls `mark_poison` (`crates/tessera-worker/src/drain/mod.rs`), which writes `status = "settled"`, `verdict = "failed"`, `settledAtMs`, and `EXPIRE` directly with no outlet call and no SQS delete.

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| Settlement orchestration | `crates/tessera-worker/src/drain/settle.rs` | `settle`, `resume_post_finish_settle`, `mark_poison_and_cleanup`, `settle_marks`, `clear_stale_steering_marks`, `TaskDoneVerdict`, `Disposition`, `SettleContext` |
| Drain callers and poison path | `crates/tessera-worker/src/drain/mod.rs` | `run_generation`, `settle_without_generation`, `read_redelivery_state`, `mark_poison`, `delete_claim`, `DELIVERY_CAP` |
| Outlet errors and receipts | `crates/tessera-core/src/outlet/mod.rs` | `OutletError`, `OutletCapabilities`, `TerminalReceipt`, `CallbackBody`, `Outcome`, `STALE_ENVELOPE_DROPPED`, `DELIVERY_CAP_EXCEEDED` |
| Replayable and callback outlets | `crates/tessera-core/src/outlet/sse.rs`, `crates/tessera-core/src/outlet/callback.rs` | `SseService`, `CallbackService`, `OutletService`, `OutletSink` |
| Generation record and gate | `crates/tessera-store/src/record.rs` | `GENERATION_RECORD_STATUS_FIELD`, `GENERATION_RECORD_SETTLING_STATUS`, `GENERATION_RECORD_SETTLED_STATUS`, `GENERATION_RECORD_VERDICT_FIELD`, `GENERATION_RECORD_SETTLED_AT_FIELD`, `GENERATION_RECORD_TERMINAL_BODY_FIELD`, `settled_within_window`, `cleared_steering_count` |
| Context append gate | `crates/tessera-store/src/context.rs` | `append_settled_pair`, `ContextStore`, `ContextKey` |
| Post-settle compaction | `crates/tessera-worker/src/compaction.rs` | `Compactor`, `Compacted`, `compact_settled` |
