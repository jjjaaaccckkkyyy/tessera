# Context and compaction

This reference page documents server-owned Agent context storage, post-SQS hydration in Drain, delivered-only persistence, and both compaction paths. Return to [Index](README.md) for the full documentation set.

## ADR evolution

Tessera owns conversation history rather than carrying it on envelopes, as recorded in [ADR-0001](../adr/0001-tessera-owns-context.md). Storage moved from Redis to DynamoDB in [ADR-0008](../adr/0008-dynamodb-agent-context.md), which superseded the Redis storage decisions in [ADR-0001](../adr/0001-tessera-owns-context.md) and [ADR-0005](../adr/0005-context-store-schema.md).

Partition keying also evolved. [ADR-0007](../adr/0007-context-keyed-by-interface.md) keyed context by `userId` plus `interfaceId` (originally named `agentId` before [ADR-0016](../adr/0016-user-id-and-agent-id-domain-identity.md)). [ADR-0011](../adr/0011-session-scoped-context-hydration.md) superseded [ADR-0007](../adr/0007-context-keyed-by-interface.md) and now keys DynamoDB partitions by `ContextKey { user_id, session_id }`. Optional `sessionId` values default to `"default"` (`DEFAULT_SESSION_ID`), while `interfaceId` returns to prompt and trace metadata. Under [ADR-0012](../adr/0012-oidc-identity-mcp-gateway-and-generation-id.md) and [ADR-0016](../adr/0016-user-id-and-agent-id-domain-identity.md), `user_id` is derived strictly from the verified OIDC `id_token`.

## Post-SQS hydration and delivered-only persistence

Drain hydrates context inside `run_generation` (`crates/tessera-worker/src/drain/mod.rs`) after redelivery checks and `OutletRegistry::open_stream`. The call runs under the active SQS heartbeat `Hold` and `CancellationToken`. A load failure never falls back to empty context. Instead, Drain aborts the opened `OutletStream`, releases the hold, and abandons the SQS message for visibility redelivery up to `DELIVERY_CAP` (8).

```mermaid
sequenceDiagram
    participant SQS as "SQS"
    participant Drain as "Drain (run_generation)"
    participant Hold as "Hold (Heartbeat)"
    participant Outlet as "OutletRegistry / OutletStream"
    participant Loader as "ContextLoader"
    participant Resp as "GenerationResponder"
    participant Store as "ContextStore (DynamoDB)"

    SQS->>Drain: "Receive message"
    Drain->>Hold: "Start heartbeat hold"
    Drain->>Outlet: "open_stream(stream_open_for)"
    Outlet-->>Drain: "OutletStream"
    Drain->>Loader: "load(&ContextKey)"
    alt "ContextError::Unavailable"
        Loader-->>Drain: "Err(Unavailable)"
        Drain->>Outlet: "stream.abort()"
        Drain->>Hold: "release_tail"
        Note over Drain,SQS: Abandon SQS, never fall back to empty context
    else "Ok(LoadedContext)"
        Loader-->>Drain: "Ok(LoadedContext)"
        Drain->>Resp: "respond(envelope, loaded_context, emitter)"
        Resp-->>Drain: "Ok(Reply)"
        Drain->>Outlet: "stream.finish(body)"
        Outlet-->>Drain: "TerminalReceipt"
        Drain->>Store: "append_settled_pair(key, envelope, body)"
        Note over Drain,Store: "Delivered outcome with reply_text only"
        Store-->>Drain: "Ok(Some(count))"
        Drain->>SQS: "DeleteMessage"
        Drain->>Hold: "release_tail"
    end
```

`resume_post_finish_settle` (`crates/tessera-worker/src/drain/settle.rs`) invokes `append_settled_pair` after `stream.finish` succeeds and `terminalBodyJson` is recorded in Redis. Non-delivered outcomes and replies without `reply_text` skip the append and leave DynamoDB unchanged. If `append_settled_pair` fails, Drain returns early without deleting the SQS message so redelivery retries persistence using the saved `terminalBodyJson`.

## DynamoDB context schema and read/write contract

Each conversation lives in one DynamoDB partition keyed by `Keys::context` (`{prefix}context:{user_id}:{session_id}`) in table `DEFAULT_CONTEXT_TABLE_NAME` (`"tessera-context"`). A `META` row stores `{summary, epoch, revision, head_seq, tail_seq, expires_at, min_item_ttl_at}`. Chunked turns live under `MSG#<20-digit-epoch>#<20-digit-seq>#<6-digit-chunk>`.

```mermaid
flowchart TD
    Key["ContextKey { user_id, session_id } / pk = {prefix}context:{user_id}:{session_id}"] --> Read["load_dynamo (consistent_read)"]
    Read --> Meta["GET sk = META"]
    Meta --> Expired{"META missing, malformed, or expires_at <= now?"}
    Expired -- "Yes" --> Empty["Return LoadedContext::empty"]
    Expired -- "No" --> Query["Query sk BETWEEN head_seq+1 AND tail_seq"]
    Query --> Paged{"Paginated or incomplete?"}
    Paged -- "Yes" --> Reverify["Re-read META (epoch, revision, head_seq)"]
    Reverify --> Valid{"Matches META?"}
    Valid -- "No" --> Retry["Backoff and retry (MAX_READ_ATTEMPTS = 8)"]
    Retry --> Read
    Valid -- "Yes" --> Return["Return LoadedContext"]
    Paged -- "No" --> Return

    Write["append_settled_pair (delivered + reply_text)"] --> Bound{"human + ai <= CONTEXT_MAX_PAIR_BYTES (3 MiB)?"}
    Bound -- "No" --> Err["Err(ContextError::Unavailable)"]
    Bound -- "Yes" --> Tx["Lock-free TransactWriteItems (META + chunks <= 300 KiB)"]
```

Turn writes never lock and never trim at `CONTEXT_MESSAGE_CAP` (200). `append_dynamo` commits the `META` sequence update and every UTF-8-aligned turn chunk inside one `TransactWriteItems` call, retrying retryable conflicts up to `MAX_TX_ATTEMPTS` (24). If a partition is idle past `CONTEXT_IDLE_TTL_SECONDS` (30 days), read paths treat it as empty immediately without waiting for asynchronous DynamoDB TTL deletion.

Turn items carry a longer TTL than `META` (`now + 2 * idle_ttl_seconds + 1`), tracked by `META.min_item_ttl_at`. When a write pushes `META.expires_at` past `min_item_ttl_at`, `refresh_epoch_item_ttls` updates stale turn items with bounded concurrency (`TTL_REFRESH_CONCURRENCY` = 16).

## Inline versus post-settle compaction

Tessera runs two distinct compaction paths that operate on different layers and use different caps.

```mermaid
flowchart TD
    subgraph Inline["Inline transcript compaction (tessera-generation)"]
        I1["after_tools (keep 20 recent)"] --> I2{"compaction_enabled and tokens > 150,000?"}
        I2 -- "No" --> IKeep["Keep uncompacted history"]
        I2 -- "Yes" --> I3["Sanitize base64/ambient and call client.complete"]
        I3 --> I4{"complete_text and <= COMPACTION_MAX_SUMMARY_BYTES (32,000)?"}
        I4 -- "No" --> IKeep
        I4 -- "Yes" --> ISplice["RunSession::replace_compacted (dirty)"]
    end

    subgraph PostSettle["Post-settle compaction (crates/tessera-worker/src/compaction.rs)"]
        P1["After SQS delete in resume_post_finish_settle"] --> P2{"Delivered and len > CONTEXT_MESSAGE_CAP (200)?"}
        P2 -- "No" --> PSkip["Compacted::Skipped"]
        P2 -- "Yes" --> P3["Load ContextKey and run compact_loaded"]
        P3 --> P4{"Valid JSON <= CONTEXT_MAX_SUMMARY_BYTES (300 KiB)?"}
        P4 -- "No" --> PLeave["Leave store for next settle (error / StaleRevision)"]
        P4 -- "Yes" --> P5{"compact_rewrite matches expected_revision?"}
        P5 -- "No" --> PLeave
        P5 -- "Yes" --> PTrim["Advance head_seq, bump revision, delete evicted SKs"]
    end
```

Inline compaction runs mid-turn inside `InlineCompactPolicy::maybe_compact` (`crates/tessera-generation/src/policies.rs`). It protects system messages, the incoming user turn, steering messages, the active tool-call round, and at least `DEFAULT_INLINE_COMPACT_KEEP_MESSAGES` (20) recent non-system messages. It prefixes the replacement assistant message with `COMPACTION_MARKER`.

Post-settle compaction runs after SQS deletion via `Compactor::compact_settled` (`crates/tessera-worker/src/compaction.rs`). It retains `COMPACTION_RETAIN_MESSAGES` (150) recent messages, leaving headroom below `CONTEXT_MESSAGE_CAP` (200) so the next delivered pair does not immediately re-trigger compaction. On `StaleRevision`, `Missing`, timeout, malformed JSON, or store error, the rewrite aborts and leaves the store untouched for a later settle.

## Stale comments and doc discrepancies

The live source contains several comments that predate [ADR-0008](../adr/0008-dynamodb-agent-context.md) and [ADR-0011](../adr/0011-session-scoped-context-hydration.md):

- `crates/tessera-worker/src/compaction.rs` describes `ContextStore::compact_rewrite` as "atomic Lua" and `Compactor::compact_settled` as compacting the "agent + interface conversation". The live code keys DynamoDB by `ContextKey::new(envelope.user_id(), envelope.session_id())` and uses a conditional `update_item` check on `epoch`, `revision`, and `head_seq`.
- `crates/tessera-core/src/keys.rs` describes its helpers as a "Redis key layout", even though `Keys::context` generates DynamoDB partition keys (`{prefix}context:{user_id}:{session_id}`).
- `crates/tessera-store/src/usage.rs` writes usage counters into the shared `{}gen:{generation_id}` hash.
- [ADR-0001](../adr/0001-tessera-owns-context.md) describes an out-of-band postprocess consumer. In live code, post-settle compaction runs in-process at the tail of `resume_post_finish_settle` (`crates/tessera-worker/src/drain/settle.rs`).

## Constants and schema

| Constant or field | Value | Scope | Source |
| --- | --- | --- | --- |
| `DEFAULT_CONTEXT_TABLE_NAME` | `"tessera-context"` | DynamoDB table name | `crates/tessera-store/src/context.rs` |
| `DEFAULT_SESSION_ID` | `"default"` | Default envelope `sessionId` | `crates/tessera-core/src/envelope/mod.rs` |
| `META_SK` | `"META"` | Partition metadata sort key | `crates/tessera-store/src/context.rs` |
| `MSG_SK_PREFIX` | `"MSG#"` | Message chunk sort-key prefix (`MSG#<20-digit-epoch>#<20-digit-seq>#<6-digit-chunk>`) | `crates/tessera-store/src/context.rs` |
| `CONTEXT_IDLE_TTL_SECONDS` | `2_592_000` (30 days) | Idle expiry refreshed on append and compaction | `crates/tessera-store/src/context.rs` |
| `CONTEXT_MESSAGE_CAP` | `200` | Rolling cap triggering post-settle compaction | `crates/tessera-store/src/context.rs` |
| `CONTEXT_MAX_TURN_CHUNK_BYTES` | `307_200` (300 KiB) | Max UTF-8 bytes per `MSG#` item | `crates/tessera-store/src/context.rs` |
| `CONTEXT_MAX_PAIR_BYTES` | `3_145_728` (3 MiB) | Max combined UTF-8 bytes per `(human, ai)` pair | `crates/tessera-store/src/context.rs` |
| `CONTEXT_MAX_SUMMARY_BYTES` | `307_200` (300 KiB) | Max UTF-8 bytes for stored `META.summary` | `crates/tessera-store/src/context.rs` |
| `MAX_CHUNK_IDX` | `999_999` | Sort-key upper bound for chunk index | `crates/tessera-store/src/context.rs` |
| `MAX_TX_ATTEMPTS` | `24` | Max transactional write retries | `crates/tessera-store/src/context.rs` |
| `MAX_READ_ATTEMPTS` | `8` | Max coherent read retries | `crates/tessera-store/src/context.rs` |
| `TTL_REFRESH_CONCURRENCY` | `16` | Max concurrent item TTL refresh updates | `crates/tessera-store/src/context.rs` |
| `COMPACTION_PROMPT_NAME` | `"tessera-compaction"` | Post-settle compaction prompt identifier | `crates/tessera-worker/src/compaction.rs` |
| `COMPACTION_RETAIN_MESSAGES` | `150` | Messages kept after post-settle compaction | `crates/tessera-worker/src/compaction.rs` |
| `BYTES_PER_TOKEN` | `4` | Inline transcript byte-to-token divisor | `crates/tessera-llm/src/session.rs` |
| `DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD` | `150_000` | Inline compaction trigger in estimated tokens | `crates/tessera-generation/src/inflight.rs` |
| `DEFAULT_COMPACTION_THRESHOLD_BYTES` | `600_000` | Inline compaction trigger in estimated bytes | `crates/tessera-generation/src/inflight.rs` |
| `DEFAULT_INLINE_COMPACT_KEEP_MESSAGES` | `20` | Recent non-system messages kept inline | `crates/tessera-generation/src/inflight.rs` |
| `DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS` | `8_000` | Inline summary target token budget | `crates/tessera-generation/src/inflight.rs` |
| `COMPACTION_MAX_SUMMARY_BYTES` | `32_000` | Inline summary UTF-8 byte ceiling | `crates/tessera-generation/src/inflight.rs` |
| `DEFAULT_INLINE_COMPACT_TIMEOUT_MS` | `30_000` | Inline compaction inference timeout (ms) | `crates/tessera-generation/src/inflight.rs` |
| `DELIVERY_CAP` | `8` | SQS receive attempts before cap settle | `crates/tessera-worker/src/drain/mod.rs` |
| `NANO_USD_PER_USD` | `1_000_000_000.0` | Integer nanodollar unit in usage ledger | `crates/tessera-store/src/usage.rs` |

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| DynamoDB context store | `crates/tessera-store/src/context.rs` | `ContextStore`, `ContextKey`, `ContextLoader`, `LoadedContext`, `AgentContext`, `CompactRewriteOutcome`, `ContextError`, `append_settled_pair`, `ensure_context_table`, `load_dynamo`, `append_dynamo`, `compact_dynamo`, `refresh_epoch_item_ttls` |
| Context partition keys | `crates/tessera-core/src/keys.rs`, `crates/tessera-core/src/envelope/mod.rs` | `Keys`, `DEFAULT_KEY_PREFIX`, `DEFAULT_SESSION_ID` |
| Drain hydration | `crates/tessera-worker/src/drain/mod.rs` | `run_generation`, `Hold`, `DELIVERY_CAP`, `release_tail` |
| Settle persistence | `crates/tessera-worker/src/drain/settle.rs` | `settle`, `resume_post_finish_settle`, `settle_marks`, `TaskDoneVerdict` |
| Post-settle compaction | `crates/tessera-worker/src/compaction.rs` | `Compactor`, `Compacted`, `compact_loaded`, `compaction_messages`, `parse_summary`, `COMPACTION_PROMPT_NAME`, `COMPACTION_RETAIN_MESSAGES` |
| Inline compaction policy | `crates/tessera-generation/src/inflight.rs`, `crates/tessera-generation/src/policies.rs` | `DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD`, `DEFAULT_INLINE_COMPACT_KEEP_MESSAGES`, `COMPACTION_MAX_SUMMARY_BYTES`, `DEFAULT_COMPACTION_THRESHOLD_BYTES`, `valid_summary_for_budget`, `InlineCompactPolicy` |
| Transcript session | `crates/tessera-llm/src/session.rs` | `RunSession`, `TranscriptSnapshot`, `BYTES_PER_TOKEN`, `COMPACTION_MARKER`, `eligible_compaction_indices`, `replace_compacted` |
| Multimodal sizing | `crates/tessera-generation/src/attachments.rs` | `render_user_content`, `estimate_content_bytes`, `estimate_parts_bytes`, `sanitize_content_for_compaction` |
| Usage ledger | `crates/tessera-store/src/usage.rs` | `UsageLedger`, `RedisUsageLedger`, `UsageFrame`, `UsageTotal`, `NANO_USD_PER_USD` |
