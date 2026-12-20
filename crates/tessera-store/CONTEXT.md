# DynamoDB context store

`crates/tessera-store/src/context.rs` stores server-owned Agent context in DynamoDB keyed by `agentId` plus `sessionId` (ADR-0001, ADR-0008, ADR-0011).

## Table schema

`ensure_context_table` provisions a pay-per-request table `(pk: S, sk: S)` with DynamoDB Time to Live enabled on `expires_at`.

Each session partition (`pk = keys.context(agent_id, session_id)`) contains two item types:

1. `sk = "META"`:
   - `summary: S` holds the compaction-written summary string (`""` before first compaction).
   - `epoch: N` identifies the active conversation lifecycle (`>= 1`).
   - `revision: N` is the monotonic CAS revision (`>= 1` on persisted `META`; `AgentContext::empty()` uses `0`).
   - `head_seq: N` is the highest compacted sequence number in the current epoch (`0` initially).
   - `tail_seq: N` is the highest appended sequence number in the current epoch (`0` before first append).
   - `expires_at: N` is the idle expiry epoch second (`now + idle_ttl_seconds`), enforced on read and refreshed by appends and compactions.
   - `min_item_ttl_at: N` tracks the earliest `expires_at` across live `MSG#` items in the active epoch.
2. `sk = "MSG#<20-digit-epoch>#<20-digit-seq>#<6-digit-chunk>"`:
   - `role: S` (`"human"` or `"ai"`).
   - `text: S` (UTF-8 slice up to `CONTEXT_MAX_TURN_CHUNK_BYTES`).
   - `chunk_idx: N` (`0..chunk_count`).
   - `chunk_count: N` (`>= 1`).
   - `expires_at: N` (set to `now + 2 * idle_ttl_seconds + 1`, refreshed lazily before `new_ttl >= min_item_ttl_at`).

## Concurrency, TTL, and ABA guarantees

- **Atomic sequence allocation and turn writes**: `append_delivered` executes a single `TransactWriteItems` updating or initializing `META` and inserting all chunks for `(seq_h, seq_a)` together. Failed or conflicted transactions leave no sequence holes or partial turns.
- **200-message cap at compaction only**: `append_delivered` and `load` never trim or cap at `CONTEXT_MESSAGE_CAP` (`200`). Only `Compactor` trims via `compact_rewrite`.
- **Coherent paginated reads**: `load` queries `head_seq + 1 ..= tail_seq` with `consistent_read(true)`. Concurrent appends write above `tail_seq` and do not invalidate the snapshot. Multi-page or gapped reads re-verify `META` (`epoch`, `revision`, `head_seq`, `expires_at`) and retry if compaction or expiry reset intervened.
- **Idle TTL on read without live turns expiring**: `load` and `compact_rewrite` reject `META.expires_at <= now` immediately without waiting for DynamoDB's background TTL reaper. Live `MSG#` items carry `expires_at >= min_item_ttl_at > META.expires_at` and are refreshed whenever `new_ttl >= min_item_ttl_at`, so active conversations never lose older turns while abandoned partitions still reap via DynamoDB TTL.
- **ABA prevention**: New and reset `META` items receive a fresh non-zero `epoch` and `revision` (`fresh_unique_u64`), and `compact_rewrite` conditions on `epoch`, `revision`, `head_seq`, and `expires_at > now`. Even if DynamoDB's TTL reaper physically deletes `META` and a new conversation recreates it, stale compactors see `StaleRevision` or `Missing` and old `MSG#` items sit under an unreachable epoch.

## Documented size bounds

- `CONTEXT_MAX_TURN_CHUNK_BYTES = 300 * 1024` (300 KiB): maximum UTF-8 bytes per `MSG#` item, leaving over 100 KiB headroom below DynamoDB's 400 KiB single-item limit for keys and metadata. Turns larger than 300 KiB (including turns over 400 KiB) are split on UTF-8 codepoint boundaries across sequential chunk items.
- `CONTEXT_MAX_PAIR_BYTES = 3 * 1024 * 1024` (3 MiB): maximum combined UTF-8 bytes for `(human, ai)` in one `append_delivered` call so `META` plus all turn chunks (at most 13 items) fit inside DynamoDB's 4 MiB and 100-item `TransactWriteItems` ceiling.
- `CONTEXT_MAX_SUMMARY_BYTES = 300 * 1024` (300 KiB): maximum UTF-8 bytes for `summary` on `META`, keeping `META` below DynamoDB's 400 KiB single-item limit.
- Total conversation size has no 400 KiB ceiling because turns span independent sort-key items and `load` paginates across 1 MiB DynamoDB query pages.

Inputs exceeding `CONTEXT_MAX_PAIR_BYTES` or `CONTEXT_MAX_SUMMARY_BYTES` fail closed with `ContextError::Unavailable`.

## Test provisioning

Live DynamoDB integration tests resolve the endpoint from `TEST_DYNAMODB_ENDPOINT_URL` or fall back to `TEST_SQS_ENDPOINT_URL`. Each test provisions an isolated table via `ensure_context_table` with a run-unique name and deletes only its own table during teardown.
