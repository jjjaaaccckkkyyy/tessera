# Tools and MCP

This page documents Tessera's built-in `web_search` and `web_fetch` tools, bounded output shrinking, outbound Streamable-HTTP MCP client, and Redis-backed task registry gating. See [Index](README.md) for the full documentation map.

## Built-in search, fetch, and output shrinking

The `web_search` ring orders providers from `IMPLEMENTED_PROVIDERS` (`brave`, `exa`, `firecrawl`, `octen`) unless an envelope supplies an explicit preference filtered against the operator allowlist. `bind_search` clamps include and exclude domain lists at `DOMAIN_ASK_CAP` (100), checks the content gate, and soft-unbinds if no ladder rung can serve the ask.

During `execute_search`, single-provider rungs fall through sequentially on outage or empty results. Merge-tier rungs fan out concurrently with `join_all` and fuse normalized URLs using reciprocal rank fusion (`rrf_fuse`) with `RRF_K = 60.0`. Every provider HTTP response is capped at `SEARCH_MAX_RESPONSE_BYTES` (2 MiB) without truncation.

The `web_fetch` ring enforces one request per call with `FETCH_USER_AGENT` (`"gordon/1.0 (Hello Minds)"`), `FLOOR_METHODS` (`GET`, `HEAD`), and a `FETCH_BODY_MAX_BYTES` (64 KiB) request body cap. `GuardedFetch` validates each redirect hop against the domain allowlist or blocklist and resolves DNS to block private, loopback, link-local, CGNAT, and documentation IP ranges. Only positively identified transport failures (`ConnectionInterrupted`, `TransferInterrupted`, `TransportTimeout`) on `GET` or `HEAD` qualify for one automatic retry when the remaining budget covers `FETCH_RETRY_ALLOWANCE_CAP_MS` (2,000 ms) plus `FETCH_RETRY_RESERVE_MS` (5,000 ms), after a jittered 25 to 75 ms delay.

HTML, Markdown, and text responses above the shrink threshold pass through `marked_markdown` (fence- and heading-aware) or `marked_cut` (UTF-8-safe byte cut), appending `TRUNCATED_MARKER` (`"[truncated]"`). SVG responses cap further at `SVG_SHRINK_MAX_BYTES` (64 KiB).

```mermaid
flowchart TD
  Call["Tool call"]
  Kind{"Tool name?"}

  subgraph Search["web_search (search.rs)"]
    Bind["resolve_search_ladder (brave, exa, firecrawl, octen)"]
    Rung{"Single or merge tier?"}
    Single["Sequential fallback (2 MiB cap)"]
    Tier["Fan out + rrf_fuse (RRF_K = 60.0)"]
    Budget["apply_content_budget"]
  end

  subgraph Fetch["web_fetch (fetch.rs)"]
    Validate["Validate method, URL, body (<= 64 KiB)"]
    Ssrf["GuardedFetch hop allowlist + SSRF DNS check"]
    Status{"GET/HEAD retryable error?"}
    Retry["Single retry (25-75 ms, allowance 2s + reserve 5s)"]
    Extract["classify_fetch_content_type + HTML extract"]
    Shrink["marked_markdown or marked_cut ([truncated])"]
  end

  Call --> Kind
  Kind -->|web_search| Bind
  Bind --> Rung
  Rung -->|Single| Single
  Rung -->|Tier| Tier
  Single --> Budget
  Tier --> Budget
  Kind -->|web_fetch| Validate
  Validate --> Ssrf
  Ssrf --> Status
  Status -->|Yes| Retry
  Retry --> Extract
  Status -->|No| Extract
  Extract --> Shrink
```

## Outbound MCP client and task registry gating

Remote MCP servers connect exclusively over Streamable HTTP (with legacy SSE fallback on 404 or 405). `stdio` entries are rejected at config parse time. Every MCP and OAuth HTTP hop passes `egress::check_url`, which enforces `http`/`https` schemes, optional allowlist-only mode, and explicit IPv4/IPv6 global-reachability checks. Redirects are disabled.

`McpHandle::discover` checks the Redis `Catalog` first under `{prefix}mcp:catalog:v1:{sha256hex}` with a fixed `DEFAULT_TOOL_CACHE_TTL_MS` (6-hour) lifetime. On a miss, an in-process `OnceCell` map collapses concurrent requests into a single live `tools/list` flight. `Catalog::put` skips writes above `MAX_CATALOG_BYTES` (1 MiB), strips `RESERVED_TOOL_NAMES`, and refuses records containing any server secret.

For OAuth servers, `bearer_for` caches tokens with a 30-second expiry margin and supports `client-secret-basic` or `private-key-jwt` (Ed25519/EdDSA and RSA/RS256 assertions expiring in 300 seconds). Actor-enabled servers pass the envelope's actor assertion as bearer credential and omit authorization headers from the catalog key. `McpHandle::bind_for` filters reserved names (`register_task`, `report_plan`, `web_fetch`), duplicates, over-cap definitions (`DEFAULT_TOOL_DEFINITION_MAX_BYTES`), per-server limits (`DEFAULT_TOOLS_MAX_PER_SERVER`), and per-push limits (`DEFAULT_TOOLS_MAX_BOUND`).

Inside the tool loop, `TaskToolExecutor` handles optional `register_task` calls without blocking other tools. Generations estimating more than `TASK_REGISTER_MIN_TURNS_DEFAULT` (3) turns write a task hash with TTL `TASK_ENTRY_TTL_SECONDS_DEFAULT` (160 s, clamped above the generation ceiling plus `TASK_SETTLE_MARGIN_SECONDS` of 45 s) and update the per-agent index set with `TASK_INDEX_TTL_SECONDS` (600 s). Writes lose cleanly if the generation record is already `settling` or `settled`.

```mermaid
flowchart TD
  Push["Generation push"]
  CatCheck{"Redis Catalog hit?"}
  Flight["Single-flight OnceCell tools/list"]
  Egress["egress::check_url (SSRF + allowlist)"]
  Auth{"Auth mode?"}
  OAuth["bearer_for (private-key-jwt or basic)"]
  Actor["Envelope actor assertion"]
  Filter["Filter reserved, dupes, 16 KiB def cap, 32/64 caps"]
  Save["Catalog::put (<= 1 MiB, secret scan, 6h TTL)"]
  Exec["McpClient session (pin SUPPORTED_REVISIONS)"]
  TaskGate{"register_task called?"}
  WriteTask["TaskRegistry::write (turns > 3, TTL 160s/600s)"]

  Push --> CatCheck
  CatCheck -->|Yes| Filter
  CatCheck -->|No| Flight
  Flight --> Egress
  Egress --> Auth
  Auth -->|OAuth| OAuth
  Auth -->|Actor| Actor
  OAuth --> Save
  Actor --> Save
  Save --> Filter
  Filter --> TaskGate
  TaskGate -->|No| Exec
  TaskGate -->|Yes| WriteTask
  WriteTask --> Exec
```

## Bounds and policy table

| Constant | Value | Source | Role |
| --- | --- | --- | --- |
| `IMPLEMENTED_PROVIDERS` | `brave`, `exa`, `firecrawl`, `octen` | `crates/tessera-tools/src/search.rs` | Default search provider order |
| `SEARCH_MAX_RESPONSE_BYTES` | `2_097_152` (2 MiB) | `crates/tessera-tools/src/search.rs` | Max search provider response body |
| `DOMAIN_ASK_CAP` | `100` | `crates/tessera-tools/src/search.rs` | Cap on include or exclude domain lists |
| `RRF_K` | `60.0` | `crates/tessera-tools/src/search.rs` | Reciprocal rank fusion smoothing constant |
| `FETCH_USER_AGENT` | `"gordon/1.0 (Hello Minds)"` | `crates/tessera-tools/src/fetch.rs` | Outbound fetch `User-Agent` header |
| `FETCH_BODY_MAX_BYTES` | `65_536` (64 KiB) | `crates/tessera-tools/src/fetch.rs` | Max outbound request body size |
| `FLOOR_METHODS` | `GET`, `HEAD` | `crates/tessera-tools/src/fetch.rs` | Always-bound HTTP methods |
| `SVG_SHRINK_MAX_BYTES` | `65_536` (64 KiB) | `crates/tessera-tools/src/fetch.rs` | Shrink ceiling for `image/svg+xml` |
| `FETCH_RETRY_ALLOWANCE_CAP_MS` | `2_000` ms | `crates/tessera-tools/src/fetch_retry.rs` | Max duration allocated to automatic retry |
| `FETCH_RETRY_RESERVE_MS` | `5_000` ms | `crates/tessera-tools/src/fetch_retry.rs` | Required remaining budget reserve |
| `FETCH_RETRY_DELAY_MIN_MS` / `MAX_MS` | `25` / `75` ms | `crates/tessera-tools/src/fetch_retry.rs` | Jittered delay before automatic retry |
| `TRUNCATED_MARKER` | `"[truncated]"` | `crates/tessera-tools/src/shrink.rs` | Marker appended to shrunk outputs |
| `SUPPORTED_REVISIONS` | `2026-07-28`, `2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05` | `crates/tessera-mcp/src/lib.rs` | Accepted MCP protocol versions |
| `RESERVED_TOOL_NAMES` | `register_task`, `report_plan`, `web_fetch` | `crates/tessera-mcp/src/lib.rs` | Names forbidden for MCP servers |
| `DEFAULT_TOOL_CACHE_TTL_MS` | `21_600_000` ms (6 h) | `crates/tessera-mcp/src/lib.rs` | Fixed Redis tool catalog lifetime |
| `DEFAULT_TOOL_TIMEOUT_MS` | `30_000` ms | `crates/tessera-mcp/src/lib.rs` | Default MCP operation timeout |
| `DEFAULT_TOOL_RESULT_MAX_BYTES` | `262_144` (256 KiB) | `crates/tessera-mcp/src/lib.rs` | Fallback MCP tool result size cap |
| `DEFAULT_TOOL_DEFINITION_MAX_BYTES` | `16_384` (16 KiB) | `crates/tessera-mcp/src/lib.rs` | Max serialized MCP tool definition |
| `DEFAULT_TOOLS_MAX_PER_SERVER` | `32` | `crates/tessera-mcp/src/lib.rs` | Per-server bound tool cap |
| `DEFAULT_TOOLS_MAX_BOUND` | `64` | `crates/tessera-mcp/src/lib.rs` | Per-push total bound tool cap |
| `DEFAULT_TOOL_MAX_TURNS` | `6` | `crates/tessera-mcp/src/lib.rs` | Default tool-loop turn limit |
| `MAX_CATALOG_BYTES` | `1_048_576` (1 MiB) | `crates/tessera-mcp/src/lib.rs` | Max Redis catalog record size |
| `TASK_REGISTER_MIN_TURNS_DEFAULT` | `3` | `crates/tessera-store/src/task.rs` | Minimum turns threshold (registers when `> 3`) |
| `TASK_DESCRIPTION_MAX_BYTES_DEFAULT` | `512` bytes | `crates/tessera-store/src/task.rs` | Max UTF-8 bytes for task description |
| `TASK_ENTRY_TTL_SECONDS_DEFAULT` | `160` s | `crates/tessera-store/src/task.rs` | Static TTL for live task hash |
| `TASK_LIST_MAX_DEFAULT` | `10` | `crates/tessera-store/src/task.rs` | Max live tasks returned per agent |
| `TASK_SETTLE_MARGIN_SECONDS` | `45` s | `crates/tessera-store/src/task.rs` | Floor margin added to generation ceiling |
| `TASK_INDEX_TTL_SECONDS` | `600` s | `crates/tessera-store/src/task.rs` | Rolling TTL for per-agent task index set |

## Symbol reference

| Area | Source files | Key symbols |
| --- | --- | --- |
| Search ladder and RRF | `crates/tessera-tools/src/search.rs` | `IMPLEMENTED_PROVIDERS`, `SEARCH_MAX_RESPONSE_BYTES`, `DOMAIN_ASK_CAP`, `RRF_K`, `resolve_search_ladder`, `rrf_fuse`, `bind_search`, `execute_search`, `apply_content_budget` |
| Search providers | `crates/tessera-tools/src/search_providers.rs` | `ProviderRegistry`, `provider_registry`, `static_serving`, `request_json`, `read_capped_text`, `BraveProvider`, `ExaProvider`, `FirecrawlProvider`, `OctenProvider` |
| Guarded fetch engine | `crates/tessera-tools/src/fetch.rs` | `FETCH_USER_AGENT`, `FETCH_BODY_MAX_BYTES`, `FLOOR_METHODS`, `SVG_SHRINK_MAX_BYTES`, `GuardedFetch`, `bind_fetch`, `execute_fetch_call` |
| Fetch retry classifier | `crates/tessera-tools/src/fetch_retry.rs` | `FETCH_RETRY_ALLOWANCE_CAP_MS`, `FETCH_RETRY_RESERVE_MS`, `FETCH_RETRY_DELAY_MIN_MS`, `FETCH_RETRY_DELAY_MAX_MS`, `FetchFailureClass`, `classify_fetch_failure`, `fetch_retry_allowance_ms`, `production_retry_delay_ms` |
| Content-type and HTML | `crates/tessera-tools/src/fetch_content.rs` | `FetchMediaClass`, `FetchRefusalReason`, `classify_fetch_content_type`, `parse_content_type_header` |
| Output shrinking | `crates/tessera-tools/src/shrink.rs` | `TRUNCATED_MARKER`, `marked_cut`, `marked_markdown` |
| MCP config and policy | `crates/tessera-mcp/src/lib.rs` | `SUPPORTED_REVISIONS`, `RESERVED_TOOL_NAMES`, `DEFAULT_TOOL_CACHE_TTL_MS`, `DEFAULT_TOOL_TIMEOUT_MS`, `DEFAULT_TOOL_RESULT_MAX_BYTES`, `DEFAULT_TOOL_DEFINITION_MAX_BYTES`, `DEFAULT_TOOLS_MAX_PER_SERVER`, `DEFAULT_TOOLS_MAX_BOUND`, `DEFAULT_TOOL_MAX_TURNS`, `MAX_CATALOG_BYTES`, `shrink_oversized_result`, `resolve_mcp_tool_shrink_policy`, `resolve_mcp_tool_timeout_policy` |
| MCP registry and flights | `crates/tessera-mcp/src/registry.rs` | `McpHandle`, `BoundTool`, `BoundTools`, `McpProbe`, `ProbeReason`, `discover`, `bind_for`, `call_outcome` |
| MCP Streamable HTTP client | `crates/tessera-mcp/src/client.rs` | `McpClient`, `McpError`, `ListedTool`, `CallResult`, `AuthStage` |
| MCP egress gate | `crates/tessera-mcp/src/egress.rs` | `EgressPolicy`, `EgressRefusal`, `check_url`, `is_globally_reachable`, `is_global_v4`, `is_global_v6` |
| MCP OAuth client | `crates/tessera-mcp/src/oauth.rs` | `ResolvedAuth`, `AssertionKey`, `TokenCache`, `bearer_for`, `mint_assertion`, `parse_assertion_key` |
| Redis tool catalog | `crates/tessera-mcp/src/catalog.rs` | `Catalog`, `CatalogKeyContext`, `CatalogEntry`, `key_digest`, `key_for` |
| Task registry and gate | `crates/tessera-store/src/task.rs` | `TASK_REGISTER_MIN_TURNS_DEFAULT`, `TASK_DESCRIPTION_MAX_BYTES_DEFAULT`, `TASK_ENTRY_TTL_SECONDS_DEFAULT`, `TASK_LIST_MAX_DEFAULT`, `TASK_SETTLE_MARGIN_SECONDS`, `TASK_INDEX_TTL_SECONDS`, `TaskRegistry`, `TaskToolExecutor`, `TaskLister`, `RegisterOutcome`, `bounded_description` |
