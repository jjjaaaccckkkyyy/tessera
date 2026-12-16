# Configuration reference

Every operator knob: flag wins over env wins over the built-in default (precedence in src/config.rs). Generated from the live --help of each subcommand; the config-doc-flags-named test fails if any served --flag below goes missing.

## tessera run

```text
Run the daemon: intake door, drain workers, and outlet

Usage: tessera run [OPTIONS]

Options:
      --keys-json <KEYS_JSON>
          Intake keys: a JSON array of `{name, key, actor?}` [env: INTAKE_KEYS_JSON]
      --port <PORT>
          Intake listen port; 0 asks the kernel for one [env: INTAKE_PORT=] [default: 8090]
      --body-warn-bytes <BODY_WARN_BYTES>
          Request bodies above this size are logged at WARN and still processed [env: INTAKE_BODY_WARN_BYTES=] [default: 1048576]
      --message-state-ttl-seconds <MESSAGE_STATE_TTL_SECONDS>
          How long a committed messageId absorbs retries [env: MESSAGE_STATE_TTL_SECONDS=] [default: 3600]
      --intake-queue-depth-limit <INTAKE_QUEUE_DEPTH_LIMIT>
          Queue depth at which intake answers 503; derived from the drain tier when unset [env: INTAKE_QUEUE_DEPTH_LIMIT=]
      --generation-concurrency <GENERATION_CONCURRENCY>
          [env: GENERATION_CONCURRENCY=] [default: 4]
      --envelope-max-age-ms <ENVELOPE_MAX_AGE_MS>
          [env: ENVELOPE_MAX_AGE_MS=] [default: 120000]
      --envelope-queue-url <ENVELOPE_QUEUE_URL>
          [env: ENVELOPE_QUEUE_URL=]
      --s3-claim-check-bucket <S3_CLAIM_CHECK_BUCKET>
          Bucket for envelopes over the SQS inline bound; unset disables the claim-check [env: S3_CLAIM_CHECK_BUCKET=]
      --run-sqs-s3-endpoint-url <RUN_SQS_S3_ENDPOINT_URL>
          Endpoint override for SQS and S3 (LocalStack) [env: RUN_SQS_S3_ENDPOINT_URL=]
      --postprocess-queue-url <POSTPROCESS_QUEUE_URL>
          Postprocess queue URL the settle hookup mints one job per settled attempt onto; unset disables the postprocess feed (the settle never waits on it either way) [env: POSTPROCESS_QUEUE_URL=]
      --redis-uri <REDIS_URI>
          [env: REDIS_URI] [default: redis://:password@localhost:6382/24]
      --redis-key-prefix <REDIS_KEY_PREFIX>
          [env: REDIS_KEY_PREFIX=] [default: tessera:]
      --openrouter-api-key <OPENROUTER_API_KEY>
          [env: OPENROUTER_API_KEY]
      --openrouter-base-url <OPENROUTER_BASE_URL>
          Endpoint override for the OpenRouter-compatible chat API (tests and mirrors); defaults to OpenRouter's public endpoint [env: OPENROUTER_BASE_URL=]
      --openrouter-model <OPENROUTER_MODEL>
          The default route when neither the envelope nor GENERATION_INFERENCE_ROUTING names one [env: OPENROUTER_MODEL=] [default: deepseek/deepseek-v4.1-flash-1017]
      --generation-inference-routing <GENERATION_INFERENCE_ROUTING>
          The operator default inference policy, as an Envelope `inference` JSON array [env: GENERATION_INFERENCE_ROUTING=]
      --isoquant-api-key <ISOQUANT_API_KEY>
          Isoquant API key, required when an Isoquant route is selected [env: ISOQUANT_API_KEY]
      --isoquant-base-url <ISOQUANT_BASE_URL>
          Isoquant Chat Completions base URL [env: ISOQUANT_BASE_URL=] [default: https://api.isoquant.ai/v1]
      --isoquant-pricing <ISOQUANT_PRICING>
          Isoquant per-model USD rates per million tokens as a strict JSON object `{ "<model>": { inputUsdPerMillion, outputUsdPerMillion, cachedInputUsdPerMillion? } }`; explicit entries override the built-in defaults per model [env: ISOQUANT_PRICING=]
      --generation-effort-default <GENERATION_EFFORT_DEFAULT>
          Reasoning effort when the envelope omits `effort` (default low) [env: GENERATION_EFFORT_DEFAULT=]
      --generation-effort-max <GENERATION_EFFORT_MAX>
          Ceiling on an explicit `effort` ask; stronger asks clamp to it (default max) [env: GENERATION_EFFORT_MAX=]
      --generation-max-output-tokens <GENERATION_MAX_OUTPUT_TOKENS>
          Output-token default and ceiling per model call (default 4096) [env: GENERATION_MAX_OUTPUT_TOKENS=]
      --generation-temperature <GENERATION_TEMPERATURE>
          Sampling temperature when the envelope omits it (default 0.9) [env: GENERATION_TEMPERATURE=]
      --openrouter-effort-default <OPENROUTER_EFFORT_DEFAULT>
          Legacy input for `--generation-effort-default`; the canonical knob wins when both are set [env: OPENROUTER_EFFORT_DEFAULT=]
      --openrouter-effort-max <OPENROUTER_EFFORT_MAX>
          Legacy input for `--generation-effort-max`; the canonical knob wins when both are set [env: OPENROUTER_EFFORT_MAX=]
      --openrouter-max-output-tokens <OPENROUTER_MAX_OUTPUT_TOKENS>
          Legacy input for `--generation-max-output-tokens`; the canonical knob wins when both are set [env: OPENROUTER_MAX_OUTPUT_TOKENS=]
      --openrouter-temperature <OPENROUTER_TEMPERATURE>
          Legacy input for `--generation-temperature`; the canonical knob wins when both are set [env: OPENROUTER_TEMPERATURE=]
      --generation-total-timeout-default-ms <GENERATION_TOTAL_TIMEOUT_DEFAULT_MS>
          Absolute backstop over one generation attempt; boot keeps it under the total ceiling [env: GENERATION_TOTAL_TIMEOUT_DEFAULT_MS=] [default: 60000]
      --generation-stream-idle-timeout-ms <GENERATION_STREAM_IDLE_TIMEOUT_MS>
          Abort a stalled stream after this silence; envelope `idleMs` can only tighten it [env: GENERATION_STREAM_IDLE_TIMEOUT_MS=] [default: 35000]
      --generation-graph-step-ceiling <GENERATION_GRAPH_STEP_CEILING>
          Operator ceiling on a push graph-step budget; over-asks clamp to it with a WARN. Unset leaves the runtime default; an explicit value must cover the fixed floor of 17 [env: GENERATION_GRAPH_STEP_CEILING=]
      --search-provider-timeout-ms <SEARCH_PROVIDER_TIMEOUT_MS>
          Per-tool execution timeout for search providers (ms, >=100). A wedged provider becomes an error observation at this bound [env: SEARCH_PROVIDER_TIMEOUT_MS=] [default: 15000]
      --search-max-results <SEARCH_MAX_RESULTS>
          Result count sent to the model; caps a merge tier's fused list and each flat provider query (>=1) [env: SEARCH_MAX_RESULTS=] [default: 5]
      --search-allowed-provider-order <SEARCH_ALLOWED_PROVIDER_ORDER>
          Comma-separated search provider slugs a push's preference may use (unset = the implemented set, in order) [env: SEARCH_ALLOWED_PROVIDER_ORDER=]
      --search-page-bodies-enabled <SEARCH_PAGE_BODIES_ENABLED>
          Content ask gate: on admits page bodies riding search results (off by default; off drops every content ask with one WARN) [env: SEARCH_PAGE_BODIES_ENABLED=] [default: off]
      --search-page-body-token-ceiling <SEARCH_PAGE_BODY_TOKEN_CEILING>
          Content token ceiling: a push's budgetTokens composes with this by minimum (tokens, >=1 when set; unset = unbounded) [env: SEARCH_PAGE_BODY_TOKEN_CEILING=]
      --brave-api-key <BRAVE_API_KEY>
          Brave Search subscription token (unset degrades to an error observation, never a failed generation) [env: BRAVE_API_KEY]
      --brave-base-url <BRAVE_BASE_URL>
          Brave Search API base URL [env: BRAVE_BASE_URL=]
      --exa-api-key <EXA_API_KEY>
          Exa API key (unset degrades to an error observation) [env: EXA_API_KEY]
      --exa-base-url <EXA_BASE_URL>
          Exa search API base URL [env: EXA_BASE_URL=]
      --firecrawl-api-key <FIRECRAWL_API_KEY>
          Firecrawl API key (unset degrades to an error observation) [env: FIRECRAWL_API_KEY]
      --firecrawl-base-url <FIRECRAWL_BASE_URL>
          Firecrawl search API base URL (the search rides /v2) [env: FIRECRAWL_BASE_URL=]
      --octen-api-key <OCTEN_API_KEY>
          Octen API key (unset degrades to an error observation) [env: OCTEN_API_KEY]
      --octen-base-url <OCTEN_BASE_URL>
          Octen search API base URL [env: OCTEN_BASE_URL=]
      --fetch-extra-methods <FETCH_EXTRA_METHODS>
          Comma-separated authorized HTTP verbs over the always-bound GET/HEAD floor (default POST,PUT,DELETE) [env: FETCH_EXTRA_METHODS=]
      --fetch-implicit-binding-enabled <FETCH_IMPLICIT_BINDING_ENABLED>
          Bind fetch by default independently of MCP (on by default); off suppresses implicit fetch while an explicit fetch field still binds [env: FETCH_IMPLICIT_BINDING_ENABLED=] [default: on]
      --fetch-max-hops <FETCH_MAX_HOPS>
          Redirect-hop hard cap; every hop re-resolves and re-validates (>=0) [env: FETCH_MAX_HOPS=] [default: 8]
      --fetch-timeout-ms <FETCH_TIMEOUT_MS>
          Per-request whole-chain HTTP timeout hard cap; must sit strictly under the search tool timeout (ms, >=100) [env: FETCH_TIMEOUT_MS=] [default: 8000]
      --fetch-max-response-bytes <FETCH_MAX_RESPONSE_BYTES>
          Per-request response byte-cap hard cap (bytes, >=1024) [env: FETCH_MAX_RESPONSE_BYTES=] [default: 5242880]
      --fetch-shrink-threshold-bytes <FETCH_SHRINK_THRESHOLD_BYTES>
          Extracted HTML, Markdown, and text responses above this UTF-8 size shrink with `[truncated]` (SVG capped at 64 KiB) when shrinking is on (bytes, >=11; default 262144) [env: FETCH_SHRINK_THRESHOLD_BYTES=] [default: 262144]
      --fetch-host-blocklist <FETCH_HOST_BLOCKLIST>
          Comma-separated hostnames the engine denies before the chain runs [env: FETCH_HOST_BLOCKLIST=]
      --fetch-host-allowlist <FETCH_HOST_ALLOWLIST>
          Comma-separated hostnames allowlist mode permits (inert while the mode is off) [env: FETCH_HOST_ALLOWLIST=]
      --fetch-host-allowlist-only <FETCH_HOST_ALLOWLIST_ONLY>
          Allowlist mode: on = only the allowlist's domains are fetchable [env: FETCH_HOST_ALLOWLIST_ONLY=] [default: off]
      --fetch-skip-ssrf-check-for-allowed-hosts <FETCH_SKIP_SSRF_CHECK_FOR_ALLOWED_HOSTS>
          Skip the SSRF checks for hosts the allowlist already bounds (inert while allowlist mode is off) [env: FETCH_SKIP_SSRF_CHECK_FOR_ALLOWED_HOSTS=] [default: off]
      --fetch-signer <FETCH_SIGNER>
          The signer seam, reserved: only `none` boots; any other value refuses [env: FETCH_SIGNER=] [default: none]
      --fetch-signer-key-ref <FETCH_SIGNER_KEY_REF>
          The reserved signer's key reference: accepted and inert [env: FETCH_SIGNER_KEY_REF]
      --callback-url <CALLBACK_URL>
          The configured Outlet: where outcomes go when an envelope has no replyTo [env: CALLBACK_URL=]
      --callback-secret <CALLBACK_SECRET>
          Keys the outcome Digest proof on the configured Outlet; at least 16 characters [env: CALLBACK_SECRET]
      --callback-attempts <CALLBACK_ATTEMPTS>
          Outlet attempts per outcome (1..=10) [env: CALLBACK_ATTEMPTS=] [default: 3]
      --callback-timeout-ms <CALLBACK_TIMEOUT_MS>
          Per-attempt outlet timeout [env: CALLBACK_TIMEOUT_MS=] [default: 5000]
      --callback-retry-backoff-base-ms <CALLBACK_RETRY_BACKOFF_BASE_MS>
          Outlet backoff base; attempt n waits base × 2^(n-1) before the next [env: CALLBACK_RETRY_BACKOFF_BASE_MS=] [default: 1000]
      --working-line-reporting-enabled <WORKING_LINE_REPORTING_ENABLED>
          Best-effort working-line plan POSTs to the outcome route; `off` overrides every envelope `reportPlan` ask (default `on`; deploy compatible receivers first) [env: WORKING_LINE_REPORTING_ENABLED=] [default: on]
      --steering-settled-window-seconds <STEERING_SETTLED_WINDOW_SECONDS>
          How long a `settled` record refuses steering, in seconds [env: STEERING_SETTLED_WINDOW_SECONDS=] [default: 300]
      --steering-max-text-bytes <STEERING_MAX_TEXT_BYTES>
          The UTF-8 byte bound on one steering text [env: STEERING_MAX_TEXT_BYTES=] [default: 8192]
      --generation-total-timeout-ceiling-ms <GENERATION_TOTAL_TIMEOUT_CEILING_MS>
          The hard ceiling on one generation; it also bounds the heartbeat hold [env: GENERATION_TOTAL_TIMEOUT_CEILING_MS=] [default: 115000]
      --context-idle-ttl-seconds <CONTEXT_IDLE_TTL_SECONDS>
          Idle TTL for server-owned Agent context: every delivered append refreshes it [env: CONTEXT_IDLE_TTL_SECONDS=] [default: 2592000]
      --task-persist-estimated-turns-threshold <TASK_PERSIST_ESTIMATED_TURNS_THRESHOLD>
          Redis task admission threshold: only estimates above this register [env: TASK_PERSIST_ESTIMATED_TURNS_THRESHOLD=] [default: 3]
      --task-description-max-bytes <TASK_DESCRIPTION_MAX_BYTES>
          Ceiling for model-authored task descriptions, in UTF-8 bytes [env: TASK_DESCRIPTION_MAX_BYTES=] [default: 512]
      --task-entry-ttl-seconds <TASK_ENTRY_TTL_SECONDS>
          The task entry's static TTL backstop; floor-clamped at boot to the generation ceiling plus the settle margin when unset or lower [env: TASK_ENTRY_TTL_SECONDS=]
      --task-list-max <TASK_LIST_MAX>
          Maximum live tasks returned by the intake task list, newest first [env: TASK_LIST_MAX=] [default: 10]
      --shutdown-grace-ms <SHUTDOWN_GRACE_MS>
          How long shutdown waits for in-flight attempts to settle; defaults to (and may not be below) the heartbeat hold's stop bound [env: SHUTDOWN_GRACE_MS=]
      --langfuse-public-key <LANGFUSE_PUBLIC_KEY>
          Langfuse public key: tracing and prompt serving stay off while the key pair is absent [env: LANGFUSE_PUBLIC_KEY]
      --langfuse-secret-key <LANGFUSE_SECRET_KEY>
          Langfuse secret key: must be set together with the public key [env: LANGFUSE_SECRET_KEY]
      --langfuse-base-url <LANGFUSE_BASE_URL>
          Langfuse instance traces export to and prompts serve from [env: LANGFUSE_BASE_URL=]
      --langfuse-environment <LANGFUSE_ENVIRONMENT>
          Environment label attached to exported traces [env: LANGFUSE_ENVIRONMENT=]
      --langfuse-mask-ambient <LANGFUSE_MASK_AMBIENT>
          Ambient-facts mask over the whole export: `on` (the default) redacts trace inputs and ambient blocks to `[masked]`; `off` exports values verbatim as the operator's explicit choice [env: LANGFUSE_MASK_AMBIENT=] [default: on]
      --langfuse-core-prompt-name <LANGFUSE_CORE_PROMPT_NAME>
          The Langfuse prompt serving the core body; the envelope selection overrides it per push [env: LANGFUSE_CORE_PROMPT_NAME=]
      --langfuse-identity-prompt-name <LANGFUSE_IDENTITY_PROMPT_NAME>
          The Langfuse prompt serving the identity body [env: LANGFUSE_IDENTITY_PROMPT_NAME=]
      --langfuse-persona-prompt-name <LANGFUSE_PERSONA_PROMPT_NAME>
          The Langfuse prompt serving the persona body; an empty served body omits the message [env: LANGFUSE_PERSONA_PROMPT_NAME=]
      --langfuse-tools-guide-prompt-name <LANGFUSE_TOOLS_GUIDE_PROMPT_NAME>
          The Langfuse prompt serving the tools-guide body; an empty served body omits the message [env: LANGFUSE_TOOLS_GUIDE_PROMPT_NAME=]
      --langfuse-prompt-label <LANGFUSE_PROMPT_LABEL>
          The Langfuse label every resolution asks for; an envelope selection label overrides it for the core hop [env: LANGFUSE_PROMPT_LABEL=]
      --langfuse-prompt-resolution-budget-ms <LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS>
          Hard budget for one Langfuse prompt fetch: boot and cold resolutions race it, and expiry serves the bundled template — never a boot refusal, never a stalled reply [env: LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS=] [default: 5000]
      --mcp-server-registry-json <MCP_SERVER_REGISTRY_JSON>
          The MCP server registry: a strict JSON array of entries `{id, url, protocolVersion?, headers? | tokenEnv? | auth?, actor?, tools?, toolShrink?, shrinkDefault?, toolTimeoutsMs?, timeoutDefaultMs?}`. Malformed shapes fail boot; stdio shapes name the out-of-scope ruling. Unset means the empty registry [env: MCP_SERVER_REGISTRY_JSON=]
      --mcp-inline-servers-enabled <MCP_INLINE_SERVERS_ENABLED>
          The envelope-servers kill-switch: `off` closes the per-push inline MCP extension surface without unregistering anything (default `on`) [env: MCP_INLINE_SERVERS_ENABLED=] [default: on]
      --tool-result-shrink-enabled <TOOL_RESULT_SHRINK_ENABLED>
          Shrink over-cap MCP tool results per the registry's shrink policies (`on` by default); `off` keeps the blanket refusal [env: TOOL_RESULT_SHRINK_ENABLED=] [default: on]
      --mcp-tool-catalog-ttl-ms <MCP_TOOL_CATALOG_TTL_MS>
          Fixed lifetime of every server's catalog entry, in ms (>= 1000; unset applies the 21.6M default). Schema freshness under operator control; server hints never apply [env: MCP_TOOL_CATALOG_TTL_MS=]
      --mcp-operation-timeout-ms <MCP_OPERATION_TIMEOUT_MS>
          Per-MCP-call bound in ms (>= 100); a wedged call becomes an Error observation at this bound [env: MCP_OPERATION_TIMEOUT_MS=] [default: 30000]
      --mcp-fallback-tool-result-max-bytes <MCP_FALLBACK_TOOL_RESULT_MAX_BYTES>
          Per-call result byte cap (>= 1024); over it an Error observation names the cap, never a truncation [env: MCP_FALLBACK_TOOL_RESULT_MAX_BYTES=] [default: 262144]
      --mcp-tool-definition-max-bytes <MCP_TOOL_DEFINITION_MAX_BYTES>
          Per-tool-definition byte cap (>= 1024); over-cap definitions filter at registration with a WARN, never reaching the model [env: MCP_TOOL_DEFINITION_MAX_BYTES=] [default: 16384]
      --mcp-tools-max-per-server <MCP_TOOLS_MAX_PER_SERVER>
          Per-server tool-count cap (>= 1); first-N in tools/list order bind, with a registry entry's allowlisted tools kept first, the WARN names the trim [env: MCP_TOOLS_MAX_PER_SERVER=] [default: 32]
      --mcp-tools-max-bound <MCP_TOOLS_MAX_BOUND>
          Per-push bound-tool-count cap across every bound server (>= 1) [env: MCP_TOOLS_MAX_BOUND=] [default: 64]
      --mcp-trusted-hosts <MCP_TRUSTED_HOSTS>
          Comma-separated hostnames trusted without SSRF address checks [env: MCP_TRUSTED_HOSTS=]
      --mcp-trusted-hosts-only <MCP_TRUSTED_HOSTS_ONLY>
          `on` admits only allowlisted hosts on MCP connections (default `off`) [env: MCP_TRUSTED_HOSTS_ONLY=] [default: off]
      --mcp-skip-ssrf-check-for-actor <MCP_SKIP_SSRF_CHECK_FOR_ACTOR>
          `on` trusts an actor-enabled server's exact host without the SSRF address check; ignored in allowlist-only mode (default `on`) [env: MCP_SKIP_SSRF_CHECK_FOR_ACTOR=] [default: on]
      --tool-turn-suggestion-default <TOOL_TURN_SUGGESTION_DEFAULT>
          Default cap on tool-loop turns per generation attempt (>= 1) [env: TOOL_TURN_SUGGESTION_DEFAULT=] [default: 6]
      --inline-compact-enabled <INLINE_COMPACT_ENABLED>
          Default for in-flight history compaction beside tool execution when Envelope `inlineCompact` is omitted (`on` or `off`, default `off`) [env: INLINE_COMPACT_ENABLED=] [default: off]
      --inline-compact-token-threshold <INLINE_COMPACT_TOKEN_THRESHOLD>
          Estimated transcript token threshold above which in-flight compaction triggers (> n, default 150000, >= 0) [env: INLINE_COMPACT_TOKEN_THRESHOLD=] [default: 150000]
      --inline-compact-keep-messages <INLINE_COMPACT_KEEP_MESSAGES>
          Minimum number of recent non-system messages kept verbatim when in-flight compaction runs (>= 1, default 20) [env: INLINE_COMPACT_KEEP_MESSAGES=] [default: 20]
      --inline-compact-summary-target-tokens <INLINE_COMPACT_SUMMARY_TARGET_TOKENS>
          Target summary token budget for inline compaction (>= 1, default 8000) [env: INLINE_COMPACT_SUMMARY_TARGET_TOKENS=] [default: 8000]
      --inline-compact-timeout-ms <INLINE_COMPACT_TIMEOUT_MS>
          Per-check timeout for auxiliary in-flight compaction inference (ms, >= 100, default 30000) [env: INLINE_COMPACT_TIMEOUT_MS=] [default: 30000]
      --inline-compact-inference-routing <INLINE_COMPACT_INFERENCE_ROUTING>
          Optional inline compaction inference routes as a non-empty JSON array; when unset, reuses reply inference routing with maxOutputTokens 8000 [env: INLINE_COMPACT_INFERENCE_ROUTING=]
  -h, --help
          Print help
```

## tessera simulate

```text
Drive a local generation through the real intake with a loopback outlet

Usage: tessera simulate [OPTIONS]

Options:
      --message <MESSAGE>
          One message to deliver; required unless `--interactive` is set
      --interactive
          Read messages line by line from stdin instead of sending one push
      --agent-id <AGENT_ID>
          The agent the simulated pushes belong to [default: simulate-agent]
      --interface-id <INTERFACE_ID>
          The interface the simulated pushes arrive through [default: web]
      --agent-name <AGENT_NAME>
          The agent name rendered into the identity prompt
      --model <MODEL>
          The inference model for every simulated push [env: OPENROUTER_MODEL=] [default: deepseek/deepseek-v4.1-flash-1017]
      --effort <EFFORT>
          Reasoning effort for a simulated push; unset leaves the daemon default [env: GENERATION_EFFORT_DEFAULT=]
      --temperature <TEMPERATURE>
          Sampling temperature for a simulated push: finite, 0-2; unset leaves the daemon default
      --max-output-tokens <MAX_OUTPUT_TOKENS>
          Output token ceiling for a simulated push (>= 1); unset leaves the daemon default
      --api-key <API_KEY>
          OpenRouter key; `OPENROUTER_API_KEY` wins over omission [env: OPENROUTER_API_KEY]
      --base-url <BASE_URL>
          OpenAI-compatible base URL override (`OPENROUTER_BASE_URL`) [env: OPENROUTER_BASE_URL=]
      --timeout-ms <TIMEOUT_MS>
          Absolute backstop over one simulated generation [env: GENERATION_TOTAL_TIMEOUT_DEFAULT_MS=] [default: 60000]
      --idle-ms <IDLE_MS>
          Abort a silent stream after this silence; only ever tightens the wait [env: GENERATION_STREAM_IDLE_TIMEOUT_MS=] [default: 35000]
      --search-json <SEARCH_JSON>
          The envelope's `search` field as JSON, validated up front (e.g. `'{"provider":["exa"]}'`); unset omits the field
      --fetch-json <FETCH_JSON>
          The envelope's `fetch` field as JSON (e.g. `'{"methods":["POST"]}'`); unset omits the field
      --fetch-off
          Force the envelope's fetch ring off (`fetch: {"off": true}`); conflicts with --fetch-json
      --dynamic-prompt <DYNAMIC_PROMPT>
          The envelope's dynamic prompt level; unset omits the field
      --system-message <SYSTEM_MESSAGE>
          Caller-authored inline system message served verbatim (must not be blank)
      --inference-json <INFERENCE_JSON>
          The envelope's inference policy as JSON (e.g. `'[{"service":"openrouter","model":"mock/direct"}]'`); unset keeps --model, and a non-default --model alongside it is refused
      --mcp-json <MCP_JSON>
          The envelope's `mcp` field as JSON (e.g. `'{"servers":["reference"]}'`); unset omits the field
      --actor-json <ACTOR_JSON>
          The envelope's `actor` field as JSON; unset omits the field
      --prompt-name <PROMPT_NAME>
          The envelope's prompt selection name; unset omits the selection
      --prompt-label <PROMPT_LABEL>
          The exact label the core prompt serves under (requires --prompt-name)
      --ambient-json <AMBIENT_JSON>
          The envelope's `ambient` field as JSON (e.g. `'{"timezone":"Europe/Paris"}'`)
      --generation-json <GENERATION_JSON>
          The envelope's `generation` field as JSON (e.g. `'{"idleMs":10000}'`)
      --report-plan <REPORT_PLAN>
          Optional working lines for every push (default on; off carries `reportPlan: false`) [env: REPORT_PLAN=] [default: on]
      --inline-compact <INLINE_COMPACT>
          Override inline compaction on each push (`on` or `off`; omitted uses the daemon default)
      --file <FILES>
          Attach one or more local files to the simulated push (repeatable)
      --steer-after-ms <STEER_AFTER_MS>
          On one-shot runs, POST one steering entry this long after the push is accepted — the caller-steering rehearsal (requires --message and --steer-text; the session steers with /steer)
      --steer-text <STEER_TEXT>
          The steering text POSTed `steer-after-ms` after the accepted push
      --intake-url <INTAKE_URL>
          Base URL of the intake door to drive instead of the local loopback inlet (external-daemon mode; `SIMULATOR_INTAKE_URL`) [env: SIMULATOR_INTAKE_URL=]
      --intake-key <INTAKE_KEY>
          One of the door's per-caller key values, sent as the `x-api-key` header (`SIMULATOR_INTAKE_KEY`) [env: SIMULATOR_INTAKE_KEY]
      --port <PORT>
          Port the loopback outlet endpoint listens on in external-daemon mode [default: 8099]
      --pending-warn-ms <PENDING_WARN_MS>
          Session only: warn once per still-pending turn after this long — a retry hint, never an expiry (turns never expire; 0 disables) [env: SIMULATOR_PENDING_WARN_MS=] [default: 60000]
  -h, --help
          Print help
```

## tessera postprocess

```text
Run the post-processor that compacts stored Agent context from the postprocess queue and delivers fresh summaries to the sink

Usage: tessera postprocess [OPTIONS]

Options:
      --postprocess-queue-url <POSTPROCESS_QUEUE_URL>
          SQS queue URL the consumer drains — one postprocess job per settled attempt (standard queue; dead-lettering is the queue's redrive policy). Full HTTPS URL (a plain-http loopback URL is admitted for the LocalStack dev profile). Required [env: POSTPROCESS_QUEUE_URL=]
      --aws-region <AWS_REGION>
          AWS region of the postprocess queue (unset = the standard AWS chain resolves region and credentials) [env: AWS_REGION=]
      --s3-claim-check-bucket <S3_CLAIM_CHECK_BUCKET>
          The claim-check S3 bucket postprocess jobs past the SQS inline bound lift their bytes into (a bucket name, never a URL or ARN; job objects live under `gordon-postprocess/`); absent means each pointer receive logs one ERROR and leaves the message for redelivery until the queue redrive parks it on the DLQ [env: S3_CLAIM_CHECK_BUCKET=]
      --run-sqs-s3-endpoint-url <RUN_SQS_S3_ENDPOINT_URL>
          Endpoint override for SQS and S3 (LocalStack) [env: RUN_SQS_S3_ENDPOINT_URL=]
      --redis-uri <REDIS_URI>
          Redis URI backing the context store the consumer compacts [env: REDIS_URI] [default: redis://:password@localhost:6382/24]
      --redis-key-prefix <REDIS_KEY_PREFIX>
          Redis key prefix scoping the context store [env: REDIS_KEY_PREFIX=] [default: tessera:]
      --postprocess-workers <POSTPROCESS_WORKERS>
          Worker loops against the queue — one message per receive per worker, N-replica-safe against one queue (>= 1) [env: POSTPROCESS_WORKERS=] [default: 1]
      --postprocess-visibility-timeout-seconds <POSTPROCESS_VISIBILITY_TIMEOUT_SECONDS>
          Per-receive invisibility window (s, must exceed the derived deadline's fixed 30 s margin — the per-job deadline derives from it). Job invisibility tracks job duration without touching queue-side config [env: POSTPROCESS_VISIBILITY_TIMEOUT_SECONDS=] [default: 300]
      --shutdown-grace-ms <SHUTDOWN_GRACE_MS>
          SIGTERM/SIGINT drain grace before forced exit (ms, >= 1000) — the stop halts new receives, drains in-flight jobs under this bound, then exits (an unfinished job is cut UNDELETED and redelivers via visibility) [env: SHUTDOWN_GRACE_MS=] [default: 30000]
      --postprocess-compact-inference-routing <POSTPROCESS_COMPACT_INFERENCE_ROUTING>
          Postprocess compaction inference routes as a non-empty JSON array in fallback order (required) [env: POSTPROCESS_COMPACT_INFERENCE_ROUTING=]
      --postprocess-compact-prompt-name <POSTPROCESS_COMPACT_PROMPT_NAME>
          Compaction prompt name recorded on compaction runs; the bundled template serves (no upstream lookup) [env: POSTPROCESS_COMPACT_PROMPT_NAME=] [default: tessera-compaction]
      --postprocess-compact-keep-messages <POSTPROCESS_COMPACT_KEEP_MESSAGES>
          Minimum number of recent messages kept unsummarized verbatim from the anchor message onward (>= 1) [env: POSTPROCESS_COMPACT_KEEP_MESSAGES=] [default: 20]
      --postprocess-compact-token-threshold <POSTPROCESS_COMPACT_TOKEN_THRESHOLD>
          Estimated token threshold above which postprocess compaction triggers (> n, >= 0) [env: POSTPROCESS_COMPACT_TOKEN_THRESHOLD=] [default: 150000]
      --postprocess-compact-message-threshold <POSTPROCESS_COMPACT_MESSAGE_THRESHOLD>
          Message count threshold above which postprocess compaction triggers (> n, >= 0) [env: POSTPROCESS_COMPACT_MESSAGE_THRESHOLD=] [default: 200]
      --postprocess-compact-summary-target-tokens <POSTPROCESS_COMPACT_SUMMARY_TARGET_TOKENS>
          Target summary token budget; sets `{{targetWords}}` (0.75x) and `{{targetTokens}}` in the compaction system prompt (>= 1, default 8000); output token cap is configured per route in `--postprocess-compact-inference-routing` (8000 when omitted) [env: POSTPROCESS_COMPACT_SUMMARY_TARGET_TOKENS=] [default: 8000]
      --isoquant-api-key <ISOQUANT_API_KEY>
          Isoquant [env: ISOQUANT_API_KEY]
      --isoquant-base-url <ISOQUANT_BASE_URL>
          Isoquant Chat Completions base URL [env: ISOQUANT_BASE_URL=] [default: https://api.isoquant.ai/v1]
      --isoquant-pricing <ISOQUANT_PRICING>
          Isoquant per-model USD rates per million tokens as a strict JSON object; explicit entries override the built-in defaults per model [env: ISOQUANT_PRICING=]
      --openrouter-api-key <OPENROUTER_API_KEY>
          OpenRouter API key, required when postprocess inference selects OpenRouter [env: OPENROUTER_API_KEY]
      --openrouter-base-url <OPENROUTER_BASE_URL>
          OpenRouter OpenAI-compatible base URL [env: OPENROUTER_BASE_URL=]
      --openrouter-site-url <OPENROUTER_SITE_URL>
          Reserved OpenRouter attribution URL (accepted for source parity; the inference client sends no attribution headers yet) [env: OPENROUTER_SITE_URL=]
      --openrouter-site-name <OPENROUTER_SITE_NAME>
          Reserved OpenRouter attribution name (accepted for source parity; the inference client sends no attribution headers yet) [env: OPENROUTER_SITE_NAME=]
      --openrouter-app-categories <OPENROUTER_APP_CATEGORIES>
          Reserved OpenRouter attribution categories (accepted for source parity; the inference client sends no attribution headers yet) [env: OPENROUTER_APP_CATEGORIES=]
      --langfuse-public-key <LANGFUSE_PUBLIC_KEY>
          Reserved Langfuse public key (accepted for source parity; the consumer runs untraced on the bundled template) [env: LANGFUSE_PUBLIC_KEY]
      --langfuse-secret-key <LANGFUSE_SECRET_KEY>
          Reserved Langfuse secret key (accepted for source parity; the consumer runs untraced on the bundled template) [env: LANGFUSE_SECRET_KEY]
      --langfuse-base-url <LANGFUSE_BASE_URL>
          Reserved Langfuse base URL (accepted for source parity) [env: LANGFUSE_BASE_URL=] [default: https://cloud.langfuse.com]
      --langfuse-environment <LANGFUSE_ENVIRONMENT>
          Reserved Langfuse environment label (accepted for source parity) [env: LANGFUSE_ENVIRONMENT=]
      --langfuse-mask-ambient <LANGFUSE_MASK_AMBIENT>
          Reserved ambient-facts mask posture (accepted for source parity; must be `on` or `off`) [env: LANGFUSE_MASK_AMBIENT=] [default: on]
      --langfuse-prompt-resolution-budget-ms <LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS>
          Reserved prompt-resolution budget in ms (accepted for source parity; >= 100) [env: LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS=] [default: 5000]
      --postprocess-compact-sink-url <POSTPROCESS_COMPACT_SINK_URL>
          Compaction sink URL the fresh summary POSTs to — digest-proved egress (the outlet proof scheme reused verbatim); required with `--postprocess-compact-sink-secret` [env: POSTPROCESS_COMPACT_SINK_URL=]
      --postprocess-compact-sink-secret <POSTPROCESS_COMPACT_SINK_SECRET>
          Shared secret keying the sink POST's digest proof (HMAC-SHA3-512, `x-timestamp` + `x-digest`); required with `--postprocess-compact-sink-url` [env: POSTPROCESS_COMPACT_SINK_SECRET]
  -h, --help
          Print help
```
