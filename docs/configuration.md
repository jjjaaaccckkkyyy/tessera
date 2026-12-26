# Configuration reference

Every operator knob: flag wins over env wins over the built-in default. Config structs live in `crates/tessera-http/src/config.rs` (`HttpArgs`), `crates/tessera-mcp-server/src/config.rs` (`McpServerArgs`), `crates/tessera-worker/src/config/args.rs` (`WorkerArgs`), and `crates/tessera-internal-mcp/src/config.rs` (`InternalMcpArgs`), shared between the standalone binaries (`tessera-http`, `tessera-mcp-server`, `tessera-worker`, `tessera-internal-mcp`) and the `tessera` subcommands (`tessera http`, `tessera mcp`, `tessera worker`, `tessera internal-mcp`).

## tessera http

```text
Usage: tessera http [OPTIONS]

Options:
      --auth-config-file <AUTH_CONFIG_FILE>
          Path to the JSON OAuth/auth configuration file (clients, TTLs, cookie names, optional signing keys) [env: AUTH_CONFIG_FILE=] [default: config/auth.json]
      --port <PORT>
          HTTP listen port; 0 asks the kernel for one [env: INTAKE_PORT=] [default: 8090]
      --run-sqs-s3-endpoint-url <RUN_SQS_S3_ENDPOINT_URL>
          Endpoint override for DynamoDB (LocalStack) [env: RUN_SQS_S3_ENDPOINT_URL=]
      --kms-endpoint-url <KMS_ENDPOINT_URL>
          Endpoint override for AWS KMS (LocalStack or mock KMS) [env: KMS_ENDPOINT_URL=]
      --public-http-origin <PUBLIC_HTTP_ORIGIN>
          Public browser origin (overrides `origin` in AUTH_CONFIG_FILE) [env: PUBLIC_HTTP_ORIGIN=]
      --public-rp-id <PUBLIC_RP_ID>
          WebAuthn Relying Party ID (overrides `rpId` in AUTH_CONFIG_FILE) [env: PUBLIC_RP_ID=]
      --oauth-issuer-url <OAUTH_ISSUER_URL>
          Public OAuth 2.1 / OIDC issuer URL (overrides `issuer` in AUTH_CONFIG_FILE) [env: OAUTH_ISSUER_URL=]
      --oauth-audience <OAUTH_AUDIENCE>
          Expected JWT `aud` claim (overrides `audience` in AUTH_CONFIG_FILE) [env: OAUTH_AUDIENCE=]
      --auth-table-name <AUTH_TABLE_NAME>
          DynamoDB auth table name (overrides `table` in AUTH_CONFIG_FILE) [env: AUTH_TABLE_NAME=]
      --mail-url <MAIL_URL>
          Mail bridge HTTP endpoint URL for OTP delivery (overrides `mailUrl` in AUTH_CONFIG_FILE) [env: MAIL_URL=]
      --mail-token <MAIL_TOKEN>
          Bearer token for the mail bridge (overrides `mailToken` in AUTH_CONFIG_FILE) [env: MAIL_TOKEN=]
      --cookie-secret <COOKIE_SECRET>
          Session/CSRF cookie HMAC secret, at least 32 bytes (overrides `cookieSecret` in AUTH_CONFIG_FILE) [env: COOKIE_SECRET=]
      --kms-signing-key-id <KMS_SIGNING_KEY_ID>
          Active AWS KMS P-256 signing key ID, ARN, or alias (injects an active KMS entry into `signingKeys`) [env: KMS_SIGNING_KEY_ID=]
      --kms-signing-kid <KMS_SIGNING_KID>
          JWK `kid` for the active AWS KMS signing key configured via `--kms-signing-key-id` [env: KMS_SIGNING_KID=] [default: kms-active]
  -h, --help
          Print help
```

## tessera mcp

```text
Usage: tessera mcp [OPTIONS]

Options:
      --port <PORT>
          Listen port for the inbound MCP Streamable HTTP server [env: MCP_SERVER_PORT=] [default: 8091]
      --public-url <PUBLIC_URL>
          Public URL of this MCP server (advertised as `resource` in RFC 9728 metadata) [env: MCP_PUBLIC_URL=] [default: http://localhost:8091]
      --oauth-issuer-url <OAUTH_ISSUER_URL>
          Public OAuth 2.1 issuer URL (verified in JWT `iss` and advertised in RFC 9728) [env: OAUTH_ISSUER_URL=] [default: http://localhost:8090]
      --oauth-audience <OAUTH_AUDIENCE>
          Expected JWT `aud` value (in addition to `public_url`) [env: OAUTH_AUDIENCE=] [default: http://localhost:8090]
      --oauth-jwks-url <OAUTH_JWKS_URL>
          Internal or public JWKS endpoint URL used for stateless Ed25519 verification [env: OAUTH_JWKS_URL=] [default: http://localhost:8090/.well-known/jwks.json]
      --allowed-origins <ALLOWED_ORIGINS>
          Comma-separated allowed Origin headers (loopback origins are allowed by default) [env: MCP_ALLOWED_ORIGINS=] [default: http://localhost:8090,http://localhost:8091,http://127.0.0.1:8090,http://127.0.0.1:8091]
      --auth-table-name <AUTH_TABLE_NAME>
          DynamoDB table storing owner agent/message bindings (shared with tessera-http) [env: AUTH_TABLE_NAME=] [default: tessera-auth]
      --envelope-queue-url <ENVELOPE_QUEUE_URL>
          [env: ENVELOPE_QUEUE_URL=]
      --s3-claim-check-bucket <S3_CLAIM_CHECK_BUCKET>
          [env: S3_CLAIM_CHECK_BUCKET=]
      --run-sqs-s3-endpoint-url <RUN_SQS_S3_ENDPOINT_URL>
          [env: RUN_SQS_S3_ENDPOINT_URL=]
      --redis-uri <REDIS_URI>
          [env: REDIS_URI] [default: redis://:password@localhost:6382/24]
      --redis-key-prefix <REDIS_KEY_PREFIX>
          [env: REDIS_KEY_PREFIX=] [default: tessera:]
      --message-state-ttl-seconds <MESSAGE_STATE_TTL_SECONDS>
          [env: MESSAGE_STATE_TTL_SECONDS=] [default: 3600]
      --intake-queue-depth-limit <INTAKE_QUEUE_DEPTH_LIMIT>
          [env: INTAKE_QUEUE_DEPTH_LIMIT=] [default: 100]
      --openrouter-model <OPENROUTER_MODEL>
          [env: OPENROUTER_MODEL=] [default: deepseek/deepseek-v4.1-flash-1017]
      --enabled-providers <ENABLED_PROVIDERS>
          [env: INTAKE_ENABLED_PROVIDERS=] [default: openrouter]
      --task-list-max <TASK_LIST_MAX>
          [env: TASK_LIST_MAX=] [default: 20]
      --steering-max-text-bytes <STEERING_MAX_TEXT_BYTES>
          [env: STEERING_MAX_TEXT_BYTES=] [default: 4096]
      --steering-ttl-seconds <STEERING_TTL_SECONDS>
          [env: STEERING_TTL_SECONDS=] [default: 300]
  -h, --help
          Print help
```

## tessera worker

```text
Usage: tessera worker [OPTIONS]

Options:
      --health-port <HEALTH_PORT>
          Port for the minimal TCP `/healthz` and `/readyz` probe; 0 disables it [env: WORKER_HEALTH_PORT=] [default: 8092]
      --message-state-ttl-seconds <MESSAGE_STATE_TTL_SECONDS>
          How long a committed generationId absorbs retries [env: MESSAGE_STATE_TTL_SECONDS=] [default: 3600]
      --generation-concurrency <GENERATION_CONCURRENCY>
          [env: GENERATION_CONCURRENCY=] [default: 4]
      --envelope-max-age-ms <ENVELOPE_MAX_AGE_MS>
          [env: ENVELOPE_MAX_AGE_MS=] [default: 120000]
      --envelope-queue-url <ENVELOPE_QUEUE_URL>
          [env: ENVELOPE_QUEUE_URL=]
      --s3-claim-check-bucket <S3_CLAIM_CHECK_BUCKET>
          Bucket for envelopes over the SQS inline bound; unset disables the claim-check [env: S3_CLAIM_CHECK_BUCKET=]
      --run-sqs-s3-endpoint-url <RUN_SQS_S3_ENDPOINT_URL>
          Endpoint override for SQS, S3 and DynamoDB (LocalStack) [env: RUN_SQS_S3_ENDPOINT_URL=]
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
          Optional configured callback outlet URL; must be set with CALLBACK_SECRET [env: CALLBACK_URL=]
      --callback-secret <CALLBACK_SECRET>
          Optional configured callback outlet secret; must be set with CALLBACK_URL [env: CALLBACK_SECRET]
      --callback-attempts <CALLBACK_ATTEMPTS>
          Outlet attempts per outcome (1..=10) [env: CALLBACK_ATTEMPTS=] [default: 3]
      --callback-timeout-ms <CALLBACK_TIMEOUT_MS>
          Per-attempt outlet timeout [env: CALLBACK_TIMEOUT_MS=] [default: 5000]
      --callback-retry-backoff-base-ms <CALLBACK_RETRY_BACKOFF_BASE_MS>
          Outlet backoff base; attempt n waits base × 2^(n-1) before the next [env: CALLBACK_RETRY_BACKOFF_BASE_MS=] [default: 1000]
      --working-line-reporting-enabled <WORKING_LINE_REPORTING_ENABLED>
          Best-effort plan events on the registered Outlet; `off` overrides `reportPlan` [env: WORKING_LINE_REPORTING_ENABLED=] [default: on]
      --outlet-flush-timeout-ms <OUTLET_FLUSH_TIMEOUT_MS>
          Drain timeout for queued intermediate outlet frames before terminal `finish()` [env: OUTLET_FLUSH_TIMEOUT_MS=] [default: 250]
      --outlet-channel-capacity <OUTLET_CHANNEL_CAPACITY>
          Bounded FIFO channel capacity per open `OutletStream` [env: OUTLET_CHANNEL_CAPACITY=] [default: 256]
      --steering-settled-window-seconds <STEERING_SETTLED_WINDOW_SECONDS>
          How long a `settled` record refuses steering, in seconds [env: STEERING_SETTLED_WINDOW_SECONDS=] [default: 300]
      --steering-max-text-bytes <STEERING_MAX_TEXT_BYTES>
          The UTF-8 byte bound on one steering text [env: STEERING_MAX_TEXT_BYTES=] [default: 8192]
      --generation-total-timeout-ceiling-ms <GENERATION_TOTAL_TIMEOUT_CEILING_MS>
          The hard ceiling on one generation; it also bounds the heartbeat hold [env: GENERATION_TOTAL_TIMEOUT_CEILING_MS=] [default: 115000]
      --context-table <CONTEXT_TABLE>
          DynamoDB table for Agent context, separate from the auth table [env: CONTEXT_TABLE=] [default: tessera-context]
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
      --mcp-tool-catalog-cache-enabled <MCP_TOOL_CATALOG_CACHE_ENABLED>
          Read and write the shared Redis MCP tool catalog cache (`on` by default); `off` ignores cached entries and runs live `tools/list` on every push [env: MCP_TOOL_CATALOG_CACHE_ENABLED=] [default: on]
      --mcp-tool-catalog-ttl-ms <MCP_TOOL_CATALOG_TTL_MS>
          Operator maximum lifetime of every server's catalog entry, in ms (>= 1000; unset applies the 21.6M default). Server `ttlMs` hints may shorten this lifetime, never extend it [env: MCP_TOOL_CATALOG_TTL_MS=]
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

## Service split and OIDC auth settings

Tessera separates identity issuance from caller gateway traffic:

- **`tessera http`** (and standalone `tessera-http`) serves strictly OAuth 2.1 / OIDC identity, discovery, JWKS, BFF sessions, `PATCH /identity/profile`, `/healthz`, and `/readyz` via `tessera_http::run`. It loads the checked-in non-secret [`config/auth.json`](../config/auth.json) (default `AUTH_CONFIG_FILE`) with scalar/secret overrides from `.env` / CLI flags (`flag > env > JSON > default`), holds P-256 (`ES256`) signing keys (typically via AWS KMS `KMS_SIGNING_KEY_ID`), and requires no LLM credentials, queue URLs, or outbound Outlet sink secrets.
- **`tessera mcp`** (and standalone `tessera-mcp-server`) serves `/mcp` (`send_prompt`, `steer_generation`, `list_tasks`), canonical `GET /v1/events`, `GET /v1/outlets/{outlet_id}/events`, `/.well-known/oauth-protected-resource`, `/healthz`, and `/readyz` via `tessera_mcp_server::run`. It verifies Bearer access tokens and `X-Id-Token` JWTs statelessly via `JwtVerifier`.
- **`tessera worker`** (and standalone `tessera-worker`) runs the SQS Drain loop, LLM generation, outbound MCP, built-in search/fetch, compaction, `OutletRegistry`, and raw-TCP `/healthz` + `/readyz` probe via `tessera_worker::run`.

Key `AuthConfig` JSON fields (`config/auth.json` default; full schema in [`config/auth.example.json`](../config/auth.example.json)) and scopes:

| Field or scope | Default | Purpose |
| --- | --- | --- |
| `origin` (override: `PUBLIC_HTTP_ORIGIN`) | unset (required) | Public browser origin (`http://localhost` permitted for dev; HTTPS otherwise). |
| `rpId` / `rp_id` (override: `PUBLIC_RP_ID`) | unset (required) | WebAuthn Relying Party ID. |
| `issuer` (override: `OAUTH_ISSUER_URL`) | normalized `origin` | OAuth 2.1 / OIDC JWT `iss` claim. |
| `audience` (override: `OAUTH_AUDIENCE`) | `issuer` | Expected OAuth 2.1 JWT `aud` claim. |
| `table` (override: `AUTH_TABLE_NAME`) | `tessera-auth` | DynamoDB table holding auth/identity/session records. |
| `mailUrl` / `mail_url` (override: `MAIL_URL`) | unset (required) | Mail bridge HTTP endpoint for OTP delivery. |
| `mailToken` / `mail_token` (override: `MAIL_TOKEN`) | unset (required) | Bearer token sent to the mail bridge. |
| `cookieSecret` / `cookie_secret` (override: `COOKIE_SECRET`) | unset (optional) | HMAC secret (`>= 32` bytes when set) for CSRF/session binding. |
| `signingKeys[].kmsKeyId` / `kms_key_id` | unset | AWS KMS P-256 key ID/ARN/alias used via `Sign` (`ECDSA_SHA_256`, `RAW`) instead of `privateKeyPem`. Mutually exclusive with `privateKeyPem`. |
| `idTokenTtlSecs` / `id_token_ttl_secs` | `900` | `ES256` OIDC `id_token` lifetime in seconds (must be `>= 1`). |
| `openid` | Public scope | Grants OIDC `id_token` issuance carrying `user_id` (`sub`) and optional `user_name` (`display_name`). |
| `prompts:write` | Public scope | Required by MCP `send_prompt`. Replaces retired `envelopes:write`. |
| `tasks:read` | Public scope | Required by MCP `list_tasks`. |
| `steering:write` | Public scope | Required by MCP `steer_generation`. |
| `outlets:read` | Public scope | Required by `GET /v1/events` and `GET /v1/outlets/{outlet_id}/events`. |
| `outlets:write` | Public scope | Retained public scope for outlet management. |
| `actor` | Privileged (explicit only) | Never granted by default or to BFF cookie sessions. |

Retired scopes `envelopes:write` and `agents:write` are removed.

## tessera-http environment variables

The standalone OAuth 2.1 / OIDC server (`crates/tessera-http/src/config.rs`) merges CLI flags and environment variables over `AUTH_CONFIG_FILE` (precedence: flag > env > JSON > default). It holds no LLM credentials and no outbound Outlet sink secrets.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `AUTH_CONFIG_FILE` | `config/auth.json` | JSON file defining OAuth `clients`, optional TTLs/cookie names, and optional verify-only or local `signingKeys`. |
| `INTAKE_PORT` | `8090` | HTTP listen port (`0` picks an ephemeral port). |
| `RUN_SQS_S3_ENDPOINT_URL` | unset | Endpoint override for DynamoDB (LocalStack). |
| `KMS_ENDPOINT_URL` | unset | Endpoint override for AWS KMS (LocalStack or mock KMS). |
| `PUBLIC_HTTP_ORIGIN` | unset | Overrides `AuthConfig.origin`. |
| `PUBLIC_RP_ID` | unset | Overrides `AuthConfig.rp_id`. |
| `OAUTH_ISSUER_URL` | unset | Overrides `AuthConfig.issuer`. |
| `OAUTH_AUDIENCE` | unset | Overrides `AuthConfig.audience`. |
| `AUTH_TABLE_NAME` | unset (`tessera-auth` in `AuthConfig`) | Overrides `AuthConfig.table`. |
| `MAIL_URL` | unset | Overrides `AuthConfig.mail_url`. |
| `MAIL_TOKEN` | unset | Overrides `AuthConfig.mail_token` (redacted in `Debug`). |
| `COOKIE_SECRET` | unset | Overrides `AuthConfig.cookie_secret` (redacted in `Debug`). |
| `KMS_SIGNING_KEY_ID` | unset | Injects an active AWS KMS P-256 signing key entry into `AuthConfig.signing_keys` (deactivating prior entries). |
| `KMS_SIGNING_KID` | `kms-active` | JWK `kid` for the key injected via `KMS_SIGNING_KEY_ID`. |

## tessera-mcp-server environment variables

The standalone MCP + canonical SSE gateway (`crates/tessera-mcp-server/src/config.rs`) owns `SqsInlet`, `Owners`, and `JwtVerifier`.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `MCP_SERVER_PORT` | `8091` | Listen port for `/mcp` and SSE endpoints. |
| `MCP_PUBLIC_URL` | `http://localhost:8091` | Public URL advertised in RFC 9728 protected-resource metadata. |
| `OAUTH_ISSUER_URL` | `http://localhost:8090` | Expected JWT `iss` claim for access tokens and `id_token`. |
| `OAUTH_AUDIENCE` | `http://localhost:8090` | Expected access token `aud` claim. |
| `OAUTH_JWKS_URL` | `http://localhost:8090/.well-known/jwks.json` | Remote JWKS endpoint used by `JwtVerifier`. |
| `MCP_ALLOWED_ORIGINS` | unset | Optional comma-separated Origin allowlist for `/mcp`. |
| `AUTH_TABLE_NAME` | `tessera-auth` | DynamoDB table holding `generation#<sha256>` ownership bindings. |
| `ENVELOPE_QUEUE_URL` | unset | SQS Standard queue URL for prepared envelopes. |
| `S3_CLAIM_CHECK_BUCKET` | unset | Optional S3 bucket for envelopes larger than 1 MiB. |
| `RUN_SQS_S3_ENDPOINT_URL` | unset | Endpoint override for SQS, S3, and DynamoDB (LocalStack). |
| `REDIS_URI` | `redis://:password@localhost:6382/24` | Redis connection URI for SSE streams, seen marks, steering, and tasks. |
| `REDIS_KEY_PREFIX` | `tessera:` | Prefix applied to Redis keys. |
| `MESSAGE_STATE_TTL_SECONDS` | `3600` | How long a committed `generationId` absorbs retries. |
| `INTAKE_QUEUE_DEPTH_LIMIT` | `100` | Approximate queue depth at which admission returns `503`. |
| `OPENROUTER_MODEL` | default model | Default route passed to `prepare_envelope`. |
| `INTAKE_ENABLED_PROVIDERS` | `openrouter` | Enabled provider slugs for route admission. |
| `TASK_LIST_MAX` | `20` | Maximum live tasks returned by MCP `list_tasks`. |
| `STEERING_MAX_TEXT_BYTES` | `4096` | UTF-8 byte bound for MCP `steer_generation` text. |
| `STEERING_TTL_SECONDS` | `300` | Post-settlement steering rejection window in seconds. |
| `CONTEXT_TABLE` (`--context-table`) | `tessera-context` | DynamoDB table shared between `ContextStore` and `WorkspaceStore` (`ws:*` partitions for agents, threads, thread message metadata, and routines). |
| `ROUTINE_POLL_INTERVAL_MS` (`--routine-poll-interval-ms`) | `15000` | Poll interval in milliseconds for the workspace routine scheduler on `tessera mcp`. |
| `ROUTINE_MIN_INTERVAL_SECS` (`--routine-min-interval-secs`) | `60` | Minimum allowed cadence in seconds when creating or updating a workspace routine. |
| `GENERATION_INFERENCE_ROUTING` (`--generation-inference-routing`) | unset | Optional JSON route list forwarded as the default inference policy (for example `[{"service":"isoquant","model":"deepseek-v4.1-flash","effort":"low"}]`). |

Note: the four workspace/routine rows above (`--context-table`, `--routine-poll-interval-ms`, `--routine-min-interval-secs`, `--generation-inference-routing`) correspond to the `McpServerArgs` knobs added for the Grok Bot workspace ([ADR-0014](adr/0014-grokbot-workspace-and-web-frontend.md)).

`OutletCatalog` (`crates/tessera-core/src/outlet/catalog.rs`) supports `OUTLET_CATALOG_JSON` parsing for internal catalog validation (unset = `sse` only; rejects target keys `url`, `callbackUrl`, `webhookUrl`, `replyTo`), but `OUTLET_CATALOG_JSON` and `OutletCatalog` are not wired into `crates/tessera-http/src/config.rs` or `crates/tessera-worker/src/run.rs`.

## tessera-worker environment variables

The worker runtime (`crates/tessera-worker/src/config/mod.rs` and `crates/tessera-worker/src/config/args.rs`) owns `OutletRegistry`, shared `StreamKnobs`, and opt-in `CallbackService` registration. The `sse` service is always enabled. Both `tessera-worker` and `tessera worker` share the flags listed under `tessera worker` above:

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `WORKING_LINE_REPORTING_ENABLED` | `on` | Emit best-effort `plan` events through `OutletEmitter` when the envelope permits `reportPlan`. |
| `CALLBACK_ATTEMPTS` | `3` | Terminal `finish()` delivery attempts per outcome, bounded to `1..=10`. |
| `CALLBACK_TIMEOUT_MS` | `5000` | Per-attempt timeout in milliseconds (minimum `100`). |
| `CALLBACK_RETRY_BACKOFF_BASE_MS` | `1000` | Exponential retry backoff base in milliseconds (minimum `10`). |
| `OUTLET_FLUSH_TIMEOUT_MS` | `250` | Drain timeout in milliseconds for queued intermediate frames before terminal `finish()`. |
| `OUTLET_CHANNEL_CAPACITY` | `256` | Bounded FIFO channel capacity per open `OutletStream`. |
| `CALLBACK_URL` | unset | Opt-in worker-only HTTP callback endpoint. Must be set together with `CALLBACK_SECRET` and must be a valid URL. Accepted on `tessera worker` / `tessera-worker` only; never on `tessera http` or `tessera mcp`. |
| `CALLBACK_SECRET` | unset | Opt-in worker-only HMAC-SHA3-512 Digest proof secret for `CALLBACK_URL`. Must be non-empty and set together with `CALLBACK_URL`. Accepted on `tessera worker` / `tessera-worker` only; never on `tessera http` or `tessera mcp`. |

On `isoquant` inference legs, `tessera-worker` sends the `Isoquant-ZDR: required` HTTP header (`crates/tessera-llm/src/wire.rs`) and serializes effort as top-level `reasoning_effort` (`crates/tessera-llm/src/providers.rs`), while `openrouter` legs omit `Isoquant-ZDR` and send `reasoning: { "effort": ... }`.

## tessera internal-mcp

The OAuth-protected internal MCP Streamable HTTP resource server (`crates/tessera-internal-mcp/src/config.rs`, `InternalMcpArgs`) serves `whoami` and, when `SURREALDB_URL` is set, the **Graph memory** tools (`memory_store`, `memory_recall`, `memory_forget`) described in [ADR-0018](adr/0018-internal-mcp-surrealdb-graph-memory.md).

| Flag | Environment variable | Default | Purpose |
| --- | --- | --- | --- |
| `--bind-addr` | `INTERNAL_MCP_BIND_ADDR` | `0.0.0.0` | Bind address for the internal MCP HTTP listener. |
| `--port` | `INTERNAL_MCP_PORT` | `18093` | Listen port for `/mcp`, RFC 9728 metadata, `/healthz`, and `/readyz` (must be `> 0`). |
| `--public-url` | `INTERNAL_MCP_PUBLIC_URL` | `http://localhost:<port>` | Public URL advertised as `resource` in RFC 9728 metadata and used to derive expected JWT `aud` values. |
| `--oauth-issuer-url` | `OAUTH_ISSUER_URL` | required | OAuth 2.1 issuer URL verified in JWT `iss` and advertised in RFC 9728 metadata. |
| `--oauth-jwks-url` | `OAUTH_JWKS_URL` | `<oauth-issuer-url>/.well-known/jwks.json` | JWKS endpoint URL used for stateless JWT verification. |
| `--required-scope` | `INTERNAL_MCP_REQUIRED_SCOPE` | `internal:tools` | OAuth scope required to call `/mcp`. |
| `--allowed-origins` | `INTERNAL_MCP_ALLOWED_ORIGINS` | unset | Comma-separated allowed `Origin` headers. |
| `--surrealdb-url` | `SURREALDB_URL` | unset | Optional SurrealDB WebSocket URL (`ws://` or `wss://`); unset leaves memory tools disabled. |
| `--surrealdb-ns` | `SURREALDB_NS` | `tessera` | SurrealDB namespace used for graph memory. |
| `--surrealdb-db` | `SURREALDB_DB` | `memory` | SurrealDB database used for graph memory. |
| `--surrealdb-user` | `SURREALDB_USER` | `root` | SurrealDB username (override outside local development). |
| `--surrealdb-pass` | `SURREALDB_PASS` | `root` | SurrealDB password (override outside local development). |
