# Per-Agent DynamoDB system prompt and one-shot setup tool replacing dynamicPrompt

Tessera replaces Langfuse `dynamicPrompt` and `BotRecord.instructions` with a durable, per-Bot (`bot_id`) system prompt stored in DynamoDB `CONTEXT_TABLE` through `AgentPromptStore`. The worker writes the initial prompt with a one-shot built-in tool on a Bot's first Direct turn, and the Owner can edit or reset the prompt from the web UI. Static global prompt serving (`core`, `persona`, `tools_guide`, and `identity`) and the ADR-0013 three-service privilege boundaries remain unchanged.

## Context

Previously, per-turn customization was split across two mechanisms: an optional Langfuse `envelope.dynamicPrompt` selector and a freeform `BotRecord.instructions` field on workspace Bots (ADR-0014), paired with a mandatory user-entered `@handle`. Users creating a workspace Teammate in `web/` had to write instructions up front and invent a `@handle` manually. Meanwhile, `dynamicPrompt` tied per-Bot behavior to external Langfuse prompt templates and placed dynamic content ahead of the wrong prompt-cache boundary.

## Decision

1. **Remove `dynamicPrompt` and `BotRecord.instructions` in one clean break.**
   - Hard-remove `envelope.dynamicPrompt` and Langfuse dynamic-prompt serving. Add `"dynamicPrompt"` to `removed_root_keys` in `tessera-core` so legacy payloads fail validation instead of being stripped silently.
   - Retire `BotRecord.instructions` on workspace Bots. Creating a Bot collects **Name** and **Role** (plus avatar color) and derives `@handle` from **Name** (appending `-2`, `-3`, and higher on collision among the Owner's Bots), so Group `@mention` routing keeps working without a mandatory handle input.
   - Keep **Teammate** and **Teammates** as the web UI labels for workspace Bots.

2. **Store prompts in a dedicated `AgentPromptStore` in `CONTEXT_TABLE` (`tessera-store`).**
   - Store one prompt record per `(owner_id, bot_id)` in `CONTEXT_TABLE` with no TTL under `pk = {prefix}agent-prompt:{owner_id}` and `sk = "BOT#{bot_id}"`. Keep this record separate from `BotRecord` in `WorkspaceStore` so prompt payloads (up to `16384` UTF-8 bytes) and revision compare-and-swap (CAS) writes do not bloat Bot profile reads or race with profile edits.
   - Record `status` (`uninitialized` or `set`), `body`, `origin` (`agent`, `user`, or `null`), monotonic `revision: u64`, and `updated_at_ms`.
   - Expose five store methods with matching DynamoDB and in-memory behavior:
     - `get(owner_id, bot_id)` returns a missing row as a synthetic `uninitialized` record with `body = ""`, `origin = null`, `revision = 0`, and `updated_at_ms = 0`.
     - `set_by_user(owner_id, bot_id, body, expected_revision, now_ms)` allows a deliberate blank `""` body (keeping `status = set`), enforces `body.len() <= 16384`, checks `expected_revision` CAS (including `0`), increments `revision`, sets `origin = user`, and returns a conflict containing the current record on mismatch.
     - `set_by_agent(owner_id, bot_id, body, now_ms)` rejects blank or whitespace-only bodies and bodies over `16384` UTF-8 bytes. It writes conditionally only when the row does not exist or has `status = uninitialized`, increments `revision`, sets `origin = agent`, and returns `AlreadyInitialized` if already set.
     - `reset(owner_id, bot_id, expected_revision, now_ms)` updates in place rather than deleting (avoiding ABA races), checks `expected_revision` CAS, increments `revision`, sets `status = uninitialized`, `body = ""`, and `origin = null`, and returns a conflict containing the current record on mismatch.
     - `delete(owner_id, bot_id)` removes the prompt row when its Bot is deleted.

3. **Create initial prompts with a one-shot built-in setup tool (`tessera-core`, `tessera-mcp`, `tessera-generation`, `tessera-worker`).**
   - Add reserved built-in tool `set_agent_prompt` (`{ "prompt": string }`, non-empty, maximum `16384` UTF-8 bytes, soft guidance of about 3,000 tokens) to `RESERVED_TOOL_NAMES` so external MCP servers cannot shadow it.
   - Gate setup by both Envelope `allowAgentPromptSetup` and database `uninitialized` state. `allowAgentPromptSetup` is an optional boolean that defaults to `true`, is set to `false` on Routines, Handoffs, and Group threads, and is inert when `botId` is absent.
   - When setup is armed, inject bundled-only `AGENT_PROMPT_SETUP_GUIDANCE` into the empty `agent_prompt` slot, reusing the Name and Role already present in `systemMessage`.
   - Treat `set_agent_prompt` as non-substantive in `TaskGatePolicy`, hide it for remaining rounds of the turn after a save or `AlreadyInitialized`, fail soft on transient store errors, and apply the saved prompt starting on the next turn.

4. **Assemble system messages from broadest to narrowest and replace provenance (`tessera-generation`, `tessera-llm`, `tessera-observability`, `tessera-worker`).**
   - Assemble system messages in this order: `global`, `identity`, `agent_prompt`, `systemMessage`, and `summary`.
   - Rename prompt-cache Breakpoint 2 from `mind_system_idx` to `agent_system_idx` and place it at the end of `agent_prompt` (falling back to `identity` when `agent_prompt` is omitted).
   - Hydrate the per-Bot prompt in Drain when `botId` is present. Treat DynamoDB errors as retryable so SQS redelivers the message. Treat missing, uninitialized, or blank records as non-fatal. Skip hydration when `botId` is absent.
   - Replace `DynamicProvenance` with `AgentPromptProvenance` carrying `agentPromptOrigin`, `agentPromptRevision`, and a 16-character `agentPromptSha256` prefix. Omit all three fields when the prompt is uninitialized, blank, or absent (including while transient `AGENT_PROMPT_SETUP_GUIDANCE` is active).

5. **Expose workspace prompt HTTP routes and update the Teammate modal (`tessera-mcp-server`, `web/`).**
   - Add `GET /v1/workspace/bots/{bot_id}/prompt`, `PUT /v1/workspace/bots/{bot_id}/prompt` (`{ body, expectedRevision }`), and `POST /v1/workspace/bots/{bot_id}/prompt/reset` (`{ expectedRevision }`) on `tessera mcp` using `WorkspaceScope::Read` and `WorkspaceScope::Write`. Return `AgentPromptResponse` with `maxBytes: 16384`, `404` when the Bot does not exist for the Owner, `400` when `body` exceeds `16384` UTF-8 bytes, and `409 Conflict` with fresh `current` on revision mismatch.
   - Add `PUT` to `CORS_ALLOW_METHODS`.
   - In `web/`, keep **Teammate** and **Teammates** copy throughout. Use a unified Teammate modal. **New teammate** collects color, **Name**, live auto-derived `@handle` preview, **Role**, and an optional collapsed manual prompt section. **Edit {bot.name}** provides **Role & details** and **Prompt** tabs with a status banner, UTF-8 byte and token guidance meter, unsaved-changes guard, `409` conflict recovery, and two-step **Clear prompt** confirmation. Display `primaryBot.role` instead of `primaryBot.instructions` in the empty Direct chat welcome in `ThreadView.tsx`.

6. **Background system-session prompt updates and regeneration with steering (`Edit Teammate > Prompt`).**
   - Keep the **New teammate** and first Direct-chat `allowAgentPromptSetup` flow intact for initial creation, and add a dedicated background system-session path for updating or regenerating a Bot's prompt from **Edit {bot.name} > Prompt** without returning to chat.
   - Extend `AgentPromptRecord` with optional `pending_generation` (`generationId`, `startedAtMs`, optional `guidance`) and `last_generation_error`, preserving the active `body` while regeneration runs so live chats keep working and failed runs never lose a working prompt.
   - Enforce monotonic compare-and-swap (CAS) and stale recovery (`PROMPT_GENERATION_STALE_MS = 300_000`) in `AgentPromptStore`:
     - `start_generation` claims a pending slot against `expected_revision` when idle or stale, rejecting fresh duplicates with `GenerationInProgress`.
     - `commit_generated` requires an existing row matching `pending_generation_id` (never resurrecting deleted Bots), bumps `revision`, sets `origin = agent`, and clears `pending_generation` and `last_generation_error`.
     - `clear_generation_failed` clears a matching `pending_generation` and records truncated `last_generation_error` without modifying `status`, `body`, or `revision`.
     - `set_by_user` and `reset` clear `pending_generation` and `last_generation_error` so manual edits cleanly supersede in-flight jobs; `set_by_agent` and first-chat `allowAgentPromptSetup` skip arming while a fresh `pending_generation` is active.
   - Add `SystemTask::GenerateAgentPrompt` (`"generate_agent_prompt"`) and `SYSTEM_INTERFACE_ID = "system"` with session key `sys:prompt-gen:{bot_id}`. Envelope validation requires `interfaceId == "system"`, non-blank `botId`, and `allowAgentPromptSetup != true`.
   - Expose `POST /v1/workspace/bots/{bot_id}/prompt/generate` (`{ expectedRevision, guidance? }`, guidance up to `4096` UTF-8 bytes) on `tessera mcp`, returning `202 Accepted` with `{ prompt, generationId, outletId, duplicate }`, binding generation ownership so `POST /v1/workspace/generations/{generationId}/steer` supports mid-flight steering, and passing `search: { "provider": [] }`, `fetch: { "off": true }`, and `reportPlan: false`. Roll back via `clear_generation_failed` if dispatch fails after claiming the slot.
   - In `tessera-worker`, skip `ContextLoader`, `append_settled_pair`, and `compactor.compact_settled` when `envelope.is_system_task()` is true; bind only `set_agent_prompt` in `BackgroundGeneration` mode; use the lean `AGENT_PROMPT_GENERATION_SYSTEM_PROMPT`; keep start-boundary and mid-turn steering wired; attach `systemTask` and `botId` to delivered and `failed-deterministic` SSE callbacks; and clear `pending_generation` on permanent failure or when the model finishes without calling `set_agent_prompt`.
   - In `web/`, intercept `interfaceId === "system"` SSE frames in `App.tsx` so they never leak into chat threads or running-bot dots, bump a per-Bot refresh token and toast on settlement, show a sky-pastel drafting banner with mid-flight steering inside the Prompt tab, gently poll every 3s while `pendingGeneration` is active, and preserve unsaved manual edits with the `409` conflict banner if background generation commits concurrently.

## Considered options

- **Keep Langfuse `dynamicPrompt` or store one prompt per authenticated `sub`.** Rejected because workspace users run multiple specialized Bots (`bot_id`), and each Bot needs its own durable prompt editable in the app without external Langfuse setup.
- **Generate prompts with an eager background LLM job on Bot creation.** Rejected because it adds background job orchestration and latency before the user has stated preferences. One-shot setup on the first Direct turn uses the live conversation directly.
- **Embed the prompt directly on `BotRecord` in `WorkspaceStore`.** Rejected because storing up to `16384` UTF-8 bytes on every Bot record bloats sidebar list queries and couples profile edits with conditional one-shot setup writes and prompt revision CAS.
- **Allow `set_agent_prompt` to run repeatedly or inside Routines, Handoffs, and Group threads.** Rejected to prevent unintended prompt drift and autonomous self-modification outside Direct chat.
- **Serve prompt routes from `tessera http`.** Rejected to preserve ADR-0013 privilege boundaries, since `tessera http` has no `CONTEXT_TABLE` access.

## Relationship to earlier ADRs

- **ADR-0006.** Preserved. `agentId` (`sub`) and `agentName` remain the Owner identity on Envelopes and traces. Workspace Bot turns add optional `botId` and `allowAgentPromptSetup`.
- **ADR-0011.** Extended. Post-SQS Drain hydration now loads both `ContextLoader` session context and the per-Bot prompt through `AgentPromptStore` (retryable on DynamoDB errors).
- **ADR-0012.** Preserved. Dual-token OIDC identity, internal `prepare_envelope`, `systemPromptTemplate`, and `generationId` stay intact. `prepare_envelope` adds optional `botId` and `allowAgentPromptSetup` and rejects removed `dynamicPrompt`.
- **ADR-0013.** Preserved unchanged. `tessera http` stays auth-only, `tessera mcp` serves workspace prompt routes over `CONTEXT_TABLE`, and `tessera worker` hydrates prompts and executes `set_agent_prompt`.
- **ADR-0014.** Updated. Retires `BotRecord.instructions` in favor of `AgentPromptStore`, derives `handle` from **Name** when omitted, keeps **Teammate** and **Teammates** as the web UI labels, and adds `PUT` to `tessera mcp` `CORS_ALLOW_METHODS`.

## Consequences

- Direct `/mcp` calls without `botId` skip per-Bot prompt hydration and setup.
- Callers sending legacy `envelope.dynamicPrompt` fail validation through `removed_root_keys`.
- Existing `BotRecord.instructions` values receive no migration or backfill because Tessera is not deployed yet. Starter Bots and newly created Bots both start `uninitialized` in `AgentPromptStore` unless the Owner provides an initial manual prompt at creation.
