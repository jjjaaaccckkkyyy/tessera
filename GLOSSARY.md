# Tessera

Tessera is the agent daemon: it receives messages, hydrates Agent context, generates replies, and delivers them.

## Language

**Tessera**:
The agent daemon itself: the runtime that orchestrates replies.
_Avoid_: Gordon, bot

**User**:
The human account and workspace owner authenticated through OAuth/OIDC, identified by a single immutable `userId` (`user_id == sub`, UUID v4 minted on account creation) and optionally named by `userName` (`user_name`). Owns all **Agents**, **Sessions/Threads**, **Tasks**, and canonical **Outlet** streams.
_Avoid_: Mind, human, humanId, owner-agent, legacy `agentId` for the user account

**Agent**:
A workspace AI agent/teammate owned by one **User**, identified by `agentId` (`agent_id`, `agent-<hex>` for newly created agents), presented as a **Teammate** in the web UI, with a display name, an auto-derived `@handle`, a role, an optional route override, and a durable **Agent prompt**.
_Avoid_: Bot, botId, mindId

**Session**:
An isolated conversation thread under one **User**, identified by `sessionId` (defaulting to `"default"`). Each **User** may have multiple **Sessions**, each with its own **Agent context**.
_Avoid_: Conversation, thread, channel

**Interface**:
The descriptive surface the **User** is interacting through (such as web, discord, or telegram), identified by `interfaceId`. Carried as metadata for prompts and traces.
_Avoid_: Channel, platform, source

**Agent context**:
The stored conversation state (a rolling summary plus recent messages) kept per **User** and **Session**. Producers send ids; tessera loads and stores the context itself.
_Avoid_: History blob, envelope context, conversation, thread

**Context loader**:
The post-SQS **Drain** seam that hydrates a **Session**'s **Agent context** before generation begins.

**Compaction**:
The process rewriting stored Agent context into a fresh summary. It trims messages to the cap; writes never trim.
_Avoid_: Summarizer, memory consolidation

**Envelope**:
The internal-only v1 queue payload built from a verified **Owner** and **User** identity and minimal caller or internal input, carrying `generationId`, `userId`, optional `userName`, user prompt text, optional `systemPromptTemplate`, `sessionId`, `interfaceId`, optional workspace **Agent** identity (`agentId`) and prompt-setup eligibility, an **Outlet** descriptor, retry metadata, and optional selections. It never carries conversation context or a per-push dynamic prompt. Tessera hydrates both from its store.
_Avoid_: Message, job, task

**Generation id**:
The non-empty `generationId` string identifying one push (generated as a UUID v4 when omitted on `send_prompt`). It need not be a UUID when caller-supplied. It keys steering, claim-check pointers, **Generation records**, idempotent SSE reply pointers, and outcomes. Distinct from `providerGenerationId`, which records the LLM provider's completion ID.
_Avoid_: Message id, request id

**Intake**:
The shared admission and enqueue module (`tessera-mcp-server::intake`) used by `tessera-mcp-server` and `tessera mcp`. It checks the Bearer access token, `X-Id-Token` identity token, required scope, and generation ownership before calling `prepare_envelope` and sending the Envelope to the Inlet.
_Avoid_: Intake command, REST envelope door

**Inlet**:
The service's SQS Standard envelope queue and fixed long-poll receive loops. A receive discovers work. Visibility expiry makes abandoned work eligible for recovery. Redis holds marks, not envelopes.
_Avoid_: Queue listener, consumer

**SQS fabric**:
The transport client: send, receive-one, refresh-visibility, delete, plus approximate depth reads. Redis retains deduplication and settled marks, never envelopes.
_Avoid_: Envelope store, FIFO queue

**Drain**:
The path that receives an envelope, opens its **Outlet** stream, hydrates **Agent context** through the **Context loader**, runs generation, and settles its outcome. Settlement finishes the terminal **Outlet** event, saves the terminal body for redelivery convergence, appends delivered **Agent context**, writes the settled mark and clears steering in one Redis transaction, then deletes the SQS message. Retryable failures leave the message for visibility expiry.
_Avoid_: Consume loop, processing loop

**Outlet**:
The stream delivery target selected by an **Envelope** (`outlet.service` plus routing target), defaulting to the built-in `sse` **Outlet service** with a canonical per-user stream (`Streams::ensure_for_user`, served at `GET /v1/events`) and 24-hour replay. Non-SSE **Outlet** descriptors remain supported internally via `prepare_envelope`.
_Avoid_: Poster, callback client

**Outlet service**:
An operator-registered stream delivery backend selected by service name on an **Envelope**.
_Avoid_: Webhook, callback URL

**Outlet registry**:
The worker-side map of operator-registered **Outlet services** that opens per-attempt **Outlet** streams.

**Outlet catalog**:
The secret-free **Intake**-side declaration of admitted **Outlet service** names and target validation rules.

**Outlet event**:
One frame delivered through an **Outlet** for a single **Generation id**, either an ephemeral live update (**Output delta**, **Reasoning**, **Tool event**, or **Working line**) or the durable terminal **Reply**.
_Avoid_: Stream chunk, SSE packet, status frame

**Output delta**:
An ephemeral fragment of assistant reply text (`delta`) streamed live through an **Outlet** before the terminal **Reply** settles. Never replayed after disconnect; superseded by the final **Reply**.
_Avoid_: Token chunk, text event, partial reply

**Reasoning**:
An ephemeral fragment of model chain-of-thought (`reasoning`) streamed live through an **Outlet** during generation, separate from **Output delta** and **Working line**. Never persisted to **Agent context** or replayed on reconnect.
_Avoid_: Thinking line, thought chunk, CoT

**Working line**:
A short, ephemeral, user-facing status line (`plan`) emitted per tool round before assistant output begins, sourced from a registered **Task**, web search, web fetch, or an explicit plan update. Cleared once **Output delta** starts and never replayed.
_Avoid_: Thinking line, progress ticker, plan toast

**Tool event**:
An ephemeral live notification (`tool`) reporting a substantive tool invocation during a generation round, excluding internal bookkeeping tools. Distinct from the final tool report attached to a delivered **Reply**.
_Avoid_: Tool log, thinking line, tool call delta

**Reply**:
The single durable, idempotent terminal **Outlet event** (`reply`) closing a **Generation id** with either a delivered answer or a deterministic failure. Retained for 24-hour **Outlet** replay and authoritative over any prior **Output delta**.
_Avoid_: Final chunk, completion event, callback response

**System task**:
An internal background job carried on an **Envelope** under the reserved `system` **Interface** (such as generating an **Agent prompt**), isolated from chat **Agent context** and delivered back to the **User** as a tagged terminal **Reply** on the canonical **Outlet**.
_Avoid_: System event, system message, background webhook

**Digest proof**:
The `x-timestamp` and `x-digest` headers authenticating a private loopback outcome POST in tests. They do not authorize daemon requests.
_Avoid_: Salted hash, API-key hash

**Owner**:
The combination of the authenticated subject (`sub == user_id`) and OAuth client (`client_id`), verified from both the Bearer access token and `X-Id-Token` (where `user_id == sub`). Only the Owner may submit prompts, steer a generation, list tasks, or read its canonical SSE stream. Each operation also requires its own scope. For internal MCP delegation, `tessera-auth` additionally requires `agent_id` and verifies the `agent_id <> user_id` ownership relationship before issuing the token.

**Invisibility**:
The visibility window after a drain loop receives a message from SQS. Other receives cannot normally obtain that message until the window expires. A holder refreshes the window while working; an abandoned message becomes eligible for redelivery after expiry.
_Avoid_: Processing list

**Heartbeat**:
A holder's `ChangeMessageVisibility` request, sent on a fixed interval through generation, Outlet retries, and settlement. It keeps a message invisible without increasing its delivery count. Abandoned messages receive no more heartbeats.
_Avoid_: Keep-alive, lease renewal

**Delivery cap**:
The fixed cap of 8 deliveries per envelope. A later receive settles `failed-deterministic` with `delivery-cap-exceeded`, keeping the message for the DLQ audit copy. This is neither an operator setting nor an envelope field.
_Avoid_: Attempt budget, retry limit

**Dispatch pool**:
The semaphore-capped generation executor fed by the long-poll loops. The cap bounds generations in flight; loops wait for a slot before receiving, so saturation leaves work on SQS.
_Avoid_: Thread pool, connection pool

**In-flight backlog**:
The envelope queue's approximate count of unsettled work, visible and invisible. Intake compares this depth against its max before accepting new work.
_Avoid_: Conversation backlog

**Steering**:
Caller text submitted while a push is generating (via MCP `steer_generation`), stored per `generationId` and delivered to the model at its next processing boundary. An accepted response means stored, not applied.
_Avoid_: Interrupt, live edit, mid-turn message

**Steering entry**:
One JSON array member with caller-chosen `steeringId` and `text`, stored in the generation record. Byte-identical reposts deduplicate; a redelivery clears the previous delivery's steering at claim.
_Avoid_: Steering packet, redirect command

**Settled status**:
The generation record's `status` (`settling`, then `settled` with `verdict` and `settledAtMs`). Inside the settled window measured from `settledAtMs`, steering receives `409` because the push has settled; past it the door appends again.
_Avoid_: Done marker, tombstone

**Generation record**:
One Redis hash per push (`tessera:gen:<generationId>`) holding its cross-attempt state: usage counters, pending steering, `terminalBodyJson`, and settle status. One TTL (the seen TTL, refreshed on every write) replaces the old per-key expiries.
_Avoid_: Push hash, envelope record

**Claim-check**:
The path for an envelope larger than the inline bound. Intake uploads the bytes to the configured S3 bucket and queues a pointer; the drain rehydrates the bytes before generation. Without a configured bucket, intake rejects the push.
_Avoid_: Envelope store

**Task**:
A live generation the daemon records in Redis because its model-supplied work estimate exceeds the operator's admission threshold. Short generations do not become tasks. Each task belongs to one **User**.
_Avoid_: Task as a synonym for envelope

**Task registry**:
The per-user Redis index (`tessera:task:<userId>`) of active `generationId` entries and their details. The MCP `list_tasks` tool reads the verified user's index.
_Avoid_: Global live set, task cache

**Generation bounds**:
The optional `generation` object combining timing and recursion bounds with the advisory `maxTurn` suggestion. Timing and recursion limits keep their operator ceilings; the recursion floor is fixed independently of the suggestion.
_Avoid_: Timeout config

**Model routing**:
The optional per-envelope model selection. Without it, the configured model applies. Provider preferences are independent.
_Avoid_: Model picker

**Effort selection**:
The optional per-envelope reasoning-effort ask, clamped to the operator ceiling, forwarded as the provider's effort field. Without it, the operator default applies.
_Avoid_: Effort override

**Temperature selection**:
The optional per-envelope sampling temperature, validated on intake and used as-is against the operator default. Explicit zero survives.
_Avoid_: Sampling knob

**Operator knob**:
An operator-owned setting with an environment key, optional CLI flag, and default. Flags beat environment, environment beats defaults. Envelope fields request behavior only within operator caps.
_Avoid_: Per-server config

**Prompt serving**:
The per-push lookup of static global templates (core, persona, tools guide, and identity) resolved by selection, environment default, and bundled fallback, with empty bodies omitted. Per-**Agent** customization comes from the stored **Agent prompt** rather than a per-push dynamic prompt.
_Avoid_: Template render

**Ambient block**:
The `<system-reminder>` block prepended onto the incoming human message with a minute-precision UTC timestamp (`YYYY-MM-DD HH:MM UTC`) fixed at attempt start, optional ambient fields, and optional runtime turn hint. Keeping it off the system messages preserves prompt-cache prefixes. It carries facts, never instructions.
_Avoid_: Date header, context preamble

**Idle watchdog**:
The rule that stops a model stream if no text, reasoning, or tool arguments arrive within the idle window. Envelope fields can only shorten the operator default and maximum, and the window stays within the total duration.
_Avoid_: Keepalive, stream timeout

**Usage**:
Token counts and cost reported for a push, including billed steps from earlier failed attempts. Missing accounting omits the field rather than reporting a partial total.
_Avoid_: Estimate, partial spend

**Agent prompt**:
The durable, per-**Agent** system prompt stored by Tessera and injected ahead of turn-level instructions for that **Agent**. It starts uninitialized and is authored either by the **Agent** on its first direct turn through one-shot setup, or edited and reset by the owning **User**.
_Avoid_: Dynamic prompt, bot instructions, system prompt template

**Thread (Direct / Group)**:
A workspace conversation (`ThreadRecord`) bound 1:1 to a **Session** (`session_id = thread_id` in `ContextStore`). Direct threads address one **Agent**; group threads contain 2 to 6 unique **Agents** and route `@mention` **Handoffs** with a bounded hop budget and per-root dispatch cap.

**Handoff**:
An agent-to-agent follow-up turn triggered when a group message mentions another participant **Agent** (or when a human sender uses `@everyone`). Guarded by `resolve_group_mentions` (stripping code blocks, inline code, URLs, and emails; excluding sender; human-only `@everyone`), `max_handoff_hops` (default `3`, ceiling `6`), `MAX_HANDOFF_DISPATCHES_PER_ROOT` (`12`), and deterministic `handoff_generation_id` (`hoff-<sha256>`).

**Routine**:
A scheduled recurring prompt (`RoutineRecord`) bound to one **Agent** and one **Thread (Direct / Group)** with a validated `interval_secs` cadence. Each tick computes a deterministic `routine_generation_id` (`rt-<sha256>`) from `(routine_id, tick_bucket)` so retries deduplicate cleanly via `generationId` idempotency.

**WorkspaceStore**:
The DynamoDB-backed (plus matching in-memory) metadata store (`crates/tessera-store/src/workspace.rs`) persisting **Agents**, **Threads**, `ThreadMessageMeta` (including pending human prompts for mid-stream reload recovery), and **Routines** inside the shared `CONTEXT_TABLE` under `{prefix}ws:*` partition keys with zero extra tables. See [ADR-0014](docs/adr/0014-grokbot-workspace-and-web-frontend.md) and [ADR-0016](docs/adr/0016-user-id-and-agent-id-domain-identity.md).

**Graph memory**:
Per-**User** bi-temporal entity-and-fact graph served through `tessera-internal-mcp` and backed by SurrealDB, partitioned into `user` scope (shared across a **User**'s teammate **Agents**) and `agent` scope (each **Agent**'s own notepad with `long_term` and TTL-bound `short_term` tiers).
_Avoid_: Vector memory, knowledge base, chat history

**Memory entity**:
A node in **Graph memory** representing a person, project, tool, or concept, keyed deterministically by `<user_id>::user::<slug>` in `user` scope or `<user_id>::agent::<agent_id>::<slug>` in `agent` scope, with optional `expires_at` when created only by `short_term` agent notes.
_Avoid_: Node, concept record, profile

**Memory fact**:
A directed bi-temporal relation edge in **Graph memory** linking two **Memory entities** (or looping on one entity for a notepad note) with `scope`, `tier`, `predicate`, `statement`, `valid_from`, optional `invalid_at`, and optional `expires_at`.
_Avoid_: Edge, triple, memory blob
