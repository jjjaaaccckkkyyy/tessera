# Tessera

Tessera is the agent daemon: it receives messages, hydrates Agent context, generates replies, and delivers them.

## Language

**Tessera**:
The agent itself: the named entity that replies.
_Avoid_: Gordon, bot

**Agent**:
The entity the daemon generates replies for, identified by a single `agentId` and optionally named by `agentName`.
_Avoid_: Mind, human, mindId, humanId

**Session**:
An isolated conversation thread under one **Agent**, identified by `sessionId` (defaulting to `"default"`). Each **Agent** may have multiple **Sessions**, each with its own **Agent context**.
_Avoid_: Conversation, thread, channel

**Interface**:
The descriptive surface the **Agent** is interacting through (such as web, discord, or telegram), identified by `interfaceId`. Carried as metadata for prompts and traces.
_Avoid_: Channel, platform, source

**Agent context**:
The stored conversation state (a rolling summary plus recent messages) kept per **Agent** and **Session**. Producers send ids; tessera loads and stores the context itself.
_Avoid_: History blob, envelope context, conversation, thread

**Context loader**:
The post-SQS **Drain** seam that hydrates a **Session**'s **Agent context** before generation begins.

**Compaction**:
The process rewriting stored Agent context into a fresh summary. It trims messages to the cap; writes never trim.
_Avoid_: Summarizer, memory consolidation

**Envelope**:
The v1 payload a producer submits through HTTP intake for one reply. It carries ids only (agent, session, interface, and message), an **Outlet** descriptor, triage and retry metadata, and optional selections. It never carries context; tessera hydrates that from its store.
_Avoid_: Message, job, task

**Message id**:
The caller's non-empty `messageId` string identifying one push. It need not be a UUID. It keys steering, claim-check pointers, and outcomes.
_Avoid_: Request id

**Intake**:
The authenticated HTTP entry point built into the daemon. It checks the OAuth credential, required scope and ownership before sending an Envelope to the Inlet.
_Avoid_: Intake command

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
The stream delivery target selected by an **Envelope** (`outlet.service` plus routing target), defaulting to the built-in `sse` **Outlet service** with 24-hour replay.
_Avoid_: Poster, callback client

**Outlet service**:
An operator-registered stream delivery backend selected by service name on an **Envelope**.
_Avoid_: Webhook, callback URL

**Outlet registry**:
The worker-side map of operator-registered **Outlet services** that opens per-attempt **Outlet** streams.

**Outlet catalog**:
The secret-free **Intake**-side declaration of admitted **Outlet service** names and target validation rules.

**Digest proof**:
The `x-timestamp` and `x-digest` headers authenticating a private loopback outcome POST in tests. They do not authorize daemon requests.
_Avoid_: Salted hash, API-key hash

**Owner**:
The combination of the authenticated subject (`sub`) and OAuth client (`client_id`). Only the Owner may register or read an Agent's Outlets, submit messages, steer them or list tasks. Each operation also requires its own scope.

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
Caller text submitted while a push is generating, stored per message id and delivered to the model at its next processing boundary. An intake `202` means accepted, not applied.
_Avoid_: Interrupt, live edit, mid-turn message

**Steering entry**:
One JSON array member with caller-chosen `steeringId` and `text`, stored in the generation record. Byte-identical reposts deduplicate; a redelivery clears the previous delivery's steering at claim.
_Avoid_: Steering packet, redirect command

**Settled status**:
The generation record's `status` (`settling`, then `settled` with `verdict` and `settledAtMs`). Inside the settled window measured from `settledAtMs`, steering receives `409` because the push has settled; past it the door appends again.
_Avoid_: Done marker, tombstone

**Generation record**:
One Redis hash per push (`tessera:gen:<messageId>`) holding its cross-attempt state: usage counters, pending steering, and settle status. One TTL (the seen TTL, refreshed on every write) replaces the old per-key expiries.
_Avoid_: Push hash, envelope record

**Claim-check**:
The path for an envelope larger than the inline bound. Intake uploads the bytes to the configured S3 bucket and queues a pointer; the drain rehydrates the bytes before generation. Without a configured bucket, intake rejects the push.
_Avoid_: Envelope store

**Task**:
A live generation the daemon records in Redis because its model-supplied work estimate exceeds the operator's admission threshold. Short generations do not become tasks. Each task belongs to one agent.
_Avoid_: Task as a synonym for envelope

**Task registry**:
The per-agent Redis index of running tasks and their details. The intake task-list route reads the requested agent's index.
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
The per-push prompt lookup: envelope selection, then environment default, then bundled template — resolved at the `production` label. Persona and identity prompts resolve separately and serve verbatim; an empty body omits that message entirely.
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
