/**
 * Pure SSE event reducer (Proto 3 winner).
 *
 * Invariants:
 * - Every bubble is keyed deterministically by `{role}:{generationId}` (or
 *   `history:{index}:{role}` for legacy context rows without metadata).
 * - Durable `plan` / `reply` frames carry canonical `<ms>-<seq>` IDs tracked in
 *   `seenDurableIds` with monotonic BigInt cursor `lastDurableEventId`.
 * - Terminal generations (`delivered` / `failed`) ignore late durable and
 *   ephemeral frames.
 * - `reply.replyText` is authoritative to heal any ephemeral delta lost during
 *   disconnects, sleep, or background tab throttling.
 * - Mid-stream reloads hydrate pending human prompts directly from
 *   `ThreadMessageMeta` so an in-flight AI bubble is never orphaned.
 */

import { compareStreamIds, sanitizeLastEventId } from "../auth/pkce";
import type {
  ContextMessage,
  GenerationStatus,
  SseEphemeralPayload,
  SsePlanPayload,
  SseReplyPayload,
  ThreadMessageMeta,
  ToolCallSummary,
} from "../types/api";
import type { SseFrame } from "./sseParser";

export interface PlanStep {
  stepKey: string;
  iteration: number;
  text: string;
  eventId: string | null;
  emittedAt: string | null;
}

export interface TimelineTool {
  seq: number;
  name: string;
  status: string;
  text: string;
  detail: string | null;
}

export interface ThreadBubble {
  key: string;
  role: "human" | "ai";
  generationId: string | null;
  rootGenerationId: string | null;
  parentGenerationId: string | null;
  threadId: string | null;
  agentId: string | null;
  agentHandle: string | null;
  agentName: string | null;
  text: string;
  status: "sent" | GenerationStatus;
  hop: number;
  planSteps: PlanStep[];
  reasoning: string;
  tools: TimelineTool[];
  toolReport: ToolCallSummary[];
  error: string | null;
  lastEventId: string | null;
  createdAtMs: number | null;
  settledAtMs: number | null;
  source: "history" | "meta" | "optimistic" | "sse";
}

export interface ThreadStreamStats {
  durableFramesApplied: number;
  durableDuplicatesIgnored: number;
  ephemeralFramesApplied: number;
  ephemeralAfterTerminalIgnored: number;
}

export interface ThreadStreamState {
  messages: ThreadBubble[];
  byGeneration: Record<string, number>;
  seenDurableIds: Record<string, true>;
  lastDurableEventId: string;
  hydratedFromHistory: boolean;
  stats: ThreadStreamStats;
}

export type ThreadStreamAction =
  | {
      type: "HYDRATE";
      threadId: string;
      contextMessages: ContextMessage[];
      generations: ThreadMessageMeta[];
      preserveLiveStreamIds?: boolean;
    }
  | {
      type: "OPTIMISTIC_USER_SEND";
      generationId: string;
      rootGenerationId?: string;
      threadId: string;
      text: string;
      agentId?: string | null;
      agentHandle?: string | null;
      agentName?: string | null;
      createdAtMs?: number;
    }
  | {
      type: "RECONCILE_SEND_ACK";
      clientGenerationId: string;
      serverGenerationId: string;
      rootGenerationId: string;
      threadId?: string;
      dispatched?: Array<{
        generationId: string;
        agentId: string;
        agentHandle: string;
        agentName: string;
        hop?: number;
      }>;
    }
  | {
      type: "MARK_SEND_FAILED";
      generationId: string;
      error: string;
    }
  | {
      type: "SSE_FRAME";
      frame: SseFrame;
      activeThreadId?: string;
    };

export function createEmptyThreadState(): ThreadStreamState {
  return {
    messages: [],
    byGeneration: {},
    seenDurableIds: {},
    lastDurableEventId: "0-0",
    hydratedFromHistory: false,
    stats: {
      durableFramesApplied: 0,
      durableDuplicatesIgnored: 0,
      ephemeralFramesApplied: 0,
      ephemeralAfterTerminalIgnored: 0,
    },
  };
}

function isTerminal(status: ThreadBubble["status"]): boolean {
  return status === "delivered" || status === "failed";
}

function parseJsonSafe<T>(raw: string): T | null {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (parsed && typeof parsed === "object") {
      return parsed as T;
    }
    return null;
  } catch {
    return null;
  }
}

function cloneState(state: ThreadStreamState): ThreadStreamState {
  return {
    messages: state.messages.map((m) => ({
      ...m,
      planSteps: m.planSteps.map((p) => ({ ...p })),
      tools: m.tools.map((t) => ({ ...t })),
      toolReport: m.toolReport.map((tr) => ({ ...tr })),
    })),
    byGeneration: { ...state.byGeneration },
    seenDurableIds: { ...state.seenDurableIds },
    lastDurableEventId: state.lastDurableEventId,
    hydratedFromHistory: state.hydratedFromHistory,
    stats: { ...state.stats },
  };
}

function ensureAiBubble(
  next: ThreadStreamState,
  generationId: string,
  meta?: {
    threadId?: string | null;
    agentId?: string | null;
    agentHandle?: string | null;
    agentName?: string | null;
    hop?: number;
    parentGenerationId?: string | null;
    rootGenerationId?: string | null;
    createdAtMs?: number | null;
  },
): ThreadBubble {
  if (generationId in next.byGeneration) {
    const existing = next.messages[next.byGeneration[generationId]];
    if (meta?.threadId && !existing.threadId) existing.threadId = meta.threadId;
    if (meta?.agentId && !existing.agentId) existing.agentId = meta.agentId;
    if (meta?.agentHandle && !existing.agentHandle) existing.agentHandle = meta.agentHandle;
    if (meta?.agentName && !existing.agentName) existing.agentName = meta.agentName;
    if (meta?.hop !== undefined && existing.hop === 0) existing.hop = meta.hop;
    if (meta?.parentGenerationId && !existing.parentGenerationId) {
      existing.parentGenerationId = meta.parentGenerationId;
    }
    if (meta?.rootGenerationId && !existing.rootGenerationId) {
      existing.rootGenerationId = meta.rootGenerationId;
    }
    return existing;
  }

  const bubble: ThreadBubble = {
    key: `ai:${generationId}`,
    role: "ai",
    generationId,
    rootGenerationId: meta?.rootGenerationId ?? generationId,
    parentGenerationId: meta?.parentGenerationId ?? null,
    threadId: meta?.threadId ?? null,
    agentId: meta?.agentId ?? null,
    agentHandle: meta?.agentHandle ?? null,
    agentName: meta?.agentName ?? null,
    text: "",
    status: "running",
    hop: meta?.hop ?? 0,
    planSteps: [],
    reasoning: "",
    tools: [],
    toolReport: [],
    error: null,
    lastEventId: null,
    createdAtMs: meta?.createdAtMs ?? Date.now(),
    settledAtMs: null,
    source: "sse",
  };
  const idx = next.messages.push(bubble) - 1;
  next.byGeneration[generationId] = idx;
  return bubble;
}

function hydrateFromBackend(
  prev: ThreadStreamState,
  action: Extract<ThreadStreamAction, { type: "HYDRATE" }>,
): ThreadStreamState {
  const next = createEmptyThreadState();
  if (action.preserveLiveStreamIds) {
    next.seenDurableIds = { ...prev.seenDurableIds };
    next.lastDurableEventId = prev.lastDurableEventId;
  }
  next.hydratedFromHistory = true;

  // Map completed metadata by generationId and track which ones we attach.
  const orderedMeta = [...action.generations].sort((a, b) => a.createdAtMs - b.createdAtMs);
  const deliveredMeta = orderedMeta.filter((g) => g.status === "delivered");
  const attachedGenIds = new Set<string>();

  // Pair ContextStore messages with delivered generation metadata when counts align
  // or by matching prompt/reply text.
  let deliveredCursor = 0;
  for (let i = 0; i < action.contextMessages.length; i += 1) {
    const cm = action.contextMessages[i];
    const role = cm.role === "human" ? "human" : "ai";

    let matched: ThreadMessageMeta | null = null;
    if (role === "human") {
      // Look ahead for the next delivered meta matching this human prompt.
      const foundIdx = deliveredMeta.findIndex(
        (m, idx) => idx >= deliveredCursor && m.prompt.trim() === cm.text.trim(),
      );
      if (foundIdx !== -1) {
        matched = deliveredMeta[foundIdx];
        deliveredCursor = foundIdx;
      } else if (deliveredCursor < deliveredMeta.length) {
        matched = deliveredMeta[deliveredCursor];
      }
    } else if (deliveredCursor < deliveredMeta.length) {
      const candidate = deliveredMeta[deliveredCursor];
      if (!candidate.replyText || candidate.replyText.trim() === cm.text.trim()) {
        matched = candidate;
        deliveredCursor += 1;
      } else {
        const foundIdx = deliveredMeta.findIndex(
          (m, idx) => idx >= deliveredCursor && m.replyText?.trim() === cm.text.trim(),
        );
        if (foundIdx !== -1) {
          matched = deliveredMeta[foundIdx];
          deliveredCursor = foundIdx + 1;
        }
      }
    }

    const genId = matched?.generationId ?? null;
    const key = genId ? `${role}:${genId}` : `history:${i}:${role}`;

    const bubble: ThreadBubble = {
      key,
      role,
      generationId: genId,
      rootGenerationId: matched?.rootGenerationId ?? genId,
      parentGenerationId: matched?.parentGenerationId ?? null,
      threadId: action.threadId,
      agentId: role === "ai" ? (matched?.agentId ?? null) : null,
      agentHandle: role === "ai" ? (matched?.agentHandle ?? null) : null,
      agentName: role === "ai" ? (matched?.agentName ?? null) : null,
      text: cm.text,
      status: role === "human" ? "sent" : (matched?.status ?? "delivered"),
      hop: matched?.hop ?? 0,
      planSteps:
        role === "ai" && matched
          ? matched.planSteps.map((step, idx) => ({
              stepKey: `meta:${matched.generationId}:${idx + 1}`,
              iteration: idx + 1,
              text: step,
              eventId: null,
              emittedAt: null,
            }))
          : [],
      reasoning: "",
      tools:
        role === "ai" && matched
          ? matched.toolCalls.map((tc, idx) => ({
              seq: idx + 1,
              name: tc.name,
              status: tc.status,
              text: tc.detail ? `${tc.name}: ${tc.detail}` : tc.name,
              detail: tc.detail,
            }))
          : [],
      toolReport: role === "ai" && matched ? matched.toolCalls.map((tc) => ({ ...tc })) : [],
      error: role === "ai" ? (matched?.error ?? null) : null,
      lastEventId: null,
      createdAtMs: matched?.createdAtMs ?? null,
      settledAtMs: matched?.settledAtMs ?? null,
      source: "history",
    };

    if (role === "ai" && genId) {
      attachedGenIds.add(genId);
    }

    // Guard against duplicate keys if backend ever emitted duplicate text pairs.
    if (next.messages.some((m) => m.key === key)) {
      continue;
    }
    const idx = next.messages.push(bubble) - 1;
    if (role === "ai" && genId) {
      next.byGeneration[genId] = idx;
    }
  }

  // Hydrate any in-flight (queued/running), failed, or unmatched delivered
  // generations directly from ThreadMessageMeta so mid-stream reloads ALWAYS
  // include the human prompt bubble alongside the active AI bubble.
  for (const meta of orderedMeta) {
    if (attachedGenIds.has(meta.generationId)) continue;

    // For bot-to-bot handoff turns (hop > 0), skip duplicating a synthetic human bubble.
    if (meta.hop === 0 && meta.prompt) {
      const humanKey = `human:${meta.generationId}`;
      if (!next.messages.some((m) => m.key === humanKey)) {
        next.messages.push({
          key: humanKey,
          role: "human",
          generationId: meta.generationId,
          rootGenerationId: meta.rootGenerationId,
          parentGenerationId: meta.parentGenerationId,
          threadId: meta.threadId,
          agentId: null,
          agentHandle: null,
          agentName: null,
          text: meta.prompt,
          status: "sent",
          hop: 0,
          planSteps: [],
          reasoning: "",
          tools: [],
          toolReport: [],
          error: null,
          lastEventId: null,
          createdAtMs: meta.createdAtMs,
          settledAtMs: null,
          source: "meta",
        });
      }
    }

    const aiKey = `ai:${meta.generationId}`;
    if (!(meta.generationId in next.byGeneration)) {
      // Carry forward any live ephemeral text/reasoning from prev if this is a background refresh.
      const prevIdx = prev.byGeneration[meta.generationId];
      const prevAi = prevIdx !== undefined ? prev.messages[prevIdx] : undefined;

      const bubble: ThreadBubble = {
        key: aiKey,
        role: "ai",
        generationId: meta.generationId,
        rootGenerationId: meta.rootGenerationId,
        parentGenerationId: meta.parentGenerationId,
        threadId: meta.threadId,
        agentId: meta.agentId,
        agentHandle: meta.agentHandle,
        agentName: meta.agentName,
        text: meta.replyText ?? prevAi?.text ?? "",
        status: meta.status,
        hop: meta.hop,
        planSteps: meta.planSteps.map((step, idx) => ({
          stepKey: `meta:${meta.generationId}:${idx + 1}`,
          iteration: idx + 1,
          text: step,
          eventId: null,
          emittedAt: null,
        })),
        reasoning: prevAi?.reasoning ?? "",
        tools: meta.toolCalls.map((tc, idx) => ({
          seq: idx + 1,
          name: tc.name,
          status: tc.status,
          text: tc.detail ? `${tc.name}: ${tc.detail}` : tc.name,
          detail: tc.detail,
        })),
        toolReport: meta.toolCalls.map((tc) => ({ ...tc })),
        error: meta.error,
        lastEventId: prevAi?.lastEventId ?? null,
        createdAtMs: meta.createdAtMs,
        settledAtMs: meta.settledAtMs,
        source: "meta",
      };
      const idx = next.messages.push(bubble) - 1;
      next.byGeneration[meta.generationId] = idx;
    }
  }

  return next;
}

export function reduceThreadStream(
  state: ThreadStreamState,
  action: ThreadStreamAction,
): ThreadStreamState {
  if (action.type === "HYDRATE") {
    return hydrateFromBackend(state, action);
  }

  if (action.type === "OPTIMISTIC_USER_SEND") {
    const next = cloneState(state);
    const humanKey = `human:${action.generationId}`;
    if (!next.messages.some((m) => m.key === humanKey)) {
      next.messages.push({
        key: humanKey,
        role: "human",
        generationId: action.generationId,
        rootGenerationId: action.rootGenerationId ?? action.generationId,
        parentGenerationId: null,
        threadId: action.threadId,
        agentId: null,
        agentHandle: null,
        agentName: null,
        text: action.text,
        status: "sent",
        hop: 0,
        planSteps: [],
        reasoning: "",
        tools: [],
        toolReport: [],
        error: null,
        lastEventId: null,
        createdAtMs: action.createdAtMs ?? Date.now(),
        settledAtMs: null,
        source: "optimistic",
      });
    }
    ensureAiBubble(next, action.generationId, {
      threadId: action.threadId,
      agentId: action.agentId ?? null,
      agentHandle: action.agentHandle ?? null,
      agentName: action.agentName ?? null,
      rootGenerationId: action.rootGenerationId ?? action.generationId,
      createdAtMs: action.createdAtMs ?? Date.now(),
    });
    return next;
  }

  if (action.type === "RECONCILE_SEND_ACK") {
    const next = cloneState(state);
    if (action.clientGenerationId !== action.serverGenerationId) {
      const oldHumanKey = `human:${action.clientGenerationId}`;
      const newHumanKey = `human:${action.serverGenerationId}`;
      const oldAiIdx = next.byGeneration[action.clientGenerationId];

      for (const msg of next.messages) {
        if (msg.key === oldHumanKey) {
          msg.key = newHumanKey;
          msg.generationId = action.serverGenerationId;
          msg.rootGenerationId = action.rootGenerationId;
        }
      }
      if (oldAiIdx !== undefined) {
        const ai = next.messages[oldAiIdx];
        delete next.byGeneration[action.clientGenerationId];
        ai.key = `ai:${action.serverGenerationId}`;
        ai.generationId = action.serverGenerationId;
        ai.rootGenerationId = action.rootGenerationId;
        next.byGeneration[action.serverGenerationId] = oldAiIdx;
      }
    }
    if (Array.isArray(action.dispatched)) {
      for (const entry of action.dispatched) {
        ensureAiBubble(next, entry.generationId, {
          threadId: action.threadId ?? null,
          agentId: entry.agentId,
          agentHandle: entry.agentHandle,
          agentName: entry.agentName,
          hop: entry.hop ?? 0,
          rootGenerationId: action.rootGenerationId,
        });
      }
    }
    return next;
  }

  if (action.type === "MARK_SEND_FAILED") {
    const next = cloneState(state);
    const aiIdx = next.byGeneration[action.generationId];
    if (aiIdx !== undefined) {
      const ai = next.messages[aiIdx];
      ai.status = "failed";
      ai.error = action.error;
      ai.settledAtMs = Date.now();
    }
    return next;
  }

  if (action.type === "SSE_FRAME") {
    const { event, id, data } = action.frame;
    const canonicalId = sanitizeLastEventId(id);

    if (event === "plan") {
      const payload = parseJsonSafe<SsePlanPayload>(data);
      if (!payload?.generationId) return state;
      if (action.activeThreadId && payload.threadId && payload.threadId !== action.activeThreadId) {
        return state;
      }

      const next = cloneState(state);
      if (canonicalId && next.seenDurableIds[canonicalId]) {
        next.stats.durableDuplicatesIgnored += 1;
        return next;
      }
      if (canonicalId) {
        next.seenDurableIds[canonicalId] = true;
        if (compareStreamIds(canonicalId, next.lastDurableEventId) > 0) {
          next.lastDurableEventId = canonicalId;
        }
      }

      const bubble = ensureAiBubble(next, payload.generationId, {
        threadId: payload.threadId,
        agentId: payload.agentId,
        agentHandle: payload.agentHandle,
        agentName: payload.agentName,
      });

      if (isTerminal(bubble.status)) {
        next.stats.durableDuplicatesIgnored += 1;
        return next;
      }

      const iteration = payload.iteration ?? bubble.planSteps.length + 1;
      const stepKey = `${payload.attemptId ?? "0"}:${iteration}`;
      const existingIdx = bubble.planSteps.findIndex((s) => s.stepKey === stepKey);
      const entry: PlanStep = {
        stepKey,
        iteration,
        text: payload.text || "",
        eventId: canonicalId,
        emittedAt: payload.emittedAt ?? null,
      };
      if (existingIdx !== -1) {
        bubble.planSteps[existingIdx] = entry;
      } else {
        bubble.planSteps.push(entry);
        bubble.planSteps.sort(
          (a, b) => a.iteration - b.iteration || compareStreamIds(a.eventId, b.eventId),
        );
      }
      if (canonicalId) bubble.lastEventId = canonicalId;
      next.stats.durableFramesApplied += 1;
      return next;
    }

    if (event === "reply") {
      const payload = parseJsonSafe<SseReplyPayload>(data);
      if (!payload?.generationId) return state;
      if (action.activeThreadId && payload.threadId && payload.threadId !== action.activeThreadId) {
        return state;
      }

      const next = cloneState(state);
      if (canonicalId && next.seenDurableIds[canonicalId]) {
        next.stats.durableDuplicatesIgnored += 1;
        return next;
      }
      if (canonicalId) {
        next.seenDurableIds[canonicalId] = true;
        if (compareStreamIds(canonicalId, next.lastDurableEventId) > 0) {
          next.lastDurableEventId = canonicalId;
        }
      }

      const bubble = ensureAiBubble(next, payload.generationId, {
        threadId: payload.threadId,
        agentId: payload.agentId,
        agentHandle: payload.agentHandle,
        agentName: payload.agentName,
        hop: payload.hop,
        parentGenerationId: payload.parentGenerationId,
        rootGenerationId: payload.rootGenerationId,
      });

      if (isTerminal(bubble.status)) {
        next.stats.durableDuplicatesIgnored += 1;
        return next;
      }

      if (payload.outcome === "delivered") {
        bubble.status = "delivered";
        if (typeof payload.replyText === "string") {
          bubble.text = payload.replyText;
        }
        bubble.error = null;
      } else {
        bubble.status = "failed";
        bubble.error = payload.error || "failed-deterministic";
      }

      if (Array.isArray(payload.tools)) {
        bubble.toolReport = payload.tools.map((t) => ({
          name: t.name ?? t.tool ?? "tool",
          status: t.status ?? "done",
          detail: t.detail ?? null,
        }));
      }

      bubble.settledAtMs = Date.now();
      if (canonicalId) bubble.lastEventId = canonicalId;
      next.stats.durableFramesApplied += 1;
      return next;
    }

    if (event === "delta" || event === "reasoning" || event === "tool") {
      const payload = parseJsonSafe<SseEphemeralPayload>(data);
      if (!payload?.generationId) return state;
      if (action.activeThreadId && payload.threadId && payload.threadId !== action.activeThreadId) {
        return state;
      }

      const next = cloneState(state);
      const bubble = ensureAiBubble(next, payload.generationId, {
        threadId: payload.threadId,
        agentId: payload.agentId,
        agentHandle: payload.agentHandle,
        agentName: payload.agentName,
      });

      if (isTerminal(bubble.status)) {
        next.stats.ephemeralAfterTerminalIgnored += 1;
        return next;
      }

      if (event === "delta") {
        bubble.text += payload.text || "";
      } else if (event === "reasoning") {
        bubble.reasoning += payload.text || "";
      } else if (event === "tool") {
        const rawText = payload.text || payload.name || "tool";
        const parsedTool =
          typeof payload.text === "string" && payload.text.startsWith("{")
            ? parseJsonSafe<{ name?: string; status?: string; detail?: string | null }>(payload.text)
            : null;
        const toolName =
          payload.name || parsedTool?.name || rawText.split("(")[0].trim() || "tool";
        const toolStatus = payload.status || parsedTool?.status || "called";
        const toolDetail = payload.detail ?? parsedTool?.detail ?? null;
        bubble.tools.push({
          seq: bubble.tools.length + 1,
          name: toolName,
          status: toolStatus,
          text: toolDetail ? `${toolName}(${toolDetail})` : toolName,
          detail: toolDetail,
        });
      }

      next.stats.ephemeralFramesApplied += 1;
      return next;
    }

    return state;
  }

  return state;
}

export function getActiveGenerations(state: ThreadStreamState): ThreadBubble[] {
  return state.messages.filter(
    (m) => m.role === "ai" && (m.status === "queued" || m.status === "running"),
  );
}
