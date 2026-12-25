/**
 * Proactive SSE stream client using fetch() + ReadableStream (Proto 1 winner).
 *
 * - Attaches Authorization: Bearer + X-Id-Token + canonical Last-Event-ID.
 * - Opens a fresh overlapping stream right before `effectiveExp` and atomically
 *   switches the active ephemeral sink once HTTP 200 headers arrive (0ms dead
 *   window, 0 duplicated overlapped deltas, 0 dropped durable frames).
 * - Falls back to reactive 401 refresh + exponential backoff on network errors.
 */

import { computeProactiveRefreshDelayMs, sanitizeLastEventId } from "../auth/pkce";
import { getTokens, isTokenExpiringSoon, refreshTokens } from "../auth/tokenStore";
import type { SseConnectionState } from "../types/api";
import { SseParser, type SseFrame } from "./sseParser";

export interface SseClientCallbacks {
  onFrame: (frame: SseFrame) => void;
  onStateChange: (state: SseConnectionState) => void;
  onCursorChange?: (cursor: string | null) => void;
  onReconnect?: (count: number) => void;
  onError?: (message: string | null) => void;
  onAuthLost?: () => void;
  getLastEventId: () => string | null;
}

const MIN_RETRY_MS = 100;
const MAX_RETRY_MS = 30_000;
const DEFAULT_BASE_BACKOFF_MS = 400;
const MAX_BACKOFF_MS = 8_000;

export function clampServerRetryMs(rawMs: number): number {
  return Math.max(MIN_RETRY_MS, Math.min(MAX_RETRY_MS, Math.round(rawMs)));
}

export function computeReconnectDelayMs(
  backoffMs: number,
  serverRetryMs: number | null,
  immediate: boolean,
  rand: () => number = Math.random,
): number {
  const sample = Math.max(0, Math.min(1, rand()));
  if (serverRetryMs !== null) {
    const base = clampServerRetryMs(serverRetryMs);
    const half = base / 2;
    return Math.round(half + sample * half);
  }
  const base = immediate ? 150 : Math.min(MAX_BACKOFF_MS, Math.max(MIN_RETRY_MS, backoffMs));
  const half = base / 2;
  return Math.round(half + sample * half);
}

export class TesseraSseClient {
  private readonly callbacks: SseClientCallbacks;
  private disposed = false;
  private activeConnId = 0;
  private currentAbort: AbortController | null = null;
  private nextAbort: AbortController | null = null;
  private proactiveTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectCount = 0;
  private backoffMs = DEFAULT_BASE_BACKOFF_MS;
  private serverRetryMs: number | null = null;

  constructor(callbacks: SseClientCallbacks) {
    this.callbacks = callbacks;
  }

  start(): void {
    this.disposed = false;
    void this.openStream(false);
  }

  stop(): void {
    this.disposed = true;
    this.clearTimers();
    this.currentAbort?.abort();
    this.nextAbort?.abort();
    this.currentAbort = null;
    this.nextAbort = null;
    this.callbacks.onStateChange("idle");
  }

  private clearTimers(): void {
    if (this.proactiveTimer !== null) {
      clearTimeout(this.proactiveTimer);
      this.proactiveTimer = null;
    }
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private scheduleReconnect(immediate = false): void {
    if (this.disposed) return;
    this.clearTimers();
    this.callbacks.onStateChange("reconnecting");
    const delay = computeReconnectDelayMs(this.backoffMs, this.serverRetryMs, immediate);
    this.backoffMs = Math.min(MAX_BACKOFF_MS, this.backoffMs * 1.8);
    this.reconnectTimer = setTimeout(() => {
      if (this.disposed) return;
      this.reconnectCount += 1;
      this.callbacks.onReconnect?.(this.reconnectCount);
      void this.openStream(false);
    }, delay);
  }

  private scheduleProactiveRollover(effectiveExpSecs: number): void {
    if (this.proactiveTimer !== null) {
      clearTimeout(this.proactiveTimer);
      this.proactiveTimer = null;
    }
    // Open the next overlapping stream slightly ahead of token expiry.
    const refreshDelayMs = computeProactiveRefreshDelayMs(effectiveExpSecs);
    this.proactiveTimer = setTimeout(() => {
      if (this.disposed) return;
      void this.openStream(true);
    }, refreshDelayMs);
  }

  private async openStream(isProactiveOverlap: boolean): Promise<void> {
    if (this.disposed) return;

    this.callbacks.onStateChange(isProactiveOverlap ? "refreshing" : "connecting");

    let tokens = getTokens();
    if (!tokens || isProactiveOverlap || isTokenExpiringSoon(2)) {
      try {
        tokens = await refreshTokens();
      } catch (err) {
        if (this.disposed) return;
        const message = err instanceof Error ? err.message : "Session expired";
        this.callbacks.onError?.(message);
        if (!getTokens()) {
          this.callbacks.onStateChange("error");
          this.callbacks.onAuthLost?.();
          return;
        }
        this.scheduleReconnect(false);
        return;
      }
    }

    if (this.disposed) return;

    const abort = new AbortController();
    if (isProactiveOverlap) {
      this.nextAbort?.abort();
      this.nextAbort = abort;
    } else {
      this.currentAbort?.abort();
      this.currentAbort = abort;
    }

    const headers: Record<string, string> = {
      Accept: "text/event-stream",
      Authorization: `Bearer ${tokens.accessToken}`,
      "X-Id-Token": tokens.idToken,
    };

    const cursor = sanitizeLastEventId(this.callbacks.getLastEventId());
    if (cursor && cursor !== "0-0") {
      headers["Last-Event-ID"] = cursor;
    }

    let resp: Response;
    try {
      resp = await fetch("/v1/events", {
        method: "GET",
        headers,
        signal: abort.signal,
        credentials: "same-origin",
        cache: "no-store",
      });
    } catch (err) {
      if (this.disposed || abort.signal.aborted) return;
      this.callbacks.onError?.(err instanceof Error ? err.message : "Stream connection failed");
      this.scheduleReconnect(false);
      return;
    }

    if (this.disposed || abort.signal.aborted) return;

    if (resp.status === 401) {
      try {
        await refreshTokens();
        if (!this.disposed) {
          this.scheduleReconnect(true);
        }
      } catch {
        this.callbacks.onStateChange("error");
        this.callbacks.onAuthLost?.();
      }
      return;
    }

    if (!resp.ok || !resp.body) {
      const msg = `Event stream error (${resp.status})`;
      this.callbacks.onError?.(msg);
      this.scheduleReconnect(false);
      return;
    }

    // Atomic handoff: promote this connection to the sole ephemeral delta sink.
    const myConnId = this.activeConnId + 1;
    this.activeConnId = myConnId;

    const previousAbort = isProactiveOverlap ? this.currentAbort : null;
    this.currentAbort = abort;
    if (isProactiveOverlap) {
      this.nextAbort = null;
      // Short grace close on the superseded stream after new 200 headers arrive.
      if (previousAbort) {
        setTimeout(() => previousAbort.abort(), 120);
      }
    }

    this.backoffMs = DEFAULT_BASE_BACKOFF_MS;
    this.serverRetryMs = null;
    this.callbacks.onError?.(null);
    this.callbacks.onStateChange("live");
    this.scheduleProactiveRollover(tokens.effectiveExpSecs);

    const reader = resp.body.getReader();
    const decoder = new TextDecoder();
    const parser = new SseParser();

    try {
      while (!this.disposed) {
        const { value, done } = await reader.read();
        if (done) break;
        if (!value) continue;

        const frames = parser.push(decoder.decode(value, { stream: true }));
        this.deliverFrames(frames, myConnId);
      }
      const trailing = parser.flush();
      this.deliverFrames(trailing, myConnId);
    } catch (err) {
      if (!abort.signal.aborted && !this.disposed) {
        this.callbacks.onError?.(err instanceof Error ? err.message : "Stream interrupted");
      }
    } finally {
      try {
        reader.releaseLock();
      } catch {
        // already released
      }
    }

    // Only trigger reconnect if this connection is still the active one.
    if (!this.disposed && this.activeConnId === myConnId && !abort.signal.aborted) {
      this.scheduleReconnect(true);
    }
  }

  private deliverFrames(frames: SseFrame[], connId: number): void {
    for (const frame of frames) {
      if (frame.retryMs !== undefined) {
        this.serverRetryMs = clampServerRetryMs(frame.retryMs);
      }
      const isDurable = frame.event === "reply";
      // Durable frames are idempotent by stream ID across overlap windows;
      // ephemeral frames come ONLY from the currently promoted stream to avoid
      // duplicate adjacent chunks during proactive token rollover.
      if (!isDurable && connId !== this.activeConnId) {
        continue;
      }
      if (isDurable) {
        const canonical = sanitizeLastEventId(frame.id);
        if (canonical) {
          this.callbacks.onCursorChange?.(canonical);
        }
      }
      this.callbacks.onFrame(frame);
    }
  }
}
