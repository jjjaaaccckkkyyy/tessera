/**
 * Strict in-memory token store.
 *
 * Security invariant (Proto 1):
 * - access_token, id_token, and refresh_token NEVER touch localStorage,
 *   sessionStorage, JS-written cookies, or URL query strings.
 * - Token refreshes are serialized with a single-flight Promise and wrapped
 *   in `navigator.locks` when available so concurrent calls/tabs cannot trigger
 *   single-use refresh_token replay revocation across the token family.
 */

import type { TokenResponse } from "../types/api";
import { computeEffectiveExp, computeProactiveRefreshDelayMs } from "./pkce";

export interface MemoryTokens {
  accessToken: string;
  idToken: string;
  refreshToken: string;
  effectiveExpSecs: number;
  issuedAtMs: number;
}

type TokenListener = (tokens: MemoryTokens | null) => void;

const REFRESH_LOCK_NAME = "tessera-oauth-refresh";
const CLIENT_ID = "tessera-web";

let currentTokens: MemoryTokens | null = null;
let inFlightRefresh: Promise<MemoryTokens> | null = null;
let proactiveTimer: ReturnType<typeof setTimeout> | null = null;
let lastRefreshError: string | null = null;
let generation = 0;

const listeners = new Set<TokenListener>();

function emit(): void {
  for (const listener of listeners) {
    listener(currentTokens);
  }
}

function clearProactiveTimer(): void {
  if (proactiveTimer !== null) {
    clearTimeout(proactiveTimer);
    proactiveTimer = null;
  }
}

function scheduleProactiveRefresh(tokens: MemoryTokens): void {
  clearProactiveTimer();
  const delayMs = computeProactiveRefreshDelayMs(tokens.effectiveExpSecs);
  const scheduledGen = generation;
  proactiveTimer = setTimeout(() => {
    if (scheduledGen !== generation || !currentTokens) return;
    void refreshTokens().catch(() => {
      // Listeners and SSE loop handle auth failure gracefully.
    });
  }, delayMs);
}

export function subscribeTokens(listener: TokenListener): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function getTokens(): MemoryTokens | null {
  return currentTokens;
}

export function getLastRefreshError(): string | null {
  return lastRefreshError;
}

export function setTokensFromResponse(resp: TokenResponse): MemoryTokens {
  const nowMs = Date.now();
  const nowSecs = Math.floor(nowMs / 1000);
  const effectiveExpSecs = computeEffectiveExp(
    resp.access_token,
    resp.id_token,
    resp.expires_in,
    nowSecs,
  );
  generation += 1;
  lastRefreshError = null;
  currentTokens = {
    accessToken: resp.access_token,
    idToken: resp.id_token,
    refreshToken: resp.refresh_token,
    effectiveExpSecs,
    issuedAtMs: nowMs,
  };
  scheduleProactiveRefresh(currentTokens);
  emit();
  return currentTokens;
}

export function clearTokens(): void {
  generation += 1;
  clearProactiveTimer();
  currentTokens = null;
  lastRefreshError = null;
  emit();
}

export function isTokenExpiringSoon(leadSecs = 2): boolean {
  if (!currentTokens) return true;
  return currentTokens.effectiveExpSecs - Date.now() / 1000 <= leadSecs;
}

async function runWithWebLock<T>(fn: () => Promise<T>): Promise<T> {
  const locks = typeof navigator !== "undefined" ? navigator.locks : undefined;
  if (locks && typeof locks.request === "function") {
    return locks.request(REFRESH_LOCK_NAME, async () => fn());
  }
  return fn();
}

async function executeRefresh(): Promise<MemoryTokens> {
  if (!currentTokens?.refreshToken) {
    throw new Error("no refresh token available");
  }
  const startingGen = generation;
  const refreshToken = currentTokens.refreshToken;

  const body = new URLSearchParams({
    grant_type: "refresh_token",
    client_id: CLIENT_ID,
    refresh_token: refreshToken,
  });

  const resp = await fetch("/oauth/token", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: body.toString(),
    credentials: "same-origin",
  });

  if (!resp.ok) {
    const errText = await resp.text().catch(() => "");
    let message = `token refresh failed (${resp.status})`;
    try {
      const parsed = JSON.parse(errText) as { error_description?: string; error?: string };
      message = parsed.error_description || parsed.error || message;
    } catch {
      // keep default message
    }
    if (startingGen === generation) {
      lastRefreshError = message;
      if (resp.status === 400 || resp.status === 401) {
        clearTokens();
      }
    }
    throw new Error(message);
  }

  const data = (await resp.json()) as TokenResponse;
  return setTokensFromResponse(data);
}

/**
 * Serialized refresh: concurrent callers share one in-flight request so
 * single-use refresh tokens are never replayed.
 */
export async function refreshTokens(): Promise<MemoryTokens> {
  if (inFlightRefresh) {
    return inFlightRefresh;
  }
  inFlightRefresh = runWithWebLock(executeRefresh).finally(() => {
    inFlightRefresh = null;
  });
  return inFlightRefresh;
}
