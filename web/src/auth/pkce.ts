/**
 * Pure PKCE, JWT expiry, CSRF cookie, and canonical SSE stream cursor helpers.
 * No browser storage is touched here for tokens.
 */

const CANONICAL_STREAM_ID_RE = /^(0|[1-9][0-9]*)-(0|[1-9][0-9]*)$/;

export function base64UrlEncode(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i += 1) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

export function base64UrlDecodeToString(input: string): string {
  const padded = input.replace(/-/g, "+").replace(/_/g, "/");
  const mod = padded.length % 4;
  const full = mod === 0 ? padded : padded + "=".repeat(4 - mod);
  const binary = atob(full);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    bytes[i] = binary.charCodeAt(i);
  }
  return new TextDecoder().decode(bytes);
}

export function generateRandomBase64Url(byteLength = 32): string {
  const bytes = new Uint8Array(byteLength);
  globalThis.crypto.getRandomValues(bytes);
  return base64UrlEncode(bytes);
}

export async function generatePkceChallenge(verifier: string): Promise<string> {
  const encoded = new TextEncoder().encode(verifier);
  const digest = await globalThis.crypto.subtle.digest("SHA-256", encoded);
  return base64UrlEncode(new Uint8Array(digest));
}

export function decodeJwtPayload(token: string): Record<string, unknown> | null {
  const parts = token.split(".");
  if (parts.length !== 3) return null;
  try {
    const json = base64UrlDecodeToString(parts[1]);
    const parsed: unknown = JSON.parse(json);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
    return null;
  } catch {
    return null;
  }
}

export function decodeJwtExp(token: string): number | null {
  const payload = decodeJwtPayload(token);
  if (!payload) return null;
  return typeof payload.exp === "number" && Number.isFinite(payload.exp)
    ? payload.exp
    : null;
}

export function computeEffectiveExp(
  accessToken: string,
  idToken: string,
  fallbackExpiresInSecs = 300,
  nowSecs = Math.floor(Date.now() / 1000),
): number {
  const accessExp = decodeJwtExp(accessToken);
  const idExp = decodeJwtExp(idToken);
  if (accessExp !== null && idExp !== null) {
    return Math.min(accessExp, idExp);
  }
  if (accessExp !== null) return accessExp;
  if (idExp !== null) return idExp;
  return nowSecs + Math.max(1, fallbackExpiresInSecs);
}

/**
 * Proto 1 proactive refresh lead time:
 * refresh at `effectiveExp - max(2, min(30, ttl * 0.25))` seconds so
 * short-TTL dev tokens (e.g. 5s) and long prod tokens both keep 0ms dead window.
 */
export function computeProactiveRefreshDelayMs(
  effectiveExpSecs: number,
  nowMs = Date.now(),
): number {
  const nowSecs = nowMs / 1000;
  const ttlSecs = Math.max(0, effectiveExpSecs - nowSecs);
  const leadSecs = Math.max(2, Math.min(30, ttlSecs * 0.25));
  const targetSecs = effectiveExpSecs - leadSecs;
  return Math.max(250, Math.floor((targetSecs - nowSecs) * 1000));
}

/**
 * Only canonical Redis stream IDs (`<u64>-<u64>` without leading zeros) are
 * accepted by `tessera-mcp-server` in `Last-Event-ID`.
 */
export function isCanonicalStreamId(value: string | null | undefined): value is string {
  if (!value) return false;
  if (!CANONICAL_STREAM_ID_RE.test(value)) return false;
  const [msStr, seqStr] = value.split("-");
  try {
    BigInt(msStr);
    BigInt(seqStr);
    return true;
  } catch {
    return false;
  }
}

export function sanitizeLastEventId(value: string | null | undefined): string | null {
  if (!value) return null;
  const trimmed = value.trim();
  if (!isCanonicalStreamId(trimmed)) return null;
  return trimmed;
}

export function compareStreamIds(a: string | null | undefined, b: string | null | undefined): number {
  const av = sanitizeLastEventId(a);
  const bv = sanitizeLastEventId(b);
  if (!av && !bv) return 0;
  if (!av) return -1;
  if (!bv) return 1;
  const [ams, aseq] = av.split("-").map(BigInt);
  const [bms, bseq] = bv.split("-").map(BigInt);
  if (ams !== bms) return ams < bms ? -1 : 1;
  if (aseq !== bseq) return aseq < bseq ? -1 : 1;
  return 0;
}

export function readCookie(name: string, cookieString = typeof document !== "undefined" ? document.cookie : ""): string | null {
  if (!cookieString) return null;
  const parts = cookieString.split(";");
  for (const part of parts) {
    const eq = part.indexOf("=");
    if (eq === -1) continue;
    const key = part.slice(0, eq).trim();
    if (key === name) {
      return decodeURIComponent(part.slice(eq + 1).trim());
    }
  }
  return null;
}

export function getCsrfToken(): string | null {
  return readCookie("tessera_csrf");
}
