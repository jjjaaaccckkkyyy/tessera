import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  __resetOAuthFlowForTests,
  canAttemptSilentAuthorize,
  clearSilentAuthorizeAttempts,
  handleOAuthCallback,
  hasPendingOAuthCallback,
  listOAuthSessions,
  recordSilentAuthorizeAttempt,
  revokeAllOAuthSessions,
  revokeOAuthSession,
} from "./oauthFlow";
import { clearTokens, getTokens, setTokensFromResponse } from "./tokenStore";

function fakeJwt(expSecs: number): string {
  const header = btoa(JSON.stringify({ alg: "EdDSA", typ: "JWT" }))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
  const payload = btoa(JSON.stringify({ exp: expSecs, sub: "user-1" }))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
  return `${header}.${payload}.sig`;
}

function createMemoryStorage(): Storage {
  const map = new Map<string, string>();
  return {
    get length() {
      return map.size;
    },
    clear() {
      map.clear();
    },
    getItem(key: string) {
      return map.get(key) ?? null;
    },
    key(index: number) {
      return [...map.keys()][index] ?? null;
    },
    removeItem(key: string) {
      map.delete(key);
    },
    setItem(key: string, value: string) {
      map.set(key, value);
    },
  };
}

describe("oauthFlow StrictMode callback handling", () => {
  const originalWindow = globalThis.window;
  const originalSessionStorage = globalThis.sessionStorage;
  const originalFetch = globalThis.fetch;

  let currentUrl: URL;
  let storage: Storage;

  beforeEach(() => {
    __resetOAuthFlowForTests();
    clearTokens();
    currentUrl = new URL("http://localhost:5173/callback?code=code-123&state=state-abc");
    storage = createMemoryStorage();
    storage.setItem("tessera_pkce_verifier", "verifier-xyz");
    storage.setItem("tessera_pkce_state", "state-abc");

    const mockWindow = {
      location: {
        get origin() {
          return currentUrl.origin;
        },
        get pathname() {
          return currentUrl.pathname;
        },
        get search() {
          return currentUrl.search;
        },
        assign: vi.fn(),
      },
      history: {
        replaceState: vi.fn((_state: unknown, _title: string, url: string) => {
          currentUrl = new URL(url, currentUrl.origin);
        }),
      },
    } as unknown as Window & typeof globalThis;

    Object.defineProperty(globalThis, "window", { value: mockWindow, configurable: true });
    Object.defineProperty(globalThis, "sessionStorage", { value: storage, configurable: true });
  });

  afterEach(() => {
    clearTokens();
    __resetOAuthFlowForTests();
    Object.defineProperty(globalThis, "window", { value: originalWindow, configurable: true });
    Object.defineProperty(globalThis, "sessionStorage", {
      value: originalSessionStorage,
      configurable: true,
    });
    globalThis.fetch = originalFetch;
    vi.restoreAllMocks();
  });

  it("deduplicates concurrent StrictMode callback invocations into one token exchange", async () => {
    let resolveFetch!: (resp: Response) => void;
    const fetchMock = vi.fn(
      () =>
        new Promise<Response>((resolve) => {
          resolveFetch = resolve;
        }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const first = handleOAuthCallback();
    // Mount #1 synchronously cleared /callback and PKCE sessionStorage.
    expect(currentUrl.pathname).toBe("/");
    expect(storage.getItem("tessera_pkce_verifier")).toBeNull();
    expect(hasPendingOAuthCallback()).toBe(true);

    // Mount #2 fires immediately under React StrictMode while /oauth/token is in flight.
    const second = handleOAuthCallback();
    expect(fetchMock).toHaveBeenCalledTimes(1);

    const exp = Math.floor(Date.now() / 1000) + 900;
    resolveFetch(
      new Response(
        JSON.stringify({
          access_token: fakeJwt(exp),
          id_token: fakeJwt(exp),
          refresh_token: "rt-1",
          expires_in: 900,
          token_type: "Bearer",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      ),
    );

    const [r1, r2] = await Promise.all([first, second]);
    expect(r1).toEqual({ ok: true });
    expect(r2).toEqual({ ok: true });
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(getTokens()?.refreshToken).toBe("rt-1");
  });

  it("returns the settled failure on remount without re-running token exchange", async () => {
    const fetchMock = vi.fn(async () =>
      new Response(JSON.stringify({ error: "invalid_grant", error_description: "code expired" }), {
        status: 400,
        headers: { "Content-Type": "application/json" },
      }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const r1 = await handleOAuthCallback();
    expect(r1).toEqual({ ok: false, error: "code expired" });
    expect(hasPendingOAuthCallback()).toBe(true);

    const r2 = await handleOAuthCallback();
    expect(r2).toEqual({ ok: false, error: "code expired" });
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("trips the silent redirect circuit breaker after 2 attempts within 15s and resets cleanly", () => {
    const t0 = 1_700_000_000_000;
    expect(canAttemptSilentAuthorize(t0)).toBe(true);
    recordSilentAuthorizeAttempt(t0);
    expect(canAttemptSilentAuthorize(t0 + 1000)).toBe(true);
    recordSilentAuthorizeAttempt(t0 + 1000);
    expect(canAttemptSilentAuthorize(t0 + 2000)).toBe(false);

    // Resets after the 15s window expires.
    expect(canAttemptSilentAuthorize(t0 + 16_000)).toBe(true);

    // Resets explicitly.
    clearSilentAuthorizeAttempts();
    expect(canAttemptSilentAuthorize(t0 + 2000)).toBe(true);
  });
});

describe("oauthFlow session management", () => {
  const originalFetch = globalThis.fetch;
  const originalDocument = globalThis.document;

  beforeEach(() => {
    __resetOAuthFlowForTests();
    clearTokens();
    Object.defineProperty(globalThis, "document", {
      value: { cookie: "tessera_csrf=csrf-token-123" },
      configurable: true,
    });
  });

  afterEach(() => {
    clearTokens();
    __resetOAuthFlowForTests();
    globalThis.fetch = originalFetch;
    Object.defineProperty(globalThis, "document", { value: originalDocument, configurable: true });
    vi.restoreAllMocks();
  });

  it("listOAuthSessions fetches /oauth/sessions with same-origin credentials and no-store cache", async () => {
    const payload = {
      sub: "user-1",
      refreshFamilies: [
        {
          familyId: "fam-1",
          clientId: "tessera-web",
          scopes: ["openid", "prompts:write"],
          generation: 2,
          createdAt: 1766350000,
          expiresAt: 1768942000,
        },
      ],
      activeBrowserSessions: 1,
    };
    const fetchMock = vi.fn(async () =>
      new Response(JSON.stringify(payload), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const result = await listOAuthSessions();
    expect(result).toEqual(payload);
    expect(fetchMock).toHaveBeenCalledWith("/oauth/sessions", {
      method: "GET",
      credentials: "same-origin",
      cache: "no-store",
    });
  });

  it("revokeOAuthSession URL-encodes familyId and sends X-CSRF-Token", async () => {
    const payload = { revoked: true, familyId: "fam/1" };
    const fetchMock = vi.fn(async () =>
      new Response(JSON.stringify(payload), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const result = await revokeOAuthSession("fam/1");
    expect(result).toEqual(payload);
    expect(fetchMock).toHaveBeenCalledWith("/oauth/sessions/fam%2F1", {
      method: "DELETE",
      headers: { "X-CSRF-Token": "csrf-token-123" },
      credentials: "same-origin",
    });
  });

  it("revokeAllOAuthSessions posts with X-CSRF-Token and clears in-memory tokens on success", async () => {
    const exp = Math.floor(Date.now() / 1000) + 900;
    setTokensFromResponse({
      access_token: fakeJwt(exp),
      id_token: fakeJwt(exp),
      refresh_token: "rt-active",
      expires_in: 900,
    });
    expect(getTokens()?.refreshToken).toBe("rt-active");

    const payload = { revokedFamilies: 2, revokedBrowserSessions: 1 };
    const fetchMock = vi.fn(async () =>
      new Response(JSON.stringify(payload), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const result = await revokeAllOAuthSessions();
    expect(result).toEqual(payload);
    expect(fetchMock).toHaveBeenCalledWith("/oauth/sessions/revoke-all", {
      method: "POST",
      headers: { "X-CSRF-Token": "csrf-token-123" },
      credentials: "same-origin",
    });
    expect(getTokens()).toBeNull();
  });
});
