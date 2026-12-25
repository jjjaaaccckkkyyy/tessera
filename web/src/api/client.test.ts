import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { clearTokens, setTokensFromResponse } from "../auth/tokenStore";
import type { AgentPromptResponse } from "../types/api";
import {
  AgentPromptConflictError,
  ApiError,
  isAgentPromptConflictError,
  workspaceApi,
} from "./client";

function fakeJwt(expSecs: number): string {
  const header = btoa(JSON.stringify({ alg: "ES256", typ: "JWT" }))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
  const payload = btoa(JSON.stringify({ exp: expSecs, sub: "user-1" }))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
  return `${header}.${payload}.sig`;
}

function makePrompt(overrides: Partial<AgentPromptResponse> = {}): AgentPromptResponse {
  return {
    agentId: "bot-1",
    status: "set",
    body: "Be concise and cite sources.",
    origin: "user",
    revision: 2,
    updatedAtMs: 1_700_000_000_000,
    maxBytes: 16384,
    ...overrides,
  };
}

describe("workspaceApi agent prompt methods", () => {
  const originalFetch = globalThis.fetch;

  beforeEach(() => {
    const exp = Math.floor(Date.now() / 1000) + 3600;
    setTokensFromResponse({
      access_token: fakeJwt(exp),
      id_token: fakeJwt(exp),
      refresh_token: "rt-1",
      expires_in: 3600,
    });
  });

  afterEach(() => {
    clearTokens();
    globalThis.fetch = originalFetch;
    vi.restoreAllMocks();
  });

  it("getAgentPrompt sends authenticated GET and returns parsed AgentPromptResponse", async () => {
    const payload = makePrompt({ agentId: "bot/alpha", status: "uninitialized", body: "", origin: null, revision: 0, updatedAtMs: 0 });
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify(payload), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const res = await workspaceApi.getAgentPrompt("bot/alpha");
    expect(res).toEqual(payload);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(url).toBe("/v1/workspace/agents/bot%2Falpha/prompt");
    expect(init.method ?? "GET").toBe("GET");
    const headers = new Headers(init.headers);
    expect(headers.get("Authorization")).toMatch(/^Bearer /);
    expect(headers.get("X-Id-Token")).toBeTruthy();
  });

  it("updateAgentPrompt sends PUT with body and expectedRevision", async () => {
    const payload = makePrompt({ body: "", revision: 3 });
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify(payload), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const res = await workspaceApi.updateAgentPrompt("bot-1", {
      body: "",
      expectedRevision: 2,
    });
    expect(res).toEqual(payload);
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(url).toBe("/v1/workspace/agents/bot-1/prompt");
    expect(init.method).toBe("PUT");
    expect(JSON.parse(String(init.body))).toEqual({ body: "", expectedRevision: 2 });
    expect(new Headers(init.headers).get("Content-Type")).toBe("application/json");
  });

  it("resetAgentPrompt sends POST with expectedRevision", async () => {
    const payload = makePrompt({ status: "uninitialized", body: "", origin: null, revision: 4 });
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify(payload), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const res = await workspaceApi.resetAgentPrompt("bot-1", { expectedRevision: 3 });
    expect(res).toEqual(payload);
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(url).toBe("/v1/workspace/agents/bot-1/prompt/reset");
    expect(init.method).toBe("POST");
    expect(JSON.parse(String(init.body))).toEqual({ expectedRevision: 3 });
  });

  it("parses 409 Conflict responses into AgentPromptConflictError with current snapshot", async () => {
    const current = makePrompt({ revision: 5, origin: "agent", body: "Server version" });
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          error: "agent prompt revision conflict",
          current,
        }),
        {
          status: 409,
          headers: { "Content-Type": "application/json" },
        },
      ),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    let caught: unknown;
    try {
      await workspaceApi.updateAgentPrompt("bot-1", { body: "Local draft", expectedRevision: 2 });
    } catch (err) {
      caught = err;
    }

    expect(caught).toBeInstanceOf(ApiError);
    expect(caught).toBeInstanceOf(AgentPromptConflictError);
    expect(isAgentPromptConflictError(caught)).toBe(true);
    if (isAgentPromptConflictError(caught)) {
      expect(caught.status).toBe(409);
      expect(caught.message).toBe("agent prompt revision conflict");
      expect(caught.current).toEqual(current);
      expect(caught.data).toEqual({
        error: "agent prompt revision conflict",
        current,
      });
    }
  });

  it("preserves parsed payload on ApiError for non-prompt 409 responses", async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ error: "handle already exists", code: "dup" }), {
        status: 409,
        headers: { "Content-Type": "application/json" },
      }),
    );
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    let caught: unknown;
    try {
      await workspaceApi.createAgent({ name: "Chief" });
    } catch (err) {
      caught = err;
    }

    expect(caught).toBeInstanceOf(ApiError);
    expect(isAgentPromptConflictError(caught)).toBe(false);
    if (caught instanceof ApiError) {
      expect(caught.status).toBe(409);
      expect(caught.message).toBe("handle already exists");
      expect(caught.data).toEqual({ error: "handle already exists", code: "dup" });
    }
  });
});
