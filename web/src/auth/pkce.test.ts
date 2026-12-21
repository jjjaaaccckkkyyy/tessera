import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  base64UrlEncode,
  compareStreamIds,
  computeEffectiveExp,
  computeProactiveRefreshDelayMs,
  decodeJwtExp,
  generatePkceChallenge,
  isCanonicalStreamId,
  readCookie,
  sanitizeLastEventId,
} from "./pkce";

function makeFakeJwt(payload: Record<string, unknown>): string {
  const header = base64UrlEncode(new TextEncoder().encode(JSON.stringify({ alg: "ES256" })));
  const body = base64UrlEncode(new TextEncoder().encode(JSON.stringify(payload)));
  return `${header}.${body}.sig`;
}

describe("pkce & token invariants", () => {
  it("generates RFC 7636 S256 challenge without padding", async () => {
    // Known test vector from RFC 7636 Appendix B
    const verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    const challenge = await generatePkceChallenge(verifier);
    expect(challenge).toBe("E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM");
    expect(challenge).toMatch(/^[A-Za-z0-9_-]{43,128}$/);
  });

  it("decodes JWT exp and computes effectiveExp = min(access, id)", () => {
    const access = makeFakeJwt({ exp: 2000 });
    const id = makeFakeJwt({ exp: 1850 });
    expect(decodeJwtExp(access)).toBe(2000);
    expect(decodeJwtExp(id)).toBe(1850);
    expect(computeEffectiveExp(access, id)).toBe(1850);
    expect(computeEffectiveExp(id, access)).toBe(1850);
    expect(decodeJwtExp("not-a-jwt")).toBeNull();
  });

  it("schedules proactive refresh ahead of expiry for short and long TTLs", () => {
    const nowMs = 1_000_000;
    const nowSecs = nowMs / 1000;

    // 5s dev TTL -> lead = max(2, min(30, 1.25)) = 2s -> delay = 3000ms
    expect(computeProactiveRefreshDelayMs(nowSecs + 5, nowMs)).toBe(3000);
    // 300s prod TTL -> lead = max(2, min(30, 75)) = 30s -> delay = 270000ms
    expect(computeProactiveRefreshDelayMs(nowSecs + 300, nowMs)).toBe(270_000);
    // 40s TTL -> lead = max(2, min(30, 10)) = 10s -> delay = 30000ms
    expect(computeProactiveRefreshDelayMs(nowSecs + 40, nowMs)).toBe(30_000);
  });

  it("validates and compares canonical Redis Last-Event-ID cursors", () => {
    expect(isCanonicalStreamId("0-0")).toBe(true);
    expect(isCanonicalStreamId("1797871374637-0")).toBe(true);
    expect(isCanonicalStreamId("123")).toBe(false);
    expect(isCanonicalStreamId("01-0")).toBe(false);
    expect(isCanonicalStreamId("10-01")).toBe(false);
    expect(isCanonicalStreamId("")).toBe(false);
    expect(sanitizeLastEventId(" 1700000000000-2 ")).toBe("1700000000000-2");
    expect(sanitizeLastEventId("01-0")).toBeNull();

    expect(compareStreamIds("1700000000000-1", "1700000000000-2")).toBe(-1);
    expect(compareStreamIds("1700000000001-0", "1700000000000-99")).toBe(1);
    expect(compareStreamIds("10-0", "10-0")).toBe(0);
    expect(compareStreamIds("bad", "1-0")).toBe(-1);
  });

  it("reads CSRF cookie cleanly", () => {
    expect(readCookie("tessera_csrf", "foo=bar; tessera_csrf=abc%20123; x=1")).toBe("abc 123");
    expect(readCookie("tessera_csrf", "foo=bar")).toBeNull();
  });

  it("keeps zero tokens in localStorage across all auth modules", () => {
    const dir = dirname(fileURLToPath(import.meta.url));
    const authFiles = ["pkce.ts", "tokenStore.ts", "oauthFlow.ts"];
    for (const file of authFiles) {
      const src = readFileSync(resolve(dir, file), "utf8");
      const codeOnly = src
        .replace(/\/\*[\s\S]*?\*\//g, "")
        .replace(/\/\/.*$/gm, "");
      expect(codeOnly, `${file} must never access localStorage`).not.toContain("localStorage");
    }
  });
});
