import { describe, expect, it } from "vitest";
import { clampServerRetryMs, computeReconnectDelayMs } from "./sseClient";

describe("sseClient reconnect backoff", () => {
  it("applies equal jitter to exponential backoff bounds", () => {
    expect(computeReconnectDelayMs(400, null, false, () => 0)).toBe(200);
    expect(computeReconnectDelayMs(400, null, false, () => 0.5)).toBe(300);
    expect(computeReconnectDelayMs(400, null, false, () => 1)).toBe(400);
    expect(computeReconnectDelayMs(20_000, null, false, () => 1)).toBe(8_000);
    expect(computeReconnectDelayMs(400, null, true, () => 0)).toBe(75);
    expect(computeReconnectDelayMs(400, null, true, () => 1)).toBe(150);
  });

  it("honors clamped server retry directive with jitter", () => {
    expect(clampServerRetryMs(10)).toBe(100);
    expect(clampServerRetryMs(60_000)).toBe(30_000);
    expect(computeReconnectDelayMs(400, 2_000, false, () => 0)).toBe(1_000);
    expect(computeReconnectDelayMs(400, 2_000, false, () => 1)).toBe(2_000);
    expect(computeReconnectDelayMs(400, 2_000, true, () => 0.5)).toBe(1_500);
  });
});
