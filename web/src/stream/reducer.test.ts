import { describe, expect, it } from "vitest";
import {
  createEmptyThreadState,
  reduceThreadStream,
  type ThreadStreamState,
} from "./reducer";
import type { ThreadMessageMeta } from "../types/api";

function assertInvariants(state: ThreadStreamState) {
  const keys = state.messages.map((m) => m.key);
  expect(new Set(keys).size).toBe(keys.length);

  const aiGens = state.messages
    .filter((m) => m.role === "ai" && m.generationId)
    .map((m) => m.generationId);
  expect(new Set(aiGens).size).toBe(aiGens.length);

  for (const m of state.messages) {
    if (m.role === "ai") {
      const iters = m.planSteps.map((s) => s.iteration);
      for (let i = 1; i < iters.length; i += 1) {
        expect(iters[i]).toBeGreaterThanOrEqual(iters[i - 1]);
      }
      const stepKeys = m.planSteps.map((s) => s.stepKey);
      expect(new Set(stepKeys).size).toBe(stepKeys.length);
    }
  }
}

describe("reduceThreadStream (Proto 3 scenarios)", () => {
  it("1. normal streaming", () => {
    let s = createEmptyThreadState();
    s = reduceThreadStream(s, {
      type: "OPTIMISTIC_USER_SEND",
      generationId: "g1",
      threadId: "t1",
      text: "Summarize ADR-0012",
      agentId: "agent-chief",
      agentHandle: "chief",
      agentName: "Chief of Staff",
    });

    const frames = [
      {
        event: "plan",
        id: "1700000001000-0",
        data: JSON.stringify({
          generationId: "g1",
          attemptId: "a1",
          iteration: 1,
          text: "Reading docs",
        }),
      },
      {
        event: "reasoning",
        id: null,
        data: JSON.stringify({ generationId: "g1", text: "Checking OIDC claims..." }),
      },
      {
        event: "tool",
        id: null,
        data: JSON.stringify({ generationId: "g1", text: "read_file(adr-0012)" }),
      },
      {
        event: "plan",
        id: "1700000002000-0",
        data: JSON.stringify({
          generationId: "g1",
          attemptId: "a1",
          iteration: 2,
          text: "Drafting summary",
        }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "g1", text: "ADR-0012 " }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "g1", text: "introduces OIDC." }),
      },
      {
        event: "reply",
        id: "1700000003000-0",
        data: JSON.stringify({
          generationId: "g1",
          outcome: "delivered",
          replyText: "ADR-0012 introduces OIDC.",
          tools: [{ tool: "read_file" }],
        }),
      },
    ];

    for (const frame of frames) {
      s = reduceThreadStream(s, { type: "SSE_FRAME", frame });
    }

    assertInvariants(s);
    expect(s.messages).toHaveLength(2);
    const ai = s.messages[1];
    expect(ai.status).toBe("delivered");
    expect(ai.text).toBe("ADR-0012 introduces OIDC.");
    expect(ai.planSteps).toHaveLength(2);
    expect(ai.tools).toHaveLength(1);
    expect(ai.reasoning).toBe("Checking OIDC claims...");
    expect(s.lastDurableEventId).toBe("1700000003000-0");
  });

  it("2. mid-stream reconnect suppresses durable duplicates, heals dropped delta, ignores stale post-terminal delta", () => {
    let s = createEmptyThreadState();
    s = reduceThreadStream(s, {
      type: "OPTIMISTIC_USER_SEND",
      generationId: "g2",
      threadId: "t1",
      text: "Explain SSE",
    });

    const pre = [
      {
        event: "plan",
        id: "1700000010000-0",
        data: JSON.stringify({ generationId: "g2", attemptId: "a1", iteration: 1, text: "Step 1" }),
      },
      {
        event: "tool",
        id: null,
        data: JSON.stringify({ generationId: "g2", text: "grep(stream_outlet_sse)" }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "g2", text: "SSE uses " }),
      },
    ];
    for (const frame of pre) {
      s = reduceThreadStream(s, { type: "SSE_FRAME", frame });
    }
    expect(s.messages[1].status).toBe("running");

    const post = [
      {
        event: "plan",
        id: "1700000010000-0",
        data: JSON.stringify({ generationId: "g2", attemptId: "a1", iteration: 1, text: "Step 1" }),
      },
      {
        event: "plan",
        id: "1700000011000-0",
        data: JSON.stringify({ generationId: "g2", attemptId: "a1", iteration: 2, text: "Step 2" }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "g2", text: "HTTP." }),
      },
      {
        event: "reply",
        id: "1700000012000-0",
        data: JSON.stringify({
          generationId: "g2",
          outcome: "delivered",
          replyText: "SSE uses persistent HTTP.",
        }),
      },
      {
        event: "reply",
        id: "1700000012000-0",
        data: JSON.stringify({
          generationId: "g2",
          outcome: "delivered",
          replyText: "SSE uses persistent HTTP.",
        }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "g2", text: "STALE" }),
      },
    ];
    for (const frame of post) {
      s = reduceThreadStream(s, { type: "SSE_FRAME", frame });
    }

    assertInvariants(s);
    const ai = s.messages[1];
    expect(ai.status).toBe("delivered");
    expect(ai.text).toBe("SSE uses persistent HTTP.");
    expect(ai.planSteps).toHaveLength(2);
    expect(s.stats.durableDuplicatesIgnored).toBe(2);
    expect(s.stats.ephemeralAfterTerminalIgnored).toBe(1);
  });

  it("3. mid-stream page reload hydrates pending human prompt from ThreadMessageMeta and recovers in-flight turn", () => {
    const generations: ThreadMessageMeta[] = [
      {
        generationId: "g10",
        rootGenerationId: "g10",
        threadId: "t1",
        agentId: "agent-chief",
        agentHandle: "chief",
        agentName: "Chief",
        prompt: "First question",
        replyText: "First answer",
        status: "delivered",
        error: null,
        hop: 0,
        parentGenerationId: null,
        toolCalls: [],
        planSteps: ["Done"],
        createdAtMs: 1000,
        settledAtMs: 2000,
      },
      {
        generationId: "g11",
        rootGenerationId: "g11",
        threadId: "t1",
        agentId: "agent-builder",
        agentHandle: "builder",
        agentName: "Builder",
        prompt: "Second in-flight question",
        replyText: null,
        status: "running",
        error: null,
        hop: 0,
        parentGenerationId: null,
        toolCalls: [],
        planSteps: [],
        createdAtMs: 3000,
        settledAtMs: null,
      },
    ];

    let s = reduceThreadStream(createEmptyThreadState(), {
      type: "HYDRATE",
      threadId: "t1",
      contextMessages: [
        { role: "human", text: "First question" },
        { role: "ai", text: "First answer" },
      ],
      generations,
    });

    // Both completed turn g10 AND pending human prompt + running AI bubble for g11 exist.
    expect(s.messages).toHaveLength(4);
    expect(s.messages[2].role).toBe("human");
    expect(s.messages[2].text).toBe("Second in-flight question");
    expect(s.messages[3].role).toBe("ai");
    expect(s.messages[3].status).toBe("running");

    const replay = [
      {
        event: "reply",
        id: "1700000100000-0",
        data: JSON.stringify({ generationId: "g10", outcome: "delivered", replyText: "First answer" }),
      },
      {
        event: "plan",
        id: "1700000101000-0",
        data: JSON.stringify({ generationId: "g11", attemptId: "a1", iteration: 1, text: "Working" }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "g11", text: "Partial..." }),
      },
      {
        event: "reply",
        id: "1700000102000-0",
        data: JSON.stringify({
          generationId: "g11",
          outcome: "delivered",
          replyText: "Complete g11 answer",
        }),
      },
    ];
    for (const frame of replay) {
      s = reduceThreadStream(s, { type: "SSE_FRAME", frame });
    }

    assertInvariants(s);
    expect(s.messages).toHaveLength(4);
    expect(s.stats.durableDuplicatesIgnored).toBe(1);
    expect(s.messages[1].text).toBe("First answer");
    expect(s.messages[3].text).toBe("Complete g11 answer");
    expect(s.messages[3].status).toBe("delivered");
  });

  it("4. deterministic failure and duplicate replay", () => {
    let s = createEmptyThreadState();
    s = reduceThreadStream(s, {
      type: "OPTIMISTIC_USER_SEND",
      generationId: "g-fail",
      threadId: "t1",
      text: "Break please",
    });

    const failFrame = {
      event: "reply",
      id: "1700000200000-0",
      data: JSON.stringify({
        generationId: "g-fail",
        outcome: "failed-deterministic",
        error: "provider timeout",
      }),
    };
    s = reduceThreadStream(s, { type: "SSE_FRAME", frame: failFrame });
    s = reduceThreadStream(s, { type: "SSE_FRAME", frame: failFrame });

    assertInvariants(s);
    expect(s.messages[1].status).toBe("failed");
    expect(s.messages[1].error).toBe("provider timeout");
    expect(s.stats.durableDuplicatesIgnored).toBe(1);
  });

  it("5. interleaved concurrent generations have zero cross-talk", () => {
    let s = createEmptyThreadState();
    const frames = [
      {
        event: "plan",
        id: "1700000300000-0",
        data: JSON.stringify({ generationId: "ga", attemptId: "a1", iteration: 1, text: "A1" }),
      },
      {
        event: "plan",
        id: "1700000300001-0",
        data: JSON.stringify({ generationId: "gb", attemptId: "b1", iteration: 1, text: "B1" }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "ga", text: "Hello " }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "gb", text: "World " }),
      },
      {
        event: "delta",
        id: null,
        data: JSON.stringify({ generationId: "ga", text: "A" }),
      },
      {
        event: "reply",
        id: "1700000300002-0",
        data: JSON.stringify({ generationId: "gb", outcome: "delivered", replyText: "World B" }),
      },
      {
        event: "reply",
        id: "1700000300003-0",
        data: JSON.stringify({ generationId: "ga", outcome: "delivered", replyText: "Hello A" }),
      },
    ];
    for (const frame of frames) {
      s = reduceThreadStream(s, { type: "SSE_FRAME", frame });
    }

    assertInvariants(s);
    const ga = s.messages.find((m) => m.generationId === "ga");
    const gb = s.messages.find((m) => m.generationId === "gb");
    expect(ga?.text).toBe("Hello A");
    expect(gb?.text).toBe("World B");
    expect(ga?.status).toBe("delivered");
    expect(gb?.status).toBe("delivered");
  });
});
