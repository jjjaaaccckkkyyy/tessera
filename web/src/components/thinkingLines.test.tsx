import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { ThreadBubble } from "../stream/reducer";
import { MessageBubble } from "./MessageBubble";
import { clampTickerIndex, deriveThinkingLines, nextTickerIndex } from "./thinkingLines";

function makeBubble(overrides: Partial<ThreadBubble> = {}): ThreadBubble {
  return {
    key: "ai:gen-1",
    role: "ai",
    generationId: "gen-1",
    rootGenerationId: "gen-1",
    parentGenerationId: null,
    threadId: "t-1",
    agentId: "bot-1",
    agentHandle: "researcher",
    agentName: "Research Analyst",
    text: "",
    status: "running",
    hop: 0,
    planSteps: [],
    reasoning: "",
    tools: [],
    toolReport: [],
    error: null,
    lastEventId: null,
    createdAtMs: 1_700_000_000_000,
    settledAtMs: null,
    source: "sse",
    ...overrides,
  };
}

describe("deriveThinkingLines", () => {
  it("deduplicates round-1 register_task with planSteps and keeps web_search query", () => {
    const bubble = makeBubble({
      tools: [
        {
          seq: 1,
          name: "register_task",
          status: "started",
          text: "register_task(Compare rust HTTP clients)",
          detail: "Compare rust HTTP clients",
        },
        {
          seq: 2,
          name: "web_search",
          status: "started",
          text: "web_search(reqwest vs hyper benchmarks)",
          detail: "reqwest vs hyper benchmarks",
        },
      ],
      planSteps: [
        {
          stepKey: "a1:1",
          iteration: 1,
          text: "Compare   rust HTTP clients",
          eventId: "1-0",
          emittedAt: "2026-12-25T00:00:00.000Z",
        },
      ],
    });

    expect(deriveThinkingLines(bubble)).toEqual([
      { id: "ai:gen-1-tool-1", kind: "plan", label: "Compare rust HTTP clients" },
      {
        id: "ai:gen-1-tool-2",
        kind: "search",
        label: "Searching the web: reqwest vs hyper benchmarks",
      },
    ]);
  });

  it("maps report_plan detail, drops blocked calls, and skips empty bookkeeping tools", () => {
    const bubble = makeBubble({
      tools: [
        {
          seq: 1,
          name: "web_search",
          status: "blocked",
          text: "web_search",
          detail: "should be ignored",
        },
        {
          seq: 2,
          name: "register_task",
          status: "started",
          text: "register_task",
          detail: null,
        },
        {
          seq: 3,
          name: "report_plan",
          status: "started",
          text: "report_plan",
          detail: "   ",
        },
        {
          seq: 4,
          name: "report_plan",
          status: "started",
          text: "report_plan(Drafting recommendation)",
          detail: "Drafting recommendation",
        },
        {
          seq: 5,
          name: "web_fetch",
          status: "started",
          text: "web_fetch(Reading benchmarks page)",
          detail: "Reading benchmarks page",
        },
      ],
      planSteps: [
        {
          stepKey: "a1:2",
          iteration: 2,
          text: "Drafting recommendation",
          eventId: "2-0",
          emittedAt: "2026-12-25T00:00:01.000Z",
        },
      ],
    });

    expect(deriveThinkingLines(bubble)).toEqual([
      { id: "ai:gen-1-tool-4", kind: "plan", label: "Drafting recommendation" },
      { id: "ai:gen-1-tool-5", kind: "fetch", label: "Reading benchmarks page" },
    ]);
  });

  it("falls back to durable planSteps after reconnect or reload", () => {
    const bubble = makeBubble({
      planSteps: [
        {
          stepKey: "meta:gen-1:1",
          iteration: 1,
          text: "Check release timeline",
          eventId: null,
          emittedAt: null,
        },
        {
          stepKey: "meta:gen-1:2",
          iteration: 2,
          text: "Searching the web: tessera release timeline",
          eventId: null,
          emittedAt: null,
        },
      ],
    });

    expect(deriveThinkingLines(bubble)).toEqual([
      { id: "ai:gen-1-plan-meta:gen-1:1", kind: "plan", label: "Check release timeline" },
      {
        id: "ai:gen-1-plan-meta:gen-1:2",
        kind: "search",
        label: "Searching the web: tessera release timeline",
      },
    ]);
  });
});

describe("ticker index helpers", () => {
  it("clamps indices into valid bounds", () => {
    expect(clampTickerIndex(0, 0)).toBe(0);
    expect(clampTickerIndex(3, 0)).toBe(0);
    expect(clampTickerIndex(-1, 3)).toBe(0);
    expect(clampTickerIndex(1, 3)).toBe(1);
    expect(clampTickerIndex(5, 3)).toBe(2);
    expect(clampTickerIndex(0, 1)).toBe(0);
  });

  it("advances and wraps across multiple items", () => {
    expect(nextTickerIndex(0, 0)).toBe(0);
    expect(nextTickerIndex(0, 1)).toBe(0);
    expect(nextTickerIndex(0, 3)).toBe(1);
    expect(nextTickerIndex(1, 3)).toBe(2);
    expect(nextTickerIndex(2, 3)).toBe(0);
    expect(nextTickerIndex(9, 3)).toBe(0);
  });
});

describe("MessageBubble plan ticker", () => {
  const tools = [
    {
      seq: 1,
      name: "register_task",
      status: "started",
      text: "register_task(Check weather forecast)",
      detail: "Check weather forecast",
    },
    {
      seq: 2,
      name: "web_search",
      status: "started",
      text: "web_search(Tokyo weather tomorrow)",
      detail: "Tokyo weather tomorrow",
    },
  ];

  it("renders the plan ticker outside the reply card before text streams", () => {
    const html = renderToStaticMarkup(<MessageBubble bubble={makeBubble({ tools })} />);
    expect(html).toContain('data-testid="plan-ticker"');
    expect(html).toContain("Searching the web: Tokyo weather tomorrow");
    expect(html).toContain("2/2");
    expect(html).toContain("2 steps");
    expect(html).not.toContain('data-testid="live-thinking-lines"');
    expect(html).not.toContain("rounded-[22px]");
    expect(html).not.toContain(">Thinking<");
  });

  it("clears the plan ticker once text streams, settles, or fails", () => {
    const streamingHtml = renderToStaticMarkup(
      <MessageBubble bubble={makeBubble({ tools, text: "Tomorrow looks sunny." })} />,
    );
    expect(streamingHtml).not.toContain('data-testid="plan-ticker"');
    expect(streamingHtml).toContain("2 steps");
    expect(streamingHtml).toContain("Tomorrow looks sunny.");

    const doneHtml = renderToStaticMarkup(
      <MessageBubble
        bubble={makeBubble({ tools, status: "delivered", text: "Tomorrow looks sunny." })}
      />,
    );
    expect(doneHtml).not.toContain('data-testid="plan-ticker"');
    expect(doneHtml).toContain("2 steps");

    const failedHtml = renderToStaticMarkup(
      <MessageBubble
        bubble={makeBubble({ tools, status: "failed", error: "Upstream timeout" })}
      />,
    );
    expect(failedHtml).not.toContain('data-testid="plan-ticker"');
    expect(failedHtml).toContain("Upstream timeout");
  });

  it("falls back to the Thinking bubble when running with no thinking lines", () => {
    const html = renderToStaticMarkup(<MessageBubble bubble={makeBubble()} />);
    expect(html).not.toContain('data-testid="plan-ticker"');
    expect(html).toContain("rounded-[22px]");
    expect(html).toContain("Thinking");
  });
});
