import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { ThreadBubble } from "../stream/reducer";
import { MessageBubble } from "./MessageBubble";
import {
  clampTickerIndex,
  deriveTickerLines,
  deriveToolLines,
  nextTickerIndex,
} from "./thinkingLines";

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
    planLines: [],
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

describe("deriveTickerLines", () => {
  it("projects ephemeral planLines and marks web search lines with search kind", () => {
    const bubble = makeBubble({
      planLines: [
        "Compare rust HTTP clients",
        "Compare   rust HTTP clients",
        "Searching the web: reqwest vs hyper benchmarks",
      ],
    });

    expect(deriveTickerLines(bubble)).toEqual([
      { id: "ai:gen-1-plan-0", kind: "plan", label: "Compare rust HTTP clients" },
      {
        id: "ai:gen-1-plan-2",
        kind: "search",
        label: "Searching the web: reqwest vs hyper benchmarks",
      },
    ]);
  });
});

describe("deriveToolLines", () => {
  it("maps substantive tool calls and drops blocked calls", () => {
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
          name: "web_search",
          status: "started",
          text: "web_search(reqwest vs hyper benchmarks)",
          detail: "reqwest vs hyper benchmarks",
        },
        {
          seq: 3,
          name: "web_fetch",
          status: "started",
          text: "web_fetch(Reading benchmarks page)",
          detail: "Reading benchmarks page",
        },
        {
          seq: 4,
          name: "mcp_notes_search",
          status: "started",
          text: "mcp_notes_search",
          detail: null,
        },
      ],
    });

    expect(deriveToolLines(bubble)).toEqual([
      {
        id: "ai:gen-1-tool-2",
        kind: "search",
        label: "Searching the web: reqwest vs hyper benchmarks",
      },
      { id: "ai:gen-1-tool-3", kind: "fetch", label: "Reading benchmarks page" },
      { id: "ai:gen-1-tool-4", kind: "tool", label: "Mcp notes search" },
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
  const planLines = [
    "Check weather forecast",
    "Searching the web: Tokyo weather tomorrow",
  ];
  const tools = [
    {
      seq: 1,
      name: "web_search",
      status: "started",
      text: "web_search(Tokyo weather tomorrow)",
      detail: "Tokyo weather tomorrow",
    },
  ];

  it("renders the plan ticker solely from ephemeral planLines outside the reply card before text streams", () => {
    const html = renderToStaticMarkup(<MessageBubble bubble={makeBubble({ planLines, tools })} />);
    expect(html).toContain('data-testid="plan-ticker"');
    expect(html).toContain("Searching the web: Tokyo weather tomorrow");
    expect(html).toContain("2/2");
    expect(html).toContain("1 tool");
    expect(html).not.toContain("rounded-[22px]");
    expect(html).not.toContain(">Thinking<");
  });

  it("does not render the plan ticker when only tool events exist without planLines", () => {
    const html = renderToStaticMarkup(<MessageBubble bubble={makeBubble({ tools })} />);
    expect(html).not.toContain('data-testid="plan-ticker"');
    expect(html).toContain("1 tool");
    expect(html).toContain("rounded-[22px]");
    expect(html).toContain("Thinking");
  });

  it("clears the plan ticker once text streams, settles, or fails", () => {
    const streamingHtml = renderToStaticMarkup(
      <MessageBubble bubble={makeBubble({ planLines, tools, text: "Tomorrow looks sunny." })} />,
    );
    expect(streamingHtml).not.toContain('data-testid="plan-ticker"');
    expect(streamingHtml).toContain("1 tool");
    expect(streamingHtml).toContain("Tomorrow looks sunny.");

    const doneHtml = renderToStaticMarkup(
      <MessageBubble
        bubble={makeBubble({ planLines, tools, status: "delivered", text: "Tomorrow looks sunny." })}
      />,
    );
    expect(doneHtml).not.toContain('data-testid="plan-ticker"');
    expect(doneHtml).toContain("1 tool");

    const failedHtml = renderToStaticMarkup(
      <MessageBubble
        bubble={makeBubble({ planLines, tools, status: "failed", error: "Upstream timeout" })}
      />,
    );
    expect(failedHtml).not.toContain('data-testid="plan-ticker"');
    expect(failedHtml).toContain("Upstream timeout");
  });

  it("falls back to the Thinking bubble when running with no plan lines", () => {
    const html = renderToStaticMarkup(<MessageBubble bubble={makeBubble()} />);
    expect(html).not.toContain('data-testid="plan-ticker"');
    expect(html).toContain("rounded-[22px]");
    expect(html).toContain("Thinking");
  });
});
