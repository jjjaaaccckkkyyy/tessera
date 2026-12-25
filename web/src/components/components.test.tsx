import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import type { AgentRecord, ThreadRecord } from "../types/api";
import { deriveAgentHandle } from "../utils/format";
import { ActivityDrawer } from "./ActivityDrawer";
import { AuthScreen } from "./AuthScreen";
import { AgentAvatar } from "./AgentAvatar";
import { ErrorBanner } from "./ErrorBanner";
import { MessageBubble } from "./MessageBubble";
import { AgentFormModal } from "./Modals";
import { ShortcutsModal } from "./ShortcutsModal";
import { ThreadView } from "./ThreadView";

describe("web UI components", () => {
  it("ErrorBanner renders alert message with optional retry and dismiss controls", () => {
    const html = renderToStaticMarkup(
      <ErrorBanner
        message="Stream disconnected"
        onRetry={vi.fn()}
        onDismiss={vi.fn()}
      />,
    );
    expect(html).toContain('role="alert"');
    expect(html).toContain("Stream disconnected");
    expect(html).toContain("Retry");
    expect(html).toContain('aria-label="Dismiss error"');

    const minimal = renderToStaticMarkup(<ErrorBanner message="Read only error" />);
    expect(minimal).toContain("Read only error");
    expect(minimal).not.toContain("Retry");
    expect(minimal).not.toContain("Dismiss error");
  });

  it("AgentAvatar renders initials and optional running indicator", () => {
    const idle = renderToStaticMarkup(<AgentAvatar name="Chief of Staff" color="#123456" />);
    expect(idle).toContain("CO");
    expect(idle).not.toContain("var(--status-live)");

    const running = renderToStaticMarkup(
      <AgentAvatar name="Researcher" color="#654321" running />,
    );
    expect(running).toContain("var(--status-live)");
  });

  it("MessageBubble escapes unsafe HTML while rendering markdown code and mentions", () => {
    const html = renderToStaticMarkup(
      <MessageBubble
        bubble={{
          key: "b-1",
          role: "human",
          generationId: "gen-1",
          rootGenerationId: "gen-1",
          parentGenerationId: null,
          threadId: "t-1",
          agentId: null,
          agentHandle: null,
          agentName: null,
          text: "Hi @chief, check `status` and <script>alert(1)</script>",
          status: "delivered",
          hop: 0,
          planLines: [],
          reasoning: "",
          tools: [],
          toolReport: [],
          error: null,
          lastEventId: null,
          createdAtMs: 1_700_000_000_000,
          settledAtMs: 1_700_000_001_000,
          source: "history",
        }}
      />,
    );
    expect(html).toContain("@chief");
    expect(html).toContain("status");
    expect(html).not.toContain("<script>");
    expect(html).toContain("&lt;script&gt;alert(1)&lt;/script&gt;");
  });

  it("ShortcutsModal renders nothing when closed and dialog rows when open", () => {
    expect(renderToStaticMarkup(<ShortcutsModal open={false} onClose={vi.fn()} />)).toBe("");

    const openHtml = renderToStaticMarkup(<ShortcutsModal open onClose={vi.fn()} />);
    expect(openHtml).toContain('role="dialog"');
    expect(openHtml).toContain("Open command palette");
    expect(openHtml).toContain("Toggle Activity drawer");
  });

  it("AuthScreen renders initial error alert, email sign-in controls, and no dark mode toggle", () => {
    const html = renderToStaticMarkup(<AuthScreen initialError="Session expired" />);
    expect(html).toContain('role="alert"');
    expect(html).toContain("Session expired");
    expect(html).toContain("email");
    expect(html).not.toMatch(/dark mode|Switch to dark/i);
  });

  it("ActivityDrawer shows empty task state when open and hides when closed", () => {
    expect(
      renderToStaticMarkup(
        <ActivityDrawer
          open={false}
          onClose={vi.fn()}
          tasks={[]}
          focusedBubble={null}
          sseState="live"
          lastEventId="0-0"
          reconnectCount={0}
          effectiveExpSecs={null}
          durableDuplicatesIgnored={0}
          ephemeralAfterTerminalIgnored={0}
        />,
      ),
    ).toBe("");

    const openHtml = renderToStaticMarkup(
      <ActivityDrawer
        open
        onClose={vi.fn()}
        tasks={[]}
        focusedBubble={null}
        sseState="live"
        lastEventId="1700000000000-0"
        reconnectCount={1}
        effectiveExpSecs={null}
        durableDuplicatesIgnored={2}
        ephemeralAfterTerminalIgnored={0}
      />,
    );
    expect(openHtml).toContain("No background tasks running.");
    expect(openHtml).toContain("Activity");
  });

  it("deriveAgentHandle slugifies, falls back for non-ASCII, respects max length, and disambiguates", () => {
    expect(deriveAgentHandle("Systems Builder")).toBe("systems-builder");
    expect(deriveAgentHandle("  @My Cool!! Bot_v2  ")).toBe("my-cool-bot-v2");
    expect(deriveAgentHandle("🤖 日本語")).toBe("teammate");
    expect(deriveAgentHandle("Everyone")).toBe("everyone-2");
    expect(deriveAgentHandle("Systems Builder", ["@Systems-Builder"])).toBe("systems-builder-2");
    expect(
      deriveAgentHandle("Systems Builder", ["systems-builder", "systems-builder-2"]),
    ).toBe("systems-builder-3");

    const long = "a".repeat(40);
    const first = deriveAgentHandle(long);
    const second = deriveAgentHandle(long, [first]);
    expect(first).toHaveLength(32);
    expect(second).toHaveLength(32);
    expect(second.endsWith("-2")).toBe(true);
  });

  it("AgentFormModal hides handle and instructions on create, previews auto-derived handle, and preserves Teammate copy", () => {
    const existing: AgentRecord = {
      agentId: "agent-1",
      handle: "researcher",
      name: "Research Analyst",
      role: "Evidence & Synthesis",
      service: null,
      model: null,
      effort: null,
      avatarColor: "#2FB085",
      createdAtMs: 1,
      updatedAtMs: 1,
    };

    const createHtml = renderToStaticMarkup(
      <AgentFormModal
        agent={null}
        existingAgents={[existing]}
        me={null}
        onSave={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    expect(createHtml).toContain("New teammate");
    expect(createHtml).toContain("Create teammate");
    expect(createHtml).toContain('data-testid="derived-handle-preview"');
    expect(createHtml).toContain("Auto-derived from name");
    expect(createHtml).not.toContain('id="agent-handle"');
    expect(createHtml).not.toContain('id="agent-instructions"');

    const editHtml = renderToStaticMarkup(
      <AgentFormModal
        agent={existing}
        existingAgents={[existing]}
        me={null}
        onSave={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    expect(editHtml).toContain("Edit Research Analyst");
    expect(editHtml).toContain('id="agent-handle"');
    expect(editHtml).not.toContain('id="agent-instructions"');
  });

  it("ThreadView empty direct chat displays primaryAgent.role beneath greeting", () => {
    const agent: AgentRecord = {
      agentId: "agent-1",
      handle: "researcher",
      name: "Research Analyst",
      role: "Evidence & Synthesis",
      service: null,
      model: null,
      effort: null,
      avatarColor: "#2FB085",
      createdAtMs: 1,
      updatedAtMs: 1,
    };
    const thread: ThreadRecord = {
      threadId: "t-1",
      title: "Research Analyst",
      kind: "direct",
      participantAgentIds: [agent.agentId],
      maxHandoffHops: 3,
      createdAtMs: 1,
      updatedAtMs: 1,
      lastMessageAtMs: null,
      lastPreview: null,
    };

    const html = renderToStaticMarkup(
      <ThreadView
        me={null}
        thread={thread}
        agents={[agent]}
        bubbles={[]}
        loading={false}
        error={null}
        draft=""
        runningGenerations={[]}
        selectedGenerationId={null}
        activityOpen={false}
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        onSteer={vi.fn()}
        onSelectBubble={vi.fn()}
        onOpenMobileSidebar={vi.fn()}
        onToggleActivity={vi.fn()}
        onRetryLoad={vi.fn()}
        onDismissError={vi.fn()}
        onSeedAgents={vi.fn()}
        onNewAgent={vi.fn()}
        hasAnyAgents
      />,
    );
    expect(html).toContain("Research Analyst");
    expect(html).toContain("Evidence &amp; Synthesis");
  });
});
