import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import type { AgentPromptResponse, BotRecord } from "../types/api";
import {
  BotPromptTab,
  DEFAULT_AGENT_PROMPT_MAX_BYTES,
  InitialPromptDisclosure,
  PromptByteMeter,
  PromptConflictBanner,
  PromptResetFooter,
  PromptStatusBanner,
  UnsavedChangesBar,
  canSavePrompt,
  formatByteCount,
  getPromptBannerDescriptor,
  utf8ByteLength,
} from "./BotPromptSection";
import { BotFormModal } from "./Modals";

const sampleBot: BotRecord = {
  botId: "bot-1",
  handle: "researcher",
  name: "Research Analyst",
  role: "Evidence & Synthesis",
  service: null,
  model: null,
  effort: null,
  skills: [],
  avatarColor: "#2FB085",
  createdAtMs: 1,
  updatedAtMs: 1,
};

function makePrompt(overrides: Partial<AgentPromptResponse> = {}): AgentPromptResponse {
  return {
    botId: "bot-1",
    status: "set",
    body: "Verify claims against primary sources.",
    origin: "user",
    revision: 3,
    updatedAtMs: 1_700_000_000_000,
    maxBytes: DEFAULT_AGENT_PROMPT_MAX_BYTES,
    ...overrides,
  };
}

describe("BotPromptSection helpers and UI", () => {
  it("counts UTF-8 bytes accurately including multi-byte characters", () => {
    expect(utf8ByteLength("abc")).toBe(3);
    expect(utf8ByteLength("é")).toBe(2);
    expect(utf8ByteLength("日本語")).toBe(9);
    expect(utf8ByteLength("🤖")).toBe(4);
    expect(formatByteCount(512)).toBe("512 B");
    expect(formatByteCount(16384)).toBe("16.0 KiB");
  });

  it("maps prompt status and origin to exact status banner descriptors", () => {
    const uninit = getPromptBannerDescriptor(
      makePrompt({ status: "uninitialized", body: "", origin: null, revision: 0, updatedAtMs: 0 }),
      "Evidence & Synthesis",
    );
    expect(uninit.label).toBe("Pending first-chat setup");
    expect(uninit.tone).toBe("butter");
    expect(uninit.detail).toContain("Evidence & Synthesis");

    const byTeammate = getPromptBannerDescriptor(
      makePrompt({ status: "set", origin: "agent", revision: 1 }),
    );
    expect(byTeammate.label).toBe("Written by teammate");
    expect(byTeammate.tone).toBe("mint");
    expect(byTeammate.detail).toContain("rev 1");

    const byUser = getPromptBannerDescriptor(
      makePrompt({ status: "set", origin: "user", revision: 4 }),
    );
    expect(byUser.label).toBe("Edited by you");
    expect(byUser.tone).toBe("mint");
    expect(byUser.detail).toContain("rev 4");

    const blankByUser = getPromptBannerDescriptor(
      makePrompt({ status: "set", origin: "user", body: "", revision: 5 }),
    );
    expect(blankByUser.label).toBe("Edited by you");
    expect(blankByUser.tone).toBe("muted");
    expect(blankByUser.detail.toLowerCase()).toContain("auto-setup is off");
  });

  it("renders status banners with pastel design tokens", () => {
    const uninitHtml = renderToStaticMarkup(
      <PromptStatusBanner
        prompt={makePrompt({ status: "uninitialized", body: "", origin: null, revision: 0, updatedAtMs: 0 })}
        role="Code & Architecture"
      />,
    );
    expect(uninitHtml).toContain("Pending first-chat setup");
    expect(uninitHtml).toContain("var(--pastel-butter)");
    expect(uninitHtml).toContain("Code &amp; Architecture");

    const teammateHtml = renderToStaticMarkup(
      <PromptStatusBanner prompt={makePrompt({ origin: "agent", revision: 1 })} />,
    );
    expect(teammateHtml).toContain("Written by teammate");
    expect(teammateHtml).toContain("var(--pastel-mint)");

    const userHtml = renderToStaticMarkup(
      <PromptStatusBanner prompt={makePrompt({ origin: "user", revision: 2 })} />,
    );
    expect(userHtml).toContain("Edited by you");
    expect(userHtml).toContain("var(--pastel-mint)");

    const blankHtml = renderToStaticMarkup(
      <PromptStatusBanner prompt={makePrompt({ origin: "user", body: "", revision: 5 })} />,
    );
    expect(blankHtml).toContain("Edited by you");
    expect(blankHtml).toContain("auto-setup is off");
    expect(blankHtml).toContain("var(--bg-surface)");
  });

  it("renders UTF-8 byte counter and ~3,000-token guidance meter and highlights overflow", () => {
    const normal = renderToStaticMarkup(<PromptByteMeter bytes={1024} maxBytes={16384} />);
    expect(normal).toContain("1.0 KiB");
    expect(normal).toContain("16.0 KiB");
    expect(normal).toContain("~3,000 tokens");
    expect(normal).not.toContain("var(--status-error)");

    const over = renderToStaticMarkup(<PromptByteMeter bytes={17000} maxBytes={16384} />);
    expect(over).toContain("var(--status-error)");
    expect(over).toContain("over limit");
  });

  it("renders inline 409 Conflict recovery banner with Load latest and Keep my draft actions", () => {
    const html = renderToStaticMarkup(
      <PromptConflictBanner
        conflict={makePrompt({ revision: 7, origin: "agent" })}
        busy={false}
        onLoadLatest={vi.fn()}
        onKeepDraft={vi.fn()}
      />,
    );
    expect(html).toContain('role="alert"');
    expect(html).toContain("rev 7");
    expect(html).toContain("Written by teammate");
    expect(html).toContain("Load latest");
    expect(html).toContain("Keep my draft");
  });

  it("renders unsaved-changes guard bar with Keep editing and Discard actions", () => {
    const html = renderToStaticMarkup(
      <UnsavedChangesBar onKeepEditing={vi.fn()} onDiscard={vi.fn()} />,
    );
    expect(html).toContain("Unsaved prompt changes");
    expect(html).toContain("Keep editing");
    expect(html).toContain("Discard");
  });

  it("renders two-step Reset & regenerate footer confirmation with pastel rose tokens", () => {
    const idleHtml = renderToStaticMarkup(
      <PromptResetFooter
        confirming={false}
        disabled={false}
        busy={false}
        onRequestReset={vi.fn()}
        onCancelReset={vi.fn()}
        onConfirmReset={vi.fn()}
      />,
    );
    expect(idleHtml).toContain("Reset &amp; regenerate");
    expect(idleHtml).toContain("var(--pastel-rose)");

    const confirmHtml = renderToStaticMarkup(
      <PromptResetFooter
        confirming
        disabled={false}
        busy={false}
        onRequestReset={vi.fn()}
        onCancelReset={vi.fn()}
        onConfirmReset={vi.fn()}
      />,
    );
    expect(confirmHtml).toContain("Cancel");
    expect(confirmHtml).toContain("Confirm reset");
    expect(confirmHtml).toContain("var(--pastel-rose)");
    expect(confirmHtml).toContain("var(--pastel-rose-border)");
    expect(confirmHtml).toContain("var(--pastel-rose-ink)");
  });

  it("allows saving a blank prompt while uninitialized and disables unchanged set prompts", () => {
    const uninitialized = makePrompt({
      status: "uninitialized",
      body: "",
      origin: null,
      revision: 0,
      updatedAtMs: 0,
    });
    expect(
      canSavePrompt({ prompt: uninitialized, draft: "", busy: false, loading: false }),
    ).toBe(true);
    expect(
      canSavePrompt({ prompt: uninitialized, draft: "", busy: true, loading: false }),
    ).toBe(false);
    expect(
      canSavePrompt({ prompt: uninitialized, draft: "", busy: false, loading: true }),
    ).toBe(false);

    const setPrompt = makePrompt({ status: "set", body: "Be concise.", origin: "user", revision: 1 });
    expect(
      canSavePrompt({ prompt: setPrompt, draft: "Be concise.", busy: false, loading: false }),
    ).toBe(false);
    expect(
      canSavePrompt({ prompt: setPrompt, draft: "Be direct.", busy: false, loading: false }),
    ).toBe(true);
    expect(
      canSavePrompt({
        prompt: setPrompt,
        draft: "a".repeat(DEFAULT_AGENT_PROMPT_MAX_BYTES + 1),
        busy: false,
        loading: false,
      }),
    ).toBe(false);
  });

  it("renders BotPromptTab loading, error+retry, and editable states cleanly", () => {
    const loadingHtml = renderToStaticMarkup(
      <BotPromptTab
        role="Research"
        prompt={null}
        draft=""
        loading
        error={null}
        notice={null}
        conflict={null}
        unsavedPending={false}
        busy={false}
        onDraftChange={vi.fn()}
        onRetryLoad={vi.fn()}
        onDismissError={vi.fn()}
        onLoadLatest={vi.fn()}
        onKeepDraft={vi.fn()}
        onKeepEditing={vi.fn()}
        onDiscard={vi.fn()}
      />,
    );
    expect(loadingHtml).toContain("Loading prompt");

    const errorHtml = renderToStaticMarkup(
      <BotPromptTab
        role="Research"
        prompt={null}
        draft=""
        loading={false}
        error="503 Service Unavailable"
        notice={null}
        conflict={null}
        unsavedPending={false}
        busy={false}
        onDraftChange={vi.fn()}
        onRetryLoad={vi.fn()}
        onDismissError={vi.fn()}
        onLoadLatest={vi.fn()}
        onKeepDraft={vi.fn()}
        onKeepEditing={vi.fn()}
        onDiscard={vi.fn()}
      />,
    );
    expect(errorHtml).toContain("503 Service Unavailable");
    expect(errorHtml).toContain("Retry");

    const readyHtml = renderToStaticMarkup(
      <BotPromptTab
        role="Research"
        prompt={makePrompt({ origin: "agent", revision: 2 })}
        draft={"a".repeat(16385)}
        loading={false}
        error={null}
        notice={null}
        conflict={null}
        unsavedPending={false}
        busy={false}
        onDraftChange={vi.fn()}
        onRetryLoad={vi.fn()}
        onDismissError={vi.fn()}
        onLoadLatest={vi.fn()}
        onKeepDraft={vi.fn()}
        onKeepEditing={vi.fn()}
        onDiscard={vi.fn()}
      />,
    );
    expect(readyHtml).toContain("Written by teammate");
    expect(readyHtml).toContain("over limit");
    expect(readyHtml).toContain('id="bot-prompt-textarea"');
  });

  it("renders collapsed initial prompt disclosure by default and expands with byte meter", () => {
    const collapsed = renderToStaticMarkup(
      <InitialPromptDisclosure
        open={false}
        value=""
        maxBytes={DEFAULT_AGENT_PROMPT_MAX_BYTES}
        role="Product Design"
        onToggle={vi.fn()}
        onChange={vi.fn()}
      />,
    );
    expect(collapsed).toContain("Write initial prompt manually");
    expect(collapsed).toContain("teammate");
    expect(collapsed).not.toContain('id="bot-initial-prompt"');

    const expanded = renderToStaticMarkup(
      <InitialPromptDisclosure
        open
        value="Lead with findings."
        maxBytes={DEFAULT_AGENT_PROMPT_MAX_BYTES}
        role="Product Design"
        onToggle={vi.fn()}
        onChange={vi.fn()}
      />,
    );
    expect(expanded).toContain('id="bot-initial-prompt"');
    expect(expanded).toContain("19 B");
    expect(expanded).toContain("~3,000 tokens");
  });

  it("BotFormModal renders two tabs on edit, collapsed manual prompt on create, and keeps Teammate copy", () => {
    const createHtml = renderToStaticMarkup(
      <BotFormModal
        bot={null}
        existingBots={[sampleBot]}
        me={null}
        onSave={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    expect(createHtml).toContain("New teammate");
    expect(createHtml).toContain("Write initial prompt manually");
    expect(createHtml).not.toContain('id="bot-initial-prompt"');
    expect(createHtml).not.toMatch(/New agent|Create agent|Edit agent/i);

    const editHtml = renderToStaticMarkup(
      <BotFormModal
        bot={sampleBot}
        existingBots={[sampleBot]}
        me={null}
        onSave={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    expect(editHtml).toContain("Edit Research Analyst");
    expect(editHtml).toContain('role="tablist"');
    expect(editHtml).toContain("Role &amp; details");
    expect(editHtml).toContain("Prompt");
    expect(editHtml).not.toMatch(/dark:|dark mode|New agent|Edit agent/i);
  });

  it("BotPromptSection contains zero raw hex colors and zero dark mode classes", () => {
    const source = readFileSync(
      resolve(process.cwd(), "src/components/BotPromptSection.tsx"),
      "utf8",
    );
    expect(source).not.toMatch(/#[0-9a-fA-F]{3,8}\b/);
    expect(source).not.toMatch(/dark:/i);
  });
});
