import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  AgentPromptConflictError,
  isAgentPromptConflictError,
  workspaceApi,
} from "../api/client";
import { clearTokens, setTokensFromResponse } from "../auth/tokenStore";
import type { AgentPromptResponse, AgentRecord } from "../types/api";
import {
  AgentPromptTab,
  DEFAULT_AGENT_PROMPT_MAX_BYTES,
  InitialPromptDisclosure,
  MAX_PROMPT_GUIDANCE_BYTES,
  PromptByteMeter,
  PromptConflictBanner,
  PromptGenerationCard,
  PromptResetFooter,
  PromptStatusBanner,
  UnsavedChangesBar,
  canSavePrompt,
  emptyUninitializedPrompt,
  formatByteCount,
  getPromptBannerDescriptor,
  reconcilePromptRefresh,
  utf8ByteLength,
} from "./AgentPromptSection";
import { AgentFormModal } from "./Modals";

const sampleAgent: AgentRecord = {
  agentId: "bot-1",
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

function makePrompt(overrides: Partial<AgentPromptResponse> = {}): AgentPromptResponse {
  return {
    agentId: "bot-1",
    status: "set",
    body: "Verify claims against primary sources.",
    origin: "user",
    revision: 3,
    updatedAtMs: 1_700_000_000_000,
    maxBytes: DEFAULT_AGENT_PROMPT_MAX_BYTES,
    ...overrides,
  };
}

describe("AgentPromptSection helpers and UI", () => {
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

  it("renders two-step Clear prompt footer confirmation with pastel rose tokens", () => {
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
    expect(idleHtml).toContain("Clear prompt");
    expect(idleHtml).not.toContain("Reset &amp; regenerate");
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
    expect(confirmHtml).toContain("Clear prompt to empty?");
    expect(confirmHtml).toContain("Cancel");
    expect(confirmHtml).toContain("Confirm clear");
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

  it("renders AgentPromptTab loading, error+retry, and editable states cleanly", () => {
    const loadingHtml = renderToStaticMarkup(
      <AgentPromptTab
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
      <AgentPromptTab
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
      <AgentPromptTab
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
    expect(readyHtml).toContain('id="agent-prompt-textarea"');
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
    expect(collapsed).not.toContain('id="agent-initial-prompt"');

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
    expect(expanded).toContain('id="agent-initial-prompt"');
    expect(expanded).toContain("19 B");
    expect(expanded).toContain("~3,000 tokens");
  });

  it("AgentFormModal renders two tabs on edit, collapsed manual prompt on create, and keeps Teammate copy", () => {
    const createHtml = renderToStaticMarkup(
      <AgentFormModal
        agent={null}
        existingAgents={[sampleAgent]}
        me={null}
        onSave={vi.fn()}
        onClose={vi.fn()}
      />,
    );
    expect(createHtml).toContain("New teammate");
    expect(createHtml).toContain("Write initial prompt manually");
    expect(createHtml).not.toContain('id="agent-initial-prompt"');
    expect(createHtml).not.toMatch(/New agent|Create agent|Edit agent/i);

    const editHtml = renderToStaticMarkup(
      <AgentFormModal
        agent={sampleAgent}
        existingAgents={[sampleAgent]}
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

  it("treats a missing prompt as an editable empty uninitialized prompt", () => {
    const empty = emptyUninitializedPrompt("bot-1");
    expect(empty).toEqual({
      agentId: "bot-1",
      status: "uninitialized",
      body: "",
      origin: null,
      revision: 0,
      updatedAtMs: 0,
      maxBytes: DEFAULT_AGENT_PROMPT_MAX_BYTES,
    });

    const html = renderToStaticMarkup(
      <AgentPromptTab
        role="Research"
        prompt={empty}
        draft={empty.body}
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
    expect(html).toContain("Pending first-chat setup");
    expect(html).toContain('id="agent-prompt-textarea"');
    expect(html).not.toContain('role="alert"');

    expect(
      canSavePrompt({ prompt: empty, draft: "", busy: false, loading: false }),
    ).toBe(true);
    expect(
      canSavePrompt({ prompt: empty, draft: "Be concise.", busy: false, loading: false }),
    ).toBe(true);
  });

  it("AgentPromptSection contains zero raw hex colors and zero dark mode classes", () => {
    const source = readFileSync(
      resolve(process.cwd(), "src/components/AgentPromptSection.tsx"),
      "utf8",
    );
    expect(source).not.toMatch(/#[0-9a-fA-F]{3,8}\b/);
    expect(source).not.toMatch(/dark:/i);
  });
});

describe("Background prompt generation and steering", () => {
  afterEach(() => {
    clearTokens();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("renders idle generation card with Generate/Regenerate labels, guidance limit, and dirty note", () => {
    const uninit = makePrompt({
      status: "uninitialized",
      body: "",
      origin: null,
      revision: 0,
      updatedAtMs: 0,
    });
    const uninitHtml = renderToStaticMarkup(
      <PromptGenerationCard
        prompt={uninit}
        dirty={false}
        guidance=""
        steeringNotice={null}
        busy={false}
        loading={false}
        generating={false}
        steeringBusy={false}
        onGuidanceChange={vi.fn()}
        onGenerate={vi.fn()}
        onSteer={vi.fn()}
      />,
    );
    expect(uninitHtml).toContain("Update or regenerate with guidance");
    expect(uninitHtml).toContain("Generate prompt");
    expect(uninitHtml).toContain(
      "Optional steering — e.g. shorter replies, focus on Rust safety, warmer tone…",
    );

    const setDirtyHtml = renderToStaticMarkup(
      <PromptGenerationCard
        prompt={makePrompt({ status: "set", revision: 4 })}
        dirty
        guidance={"x".repeat(MAX_PROMPT_GUIDANCE_BYTES + 1)}
        steeringNotice={null}
        busy={false}
        loading={false}
        generating={false}
        steeringBusy={false}
        onGuidanceChange={vi.fn()}
        onGenerate={vi.fn()}
        onSteer={vi.fn()}
      />,
    );
    expect(setDirtyHtml).toContain("Regenerate prompt");
    expect(setDirtyHtml).toContain("Uses your saved prompt (rev 4)");
    expect(setDirtyHtml).toContain("over limit");
    expect(setDirtyHtml).toContain("disabled=\"\"");
  });

  it("renders sky drafting banner with guidance preview and steering mode card while pendingGeneration is set", () => {
    const pending = makePrompt({
      pendingGeneration: {
        generationId: "gen-sys-1",
        startedAtMs: 1_700_000_001_000,
        guidance: "Shorter replies, warmer tone",
      },
    });
    const descriptor = getPromptBannerDescriptor(pending);
    expect(descriptor.tone).toBe("sky");
    expect(descriptor.label).toBe("Drafting prompt in background…");
    expect(descriptor.detail).toContain("system session");
    expect(descriptor.detail).toContain("Shorter replies, warmer tone");

    const tabHtml = renderToStaticMarkup(
      <AgentPromptTab
        role="Research"
        prompt={pending}
        draft={pending.body}
        loading={false}
        error={null}
        notice={null}
        conflict={null}
        unsavedPending={false}
        busy={false}
        guidance="Keep bullets crisp"
        steeringNotice="Steering sent"
        onDraftChange={vi.fn()}
        onRetryLoad={vi.fn()}
        onDismissError={vi.fn()}
        onLoadLatest={vi.fn()}
        onKeepDraft={vi.fn()}
        onKeepEditing={vi.fn()}
        onDiscard={vi.fn()}
      />,
    );
    expect(tabHtml).toContain("Drafting prompt in background…");
    expect(tabHtml).toContain("var(--pastel-sky)");
    expect(tabHtml).toContain("var(--pastel-sky-border)");
    expect(tabHtml).toContain("var(--pastel-sky-ink)");
    expect(tabHtml).toContain("Shorter replies, warmer tone");
    expect(tabHtml).toContain("Steer this draft");
    expect(tabHtml).toContain("Send steering");
    expect(tabHtml).toContain("Steering sent");
    expect(tabHtml).toContain("var(--pastel-mint)");
  });

  it("renders lastGenerationError in rose pastel when not actively generating", () => {
    const failedPrompt = makePrompt({
      pendingGeneration: null,
      lastGenerationError: "Model timed out while drafting prompt.",
    });
    const html = renderToStaticMarkup(
      <AgentPromptTab
        role="Research"
        prompt={failedPrompt}
        draft={failedPrompt.body}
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
    expect(html).toContain('data-testid="prompt-generation-error"');
    expect(html).toContain("Model timed out while drafting prompt.");
    expect(html).toContain("var(--pastel-rose)");
    expect(html).toContain("Regenerate prompt");

    const stillGeneratingHtml = renderToStaticMarkup(
      <AgentPromptTab
        role="Research"
        prompt={{
          ...failedPrompt,
          pendingGeneration: { generationId: "gen-2", startedAtMs: 1_700_000_002_000 },
        }}
        draft={failedPrompt.body}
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
    expect(stillGeneratingHtml).not.toContain('data-testid="prompt-generation-error"');
  });

  it("reconciles background refresh cleanly for untouched drafts and raises conflict for dirty drafts", () => {
    const prev = makePrompt({
      body: "Original prompt",
      revision: 2,
      pendingGeneration: { generationId: "gen-sys-9", startedAtMs: 100 },
    });
    const latest = makePrompt({
      body: "Newly drafted prompt",
      origin: "agent",
      revision: 3,
      pendingGeneration: null,
    });

    const cleanResult = reconcilePromptRefresh(prev, "Original prompt", latest);
    expect(cleanResult.prompt).toEqual(latest);
    expect(cleanResult.draft).toBe("Newly drafted prompt");
    expect(cleanResult.conflict).toBeNull();
    expect(cleanResult.notice).toBe("Prompt updated in background");
    expect(cleanResult.clearSteeringNotice).toBe(true);

    const dirtyResult = reconcilePromptRefresh(prev, "My unsaved draft", latest);
    expect(dirtyResult.prompt).toEqual(prev);
    expect(dirtyResult.draft).toBe("My unsaved draft");
    expect(dirtyResult.conflict).toEqual(latest);
    expect(dirtyResult.notice).toBeNull();
    expect(dirtyResult.clearSteeringNotice).toBe(true);

    const sameRevError = makePrompt({
      body: "Original prompt",
      revision: 2,
      pendingGeneration: null,
      lastGenerationError: "Generation failed",
    });
    const dirtySameRev = reconcilePromptRefresh(prev, "My unsaved draft", sameRevError);
    expect(dirtySameRev.prompt).toEqual(sameRevError);
    expect(dirtySameRev.draft).toBe("My unsaved draft");
    expect(dirtySameRev.conflict).toBeNull();
    expect(dirtySameRev.clearSteeringNotice).toBe(true);
  });

  it("sends generateAgentPrompt and surfaces 409 conflict code via AgentPromptConflictError", async () => {
    const futureExp = Math.floor(Date.now() / 1000) + 3600;
    const makeJwt = () =>
      `e30.${btoa(JSON.stringify({ exp: futureExp }))}.sig`;
    setTokensFromResponse({
      access_token: makeJwt(),
      id_token: makeJwt(),
      refresh_token: "refresh-token",
      expires_in: 3600,
    });

    const pending = makePrompt({
      revision: 3,
      pendingGeneration: {
        generationId: "gen-bg-1",
        startedAtMs: 1_700_000_010_000,
        guidance: "Concise",
      },
    });
    const fetchMock = vi.fn().mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          prompt: pending,
          generationId: "gen-bg-1",
          outletId: "system",
          duplicate: false,
        }),
        { status: 202, headers: { "Content-Type": "application/json" } },
      ),
    );
    vi.stubGlobal("fetch", fetchMock);

    const res = await workspaceApi.generateAgentPrompt("bot-1", {
      expectedRevision: 3,
      guidance: "Concise",
    });
    expect(res.generationId).toBe("gen-bg-1");
    expect(res.prompt.pendingGeneration?.generationId).toBe("gen-bg-1");
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/workspace/agents/bot-1/prompt/generate",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ expectedRevision: 3, guidance: "Concise" }),
      }),
    );

    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          error: "A prompt update is already running.",
          code: "generation_in_progress",
          current: pending,
        }),
        { status: 409, headers: { "Content-Type": "application/json" } },
      ),
    );

    await expect(
      workspaceApi.generateAgentPrompt("bot-1", { expectedRevision: 3 }),
    ).rejects.toSatisfy((err: unknown) => {
      return (
        isAgentPromptConflictError(err) &&
        err instanceof AgentPromptConflictError &&
        err.code === "generation_in_progress" &&
        err.current.pendingGeneration?.generationId === "gen-bg-1"
      );
    });

    fetchMock.mockResolvedValueOnce(
      new Response(JSON.stringify({ accepted: true, generationId: "gen-bg-1" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    const steerRes = await workspaceApi.steerGeneration("gen-bg-1", "Keep it brief");
    expect(steerRes).toEqual({ accepted: true, generationId: "gen-bg-1" });
    expect(fetchMock).toHaveBeenLastCalledWith(
      "/v1/workspace/generations/gen-bg-1/steer",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ text: "Keep it brief" }),
      }),
    );
  });
});
