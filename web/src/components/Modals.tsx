import { useCallback, useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { ChevronDown, ChevronRight, Trash2, X } from "lucide-react";
import { ApiError, isAgentPromptConflictError, workspaceApi } from "../api/client";
import { listOAuthSessions, revokeOAuthSession } from "../auth/oauthFlow";
import type {
  ActiveRefreshFamily,
  AgentPromptResponse,
  AgentInput,
  AgentRecord,
  RouteService,
  RoutineInput,
  ThreadInput,
  ThreadRecord,
  WorkspaceMe,
} from "../types/api";
import { AGENT_COLOR_SWATCHES, deriveAgentHandle } from "../utils/format";
import { AgentAvatar } from "./AgentAvatar";
import {
  AgentPromptTab,
  DEFAULT_AGENT_PROMPT_MAX_BYTES,
  InitialPromptDisclosure,
  MAX_PROMPT_GUIDANCE_BYTES,
  PromptResetFooter,
  canSavePrompt,
  emptyUninitializedPrompt,
  reconcilePromptRefresh,
  utf8ByteLength,
} from "./AgentPromptSection";
import { ErrorBanner } from "./ErrorBanner";

function ModalShell({
  title,
  onClose,
  children,
  footer,
  maxWidth = "max-w-lg",
}: {
  title: string;
  onClose: () => void;
  children: ReactNode;
  footer?: ReactNode;
  maxWidth?: string;
}) {
  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center px-4 py-6"
      role="dialog"
      aria-modal="true"
      aria-label={title}
    >
      <button
        type="button"
        aria-label={`Close ${title}`}
        onClick={onClose}
        className="absolute inset-0"
        style={{ backgroundColor: "var(--backdrop)" }}
      />
      <div
        className={`relative z-10 flex max-h-[92dvh] w-full flex-col overflow-hidden rounded-[28px] border ${maxWidth}`}
        style={{
          backgroundColor: "var(--bg-elevated)",
          borderColor: "var(--border-hairline)",
          boxShadow: "var(--shadow-float)",
        }}
      >
        <div
          className="flex shrink-0 items-center justify-between border-b px-6 py-4"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <h2 className="font-display m-0 text-[19px] font-semibold">{title}</h2>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close"
            className="inline-flex h-9 w-9 items-center justify-center rounded-xl hover:bg-[var(--bg-hover)] sm:h-8 sm:w-8"
            style={{ color: "var(--text-secondary)" }}
          >
            <X className="h-4 w-4" />
          </button>
        </div>
        <div className="min-h-0 flex-1 overflow-y-auto px-6 py-4">{children}</div>
        {footer && (
          <div
            className="shrink-0 border-t px-6 py-3.5"
            style={{
              backgroundColor: "var(--bg-elevated)",
              borderColor: "var(--border-hairline)",
            }}
          >
            {footer}
          </div>
        )}
      </div>
    </div>
  );
}

const inputStyle = {
  backgroundColor: "var(--bg-canvas)",
  borderColor: "var(--border-strong)",
  color: "var(--text-primary)",
};

const labelClass = "mb-1.5 block text-[13px] font-bold";

export function AgentFormModal({
  agent,
  existingAgents = [],
  me,
  initialTab = "details",
  initialPromptDraft,
  initialPromptError = null,
  promptRefreshToken = 0,
  onSave,
  onDelete,
  onClose,
}: {
  agent: AgentRecord | null;
  existingAgents?: AgentRecord[];
  me: WorkspaceMe | null;
  initialTab?: "details" | "prompt";
  initialPromptDraft?: string;
  initialPromptError?: string | null;
  promptRefreshToken?: number;
  onSave: (
    input: AgentInput,
    agentId?: string,
    initialPrompt?: string,
  ) => Promise<boolean | void>;
  onDelete?: (agentId: string) => Promise<void>;
  onClose: () => void;
}) {
  const [activeTab, setActiveTab] = useState<"details" | "prompt">(agent ? initialTab : "details");
  const [handle, setHandle] = useState(agent?.handle ?? "");
  const [name, setName] = useState(agent?.name ?? "");
  const [role, setRole] = useState(agent?.role ?? "");
  const [service, setService] = useState<"" | RouteService>(agent?.service ?? "");
  const [model, setModel] = useState(agent?.model ?? "");
  const [effort, setEffort] = useState(agent?.effort ?? "");
  const [avatarColor, setAvatarColor] = useState(agent?.avatarColor ?? AGENT_COLOR_SWATCHES[0]);
  const [routingOpen, setRoutingOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [manualPromptOpen, setManualPromptOpen] = useState(false);
  const [initialPrompt, setInitialPrompt] = useState("");
  const initialPromptOverLimit =
    utf8ByteLength(initialPrompt) > DEFAULT_AGENT_PROMPT_MAX_BYTES;

  const [prompt, setPrompt] = useState<AgentPromptResponse | null>(null);
  const [promptDraft, setPromptDraft] = useState(initialPromptDraft ?? "");
  const [promptLoading, setPromptLoading] = useState(Boolean(agent));
  const [promptBusy, setPromptBusy] = useState(false);
  const [promptError, setPromptError] = useState<string | null>(initialPromptError);
  const [promptNotice, setPromptNotice] = useState<string | null>(null);
  const [promptConflict, setPromptConflict] = useState<AgentPromptResponse | null>(null);
  const [confirmReset, setConfirmReset] = useState(false);
  const [pendingAction, setPendingAction] = useState<"close" | "tab:details" | null>(null);
  const [guidanceDraft, setGuidanceDraft] = useState("");
  const [promptGenerating, setPromptGenerating] = useState(false);
  const [promptSteeringBusy, setPromptSteeringBusy] = useState(false);
  const [steeringNotice, setSteeringNotice] = useState<string | null>(null);
  const promptReqSeqRef = useRef(0);
  const preserveInitialDraftRef = useRef(initialPromptDraft !== undefined);
  const promptRef = useRef<AgentPromptResponse | null>(null);
  promptRef.current = prompt;
  const promptDraftRef = useRef(promptDraft);
  promptDraftRef.current = promptDraft;
  const prevRefreshTokenRef = useRef(promptRefreshToken);

  const promptDirty = agent !== null && prompt !== null && promptDraft !== prompt.body;
  const promptMaxBytes = prompt?.maxBytes || DEFAULT_AGENT_PROMPT_MAX_BYTES;
  const promptOverLimit = utf8ByteLength(promptDraft) > promptMaxBytes;
  const promptCanSave = canSavePrompt({
    prompt,
    draft: promptDraft,
    busy: promptBusy || promptGenerating,
    loading: promptLoading,
    maxBytes: promptMaxBytes,
  });

  const fetchPrompt = useCallback(
    async (opts?: { preserveDraft?: boolean }) => {
      if (!agent) return;
      const seq = ++promptReqSeqRef.current;
      setPromptLoading(true);
      if (!preserveInitialDraftRef.current) {
        setPromptError(null);
      }
      try {
        const fetched = await workspaceApi.getAgentPrompt(agent.agentId);
        if (seq !== promptReqSeqRef.current) return;
        setPrompt(fetched);
        if (opts?.preserveDraft || preserveInitialDraftRef.current) {
          preserveInitialDraftRef.current = false;
        } else {
          setPromptDraft(fetched.body);
          setPromptConflict(null);
        }
      } catch (err) {
        if (seq !== promptReqSeqRef.current) return;
        if (err instanceof ApiError && err.status === 404) {
          const empty = emptyUninitializedPrompt(agent.agentId);
          setPrompt(empty);
          if (opts?.preserveDraft || preserveInitialDraftRef.current) {
            preserveInitialDraftRef.current = false;
          } else {
            setPromptDraft(empty.body);
            setPromptConflict(null);
          }
          setPromptError(null);
          return;
        }
        setPromptError(err instanceof Error ? err.message : "Failed to load prompt.");
      } finally {
        if (seq === promptReqSeqRef.current) {
          setPromptLoading(false);
        }
      }
    },
    [agent],
  );

  const refreshPromptInBackground = useCallback(async () => {
    if (!agent) return;
    const seq = ++promptReqSeqRef.current;
    try {
      let latest: AgentPromptResponse;
      try {
        latest = await workspaceApi.getAgentPrompt(agent.agentId);
      } catch (err) {
        if (err instanceof ApiError && err.status === 404) {
          latest = emptyUninitializedPrompt(agent.agentId);
        } else {
          return;
        }
      }
      if (seq !== promptReqSeqRef.current) return;
      const prev = promptRef.current;
      if (!prev) {
        setPrompt(latest);
        if (preserveInitialDraftRef.current) {
          preserveInitialDraftRef.current = false;
        } else {
          setPromptDraft(latest.body);
          setPromptConflict(null);
        }
        return;
      }
      const next = reconcilePromptRefresh(prev, promptDraftRef.current, latest);
      setPrompt(next.prompt);
      setPromptDraft(next.draft);
      if (next.conflict) {
        setPromptConflict(next.conflict);
      } else if (next.draft === latest.body) {
        setPromptConflict(null);
      }
      if (next.notice) {
        setPromptNotice(next.notice);
      }
      if (next.clearSteeringNotice) {
        setSteeringNotice(null);
      }
    } catch {
      // silent background refresh failure
    }
  }, [agent]);

  useEffect(() => {
    if (!agent) return;
    void fetchPrompt({ preserveDraft: preserveInitialDraftRef.current });
    return () => {
      promptReqSeqRef.current += 1;
    };
  }, [agent, fetchPrompt]);

  useEffect(() => {
    if (!agent) return;
    if (promptRefreshToken === prevRefreshTokenRef.current) return;
    prevRefreshTokenRef.current = promptRefreshToken;
    void refreshPromptInBackground();
  }, [agent, promptRefreshToken, refreshPromptInBackground]);

  const hasPendingGeneration = Boolean(prompt?.pendingGeneration);
  useEffect(() => {
    if (!agent || !hasPendingGeneration) return;
    const id = setInterval(() => {
      void refreshPromptInBackground();
    }, 3000);
    return () => clearInterval(id);
  }, [agent, hasPendingGeneration, refreshPromptInBackground]);

  const requestClose = () => {
    if (promptDirty) {
      setActiveTab("prompt");
      setPendingAction("close");
      return;
    }
    onClose();
  };

  const selectTab = (next: "details" | "prompt") => {
    if (next === activeTab) return;
    if (activeTab === "prompt" && next === "details" && promptDirty) {
      setPendingAction("tab:details");
      return;
    }
    setPendingAction(null);
    setConfirmReset(false);
    setActiveTab(next);
    if (next === "prompt" && !promptDirty) {
      setPromptNotice(null);
      void fetchPrompt();
    }
  };

  const handleKeepEditing = () => {
    setPendingAction(null);
  };

  const handleDiscardChanges = () => {
    const action = pendingAction;
    setPendingAction(null);
    setConfirmReset(false);
    setPromptConflict(null);
    setPromptError(null);
    setPromptNotice(null);
    if (prompt) setPromptDraft(prompt.body);
    if (action === "close") {
      onClose();
    } else if (action === "tab:details") {
      setActiveTab("details");
    }
  };

  const handleSavePrompt = async () => {
    if (!agent || !prompt || promptOverLimit) return;
    setPromptError(null);
    setPromptNotice(null);
    setConfirmReset(false);
    setPromptBusy(true);
    try {
      const saved = await workspaceApi.updateAgentPrompt(agent.agentId, {
        body: promptDraft,
        expectedRevision: prompt.revision,
      });
      setPrompt(saved);
      setPromptDraft(saved.body);
      setPromptConflict(null);
      setPendingAction(null);
      setPromptNotice(
        saved.body.trim().length === 0
          ? `Saved blank prompt (rev ${saved.revision}). Auto-setup stays off.`
          : `Saved prompt (rev ${saved.revision}).`,
      );
    } catch (err) {
      if (isAgentPromptConflictError(err)) {
        setPromptConflict(err.current);
      } else {
        setPromptError(err instanceof Error ? err.message : "Failed to save prompt.");
      }
    } finally {
      setPromptBusy(false);
    }
  };

  const handleLoadLatestPrompt = () => {
    if (!promptConflict) return;
    setPrompt(promptConflict);
    setPromptDraft(promptConflict.body);
    const rev = promptConflict.revision;
    setPromptConflict(null);
    setPromptError(null);
    setPendingAction(null);
    setPromptNotice(`Loaded latest prompt (rev ${rev}).`);
  };

  const handleKeepMyDraft = () => {
    if (!promptConflict) return;
    setPrompt(promptConflict);
    const rev = promptConflict.revision;
    setPromptConflict(null);
    setPromptError(null);
    setPromptNotice(`Keeping your draft on top of rev ${rev}. Review and click Save prompt to overwrite.`);
  };

  const handleConfirmResetPrompt = async () => {
    if (!agent || !prompt) return;
    setPromptError(null);
    setPromptNotice(null);
    setPromptBusy(true);
    try {
      const reset = await workspaceApi.resetAgentPrompt(agent.agentId, {
        expectedRevision: prompt.revision,
      });
      setPrompt(reset);
      setPromptDraft(reset.body);
      setPromptConflict(null);
      setConfirmReset(false);
      setPendingAction(null);
      setSteeringNotice(null);
      setPromptNotice("Prompt cleared.");
    } catch (err) {
      setConfirmReset(false);
      if (isAgentPromptConflictError(err)) {
        setPromptConflict(err.current);
      } else {
        setPromptError(err instanceof Error ? err.message : "Failed to clear prompt.");
      }
    } finally {
      setPromptBusy(false);
    }
  };

  const handleGeneratePrompt = async () => {
    if (!agent || !prompt) return;
    if (utf8ByteLength(guidanceDraft) > MAX_PROMPT_GUIDANCE_BYTES) return;
    setPromptError(null);
    setPromptNotice(null);
    setSteeringNotice(null);
    setPromptGenerating(true);
    try {
      const trimmedGuidance = guidanceDraft.trim();
      const res = await workspaceApi.generateAgentPrompt(agent.agentId, {
        expectedRevision: prompt.revision,
        ...(trimmedGuidance ? { guidance: trimmedGuidance } : {}),
      });
      if (res.prompt.revision !== prompt.revision && promptDraftRef.current !== prompt.body) {
        setPromptConflict(res.prompt);
      } else {
        setPrompt(res.prompt);
        setPromptConflict(null);
      }
      setGuidanceDraft("");
    } catch (err) {
      if (isAgentPromptConflictError(err)) {
        if (err.code === "generation_in_progress" || err.current.revision === prompt.revision) {
          setPrompt(err.current);
          if (err.current.revision !== prompt.revision && promptDraftRef.current !== prompt.body) {
            setPromptConflict(err.current);
          }
        } else {
          setPromptConflict(err.current);
        }
      } else {
        setPromptError(err instanceof Error ? err.message : "Failed to start prompt generation.");
      }
    } finally {
      setPromptGenerating(false);
    }
  };

  const handleSteerPrompt = async () => {
    const pending = prompt?.pendingGeneration;
    if (!pending) return;
    const trimmed = guidanceDraft.trim();
    if (!trimmed || utf8ByteLength(guidanceDraft) > MAX_PROMPT_GUIDANCE_BYTES) return;
    setPromptError(null);
    setSteeringNotice(null);
    setPromptSteeringBusy(true);
    try {
      const res = await workspaceApi.steerGeneration(pending.generationId, trimmed);
      if (res.accepted) {
        setGuidanceDraft("");
        setSteeringNotice("Steering sent");
      } else {
        setSteeringNotice("Draft already finished — refreshing…");
        void refreshPromptInBackground();
      }
    } catch (err) {
      setPromptError(err instanceof Error ? err.message : "Failed to send steering.");
    } finally {
      setPromptSteeringBusy(false);
    }
  };

  const derivedHandle = agent
    ? agent.handle
    : deriveAgentHandle(
        name,
        existingAgents.map((b) => b.handle),
      );

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!agent && initialPromptOverLimit) {
      setError(`Initial prompt exceeds the ${DEFAULT_AGENT_PROMPT_MAX_BYTES} byte UTF-8 limit.`);
      return;
    }
    setError(null);
    setBusy(true);
    try {
      const payload: AgentInput = {
        ...(agent ? { handle: handle.trim().replace(/^@/, "") } : {}),
        name: name.trim(),
        role: role.trim(),
        service: service === "" ? null : service,
        model: model.trim() || null,
        effort: effort.trim() || null,
        avatarColor,
      };
      const maybeInitialPrompt =
        !agent && initialPrompt.trim().length > 0 ? initialPrompt : undefined;
      const shouldClose = await onSave(payload, agent?.agentId, maybeInitialPrompt);
      if (shouldClose !== false) {
        onClose();
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to save teammate.");
    } finally {
      setBusy(false);
    }
  };

  const handleDelete = async () => {
    if (!agent || !onDelete) return;
    setError(null);
    setBusy(true);
    try {
      await onDelete(agent.agentId);
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to delete teammate.");
    } finally {
      setBusy(false);
    }
  };

  const formId = "agent-form-modal";
  const isPromptTab = Boolean(agent) && activeTab === "prompt";

  return (
    <ModalShell
      title={agent ? `Edit ${agent.name}` : "New teammate"}
      onClose={requestClose}
      maxWidth="max-w-xl"
      footer={
        isPromptTab ? (
          <div className="flex flex-wrap items-center justify-between gap-2">
            <PromptResetFooter
              confirming={confirmReset}
              disabled={promptLoading || !prompt || prompt.status === "uninitialized"}
              busy={promptBusy || promptGenerating}
              onRequestReset={() => setConfirmReset(true)}
              onCancelReset={() => setConfirmReset(false)}
              onConfirmReset={() => void handleConfirmResetPrompt()}
            />
            {!confirmReset && (
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={requestClose}
                  className="pixar-btn rounded-full border px-4 py-2 text-[13px] font-bold"
                  style={{
                    borderColor: "var(--border-hairline)",
                    backgroundColor: "var(--bg-surface)",
                    color: "var(--text-secondary)",
                  }}
                >
                  Cancel
                </button>
                <button
                  type="button"
                  disabled={!promptCanSave}
                  onClick={() => void handleSavePrompt()}
                  className="pixar-btn pixar-primary rounded-full px-5 py-2 text-[13px] font-bold disabled:opacity-45"
                >
                  {promptBusy ? "Saving…" : "Save prompt"}
                </button>
              </div>
            )}
          </div>
        ) : (
          <div className="flex items-center justify-between gap-2">
            <div>
              {agent && onDelete && (
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void handleDelete()}
                  className="inline-flex items-center gap-1.5 rounded-full border px-3.5 py-2 text-[13px] font-bold transition-colors"
                  style={{
                    borderColor: "var(--pastel-rose-border)",
                    backgroundColor: "var(--pastel-rose)",
                    color: "var(--pastel-rose-ink)",
                  }}
                >
                  <Trash2 className="h-3.5 w-3.5" />
                  Delete
                </button>
              )}
            </div>
            <div className="flex items-center gap-2">
              <button
                type="button"
                onClick={requestClose}
                className="pixar-btn rounded-full border px-4 py-2 text-[13px] font-bold"
                style={{
                  borderColor: "var(--border-hairline)",
                  backgroundColor: "var(--bg-surface)",
                  color: "var(--text-secondary)",
                }}
              >
                Cancel
              </button>
              <button
                type="submit"
                form={formId}
                disabled={
                  busy ||
                  !name.trim() ||
                  (agent ? !handle.trim() : initialPromptOverLimit)
                }
                className="pixar-btn pixar-primary rounded-full px-5 py-2 text-[13px] font-bold disabled:opacity-45"
              >
                {busy ? "Saving…" : agent ? "Save changes" : "Create teammate"}
              </button>
            </div>
          </div>
        )
      }
    >
      {agent && (
        <div className="mb-4">
          <div
            role="tablist"
            aria-label="Teammate settings sections"
            className="inline-flex rounded-full border p-1"
            style={{
              backgroundColor: "var(--bg-surface)",
              borderColor: "var(--border-hairline)",
            }}
          >
            <button
              type="button"
              role="tab"
              aria-selected={activeTab === "details"}
              onClick={() => selectTab("details")}
              className="rounded-full px-4 py-1 text-[12.5px] font-bold transition-colors"
              style={
                activeTab === "details"
                  ? {
                      backgroundColor: "var(--bg-elevated)",
                      color: "var(--text-primary)",
                      boxShadow: "var(--shadow-card)",
                    }
                  : { color: "var(--text-secondary)" }
              }
            >
              Role &amp; details
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={activeTab === "prompt"}
              onClick={() => selectTab("prompt")}
              className="inline-flex items-center gap-2 rounded-full px-4 py-1 text-[12.5px] font-bold transition-colors"
              style={
                activeTab === "prompt"
                  ? {
                      backgroundColor: "var(--bg-elevated)",
                      color: "var(--text-primary)",
                      boxShadow: "var(--shadow-card)",
                    }
                  : { color: "var(--text-secondary)" }
              }
            >
              Prompt
              {prompt?.pendingGeneration ? (
                <span
                  aria-label="Drafting prompt in background"
                  className="h-2 w-2 rounded-full"
                  style={{ backgroundColor: "var(--accent)" }}
                />
              ) : (
                prompt?.status === "uninitialized" && (
                  <span
                    aria-label="Pending first-chat setup"
                    className="h-2 w-2 rounded-full"
                    style={{ backgroundColor: "var(--status-warn)" }}
                  />
                )
              )}
            </button>
          </div>
        </div>
      )}

      {isPromptTab ? (
        <AgentPromptTab
          role={role}
          prompt={prompt}
          draft={promptDraft}
          loading={promptLoading}
          error={promptError}
          notice={promptNotice}
          conflict={promptConflict}
          unsavedPending={pendingAction !== null}
          busy={promptBusy}
          guidance={guidanceDraft}
          steeringNotice={steeringNotice}
          generating={promptGenerating}
          steeringBusy={promptSteeringBusy}
          onDraftChange={(next) => {
            setPromptDraft(next);
            if (promptNotice) setPromptNotice(null);
          }}
          onGuidanceChange={(next) => {
            setGuidanceDraft(next);
            if (steeringNotice) setSteeringNotice(null);
          }}
          onGenerate={() => void handleGeneratePrompt()}
          onSteer={() => void handleSteerPrompt()}
          onRetryLoad={() => void fetchPrompt()}
          onDismissError={() => setPromptError(null)}
          onLoadLatest={handleLoadLatestPrompt}
          onKeepDraft={handleKeepMyDraft}
          onKeepEditing={handleKeepEditing}
          onDiscard={handleDiscardChanges}
        />
      ) : (
        <form id={formId} onSubmit={(e) => void handleSubmit(e)} className="space-y-3">
          {error && <ErrorBanner message={error} onDismiss={() => setError(null)} />}

        <div className="flex items-center gap-3.5">
          <AgentAvatar name={name || handle || "A"} color={avatarColor} size="lg" />
          <div className="flex flex-wrap gap-2">
            {AGENT_COLOR_SWATCHES.map((swatch) => {
              const isSelected = avatarColor === swatch;
              return (
                <button
                  key={swatch}
                  type="button"
                  aria-label={`Color ${swatch}`}
                  onClick={() => setAvatarColor(swatch)}
                  className="pixar-btn h-8 w-8 rounded-full border-2"
                  style={{
                    backgroundColor: swatch,
                    backgroundImage: `linear-gradient(155deg, rgba(255,255,255,0.34) 0%, ${swatch} 55%, rgba(0,0,0,0.12) 100%)`,
                    borderColor: isSelected ? "var(--bg-elevated)" : "#FFFFFF",
                    boxShadow: isSelected
                      ? "0 0 0 2px var(--text-primary), inset 0 1.5px 2px rgba(255,255,255,0.5)"
                      : "var(--shadow-card), inset 0 1.5px 2px rgba(255,255,255,0.45)",
                  }}
                />
              );
            })}
          </div>
        </div>

        <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2">
          <div>
            <label htmlFor="agent-name" className={labelClass} style={{ color: "var(--text-secondary)" }}>
              Name *
            </label>
            <input
              id="agent-name"
              required
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="Systems Builder"
              className="w-full rounded-xl border px-3 py-2 text-[14px] outline-none"
              style={inputStyle}
            />
          </div>
          {agent ? (
            <div>
              <label htmlFor="agent-handle" className={labelClass} style={{ color: "var(--text-secondary)" }}>
                Handle *
              </label>
              <input
                id="agent-handle"
                required
                value={handle}
                onChange={(e) => setHandle(e.target.value)}
                placeholder="builder"
                className="w-full rounded-xl border px-3 py-2 font-mono text-[13.5px] outline-none"
                style={inputStyle}
              />
            </div>
          ) : (
            <div>
              <span className={labelClass} style={{ color: "var(--text-secondary)" }}>
                Handle
              </span>
              <div
                data-testid="derived-handle-preview"
                className="flex min-h-[38px] items-center rounded-xl border px-3 py-2 font-mono text-[13px]"
                style={{
                  backgroundColor: "var(--bg-surface)",
                  borderColor: "var(--border-hairline)",
                  color: name.trim() ? "var(--accent-text)" : "var(--text-muted)",
                }}
              >
                {name.trim() ? `@${derivedHandle}` : "Auto-derived from name"}
              </div>
            </div>
          )}
        </div>

        <div>
          <label htmlFor="agent-role" className={labelClass} style={{ color: "var(--text-secondary)" }}>
            Role
          </label>
          <input
            id="agent-role"
            value={role}
            onChange={(e) => setRole(e.target.value)}
            placeholder="Code & Architecture"
            className="w-full rounded-xl border px-3 py-2 text-[14px] outline-none"
            style={inputStyle}
          />
        </div>

        {!agent && (
          <InitialPromptDisclosure
            open={manualPromptOpen}
            value={initialPrompt}
            maxBytes={DEFAULT_AGENT_PROMPT_MAX_BYTES}
            role={role}
            onToggle={() => setManualPromptOpen((v) => !v)}
            onChange={setInitialPrompt}
          />
        )}

        <div
          className="mt-1 border-t pt-3"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <button
            type="button"
            onClick={() => setRoutingOpen((v) => !v)}
            className="flex w-full items-center justify-between rounded-xl bg-transparent px-2 py-2 text-left transition-colors hover:bg-[var(--bg-surface)]"
            aria-expanded={routingOpen}
          >
            <span className="text-[13px] font-bold" style={{ color: "var(--text-secondary)" }}>
              Model &amp; routing
            </span>
            <span className="inline-flex items-center gap-1.5 text-[12px] font-semibold" style={{ color: "var(--text-muted)" }}>
              {model || service || "default"}
              {routingOpen ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
            </span>
          </button>
          {routingOpen && (
            <div
              className="mt-2 space-y-3 rounded-2xl border px-3.5 py-3"
              style={{ borderColor: "var(--border-hairline)", backgroundColor: "var(--bg-surface)" }}
            >
              <div>
                <label htmlFor="agent-model" className={labelClass} style={{ color: "var(--text-secondary)" }}>
                  Model
                </label>
                <input
                  id="agent-model"
                  value={model}
                  onChange={(e) => setModel(e.target.value)}
                  placeholder={me?.defaultModel || "default model"}
                  className="w-full rounded-xl border px-3 py-2 font-mono text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <div>
                  <label htmlFor="agent-service" className={labelClass} style={{ color: "var(--text-secondary)" }}>
                    Service
                  </label>
                  <div className="relative">
                    <select
                      id="agent-service"
                      value={service}
                      onChange={(e) => setService(e.target.value as "" | RouteService)}
                      className="w-full appearance-none rounded-xl border py-2 pr-9 pl-3 text-[13.5px] outline-none"
                      style={inputStyle}
                    >
                      <option value="">default ({me?.defaultService || "auto"})</option>
                      <option value="isoquant">isoquant{me && !me.isoquantEnabled ? " (disabled)" : ""}</option>
                      <option value="openrouter">openrouter{me && !me.openrouterEnabled ? " (disabled)" : ""}</option>
                    </select>
                    <ChevronDown
                      className="pointer-events-none absolute top-1/2 right-3 h-4 w-4 -translate-y-1/2"
                      style={{ color: "var(--text-muted)" }}
                    />
                  </div>
                </div>
                <div>
                  <label htmlFor="agent-effort" className={labelClass} style={{ color: "var(--text-secondary)" }}>
                    Effort
                  </label>
                  <input
                    id="agent-effort"
                    value={effort}
                    onChange={(e) => setEffort(e.target.value)}
                    placeholder="low / medium / high"
                    className="w-full rounded-xl border px-3 py-2 text-[13.5px] outline-none"
                    style={inputStyle}
                  />
                </div>
              </div>
            </div>
          )}
        </div>
      </form>
      )}
    </ModalShell>
  );
}

export function GroupFormModal({
  agents,
  onCreate,
  onClose,
}: {
  agents: AgentRecord[];
  onCreate: (input: ThreadInput) => Promise<void>;
  onClose: () => void;
}) {
  const [title, setTitle] = useState("");
  const [selected, setSelected] = useState<string[]>(() => agents.slice(0, 2).map((b) => b.agentId));
  const [maxHandoffHops, setMaxHandoffHops] = useState(3);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const toggle = (agentId: string) => {
    setSelected((prev) => {
      if (prev.includes(agentId)) return prev.filter((id) => id !== agentId);
      if (prev.length >= 6) return prev;
      return [...prev, agentId];
    });
  };

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (selected.length < 2) {
      setError("Pick between 2 and 6 teammates for a group chat.");
      return;
    }
    setError(null);
    setBusy(true);
    try {
      await onCreate({
        title: title.trim() || undefined,
        kind: "group",
        participantAgentIds: selected,
        maxHandoffHops,
      });
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to create group chat.");
    } finally {
      setBusy(false);
    }
  };

  return (
    <ModalShell title="New Group Chat" onClose={onClose} maxWidth="max-w-md">
      <form onSubmit={(e) => void handleSubmit(e)} className="space-y-4">
        {error && <ErrorBanner message={error} onDismiss={() => setError(null)} />}

        <div>
          <label htmlFor="group-title" className={labelClass} style={{ color: "var(--text-secondary)" }}>
            Title
          </label>
          <input
            id="group-title"
            value={title}
            onChange={(e) => setTitle(e.target.value)}
            placeholder="Architecture Review"
            className="w-full rounded-xl border px-3 py-2 text-[14px] outline-none"
            style={inputStyle}
          />
        </div>

        <div>
          <span className={labelClass} style={{ color: "var(--text-secondary)" }}>
            Participants ({selected.length}/6, min 2)
          </span>
          <div className="space-y-1.5">
            {agents.map((agent) => {
              const checked = selected.includes(agent.agentId);
              return (
                <button
                  key={agent.agentId}
                  type="button"
                  onClick={() => toggle(agent.agentId)}
                  className="flex w-full items-center gap-2.5 rounded-2xl border px-3 py-2.5 text-left transition-colors"
                  style={{
                    backgroundColor: checked ? "var(--pastel-sky)" : "var(--bg-surface)",
                    borderColor: checked ? "var(--pastel-sky-border)" : "var(--border-hairline)",
                  }}
                >
                  <AgentAvatar name={agent.name} color={agent.avatarColor} size="sm" />
                  <div className="min-w-0 flex-1">
                    <div className="truncate text-[13px] font-medium">{agent.name}</div>
                    <div className="truncate text-[12px] font-medium" style={{ color: "var(--text-muted)" }}>
                      @{agent.handle}
                    </div>
                  </div>
                  <span
                    className="rounded-full px-2.5 py-0.5 text-[12px] font-bold"
                    style={{
                      backgroundColor: checked ? "var(--bg-elevated)" : "transparent",
                      color: checked ? "var(--pastel-sky-ink)" : "var(--text-muted)",
                    }}
                  >
                    {checked ? "Added" : "Add"}
                  </span>
                </button>
              );
            })}
          </div>
        </div>

        <div>
          <div className="mb-1 flex items-center justify-between text-[12px]">
            <label htmlFor="group-hops" style={{ color: "var(--text-secondary)" }}>
              Max agent-to-agent handoff hops
            </label>
            <span className="font-mono font-medium">{maxHandoffHops}</span>
          </div>
          <input
            id="group-hops"
            type="range"
            min={1}
            max={6}
            value={maxHandoffHops}
            onChange={(e) => setMaxHandoffHops(Number(e.target.value))}
            className="w-full accent-[var(--accent)]"
          />
          <p className="mt-1 mb-0 text-[12px]" style={{ color: "var(--text-muted)" }}>
            Caps @mention relay depth to prevent ping-pong loops.
          </p>
        </div>

        <div
          className="flex justify-end gap-2 border-t pt-3"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <button
            type="button"
            onClick={onClose}
            className="pixar-btn rounded-full border px-4 py-2 text-[13px] font-bold"
            style={{
              borderColor: "var(--border-hairline)",
              backgroundColor: "var(--bg-surface)",
              color: "var(--text-secondary)",
            }}
          >
            Cancel
          </button>
          <button
            type="submit"
            disabled={busy || selected.length < 2}
            className="pixar-btn rounded-full px-5 py-2 text-[13px] font-bold disabled:opacity-45"
            style={{
              backgroundColor: "var(--accent)",
              color: "var(--accent-ink)",
              boxShadow: "var(--shadow-btn-primary)",
            }}
          >
            {busy ? "Creating…" : "Create group"}
          </button>
        </div>
      </form>
    </ModalShell>
  );
}

export function RoutineFormModal({
  agents,
  threads,
  defaultAgentId,
  defaultThreadId,
  onCreate,
  onClose,
}: {
  agents: AgentRecord[];
  threads: ThreadRecord[];
  defaultAgentId?: string;
  defaultThreadId?: string;
  onCreate: (input: RoutineInput) => Promise<void>;
  onClose: () => void;
}) {
  const [name, setName] = useState("");
  const [agentId, setAgentId] = useState(defaultAgentId || agents[0]?.agentId || "");
  const [threadId, setThreadId] = useState(defaultThreadId || threads[0]?.threadId || "");
  const [prompt, setPrompt] = useState("");
  const [intervalSecs, setIntervalSecs] = useState(3600);
  const [enabled, setEnabled] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setError(null);
    setBusy(true);
    try {
      await onCreate({
        name: name.trim(),
        agentId,
        threadId,
        prompt: prompt.trim(),
        intervalSecs: Math.max(60, Math.floor(intervalSecs)),
        enabled,
      });
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to create routine.");
    } finally {
      setBusy(false);
    }
  };

  return (
    <ModalShell title="New Routine" onClose={onClose} maxWidth="max-w-md">
      <form onSubmit={(e) => void handleSubmit(e)} className="space-y-3.5">
        {error && <ErrorBanner message={error} onDismiss={() => setError(null)} />}

        <div>
          <label htmlFor="rt-name" className={labelClass} style={{ color: "var(--text-secondary)" }}>
            Name *
          </label>
          <input
            id="rt-name"
            required
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder="Daily briefing"
            className="w-full rounded-xl border px-3 py-2 text-[14px] outline-none"
            style={inputStyle}
          />
        </div>

        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div>
            <label htmlFor="rt-agent" className={labelClass} style={{ color: "var(--text-secondary)" }}>
              Agent *
            </label>
            <select
              id="rt-agent"
              value={agentId}
              onChange={(e) => setAgentId(e.target.value)}
              className="w-full rounded-xl border px-2.5 py-2 text-[13px] outline-none"
              style={inputStyle}
            >
              {agents.map((b) => (
                <option key={b.agentId} value={b.agentId}>
                  {b.name} (@{b.handle})
                </option>
              ))}
            </select>
          </div>
          <div>
            <label htmlFor="rt-thread" className={labelClass} style={{ color: "var(--text-secondary)" }}>
              Thread *
            </label>
            <select
              id="rt-thread"
              value={threadId}
              onChange={(e) => setThreadId(e.target.value)}
              className="w-full rounded-xl border px-2.5 py-2 text-[13px] outline-none"
              style={inputStyle}
            >
              {threads.map((t) => (
                <option key={t.threadId} value={t.threadId}>
                  {t.title}
                </option>
              ))}
            </select>
          </div>
        </div>

        <div>
          <label htmlFor="rt-prompt" className={labelClass} style={{ color: "var(--text-secondary)" }}>
            Prompt *
          </label>
          <textarea
            id="rt-prompt"
            rows={3}
            required
            value={prompt}
            onChange={(e) => setPrompt(e.target.value)}
            placeholder="Summarize open tasks and flag blockers."
            className="w-full rounded-xl border px-3 py-2 text-[14px] outline-none"
            style={inputStyle}
          />
        </div>

        <div className="flex items-end gap-3">
          <div className="flex-1">
            <label htmlFor="rt-interval" className={labelClass} style={{ color: "var(--text-secondary)" }}>
              Interval (seconds)
            </label>
            <input
              id="rt-interval"
              type="number"
              min={60}
              max={2592000}
              value={intervalSecs}
              onChange={(e) => setIntervalSecs(Number(e.target.value))}
              className="w-full rounded-xl border px-3 py-2 font-mono text-[13.5px] outline-none"
              style={inputStyle}
            />
          </div>
          <label className="mb-1.5 flex items-center gap-2 text-[12.5px]">
            <input
              type="checkbox"
              checked={enabled}
              onChange={(e) => setEnabled(e.target.checked)}
              className="accent-[var(--accent)]"
            />
            Enabled
          </label>
        </div>

        <div
          className="flex justify-end gap-2 border-t pt-3"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <button
            type="button"
            onClick={onClose}
            className="pixar-btn rounded-full border px-4 py-2 text-[13px] font-bold"
            style={{
              borderColor: "var(--border-hairline)",
              backgroundColor: "var(--bg-surface)",
              color: "var(--text-secondary)",
            }}
          >
            Cancel
          </button>
          <button
            type="submit"
            disabled={busy || !name.trim() || !prompt.trim() || !agentId || !threadId}
            className="pixar-btn rounded-full px-5 py-2 text-[13px] font-bold disabled:opacity-45"
            style={{
              backgroundColor: "var(--accent)",
              color: "var(--accent-ink)",
              boxShadow: "var(--shadow-btn-primary)",
            }}
          >
            {busy ? "Creating…" : "Create routine"}
          </button>
        </div>
      </form>
    </ModalShell>
  );
}

function formatSessionScopes(scopes: string[]): string {
  if (scopes.length === 0) return "no scopes";
  if (scopes.length <= 3) return scopes.join(", ");
  return `${scopes.slice(0, 2).join(", ")} +${scopes.length - 2}`;
}

function formatSessionExpiry(expiresAtSecs: number): string {
  if (!Number.isFinite(expiresAtSecs)) return "unknown";
  return new Date(expiresAtSecs * 1000).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

export function ProfileModal({
  initialName,
  onSave,
  onRevokeAllSessions,
  onClose,
}: {
  initialName: string;
  onSave: (displayName: string) => Promise<void>;
  onRevokeAllSessions?: () => Promise<void>;
  onClose: () => void;
}) {
  const [name, setName] = useState(initialName);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [sessionsLoading, setSessionsLoading] = useState(true);
  const [sessionsError, setSessionsError] = useState<string | null>(null);
  const [sessionsNotice, setSessionsNotice] = useState<string | null>(null);
  const [families, setFamilies] = useState<ActiveRefreshFamily[]>([]);
  const [activeBrowserSessions, setActiveBrowserSessions] = useState<number | null>(null);
  const [revokingFamilyId, setRevokingFamilyId] = useState<string | null>(null);
  const [confirmRevokeAll, setConfirmRevokeAll] = useState(false);
  const [revokeAllBusy, setRevokeAllBusy] = useState(false);

  const mountedRef = useRef(true);
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  const loadSessions = useCallback(async () => {
    setSessionsLoading(true);
    setSessionsError(null);
    setSessionsNotice(null);
    try {
      const res = await listOAuthSessions();
      if (!mountedRef.current) return;
      setFamilies(res.refreshFamilies);
      setActiveBrowserSessions(res.activeBrowserSessions);
    } catch (err) {
      if (!mountedRef.current) return;
      setSessionsError(
        err instanceof Error ? err.message : "Failed to load active sessions.",
      );
    } finally {
      if (mountedRef.current) {
        setSessionsLoading(false);
      }
    }
  }, []);

  useEffect(() => {
    void loadSessions();
  }, [loadSessions]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setError(null);
    setBusy(true);
    try {
      await onSave(name.trim());
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to update display name.");
    } finally {
      setBusy(false);
    }
  };

  const handleRevokeSession = async (familyId: string) => {
    setSessionsError(null);
    setSessionsNotice(null);
    setRevokingFamilyId(familyId);
    try {
      await revokeOAuthSession(familyId);
      if (!mountedRef.current) return;
      setFamilies((prev) => prev.filter((item) => item.familyId !== familyId));
      setSessionsNotice("Session revoked");
    } catch (err) {
      if (!mountedRef.current) return;
      setSessionsError(err instanceof Error ? err.message : "Failed to revoke session.");
    } finally {
      if (mountedRef.current) {
        setRevokingFamilyId(null);
      }
    }
  };

  const handleRevokeAll = async () => {
    if (!onRevokeAllSessions) return;
    setSessionsError(null);
    setSessionsNotice(null);
    setRevokeAllBusy(true);
    try {
      await onRevokeAllSessions();
    } catch (err) {
      if (!mountedRef.current) return;
      setSessionsError(
        err instanceof Error ? err.message : "Failed to sign out all devices.",
      );
      setConfirmRevokeAll(false);
    } finally {
      if (mountedRef.current) {
        setRevokeAllBusy(false);
      }
    }
  };

  const browserCountLabel =
    activeBrowserSessions === null
      ? null
      : `${activeBrowserSessions} browser ${activeBrowserSessions === 1 ? "session" : "sessions"}`;

  return (
    <ModalShell title="Profile" onClose={onClose} maxWidth="max-w-md">
      <div className="space-y-4">
        <form onSubmit={(e) => void handleSubmit(e)} className="space-y-3.5">
          {error && <ErrorBanner message={error} onDismiss={() => setError(null)} />}
          <div>
            <label htmlFor="profile-name" className={labelClass} style={{ color: "var(--text-secondary)" }}>
              Display name
            </label>
            <input
              id="profile-name"
              autoFocus
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="Your name"
              className="w-full rounded-xl border px-3 py-2 text-[14px] outline-none"
              style={inputStyle}
            />
          </div>
          <div className="flex justify-end gap-2">
            <button
              type="button"
              onClick={onClose}
              className="pixar-btn rounded-full border px-4 py-2 text-[13px] font-bold"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-surface)",
                color: "var(--text-secondary)",
              }}
            >
              Cancel
            </button>
            <button
              type="submit"
              disabled={busy}
              className="pixar-btn rounded-full px-5 py-2 text-[13px] font-bold disabled:opacity-45"
              style={{
                backgroundColor: "var(--accent)",
                color: "var(--accent-ink)",
                boxShadow: "var(--shadow-btn-primary)",
              }}
            >
              {busy ? "Saving…" : "Save"}
            </button>
          </div>
        </form>

        <div
          className="space-y-3 border-t pt-4"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <div className="flex items-baseline justify-between gap-2">
            <h3 className="m-0 text-[12.5px] font-semibold" style={{ color: "var(--text-primary)" }}>
              Active sessions
            </h3>
            {browserCountLabel && (
              <span className="text-[12px] font-semibold" style={{ color: "var(--text-muted)" }}>
                {browserCountLabel}
              </span>
            )}
          </div>

          {sessionsError && (
            <ErrorBanner
              message={sessionsError}
              onRetry={() => void loadSessions()}
              onDismiss={() => setSessionsError(null)}
            />
          )}

          {sessionsNotice && (
            <p className="m-0 text-[12px]" style={{ color: "var(--text-secondary)" }}>
              {sessionsNotice}
            </p>
          )}

          {sessionsLoading ? (
            <p className="m-0 text-[12.5px]" style={{ color: "var(--text-muted)" }}>
              Loading sessions…
            </p>
          ) : families.length === 0 ? (
            <p className="m-0 text-[12.5px]" style={{ color: "var(--text-muted)" }}>
              No active refresh tokens
            </p>
          ) : (
            <div className="space-y-2">
              {families.map((family) => {
                const isRevoking = revokingFamilyId === family.familyId;
                return (
                  <div
                    key={family.familyId}
                    className="flex items-center justify-between gap-3 rounded-2xl border px-3.5 py-2.5"
                    style={{
                      backgroundColor: "var(--bg-elevated)",
                      borderColor: "var(--border-hairline)",
                    }}
                  >
                    <div className="min-w-0 flex-1 space-y-0.5">
                      <div className="flex items-center gap-2">
                        <span
                          className="truncate font-mono text-[12px] font-medium"
                          style={{ color: "var(--text-primary)" }}
                        >
                          {family.clientId}
                        </span>
                        <span
                          className="shrink-0 text-[12px] font-medium"
                          style={{ color: "var(--text-muted)" }}
                        >
                          gen {family.generation}
                        </span>
                      </div>
                      <div
                        className="truncate text-[12px]"
                        style={{ color: "var(--text-secondary)" }}
                        title={family.scopes.join(" ")}
                      >
                        {formatSessionScopes(family.scopes)}
                      </div>
                      <div
                        className="text-[12px]"
                        style={{ color: "var(--text-muted)" }}
                      >
                        Expires {formatSessionExpiry(family.expiresAt)}
                      </div>
                    </div>
                    <button
                      type="button"
                      disabled={isRevoking || revokeAllBusy}
                      onClick={() => void handleRevokeSession(family.familyId)}
                      className="shrink-0 rounded-full border px-3 py-1 text-[12px] font-bold transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-45"
                      style={{
                        borderColor: "var(--border-hairline)",
                        color: "var(--text-secondary)",
                      }}
                    >
                      {isRevoking ? "Revoking…" : "Revoke"}
                    </button>
                  </div>
                );
              })}
            </div>
          )}

          {onRevokeAllSessions && (
            <div className="flex items-center justify-end gap-2 pt-1">
              {confirmRevokeAll ? (
                <>
                  <span className="mr-auto text-[12px]" style={{ color: "var(--text-secondary)" }}>
                    Sign out everywhere?
                  </span>
                  <button
                    type="button"
                    disabled={revokeAllBusy}
                    onClick={() => setConfirmRevokeAll(false)}
                    className="rounded-lg border px-2.5 py-1 text-[12px] disabled:opacity-45"
                    style={{
                      borderColor: "var(--border-hairline)",
                      color: "var(--text-secondary)",
                    }}
                  >
                    Cancel
                  </button>
                  <button
                    type="button"
                    disabled={revokeAllBusy}
                    onClick={() => void handleRevokeAll()}
                    className="rounded-full border px-3.5 py-1.5 text-[12.5px] font-bold disabled:opacity-45"
                    style={{
                      borderColor: "var(--pastel-rose-border)",
                      backgroundColor: "var(--pastel-rose)",
                      color: "var(--pastel-rose-ink)",
                    }}
                  >
                    {revokeAllBusy ? "Signing out…" : "Confirm sign out"}
                  </button>
                </>
              ) : (
                <button
                  type="button"
                  disabled={revokeAllBusy}
                  onClick={() => setConfirmRevokeAll(true)}
                  className="rounded-full border px-3.5 py-1.5 text-[12.5px] font-bold transition-colors disabled:opacity-45"
                  style={{
                    borderColor: "var(--pastel-rose-border)",
                    backgroundColor: "var(--pastel-rose)",
                    color: "var(--pastel-rose-ink)",
                  }}
                >
                  Sign out all devices
                </button>
              )}
            </div>
          )}
        </div>
      </div>
    </ModalShell>
  );
}
