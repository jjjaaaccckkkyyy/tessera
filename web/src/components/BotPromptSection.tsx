import {
  AlertTriangle,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  RotateCcw,
  Sparkles,
} from "lucide-react";
import type { AgentPromptResponse } from "../types/api";
import { formatTime } from "../utils/format";
import { ErrorBanner } from "./ErrorBanner";

export const DEFAULT_AGENT_PROMPT_MAX_BYTES = 16384;
export const APPROX_TOKEN_GUIDANCE = 3000;

const utf8Encoder = new TextEncoder();

export function utf8ByteLength(text: string): number {
  return utf8Encoder.encode(text).length;
}

export function formatByteCount(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  return `${(bytes / 1024).toFixed(1)} KiB`;
}

export type PromptBannerTone = "butter" | "mint" | "muted";

export interface PromptBannerDescriptor {
  label: string;
  tone: PromptBannerTone;
  detail: string;
}

function formatRevisionMeta(prompt: AgentPromptResponse): string {
  const parts = [`rev ${prompt.revision}`];
  if (prompt.updatedAtMs > 0) {
    parts.push(`updated ${formatTime(prompt.updatedAtMs)}`);
  }
  return parts.join(" · ");
}

export function getPromptBannerDescriptor(
  prompt: AgentPromptResponse,
  role = "",
): PromptBannerDescriptor {
  const trimmedRole = role.trim();
  if (prompt.status === "uninitialized") {
    const roleHint = trimmedRole ? `from "${trimmedRole}"` : "from its role";
    return {
      label: "Pending first-chat setup",
      tone: "butter",
      detail: `This teammate will draft its prompt ${roleHint} on your next direct chat, or you can write one here.`,
    };
  }

  const meta = formatRevisionMeta(prompt);
  const label = prompt.origin === "agent" ? "Written by teammate" : "Edited by you";
  if (prompt.body.trim().length === 0) {
    const prefix =
      prompt.origin === "agent"
        ? "Blank prompt — auto-setup is off."
        : "Deliberately blank — auto-setup is off.";
    return {
      label,
      tone: "muted",
      detail: `${prefix} (${meta})`,
    };
  }

  return {
    label,
    tone: "mint",
    detail: `${meta} — applies on the next turn.`,
  };
}

function bannerStyleForTone(tone: PromptBannerTone) {
  switch (tone) {
    case "butter":
      return {
        backgroundColor: "var(--pastel-butter)",
        borderColor: "var(--pastel-butter-border)",
        color: "var(--pastel-butter-ink)",
      };
    case "mint":
      return {
        backgroundColor: "var(--pastel-mint)",
        borderColor: "var(--pastel-mint-border)",
        color: "var(--pastel-mint-ink)",
      };
    case "muted":
      return {
        backgroundColor: "var(--bg-surface)",
        borderColor: "var(--border-hairline)",
        color: "var(--text-secondary)",
      };
  }
}

export function PromptStatusBanner({
  prompt,
  role = "",
}: {
  prompt: AgentPromptResponse;
  role?: string;
}) {
  const descriptor = getPromptBannerDescriptor(prompt, role);
  const style = bannerStyleForTone(descriptor.tone);
  const Icon =
    descriptor.tone === "butter" ? Sparkles : CheckCircle2;

  return (
    <div
      data-testid="prompt-status-banner"
      className="flex items-start gap-2.5 rounded-2xl border px-3.5 py-2.5 text-[12.5px]"
      style={style}
    >
      <Icon className="mt-0.5 h-4 w-4 shrink-0" />
      <div className="min-w-0 flex-1">
        <div className="font-bold">{descriptor.label}</div>
        <div className="mt-0.5 leading-snug opacity-90">{descriptor.detail}</div>
      </div>
    </div>
  );
}

export function PromptByteMeter({
  bytes,
  maxBytes,
}: {
  bytes: number;
  maxBytes: number;
}) {
  const safeMax = maxBytes > 0 ? maxBytes : DEFAULT_AGENT_PROMPT_MAX_BYTES;
  const overLimit = bytes > safeMax;
  const pct = Math.min(100, Math.round((bytes / safeMax) * 100));

  return (
    <div className="space-y-1.5">
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px]">
        <span
          className="font-mono font-semibold"
          style={{ color: overLimit ? "var(--status-error)" : "var(--text-secondary)" }}
        >
          {formatByteCount(bytes)} / {formatByteCount(safeMax)}
          {overLimit ? ` (${formatByteCount(bytes - safeMax)} over limit)` : ""}
        </span>
        <span style={{ color: "var(--text-muted)" }}>
          ~{APPROX_TOKEN_GUIDANCE.toLocaleString()} tokens max guidance
        </span>
      </div>
      <div
        className="h-1.5 w-full overflow-hidden rounded-full"
        style={{ backgroundColor: overLimit ? "var(--pastel-rose)" : "var(--bg-surface)" }}
      >
        <div
          className="h-full rounded-full transition-all"
          style={{
            width: `${pct}%`,
            backgroundColor: overLimit
              ? "var(--status-error)"
              : pct >= 85
                ? "var(--status-warn)"
                : "var(--accent)",
          }}
        />
      </div>
    </div>
  );
}

export function PromptConflictBanner({
  conflict,
  busy,
  onLoadLatest,
  onKeepDraft,
}: {
  conflict: AgentPromptResponse;
  busy: boolean;
  onLoadLatest: () => void;
  onKeepDraft: () => void;
}) {
  const serverDescriptor = getPromptBannerDescriptor(conflict);

  return (
    <div
      role="alert"
      data-testid="prompt-conflict-banner"
      className="space-y-2.5 rounded-2xl border px-3.5 py-3 text-[12.5px]"
      style={{
        backgroundColor: "var(--pastel-butter)",
        borderColor: "var(--pastel-butter-border)",
        color: "var(--pastel-butter-ink)",
      }}
    >
      <div className="flex items-start gap-2">
        <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
        <div className="min-w-0 flex-1">
          <div className="font-bold">
            Conflict — server is at rev {conflict.revision}
          </div>
          <div className="mt-0.5 leading-snug opacity-90">
            Someone else updated this prompt ({serverDescriptor.label}). Choose whether to load the latest version or keep your draft to save over rev {conflict.revision}.
          </div>
        </div>
      </div>
      <div className="flex flex-wrap gap-2">
        <button
          type="button"
          disabled={busy}
          onClick={onLoadLatest}
          className="rounded-full border px-3 py-1 text-[12px] font-bold disabled:opacity-45"
          style={{
            backgroundColor: "var(--bg-elevated)",
            borderColor: "var(--pastel-butter-border)",
            color: "var(--text-primary)",
          }}
        >
          Load latest (rev {conflict.revision})
        </button>
        <button
          type="button"
          disabled={busy}
          onClick={onKeepDraft}
          className="rounded-full border px-3 py-1 text-[12px] font-bold disabled:opacity-45"
          style={{
            backgroundColor: "var(--pastel-rose)",
            borderColor: "var(--pastel-rose-border)",
            color: "var(--pastel-rose-ink)",
          }}
        >
          Keep my draft
        </button>
      </div>
    </div>
  );
}

export function UnsavedChangesBar({
  onKeepEditing,
  onDiscard,
}: {
  onKeepEditing: () => void;
  onDiscard: () => void;
}) {
  return (
    <div
      data-testid="prompt-unsaved-guard"
      className="flex flex-wrap items-center justify-between gap-2 rounded-2xl border px-3.5 py-2.5 text-[12.5px]"
      style={{
        backgroundColor: "var(--pastel-butter)",
        borderColor: "var(--pastel-butter-border)",
        color: "var(--pastel-butter-ink)",
      }}
    >
      <span className="font-semibold">Unsaved prompt changes — discard them?</span>
      <div className="flex gap-2">
        <button
          type="button"
          onClick={onKeepEditing}
          className="rounded-full border px-3 py-1 text-[12px] font-bold"
          style={{
            backgroundColor: "var(--bg-elevated)",
            borderColor: "var(--pastel-butter-border)",
            color: "var(--text-primary)",
          }}
        >
          Keep editing
        </button>
        <button
          type="button"
          onClick={onDiscard}
          className="rounded-full border px-3 py-1 text-[12px] font-bold"
          style={{
            backgroundColor: "var(--pastel-rose)",
            borderColor: "var(--pastel-rose-border)",
            color: "var(--pastel-rose-ink)",
          }}
        >
          Discard
        </button>
      </div>
    </div>
  );
}

export function canSavePrompt({
  prompt,
  draft,
  busy,
  loading,
  maxBytes,
}: {
  prompt: AgentPromptResponse | null;
  draft: string;
  busy: boolean;
  loading: boolean;
  maxBytes?: number;
}): boolean {
  if (!prompt || busy || loading) return false;
  const limit = maxBytes ?? (prompt.maxBytes || DEFAULT_AGENT_PROMPT_MAX_BYTES);
  if (utf8ByteLength(draft) > limit) return false;
  return draft !== prompt.body || prompt.status === "uninitialized";
}

export function PromptResetFooter({
  confirming,
  disabled,
  busy,
  onRequestReset,
  onCancelReset,
  onConfirmReset,
}: {
  confirming: boolean;
  disabled: boolean;
  busy: boolean;
  onRequestReset: () => void;
  onCancelReset: () => void;
  onConfirmReset: () => void;
}) {
  if (confirming) {
    return (
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-[12px] font-semibold" style={{ color: "var(--pastel-rose-ink)" }}>
          Regenerate on next chat?
        </span>
        <button
          type="button"
          disabled={busy}
          onClick={onCancelReset}
          className="rounded-full border px-3 py-1.5 text-[12px] font-bold disabled:opacity-45"
          style={{
            backgroundColor: "var(--bg-surface)",
            borderColor: "var(--border-hairline)",
            color: "var(--text-secondary)",
          }}
        >
          Cancel
        </button>
        <button
          type="button"
          disabled={busy}
          onClick={onConfirmReset}
          className="rounded-full border px-3.5 py-1.5 text-[12px] font-bold disabled:opacity-45"
          style={{
            backgroundColor: "var(--pastel-rose)",
            borderColor: "var(--pastel-rose-border)",
            color: "var(--pastel-rose-ink)",
          }}
        >
          {busy ? "Resetting…" : "Confirm reset"}
        </button>
      </div>
    );
  }

  return (
    <button
      type="button"
      disabled={disabled || busy}
      onClick={onRequestReset}
      className="inline-flex items-center gap-1.5 rounded-full border px-3.5 py-2 text-[13px] font-bold transition-colors disabled:opacity-45"
      style={{
        borderColor: "var(--pastel-rose-border)",
        backgroundColor: "var(--pastel-rose)",
        color: "var(--pastel-rose-ink)",
      }}
    >
      <RotateCcw className="h-3.5 w-3.5" />
      Reset &amp; regenerate
    </button>
  );
}

export function InitialPromptDisclosure({
  open,
  value,
  maxBytes,
  role,
  onToggle,
  onChange,
}: {
  open: boolean;
  value: string;
  maxBytes: number;
  role: string;
  onToggle: () => void;
  onChange: (next: string) => void;
}) {
  const bytes = utf8ByteLength(value);
  const overLimit = bytes > maxBytes;
  const trimmedRole = role.trim();

  return (
    <div className="space-y-2.5">
      <div
        className="rounded-2xl border px-3.5 py-2.5 text-[12.5px]"
        style={{
          backgroundColor: "var(--pastel-butter)",
          borderColor: "var(--pastel-butter-border)",
          color: "var(--pastel-butter-ink)",
        }}
      >
        <div className="flex items-start gap-2">
          <Sparkles className="mt-0.5 h-4 w-4 shrink-0" />
          <span>
            <strong>Prompt auto-setup:</strong> On your first direct chat, this teammate will draft and save its own prompt{" "}
            {trimmedRole ? `from "${trimmedRole}"` : "from its role"} (~{APPROX_TOKEN_GUIDANCE.toLocaleString()} tokens max).
          </span>
        </div>
      </div>

      <div>
        <button
          type="button"
          onClick={onToggle}
          aria-expanded={open}
          className="inline-flex items-center gap-1.5 text-[12.5px] font-bold"
          style={{ color: "var(--text-secondary)" }}
        >
          {open ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
          Write initial prompt manually (optional)
        </button>
        {open && (
          <div className="mt-2 space-y-2">
            <textarea
              id="bot-initial-prompt"
              rows={4}
              value={value}
              onChange={(e) => onChange(e.target.value)}
              placeholder="Leave blank to let this teammate draft its prompt on the first direct chat."
              className="w-full resize-y rounded-xl border p-3 font-mono text-[12.5px] leading-relaxed outline-none"
              style={{
                backgroundColor: "var(--bg-canvas)",
                borderColor: overLimit ? "var(--pastel-rose-border)" : "var(--border-strong)",
                color: "var(--text-primary)",
              }}
            />
            <PromptByteMeter bytes={bytes} maxBytes={maxBytes} />
          </div>
        )}
      </div>
    </div>
  );
}

export function BotPromptTab({
  role,
  prompt,
  draft,
  loading,
  error,
  notice,
  conflict,
  unsavedPending,
  busy,
  onDraftChange,
  onRetryLoad,
  onDismissError,
  onLoadLatest,
  onKeepDraft,
  onKeepEditing,
  onDiscard,
}: {
  role: string;
  prompt: AgentPromptResponse | null;
  draft: string;
  loading: boolean;
  error: string | null;
  notice: string | null;
  conflict: AgentPromptResponse | null;
  unsavedPending: boolean;
  busy: boolean;
  onDraftChange: (next: string) => void;
  onRetryLoad: () => void;
  onDismissError: () => void;
  onLoadLatest: () => void;
  onKeepDraft: () => void;
  onKeepEditing: () => void;
  onDiscard: () => void;
}) {
  if (loading && !prompt) {
    return (
      <div
        className="flex min-h-[180px] items-center justify-center rounded-2xl border text-[13px]"
        style={{
          backgroundColor: "var(--bg-surface)",
          borderColor: "var(--border-hairline)",
          color: "var(--text-muted)",
        }}
      >
        Loading prompt…
      </div>
    );
  }

  if (!prompt) {
    return (
      <div className="space-y-3">
        <ErrorBanner
          message={error ?? "Unable to load prompt."}
          onRetry={onRetryLoad}
          onDismiss={error ? onDismissError : undefined}
        />
      </div>
    );
  }

  const maxBytes = prompt.maxBytes || DEFAULT_AGENT_PROMPT_MAX_BYTES;
  const bytes = utf8ByteLength(draft);
  const overLimit = bytes > maxBytes;

  return (
    <div className="space-y-3">
      {unsavedPending && (
        <UnsavedChangesBar onKeepEditing={onKeepEditing} onDiscard={onDiscard} />
      )}
      {error && (
        <ErrorBanner
          message={error}
          onRetry={onRetryLoad}
          onDismiss={onDismissError}
        />
      )}
      {conflict && (
        <PromptConflictBanner
          conflict={conflict}
          busy={busy}
          onLoadLatest={onLoadLatest}
          onKeepDraft={onKeepDraft}
        />
      )}
      {notice && !error && !conflict && (
        <div
          role="status"
          className="rounded-2xl border px-3.5 py-2 text-[12.5px] font-semibold"
          style={{
            backgroundColor: "var(--pastel-mint)",
            borderColor: "var(--pastel-mint-border)",
            color: "var(--pastel-mint-ink)",
          }}
        >
          {notice}
        </div>
      )}

      <PromptStatusBanner prompt={prompt} role={role} />

      <div className="space-y-1.5">
        <label
          htmlFor="bot-prompt-textarea"
          className="block text-[13px] font-bold"
          style={{ color: "var(--text-secondary)" }}
        >
          Teammate prompt
        </label>
        <textarea
          id="bot-prompt-textarea"
          rows={9}
          value={draft}
          disabled={busy}
          onChange={(e) => onDraftChange(e.target.value)}
          placeholder="Write durable instructions for this teammate, or leave blank and save to turn auto-setup off."
          className="w-full resize-y rounded-xl border p-3 font-mono text-[12.5px] leading-relaxed outline-none disabled:opacity-60"
          style={{
            backgroundColor: "var(--bg-canvas)",
            borderColor: overLimit ? "var(--pastel-rose-border)" : "var(--border-strong)",
            color: "var(--text-primary)",
          }}
        />
        <PromptByteMeter bytes={bytes} maxBytes={maxBytes} />
      </div>
    </div>
  );
}
