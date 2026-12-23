import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
} from "react";
import { ArrowUp, Compass, CornerDownLeft } from "lucide-react";
import type { ThreadBubble } from "../stream/reducer";
import type { BotRecord } from "../types/api";
import { findActiveMention } from "../utils/format";
import { BotAvatar } from "./BotAvatar";

interface ComposerProps {
  value: string;
  onChange: (value: string) => void;
  onSend: (text: string) => Promise<void>;
  onSteer: (generationId: string, text: string) => Promise<void>;
  bots: BotRecord[];
  isGroup: boolean;
  runningGenerations: ThreadBubble[];
  disabled?: boolean;
  placeholder?: string;
}

interface MentionOption {
  id: string;
  handle: string;
  name: string;
  role: string;
  color: string;
  isEveryone?: boolean;
}

export function Composer({
  value,
  onChange,
  onSend,
  onSteer,
  bots,
  isGroup,
  runningGenerations,
  disabled = false,
  placeholder,
}: ComposerProps) {
  const textareaRef = useRef<HTMLTextAreaElement | null>(null);
  const [caret, setCaret] = useState(0);
  const [selectedIndex, setSelectedIndex] = useState(0);
  const [submitting, setSubmitting] = useState(false);
  const [steerMode, setSteerMode] = useState(true);
  const [selectedSteerGenId, setSelectedSteerGenId] = useState<string | null>(null);

  const hasRunning = runningGenerations.length > 0;
  const activeSteerTarget = useMemo(() => {
    if (!hasRunning) return null;
    if (selectedSteerGenId) {
      const found = runningGenerations.find((g) => g.generationId === selectedSteerGenId);
      if (found) return found;
    }
    return runningGenerations[runningGenerations.length - 1];
  }, [hasRunning, runningGenerations, selectedSteerGenId]);

  const effectiveSteering = hasRunning && steerMode && activeSteerTarget?.generationId;

  useEffect(() => {
    if (!hasRunning) {
      setSteerMode(true);
      setSelectedSteerGenId(null);
    }
  }, [hasRunning]);

  useEffect(() => {
    const el = textareaRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${Math.min(220, Math.max(26, el.scrollHeight))}px`;
  }, [value]);

  const activeMention = useMemo(() => findActiveMention(value, caret), [value, caret]);

  const mentionOptions = useMemo<MentionOption[]>(() => {
    if (!activeMention) return [];
    const q = activeMention.query;
    const list: MentionOption[] = bots
      .filter(
        (b) =>
          b.handle.toLowerCase().includes(q) || b.name.toLowerCase().includes(q),
      )
      .map((b) => ({
        id: b.botId,
        handle: b.handle,
        name: b.name,
        role: b.role,
        color: b.avatarColor,
      }));
    if (isGroup && "everyone".includes(q)) {
      list.push({
        id: "__everyone__",
        handle: "everyone",
        name: "Everyone",
        role: `Ping all ${bots.length} teammates`,
        color: "#3C8CE7",
        isEveryone: true,
      });
    }
    return list;
  }, [activeMention, bots, isGroup]);

  useEffect(() => {
    setSelectedIndex(0);
  }, [activeMention?.query]);

  const applyMention = (option: MentionOption) => {
    if (!activeMention) return;
    const before = value.slice(0, activeMention.start);
    const after = value.slice(activeMention.end);
    const insertion = `@${option.handle} `;
    const nextValue = before + insertion + after;
    const nextCaret = before.length + insertion.length;
    onChange(nextValue);
    requestAnimationFrame(() => {
      const el = textareaRef.current;
      if (el) {
        el.focus();
        el.setSelectionRange(nextCaret, nextCaret);
        setCaret(nextCaret);
      }
    });
  };

  const handleSubmit = async () => {
    const trimmed = value.trim();
    if (!trimmed || submitting || disabled) return;
    setSubmitting(true);
    onChange("");
    setCaret(0);
    try {
      if (effectiveSteering && activeSteerTarget?.generationId) {
        await onSteer(activeSteerTarget.generationId, trimmed);
      } else {
        await onSend(trimmed);
      }
    } finally {
      setSubmitting(false);
    }
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (activeMention && mentionOptions.length > 0) {
      if (e.key === "ArrowDown") {
        e.preventDefault();
        setSelectedIndex((i) => (i + 1) % mentionOptions.length);
        return;
      }
      if (e.key === "ArrowUp") {
        e.preventDefault();
        setSelectedIndex((i) => (i - 1 + mentionOptions.length) % mentionOptions.length);
        return;
      }
      if (e.key === "Tab" || (e.key === "Enter" && !e.shiftKey)) {
        e.preventDefault();
        applyMention(mentionOptions[selectedIndex]);
        return;
      }
      if (e.key === "Escape") {
        e.preventDefault();
        setCaret(-1);
        return;
      }
    }

    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      void handleSubmit();
    }
  };

  return (
    <div className="relative mx-auto w-full max-w-2xl px-4 pt-2 pb-4 sm:px-6">
      {/* Mention picker */}
      {activeMention && mentionOptions.length > 0 && (
        <div
          role="listbox"
          aria-label="Mention a teammate"
          className="absolute right-4 bottom-full left-4 z-30 mb-2 overflow-hidden rounded-2xl border p-1.5 sm:right-6 sm:left-6"
          style={{
            backgroundColor: "var(--bg-elevated)",
            borderColor: "var(--border-hairline)",
            boxShadow: "var(--shadow-float)",
          }}
        >
          {mentionOptions.map((opt, idx) => (
            <button
              key={opt.id}
              type="button"
              role="option"
              aria-selected={idx === selectedIndex}
              onMouseDown={(e) => {
                e.preventDefault();
                applyMention(opt);
              }}
              className="flex w-full items-center gap-3 rounded-xl px-3 py-2 text-left transition-colors"
              style={{
                backgroundColor: idx === selectedIndex ? "var(--bg-active)" : "transparent",
              }}
            >
              <BotAvatar name={opt.name} color={opt.color} size="sm" />
              <div className="min-w-0 flex-1">
                <div className="flex items-center gap-2">
                  <span className="truncate text-[14px] font-bold" style={{ color: "var(--text-primary)" }}>
                    {opt.name}
                  </span>
                  <span className="text-[12px] font-bold" style={{ color: "var(--accent-text)" }}>
                    @{opt.handle}
                  </span>
                </div>
                <div className="truncate text-[12px]" style={{ color: "var(--text-muted)" }}>
                  {opt.role}
                </div>
              </div>
              {idx === selectedIndex && (
                <CornerDownLeft className="h-4 w-4 shrink-0" style={{ color: "var(--accent-text)" }} />
              )}
            </button>
          ))}
        </div>
      )}

      {/* Steering pill */}
      {hasRunning && (
        <div
          className="mb-2 flex flex-wrap items-center justify-between gap-2 rounded-2xl border px-3.5 py-2 text-[13px]"
          style={{
            backgroundColor: effectiveSteering ? "var(--pastel-butter)" : "var(--bg-surface)",
            borderColor: effectiveSteering ? "var(--pastel-butter-border)" : "var(--border-hairline)",
            color: effectiveSteering ? "var(--pastel-butter-ink)" : "var(--text-primary)",
          }}
        >
          <div className="flex min-w-0 items-center gap-2 font-bold">
            <Compass className="h-4 w-4 shrink-0" />
            <span className="truncate">
              {effectiveSteering
                ? `Guiding @${activeSteerTarget?.botHandle || "bot"}`
                : "Reply in progress"}
            </span>
            {runningGenerations.length > 1 && effectiveSteering && (
              <select
                aria-label="Select running generation to steer"
                value={activeSteerTarget?.generationId ?? ""}
                onChange={(e) => setSelectedSteerGenId(e.target.value)}
                className="rounded-lg border px-2 py-0.5 text-[12px] font-bold"
                style={{
                  backgroundColor: "var(--bg-elevated)",
                  borderColor: "var(--pastel-butter-border)",
                  color: "var(--text-primary)",
                }}
              >
                {runningGenerations.map((g) => (
                  <option key={g.key} value={g.generationId ?? ""}>
                    @{g.botHandle || "bot"}
                  </option>
                ))}
              </select>
            )}
          </div>
          <button
            type="button"
            onClick={() => setSteerMode((v) => !v)}
            className="shrink-0 rounded-full border px-3.5 py-1.5 text-[12px] font-bold transition-colors sm:py-1"
            style={{
              backgroundColor: "var(--bg-elevated)",
              borderColor: effectiveSteering ? "var(--pastel-butter-border)" : "var(--border-strong)",
              color: "var(--text-primary)",
            }}
          >
            {effectiveSteering ? "New turn" : "Guide turn"}
          </button>
        </div>
      )}

      {/* Floating composer capsule */}
      <div
        className="flex items-end gap-2.5 rounded-[26px] border py-2 pr-2 pl-4 transition-colors"
        style={{
          backgroundColor: "var(--bg-elevated)",
          borderColor: effectiveSteering ? "var(--pastel-butter-border)" : "var(--border-hairline)",
          boxShadow: "var(--shadow-float)",
        }}
      >
        <textarea
          ref={textareaRef}
          rows={1}
          value={value}
          disabled={disabled}
          onChange={(e) => {
            onChange(e.target.value);
            setCaret(e.target.selectionStart ?? e.target.value.length);
          }}
          onSelect={(e) => {
            setCaret((e.target as HTMLTextAreaElement).selectionStart ?? value.length);
          }}
          onKeyDown={handleKeyDown}
          placeholder={
            effectiveSteering
              ? "Add a quick note to guide this reply…"
              : placeholder || (isGroup ? "Message the group… use @ to mention" : "Write a message…")
          }
          className="max-h-56 min-h-[26px] flex-1 resize-none border-0 bg-transparent py-1.5 text-[15px] leading-relaxed outline-none"
          style={{ color: "var(--text-primary)" }}
          aria-label={effectiveSteering ? "Steer running generation" : "Message composer"}
        />
        <button
          type="button"
          onClick={() => void handleSubmit()}
          disabled={disabled || submitting || !value.trim()}
          aria-label={effectiveSteering ? "Send steering instruction" : "Send message"}
          className="pixar-btn inline-flex h-11 w-11 shrink-0 items-center justify-center rounded-full"
          style={
            disabled || submitting || !value.trim()
              ? {
                  backgroundColor: "var(--bg-hover)",
                  color: "var(--text-secondary)",
                  boxShadow: "none",
                  cursor: "not-allowed",
                }
              : effectiveSteering
                ? {
                    backgroundColor: "var(--status-warn)",
                    color: "#FFFFFF",
                    boxShadow: "var(--shadow-card)",
                  }
                : {
                    backgroundColor: "var(--accent)",
                    backgroundImage: "var(--btn-primary-grad)",
                    color: "#FFFFFF",
                    boxShadow: "var(--shadow-btn-primary)",
                  }
          }
        >
          {effectiveSteering ? <Compass className="h-4.5 w-4.5" /> : <ArrowUp className="h-4.5 w-4.5" />}
        </button>
      </div>
    </div>
  );
}
