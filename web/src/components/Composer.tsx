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
import { findActiveMention, shortId } from "../utils/format";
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

  // Auto-grow textarea between 24px and 240px.
  useEffect(() => {
    const el = textareaRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${Math.min(240, Math.max(24, el.scrollHeight))}px`;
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
        role: `Ping all ${bots.length} bots`,
        color: "#6366f1",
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
    // Clear immediately so typing into the steering composer while the send
    // request is still in-flight is never wiped when the ack arrives.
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
    <div className="relative mx-auto w-full max-w-3xl px-4 pb-3 pt-1">
      {/* Mention Autocomplete Popover */}
      {activeMention && mentionOptions.length > 0 && (
        <div
          role="listbox"
          aria-label="Mention a teammate"
          className="absolute right-4 bottom-full left-4 z-30 mb-1.5 overflow-hidden rounded-lg border"
          style={{
            backgroundColor: "var(--bg-surface)",
            borderColor: "var(--border-strong)",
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
              className="flex w-full items-center gap-2.5 px-3 py-2 text-left transition-colors"
              style={{
                backgroundColor: idx === selectedIndex ? "var(--bg-hover)" : "transparent",
              }}
            >
              <BotAvatar name={opt.name} color={opt.color} size="sm" />
              <div className="min-w-0 flex-1">
                <div className="flex items-center gap-1.5">
                  <span className="truncate text-[13px] font-medium" style={{ color: "var(--text-primary)" }}>
                    {opt.name}
                  </span>
                  <span className="font-mono text-[11px]" style={{ color: "var(--accent-hover)" }}>
                    @{opt.handle}
                  </span>
                </div>
                <div className="truncate text-[11.5px]" style={{ color: "var(--text-muted)" }}>
                  {opt.role}
                </div>
              </div>
              {idx === selectedIndex && (
                <CornerDownLeft className="h-3.5 w-3.5 shrink-0" style={{ color: "var(--text-muted)" }} />
              )}
            </button>
          ))}
        </div>
      )}

      {/* Mid-Turn Steering Mode Banner */}
      {hasRunning && (
        <div
          className="mb-1.5 flex flex-wrap items-center justify-between gap-2 rounded-lg border px-2.5 py-1.5 text-[12px]"
          style={{
            backgroundColor: effectiveSteering ? "var(--accent-soft)" : "var(--bg-surface)",
            borderColor: effectiveSteering
              ? "color-mix(in srgb, var(--accent) 40%, transparent)"
              : "var(--border-hairline)",
          }}
        >
          <div className="flex min-w-0 items-center gap-2">
            <Compass
              className="h-3.5 w-3.5 shrink-0"
              style={{ color: effectiveSteering ? "var(--accent-hover)" : "var(--text-secondary)" }}
            />
            <span className="truncate" style={{ color: "var(--text-primary)" }}>
              {effectiveSteering ? (
                <>
                  Steering active turn{" "}
                  <span className="font-mono text-[11px]" style={{ color: "var(--text-secondary)" }}>
                    @{activeSteerTarget?.botHandle || "bot"} · {shortId(activeSteerTarget?.generationId, 10)}
                  </span>
                </>
              ) : (
                "Turn running — sending will queue a new turn"
              )}
            </span>
            {runningGenerations.length > 1 && effectiveSteering && (
              <select
                aria-label="Select running generation to steer"
                value={activeSteerTarget?.generationId ?? ""}
                onChange={(e) => setSelectedSteerGenId(e.target.value)}
                className="rounded border px-1.5 py-0.5 font-mono text-[11px]"
                style={{
                  backgroundColor: "var(--bg-elevated)",
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-primary)",
                }}
              >
                {runningGenerations.map((g) => (
                  <option key={g.key} value={g.generationId ?? ""}>
                    @{g.botHandle || "bot"} ({shortId(g.generationId, 8)})
                  </option>
                ))}
              </select>
            )}
          </div>
          <button
            type="button"
            onClick={() => setSteerMode((v) => !v)}
            className="shrink-0 rounded border px-2 py-0.5 text-[11.5px] font-medium transition-colors"
            style={{
              backgroundColor: "var(--bg-elevated)",
              borderColor: "var(--border-strong)",
              color: "var(--text-primary)",
            }}
          >
            {effectiveSteering ? "New turn instead" : "Steer running"}
          </button>
        </div>
      )}

      {/* Composer Box */}
      <div
        className="flex items-end gap-2 rounded-xl border px-3 py-2.5 transition-colors"
        style={{
          backgroundColor: "var(--bg-elevated)",
          borderColor: effectiveSteering ? "var(--accent)" : "var(--border-hairline)",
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
              ? "Steer the running turn… (Enter to inject guidance)"
              : placeholder || (isGroup ? "Message the group… use @handle to route" : "Write a message…")
          }
          className="max-h-60 min-h-[24px] flex-1 resize-none border-0 bg-transparent p-0 text-[13.5px] leading-relaxed outline-none placeholder:opacity-70"
          style={{ color: "var(--text-primary)" }}
          aria-label={effectiveSteering ? "Steer running generation" : "Message composer"}
        />
        <button
          type="button"
          onClick={() => void handleSubmit()}
          disabled={disabled || submitting || !value.trim()}
          aria-label={effectiveSteering ? "Send steering instruction" : "Send message"}
          className="inline-flex h-8 w-8 shrink-0 items-center justify-center rounded-lg transition-opacity disabled:opacity-35"
          style={{
            backgroundColor: "var(--accent)",
            color: "var(--accent-ink)",
          }}
        >
          {effectiveSteering ? <Compass className="h-4 w-4" /> : <ArrowUp className="h-4 w-4" />}
        </button>
      </div>
      <div
        className="mt-1.5 hidden items-center justify-between px-1 font-mono text-[10.5px] sm:flex"
        style={{ color: "var(--text-muted)" }}
      >
        <span>
          Enter to {effectiveSteering ? "steer" : "send"} · Shift+Enter newline · @ to mention
        </span>
        <span>⌘K palette · ? shortcuts</span>
      </div>
    </div>
  );
}
