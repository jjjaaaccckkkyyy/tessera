import { useEffect, useRef } from "react";
import { Menu, PanelRight, Plus, Sparkles, Users } from "lucide-react";
import type { ThreadBubble } from "../stream/reducer";
import type { BotRecord, ThreadRecord, WorkspaceMe } from "../types/api";
import { PASTEL_TONES } from "../utils/format";
import { BotAvatar } from "./BotAvatar";
import { BrandMark } from "./BrandMark";
import { Composer } from "./Composer";
import { ErrorBanner } from "./ErrorBanner";
import { MessageBubble } from "./MessageBubble";
import { MessageListSkeleton } from "./Skeletons";

interface ThreadViewProps {
  me: WorkspaceMe | null;
  thread: ThreadRecord | null;
  bots: BotRecord[];
  bubbles: ThreadBubble[];
  loading: boolean;
  error: string | null;
  draft: string;
  runningGenerations: ThreadBubble[];
  selectedGenerationId: string | null;
  activityOpen: boolean;
  onDraftChange: (value: string) => void;
  onSend: (text: string) => Promise<void>;
  onSteer: (generationId: string, text: string) => Promise<void>;
  onSelectBubble: (generationId: string | null) => void;
  onOpenMobileSidebar: () => void;
  onToggleActivity: () => void;
  onRetryLoad: () => void;
  onDismissError: () => void;
  onSeedBots: () => void;
  onNewBot: () => void;
  hasAnyBots: boolean;
}

export function ThreadView({
  thread,
  bots,
  bubbles,
  loading,
  error,
  draft,
  runningGenerations,
  selectedGenerationId,
  activityOpen,
  onDraftChange,
  onSend,
  onSteer,
  onSelectBubble,
  onOpenMobileSidebar,
  onToggleActivity,
  onRetryLoad,
  onDismissError,
  onSeedBots,
  onNewBot,
  hasAnyBots,
}: ThreadViewProps) {
  const scrollEndRef = useRef<HTMLDivElement | null>(null);
  const botMap = new Map(bots.map((b) => [b.botId, b]));

  const participants = thread
    ? thread.participantBotIds
        .map((id) => botMap.get(id))
        .filter((b): b is BotRecord => Boolean(b))
    : [];

  const primaryBot = thread?.kind === "direct" ? participants[0] ?? null : null;
  const lastBubbleTextLen = bubbles.length > 0 ? bubbles[bubbles.length - 1].text.length : 0;

  useEffect(() => {
    scrollEndRef.current?.scrollIntoView({ behavior: "auto", block: "end" });
  }, [thread?.threadId, bubbles.length, lastBubbleTextLen]);

  return (
    <main
      className="flex min-w-0 flex-1 flex-col"
      style={{ backgroundColor: "var(--bg-canvas)" }}
    >
      {/* Clean top header */}
      <header
        className="flex h-16 shrink-0 items-center gap-3 border-b px-4 lg:px-6"
        style={{
          borderColor: "var(--border-hairline)",
          backgroundColor: "var(--bg-canvas)",
        }}
      >
        <button
          type="button"
          onClick={onOpenMobileSidebar}
          aria-label="Open navigation"
          className="inline-flex h-9 w-9 shrink-0 items-center justify-center rounded-xl hover:bg-[var(--bg-hover)] lg:hidden"
          style={{ color: "var(--text-secondary)" }}
        >
          <Menu className="h-5 w-5" />
        </button>

        {thread ? (
          <div className="flex min-w-0 flex-1 items-center gap-3">
            {thread.kind === "direct" && primaryBot ? (
              <BotAvatar
                name={primaryBot.name}
                color={primaryBot.avatarColor}
                size="sm"
                running={runningGenerations.length > 0}
              />
            ) : (
              <span
                className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[11px]"
                style={{
                  backgroundColor: "var(--pastel-coral)",
                  color: "var(--pastel-coral-ink)",
                }}
              >
                <Users className="h-4 w-4" />
              </span>
            )}
            <div className="min-w-0 flex-1">
              <div className="flex items-center gap-2">
                <h1 className="font-display m-0 truncate text-[18px] leading-tight font-semibold">
                  {thread.title}
                </h1>
                {primaryBot && (
                  <span
                    className="hidden shrink-0 rounded-full px-2.5 py-0.5 text-[12px] font-bold sm:inline"
                    style={{
                      backgroundColor: "var(--pastel-sky)",
                      color: "var(--pastel-sky-ink)",
                    }}
                  >
                    @{primaryBot.handle}
                  </span>
                )}
              </div>
              {thread.kind === "group" ? (
                <div
                  className="truncate text-[12px] font-semibold"
                  style={{ color: "var(--text-muted)" }}
                >
                  {participants.map((p) => `@${p.handle}`).join(" · ") || "No participants"}
                </div>
              ) : primaryBot?.role ? (
                <div
                  className="truncate text-[12px] font-semibold"
                  style={{ color: "var(--text-muted)" }}
                >
                  {primaryBot.role}
                </div>
              ) : null}
            </div>
          </div>
        ) : (
          <div className="font-display min-w-0 flex-1 text-[17px] font-semibold" style={{ color: "var(--text-secondary)" }}>
            Tessera
          </div>
        )}

        <button
          type="button"
          onClick={onToggleActivity}
          aria-label="Toggle activity drawer"
          aria-pressed={activityOpen}
          className="pixar-btn inline-flex h-9 shrink-0 items-center gap-2 rounded-full border px-3.5 text-[13px] font-bold"
          style={{
            borderColor: activityOpen ? "var(--pastel-lavender-border)" : "var(--border-hairline)",
            backgroundColor: activityOpen ? "var(--pastel-lavender)" : "var(--bg-elevated)",
            color: activityOpen ? "var(--pastel-lavender-ink)" : "var(--text-secondary)",
            boxShadow: "var(--shadow-card)",
          }}
          title="Activity (⌘.)"
        >
          {runningGenerations.length > 0 && (
            <span
              className="h-2 w-2 rounded-full"
              style={{ backgroundColor: "var(--status-live)" }}
            />
          )}
          <PanelRight className="h-4 w-4" />
          <span className="hidden sm:inline">Activity</span>
        </button>
      </header>

      {error && (
        <div className="mx-auto w-full max-w-2xl px-5 pt-4">
          <ErrorBanner message={error} onRetry={onRetryLoad} onDismiss={onDismissError} />
        </div>
      )}

      {/* Timeline */}
      <div className="min-h-0 flex-1 overflow-y-auto">
        {!thread ? (
          <div className="mx-auto flex h-full max-w-md flex-col items-center justify-center px-6 text-center">
            <BrandMark size="lg" className="mb-5" />
            <h2 className="font-display m-0 text-[24px] font-semibold">
              {hasAnyBots ? "Pick a teammate to chat" : "Welcome to Tessera"}
            </h2>
            <p className="mt-2 mb-6 text-[15px]" style={{ color: "var(--text-secondary)" }}>
              {hasAnyBots
                ? "Choose a teammate or group chat on the left to start a conversation."
                : "Start with three friendly teammates or create your own custom companion."}
            </p>
            {hasAnyBots ? (
              <button
                type="button"
                onClick={onNewBot}
                className="pixar-btn inline-flex items-center gap-2 rounded-full px-5 py-2.5 text-[14px] font-bold"
                style={{
                  backgroundColor: "var(--accent)",
                  color: "var(--accent-ink)",
                  boxShadow: "var(--shadow-btn-primary)",
                }}
              >
                <Plus className="h-4 w-4" />
                New teammate
              </button>
            ) : (
              <div className="flex flex-wrap items-center justify-center gap-3">
                <button
                  type="button"
                  onClick={onSeedBots}
                  className="pixar-btn inline-flex items-center gap-2 rounded-full px-5 py-2.5 text-[14px] font-bold"
                  style={{
                    backgroundColor: "var(--accent)",
                    color: "var(--accent-ink)",
                    boxShadow: "var(--shadow-btn-primary)",
                  }}
                >
                  <Sparkles className="h-4 w-4" />
                  Add starter teammates
                </button>
                <button
                  type="button"
                  onClick={onNewBot}
                  className="pixar-btn rounded-full border px-4 py-2.5 text-[14px] font-bold"
                  style={{
                    backgroundColor: "var(--bg-elevated)",
                    borderColor: "var(--border-hairline)",
                    color: "var(--text-secondary)",
                  }}
                >
                  Create custom
                </button>
              </div>
            )}
          </div>
        ) : loading ? (
          <MessageListSkeleton />
        ) : bubbles.length === 0 ? (
          <div className="mx-auto flex h-full max-w-xl flex-col items-center justify-center px-6 py-8 text-center">
            {primaryBot ? (
              <>
                <BotAvatar
                  name={primaryBot.name}
                  color={primaryBot.avatarColor}
                  size="lg"
                  className="mb-4"
                />
                <h2 className="font-display m-0 text-[24px] font-semibold">{primaryBot.name}</h2>
                <div className="mt-1.5 flex items-center gap-2">
                  <span
                    className="rounded-full px-2.5 py-0.5 text-[12px] font-bold"
                    style={{
                      backgroundColor: "var(--pastel-sky)",
                      color: "var(--pastel-sky-ink)",
                    }}
                  >
                    @{primaryBot.handle}
                  </span>
                  {primaryBot.role && (
                    <span
                      className="rounded-full px-2.5 py-0.5 text-[12px] font-bold"
                      style={{
                        backgroundColor: "var(--pastel-butter)",
                        color: "var(--pastel-butter-ink)",
                      }}
                    >
                      {primaryBot.role}
                    </span>
                  )}
                </div>
                {primaryBot.instructions && (
                  <p className="mt-4 mb-6 max-w-md text-[15px]" style={{ color: "var(--text-secondary)" }}>
                    {primaryBot.instructions}
                  </p>
                )}
              </>
            ) : (
              <>
                <span
                  className="mb-4 flex h-14 w-14 items-center justify-center rounded-[20px]"
                  style={{
                    backgroundColor: "var(--pastel-coral)",
                    color: "var(--pastel-coral-ink)",
                    boxShadow: "var(--shadow-card)",
                  }}
                >
                  <Users className="h-7 w-7" />
                </span>
                <h2 className="font-display m-0 text-[24px] font-semibold">{thread.title}</h2>
                <p className="mt-2 mb-6 max-w-md text-[15px]" style={{ color: "var(--text-secondary)" }}>
                  Mention teammates with <strong>@handle</strong> or <strong>@everyone</strong> to start a group chat.
                </p>
              </>
            )}

            {/* Multi-color pastel quick-launch skill cards */}
            {primaryBot && primaryBot.skills.length > 0 && (
              <div className="grid w-full max-w-lg grid-cols-1 gap-3 sm:grid-cols-2">
                {primaryBot.skills.map((skill, idx) => {
                  const tone = PASTEL_TONES[idx % PASTEL_TONES.length];
                  return (
                    <button
                      key={skill.id}
                      type="button"
                      onClick={() => onDraftChange(skill.promptTemplate)}
                      className="pixar-card rounded-3xl border p-4 text-left"
                      style={{
                        backgroundColor: tone.bg,
                        borderColor: tone.border,
                        color: tone.ink,
                      }}
                    >
                      <div className="font-display text-[15.5px] font-semibold">
                        {skill.name}
                      </div>
                      {skill.description && (
                        <div className="mt-1 text-[13px] leading-snug" style={{ color: "var(--text-secondary)" }}>
                          {skill.description}
                        </div>
                      )}
                    </button>
                  );
                })}
              </div>
            )}
          </div>
        ) : (
          <div className="mx-auto max-w-2xl space-y-5 px-4 py-6 sm:px-6">
            {bubbles.map((bubble) => {
              const bot = bubble.botId
                ? botMap.get(bubble.botId)
                : bubble.botHandle
                  ? bots.find((b) => b.handle === bubble.botHandle)
                  : primaryBot ?? undefined;
              return (
                <MessageBubble
                  key={bubble.key}
                  bubble={bubble}
                  bot={bot}
                  selected={
                    bubble.role === "ai" &&
                    bubble.generationId !== null &&
                    bubble.generationId === selectedGenerationId
                  }
                  onSelect={
                    bubble.role === "ai" && bubble.generationId
                      ? () => onSelectBubble(bubble.generationId)
                      : undefined
                  }
                />
              );
            })}
            <div ref={scrollEndRef} />
          </div>
        )}
      </div>

      {/* Composer */}
      {thread && (
        <Composer
          value={draft}
          onChange={onDraftChange}
          onSend={onSend}
          onSteer={onSteer}
          bots={participants.length > 0 ? participants : bots}
          isGroup={thread.kind === "group"}
          runningGenerations={runningGenerations}
        />
      )}
    </main>
  );
}
