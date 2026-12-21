import { useEffect, useRef } from "react";
import { Menu, PanelRight, Plus, Sparkles, Users } from "lucide-react";
import type { ThreadBubble } from "../stream/reducer";
import type { BotRecord, ThreadRecord, WorkspaceMe } from "../types/api";
import { BotAvatar } from "./BotAvatar";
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
  me,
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
  const routeService = primaryBot?.service || me?.defaultService || "default";
  const routeModel = primaryBot?.model || me?.defaultModel || null;
  const modelPill = routeModel ? `${routeService} · ${routeModel}` : routeService;

  const lastBubbleTextLen = bubbles.length > 0 ? bubbles[bubbles.length - 1].text.length : 0;

  useEffect(() => {
    scrollEndRef.current?.scrollIntoView({ behavior: "auto", block: "end" });
  }, [thread?.threadId, bubbles.length, lastBubbleTextLen]);

  return (
    <main
      className="flex min-w-0 flex-1 flex-col"
      style={{ backgroundColor: "var(--bg-canvas)" }}
    >
      {/* Top Thread Header */}
      <header
        className="flex h-12 shrink-0 items-center gap-2.5 border-b px-3 lg:px-4"
        style={{
          borderColor: "var(--border-hairline)",
          backgroundColor: "var(--bg-canvas)",
        }}
      >
        <button
          type="button"
          onClick={onOpenMobileSidebar}
          aria-label="Open navigation"
          className="inline-flex h-8 w-8 shrink-0 items-center justify-center rounded-md hover:bg-[var(--bg-hover)] lg:hidden"
          style={{ color: "var(--text-secondary)" }}
        >
          <Menu className="h-4 w-4" />
        </button>

        {thread ? (
          <div className="flex min-w-0 flex-1 items-center gap-2.5">
            {thread.kind === "direct" && primaryBot ? (
              <BotAvatar
                name={primaryBot.name}
                color={primaryBot.avatarColor}
                size="sm"
                running={runningGenerations.length > 0}
              />
            ) : (
              <span
                className="flex h-6 w-6 shrink-0 items-center justify-center rounded-[6px]"
                style={{
                  backgroundColor: "var(--bg-elevated)",
                  color: "var(--text-secondary)",
                }}
              >
                <Users className="h-3.5 w-3.5" />
              </span>
            )}
            <div className="min-w-0 flex-1">
              <div className="flex items-center gap-2">
                <h1 className="m-0 truncate text-[13.5px] font-semibold">
                  {thread.title}
                </h1>
                {thread.kind === "group" && (
                  <span
                    className="shrink-0 rounded border px-1.5 py-0 font-mono text-[10px]"
                    style={{
                      borderColor: "var(--border-hairline)",
                      color: "var(--text-muted)",
                    }}
                    title="Maximum bot-to-bot handoff hops"
                  >
                    max {thread.maxHandoffHops} hops
                  </span>
                )}
              </div>
              <div
                className="truncate font-mono text-[10.5px]"
                style={{ color: "var(--text-muted)" }}
              >
                {participants.map((p) => `@${p.handle}`).join(" · ") || "No participants"}
              </div>
            </div>
            {primaryBot && (
              <span
                className="hidden shrink-0 rounded-md border px-2 py-0.5 font-mono text-[11px] sm:inline"
                style={{
                  borderColor: "var(--border-hairline)",
                  backgroundColor: "var(--bg-surface)",
                  color: "var(--text-secondary)",
                }}
              >
                {modelPill}
              </span>
            )}
          </div>
        ) : (
          <div className="min-w-0 flex-1 text-[13px] font-medium" style={{ color: "var(--text-muted)" }}>
            Tessera Workspace
          </div>
        )}

        <button
          type="button"
          onClick={onToggleActivity}
          aria-label="Toggle activity drawer"
          aria-pressed={activityOpen}
          className="inline-flex h-8 shrink-0 items-center gap-1.5 rounded-md border px-2.5 text-[12px] transition-colors hover:bg-[var(--bg-hover)]"
          style={{
            borderColor: activityOpen ? "var(--border-strong)" : "var(--border-hairline)",
            backgroundColor: activityOpen ? "var(--bg-elevated)" : "transparent",
            color: "var(--text-secondary)",
          }}
          title="Toggle Activity (⌘.)"
        >
          <PanelRight className="h-3.5 w-3.5" />
          <span className="hidden sm:inline">Activity</span>
        </button>
      </header>

      {/* Inline Error Banner */}
      {error && (
        <div className="mx-auto w-full max-w-3xl px-4 pt-3">
          <ErrorBanner message={error} onRetry={onRetryLoad} onDismiss={onDismissError} />
        </div>
      )}

      {/* Message Timeline */}
      <div className="min-h-0 flex-1 overflow-y-auto">
        {!thread ? (
          <div className="mx-auto flex h-full max-w-md flex-col items-center justify-center px-6 text-center">
            <div
              className="mb-3 flex h-10 w-10 items-center justify-center rounded-xl font-mono text-[15px] font-bold"
              style={{ backgroundColor: "var(--accent-soft)", color: "var(--accent-hover)" }}
            >
              T
            </div>
            <h2 className="m-0 text-[16px] font-semibold">
              {hasAnyBots ? "Pick a teammate to start" : "Welcome to Tessera"}
            </h2>
            <p className="mt-1.5 mb-5 text-[13px]" style={{ color: "var(--text-secondary)" }}>
              {hasAnyBots
                ? "Select a teammate or group chat from the sidebar, or press ⌘K to jump anywhere."
                : "Add the three starter teammates (Chief, Researcher, Builder) or create your own custom bot."}
            </p>
            {hasAnyBots ? (
              <button
                type="button"
                onClick={onNewBot}
                className="inline-flex items-center gap-1.5 rounded-lg border px-3.5 py-2 text-[13px] font-medium hover:bg-[var(--bg-hover)]"
                style={{
                  borderColor: "var(--border-strong)",
                  color: "var(--text-primary)",
                }}
              >
                <Plus className="h-4 w-4" />
                New teammate
              </button>
            ) : (
              <div className="flex items-center gap-2.5">
                <button
                  type="button"
                  onClick={onSeedBots}
                  className="inline-flex items-center gap-1.5 rounded-lg px-4 py-2 text-[13px] font-medium"
                  style={{
                    backgroundColor: "var(--accent)",
                    color: "var(--accent-ink)",
                  }}
                >
                  <Sparkles className="h-4 w-4" />
                  Add starter teammates
                </button>
                <button
                  type="button"
                  onClick={onNewBot}
                  className="rounded-lg border px-3 py-2 text-[13px]"
                  style={{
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
          <div className="mx-auto flex h-full max-w-lg flex-col items-center justify-center px-6 text-center">
            {primaryBot ? (
              <>
                <BotAvatar name={primaryBot.name} color={primaryBot.avatarColor} size="lg" className="mb-3" />
                <h2 className="m-0 text-[15px] font-semibold">{primaryBot.name}</h2>
                <p className="mt-0.5 mb-0 font-mono text-[11.5px]" style={{ color: "var(--text-muted)" }}>
                  @{primaryBot.handle}
                  {primaryBot.role ? ` · ${primaryBot.role}` : ""}
                </p>
                {primaryBot.instructions && (
                  <p className="mt-2.5 mb-4 max-w-md text-[12.5px]" style={{ color: "var(--text-secondary)" }}>
                    {primaryBot.instructions}
                  </p>
                )}
              </>
            ) : (
              <>
                <h2 className="m-0 text-[15px] font-semibold">{thread.title}</h2>
                <p className="mt-1.5 mb-4 text-[12.5px]" style={{ color: "var(--text-secondary)" }}>
                  Mention teammates with <code className="font-mono">@handle</code> or{" "}
                  <code className="font-mono">@everyone</code> to kick off a multi-bot discussion.
                </p>
              </>
            )}

            {/* Skill quick-launch chips */}
            {primaryBot && primaryBot.skills.length > 0 && (
              <div className="mt-2 flex flex-wrap justify-center gap-2">
                {primaryBot.skills.map((skill) => (
                  <button
                    key={skill.id}
                    type="button"
                    onClick={() => onDraftChange(skill.promptTemplate)}
                    className="rounded-lg border px-3 py-1.5 text-left transition-colors hover:bg-[var(--bg-hover)]"
                    style={{
                      backgroundColor: "var(--bg-surface)",
                      borderColor: "var(--border-hairline)",
                    }}
                  >
                    <div className="text-[12.5px] font-medium" style={{ color: "var(--text-primary)" }}>
                      {skill.name}
                    </div>
                    {skill.description && (
                      <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>
                        {skill.description}
                      </div>
                    )}
                  </button>
                ))}
              </div>
            )}
          </div>
        ) : (
          <div className="mx-auto max-w-3xl space-y-4 px-4 py-5">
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

      {/* Persistent Skill Chips Strip when bot has skills & thread already has messages */}
      {thread && primaryBot && primaryBot.skills.length > 0 && bubbles.length > 0 && (
        <div className="mx-auto flex w-full max-w-3xl flex-wrap gap-1.5 px-4 pb-1">
          {primaryBot.skills.map((skill) => (
            <button
              key={skill.id}
              type="button"
              onClick={() => onDraftChange(skill.promptTemplate)}
              className="rounded-md border px-2 py-0.5 font-mono text-[11px] transition-colors hover:bg-[var(--bg-hover)]"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-surface)",
                color: "var(--text-secondary)",
              }}
              title={skill.description}
            >
              {skill.name}
            </button>
          ))}
        </div>
      )}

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
