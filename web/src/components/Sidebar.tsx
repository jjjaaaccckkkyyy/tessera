import {
  Clock,
  LogOut,
  Moon,
  PanelLeftClose,
  PanelLeftOpen,
  Pencil,
  Play,
  Plus,
  Search,
  Sparkles,
  Sun,
  Trash2,
  Users,
  X,
} from "lucide-react";
import type {
  BotRecord,
  RoutineRecord,
  SseConnectionState,
  ThreadRecord,
  WorkspaceMe,
} from "../types/api";
import { formatInterval, shortId } from "../utils/format";
import { BotAvatar } from "./BotAvatar";
import { BrandMark } from "./BrandMark";
import { SidebarSkeleton } from "./Skeletons";

interface SidebarProps {
  me: WorkspaceMe | null;
  displayNameOverride: string | null;
  bots: BotRecord[];
  threads: ThreadRecord[];
  routines: RoutineRecord[];
  activeThreadId: string | null;
  runningBotIds: Set<string>;
  sseState: SseConnectionState;
  loading: boolean;
  collapsed: boolean;
  mobileOpen: boolean;
  theme: "dark" | "light";
  onToggleCollapse: () => void;
  onCloseMobile: () => void;
  onOpenPalette: () => void;
  onSelectBot: (bot: BotRecord) => void;
  onEditBot: (bot: BotRecord) => void;
  onNewBot: () => void;
  onSeedBots: () => void;
  onSelectThread: (threadId: string) => void;
  onNewGroup: () => void;
  onDeleteThread: (thread: ThreadRecord) => void;
  onNewRoutine: () => void;
  onToggleRoutine: (routine: RoutineRecord) => void;
  onRunRoutine: (routine: RoutineRecord) => void;
  onDeleteRoutine: (routine: RoutineRecord) => void;
  onEditProfile: () => void;
  onToggleTheme: () => void;
  onLogout: () => void;
}

const SSE_META: Record<SseConnectionState, { label: string; color: string; bg: string; ink: string }> = {
  live: { label: "Live", color: "var(--status-live)", bg: "var(--pastel-mint)", ink: "var(--pastel-mint-ink)" },
  refreshing: { label: "Syncing", color: "var(--status-warn)", bg: "var(--pastel-butter)", ink: "var(--pastel-butter-ink)" },
  connecting: { label: "Joining", color: "var(--status-warn)", bg: "var(--pastel-butter)", ink: "var(--pastel-butter-ink)" },
  reconnecting: { label: "Reconnecting", color: "var(--status-warn)", bg: "var(--pastel-butter)", ink: "var(--pastel-butter-ink)" },
  error: { label: "Offline", color: "var(--status-error)", bg: "var(--pastel-rose)", ink: "var(--pastel-rose-ink)" },
  idle: { label: "Idle", color: "var(--text-muted)", bg: "var(--bg-hover)", ink: "var(--text-secondary)" },
};

export function Sidebar({
  me,
  displayNameOverride,
  bots,
  threads,
  routines,
  activeThreadId,
  runningBotIds,
  sseState,
  loading,
  collapsed,
  mobileOpen,
  theme,
  onToggleCollapse,
  onCloseMobile,
  onOpenPalette,
  onSelectBot,
  onEditBot,
  onNewBot,
  onSeedBots,
  onSelectThread,
  onNewGroup,
  onDeleteThread,
  onNewRoutine,
  onToggleRoutine,
  onRunRoutine,
  onDeleteRoutine,
  onEditProfile,
  onToggleTheme,
  onLogout,
}: SidebarProps) {
  const botMap = new Map(bots.map((b) => [b.botId, b]));
  const groupThreads = threads.filter((t) => t.kind === "group");
  const activeThread = threads.find((t) => t.threadId === activeThreadId) ?? null;
  const activeDirectBotId =
    activeThread?.kind === "direct" ? activeThread.participantBotIds[0] ?? null : null;

  const statusInfo = SSE_META[sseState];
  const userLabel = displayNameOverride || me?.agentName || shortId(me?.sub, 12);

  const innerContent = (isCompact: boolean) => (
    <div
      className="flex h-full flex-col border-r"
      style={{
        backgroundColor: "var(--bg-surface)",
        borderColor: "var(--border-hairline)",
        color: "var(--text-primary)",
      }}
    >
      {/* Brand header */}
      <div className="flex h-16 shrink-0 items-center justify-between px-4">
        <div className={`flex min-w-0 items-center gap-2.5 ${isCompact ? "w-full justify-center" : ""}`}>
          <BrandMark size="sm" />
          {!isCompact && (
            <span className="font-display truncate text-[19px] font-semibold tracking-tight">
              Tessera
            </span>
          )}
        </div>
        {!isCompact && (
          <div className="flex items-center gap-1">
            <button
              type="button"
              onClick={onToggleCollapse}
              className="hidden h-8 w-8 items-center justify-center rounded-xl transition-colors hover:bg-[var(--bg-hover)] lg:inline-flex"
              style={{ color: "var(--text-secondary)" }}
              aria-label="Collapse sidebar"
              title="Collapse sidebar"
            >
              <PanelLeftClose className="h-4 w-4" />
            </button>
            <button
              type="button"
              onClick={onCloseMobile}
              className="inline-flex h-8 w-8 items-center justify-center rounded-xl transition-colors hover:bg-[var(--bg-hover)] lg:hidden"
              style={{ color: "var(--text-secondary)" }}
              aria-label="Close sidebar"
            >
              <X className="h-4 w-4" />
            </button>
          </div>
        )}
      </div>

      {/* Compact controls */}
      {isCompact && (
        <div className="flex flex-col items-center gap-2 pb-2">
          <button
            type="button"
            onClick={onToggleCollapse}
            className="inline-flex h-9 w-9 items-center justify-center rounded-xl transition-colors hover:bg-[var(--bg-hover)]"
            style={{ color: "var(--text-secondary)" }}
            aria-label="Expand sidebar"
            title="Expand sidebar"
          >
            <PanelLeftOpen className="h-4 w-4" />
          </button>
          <button
            type="button"
            onClick={onOpenPalette}
            className="inline-flex h-9 w-9 items-center justify-center rounded-xl transition-colors hover:bg-[var(--bg-hover)]"
            style={{ color: "var(--text-secondary)" }}
            aria-label="Open command palette"
            title="Search (⌘K)"
          >
            <Search className="h-4 w-4" />
          </button>
        </div>
      )}

      {/* Search button */}
      {!isCompact && (
        <div className="shrink-0 px-3 pb-3">
          <button
            type="button"
            onClick={onOpenPalette}
            className="pixar-btn flex w-full items-center gap-2.5 rounded-2xl border px-3 py-2 text-[13.5px] font-semibold"
            style={{
              backgroundColor: "var(--bg-elevated)",
              borderColor: "var(--border-hairline)",
              color: "var(--text-secondary)",
              boxShadow: "var(--shadow-card)",
            }}
          >
            <Search className="h-4 w-4 shrink-0" style={{ color: "var(--text-muted)" }} />
            <span className="flex-1 text-left">Search…</span>
            <kbd
              className="rounded-lg px-1.5 py-0.5 text-[12px] font-bold"
              style={{
                backgroundColor: "var(--pastel-lavender)",
                color: "var(--pastel-lavender-ink)",
              }}
            >
              ⌘K
            </kbd>
          </button>
        </div>
      )}

      {/* Scrollable nav */}
      <div className="min-h-0 flex-1 overflow-y-auto px-3 py-1">
        {loading && !isCompact ? (
          <SidebarSkeleton />
        ) : isCompact ? (
          <div className="flex flex-col items-center gap-2.5 py-2">
            {bots.map((bot) => (
              <button
                key={bot.botId}
                type="button"
                onClick={() => onSelectBot(bot)}
                title={`${bot.name} (@${bot.handle})`}
                className="rounded-2xl p-1 transition-colors"
                style={{
                  backgroundColor: activeDirectBotId === bot.botId ? "var(--bg-active)" : "transparent",
                }}
              >
                <BotAvatar
                  name={bot.name}
                  color={bot.avatarColor}
                  size="sm"
                  running={runningBotIds.has(bot.botId)}
                />
              </button>
            ))}
          </div>
        ) : (
          <div className="space-y-6 py-1">
            {/* Teammates */}
            <section aria-label="Teammates">
              <div className="mb-2 flex items-center justify-between px-2">
                <span
                  className="text-[12px] font-extrabold tracking-wide"
                  style={{ color: "var(--text-secondary)" }}
                >
                  Teammates
                </span>
                <button
                  type="button"
                  onClick={onNewBot}
                  className="inline-flex h-7 w-7 items-center justify-center rounded-xl transition-colors hover:bg-[var(--bg-hover)]"
                  style={{ color: "var(--text-secondary)" }}
                  aria-label="New bot"
                  title="New teammate"
                >
                  <Plus className="h-4 w-4" />
                </button>
              </div>
              {bots.length === 0 ? (
                <button
                  type="button"
                  onClick={onSeedBots}
                  className="pixar-btn flex w-full items-center justify-center gap-2 rounded-2xl border px-3 py-2.5 text-[13px] font-bold"
                  style={{
                    backgroundColor: "var(--pastel-sky)",
                    borderColor: "var(--pastel-sky-border)",
                    color: "var(--pastel-sky-ink)",
                  }}
                >
                  <Sparkles className="h-4 w-4" />
                  Add starter teammates
                </button>
              ) : (
                <ul className="m-0 list-none space-y-1 p-0">
                  {bots.map((bot) => {
                    const isActive = activeDirectBotId === bot.botId;
                    const isRunning = runningBotIds.has(bot.botId);
                    return (
                      <li key={bot.botId} className="group relative">
                        <button
                          type="button"
                          onClick={() => {
                            onSelectBot(bot);
                            onCloseMobile();
                          }}
                          className="flex w-full items-center gap-3 rounded-2xl border px-2.5 py-2 text-left transition-colors"
                          style={{
                            backgroundColor: isActive ? "var(--bg-active)" : "transparent",
                            borderColor: isActive ? "var(--accent-border)" : "transparent",
                            boxShadow: isActive ? "var(--shadow-card)" : "none",
                          }}
                        >
                          <BotAvatar
                            name={bot.name}
                            color={bot.avatarColor}
                            size="sm"
                            running={isRunning}
                          />
                          <div className="min-w-0 flex-1 pr-7">
                            <div
                              className="truncate text-[14px] leading-tight font-bold"
                              style={{ color: "var(--text-primary)" }}
                            >
                              {bot.name}
                            </div>
                            <div
                              className="truncate text-[12px] leading-tight font-medium"
                              style={{ color: "var(--text-muted)" }}
                            >
                              @{bot.handle}
                            </div>
                          </div>
                        </button>
                        <button
                          type="button"
                          onClick={() => onEditBot(bot)}
                          aria-label={`Edit ${bot.name}`}
                          title="Edit teammate"
                          className="absolute top-1/2 right-2 -translate-y-1/2 rounded-lg p-1.5 opacity-0 transition-opacity group-hover:opacity-100 focus:opacity-100 hover:bg-[var(--bg-elevated)]"
                          style={{ color: "var(--text-secondary)" }}
                        >
                          <Pencil className="h-3.5 w-3.5" />
                        </button>
                      </li>
                    );
                  })}
                </ul>
              )}
            </section>

            {/* Group Chats */}
            <section aria-label="Group chats">
              <div className="mb-2 flex items-center justify-between px-2">
                <span
                  className="text-[12px] font-extrabold tracking-wide"
                  style={{ color: "var(--text-secondary)" }}
                >
                  Group chats
                </span>
                <button
                  type="button"
                  onClick={onNewGroup}
                  disabled={bots.length < 2}
                  className="inline-flex h-7 w-7 items-center justify-center rounded-xl transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-40"
                  style={{ color: "var(--text-secondary)" }}
                  aria-label="New group chat"
                  title={bots.length < 2 ? "Create at least 2 teammates first" : "New group chat"}
                >
                  <Plus className="h-4 w-4" />
                </button>
              </div>
              {groupThreads.length === 0 ? (
                <p className="m-0 px-2 py-1 text-[13px]" style={{ color: "var(--text-muted)" }}>
                  No group chats yet
                </p>
              ) : (
                <ul className="m-0 list-none space-y-1 p-0">
                  {groupThreads.map((thread) => {
                    const isActive = activeThreadId === thread.threadId;
                    const participants = thread.participantBotIds
                      .slice(0, 3)
                      .map((id) => botMap.get(id))
                      .filter((b): b is BotRecord => Boolean(b));
                    return (
                      <li key={thread.threadId} className="group relative">
                        <button
                          type="button"
                          onClick={() => {
                            onSelectThread(thread.threadId);
                            onCloseMobile();
                          }}
                          className="flex w-full items-center gap-2.5 rounded-2xl border px-2.5 py-2 text-left transition-colors"
                          style={{
                            backgroundColor: isActive ? "var(--pastel-coral)" : "transparent",
                            borderColor: isActive ? "var(--pastel-coral-border)" : "transparent",
                            boxShadow: isActive ? "var(--shadow-card)" : "none",
                          }}
                        >
                          <div className="flex shrink-0 -space-x-2">
                            {participants.length > 0 ? (
                              participants.map((p) => (
                                <span
                                  key={p.botId}
                                  className="rounded-[8px] border-2"
                                  style={{ borderColor: isActive ? "var(--pastel-coral)" : "var(--bg-surface)" }}
                                >
                                  <BotAvatar name={p.name} color={p.avatarColor} size="xs" />
                                </span>
                              ))
                            ) : (
                              <span
                                className="flex h-7 w-7 items-center justify-center rounded-[10px]"
                                style={{
                                  backgroundColor: "var(--pastel-coral)",
                                  color: "var(--pastel-coral-ink)",
                                }}
                              >
                                <Users className="h-3.5 w-3.5" />
                              </span>
                            )}
                          </div>
                          <div className="min-w-0 flex-1 pr-7">
                            <div
                              className="truncate text-[14px] leading-tight font-bold"
                              style={{ color: isActive ? "var(--pastel-coral-ink)" : "var(--text-primary)" }}
                            >
                              {thread.title}
                            </div>
                            <div
                              className="truncate text-[12px] leading-tight font-medium"
                              style={{ color: isActive ? "var(--pastel-coral-ink)" : "var(--text-muted)" }}
                            >
                              {thread.participantBotIds.length} teammates
                            </div>
                          </div>
                        </button>
                        <button
                          type="button"
                          onClick={() => onDeleteThread(thread)}
                          aria-label={`Delete ${thread.title}`}
                          title="Delete group"
                          className="absolute top-1/2 right-2 -translate-y-1/2 rounded-lg p-1.5 opacity-0 transition-opacity group-hover:opacity-100 focus:opacity-100 hover:bg-[var(--bg-elevated)]"
                          style={{ color: "var(--text-secondary)" }}
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </button>
                      </li>
                    );
                  })}
                </ul>
              )}
            </section>

            {/* Routines */}
            <section aria-label="Routines">
              <div className="mb-2 flex items-center justify-between px-2">
                <span
                  className="text-[12px] font-extrabold tracking-wide"
                  style={{ color: "var(--text-secondary)" }}
                >
                  Routines
                </span>
                <button
                  type="button"
                  onClick={onNewRoutine}
                  disabled={bots.length === 0 || threads.length === 0}
                  className="inline-flex h-7 w-7 items-center justify-center rounded-xl transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-40"
                  style={{ color: "var(--text-secondary)" }}
                  aria-label="New routine"
                  title="New routine"
                >
                  <Plus className="h-4 w-4" />
                </button>
              </div>
              {routines.length === 0 ? (
                <p className="m-0 px-2 py-1 text-[13px]" style={{ color: "var(--text-muted)" }}>
                  No routines yet
                </p>
              ) : (
                <ul className="m-0 list-none space-y-1 p-0">
                  {routines.map((routine) => {
                    const bot = botMap.get(routine.botId);
                    return (
                      <li
                        key={routine.routineId}
                        className="group rounded-2xl px-2.5 py-2 transition-colors hover:bg-[var(--bg-hover)]"
                      >
                        <div className="flex items-center gap-2">
                          <span
                            className="flex h-6 w-6 shrink-0 items-center justify-center rounded-lg"
                            style={{
                              backgroundColor: routine.enabled ? "var(--pastel-butter)" : "var(--bg-hover)",
                              color: routine.enabled ? "var(--pastel-butter-ink)" : "var(--text-muted)",
                            }}
                          >
                            <Clock className="h-3.5 w-3.5" />
                          </span>
                          <div className="min-w-0 flex-1">
                            <div
                              className="truncate text-[13.5px] leading-tight font-bold"
                              style={{
                                color: routine.enabled ? "var(--text-primary)" : "var(--text-secondary)",
                              }}
                            >
                              {routine.name}
                            </div>
                            <div
                              className="truncate text-[12px] leading-tight"
                              style={{ color: "var(--text-muted)" }}
                            >
                              Every {formatInterval(routine.intervalSecs)}
                              {bot ? ` · ${bot.name}` : ""}
                            </div>
                          </div>
                          <button
                            type="button"
                            role="switch"
                            aria-checked={routine.enabled}
                            aria-label={`${routine.enabled ? "Disable" : "Enable"} ${routine.name}`}
                            onClick={() => onToggleRoutine(routine)}
                            className="relative h-5 w-9 shrink-0 rounded-full transition-colors"
                            style={{
                              backgroundColor: routine.enabled ? "var(--status-live)" : "var(--border-strong)",
                            }}
                          >
                            <span
                              className="block h-3.5 w-3.5 rounded-full bg-white shadow-sm transition-transform"
                              style={{
                                transform: routine.enabled ? "translateX(19px)" : "translateX(3px)",
                              }}
                            />
                          </button>
                        </div>
                        <div className="mt-1 hidden items-center justify-end gap-1 group-hover:flex group-focus-within:flex">
                          <button
                            type="button"
                            onClick={() => onRunRoutine(routine)}
                            aria-label={`Run ${routine.name} now`}
                            title="Run now"
                            className="inline-flex items-center gap-1 rounded-lg px-2 py-0.5 text-[12px] font-semibold hover:bg-[var(--bg-elevated)]"
                            style={{ color: "var(--accent-text)" }}
                          >
                            <Play className="h-3 w-3" />
                            Run
                          </button>
                          <button
                            type="button"
                            onClick={() => onDeleteRoutine(routine)}
                            aria-label={`Delete ${routine.name}`}
                            title="Delete routine"
                            className="inline-flex h-6 w-6 items-center justify-center rounded-lg hover:bg-[var(--bg-elevated)]"
                            style={{ color: "var(--text-secondary)" }}
                          >
                            <Trash2 className="h-3 w-3" />
                          </button>
                        </div>
                      </li>
                    );
                  })}
                </ul>
              )}
            </section>
          </div>
        )}
      </div>

      {/* Footer */}
      <div
        className="shrink-0 border-t px-3 py-3"
        style={{ borderColor: "var(--border-hairline)" }}
      >
        {isCompact ? (
          <div className="flex flex-col items-center gap-2">
            <span
              className="h-2.5 w-2.5 rounded-full"
              style={{ backgroundColor: statusInfo.color }}
              title={`Stream: ${statusInfo.label}`}
            />
            <button
              type="button"
              onClick={onToggleTheme}
              aria-label={theme === "dark" ? "Light" : "Dark"}
              className="inline-flex h-8 w-8 items-center justify-center rounded-xl hover:bg-[var(--bg-hover)]"
              style={{ color: "var(--text-secondary)" }}
            >
              {theme === "dark" ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
            </button>
          </div>
        ) : (
          <div className="space-y-2">
            <div className="flex items-center justify-between gap-2 px-1">
              <button
                type="button"
                onClick={onEditProfile}
                className="min-w-0 flex-1 truncate text-left text-[14px] font-bold hover:underline"
                style={{ color: "var(--text-primary)" }}
                title="Edit profile"
              >
                {userLabel}
              </button>
              <span
                className="inline-flex shrink-0 items-center gap-1.5 rounded-full px-2.5 py-0.5 text-[12px] font-bold"
                style={{ backgroundColor: statusInfo.bg, color: statusInfo.ink }}
                title={`Connection: ${statusInfo.label}`}
              >
                <span
                  className="h-2 w-2 rounded-full"
                  style={{ backgroundColor: statusInfo.color }}
                />
                {statusInfo.label}
              </span>
            </div>
            <div className="flex items-center gap-1.5">
              <button
                type="button"
                onClick={onToggleTheme}
                className="pixar-btn inline-flex flex-1 items-center justify-center gap-1.5 rounded-xl border px-2.5 py-1.5 text-[12.5px] font-bold"
                style={{
                  backgroundColor: "var(--bg-elevated)",
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-secondary)",
                }}
              >
                {theme === "dark" ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
                {theme === "dark" ? "Light" : "Dark"}
              </button>
              <button
                type="button"
                onClick={onLogout}
                className="pixar-btn inline-flex flex-1 items-center justify-center gap-1.5 rounded-xl border px-2.5 py-1.5 text-[12.5px] font-bold"
                style={{
                  backgroundColor: "var(--bg-elevated)",
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-secondary)",
                }}
              >
                <LogOut className="h-3.5 w-3.5" />
                Sign out
              </button>
            </div>
          </div>
        )}
      </div>
    </div>
  );

  return (
    <>
      <aside
        className={`hidden shrink-0 lg:block ${collapsed ? "w-16" : "w-64"}`}
        aria-label="Workspace navigation"
      >
        {innerContent(collapsed)}
      </aside>

      {mobileOpen && (
        <div className="fixed inset-0 z-40 flex lg:hidden" role="dialog" aria-modal="true">
          <button
            type="button"
            aria-label="Close navigation"
            onClick={onCloseMobile}
            className="absolute inset-0"
            style={{ backgroundColor: "var(--backdrop)" }}
          />
          <aside className="relative z-10 h-full w-72 max-w-[85vw]">
            {innerContent(false)}
          </aside>
        </div>
      )}
    </>
  );
}
