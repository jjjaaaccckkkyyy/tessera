import {
  Clock,
  LogOut,
  Moon,
  Pencil,
  Play,
  Plus,
  Search,
  Sparkles,
  Sun,
  Trash2,
  Users,
  X,
  PanelLeftClose,
  PanelLeftOpen,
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

const SSE_META: Record<SseConnectionState, { label: string; color: string }> = {
  live: { label: "Live", color: "var(--status-live)" },
  refreshing: { label: "Refreshing", color: "var(--status-warn)" },
  connecting: { label: "Connecting", color: "var(--status-warn)" },
  reconnecting: { label: "Reconnecting", color: "var(--status-warn)" },
  error: { label: "Offline", color: "var(--status-error)" },
  idle: { label: "Idle", color: "var(--text-muted)" },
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
      {/* Top Brand Header */}
      <div
        className="flex h-12 shrink-0 items-center justify-between border-b px-3"
        style={{ borderColor: "var(--border-hairline)" }}
      >
        <div className={`flex min-w-0 items-center gap-2 ${isCompact ? "justify-center w-full" : ""}`}>
          <span
            className="flex h-6 w-6 shrink-0 items-center justify-center rounded-md font-mono text-[11px] font-bold"
            style={{ backgroundColor: "var(--accent)", color: "var(--accent-ink)" }}
          >
            T
          </span>
          {!isCompact && (
            <span className="truncate text-[13.5px] font-semibold tracking-tight">Tessera</span>
          )}
        </div>
        {!isCompact && (
          <div className="flex items-center gap-1">
            <button
              type="button"
              onClick={onToggleCollapse}
              className="hidden h-7 w-7 items-center justify-center rounded-md transition-colors hover:bg-[var(--bg-hover)] lg:inline-flex"
              style={{ color: "var(--text-secondary)" }}
              aria-label="Collapse sidebar"
              title="Collapse sidebar"
            >
              <PanelLeftClose className="h-4 w-4" />
            </button>
            <button
              type="button"
              onClick={onCloseMobile}
              className="inline-flex h-7 w-7 items-center justify-center rounded-md transition-colors hover:bg-[var(--bg-hover)] lg:hidden"
              style={{ color: "var(--text-secondary)" }}
              aria-label="Close sidebar"
            >
              <X className="h-4 w-4" />
            </button>
          </div>
        )}
      </div>

      {/* Expand button when collapsed */}
      {isCompact && (
        <div className="flex flex-col items-center gap-2 py-2">
          <button
            type="button"
            onClick={onToggleCollapse}
            className="inline-flex h-8 w-8 items-center justify-center rounded-md transition-colors hover:bg-[var(--bg-hover)]"
            style={{ color: "var(--text-secondary)" }}
            aria-label="Expand sidebar"
            title="Expand sidebar"
          >
            <PanelLeftOpen className="h-4 w-4" />
          </button>
          <button
            type="button"
            onClick={onOpenPalette}
            className="inline-flex h-8 w-8 items-center justify-center rounded-md transition-colors hover:bg-[var(--bg-hover)]"
            style={{ color: "var(--text-secondary)" }}
            aria-label="Open command palette"
            title="Search (⌘K)"
          >
            <Search className="h-4 w-4" />
          </button>
        </div>
      )}

      {/* Search / ⌘K button */}
      {!isCompact && (
        <div className="shrink-0 px-2.5 pt-2.5 pb-1">
          <button
            type="button"
            onClick={onOpenPalette}
            className="flex w-full items-center gap-2 rounded-lg border px-2.5 py-1.5 text-[12.5px] transition-colors hover:bg-[var(--bg-hover)]"
            style={{
              backgroundColor: "var(--bg-elevated)",
              borderColor: "var(--border-hairline)",
              color: "var(--text-muted)",
            }}
          >
            <Search className="h-3.5 w-3.5 shrink-0" />
            <span className="flex-1 text-left">Search or jump…</span>
            <kbd
              className="rounded border px-1 py-0 font-mono text-[10px]"
              style={{
                borderColor: "var(--border-strong)",
                color: "var(--text-muted)",
              }}
            >
              ⌘K
            </kbd>
          </button>
        </div>
      )}

      {/* Scrollable Navigation Sections */}
      <div className="min-h-0 flex-1 overflow-y-auto px-2 py-2">
        {loading && !isCompact ? (
          <SidebarSkeleton />
        ) : isCompact ? (
          <div className="flex flex-col items-center gap-2">
            {bots.map((bot) => (
              <button
                key={bot.botId}
                type="button"
                onClick={() => onSelectBot(bot)}
                title={`${bot.name} (@${bot.handle})`}
                className="rounded-lg p-1 transition-colors hover:bg-[var(--bg-hover)]"
                style={{
                  backgroundColor: activeDirectBotId === bot.botId ? "var(--bg-hover)" : "transparent",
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
          <div className="space-y-4">
            {/* Teammates (Bots) */}
            <section aria-label="Teammates">
              <div className="mb-1 flex items-center justify-between px-1.5">
                <span
                  className="text-[11px] font-medium tracking-wider uppercase"
                  style={{ color: "var(--text-muted)" }}
                >
                  Teammates
                </span>
                <button
                  type="button"
                  onClick={onNewBot}
                  className="inline-flex h-5 w-5 items-center justify-center rounded transition-colors hover:bg-[var(--bg-hover)]"
                  style={{ color: "var(--text-secondary)" }}
                  aria-label="New bot"
                  title="New bot"
                >
                  <Plus className="h-3.5 w-3.5" />
                </button>
              </div>
              {bots.length === 0 ? (
                <button
                  type="button"
                  onClick={onSeedBots}
                  className="flex w-full items-center justify-center gap-1.5 rounded-lg border px-2 py-2 text-[12px] font-medium transition-colors hover:bg-[var(--bg-hover)]"
                  style={{
                    borderColor: "var(--border-hairline)",
                    color: "var(--accent-hover)",
                  }}
                >
                  <Sparkles className="h-3.5 w-3.5" />
                  Add starter teammates
                </button>
              ) : (
                <ul className="m-0 list-none space-y-0.5 p-0">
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
                          className="flex w-full items-center gap-2.5 rounded-lg px-2 py-1.5 text-left transition-colors"
                          style={{
                            backgroundColor: isActive ? "var(--bg-hover)" : "transparent",
                          }}
                        >
                          <BotAvatar
                            name={bot.name}
                            color={bot.avatarColor}
                            size="sm"
                            running={isRunning}
                          />
                          <div className="min-w-0 flex-1 pr-6">
                            <div
                              className="truncate text-[13px] font-medium"
                              style={{ color: "var(--text-primary)" }}
                            >
                              {bot.name}
                            </div>
                            <div
                              className="truncate font-mono text-[10.5px]"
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
                          title="Edit bot"
                          className="absolute top-1/2 right-1.5 -translate-y-1/2 rounded p-1 opacity-0 transition-opacity group-hover:opacity-100 focus:opacity-100 hover:bg-[var(--bg-elevated)]"
                          style={{ color: "var(--text-secondary)" }}
                        >
                          <Pencil className="h-3 w-3" />
                        </button>
                      </li>
                    );
                  })}
                </ul>
              )}
            </section>

            {/* Divider */}
            <div className="h-px" style={{ backgroundColor: "var(--border-hairline)" }} />

            {/* Group Chats */}
            <section aria-label="Group chats">
              <div className="mb-1 flex items-center justify-between px-1.5">
                <span
                  className="text-[11px] font-medium tracking-wider uppercase"
                  style={{ color: "var(--text-muted)" }}
                >
                  Group Chats
                </span>
                <button
                  type="button"
                  onClick={onNewGroup}
                  disabled={bots.length < 2}
                  className="inline-flex h-5 w-5 items-center justify-center rounded transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-35"
                  style={{ color: "var(--text-secondary)" }}
                  aria-label="New group chat"
                  title={bots.length < 2 ? "Create at least 2 bots first" : "New group chat"}
                >
                  <Plus className="h-3.5 w-3.5" />
                </button>
              </div>
              {groupThreads.length === 0 ? (
                <p className="m-0 px-2 py-1 text-[12px]" style={{ color: "var(--text-muted)" }}>
                  No group chats yet
                </p>
              ) : (
                <ul className="m-0 list-none space-y-0.5 p-0">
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
                          className="flex w-full items-center gap-2 rounded-lg px-2 py-1.5 text-left transition-colors"
                          style={{
                            backgroundColor: isActive ? "var(--bg-hover)" : "transparent",
                          }}
                        >
                          <div className="flex shrink-0 -space-x-1.5">
                            {participants.length > 0 ? (
                              participants.map((p) => (
                                <span
                                  key={p.botId}
                                  className="rounded-[5px] border"
                                  style={{
                                    borderColor: "var(--bg-surface)",
                                  }}
                                >
                                  <BotAvatar name={p.name} color={p.avatarColor} size="xs" />
                                </span>
                              ))
                            ) : (
                              <span
                                className="flex h-5 w-5 items-center justify-center rounded-[5px]"
                                style={{
                                  backgroundColor: "var(--bg-elevated)",
                                  color: "var(--text-secondary)",
                                }}
                              >
                                <Users className="h-3 w-3" />
                              </span>
                            )}
                          </div>
                          <div className="min-w-0 flex-1 pr-6">
                            <div
                              className="truncate text-[13px] font-medium"
                              style={{ color: "var(--text-primary)" }}
                            >
                              {thread.title}
                            </div>
                            <div
                              className="truncate font-mono text-[10.5px]"
                              style={{ color: "var(--text-muted)" }}
                            >
                              {thread.participantBotIds.length} bots · max {thread.maxHandoffHops}h
                            </div>
                          </div>
                        </button>
                        <button
                          type="button"
                          onClick={() => onDeleteThread(thread)}
                          aria-label={`Delete ${thread.title}`}
                          title="Delete group"
                          className="absolute top-1/2 right-1.5 -translate-y-1/2 rounded p-1 opacity-0 transition-opacity group-hover:opacity-100 focus:opacity-100 hover:bg-[var(--bg-elevated)]"
                          style={{ color: "var(--text-muted)" }}
                        >
                          <Trash2 className="h-3 w-3" />
                        </button>
                      </li>
                    );
                  })}
                </ul>
              )}
            </section>

            {/* Divider */}
            <div className="h-px" style={{ backgroundColor: "var(--border-hairline)" }} />

            {/* Routines */}
            <section aria-label="Routines">
              <div className="mb-1 flex items-center justify-between px-1.5">
                <span
                  className="text-[11px] font-medium tracking-wider uppercase"
                  style={{ color: "var(--text-muted)" }}
                >
                  Routines
                </span>
                <button
                  type="button"
                  onClick={onNewRoutine}
                  disabled={bots.length === 0 || threads.length === 0}
                  className="inline-flex h-5 w-5 items-center justify-center rounded transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-35"
                  style={{ color: "var(--text-secondary)" }}
                  aria-label="New routine"
                  title="New routine"
                >
                  <Plus className="h-3.5 w-3.5" />
                </button>
              </div>
              {routines.length === 0 ? (
                <p className="m-0 px-2 py-1 text-[12px]" style={{ color: "var(--text-muted)" }}>
                  No routines scheduled
                </p>
              ) : (
                <ul className="m-0 list-none space-y-1 p-0">
                  {routines.map((routine) => {
                    const bot = botMap.get(routine.botId);
                    return (
                      <li
                        key={routine.routineId}
                        className="group rounded-lg border px-2 py-1.5"
                        style={{
                          borderColor: "var(--border-hairline)",
                          backgroundColor: "var(--bg-elevated)",
                        }}
                      >
                        <div className="flex items-center gap-1.5">
                          <Clock
                            className="h-3 w-3 shrink-0"
                            style={{
                              color: routine.enabled ? "var(--accent-hover)" : "var(--text-muted)",
                            }}
                          />
                          <span
                            className="min-w-0 flex-1 truncate text-[12.5px] font-medium"
                            style={{
                              color: routine.enabled ? "var(--text-primary)" : "var(--text-muted)",
                            }}
                          >
                            {routine.name}
                          </span>
                          <button
                            type="button"
                            role="switch"
                            aria-checked={routine.enabled}
                            aria-label={`${routine.enabled ? "Disable" : "Enable"} ${routine.name}`}
                            onClick={() => onToggleRoutine(routine)}
                            className="relative h-4 w-7 shrink-0 rounded-full transition-colors"
                            style={{
                              backgroundColor: routine.enabled ? "var(--accent)" : "var(--border-strong)",
                            }}
                          >
                            <span
                              className="block h-3 w-3 rounded-full bg-white transition-transform"
                              style={{
                                transform: routine.enabled ? "translateX(14px)" : "translateX(2px)",
                              }}
                            />
                          </button>
                        </div>
                        <div className="mt-1 flex items-center justify-between gap-2">
                          <span
                            className="truncate font-mono text-[10.5px]"
                            style={{ color: "var(--text-muted)" }}
                          >
                            @{bot?.handle || "bot"} · every {formatInterval(routine.intervalSecs)}
                          </span>
                          <div className="flex shrink-0 items-center gap-0.5">
                            <button
                              type="button"
                              onClick={() => onRunRoutine(routine)}
                              aria-label={`Run ${routine.name} now`}
                              title="Run now"
                              className="inline-flex h-5 w-5 items-center justify-center rounded transition-colors hover:bg-[var(--bg-hover)]"
                              style={{ color: "var(--text-secondary)" }}
                            >
                              <Play className="h-3 w-3" />
                            </button>
                            <button
                              type="button"
                              onClick={() => onDeleteRoutine(routine)}
                              aria-label={`Delete ${routine.name}`}
                              title="Delete routine"
                              className="inline-flex h-5 w-5 items-center justify-center rounded transition-colors hover:bg-[var(--bg-hover)]"
                              style={{ color: "var(--text-muted)" }}
                            >
                              <Trash2 className="h-3 w-3" />
                            </button>
                          </div>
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

      {/* Bottom Profile + SSE Status Footer */}
      <div
        className="shrink-0 border-t px-2.5 py-2"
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
              aria-label="Toggle theme"
              className="inline-flex h-7 w-7 items-center justify-center rounded hover:bg-[var(--bg-hover)]"
              style={{ color: "var(--text-secondary)" }}
            >
              {theme === "dark" ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
            </button>
          </div>
        ) : (
          <div className="space-y-1.5">
            <div className="flex items-center justify-between gap-2 px-1">
              <button
                type="button"
                onClick={onEditProfile}
                className="min-w-0 flex-1 truncate text-left text-[12.5px] font-medium hover:underline"
                style={{ color: "var(--text-primary)" }}
                title="Edit display name"
              >
                {userLabel}
              </button>
              <span
                className="inline-flex shrink-0 items-center gap-1.5 font-mono text-[10.5px]"
                style={{ color: "var(--text-secondary)" }}
                title={`SSE stream: ${statusInfo.label}`}
              >
                <span
                  className="h-2 w-2 rounded-full"
                  style={{ backgroundColor: statusInfo.color }}
                />
                {statusInfo.label}
              </span>
            </div>
            <div className="flex items-center gap-1">
              <button
                type="button"
                onClick={onToggleTheme}
                className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-md border px-2 py-1 text-[11.5px] transition-colors hover:bg-[var(--bg-hover)]"
                style={{
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-secondary)",
                }}
              >
                {theme === "dark" ? <Sun className="h-3 w-3" /> : <Moon className="h-3 w-3" />}
                {theme === "dark" ? "Light" : "Dark"}
              </button>
              <button
                type="button"
                onClick={onLogout}
                className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-md border px-2 py-1 text-[11.5px] transition-colors hover:bg-[var(--bg-hover)]"
                style={{
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-secondary)",
                }}
              >
                <LogOut className="h-3 w-3" />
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
      {/* Desktop persistent collapsible rail */}
      <aside
        className={`hidden shrink-0 lg:block ${collapsed ? "w-14" : "w-64"}`}
        aria-label="Workspace navigation"
      >
        {innerContent(collapsed)}
      </aside>

      {/* Mobile slide-over drawer */}
      {mobileOpen && (
        <div className="fixed inset-0 z-40 flex lg:hidden" role="dialog" aria-modal="true">
          <button
            type="button"
            aria-label="Close navigation"
            onClick={onCloseMobile}
            className="absolute inset-0 bg-black/55"
          />
          <aside className="relative z-10 h-full w-72 max-w-[85vw]">
            {innerContent(false)}
          </aside>
        </div>
      )}
    </>
  );
}
