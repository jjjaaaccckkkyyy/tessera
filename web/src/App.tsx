import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { workspaceApi } from "./api/client";
import {
  beginAuthorizeRedirect,
  canAttemptSilentAuthorize,
  checkOAuthSession,
  clearSilentAuthorizeAttempts,
  handleOAuthCallback,
  hasPendingOAuthCallback,
  isOAuthCallbackPath,
  logoutSession,
  recordSilentAuthorizeAttempt,
  revokeAllOAuthSessions,
  updateDisplayName,
} from "./auth/oauthFlow";
import { getTokens, subscribeTokens } from "./auth/tokenStore";
import { ActivityDrawer } from "./components/ActivityDrawer";
import { AuthScreen } from "./components/AuthScreen";
import { BrandMark } from "./components/BrandMark";
import { CommandPalette, type PaletteItem } from "./components/CommandPalette";
import {
  AgentFormModal,
  GroupFormModal,
  ProfileModal,
  RoutineFormModal,
} from "./components/Modals";
import { ShortcutsModal } from "./components/ShortcutsModal";
import { Sidebar } from "./components/Sidebar";
import { ThreadView } from "./components/ThreadView";
import {
  createEmptyThreadState,
  getActiveGenerations,
  reduceThreadStream,
  type ThreadStreamState,
} from "./stream/reducer";
import { TesseraSseClient } from "./stream/sseClient";
import type { SseFrame } from "./stream/sseParser";
import type {
  AgentInput,
  AgentRecord,
  RoutineInput,
  RoutineRecord,
  SseConnectionState,
  TaskItem,
  ThreadInput,
  ThreadRecord,
  WorkspaceMe,
} from "./types/api";

type AuthPhase = "booting" | "signed-out" | "signed-in";

export function App() {
  const [authPhase, setAuthPhase] = useState<AuthPhase>("booting");
  const [authError, setAuthError] = useState<string | null>(null);
  const [effectiveExpSecs, setEffectiveExpSecs] = useState<number | null>(null);

  const [me, setMe] = useState<WorkspaceMe | null>(null);
  const [displayNameOverride, setDisplayNameOverride] = useState<string | null>(null);
  const [agents, setAgents] = useState<AgentRecord[]>([]);
  const [threads, setThreads] = useState<ThreadRecord[]>([]);
  const [routines, setRoutines] = useState<RoutineRecord[]>([]);
  const [tasks, setTasks] = useState<TaskItem[]>([]);

  const [workspaceLoading, setWorkspaceLoading] = useState(true);
  const [workspaceError, setWorkspaceError] = useState<string | null>(null);

  const [activeThreadId, setActiveThreadId] = useState<string | null>(null);
  const [threadState, setThreadState] = useState<ThreadStreamState>(() =>
    createEmptyThreadState(),
  );
  const [threadLoading, setThreadLoading] = useState(false);
  const [threadError, setThreadError] = useState<string | null>(null);
  const [draft, setDraft] = useState("");
  const [selectedGenerationId, setSelectedGenerationId] = useState<string | null>(null);

  const [sseState, setSseState] = useState<SseConnectionState>("idle");
  const [reconnectCount, setReconnectCount] = useState(0);
  const [streamError, setStreamError] = useState<string | null>(null);

  // Track globally running agentIds across threads for sidebar dots.
  const [globalRunningAgents, setGlobalRunningAgents] = useState<Set<string>>(() => new Set());

  // Layout / drawers / modals
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [mobileSidebarOpen, setMobileSidebarOpen] = useState(false);
  const [activityOpen, setActivityOpen] = useState(false);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);
  const [agentModal, setAgentModal] = useState<{
    open: boolean;
    agent: AgentRecord | null;
    initialTab?: "details" | "prompt";
    initialPromptDraft?: string;
    initialPromptError?: string | null;
  }>({
    open: false,
    agent: null,
  });
  const [groupModalOpen, setGroupModalOpen] = useState(false);
  const [routineModalOpen, setRoutineModalOpen] = useState(false);
  const [profileModalOpen, setProfileModalOpen] = useState(false);
  const [promptRefreshByAgent, setPromptRefreshByAgent] = useState<Record<string, number>>({});
  const [toast, setToast] = useState<string | null>(null);

  const lastCursorRef = useRef<string>("0-0");
  const activeThreadIdRef = useRef<string | null>(null);
  activeThreadIdRef.current = activeThreadId;
  const agentsRef = useRef<AgentRecord[]>(agents);
  agentsRef.current = agents;

  const toastTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const showToast = useCallback((message: string) => {
    setToast(message);
    if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
    toastTimerRef.current = setTimeout(() => setToast(null), 2600);
  }, []);

  // Track in-memory token expiry for the inspector
  useEffect(() => {
    return subscribeTokens((tokens) => {
      setEffectiveExpSecs(tokens?.effectiveExpSecs ?? null);
    });
  }, []);

  // Boot auth flow: handle /callback OR silently re-authorize if session cookie exists
  useEffect(() => {
    let cancelled = false;

    const boot = async () => {
      if (isOAuthCallbackPath() || hasPendingOAuthCallback()) {
        const res = await handleOAuthCallback();
        if (cancelled) return;
        if (res.ok) {
          setAuthError(null);
          setAuthPhase("signed-in");
        } else {
          setAuthError(res.error);
          setAuthPhase("signed-out");
        }
        return;
      }

      if (getTokens()) {
        setAuthPhase("signed-in");
        return;
      }

      const session = await checkOAuthSession();
      if (cancelled) return;
      if (session) {
        if (!canAttemptSilentAuthorize()) {
          clearSilentAuthorizeAttempts();
          setAuthError("Sign-in redirect loop detected. Please try signing in again.");
          setAuthPhase("signed-out");
          return;
        }
        recordSilentAuthorizeAttempt();
        // Silent PKCE redirect using the active HttpOnly BFF cookie — no login prompt!
        await beginAuthorizeRedirect({ silent: true });
        return;
      }
      setAuthPhase("signed-out");
    };

    void boot();
    return () => {
      cancelled = true;
    };
  }, []);

  const refreshWorkspace = useCallback(async () => {
    setWorkspaceError(null);
    try {
      const [meRes, agentsRes, threadsRes, routinesRes, tasksRes] = await Promise.all([
        workspaceApi.getMe(),
        workspaceApi.listAgents(),
        workspaceApi.listThreads(),
        workspaceApi.listRoutines(),
        workspaceApi.listTasks().catch(() => ({ tasks: [] as TaskItem[] })),
      ]);
      setMe(meRes);
      setAgents(agentsRes.agents);
      setThreads(threadsRes.threads);
      setRoutines(routinesRes.routines);
      setTasks(tasksRes.tasks);

      setActiveThreadId((prev) => {
        if (prev && threadsRes.threads.some((t) => t.threadId === prev)) {
          return prev;
        }
        return threadsRes.threads[0]?.threadId ?? null;
      });
    } catch (err) {
      setWorkspaceError(err instanceof Error ? err.message : "Failed to load workspace.");
    } finally {
      setWorkspaceLoading(false);
    }
  }, []);

  const loadThreadMessages = useCallback(
    async (threadId: string, preserveLiveStreamIds = false) => {
      if (!preserveLiveStreamIds) {
        setThreadLoading(true);
      }
      setThreadError(null);
      try {
        const res = await workspaceApi.getThreadMessages(threadId);
        if (activeThreadIdRef.current !== threadId) return;
        for (const g of res.generations) {
          knownGenIdsRef.current.add(g.generationId);
        }
        setThreadState((prev) =>
          reduceThreadStream(prev, {
            type: "HYDRATE",
            threadId,
            contextMessages: res.messages,
            generations: res.generations,
            preserveLiveStreamIds,
          }),
        );
      } catch (err) {
        if (activeThreadIdRef.current !== threadId) return;
        setThreadError(err instanceof Error ? err.message : "Failed to load messages.");
      } finally {
        if (activeThreadIdRef.current === threadId) {
          setThreadLoading(false);
        }
      }
    },
    [],
  );

  // Initial load after sign-in
  useEffect(() => {
    if (authPhase !== "signed-in") return;
    setWorkspaceLoading(true);
    void refreshWorkspace();
  }, [authPhase, refreshWorkspace]);

  // Load messages when activeThreadId changes
  useEffect(() => {
    if (authPhase !== "signed-in" || !activeThreadId) return;
    setSelectedGenerationId(null);
    void loadThreadMessages(activeThreadId, true);
  }, [authPhase, activeThreadId, loadThreadMessages]);

  // Poll live tasks every 4s while signed in
  useEffect(() => {
    if (authPhase !== "signed-in") return;
    const id = setInterval(() => {
      void workspaceApi
        .listTasks()
        .then((res) => setTasks(res.tasks))
        .catch(() => {
          // silent background poll
        });
    }, 4000);
    return () => clearInterval(id);
  }, [authPhase]);

  // Canonical SSE connection
  const unknownGenRefreshRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const knownGenIdsRef = useRef<Set<string>>(new Set());
  useEffect(() => {
    knownGenIdsRef.current = new Set(Object.keys(threadState.byGeneration));
  }, [threadState.byGeneration]);

  useEffect(() => {
    if (authPhase !== "signed-in") return;

    const handleFrame = (frame: SseFrame) => {
      const currentThread = activeThreadIdRef.current;
      let frameGenId: string | undefined;
      let frameThreadId: string | undefined;

      // Update global running agent indicator dots from frame payloads, and
      // intercept background system-session frames before thread routing.
      try {
        const parsed = JSON.parse(frame.data) as {
          generationId?: string;
          threadId?: string;
          interfaceId?: string;
          systemTask?: string;
          agentId?: string;
          outcome?: string;
          error?: string | null;
          superseded?: boolean;
        };
        if (
          parsed.interfaceId === "system" ||
          parsed.systemTask === "generate_agent_prompt"
        ) {
          if (frame.id && /^\d+-\d+$/.test(frame.id)) {
            lastCursorRef.current = frame.id;
          }
          if (frame.event === "reply" && parsed.agentId) {
            const agentId = parsed.agentId;
            setPromptRefreshByAgent((prev) => ({
              ...prev,
              [agentId]: (prev[agentId] ?? 0) + 1,
            }));
            if (parsed.superseded !== true) {
              const agentName =
                agentsRef.current.find((b) => b.agentId === agentId)?.name ?? "teammate";
              showToast(
                parsed.outcome === "delivered"
                  ? `Updated ${agentName}'s prompt`
                  : `Couldn't update ${agentName}'s prompt`,
              );
            }
          }
          return;
        }
        frameGenId = parsed.generationId;
        frameThreadId = parsed.threadId;
        if (parsed.agentId) {
          const agentId = parsed.agentId;
          if (frame.event === "reply") {
            setGlobalRunningAgents((prev) => {
              if (!prev.has(agentId)) return prev;
              const next = new Set(prev);
              next.delete(agentId);
              return next;
            });
          } else if (frame.event === "plan" || frame.event === "delta" || frame.event === "tool" || frame.event === "reasoning") {
            setGlobalRunningAgents((prev) => {
              if (prev.has(agentId)) return prev;
              const next = new Set(prev);
              next.add(agentId);
              return next;
            });
          }
        }
      } catch {
        // ignore non-JSON frames
      }

      // Skip frames for generations not yet known in the active thread so
      // background routine ticks for another thread never leak into this view;
      // refresh active thread metadata once to pick up genuine group handoffs.
      if (
        frameGenId &&
        currentThread &&
        (!frameThreadId || frameThreadId === currentThread) &&
        !knownGenIdsRef.current.has(frameGenId)
      ) {
        if (frame.id && /^\d+-\d+$/.test(frame.id)) {
          lastCursorRef.current = frame.id;
        }
        if (frame.event === "reply" || frame.event === "plan" || frame.event === "delta") {
          if (!unknownGenRefreshRef.current) {
            unknownGenRefreshRef.current = setTimeout(() => {
              unknownGenRefreshRef.current = null;
              const tid = activeThreadIdRef.current;
              if (tid) {
                void loadThreadMessages(tid, true);
              }
            }, 180);
          }
        }
        return;
      }

      setThreadState((prev) => {
        const next = reduceThreadStream(prev, {
          type: "SSE_FRAME",
          frame,
          activeThreadId: currentThread ?? undefined,
        });
        if (next.lastDurableEventId && next.lastDurableEventId !== "0-0") {
          lastCursorRef.current = next.lastDurableEventId;
        }
        return next;
      });

      if (frame.event === "reply") {
        // Refresh tasks and thread preview metadata shortly after reply settles
        void workspaceApi
          .listTasks()
          .then((res) => setTasks(res.tasks))
          .catch(() => {});
        void workspaceApi
          .listThreads()
          .then((res) => setThreads(res.threads))
          .catch(() => {});
      }
    };

    const client = new TesseraSseClient({
      onFrame: handleFrame,
      onStateChange: setSseState,
      onCursorChange: (cursor) => {
        if (cursor) lastCursorRef.current = cursor;
      },
      onReconnect: setReconnectCount,
      onError: setStreamError,
      onAuthLost: () => {
        setAuthError("Your session expired. Please sign in again.");
        setAuthPhase("signed-out");
      },
      getLastEventId: () => lastCursorRef.current,
    });

    client.start();
    return () => {
      if (unknownGenRefreshRef.current) {
        clearTimeout(unknownGenRefreshRef.current);
        unknownGenRefreshRef.current = null;
      }
      client.stop();
    };
  }, [authPhase, loadThreadMessages, showToast]);

  const activeThread = useMemo(
    () => threads.find((t) => t.threadId === activeThreadId) ?? null,
    [threads, activeThreadId],
  );

  const runningGenerations = useMemo(
    () => getActiveGenerations(threadState),
    [threadState],
  );

  const runningAgentIds = useMemo(() => {
    const set = new Set(globalRunningAgents);
    for (const g of runningGenerations) {
      if (g.agentId) set.add(g.agentId);
    }
    return set;
  }, [globalRunningAgents, runningGenerations]);

  const focusedBubble = useMemo(() => {
    if (selectedGenerationId) {
      const idx = threadState.byGeneration[selectedGenerationId];
      if (idx !== undefined) return threadState.messages[idx];
    }
    for (let i = threadState.messages.length - 1; i >= 0; i -= 1) {
      if (threadState.messages[i].role === "ai") {
        return threadState.messages[i];
      }
    }
    return null;
  }, [selectedGenerationId, threadState]);

  // Handlers
  const handleSelectAgent = useCallback(
    async (agent: AgentRecord) => {
      const existing = threads.find(
        (t) => t.kind === "direct" && t.participantAgentIds.includes(agent.agentId),
      );
      if (existing) {
        setActiveThreadId(existing.threadId);
        return;
      }
      try {
        const res = await workspaceApi.createThread({
          title: agent.name,
          kind: "direct",
          participantAgentIds: [agent.agentId],
        });
        setThreads((prev) => [res.thread, ...prev]);
        setActiveThreadId(res.thread.threadId);
      } catch (err) {
        setThreadError(err instanceof Error ? err.message : "Failed to open conversation.");
      }
    },
    [threads],
  );

  const handleSeedAgents = useCallback(async () => {
    try {
      const res = await workspaceApi.seedAgents();
      setAgents(res.agents);
      showToast(res.seeded ? "Added starter teammates" : "Starter teammates ready");
      if (res.agents.length > 0 && !activeThreadId) {
        await handleSelectAgent(res.agents[0]);
      }
      await refreshWorkspace();
    } catch (err) {
      setWorkspaceError(err instanceof Error ? err.message : "Failed to seed starter teammates.");
    }
  }, [activeThreadId, handleSelectAgent, refreshWorkspace, showToast]);

  const handleSaveAgent = useCallback(
    async (
      input: AgentInput,
      agentId?: string,
      initialPrompt?: string,
    ): Promise<boolean | void> => {
      if (agentId) {
        const res = await workspaceApi.updateAgent(agentId, input);
        setAgents((prev) => prev.map((b) => (b.agentId === agentId ? res.agent : b)));
        showToast(`Updated ${res.agent.name}`);
      } else {
        const res = await workspaceApi.createAgent(input);
        setAgents((prev) => [...prev, res.agent]);
        void handleSelectAgent(res.agent);
        if (initialPrompt && initialPrompt.trim().length > 0) {
          try {
            await workspaceApi.updateAgentPrompt(res.agent.agentId, {
              body: initialPrompt,
              expectedRevision: 0,
            });
          } catch (err) {
            const msg =
              err instanceof Error ? err.message : "Failed to save initial prompt.";
            showToast(`Created ${res.agent.name}, prompt save failed`);
            setAgentModal({
              open: true,
              agent: res.agent,
              initialTab: "prompt",
              initialPromptDraft: initialPrompt,
              initialPromptError: `Created ${res.agent.name}, but saving the initial prompt failed: ${msg}`,
            });
            return false;
          }
        }
        showToast(`Created ${res.agent.name}`);
      }
    },
    [handleSelectAgent, showToast],
  );

  const handleDeleteAgent = useCallback(
    async (agentId: string) => {
      await workspaceApi.deleteAgent(agentId);
      setAgents((prev) => prev.filter((b) => b.agentId !== agentId));
      await refreshWorkspace();
      showToast("Teammate removed");
    },
    [refreshWorkspace, showToast],
  );

  const handleCreateGroup = useCallback(
    async (input: ThreadInput) => {
      const res = await workspaceApi.createThread(input);
      setThreads((prev) => [res.thread, ...prev]);
      setActiveThreadId(res.thread.threadId);
      showToast(`Created group "${res.thread.title}"`);
    },
    [showToast],
  );

  const handleDeleteThread = useCallback(
    async (thread: ThreadRecord) => {
      try {
        await workspaceApi.deleteThread(thread.threadId);
        setThreads((prev) => {
          const next = prev.filter((t) => t.threadId !== thread.threadId);
          if (activeThreadId === thread.threadId) {
            setActiveThreadId(next[0]?.threadId ?? null);
          }
          return next;
        });
        showToast(`Deleted "${thread.title}"`);
      } catch (err) {
        setWorkspaceError(err instanceof Error ? err.message : "Failed to delete thread.");
      }
    },
    [activeThreadId, showToast],
  );

  const handleCreateRoutine = useCallback(
    async (input: RoutineInput) => {
      const res = await workspaceApi.createRoutine(input);
      setRoutines((prev) => [...prev, res.routine]);
      showToast(`Scheduled "${res.routine.name}"`);
    },
    [showToast],
  );

  const handleToggleRoutine = useCallback(
    async (routine: RoutineRecord) => {
      try {
        const res = await workspaceApi.updateRoutine(routine.routineId, {
          enabled: !routine.enabled,
        });
        setRoutines((prev) =>
          prev.map((r) => (r.routineId === routine.routineId ? res.routine : r)),
        );
      } catch (err) {
        setWorkspaceError(err instanceof Error ? err.message : "Failed to update routine.");
      }
    },
    [],
  );

  const handleRunRoutine = useCallback(
    async (routine: RoutineRecord) => {
      try {
        const res = await workspaceApi.runRoutine(routine.routineId);
        setActiveThreadId(res.threadId);
        showToast(`Triggered "${routine.name}"`);
        void loadThreadMessages(res.threadId, true);
      } catch (err) {
        setWorkspaceError(err instanceof Error ? err.message : "Failed to run routine.");
      }
    },
    [loadThreadMessages, showToast],
  );

  const handleDeleteRoutine = useCallback(
    async (routine: RoutineRecord) => {
      try {
        await workspaceApi.deleteRoutine(routine.routineId);
        setRoutines((prev) => prev.filter((r) => r.routineId !== routine.routineId));
        showToast(`Deleted "${routine.name}"`);
      } catch (err) {
        setWorkspaceError(err instanceof Error ? err.message : "Failed to delete routine.");
      }
    },
    [showToast],
  );

  const handleSend = useCallback(
    async (text: string) => {
      if (!activeThread) return;
      const clientGenId =
        typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
          ? crypto.randomUUID().replace(/-/g, "")
          : `${Date.now().toString(16).padStart(16, "0")}${Math.random().toString(16).slice(2, 18).padEnd(16, "0")}`.slice(
              0,
              32,
            );

      const primaryAgent =
        activeThread.kind === "direct"
          ? agents.find((b) => b.agentId === activeThread.participantAgentIds[0])
          : undefined;

      setThreadError(null);
      knownGenIdsRef.current.add(clientGenId);
      setSelectedGenerationId(clientGenId);
      setThreadState((prev) =>
        reduceThreadStream(prev, {
          type: "OPTIMISTIC_USER_SEND",
          generationId: clientGenId,
          threadId: activeThread.threadId,
          text,
          agentId: primaryAgent?.agentId ?? null,
          agentHandle: primaryAgent?.handle ?? null,
          agentName: primaryAgent?.name ?? null,
          createdAtMs: Date.now(),
        }),
      );

      try {
        const res = await workspaceApi.sendMessage(activeThread.threadId, {
          prompt: text,
          agentId: primaryAgent?.agentId,
          generationId: clientGenId,
          reportPlan: true,
        });
        if (Array.isArray(res.dispatched)) {
          for (const entry of res.dispatched) {
            knownGenIdsRef.current.add(entry.generationId);
          }
        }
        setThreadState((prev) =>
          reduceThreadStream(prev, {
            type: "RECONCILE_SEND_ACK",
            clientGenerationId: clientGenId,
            serverGenerationId: res.generationId,
            rootGenerationId: res.rootGenerationId,
            threadId: activeThread.threadId,
            dispatched: res.dispatched,
          }),
        );
        setSelectedGenerationId(res.generationId);
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Failed to send message.";
        setThreadState((prev) =>
          reduceThreadStream(prev, {
            type: "MARK_SEND_FAILED",
            generationId: clientGenId,
            error: msg,
          }),
        );
        setThreadError(msg);
      }
    },
    [activeThread, agents],
  );

  const handleSteer = useCallback(
    async (generationId: string, text: string) => {
      try {
        const res = await workspaceApi.steerGeneration(generationId, text);
        showToast(res.accepted ? "Steering instruction sent" : "Turn already settled");
      } catch (err) {
        setThreadError(err instanceof Error ? err.message : "Failed to steer generation.");
      }
    },
    [showToast],
  );

  const handleUpdateProfile = useCallback(
    async (displayName: string) => {
      const res = await updateDisplayName(displayName || null);
      setDisplayNameOverride(res.displayName);
      showToast("Profile updated");
    },
    [showToast],
  );

  const resetWorkspaceState = useCallback(() => {
    setAuthPhase("signed-out");
    setMe(null);
    setAgents([]);
    setThreads([]);
    setRoutines([]);
    setTasks([]);
    setActiveThreadId(null);
    setThreadState(createEmptyThreadState());
  }, []);

  const handleLogout = useCallback(async () => {
    await logoutSession();
    resetWorkspaceState();
  }, [resetWorkspaceState]);

  const handleRevokeAllSessions = useCallback(async () => {
    await revokeAllOAuthSessions();
    setProfileModalOpen(false);
    resetWorkspaceState();
  }, [resetWorkspaceState]);

  // Global keyboard shortcuts
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const mod = e.metaKey || e.ctrlKey;
      if (mod && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setPaletteOpen((v) => !v);
        return;
      }
      if (mod && e.key === ".") {
        e.preventDefault();
        setActivityOpen((v) => !v);
        return;
      }
      if (e.key === "Escape") {
        setPaletteOpen(false);
        setShortcutsOpen(false);
        setAgentModal({ open: false, agent: null });
        setGroupModalOpen(false);
        setRoutineModalOpen(false);
        setProfileModalOpen(false);
        setMobileSidebarOpen(false);
        return;
      }
      const target = e.target as HTMLElement | null;
      const inInput =
        target &&
        (target.tagName === "INPUT" ||
          target.tagName === "TEXTAREA" ||
          target.tagName === "SELECT" ||
          target.isContentEditable);
      if (!inInput && e.key === "?" && !mod) {
        e.preventDefault();
        setShortcutsOpen((v) => !v);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  // Command palette items
  const paletteItems = useMemo<PaletteItem[]>(() => {
    const items: PaletteItem[] = [
      {
        id: "act-new-agent",
        group: "Actions",
        label: "New teammate",
        onSelect: () => setAgentModal({ open: true, agent: null }),
      },
      ...(agents.length >= 2
        ? [
            {
              id: "act-new-group",
              group: "Actions" as const,
              label: "New group chat",
              onSelect: () => setGroupModalOpen(true),
            },
          ]
        : []),
      ...(agents.length > 0 && threads.length > 0
        ? [
            {
              id: "act-new-routine",
              group: "Actions" as const,
              label: "New routine",
              onSelect: () => setRoutineModalOpen(true),
            },
          ]
        : []),
      {
        id: "act-activity",
        group: "Actions",
        label: activityOpen ? "Hide Activity drawer" : "Show Activity drawer",
        shortcut: "⌘.",
        onSelect: () => setActivityOpen((v) => !v),
      },
      {
        id: "act-shortcuts",
        group: "Actions",
        label: "Keyboard shortcuts",
        shortcut: "?",
        onSelect: () => setShortcutsOpen(true),
      },
    ];

    for (const agent of agents) {
      items.push({
        id: `agent-${agent.agentId}`,
        group: "Teammates",
        label: agent.name,
        hint: `@${agent.handle}`,
        onSelect: () => void handleSelectAgent(agent),
      });
    }
    for (const thread of threads.filter((t) => t.kind === "group")) {
      items.push({
        id: `grp-${thread.threadId}`,
        group: "Group Chats",
        label: thread.title,
        hint: `${thread.participantAgentIds.length} agents`,
        onSelect: () => setActiveThreadId(thread.threadId),
      });
    }
    for (const routine of routines) {
      items.push({
        id: `rt-${routine.routineId}`,
        group: "Routines",
        label: `Run "${routine.name}"`,
        hint: routine.enabled ? "enabled" : "paused",
        onSelect: () => void handleRunRoutine(routine),
      });
    }
    return items;
  }, [
    activityOpen,
    agents,
    handleRunRoutine,
    handleSelectAgent,
    routines,
    threads,
  ]);

  if (authPhase === "booting") {
    return (
      <div
        className="auth-backdrop flex min-h-[100dvh] flex-col items-center justify-center gap-3 text-[14px] font-bold"
        style={{ color: "var(--text-secondary)" }}
      >
        <BrandMark size="lg" />
        <span>Loading Tessera…</span>
      </div>
    );
  }

  if (authPhase === "signed-out") {
    return <AuthScreen initialError={authError} />;
  }

  return (
    <div className="app-shell flex w-full" style={{ backgroundColor: "var(--bg-canvas)" }}>
      <Sidebar
        me={me}
        displayNameOverride={displayNameOverride}
        agents={agents}
        threads={threads}
        routines={routines}
        activeThreadId={activeThreadId}
        runningAgentIds={runningAgentIds}
        sseState={sseState}
        loading={workspaceLoading}
        collapsed={sidebarCollapsed}
        mobileOpen={mobileSidebarOpen}
        onToggleCollapse={() => setSidebarCollapsed((v) => !v)}
        onCloseMobile={() => setMobileSidebarOpen(false)}
        onOpenPalette={() => setPaletteOpen(true)}
        onSelectAgent={(agent) => void handleSelectAgent(agent)}
        onEditAgent={(agent) => setAgentModal({ open: true, agent })}
        onNewAgent={() => setAgentModal({ open: true, agent: null })}
        onSeedAgents={() => void handleSeedAgents()}
        onSelectThread={(threadId) => setActiveThreadId(threadId)}
        onNewGroup={() => setGroupModalOpen(true)}
        onDeleteThread={(thread) => void handleDeleteThread(thread)}
        onNewRoutine={() => setRoutineModalOpen(true)}
        onToggleRoutine={(routine) => void handleToggleRoutine(routine)}
        onRunRoutine={(routine) => void handleRunRoutine(routine)}
        onDeleteRoutine={(routine) => void handleDeleteRoutine(routine)}
        onEditProfile={() => setProfileModalOpen(true)}
        onLogout={() => void handleLogout()}
      />

      <ThreadView
        me={me}
        thread={activeThread}
        agents={agents}
        bubbles={threadState.messages}
        loading={threadLoading}
        error={threadError || workspaceError || streamError}
        draft={draft}
        runningGenerations={runningGenerations}
        selectedGenerationId={selectedGenerationId}
        activityOpen={activityOpen}
        onDraftChange={setDraft}
        onSend={handleSend}
        onSteer={handleSteer}
        onSelectBubble={setSelectedGenerationId}
        onOpenMobileSidebar={() => setMobileSidebarOpen(true)}
        onToggleActivity={() => setActivityOpen((v) => !v)}
        onRetryLoad={() => {
          void refreshWorkspace();
          if (activeThreadId) void loadThreadMessages(activeThreadId, true);
        }}
        onDismissError={() => {
          setThreadError(null);
          setWorkspaceError(null);
          setStreamError(null);
        }}
        onSeedAgents={() => void handleSeedAgents()}
        onNewAgent={() => setAgentModal({ open: true, agent: null })}
        hasAnyAgents={agents.length > 0}
      />

      <ActivityDrawer
        open={activityOpen}
        onClose={() => setActivityOpen(false)}
        tasks={tasks}
        focusedBubble={focusedBubble}
        sseState={sseState}
        lastEventId={threadState.lastDurableEventId}
        reconnectCount={reconnectCount}
        effectiveExpSecs={effectiveExpSecs}
        durableDuplicatesIgnored={threadState.stats.durableDuplicatesIgnored}
        ephemeralAfterTerminalIgnored={threadState.stats.ephemeralAfterTerminalIgnored}
      />

      {/* Modals & Palette */}
      <CommandPalette
        open={paletteOpen}
        items={paletteItems}
        onClose={() => setPaletteOpen(false)}
      />
      <ShortcutsModal open={shortcutsOpen} onClose={() => setShortcutsOpen(false)} />

      {agentModal.open && (
        <AgentFormModal
          key={agentModal.agent?.agentId ?? "new"}
          agent={agentModal.agent}
          existingAgents={agents}
          me={me}
          initialTab={agentModal.initialTab}
          initialPromptDraft={agentModal.initialPromptDraft}
          initialPromptError={agentModal.initialPromptError}
          promptRefreshToken={
            agentModal.agent ? (promptRefreshByAgent[agentModal.agent.agentId] ?? 0) : 0
          }
          onSave={handleSaveAgent}
          onDelete={agentModal.agent ? handleDeleteAgent : undefined}
          onClose={() => setAgentModal({ open: false, agent: null })}
        />
      )}

      {groupModalOpen && (
        <GroupFormModal
          agents={agents}
          onCreate={handleCreateGroup}
          onClose={() => setGroupModalOpen(false)}
        />
      )}

      {routineModalOpen && (
        <RoutineFormModal
          agents={agents}
          threads={threads}
          defaultAgentId={activeThread?.participantAgentIds[0]}
          defaultThreadId={activeThread?.threadId}
          onCreate={handleCreateRoutine}
          onClose={() => setRoutineModalOpen(false)}
        />
      )}

      {profileModalOpen && (
        <ProfileModal
          initialName={displayNameOverride || me?.userName || ""}
          onSave={handleUpdateProfile}
          onRevokeAllSessions={handleRevokeAllSessions}
          onClose={() => setProfileModalOpen(false)}
        />
      )}

      {/* Transient toast */}
      {toast && (
        <div
          role="status"
          aria-live="polite"
          className="fixed top-20 right-4 z-50 flex items-center gap-2 rounded-full border px-4 py-2 text-[13px] font-bold"
          style={{
            backgroundColor: "var(--bg-elevated)",
            borderColor: "var(--pastel-mint-border)",
            color: "var(--text-primary)",
            boxShadow: "var(--shadow-float)",
          }}
        >
          <span
            className="h-2.5 w-2.5 rounded-full"
            style={{ backgroundColor: "var(--status-live)" }}
          />
          {toast}
        </div>
      )}
    </div>
  );
}
