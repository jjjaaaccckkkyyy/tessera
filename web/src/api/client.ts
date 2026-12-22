/**
 * Authenticated REST client for `tessera-mcp-server` `/v1/workspace/*` routes.
 * Sends both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>`,
 * with reactive single-flight refresh on HTTP 401.
 */

import { getTokens, isTokenExpiringSoon, refreshTokens } from "../auth/tokenStore";
import type {
  BotInput,
  BotRecord,
  RoutineInput,
  RoutineRecord,
  RunRoutineResponse,
  SendMessageResponse,
  SteerResponse,
  TaskItem,
  ThreadInput,
  ThreadMessagesResponse,
  ThreadRecord,
  WorkspaceMe,
} from "../types/api";

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

async function parseError(resp: Response): Promise<string> {
  const raw = await resp.text().catch(() => "");
  if (!raw) return `Request failed (${resp.status})`;
  try {
    const parsed = JSON.parse(raw) as {
      error?: string | { message?: string };
      message?: string;
      error_description?: string;
    };
    if (typeof parsed.message === "string") return parsed.message;
    if (typeof parsed.error_description === "string") return parsed.error_description;
    if (typeof parsed.error === "string") return parsed.error;
    if (parsed.error && typeof parsed.error === "object" && typeof parsed.error.message === "string") {
      return parsed.error.message;
    }
  } catch {
    // plain text fallback
  }
  return raw.slice(0, 200);
}

async function apiFetch<T>(
  path: string,
  init: RequestInit = {},
  retried = false,
): Promise<T> {
  let tokens = getTokens();
  if (!tokens || isTokenExpiringSoon(1)) {
    tokens = await refreshTokens();
  }

  const headers = new Headers(init.headers);
  headers.set("Authorization", `Bearer ${tokens.accessToken}`);
  headers.set("X-Id-Token", tokens.idToken);
  if (init.body !== undefined && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }

  const resp = await fetch(path, {
    ...init,
    headers,
    credentials: "same-origin",
    cache: "no-store",
  });

  if (resp.status === 401 && !retried) {
    await refreshTokens();
    return apiFetch<T>(path, init, true);
  }

  if (!resp.ok) {
    throw new ApiError(resp.status, await parseError(resp));
  }

  if (resp.status === 204) {
    return undefined as T;
  }

  return (await resp.json()) as T;
}

export const workspaceApi = {
  getMe(): Promise<WorkspaceMe> {
    return apiFetch<WorkspaceMe>("/v1/workspace/me");
  },

  listBots(): Promise<{ bots: BotRecord[] }> {
    return apiFetch<{ bots: BotRecord[] }>("/v1/workspace/bots");
  },

  seedBots(): Promise<{ bots: BotRecord[]; seeded: boolean }> {
    return apiFetch<{ bots: BotRecord[]; seeded: boolean }>("/v1/workspace/bots/seed", {
      method: "POST",
    });
  },

  createBot(input: BotInput): Promise<{ bot: BotRecord }> {
    return apiFetch<{ bot: BotRecord }>("/v1/workspace/bots", {
      method: "POST",
      body: JSON.stringify(input),
    });
  },

  updateBot(botId: string, input: Partial<BotInput>): Promise<{ bot: BotRecord }> {
    return apiFetch<{ bot: BotRecord }>(`/v1/workspace/bots/${encodeURIComponent(botId)}`, {
      method: "PATCH",
      body: JSON.stringify(input),
    });
  },

  deleteBot(botId: string): Promise<void> {
    return apiFetch<void>(`/v1/workspace/bots/${encodeURIComponent(botId)}`, {
      method: "DELETE",
    });
  },

  listThreads(): Promise<{ threads: ThreadRecord[] }> {
    return apiFetch<{ threads: ThreadRecord[] }>("/v1/workspace/threads");
  },

  createThread(input: ThreadInput): Promise<{ thread: ThreadRecord }> {
    return apiFetch<{ thread: ThreadRecord }>("/v1/workspace/threads", {
      method: "POST",
      body: JSON.stringify(input),
    });
  },

  updateThread(
    threadId: string,
    input: { title?: string; participantBotIds?: string[]; maxHandoffHops?: number },
  ): Promise<{ thread: ThreadRecord }> {
    return apiFetch<{ thread: ThreadRecord }>(
      `/v1/workspace/threads/${encodeURIComponent(threadId)}`,
      {
        method: "PATCH",
        body: JSON.stringify(input),
      },
    );
  },

  deleteThread(threadId: string): Promise<void> {
    return apiFetch<void>(`/v1/workspace/threads/${encodeURIComponent(threadId)}`, {
      method: "DELETE",
    });
  },

  getThreadMessages(threadId: string): Promise<ThreadMessagesResponse> {
    return apiFetch<ThreadMessagesResponse>(
      `/v1/workspace/threads/${encodeURIComponent(threadId)}/messages`,
    );
  },

  sendMessage(
    threadId: string,
    input: {
      prompt: string;
      botId?: string;
      generationId?: string;
      reportPlan?: boolean;
      effort?: string;
      service?: string;
      model?: string;
    },
  ): Promise<SendMessageResponse> {
    return apiFetch<SendMessageResponse>(
      `/v1/workspace/threads/${encodeURIComponent(threadId)}/messages`,
      {
        method: "POST",
        body: JSON.stringify(input),
      },
    );
  },

  steerGeneration(
    generationId: string,
    text: string,
    steeringId?: string,
  ): Promise<SteerResponse> {
    return apiFetch<SteerResponse>(
      `/v1/workspace/generations/${encodeURIComponent(generationId)}/steer`,
      {
        method: "POST",
        body: JSON.stringify({ text, ...(steeringId ? { steeringId } : {}) }),
      },
    );
  },

  listTasks(): Promise<{ tasks: TaskItem[] }> {
    return apiFetch<{ tasks: TaskItem[] }>("/v1/workspace/tasks");
  },

  listRoutines(): Promise<{ routines: RoutineRecord[] }> {
    return apiFetch<{ routines: RoutineRecord[] }>("/v1/workspace/routines");
  },

  createRoutine(input: RoutineInput): Promise<{ routine: RoutineRecord }> {
    return apiFetch<{ routine: RoutineRecord }>("/v1/workspace/routines", {
      method: "POST",
      body: JSON.stringify(input),
    });
  },

  updateRoutine(
    routineId: string,
    input: Partial<RoutineInput>,
  ): Promise<{ routine: RoutineRecord }> {
    return apiFetch<{ routine: RoutineRecord }>(
      `/v1/workspace/routines/${encodeURIComponent(routineId)}`,
      {
        method: "PATCH",
        body: JSON.stringify(input),
      },
    );
  },

  deleteRoutine(routineId: string): Promise<void> {
    return apiFetch<void>(`/v1/workspace/routines/${encodeURIComponent(routineId)}`, {
      method: "DELETE",
    });
  },

  runRoutine(routineId: string): Promise<RunRoutineResponse> {
    return apiFetch<RunRoutineResponse>(
      `/v1/workspace/routines/${encodeURIComponent(routineId)}/run`,
      {
        method: "POST",
      },
    );
  },
};
