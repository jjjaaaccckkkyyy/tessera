/**
 * Authenticated REST client for `tessera-mcp-server` `/v1/workspace/*` routes.
 * Sends both `Authorization: Bearer <access_token>` and `X-Id-Token: <id_token>`,
 * with reactive single-flight refresh on HTTP 401.
 */

import { getTokens, isTokenExpiringSoon, refreshTokens } from "../auth/tokenStore";
import type {
  AgentPromptConflictBody,
  AgentPromptResponse,
  AgentInput,
  AgentRecord,
  GenerateBotPromptResponse,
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
  readonly data?: unknown;

  constructor(status: number, message: string, data?: unknown) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.data = data;
  }
}

export class AgentPromptConflictError extends ApiError {
  readonly current: AgentPromptResponse;
  readonly code?: string;

  constructor(
    status: number,
    message: string,
    current: AgentPromptResponse,
    data?: unknown,
    code?: string,
  ) {
    super(status, message, data);
    this.name = "AgentPromptConflictError";
    this.current = current;
    this.code = code;
  }
}

export function isAgentPromptConflictError(err: unknown): err is AgentPromptConflictError {
  return err instanceof AgentPromptConflictError;
}

function isAgentPromptResponse(value: unknown): value is AgentPromptResponse {
  if (!value || typeof value !== "object") return false;
  const v = value as Record<string, unknown>;
  return (
    typeof v.agentId === "string" &&
    (v.status === "uninitialized" || v.status === "set") &&
    typeof v.body === "string" &&
    (v.origin === "agent" || v.origin === "user" || v.origin === null) &&
    typeof v.revision === "number" &&
    typeof v.updatedAtMs === "number" &&
    typeof v.maxBytes === "number"
  );
}

function isAgentPromptConflictBody(value: unknown): value is AgentPromptConflictBody {
  if (!value || typeof value !== "object") return false;
  const v = value as Record<string, unknown>;
  return typeof v.error === "string" && isAgentPromptResponse(v.current);
}

interface ParsedError {
  message: string;
  data?: unknown;
}

async function parseError(resp: Response): Promise<ParsedError> {
  const raw = await resp.text().catch(() => "");
  if (!raw) return { message: `Request failed (${resp.status})` };
  try {
    const parsed = JSON.parse(raw) as {
      error?: string | { message?: string };
      message?: string;
      error_description?: string;
    };
    let message: string | null = null;
    if (typeof parsed.message === "string") message = parsed.message;
    else if (typeof parsed.error_description === "string") message = parsed.error_description;
    else if (typeof parsed.error === "string") message = parsed.error;
    else if (
      parsed.error &&
      typeof parsed.error === "object" &&
      typeof parsed.error.message === "string"
    ) {
      message = parsed.error.message;
    }
    return { message: message ?? raw.slice(0, 200), data: parsed };
  } catch {
    // plain text fallback
  }
  return { message: raw.slice(0, 200) };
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
    const parsed = await parseError(resp);
    if (resp.status === 409 && isAgentPromptConflictBody(parsed.data)) {
      throw new AgentPromptConflictError(
        resp.status,
        parsed.message,
        parsed.data.current,
        parsed.data,
        parsed.data.code,
      );
    }
    throw new ApiError(resp.status, parsed.message, parsed.data);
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

  listAgents(): Promise<{ agents: AgentRecord[] }> {
    return apiFetch<{ agents: AgentRecord[] }>("/v1/workspace/agents");
  },

  seedAgents(): Promise<{ agents: AgentRecord[]; seeded: boolean }> {
    return apiFetch<{ agents: AgentRecord[]; seeded: boolean }>("/v1/workspace/agents/seed", {
      method: "POST",
    });
  },

  createAgent(input: AgentInput): Promise<{ agent: AgentRecord }> {
    return apiFetch<{ agent: AgentRecord }>("/v1/workspace/agents", {
      method: "POST",
      body: JSON.stringify(input),
    });
  },

  updateAgent(agentId: string, input: Partial<AgentInput>): Promise<{ agent: AgentRecord }> {
    return apiFetch<{ agent: AgentRecord }>(`/v1/workspace/agents/${encodeURIComponent(agentId)}`, {
      method: "PATCH",
      body: JSON.stringify(input),
    });
  },

  deleteAgent(agentId: string): Promise<void> {
    return apiFetch<void>(`/v1/workspace/agents/${encodeURIComponent(agentId)}`, {
      method: "DELETE",
    });
  },

  getAgentPrompt(agentId: string): Promise<AgentPromptResponse> {
    return apiFetch<AgentPromptResponse>(
      `/v1/workspace/agents/${encodeURIComponent(agentId)}/prompt`,
    );
  },

  updateAgentPrompt(
    agentId: string,
    input: { body: string; expectedRevision: number },
  ): Promise<AgentPromptResponse> {
    return apiFetch<AgentPromptResponse>(
      `/v1/workspace/agents/${encodeURIComponent(agentId)}/prompt`,
      {
        method: "PUT",
        body: JSON.stringify(input),
      },
    );
  },

  resetAgentPrompt(
    agentId: string,
    input: { expectedRevision: number },
  ): Promise<AgentPromptResponse> {
    return apiFetch<AgentPromptResponse>(
      `/v1/workspace/agents/${encodeURIComponent(agentId)}/prompt/reset`,
      {
        method: "POST",
        body: JSON.stringify(input),
      },
    );
  },

  generateAgentPrompt(
    agentId: string,
    body: { expectedRevision: number; guidance?: string },
  ): Promise<GenerateBotPromptResponse> {
    return apiFetch<GenerateBotPromptResponse>(
      `/v1/workspace/agents/${encodeURIComponent(agentId)}/prompt/generate`,
      {
        method: "POST",
        body: JSON.stringify(body),
      },
    );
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
    input: { title?: string; participantAgentIds?: string[]; maxHandoffHops?: number },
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
      agentId?: string;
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
