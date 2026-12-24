export type RouteService = "openrouter" | "isoquant";

export interface BotSkill {
  id: string;
  name: string;
  description: string;
  promptTemplate: string;
}

export interface BotRecord {
  botId: string;
  handle: string;
  name: string;
  role: string;
  service: RouteService | null;
  model: string | null;
  effort: string | null;
  skills: BotSkill[];
  avatarColor: string;
  createdAtMs: number;
  updatedAtMs: number;
}

export type ThreadKind = "direct" | "group";

export interface ThreadRecord {
  threadId: string;
  title: string;
  kind: ThreadKind;
  participantBotIds: string[];
  maxHandoffHops: number;
  createdAtMs: number;
  updatedAtMs: number;
  lastMessageAtMs: number | null;
  lastPreview: string | null;
}

export type GenerationStatus = "queued" | "running" | "delivered" | "failed";

export interface ToolCallSummary {
  name: string;
  status: string;
  detail: string | null;
}

export interface ThreadMessageMeta {
  generationId: string;
  rootGenerationId: string;
  threadId: string;
  botId: string;
  botHandle: string;
  botName: string;
  prompt: string;
  replyText: string | null;
  status: GenerationStatus;
  error: string | null;
  hop: number;
  parentGenerationId: string | null;
  toolCalls: ToolCallSummary[];
  planSteps: string[];
  createdAtMs: number;
  settledAtMs: number | null;
}

export interface RoutineRecord {
  routineId: string;
  name: string;
  botId: string;
  threadId: string;
  prompt: string;
  intervalSecs: number;
  enabled: boolean;
  nextRunAtMs: number;
  lastRunAtMs: number | null;
  lastGenerationId: string | null;
  createdAtMs: number;
  updatedAtMs: number;
}

export interface WorkspaceMe {
  agentId: string;
  agentName: string;
  sub: string;
  clientId: string;
  scopes: string[];
  defaultService: string | null;
  defaultModel: string | null;
  openrouterEnabled: boolean;
  isoquantEnabled: boolean;
}

export interface ContextMessage {
  role: "human" | "ai";
  text: string;
}

export interface ThreadMessagesResponse {
  thread: ThreadRecord;
  summary: string | null;
  messages: ContextMessage[];
  generations: ThreadMessageMeta[];
}

export interface DispatchedTurn {
  generationId: string;
  botId: string;
  botHandle: string;
  botName: string;
  duplicate?: boolean;
  hop?: number;
}

export interface SendMessageResponse {
  generationId: string;
  rootGenerationId: string;
  threadId: string;
  outletId: string;
  eventsUrl: string;
  dispatched?: DispatchedTurn[];
}

export interface SteerResponse {
  accepted: boolean;
  generationId: string;
}

export interface TaskItem {
  generationId: string;
  interfaceId: string;
  agentName: string | null;
  description: string;
  estimatedTurns: number;
  estimateSource: string;
  registeredAt: string;
  latestSteer: string | null;
  steers: number;
}

export interface RunRoutineResponse {
  generationId: string;
  threadId: string;
  outletId: string;
  eventsUrl: string;
}

export interface OAuthSessionInfo {
  authenticated: boolean;
  sub: string;
  expires_at?: number;
  scopes?: string[];
}

export interface ActiveRefreshFamily {
  familyId: string;
  clientId: string;
  scopes: string[];
  generation: number;
  createdAt: number;
  expiresAt: number;
}

export interface OAuthSessionsResponse {
  sub: string;
  refreshFamilies: ActiveRefreshFamily[];
  activeBrowserSessions: number;
}

export interface RevokeSessionResponse {
  revoked: boolean;
  familyId: string;
}

export interface RevokeAllSessionsResponse {
  revokedFamilies: number;
  revokedBrowserSessions: number;
}

export interface OtpStartResponse {
  challengeId: string;
  expiresInSeconds?: number;
}

export interface OtpVerifyResponse {
  sub: string;
  email?: string;
  enrollmentToken?: string;
  enrollmentExpiresInSeconds?: number;
}

export interface ProfileResponse {
  sub: string;
  email?: string;
  displayName: string | null;
}

export interface TokenResponse {
  access_token: string;
  id_token: string;
  refresh_token: string;
  expires_in: number;
  token_type?: string;
}

export type AgentPromptStatus = "uninitialized" | "set";
export type AgentPromptOrigin = "agent" | "user" | null;

export interface PromptGenerationState {
  generationId: string;
  startedAtMs: number;
  guidance?: string;
}

export interface AgentPromptResponse {
  botId: string;
  status: AgentPromptStatus;
  body: string;
  origin: AgentPromptOrigin;
  revision: number;
  updatedAtMs: number;
  maxBytes: number;
  pendingGeneration?: PromptGenerationState | null;
  lastGenerationError?: string | null;
}

export interface GenerateBotPromptResponse {
  prompt: AgentPromptResponse;
  generationId: string;
  outletId: string;
  duplicate: boolean;
}

export interface AgentPromptConflictBody {
  error: string;
  code?: string;
  current: AgentPromptResponse;
}

export interface BotInput {
  handle?: string;
  name: string;
  role?: string;
  service?: RouteService | null;
  model?: string | null;
  effort?: string | null;
  skills?: BotSkill[];
  avatarColor?: string;
}

export interface ThreadInput {
  title?: string;
  kind: ThreadKind;
  participantBotIds: string[];
  maxHandoffHops?: number;
}

export interface RoutineInput {
  name: string;
  botId: string;
  threadId: string;
  prompt: string;
  intervalSecs: number;
  enabled?: boolean;
}

export interface SsePlanPayload {
  v?: number;
  event?: string;
  generationId: string;
  attemptId?: string;
  iteration?: number;
  nextIteration?: number;
  emittedAt?: string;
  text: string;
  threadId?: string;
  botId?: string;
  botHandle?: string;
  botName?: string;
}

export interface SseReplyPayload {
  v?: number;
  generationId: string;
  outcome: "delivered" | string;
  replyText?: string | null;
  error?: string | null;
  tools?: Array<{ tool?: string; name?: string; status?: string; detail?: string }>;
  threadId?: string;
  botId?: string;
  botHandle?: string;
  botName?: string;
  hop?: number;
  parentGenerationId?: string;
  rootGenerationId?: string;
}

export interface SseEphemeralPayload {
  generationId: string;
  text: string;
  seq?: number;
  threadId?: string;
  botId?: string;
  botHandle?: string;
  botName?: string;
  status?: string;
  detail?: string;
  name?: string;
}

export type SseConnectionState =
  | "idle"
  | "connecting"
  | "live"
  | "refreshing"
  | "reconnecting"
  | "error";
