// Reference schema for the Tessera Envelope, written in zod 4.6.7 to mirror the
// source daemon's EnvelopeV1 with the ADR-0001/0002/0006/0007 field changes.
// `run.ts` evaluates the case table against it and writes the expected 400
// details and normalized envelopes the Rust validator is tested against.
import { z } from 'zod';

export const firstIssueDetail = (error: z.ZodError): string => {
  const issue = error.issues[0];
  if (issue === undefined) return error.message;
  const at = issue.path.length > 0 ? issue.path.join('.') : '(root)';
  return `${at}: ${issue.message}`;
};

export const MCP_PROTOCOL_VERSIONS = ['2026-07-28', '2025-11-25', '2025-06-18', '2025-03-26', '2024-11-05'] as const;
export const MODEL_VARIANTS = ['nitro', 'floor'] as const;
export const EFFORT_VOCABULARY = ['max', 'xhigh', 'high', 'medium', 'low', 'minimal', 'none'] as const;
export const AGENT_ID_MAX = 256;

const modelId = z.string().refine(value => value.trim().length > 0, 'model must not be empty');
const openRouterRoute = z.strictObject({ service: z.literal('openrouter'), model: modelId, variant: z.enum(MODEL_VARIANTS).optional() });
const inferenceRoute = z.discriminatedUnion('service', [openRouterRoute]);
const orderedPolicy = z.tuple([inferenceRoute], inferenceRoute);
type InferencePolicy = z.infer<typeof orderedPolicy>;
const legacyPolicy = z.strictObject({ primary: openRouterRoute, fallback: z.null() })
  .transform(({ primary }): InferencePolicy => [primary]);
// Isoquant is deferred (spec #1); name it at the route instead of a bare union failure.
export const InferencePolicyV1 = z.preprocess((value, ctx) => {
  const candidates: Array<[unknown, PropertyKey[]]> = Array.isArray(value)
    ? value.map((entry, i) => [entry, [i]])
    : typeof value === 'object' && value !== null
      ? [['primary' in value ? value.primary : undefined, ['primary']], ['fallback' in value ? value.fallback : undefined, ['fallback']]]
      : [];
  for (const [entry, path] of candidates) {
    if (typeof entry === 'object' && entry !== null && 'service' in entry && entry.service === 'isoquant') {
      ctx.addIssue({ code: 'custom', path: [...path, 'service'], message: 'isoquant routes are not supported; use openrouter' });
    }
  }
  return value;
}, z.union([orderedPolicy, legacyPolicy]));

const IdentifierListV1 = z.array(z.string().min(1));
const NonnegativeV1 = z.number().min(0);
const SortByV1 = z.enum(['price', 'throughput', 'latency']);
const PerformancePreferenceV1 = z.union([
  NonnegativeV1,
  z.strictObject({ p50: NonnegativeV1.optional(), p75: NonnegativeV1.optional(), p90: NonnegativeV1.optional(), p99: NonnegativeV1.optional() })
]);
export const OpenRouterProviderV1 = z.strictObject({
  order: IdentifierListV1.optional(),
  only: IdentifierListV1.optional(),
  ignore: IdentifierListV1.optional(),
  quantizations: IdentifierListV1.optional(),
  allow_fallbacks: z.boolean().optional(),
  require_parameters: z.boolean().optional(),
  zdr: z.boolean().optional(),
  enforce_distillable_text: z.boolean().optional(),
  data_collection: z.enum(['allow', 'deny']).optional(),
  sort: z.union([SortByV1, z.strictObject({ by: SortByV1, partition: z.enum(['model', 'none']).optional() })]).optional(),
  preferred_min_throughput: PerformancePreferenceV1.optional(),
  preferred_max_latency: PerformancePreferenceV1.optional(),
  max_price: z.strictObject({
    prompt: NonnegativeV1.optional(), completion: NonnegativeV1.optional(), request: NonnegativeV1.optional(), image: NonnegativeV1.optional()
  }).optional()
});

const REPLY_TO_SECRET_MIN = 16;
const httpsOrLoopbackHttp = (value: string): boolean => {
  try {
    const { protocol, hostname } = new URL(value);
    if (protocol === 'https:') return true;
    if (protocol !== 'http:') return false;
    if (hostname === 'localhost' || hostname === '[::1]') return true;
    const octets = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(hostname);
    return octets !== null && octets.slice(1).every((octet) => Number(octet) <= 255);
  } catch {
    return false;
  }
};
const ReplyToV1 = z.object({
  url: z.string().refine(httpsOrLoopbackHttp, { message: 'url must be https (loopback http allowed)' }),
  secret: z.string().min(REPLY_TO_SECRET_MIN, { message: `secret must be at least ${String(REPLY_TO_SECRET_MIN)} characters` })
});

const ModelRoutingV1 = z.preprocess((value, ctx) => {
  if (typeof value === 'object' && value !== null) {
    for (const [field, replacement] of [
      ['providers', 'openrouter_provider.order'],
      ['quantization', 'openrouter_provider.quantizations as an array'],
      ['allowFallbacks', 'openrouter_provider.allow_fallbacks']
    ] as const) {
      if (field in value) ctx.addIssue({ code: 'custom', path: [field], message: `was removed; use top-level ${replacement}` });
    }
  }
  return value;
}, z.strictObject({
  slug: z.string().min(1).refine(value => value.trim().length > 0, 'slug must not be empty'),
  variant: z.enum(MODEL_VARIANTS).optional()
}));

const SearchEntryV1 = z.union([z.string().min(1), z.array(z.string().min(1)).min(1)]);
const SearchContentV1 = z.object({ summaries: z.boolean().optional(), budgetTokens: z.number().int().min(1).optional() }).strict();
const rejectRemovedCount = <T extends z.ZodType>(schema: T) => z.preprocess((value, ctx) => {
  if (typeof value === 'object' && value !== null && 'maxRounds' in value) {
    ctx.addIssue({ code: 'custom', path: ['maxRounds'], message: 'was removed; use generation.maxTurn for the shared advisory turn suggestion' });
  }
  return value;
}, schema);
const SearchV1 = rejectRemovedCount(z.strictObject({
  provider: z.array(SearchEntryV1).min(1).optional(),
  content: SearchContentV1.optional(),
  since: z.string().optional(),
  includeDomains: z.array(z.string().min(1)).optional(),
  excludeDomains: z.array(z.string().min(1)).optional(),
  snippets: z.boolean().optional(),
  native: z.record(z.string().min(1), z.looseObject({})).optional()
}));
const FetchV1 = rejectRemovedCount(z.strictObject({
  off: z.boolean().optional(),
  methods: z.array(z.string().min(1)).min(1).optional(),
  maxHops: z.number().int().min(0).optional(),
  timeoutMs: z.number().int().min(100).optional(),
  maxResponseBytes: z.number().int().min(1024).optional()
}));
const PromptSelectionV1 = z.object({ name: z.string().min(1), label: z.string().min(1).optional() }).strict();
const DynamicPromptSelectionV1 = z.string()
  .min(1, { message: 'must be a non-empty prompt name' })
  .max(128, { message: 'must be at most 128 characters' })
  .regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/, { message: 'must start alphanumeric and carry only alphanumerics, dots, underscores, and hyphens' });
const GenerationBoundsV1 = rejectRemovedCount(z.strictObject({
  totalMs: z.number().int().min(1000).optional(),
  idleMs: z.number().int().min(1000).optional(),
  maxTurn: z.number().int().min(1).optional(),
  recursionLimit: z.number().int().min(1).optional()
}));
const McpInlineServerV1 = z.object({
  url: z.string().min(1),
  protocolVersion: z.enum(MCP_PROTOCOL_VERSIONS).optional(),
  headers: z.record(z.string().min(1), z.string().min(1)).optional(),
  actor: z.literal(true).optional()
}).strict();
const MCP_SERVERS_CAP = 16;
const INLINE_OPERATOR_KEYS = ['tokenEnv', 'auth'] as const;
const McpServerEntryV1 = z.preprocess((value, ctx) => {
  if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
    for (const key of INLINE_OPERATOR_KEYS) {
      if (key in value) {
        ctx.issues.push({ code: 'custom', input: value, path: [key], message: `${key} is an operator-only key on an inline server entry` });
        return z.NEVER;
      }
    }
  }
  return value;
}, z.union([z.string().min(1), McpInlineServerV1]));
const ACTOR_ASSERTION_CAP = 8192;
const ActorV1 = z.object({
  assertion: z.string().refine((value) => Buffer.byteLength(value, 'utf8') <= ACTOR_ASSERTION_CAP, {
    message: `assertion must be at most ${String(ACTOR_ASSERTION_CAP)} bytes`
  })
}).strict();
const McpV1 = rejectRemovedCount(z.strictObject({
  servers: z.array(McpServerEntryV1).min(1).max(MCP_SERVERS_CAP).optional(),
  tools: z.array(z.string().min(1)).min(1).optional()
}));
const AmbientLocationV1 = z.object({
  city: z.string().min(1).optional(),
  country: z.string().min(1).optional(),
  region: z.string().min(1).optional(),
  label: z.string().min(1).optional()
}).strict().refine(
  (l) => l.city !== undefined || l.country !== undefined || l.region !== undefined || l.label !== undefined,
  { message: 'must carry at least one member (city, country, region, or label)' }
);
const AmbientV1 = z.object({
  timezone: z.string().min(1).optional(),
  locale: z.string().min(1).optional(),
  location: AmbientLocationV1.optional()
}).strict().refine(
  (a) => a.timezone !== undefined || a.locale !== undefined || a.location !== undefined,
  { message: 'must carry at least one fact (timezone, locale, or location)' }
);

const REMOVED_ROOT_KEYS = [
  ['bundle', 'was removed; use fetch.off to opt out of fetch'],
  ['provider', 'was removed; use openrouter_provider'],
  ['persona', 'was removed; use prompt'],
  ['context', 'was removed; Tessera loads Agent context from its store by agentId + interfaceId'],
  ['conversationId', 'was removed; Agent context is keyed by agentId + interfaceId']
] as const;

export const EnvelopeV1 = z.preprocess((value, ctx) => {
  if (typeof value === 'object' && value !== null) {
    for (const [key, message] of REMOVED_ROOT_KEYS) {
      if (key in value) ctx.addIssue({ code: 'custom', path: [key], message });
    }
    if ('model' in value && value.model !== undefined && 'inference' in value && value.inference !== undefined) {
      ctx.addIssue({ code: 'custom', path: ['inference'], message: 'cannot be combined with legacy model' });
    }
  }
  return value;
}, z.object({
  v: z.literal(1),
  agentId: z.string().min(1).max(AGENT_ID_MAX),
  agentName: z.string().min(1).optional(),
  interfaceId: z.string().min(1),
  prompt: z.string(),
  generationId: z.string().min(1),
  triage: z.object({ confidence: z.number(), gate: z.number(), questions: z.array(z.unknown()) }),
  retries: z.number().int().min(0).default(0),
  queuedAt: z.iso.datetime(),
  replyTo: ReplyToV1.optional(),
  outletId: z.string().min(1).max(256).refine(v => v.trim().length > 0, 'outletId must not be empty or whitespace-only').optional(),
  reportPlan: z.boolean().optional(),
  model: ModelRoutingV1.optional(),
  inference: InferencePolicyV1.optional(),
  openrouter_provider: OpenRouterProviderV1.optional(),
  search: SearchV1.optional(),
  fetch: FetchV1.optional(),
  systemPromptTemplate: PromptSelectionV1.optional(),
  dynamicPrompt: DynamicPromptSelectionV1.optional(),
  generation: GenerationBoundsV1.optional(),
  mcp: McpV1.optional(),
  actor: ActorV1.optional(),
  effort: z.enum(EFFORT_VOCABULARY).optional(),
  temperature: z.number().min(0).max(2).optional(),
  maxOutputTokens: z.number().int().min(1).max(Number.MAX_SAFE_INTEGER).optional(),
  ambient: AmbientV1.optional()
}));

export type Envelope = z.infer<typeof EnvelopeV1>;

// Legacy `model` becomes a single OpenRouter route and leaves the canonical envelope.
export function canonical (envelope: Envelope, defaultRoute: InferencePolicy): Envelope {
  const { model, ...rest } = envelope;
  const inference: InferencePolicy = envelope.inference
    ?? (model === undefined ? defaultRoute : [{ service: 'openrouter', model: model.slug, ...(model.variant === undefined ? {} : { variant: model.variant }) }]);
  return { ...rest, inference };
}
