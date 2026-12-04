// Sync bundled prompt fallbacks from Langfuse Prompt Management.
//
// Pulls every mapped prompt at the `production` label and rewrites only the
// matching template consts in crates/tessera/src/generation/prompts.rs.
// `--prompt-name` narrows the run to one. A persona or tools-guide body that
// is empty upstream syncs as '' — the level's inert state, not a drift to
// fix.
//
// Dry-run by default; nothing is written unless --write is passed.
// Run with `node run.ts` (Node >= 24).
//
// Port of the daemon's scripts/sync-fallback-prompt.ts. The fetch goes
// through the same public REST shape the daemon's own prompt source reads
// (`GET /api/public/v2/prompts/{name}?label={label}` with the key pair as
// basic auth), so this script needs no SDK dependency. Prompt names are the
// tessera-* operator names, not the daemon's gordon-* ones.

import { readFile, writeFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';

const PROMPTS_RELATIVE = '../../crates/tessera/src/generation/prompts.rs';

// Every prompt this script may sync, mapped to the const it rewrites and
// the anchored pattern that matches it. Rust consts are single-line
// regular literals or raw `r#"..."#` literals (the core body is raw and
// multiline, so the pattern spans lines).
export interface SyncTarget { readonly declaration: string; readonly pattern: RegExp }
const DECLARATIONS: Record<string, SyncTarget> = {
  'tessera-core': {
    declaration: 'pub const BUNDLED_CORE_TEMPLATE',
    pattern: /^pub const BUNDLED_CORE_TEMPLATE: &str = (r#".*?"#|".*?");$/ms
  },
  'tessera-identity': {
    declaration: 'pub const BUNDLED_IDENTITY_TEMPLATE',
    pattern: /^pub const BUNDLED_IDENTITY_TEMPLATE: &str = (r#".*?"#|".*?");$/ms
  },
  'tessera-persona': {
    declaration: 'pub const BUNDLED_PERSONA_TEMPLATE',
    pattern: /^pub const BUNDLED_PERSONA_TEMPLATE: &str = (r#".*?"#|".*?");$/ms
  },
  'tessera-tools-guide': {
    declaration: 'pub const BUNDLED_TOOLS_GUIDE_TEMPLATE',
    pattern: /^pub const BUNDLED_TOOLS_GUIDE_TEMPLATE: &str = (r#".*?"#|".*?");$/ms
  }
};

// Mirrors DEFAULT_PROMPT_LABEL in the daemon config.
const DEFAULT_LABEL = 'production';
// Mirrors the `langfuse-prompt-resolution-budget-ms` default (5_000).
const DEFAULT_BUDGET_MS = 5_000;

type SyncMode = 'dry-run' | 'write' | 'check';

interface CliOptions {
  promptName: string | undefined;
  label: string | undefined;
  budgetMs: number | undefined;
  mode: SyncMode;
}

interface ResolvedOptions {
  promptNames: string[];
  label: string;
  budgetMs: number;
  mode: SyncMode;
  publicKey: string;
  secretKey: string;
  baseUrl: string | undefined;
}

export interface LangfusePrompt {
  name: string;
  version: number;
  label: string;
  template: string;
}

const RAW_OPEN = 'r#"';
const RAW_CLOSE = '"#';

export function decodeRustStringLiteral (literal: string): string {
  if (literal.startsWith(RAW_OPEN) && literal.endsWith(RAW_CLOSE)) {
    return literal.slice(RAW_OPEN.length, -RAW_CLOSE.length);
  }
  if (!literal.startsWith('"') || !literal.endsWith('"')) {
    throw new Error(`decodeRustStringLiteral: not a string literal (${JSON.stringify(literal.slice(0, 32))})`);
  }
  const inner = literal.slice(1, -1);
  let out = '';
  for (let i = 0; i < inner.length; i += 1) {
    const ch = inner[i];
    if (ch !== '\\') {
      out += ch;
      continue;
    }
    i += 1;
    const esc = inner[i];
    if (esc === undefined) throw new Error('decodeRustStringLiteral: trailing backslash');
    switch (esc) {
      case 'n': out += '\n'; break;
      case 'r': out += '\r'; break;
      case 't': out += '\t'; break;
      case '0': out += '\0'; break;
      case '\\': out += '\\'; break;
      case '"': out += '"'; break;
      case "'": out += "'"; break;
      case 'u': {
        if (inner[i + 1] !== '{') throw new Error('decodeRustStringLiteral: expected \\u{...}');
        const close = inner.indexOf('}', i + 2);
        if (close === -1) throw new Error('decodeRustStringLiteral: unterminated \\u{...}');
        out += String.fromCodePoint(Number.parseInt(inner.slice(i + 2, close), 16));
        i = close;
        break;
      }
      case 'x': {
        out += String.fromCharCode(Number.parseInt(inner.slice(i + 1, i + 3), 16));
        i += 2;
        break;
      }
      default: throw new Error(`decodeRustStringLiteral: unknown escape \\${esc}`);
    }
  }
  return out;
}

export function encodeRustStringLiteral (value: string): string {
  if (!value.includes('"#')) return `${RAW_OPEN}${value}${RAW_CLOSE}`;
  let out = '"';
  for (const ch of value) {
    if (ch === '\\') out += '\\\\';
    else if (ch === '"') out += '\\"';
    else if (ch === '\n') out += '\\n';
    else if (ch === '\r') out += '\\r';
    else if (ch === '\t') out += '\\t';
    else if (ch === String.fromCharCode(8232)) out += '\\u{2028}';
    else if (ch === String.fromCharCode(8233)) out += '\\u{2029}';
    else out += ch;
  }
  return `${out}"`;
}

export function rewriteBundledTemplate (source: string, template: string, target: SyncTarget): { source: string; changed: boolean } {
  const match = target.pattern.exec(source);
  if (match === null) {
    throw new Error(`rewriteBundledTemplate: ${target.declaration} not found (string const expected)`);
  }
  if (target.pattern.exec(source.slice(match.index + match[0].length)) !== null) {
    throw new Error(`rewriteBundledTemplate: multiple ${target.declaration} declarations found, refusing to guess`);
  }
  const literal = match[1] ?? '';
  const current = decodeRustStringLiteral(literal);
  if (current === template) return { source, changed: false };
  const next = `${target.declaration}: &str = ${encodeRustStringLiteral(template)};`;
  return { source: source.slice(0, match.index) + next + source.slice(match.index + match[0].length), changed: true };
}

function usage (): string {
  return [
    'usage: sync-fallback-prompts [--prompt-name <name>] [--label <label>] [--budget-ms <n>] [--write|--check|--dry-run]',
    '',
    'Pull every mapped prompt from Langfuse and sync its bundled template const.',
    '',
    '  --prompt-name <name>  sync only this prompt (tessera-core, tessera-persona, tessera-tools-guide or tessera-identity; default: all)',
    '  --label <label>       prompt label to fetch (default: production)',
    '  --budget-ms <n>       fetch timeout in ms (default: $LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS or 5000)',
    '  --write               rewrite drifted consts (default: dry-run)',
    '  --dry-run             fetch, compare, and report without writing',
    '  --check               like dry-run but exits 1 when any bundled copy drifts',
    '  -h, --help            show this help',
    '',
    'An empty synced body writes \'\' — the persona and tools-guide levels\' inert state, not a drift to fix.',
    '',
    'Requires LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY (LANGFUSE_BASE_URL optional).'
  ].join('\n');
}

export function parseArgs (argv: string[]): { help: boolean; options: CliOptions } {
  const options: CliOptions = { promptName: undefined, label: undefined, budgetMs: undefined, mode: 'dry-run' };
  let help = false;
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i] ?? '';
    const [flag, inline] = arg.startsWith('--') && arg.includes('=') ? [arg.slice(0, arg.indexOf('=')), arg.slice(arg.indexOf('=') + 1)] : [arg, undefined];
    const valueOf = (name: string): string => {
      if (inline !== undefined && flag === name) return inline;
      const next = argv[i + 1];
      if (inline === undefined && next !== undefined && !next.startsWith('-')) {
        i += 1;
        return next;
      }
      throw new Error(`parseArgs: ${name} requires a value (got ${JSON.stringify(arg)})`);
    };
    if (flag === '--prompt-name') options.promptName = valueOf('--prompt-name');
    else if (flag === '--label') options.label = valueOf('--label');
    else if (flag === '--budget-ms') {
      const raw = valueOf('--budget-ms');
      const parsed = Number(raw);
      if (!Number.isInteger(parsed) || parsed < 1) throw new Error(`parseArgs: --budget-ms must be a positive integer (got ${JSON.stringify(raw)})`);
      options.budgetMs = parsed;
    } else if (flag === '--write' && inline === undefined) {
      if (options.mode === 'check') throw new Error('parseArgs: --write and --check are mutually exclusive');
      options.mode = 'write';
    } else if (flag === '--check' && inline === undefined) {
      if (options.mode === 'write') throw new Error('parseArgs: --write and --check are mutually exclusive');
      options.mode = 'check';
    } else if (flag === '--dry-run' && inline === undefined) {
      options.mode = 'dry-run';
    } else if ((flag === '--help' || arg === '-h') && inline === undefined) {
      help = true;
    } else {
      throw new Error(`parseArgs: unknown argument ${JSON.stringify(arg)}`);
    }
  }
  if (options.promptName !== undefined && options.promptName.length === 0) throw new Error('parseArgs: --prompt-name must not be empty');
  if (options.label !== undefined && options.label.length === 0) throw new Error('parseArgs: --label must not be empty');
  return { help, options };
}

export function resolveOptions (cli: CliOptions, env: NodeJS.ProcessEnv): ResolvedOptions {
  if (env.PROMPT_FETCH_BUDGET_MS !== undefined) {
    throw new Error('sync:fallback: PROMPT_FETCH_BUDGET_MS was renamed; use LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS instead');
  }
  const publicKey = env.LANGFUSE_PUBLIC_KEY ?? '';
  const secretKey = env.LANGFUSE_SECRET_KEY ?? '';
  if (publicKey.length === 0 || secretKey.length === 0) {
    throw new Error('sync:fallback: LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY are required to fetch the prompt');
  }
  let promptNames = Object.keys(DECLARATIONS);
  if (cli.promptName !== undefined) {
    if (DECLARATIONS[cli.promptName] === undefined) {
      throw new Error(`sync:fallback: unknown prompt name ${JSON.stringify(cli.promptName)} — this script only syncs ${promptNames.join(', ')}`);
    }
    promptNames = [cli.promptName];
  }
  const label = cli.label ?? DEFAULT_LABEL;
  let budgetMs = cli.budgetMs ?? DEFAULT_BUDGET_MS;
  const rawBudget = env.LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS;
  if (cli.budgetMs === undefined && rawBudget !== undefined && rawBudget.length > 0) {
    const parsed = Number(rawBudget);
    if (!Number.isInteger(parsed) || parsed < 1) {
      throw new Error(`sync:fallback: LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS must be a positive integer (got ${JSON.stringify(rawBudget)})`);
    }
    budgetMs = parsed;
  }
  const baseUrl = env.LANGFUSE_BASE_URL !== undefined && env.LANGFUSE_BASE_URL.length > 0 ? env.LANGFUSE_BASE_URL : undefined;
  return { promptNames, label, budgetMs, mode: cli.mode, publicKey, secretKey, baseUrl };
}

function extractTemplate (fetched: unknown, promptName: string): { template: string; version: number; name: string } {
  if (typeof fetched !== 'object' || fetched === null || !('prompt' in fetched)) {
    throw new Error(`sync:fallback: unexpected Langfuse prompt shape for ${JSON.stringify(promptName)} (no 'prompt' field)`);
  }
  const record = fetched as { prompt: unknown; version?: unknown; name?: unknown };
  if (typeof record.prompt !== 'string') {
    throw new Error(`sync:fallback: prompt ${JSON.stringify(promptName)} is not a text prompt — the bundled fallback only syncs text prompts`);
  }
  const version = Number(record.version);
  if (!Number.isInteger(version)) {
    throw new Error(`sync:fallback: prompt ${JSON.stringify(promptName)} returned a non-integer version (${JSON.stringify(record.version)})`);
  }
  const name = typeof record.name === 'string' && record.name.length > 0 ? record.name : promptName;
  return { template: record.prompt, version, name };
}

async function fetchPrompt (resolved: ResolvedOptions, promptName: string): Promise<LangfusePrompt> {
  const base = (resolved.baseUrl ?? 'https://cloud.langfuse.com').replace(/\/+$/, '');
  const url = `${base}/api/public/v2/prompts/${encodeURIComponent(promptName)}?label=${encodeURIComponent(resolved.label)}`;
  const credentials = Buffer.from(`${resolved.publicKey}:${resolved.secretKey}`).toString('base64');
  let response: Response;
  try {
    response = await fetch(url, {
      headers: { authorization: `Basic ${credentials}` },
      signal: AbortSignal.timeout(resolved.budgetMs)
    });
  } catch (err) {
    throw new Error(`sync:fallback: Langfuse prompt fetch exceeded ${String(resolved.budgetMs)} ms (${err instanceof Error ? err.message : String(err)})`);
  }
  if (!response.ok) {
    throw new Error(`sync:fallback: Langfuse answered ${String(response.status)} for ${JSON.stringify(promptName)}`);
  }
  const { template, version, name } = extractTemplate(await response.json(), promptName);
  return { name, version, label: resolved.label, template };
}

async function main (argv: string[], env: NodeJS.ProcessEnv): Promise<number> {
  let parsed: { help: boolean; options: CliOptions };
  try {
    parsed = parseArgs(argv);
  } catch (err) {
    process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n\n${usage()}\n`);
    return 2;
  }
  if (parsed.help) {
    process.stdout.write(`${usage()}\n`);
    return 0;
  }
  let resolved: ResolvedOptions;
  try {
    resolved = resolveOptions(parsed.options, env);
  } catch (err) {
    process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n`);
    return 2;
  }
  const promptsPath = new URL(PROMPTS_RELATIVE, import.meta.url);
  let source = await readFile(promptsPath, 'utf8');
  let anyChanged = false;
  for (const promptName of resolved.promptNames) {
    let prompt: LangfusePrompt;
    try {
      prompt = await fetchPrompt(resolved, promptName);
    } catch (err) {
      process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n`);
      return 1;
    }
    const target = DECLARATIONS[promptName];
    if (target === undefined) throw new Error(`sync:fallback: no bundled const mapped for ${JSON.stringify(promptName)}`);
    const rewrite = rewriteBundledTemplate(source, prompt.template, target);
    const status = rewrite.changed ? (resolved.mode === 'write' ? 'updated' : 'drift') : 'up-to-date';
    process.stdout.write(`sync:fallback ${prompt.name} v${String(prompt.version)} (${prompt.label}): ${status} changed=${rewrite.changed ? 'true' : 'false'}\n`);
    source = rewrite.source;
    anyChanged = anyChanged || rewrite.changed;
  }
  if (anyChanged && resolved.mode === 'write') {
    await writeFile(promptsPath, source, 'utf8');
  }
  return anyChanged && resolved.mode === 'check' ? 1 : 0;
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const code = await main(process.argv.slice(2), process.env).catch((err: unknown) => {
    process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n`);
    return 1;
  });
  process.exit(code);
}
