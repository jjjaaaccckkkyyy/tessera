// The operator-knob consistency check. The daemon original compares the
// docs/configuration.md key tables against .env.example; neither file exists
// here — tessera points operators at `tessera run --help` instead — so this
// guard checks the consistency the tables used to provide, at the source:
// every clap field in RunArgs/SimulateArgs has a well-formed long flag that
// is unique within its Args struct, and every env twin present is
// well-formed UPPER_SNAKE and unique within its struct. Run and simulate
// legitimately share twins like OPENROUTER_MODEL, so the uniqueness scope is
// per struct, not global. Env twins are optional: one-shot simulate inputs
// like --message have none.

import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const ROOT = join(new URL('.', import.meta.url).pathname, '..', '..');

const LONG_RE = /^[a-z0-9]+(-[a-z0-9]+)*$/;
const ENV_RE = /^[A-Z][A-Z0-9_]+$/;

function argBlocks(text: string): { block: string; field: string; structName: string }[] {
  const structs: { name: string; at: number }[] = [];
  for (const m of text.matchAll(/pub struct (\w+)/g)) {
    structs.push({ name: m[1], at: m.index ?? 0 });
  }
  const out: { block: string; field: string; structName: string }[] = [];
  let i = text.indexOf('#[arg(');
  while (i !== -1) {
    let depth = 0;
    let inStr = false;
    let j = i + '#[arg'.length;
    for (; j < text.length; j++) {
      const c = text[j];
      if (inStr) {
        if (c === '"') inStr = false;
        continue;
      }
      if (c === '"') inStr = true;
      else if (c === '(') depth++;
      else if (c === ')') {
        depth--;
        if (depth === 0) break;
      }
    }
    const block = text.slice(i, j + 1);
    const after = text.slice(j + 1, j + 121);
    const field = /pub\s+(\w+)\s*:/.exec(after)?.[1];
    if (field) {
      let structName = 'unknown';
      for (const s of structs) {
        if (s.at < i) structName = s.name;
      }
      out.push({ block, field, structName });
    }
    i = text.indexOf('#[arg(', j);
  }
  return out;
}

export function checkConfigDoc(): void {
  const findings: string[] = [];
  const seenLong = new Map<string, string>();
  const seenEnv = new Map<string, string>();
  let knobs = 0;
  for (const rel of ['crates/tessera/src/cli.rs', 'crates/tessera/src/config/args.rs', 'crates/tessera-sim/src/args.rs']) {
    const text = readFileSync(join(ROOT, rel), 'utf8');
    for (const { block, field, structName } of argBlocks(text)) {
      knobs++;
      const key = `${structName}.${field}`;
      const explicit = block.match(/long(?:\s*=\s*"([^"]+)")?/);
      const long = explicit?.[1] ?? (explicit ? field.replaceAll('_', '-') : null);
      if (!long) {
        findings.push(`${rel}: ${key} has no long flag`);
        continue;
      }
      if (!LONG_RE.test(long)) findings.push(`${rel}: ${key} long ${long} is not kebab-lowercase`);
      const longScope = `${structName} long --${long}`;
      if (seenLong.has(longScope)) {
        findings.push(`${rel}: ${key} duplicates --${long} of ${seenLong.get(longScope)}`);
      } else {
        seenLong.set(longScope, key);
      }
      const env = block.match(/env\s*=\s*"([^"]+)"/)?.[1];
      if (env) {
        if (!ENV_RE.test(env)) findings.push(`${rel}: ${key} env ${env} is not UPPER_SNAKE`);
        const envScope = `${structName} env ${env}`;
        if (seenEnv.has(envScope)) {
          findings.push(`${rel}: ${key} duplicates env ${env} of ${seenEnv.get(envScope)}`);
        } else {
          seenEnv.set(envScope, key);
        }
      }
    }
  }
  if (findings.length > 0) {
    console.error(`check:config-doc FAILED (${findings.length} finding(s)):`);
    for (const f of findings) console.error(`  - ${f}`);
    process.exit(1);
  }
  console.log(`check:config-doc OK (${knobs} knobs — longs well-formed and unique per struct, env twins well-formed and unique per struct)`);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) checkConfigDoc();
