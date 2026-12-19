// The docs-flags check, tessera direction: every `--flag` named in
// current-facing docs that is not a known foreign-tool flag must be a flag
// the CLI actually serves. The daemon original checks the reverse (every
// served flag documented in docs/configuration.md); that direction has no
// target here — tessera names no key table and points operators at
// `tessera run --help` instead — so this guard is a typo catcher, not a
// coverage gate. Source of truth is static: the `#[arg]` long names in
// crates/tessera/src/cli.rs, crates/tessera/src/config/args.rs and crates/tessera-sim/src/args.rs.
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const ROOT = join(new URL('.', import.meta.url).pathname, '..', '..');

const FOREIGN: Record<string, true> = {
  'add-assignee': true, 'add-blocked-by': true, 'add-label': true, 'add-sub-issue': true, 'all-targets': true,
  'blocked-by': true, 'body': true, 'check': true, 'comment': true, 'comments': true, 'features': true, 'bin': true,
  'jq': true, 'json': true, 'label': true, 'method': true, 'paginate': true, 'parent': true, 'remove-label': true,
  'state': true, 'title': true, 'workspace': true,
};

function argBlocks(text: string): string[] {
  const blocks: string[] = [];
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
    blocks.push(text.slice(i, j + 1));
    i = text.indexOf('#[arg(', j);
  }
  return blocks;
}

export function servedFlags(): Set<string> {
  const flags = new Set<string>();
  for (const rel of ['crates/tessera/src/cli.rs', 'crates/tessera/src/config/args.rs', 'crates/tessera-sim/src/args.rs']) {
    const text = readFileSync(join(ROOT, rel), 'utf8');
    for (const block of argBlocks(text)) {
      const at = text.indexOf(block);
      const after = text.slice(at + block.length, at + block.length + 120);
      const field = /pub\s+(\w+)\s*:/.exec(after)?.[1];
      const explicit = block.match(/long\s*=\s*"([^"]+)"/);
      if (explicit) {
        flags.add(explicit[1]);
      } else if (/\blong\b/.test(block) && field) {
        flags.add(field.replaceAll('_', '-'));
      }
    }
  }
  if (flags.size === 0) {
    console.error('check:flags — parsed no flags from cli.rs/config.rs');
    process.exit(1);
  }
  return flags;
}

function scanFiles(): string[] {
  const files = ['README.md', 'GLOSSARY.md', 'AGENTS.md'];
  try {
    for (const f of readdirSync(join(ROOT, 'docs', 'agents'))) {
      files.push(`docs/agents/${f}`);
    }
  } catch { /* docs/agents is optional */ }
  return files;
}

export function checkFlagsDoc(): void {
  const served = servedFlags();
  const findings: string[] = [];
  for (const path of scanFiles()) {
    let text: string;
    try {
      text = readFileSync(join(ROOT, path), 'utf8');
    } catch {
      continue;
    }
    const lines = text.split('\n');
    for (let i = 0; i < lines.length; i++) {
      for (const m of lines[i].matchAll(/--([a-z][a-z0-9-]*)/g)) {
        const flag = m[1];
        if (flag === 'help' || flag === 'version') continue;
        if (served.has(flag) || FOREIGN[flag]) continue;
        findings.push(`${path}:${i + 1}: --${flag} is named in docs but served by no tessera flag (foreign? add to FOREIGN)`);
      }
    }
  }
  if (findings.length > 0) {
    console.error(`check:flags — ${findings.length} unknown flag mention(s):`);
    for (const f of findings) console.error(`  ${f}`);
    process.exit(1);
  }
  console.log(`check:flags OK (${served.size} served flags — every tessera --flag in current-facing docs is served)`);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) checkFlagsDoc();
