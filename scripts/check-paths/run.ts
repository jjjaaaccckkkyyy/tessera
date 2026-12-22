// The path-reference drift check. Scope, enforced exactly: file references
// written as crates/…, src/…, tests/…, or scripts/… with a code extension,
// in any .md/.rs/.ts/.mjs file under the repo — with or without a `:line`
// anchor — must name a file that exists on disk. The README layout block
// abbreviates crate paths as src/…, so a src/ or tests/ token also resolves
// against crates/tessera/. Tokens attributed to the source daemon on the
// same line ("Port of the daemon's scripts/…") are lineage notes, not
// drift, and are skipped. Immutable records are exempt: docs/adr/ holds
// decisions whose paths were true when written. A deliberate dead-path
// mention opts out by naming its exact token on the same line
// (`check-paths:ignore path/to/file.rs — reason`); nothing else on that line
// is ignored.

import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';


const ROOT = join(new URL('.', import.meta.url).pathname, '..', '..');

const TOKEN = /(?<![\w/-])((?:crates|src|tests|scripts)\/[A-Za-z0-9_.@/-]+\.(?:rs|ts|mjs|js|cjs))(?![\w.])(?::\d+(?:-\d+)?)?/g;

const SCANNED_EXTS = ['.md', '.rs', '.ts', '.mjs'];

const IGNORE = /check-paths:ignore\s+([^\s<>`]+)/g;

const isExempt = (file: string): boolean => file.startsWith('docs/adr/');

function walk(dir: string, out: string[]): void {
  for (const entry of readdirSync(dir)) {
    if (entry === '.git' || entry === '.local' || entry === 'node_modules' || entry === 'target' || entry === 'dist') continue;
    const full = join(dir, entry);
    if (statSync(full).isDirectory()) {
      walk(full, out);
      continue;
    }
    if (!SCANNED_EXTS.some((ext) => entry.endsWith(ext))) continue;
    if (!isExempt(relative(ROOT, full))) out.push(full);
  }
}

function onDisk(token: string): boolean {
  if (existsSync(join(ROOT, token))) return true;
  if (token.startsWith('src/') || token.startsWith('tests/')) {
    return existsSync(join(ROOT, 'crates', 'tessera', token));
  }
  return false;
}

export function checkPaths(): void {
  const files: string[] = [];
  walk(ROOT, files);

  const findings: string[] = [];
  let references = 0;
  for (const file of files) {
    const rel = relative(ROOT, file);
    let fence: string | undefined;
    readFileSync(file, 'utf8').split('\n').forEach((line, i) => {
      const ignored = new Set([...line.matchAll(IGNORE)].map((m) => m[1]));
      for (const match of line.matchAll(TOKEN)) {
        references++;
        if (ignored.has(match[1])) continue;
        if (/daemon/i.test(line.slice(0, match.index))) continue;
        if (!onDisk(match[1])) findings.push(`${rel}:${i + 1}: ${match[1]}`);
      }
      if (!file.endsWith('.md')) return;
      const marker = /^\s{0,3}(`{3,}|~{3,})/.exec(line)?.[1];
      if (marker !== undefined) {
        if (fence === undefined) fence = marker;
        else if (marker[0] === fence[0] && marker.length >= fence.length) fence = undefined;
        return;
      }
      if (fence !== undefined) return;
      for (const match of line.matchAll(/\[[^\]]*\]\(([^)\s]+)\)/g)) {
        const target = match[1];
        if (/^(?:https?:\/\/|mailto:|#)/i.test(target)) continue;
        references++;
        if (ignored.has(target)) continue;
        if (!existsSync(resolve(dirname(file), target.split('#')[0]))) {
          findings.push(`${rel}:${i + 1}: ${target}`);
        }
      }
    });
  }

  if (findings.length > 0) {
    console.error(`check:paths FAILED (${findings.length} dead reference${findings.length === 1 ? '' : 's'}):`);
    for (const finding of findings) console.error(`  - ${finding}`);
    process.exit(1);
  }
  if (references === 0) {
    console.error('check:paths found no references — a wiring regression, not a pass');
    process.exit(1);
  }
  console.log(`check:paths OK (${references} references across ${files.length} files)`);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) checkPaths();
