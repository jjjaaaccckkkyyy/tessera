// The ADR ledger check: numbering is dense and unique from 0001, and every
// ADR-NNNN citation outside the ledger's own history resolves to a ledger
// file. Tessera convention differs from the daemon original in one place:
// citations INSIDE docs/adr/ are port-lineage history and may name the
// source daemon's ledger (e.g. a double-digit source number in
// 0001-tessera-owns-context.md), so the existence rule applies only outside
// docs/adr/. The label-names-file rule still applies everywhere: a link
// labelled ADR-0007 must point at the 0007 file.
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const ROOT = join(new URL('.', import.meta.url).pathname, '..', '..');
const ADR_DIR = join(ROOT, 'docs', 'adr');

const SCANNED_EXTS = ['.md', '.rs', '.ts', '.mjs', '.sh'];

function walk(dir: string, out: string[]): string[] {
  for (const name of readdirSync(dir)) {
    if (name === 'node_modules' || name === 'dist' || name === 'target' || name.startsWith('.')) continue;
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else if (SCANNED_EXTS.some((ext) => name.endsWith(ext))) out.push(p);
  }
  return out;
}

export function checkAdrLedger(): void {
  const files = readdirSync(ADR_DIR).filter((f) => f.endsWith('.md')).sort();
  const numbers = files.map((f) => Number(f.slice(0, 4)));
  const findings: string[] = [];

  if (files.some((f) => !/^\d{4}-.+\.md$/.test(f))) {
    findings.push(`docs/adr holds a file outside the NNNN-name.md convention`);
  }
  const seen = new Set<number>();
  for (const n of numbers) {
    if (seen.has(n)) findings.push(`duplicate ADR number ${String(n).padStart(4, '0')} in docs/adr`);
    seen.add(n);
  }
  const sorted = [...numbers].sort((a, b) => a - b);
  for (let i = 0; i < sorted.length; i++) {
    if (sorted[i] !== i + 1) {
      findings.push(`ADR numbering not dense from 0001: position ${i + 1} holds ${String(sorted[i]).padStart(4, '0')} (expected ${String(i + 1).padStart(4, '0')}) — renumber the newer imposter, sweep its citations`);
      break;
    }
  }

  const ledger = new Set(numbers);
  const citationFiles = [
    join(ROOT, 'README.md'),
    join(ROOT, 'ARCHITECTURE.md'),
    join(ROOT, 'GLOSSARY.md'),
    join(ROOT, 'AGENTS.md'),
    ...walk(join(ROOT, 'docs'), []),
    ...walk(join(ROOT, 'crates'), []),
    ...walk(join(ROOT, 'scripts'), []),
  ];
  for (const path of citationFiles) {
    const rel = path.replace(ROOT + '/', '');
    let text: string;
    try {
      text = readFileSync(path, 'utf8');
    } catch {
      continue;
    }
    const historical = rel.startsWith('docs/adr/');
    const lines = text.split('\n');
    for (let i = 0; i < lines.length; i++) {
      for (const m of lines[i].matchAll(/\bADR-(\d{4})\b/g)) {
        if (!historical && !ledger.has(Number(m[1]))) {
          findings.push(`${rel}:${i + 1}: cites ADR-${m[1]} which has no ledger file`);
        }
      }
      for (const m of lines[i].matchAll(/\[(ADR-)?(\d{4})\]\(([^)\s]*?(\d{4})-[^)/]+\.md(?:#[^)]*)?)\)/g)) {
        const [, prefix, label, target, number] = m;
        if (prefix === undefined && !historical) {
          findings.push(`${rel}:${i + 1}: bare ADR label [${label}]; use [ADR-${label}]`);
        }
        if (label !== number) {
          findings.push(`${rel}:${i + 1}: link label ADR-${label} points at ledger file ${number} — the label must name the file it cites`);
        }
        if (!historical && !/^(?:[a-z][a-z\d+.-]*:|#)/i.test(target)
          && !existsSync(resolve(dirname(path), target.split('#')[0]))) {
          findings.push(`${rel}:${i + 1}: missing ADR link target ${target}`);
        }
      }
    }
  }

  if (findings.length > 0) {
    console.error(`check:adr — ${findings.length} ledger finding(s):`);
    for (const f of findings) console.error(`  ${f}`);
    process.exit(1);
  }
  console.log(`check:adr OK (${numbers.length} ledger files dense from 0001, every non-historical citation resolves, every link label names its file)`);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) checkAdrLedger();
