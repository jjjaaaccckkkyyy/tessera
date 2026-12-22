// Section-reference drift check: a "§N" written on a line that names a page
// with numbered "## N." headings must name a heading that exists in that
// page. Binding is deliberately narrow: a §N binds to a target ONLY when that
// target has numbered headings; lines whose targets are all unnumbered are
// skipped, and bare unlinked §Ns are out of scope. Tessera currently names no
// numbered-heading page and no § refs, so this guard passes vacuously — it
// exists so the first renumberable page arrives with the check already wired.
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const ROOT = join(new URL('.', import.meta.url).pathname, '..', '..');

const STOPWORDS: Record<string, true> = {
  'the': true, 'and': true, 'for': true, 'with': true, 'from': true, 'this': true, 'that': true, 'per': true, 'are': true, 'not': true,
  'but': true, 'into': true, 'over': true, 'under': true, 'via': true, 'its': true, 'all': true, 'any': true, 'our': true, 'one': true,
  'two': true, 'six': true, 'renumbered': true, 'adr': true, 'spec': true, 'work': true, 'item': true, 'section': true,
};

const words = (text: string): string[] =>
  text
    .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/`/g, '')
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter((word) => word.length >= 3 && !STOPWORDS[word]);
export function findSectionFindings(): string[] {
  const mdFiles: string[] = [];
  const walk = (dir: string): void => {
    for (const entry of readdirSync(dir)) {
      if (entry === '.git' || entry === '.local' || entry === 'node_modules' || entry === 'target') continue;
      const full = join(dir, entry);
      if (statSync(full).isDirectory()) walk(full);
      else if (entry.endsWith('.md')) mdFiles.push(full);
    }
  };
  walk(ROOT);

  const findings: string[] = [];
  for (const file of mdFiles) {
    const lines = readFileSync(file, 'utf8').split('\n');
    lines.forEach((line, i) => {
      const sections = [...line.matchAll(/§(\d+)/g)];
      if (sections.length === 0) return;
      const links = [
        ...line.matchAll(/\]\(([^)#\s]+\.md)(#[^)]*)?\)/g),
        ...line.matchAll(/`([^`\n]+\.md)`/g),
      ].map((m) => resolve(dirname(file), m[1]));
      let target: string | null = null;
      let targetHeadings: Map<string, string> | null = null;
      for (const link of new Set(links)) {
        const headings = new Map<string, string>();
        try {
          for (const h of readFileSync(link, 'utf8').matchAll(/^## (\d+)\. (.*)$/gm)) headings.set(h[1], h[2]);
        } catch {
          continue;
        }
        if (headings.size === 0) continue;
        if (target !== null && link !== target) return;
        target = link;
        targetHeadings = headings;
      }
      if (target === null || targetHeadings === null) return;
      for (const match of sections) {
        const n = match[1];
        if (!targetHeadings.has(n)) {
          findings.push(`${file.replace(ROOT + '/', '')}:${i + 1}: §${n} — target has headings ${[...targetHeadings.keys()].join(', ')}, not ${n}`);
          continue;
        }
        const gloss = /^\s*\(([^)]*)\)/.exec(line.slice((match.index ?? 0) + match[0].length));
        if (gloss === null) continue;
        const headingWords = new Set(words(targetHeadings.get(n) ?? ''));
        if (words(gloss[1]).some((word) => headingWords.has(word))) continue;
        findings.push(`${file.replace(ROOT + '/', '')}:${i + 1}: §${n} (${gloss[1]}) names nothing from its heading — "## ${n}. ${targetHeadings.get(n)}"`);
      }
    });
  }
  return findings;
}

export function checkSectionRefs(): void {
  const findings = findSectionFindings();
  if (findings.length > 0) {
    console.error(`check:sections — ${findings.length} stale section reference(s):`);
    for (const f of findings) console.error(`  ${f}`);
    process.exit(1);
  }
  console.log('check:sections OK (no stale § references)');
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) checkSectionRefs();
