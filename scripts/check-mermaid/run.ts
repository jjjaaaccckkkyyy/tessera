// The mermaid check: every ```mermaid block in current-facing docs parses.
// Tessera has no diagrams yet; zero blocks is a pass, not a wiring
// regression (unlike the daemon original, whose docs always carry
// diagrams). The mermaid/jsdom imports stay lazy so the guard runs with no
// installed dependencies until the first diagram lands — package.json
// already declares them for that day.
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const ROOT = join(new URL('.', import.meta.url).pathname, '..', '..');

export function checkMermaid(): Promise<void> {
  const blocks: { file: string; index: number; code: string }[] = [];
  const collect = (p: string): void => {
    for (const m of readFileSync(p, 'utf8').matchAll(/```mermaid\n([\s\S]*?)\n```/g)) {
      blocks.push({ file: p.replace(ROOT + '/', ''), index: blocks.filter((b) => b.file === p.replace(ROOT + '/', '')).length + 1, code: m[1] });
    }
  };
  const walk = (p: string): void => {
    if (statSync(p).isFile()) {
      if (p.endsWith('.md')) collect(p);
      return;
    }
    for (const e of readdirSync(p)) {
      if (e === 'node_modules' || e === 'target' || e === '.git' || e === '.local') continue;
      walk(join(p, e));
    }
  };
  for (const root of ['README.md', 'ARCHITECTURE.md', 'GLOSSARY.md', 'AGENTS.md', 'docs']) {
    try {
      walk(join(ROOT, root));
    } catch { /* optional doc root */ }
  }

  if (blocks.length === 0) {
    console.log('check:mermaid OK (no mermaid blocks in current-facing docs — nothing to validate)');
    return Promise.resolve();
  }
  // Dynamic-import exception: jsdom/mermaid are optional until the first
  // diagram lands, so the zero-block return above must not require them.
  return (async () => {
    const { JSDOM } = await import('jsdom');
    const dom = new JSDOM('<!DOCTYPE html>');
    (globalThis as Record<string, unknown>).window = dom.window;
    (globalThis as Record<string, unknown>).document = dom.window.document;
    (globalThis as Record<string, unknown>).Element = dom.window.Element;
    (globalThis as Record<string, unknown>).DOMPurify = { sanitize: (x: unknown) => x, addHook: () => {} };
    const mermaid = (await import('mermaid')).default ?? await import('mermaid');
    mermaid.initialize({ startOnLoad: false });
    let failed = 0;
    for (const b of blocks) {
      try {
        await mermaid.parse(b.code);
      } catch (e) {
        failed++;
        console.error(`check:mermaid FAIL ${b.file} block ${b.index}: ${String((e as Error).message ?? e).split('\n')[0]}`);
      }
    }
    if (failed > 0) process.exit(1);
    console.log(`check:mermaid OK (${blocks.length} block${blocks.length === 1 ? '' : 's'} parsed)`);
  })();
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  checkMermaid().then(
    () => {},
    (e) => {
      console.error(`check:mermaid FAILED to run: ${String((e as Error).message ?? e)}`);
      process.exit(1);
    },
  );
}
