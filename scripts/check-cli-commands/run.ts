// The docs-commands check: every backticked `tessera <word>` in
// current-facing docs is a registered CLI command. Historical records
// (docs/adr) are out of scope: they legitimately name commands that later
// removals retired. Source of truth is crates/tessera/src/cli.rs: the
// `Command::name` arms are the registered names, so the guard stays fast
// (no `cargo run --help` round trip) and runs in the pre-commit hook.
// There are no namespaced `tessera <word>` resources in this repo, so unlike
// the daemon original every match must be a command.
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const ROOT = join(new URL('.', import.meta.url).pathname, '..', '..');

function registeredCommands(): Set<string> {
  const cli = readFileSync(join(ROOT, 'crates', 'tessera', 'src', 'cli.rs'), 'utf8');
  const commands = new Set<string>();
  for (const m of cli.matchAll(/Self::\w+(?:\([^)]*\))?\s*=>\s*"([a-z0-9-]+)"/g)) commands.add(m[1]);
  if (commands.size === 0) {
    console.error('check:cli — no `Self::X => "name"` arms in crates/tessera/src/cli.rs');
    process.exit(1);
  }
  return commands;
}

function scanFiles(): string[] {
  const files = ['README.md', 'ARCHITECTURE.md', 'GLOSSARY.md', 'AGENTS.md'];
  try {
    for (const f of readdirSync(join(ROOT, 'docs', 'agents'))) {
      files.push(`docs/agents/${f}`);
    }
  } catch { /* docs/agents is optional */ }
  return files;
}

export function checkCliCommands(): void {
  const commands = registeredCommands();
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
      for (const m of lines[i].matchAll(/`tessera ([a-z0-9-]+)`/g)) {
        if (!commands.has(m[1])) {
          findings.push(`${path}:${i + 1}: \`tessera ${m[1]}\` is not a registered command (${[...commands].join(', ')})`);
        }
      }
    }
  }
  if (findings.length > 0) {
    console.error(`check:cli — ${findings.length} unknown command mention(s) in current-facing docs:`);
    for (const f of findings) console.error(`  ${f}`);
    process.exit(1);
  }
  console.log(`check:cli OK (${[...commands].join(', ')} — every \`tessera <word>\` in current-facing docs is a registered command)`);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) checkCliCommands();
