import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { pathToFileURL } from 'node:url';

export const STICKY_MARKER = '<!-- tessera-ci-report -->';

const MAX_FAILURE_DETAIL_CHARS = 1500;
const MAX_REPORT_CHARS = 60_000;

export type TestTier = 'Hermetic' | 'Redis (it-redis)' | 'SQS + S3 (it-sqs)';

export type GateStatus = 'success' | 'failure' | 'cancelled' | 'skipped' | 'unknown';

export interface FailedCase {
  suite: string;
  tier: TestTier;
  name: string;
  durationSec: number;
  message: string;
  details: string;
}

export interface SuiteSummary {
  name: string;
  tier: TestTier;
  tests: number;
  passed: number;
  failed: number;
  skipped: number;
  durationSec: number;
}

export interface ParsedReport {
  suites: SuiteSummary[];
  failures: FailedCase[];
  totalTests: number;
  totalPassed: number;
  totalFailed: number;
  totalSkipped: number;
  totalDurationSec: number;
}

export interface RenderReportInput {
  docGuards: GateStatus;
  lint: GateStatus;
  test: GateStatus;
  sha?: string;
  runUrl?: string;
  junit: ParsedReport | null;
}

const TIER_ORDER: readonly TestTier[] = [
  'Hermetic',
  'Redis (it-redis)',
  'SQS + S3 (it-sqs)',
];

export function classifyTier(suiteName: string, testName?: string): TestTier {
  const target = suiteName.includes('::')
    ? suiteName.slice(suiteName.lastIndexOf('::') + 2)
    : suiteName;

  if (testName?.includes('it_sqs::') || testName?.includes('it_dynamodb::')) {
    return 'SQS + S3 (it-sqs)';
  }
  if (testName?.includes('it_redis::')) {
    return 'Redis (it-redis)';
  }
  if (target === 'it_redis' || target.startsWith('it_redis_')) {
    return 'Redis (it-redis)';
  }
  if (
    target.startsWith('it_sqs_') ||
    target.startsWith('it_dynamodb_') ||
    target === 'it_postprocess_consumer' ||
    target === 'dynamodb_context'
  ) {
    return 'SQS + S3 (it-sqs)';
  }
  return 'Hermetic';
}

function decodeXmlEntities(text: string): string {
  return text.replace(
    /&(?:lt|gt|amp|quot|apos|#\d+|#x[0-9a-fA-F]+);/g,
    (entity) => {
      switch (entity) {
        case '&lt;':
          return '<';
        case '&gt;':
          return '>';
        case '&amp;':
          return '&';
        case '&quot;':
          return '"';
        case '&apos;':
          return "'";
        default: {
          if (entity.startsWith('&#x')) {
            const code = Number.parseInt(entity.slice(3, -1), 16);
            return Number.isFinite(code) ? String.fromCodePoint(code) : entity;
          }
          if (entity.startsWith('&#')) {
            const code = Number.parseInt(entity.slice(2, -1), 10);
            return Number.isFinite(code) ? String.fromCodePoint(code) : entity;
          }
          return entity;
        }
      }
    },
  );
}

function decodeXmlText(raw: string): string {
  let out = '';
  let last = 0;
  const cdataRe = /<!\[CDATA\[([\s\S]*?)\]\]>/g;
  let match: RegExpExecArray | null;
  while ((match = cdataRe.exec(raw)) !== null) {
    out += decodeXmlEntities(raw.slice(last, match.index));
    out += match[1];
    last = match.index + match[0].length;
  }
  out += decodeXmlEntities(raw.slice(last));
  return out;
}

function parseAttributes(attrText: string): Record<string, string> {
  const attrs: Record<string, string> = {};
  const attrRe = /([A-Za-z_][\w:.-]*)\s*=\s*(?:"([^"]*)"|'([^']*)')/g;
  let match: RegExpExecArray | null;
  while ((match = attrRe.exec(attrText)) !== null) {
    const value = match[2] ?? match[3] ?? '';
    attrs[match[1]] = decodeXmlEntities(value);
  }
  return attrs;
}

function parseNonNegativeInt(raw: string | undefined): number {
  if (raw === undefined) return 0;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
}

function parseDuration(raw: string | undefined): number {
  if (raw === undefined) return 0;
  const parsed = Number.parseFloat(raw);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : 0;
}

export function parseJunitXml(xml: string): ParsedReport {
  const suites: SuiteSummary[] = [];
  const failures: FailedCase[] = [];

  const suiteRe =
    /<testsuite\b((?:[^>"'/]|\/(?!>)|"[^"]*"|'[^']*')*)(?:\/>|>([\s\S]*?)<\/testsuite>)/g;
  let suiteMatch: RegExpExecArray | null;

  while ((suiteMatch = suiteRe.exec(xml)) !== null) {
    const attrs = parseAttributes(suiteMatch[1] ?? '');
    const body = suiteMatch[2] ?? '';

    const name = attrs.name ?? 'unknown';
    const tier = classifyTier(name);
    const tests = parseNonNegativeInt(attrs.tests);
    const failureCount = parseNonNegativeInt(attrs.failures);
    const errorCount = parseNonNegativeInt(attrs.errors);
    const skippedCount = parseNonNegativeInt(attrs.skipped);
    const disabledCount = parseNonNegativeInt(attrs.disabled);

    const failed = failureCount + errorCount;
    const skipped = skippedCount + disabledCount;
    const passed = Math.max(0, tests - failed - skipped);

    let caseDurationSum = 0;

    if (body.length > 0) {
      const caseRe =
        /<testcase\b((?:[^>"'/]|\/(?!>)|"[^"]*"|'[^']*')*)(?:\/>|>([\s\S]*?)<\/testcase>)/g;
      let caseMatch: RegExpExecArray | null;

      while ((caseMatch = caseRe.exec(body)) !== null) {
        const caseAttrs = parseAttributes(caseMatch[1] ?? '');
        caseDurationSum += parseDuration(caseAttrs.time);

        const caseBody = caseMatch[2];
        if (!caseBody) {
          continue;
        }

        const failRe =
          /<(failure|error)\b((?:[^>"'/]|\/(?!>)|"[^"]*"|'[^']*')*)(?:\/>|>([\s\S]*?)<\/\1>)/g;
        let failMatch: RegExpExecArray | null;

        while ((failMatch = failRe.exec(caseBody)) !== null) {
          const failAttrs = parseAttributes(failMatch[2] ?? '');
          const rawInner = failMatch[3] ?? '';

          failures.push({
            suite: name,
            tier: classifyTier(name, caseAttrs.name),
            name: caseAttrs.name ?? 'unknown',
            durationSec: parseDuration(caseAttrs.time),
            message: failAttrs.message ?? '',
            details: decodeXmlText(rawInner).trim(),
          });
        }
      }
    }

    const durationSec =
      attrs.time !== undefined ? parseDuration(attrs.time) : caseDurationSum;

    suites.push({
      name,
      tier,
      tests,
      passed,
      failed,
      skipped,
      durationSec,
    });
  }

  let totalTests = 0;
  let totalPassed = 0;
  let totalFailed = 0;
  let totalSkipped = 0;
  let totalDurationSec = 0;

  for (const suite of suites) {
    totalTests += suite.tests;
    totalPassed += suite.passed;
    totalFailed += suite.failed;
    totalSkipped += suite.skipped;
    totalDurationSec += suite.durationSec;
  }

  return {
    suites,
    failures,
    totalTests,
    totalPassed,
    totalFailed,
    totalSkipped,
    totalDurationSec,
  };
}

function formatDuration(sec: number): string {
  if (sec >= 60) {
    const minutes = Math.floor(sec / 60);
    const rem = sec - minutes * 60;
    return `${minutes}m ${rem.toFixed(1)}s`;
  }
  return `${sec.toFixed(2)}s`;
}

function escapeCell(value: string): string {
  return value.replace(/\|/g, '\\|').replace(/\r?\n/g, ' ');
}

function formatGateStatus(status: GateStatus): string {
  switch (status) {
    case 'success':
      return 'PASS';
    case 'failure':
      return 'FAIL';
    case 'cancelled':
      return 'CANCELLED';
    case 'skipped':
      return 'SKIPPED';
    case 'unknown':
      return 'UNKNOWN';
  }
}

function truncateText(text: string, maxChars: number): string {
  const trimmed = text.trim();
  if (trimmed.length <= maxChars) {
    return trimmed;
  }
  const suffix = '\n... (truncated)';
  const keep = Math.max(0, maxChars - suffix.length);
  return trimmed.slice(0, keep) + suffix;
}

function codeFenceFor(text: string): string {
  let maxRun = 2;
  const runs = text.match(/`+/g);
  if (runs) {
    for (const run of runs) {
      if (run.length > maxRun) {
        maxRun = run.length;
      }
    }
  }
  return '`'.repeat(maxRun + 1);
}

function renderFailureItem(failure: FailedCase): string {
  const header = `- **${escapeCell(failure.suite)} :: \`${failure.name}\`** (${failure.tier}, ${formatDuration(failure.durationSec)})`;
  const lines: string[] = [header];

  const bodyParts: string[] = [];
  if (failure.message.trim().length > 0) {
    bodyParts.push(failure.message.trim());
  }
  if (failure.details.trim().length > 0 && failure.details.trim() !== failure.message.trim()) {
    bodyParts.push(failure.details.trim());
  }

  const combined = truncateText(bodyParts.join('\n\n'), MAX_FAILURE_DETAIL_CHARS);
  if (combined.length > 0) {
    const fence = codeFenceFor(combined);
    lines.push('');
    lines.push(`${fence}text`);
    lines.push(combined);
    lines.push(fence);
  }

  return lines.join('\n');
}

export function renderReport(input: RenderReportInput): string {
  const allPassed =
    input.docGuards === 'success' &&
    input.lint === 'success' &&
    input.test === 'success';
  const badge = allPassed ? 'PASS' : 'FAIL';

  const metaParts: string[] = [`Status: **${badge}**`];
  if (input.sha && input.sha.trim().length > 0) {
    metaParts.push(`Commit: \`${input.sha.trim().slice(0, 7)}\``);
  }
  if (input.runUrl && input.runUrl.trim().length > 0) {
    metaParts.push(`[Workflow run](${input.runUrl.trim()})`);
  }

  const headerLines: string[] = [
    STICKY_MARKER,
    `## Tessera CI Report — ${badge}`,
    '',
    metaParts.join(' · '),
    '',
    '### Gates',
    '',
    '| Gate | Status |',
    '| --- | --- |',
    `| Doc guards | ${formatGateStatus(input.docGuards)} |`,
    `| Format & Clippy | ${formatGateStatus(input.lint)} |`,
    `| Tests (Hermetic + Redis + SQS/S3) | ${formatGateStatus(input.test)} |`,
    '',
  ];

  if (input.junit === null) {
    headerLines.push(
      '> **Warning:** No JUnit test report was produced (compilation or test runner setup may have failed). Check the **Tests (Hermetic + Redis + SQS/S3)** job logs for details.',
    );
    return headerLines.join('\n').slice(0, MAX_REPORT_CHARS);
  }

  const { junit } = input;
  headerLines.push('### Test Summary by Tier');
  headerLines.push('');
  headerLines.push('| Tier | Suites | Passed | Failed | Skipped | Duration |');
  headerLines.push('| --- | ---: | ---: | ---: | ---: | ---: |');

  for (const tier of TIER_ORDER) {
    const tierSuites = junit.suites.filter((s) => s.tier === tier);
    let passed = 0;
    let failed = 0;
    let skipped = 0;
    let durationSec = 0;
    for (const s of tierSuites) {
      passed += s.passed;
      failed += s.failed;
      skipped += s.skipped;
      durationSec += s.durationSec;
    }
    headerLines.push(
      `| ${tier} | ${tierSuites.length} | ${passed} | ${failed} | ${skipped} | ${formatDuration(durationSec)} |`,
    );
  }

  headerLines.push(
    `| **Total** | **${junit.suites.length}** | **${junit.totalPassed}** | **${junit.totalFailed}** | **${junit.totalSkipped}** | **${formatDuration(junit.totalDurationSec)}** |`,
  );

  const headerSection = headerLines.join('\n');

  const sortedSuites = [...junit.suites].sort((a, b) => {
    const tierDiff = TIER_ORDER.indexOf(a.tier) - TIER_ORDER.indexOf(b.tier);
    if (tierDiff !== 0) return tierDiff;
    if (b.durationSec !== a.durationSec) return b.durationSec - a.durationSec;
    return a.name.localeCompare(b.name);
  });

  const suiteTableHeader = [
    '',
    `<details><summary>Suite breakdown (${sortedSuites.length} suites)</summary>`,
    '',
    '| Suite | Tier | Passed | Failed | Skipped | Duration |',
    '| --- | --- | ---: | ---: | ---: | ---: |',
  ].join('\n');
  const suiteTableFooter = '\n\n</details>';
  const suiteRows = sortedSuites.map(
    (s) =>
      `| \`${escapeCell(s.name)}\` | ${s.tier} | ${s.passed} | ${s.failed} | ${s.skipped} | ${formatDuration(s.durationSec)} |`,
  );
  const fullSuitesSection =
    suiteTableHeader +
    (suiteRows.length > 0 ? '\n' + suiteRows.join('\n') : '') +
    suiteTableFooter;

  const failureBlocks = junit.failures.map(renderFailureItem);
  const fullFailuresSection =
    failureBlocks.length > 0
      ? `\n\n### Failures (${failureBlocks.length})\n\n${failureBlocks.join('\n\n')}`
      : '';

  const fullReport = headerSection + fullFailuresSection + fullSuitesSection;
  if (fullReport.length <= MAX_REPORT_CHARS) {
    return fullReport;
  }

  // Fit within MAX_REPORT_CHARS while keeping header + tier summary intact.
  let out = headerSection;

  const suitesBudgetReserve = Math.min(fullSuitesSection.length, 6_000);
  if (failureBlocks.length > 0) {
    const failuresHeading = `\n\n### Failures (${failureBlocks.length})\n`;
    const reserveForSuites = sortedSuites.length > 0 ? suitesBudgetReserve : 0;
    const failureCeiling = MAX_REPORT_CHARS - reserveForSuites;

    if (out.length + failuresHeading.length < failureCeiling) {
      out += failuresHeading;
      let included = 0;
      for (const block of failureBlocks) {
        const remaining = failureBlocks.length - included;
        const omitNote = `\n\n> ... ${remaining} failure(s) omitted to stay within the 60,000-character comment limit.`;
        const sep = included === 0 ? '\n' : '\n\n';
        if (out.length + sep.length + block.length + omitNote.length > failureCeiling) {
          out += omitNote;
          break;
        }
        out += sep + block;
        included++;
      }
    } else {
      out += `\n\n### Failures (${failureBlocks.length})\n\n> Failures omitted to stay within the 60,000-character comment limit.`;
    }
  }

  if (out.length + fullSuitesSection.length <= MAX_REPORT_CHARS) {
    out += fullSuitesSection;
  } else if (out.length + suiteTableHeader.length + suiteTableFooter.length + 80 <= MAX_REPORT_CHARS) {
    out += suiteTableHeader;
    let omitted = 0;
    for (let i = 0; i < suiteRows.length; i++) {
      const row = '\n' + suiteRows[i];
      const omitRow = `\n| *... (${suiteRows.length - i} more suites omitted)* | | | | | |`;
      if (out.length + row.length + omitRow.length + suiteTableFooter.length > MAX_REPORT_CHARS) {
        omitted = suiteRows.length - i;
        out += `\n| *... (${omitted} more suites omitted)* | | | | | |`;
        break;
      }
      out += row;
    }
    out += suiteTableFooter;
  }

  if (out.length > MAX_REPORT_CHARS) {
    return out.slice(0, MAX_REPORT_CHARS);
  }
  return out;
}

function normalizeGateStatus(raw: string | undefined): GateStatus {
  switch (raw) {
    case 'success':
    case 'failure':
    case 'cancelled':
    case 'skipped':
    case 'unknown':
      return raw;
    default:
      return 'unknown';
  }
}

interface CliArgs {
  junitPath?: string;
  docGuards: GateStatus;
  lint: GateStatus;
  test: GateStatus;
  sha?: string;
  runUrl?: string;
  outPath?: string;
}

function parseCliArgs(argv: string[]): CliArgs {
  const args: CliArgs = {
    docGuards: 'unknown',
    lint: 'unknown',
    test: 'unknown',
  };

  for (let i = 0; i < argv.length; i++) {
    const flag = argv[i];
    const value = argv[i + 1];
    switch (flag) {
      case '--junit':
        args.junitPath = value;
        i++;
        break;
      case '--doc-guards':
        args.docGuards = normalizeGateStatus(value);
        i++;
        break;
      case '--lint':
        args.lint = normalizeGateStatus(value);
        i++;
        break;
      case '--test':
        args.test = normalizeGateStatus(value);
        i++;
        break;
      case '--sha':
        args.sha = value;
        i++;
        break;
      case '--run-url':
        args.runUrl = value;
        i++;
        break;
      case '--out':
        args.outPath = value;
        i++;
        break;
      default:
        break;
    }
  }

  return args;
}

function main(): void {
  const args = parseCliArgs(process.argv.slice(2));

  let junit: ParsedReport | null = null;
  if (args.junitPath) {
    try {
      const xml = readFileSync(args.junitPath, 'utf8');
      junit = parseJunitXml(xml);
    } catch {
      junit = null;
    }
  }

  const markdown = renderReport({
    docGuards: args.docGuards,
    lint: args.lint,
    test: args.test,
    sha: args.sha,
    runUrl: args.runUrl,
    junit,
  });

  if (args.outPath) {
    mkdirSync(dirname(args.outPath), { recursive: true });
    writeFileSync(args.outPath, markdown, 'utf8');
  } else {
    process.stdout.write(markdown);
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  main();
}
