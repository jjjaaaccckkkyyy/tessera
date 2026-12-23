import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import {
  STICKY_MARKER,
  classifyTier,
  parseJunitXml,
  renderReport,
} from './run.ts';

test('classifyTier maps suite names to expected tiers', () => {
  assert.equal(classifyTier('tessera'), 'Hermetic');
  assert.equal(classifyTier('tessera::rig_isolation'), 'Hermetic');
  assert.equal(classifyTier('tessera::hermetic'), 'Hermetic');
  assert.equal(classifyTier('tessera::logging'), 'Hermetic');
  assert.equal(classifyTier('tessera::sse_delivery'), 'Hermetic');
  assert.equal(classifyTier('tessera::it_redis'), 'Redis (it-redis)');
  assert.equal(classifyTier('tessera::it_redis_logging'), 'Redis (it-redis)');
  assert.equal(classifyTier('tessera::it_redis_steering'), 'Redis (it-redis)');
  assert.equal(classifyTier('tessera-transport::it_redis'), 'Redis (it-redis)');
  assert.equal(classifyTier('tessera::it_sqs'), 'SQS + S3 (it-sqs)');
  assert.equal(classifyTier('tessera::it_sqs_drain'), 'SQS + S3 (it-sqs)');
  assert.equal(classifyTier('tessera::it_sqs_sse_delivery'), 'SQS + S3 (it-sqs)');
  assert.equal(classifyTier('tessera::it_dynamodb_compact'), 'SQS + S3 (it-sqs)');
  assert.equal(classifyTier('tessera::it_dynamodb_context'), 'SQS + S3 (it-sqs)');
  assert.equal(classifyTier('tessera-store::dynamodb_context'), 'SQS + S3 (it-sqs)');
  assert.equal(
    classifyTier('tessera-auth::integration', 'oauth_flows::live_dynamodb_sub_pk_index_upgrade_list_and_revoke'),
    'SQS + S3 (it-sqs)',
  );
  assert.equal(classifyTier('tessera::it_postprocess_consumer'), 'SQS + S3 (it-sqs)');
  assert.equal(classifyTier('tessera::sse_delivery', 'it_sqs::case_a'), 'SQS + S3 (it-sqs)');
  assert.equal(classifyTier('tessera::mod', 'it_dynamodb::case_b'), 'SQS + S3 (it-sqs)');
  assert.equal(classifyTier('tessera::mod', 'it_redis::case_c'), 'Redis (it-redis)');
});

test('parseJunitXml parses multi-suite nextest XML with failures, errors, skipped, CDATA, and entities', () => {
  const xml = `<?xml version="1.0" encoding="UTF-8"?>
<testsuites name="tessera" tests="7" failures="1" errors="1" time="4.250">
  <testsuite name="tessera::generation_loop" tests="3" failures="1" errors="0" skipped="1" disabled="0" time="1.500">
    <testcase name="happy_path" classname="tessera::generation_loop" time="0.250"/>
    <testcase name="skipped_case" classname="tessera::generation_loop" time="0.000">
      <skipped/>
    </testcase>
    <testcase name="fails_with_entities" classname="tessera::generation_loop" time="1.250">
      <failure message="assertion &quot;left == right&quot; failed &amp; aborted" type="AssertionError">expected &lt;ok&gt;, got &#39;err&#39; &#x2192; panic at line 42</failure>
    </testcase>
  </testsuite>
  <testsuite name="tessera::it_redis_steering" tests="2" failures="0" errors="1" skipped="0" disabled="0" time="2.000">
    <testcase name="redis_ok" classname="tessera::it_redis_steering" time="0.500"/>
    <testcase name="redis_timeout" classname="tessera::it_redis_steering" time="1.500">
      <error message="timed out" type="Timeout"><![CDATA[trace: <raw & unescaped> at worker.rs:99]]></error>
    </testcase>
  </testsuite>
  <testsuite name="tessera::it_sqs_drain" tests="1" failures="0" errors="0" skipped="0" disabled="1" time="0.000"/>
  <testsuite name="tessera::it_postprocess_consumer" tests="2" failures="0" errors="0" skipped="0" disabled="0">
    <testcase name="publishes_job" classname="tessera::it_postprocess_consumer" time="0.500"/>
    <testcase name="rehydrates_claim" classname="tessera::it_postprocess_consumer" time="0.250"/>
  </testsuite>
</testsuites>`;

  const parsed = parseJunitXml(xml);

  assert.equal(parsed.suites.length, 4);
  assert.equal(parsed.totalTests, 8);
  assert.equal(parsed.totalPassed, 4);
  assert.equal(parsed.totalFailed, 2);
  assert.equal(parsed.totalSkipped, 2);
  assert.ok(Math.abs(parsed.totalDurationSec - 4.25) < 1e-6);

  assert.deepEqual(
    parsed.suites.map((s) => ({
      name: s.name,
      tier: s.tier,
      passed: s.passed,
      failed: s.failed,
      skipped: s.skipped,
      durationSec: Number(s.durationSec.toFixed(2)),
    })),
    [
      {
        name: 'tessera::generation_loop',
        tier: 'Hermetic',
        passed: 1,
        failed: 1,
        skipped: 1,
        durationSec: 1.5,
      },
      {
        name: 'tessera::it_redis_steering',
        tier: 'Redis (it-redis)',
        passed: 1,
        failed: 1,
        skipped: 0,
        durationSec: 2,
      },
      {
        name: 'tessera::it_sqs_drain',
        tier: 'SQS + S3 (it-sqs)',
        passed: 0,
        failed: 0,
        skipped: 1,
        durationSec: 0,
      },
      {
        name: 'tessera::it_postprocess_consumer',
        tier: 'SQS + S3 (it-sqs)',
        passed: 2,
        failed: 0,
        skipped: 0,
        durationSec: 0.75,
      },
    ],
  );

  assert.equal(parsed.failures.length, 2);
  assert.deepEqual(parsed.failures[0], {
    suite: 'tessera::generation_loop',
    tier: 'Hermetic',
    name: 'fails_with_entities',
    durationSec: 1.25,
    message: 'assertion "left == right" failed & aborted',
    details: "expected <ok>, got 'err' \u2192 panic at line 42",
  });
  assert.deepEqual(parsed.failures[1], {
    suite: 'tessera::it_redis_steering',
    tier: 'Redis (it-redis)',
    name: 'redis_timeout',
    durationSec: 1.5,
    message: 'timed out',
    details: 'trace: <raw & unescaped> at worker.rs:99',
  });
});

test('renderReport renders PASS report with tier totals and sticky marker', () => {
  const junit = parseJunitXml(`
    <testsuite name="tessera::rig_isolation" tests="2" failures="0" errors="0" skipped="0" time="0.12"/>
    <testsuite name="tessera::it_redis_steering" tests="3" failures="0" errors="0" skipped="1" time="0.55"/>
    <testsuite name="tessera::it_sqs_drain" tests="4" failures="0" errors="0" skipped="0" time="1.33"/>
  `);

  const md = renderReport({
    lint: 'success',
    test: 'success',
    sha: '1234567890abcdef',
    runUrl: 'https://github.com/jjjaaaccckkkyyy/tessera/actions/runs/42',
    junit,
  });

  assert.ok(md.startsWith(STICKY_MARKER));
  assert.match(md, /## Tessera CI Report.*PASS/);
  assert.match(md, /`1234567`/);
  assert.match(md, /\[Workflow run\]\(https:\/\/github\.com\/jjjaaaccckkkyyy\/tessera\/actions\/runs\/42\)/);
  assert.match(md, /\| Format & Clippy \| PASS \|/);
  assert.match(md, /\| Tests \(Hermetic \+ Redis \+ SQS\/S3\) \| PASS \|/);
  assert.match(md, /\| Hermetic \| 1 \| 2 \| 0 \| 0 \| 0\.12s \|/);
  assert.match(md, /\| Redis \(it-redis\) \| 1 \| 2 \| 0 \| 1 \| 0\.55s \|/);
  assert.match(md, /\| SQS \+ S3 \(it-sqs\) \| 1 \| 4 \| 0 \| 0 \| 1\.33s \|/);
  assert.match(md, /\| \*\*Total\*\* \| \*\*3\*\* \| \*\*8\*\* \| \*\*0\*\* \| \*\*1\*\* \| \*\*2\.00s\*\* \|/);
  assert.match(md, /<details><summary>Suite breakdown \(3 suites\)<\/summary>/);
  assert.doesNotMatch(md, /### Failures/);
});

test('renderReport renders FAIL report with details and enforces 60,000-char ceiling', () => {
  const bigTrace = 'X'.repeat(3000);
  const cases = Array.from({ length: 60 }, (_, idx) => {
    return `<testcase name="broken_case_${idx}" time="0.10">
      <failure message="boom ${idx}">${bigTrace}</failure>
    </testcase>`;
  }).join('\n');

  const junit = parseJunitXml(`
    <testsuite name="tessera::generation_loop" tests="60" failures="60" errors="0" skipped="0" time="6.0">
      ${cases}
    </testsuite>
  `);

  const md = renderReport({
    lint: 'success',
    test: 'failure',
    sha: 'deadbeefcafebabe',
    junit,
  });

  assert.match(md, /## Tessera CI Report.*FAIL/);
  assert.match(md, /### Failures \(60\)/);
  assert.match(md, /\.\.\. \(truncated\)/);
  assert.match(md, /omitted to stay within the 60,000-character comment limit/);
  assert.ok(md.length <= 60_000, `expected length <= 60000, got ${md.length}`);
  assert.match(md, /### Gates/);
  assert.match(md, /### Test Summary by Tier/);
});

test('renderReport renders clear fallback when junit is null', () => {
  const md = renderReport({
    lint: 'failure',
    test: 'failure',
    sha: 'abcdef123456',
    junit: null,
  });

  assert.ok(md.startsWith(STICKY_MARKER));
  assert.match(md, /## Tessera CI Report.*FAIL/);
  assert.match(md, /No JUnit test report was produced/);
  assert.match(md, /Tests \(Hermetic \+ Redis \+ SQS\/S3\)/);
  assert.doesNotMatch(md, /Test Summary by Tier/);
});

test('CLI emits fallback report when --junit file is missing', () => {
  const dir = mkdtempSync(join(tmpdir(), 'tessera-ci-report-'));
  try {
    const outPath = join(dir, 'report.md');
    execFileSync(
      process.execPath,
      [
        join(import.meta.dirname, 'run.ts'),
        '--junit',
        join(dir, 'does-not-exist.xml'),
        '--lint',
        'success',
        '--test',
        'failure',
        '--sha',
        'abc123456',
        '--out',
        outPath,
      ],
      { stdio: 'pipe' },
    );
    const content = readFileSync(outPath, 'utf8');
    assert.ok(content.startsWith(STICKY_MARKER));
    assert.match(content, /No JUnit test report was produced/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
