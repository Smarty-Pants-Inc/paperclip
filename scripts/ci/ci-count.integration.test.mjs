import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const count = fileURLToPath(new URL('./ci-count.mjs', import.meta.url));
const job = 'fork journeys (own server)';
const native = job + ' / e2e native';
const configs = ['pinned-navigation', 'steer-placement', 'chat-messages-in-a-row', 'reasoning-display']
  .map(name => `playwright-${name}.config.ts`);
const ended = (name, code = 0) => `ci-count: ${name} ended with ${code}\n`;
const green = configs.map(name => ended(name)).join('');
const title = '[chromium] › tests/e2e/pinned-navigation.journey.ts › a pin survives a reload';
const red = `  1) ${title}

    Error: pin not visible

  1 failed
##[error]${configs[0]} failed: exit 1
` + ended(configs[0], 1);

// Only GitHub stands in. The count reads a real checkout, fetches the jobs and their logs, and writes its verdict.
const base = 'a'.repeat(40), head = 'b'.repeat(40);
const gate = (files = []) => ({ name: 'Full-suite plan', conclusion: 'success',
  log: 'ci-count: browser plan ' + JSON.stringify({ base, head, shards: 'skip', journeys: files.length ? 'changed' : 'skip', files }) + '\n' });

function run(jobs, env = {}, files) {
  const dir = mkdtempSync(join(tmpdir(), 'ci-count-'));
  const out = join(dir, 'result.json');
  const known = join(dir, 'known.json');
  writeFileSync(known, JSON.stringify({ standing: [{ title, error: 'Error: pin not visible' }] }));
  writeFileSync(join(dir, 'gh'), `#!/usr/bin/env node
const jobs = JSON.parse(process.env.JOBS);
const files = JSON.parse(process.env.FILES || '[]');
const base = '${base}', head = '${head}';
const path = process.argv.find(arg => arg.startsWith('repos/'));
if (path.includes('/jobs?')) jobs.forEach(({ name, conclusion }, id) => console.log(JSON.stringify({ id, name, conclusion })));
else if (path.endsWith('/logs')) process.stdout.write(jobs[path.split('/').at(-2)].log ?? '');
else if (path.includes('/files?')) files.forEach(file => console.log(file));
else if (path.endsWith('/pulls/1')) console.log(JSON.stringify({ head: { sha: head }, labels: process.env.FULL ? [{name:'full-ci'}] : [] }));
else if (path.endsWith('/runs/42') && process.argv.includes('.head_sha')) console.log(head);
else if (path.endsWith('/runs/42')) console.log(JSON.stringify({ event: process.env.EVENT || 'pull_request', path: '.github/workflows/count-start.yml',
  pull_requests: [{ number: 1, base: { sha: base, ref: 'future-line' }, head: { sha: head } }] }));
else if (path.includes('/compare/')) console.log(head);
else throw new Error(path);
`, { mode: 0o755 });
  const stdout = execFileSync(process.execPath, [count, '--run', '42', '--repo', 'example/project', '--base', 'abcd1234', '--known', known, '--out', out,
    ...(files ? ['--pr', '1', '--line', 'future-line'] : [])], {
    encoding: 'utf8', env: { PATH: dir + delimiter + process.env.PATH, JOBS: JSON.stringify(jobs), FILES: JSON.stringify(files), HEAD_SHA: head, ...env },
  });
  const result = JSON.parse(readFileSync(out, 'utf8'));
  assert.ok(stdout.includes(result.line));
  return result;
}

test('only the matching base plan can excuse a skipped browser job', () => {
  const skip = { name: job, conclusion: 'skipped' };
  const shard = { name: 'suite / e2e shard', conclusion: 'skipped' };
  assert.equal(run([gate(), skip, shard], {}, ['ui/src/App.tsx']).state, 'success');
  assert.equal(run([shard, { name: native, conclusion: 'success', log: green }]).state, 'pending');
  for (const plan of [undefined, { ...gate(), log: '' }, { ...gate(), conclusion: 'cancelled' },
    { ...gate(), log: gate().log.replace(base, head) }]) {
    assert.equal(run([plan, skip].filter(Boolean), {}, []).state, 'pending');
  }
  for (const env of [{ FULL: '1' }, { EVENT: 'workflow_dispatch' }]) assert.equal(run([gate(), skip], env, []).state, 'pending');
  assert.equal(run([gate(), skip]).state, 'pending');
  assert.equal(run([gate(), { ...skip, conclusion: 'cancelled' }], {}, []).state, 'pending');
  assert.equal(run([gate(), skip], {}, ['.github/workflows/fix-line-ci.yml']).state, 'pending');
});

test('a selected browser file and its changed config each need their own evidence', () => {
  const file = 'tests/e2e/pinned-navigation.journey.ts', config = 'tests/e2e/' + configs[0];
  const files = [file, config];
  const result = log => run([gate(files), { name: 'suite / ' + native, conclusion: 'success', log }], {}, files);
  const passed = '  ✓  1 [chromium] › ' + file + ':10:1 › a pin survives a reload\n';
  assert.equal(result(passed + ended(configs[0])).state, 'success');
  assert.deepEqual(result(ended(configs[0])).notRun, [file]);
  assert.deepEqual(result(passed).notRun, [config]);
  assert.notEqual(run([gate(), { name: job, conclusion: 'skipped' }], {}, files).state, 'success');
});

test('compare the gate inventory to distinct server files with results, not skips or extra files', () => {
  const live = 'server/src/services/native-runtime/native-session-epoch.live.test.ts';
  const files = ['server/src/first.test.ts', 'server/src/second.test.ts', 'server/src/absent.test.ts', live,
    'server/test-baselines/lifecycle-heartbeat.test.ts'];
  const plan = { chosen: files.length, held: 7, files };
  const jobs = [
    { name: 'suite / Full-suite plan', conclusion: 'success', log: 'ci-count: server plan ' + JSON.stringify(plan) + '\n' },
    { name: 'suite / General tests (server (1/1))', conclusion: 'success', log: [
      ' ✓ server/src/first.test.ts (2 tests)', ' ✓ server/src/first.test.ts (2 tests)',
      ' ↓ server/src/second.test.ts (1 test | 1 skipped)', ' ✓ server/src/extra.test.ts (1 test)',
      ' ↓ ' + live + ' (1 test | 1 skipped)',
    ].join('\n') },
    { name: native, conclusion: 'success', log: green },
  ];
  const result = run(jobs, {}, []);
  assert.equal(result.state, 'failure');
  assert.equal(result.server.chosen, 4);
  assert.equal(result.server.reallyRun, 1);
  assert.deepEqual(result.server.missing, files.slice(1, 3));
  assert.deepEqual(result.notRun, result.server.missing);
  assert.ok(result.server.omitted[0].includes(files[4]));
  assert.ok(result.server.excused[0].includes(live));
  assert.ok(run(jobs, {}, [live]).notRun.includes(live));
  jobs[1].log = jobs[1].log.split('\n').slice(0, -1).join('\n');
  assert.ok(run(jobs, {}, []).notRun.includes(live), 'even a live file must give a result row');
  jobs[0].log = jobs[0].log.replace('"chosen":5', '"chosen":6');
  assert.equal(run(jobs, {}, []).state, 'pending');
});

test('a dedicated job can supply trace results; a skip without that result is red', () => {
  const files = ['retention', 'cancellation'].map(name => `server/src/services/provider-trace-${name}.integration.test.ts`);
  const rows = [
    { ...gate(), log: gate().log + 'ci-count: server plan ' + JSON.stringify({ chosen: 2, held: 0, files }) + '\n' },
    { name: job, conclusion: 'skipped' },
    { name: 'suite / General tests (server (1/1))', conclusion: 'success',
      log: files.map(file => ' ↓ ' + file + ' (1 test | 1 skipped)').join('\n') },
  ];
  const dedicated = { name: 'suite / Sandbox provider tests', conclusion: 'success', log: [
    ' RUN  v5.0.3 /home/runner/work/paperclip/paperclip/server',
    ' ✓ src/services/provider-trace-retention.integration.test.ts (6 tests) 865ms',
    ' ✓ src/services/provider-trace-cancellation.integration.test.ts (5 tests) 544ms',
  ].join('\n') };
  const complete = run([...rows, dedicated], {}, []);
  assert.equal(complete.server.reallyRun, 2);
  assert.equal(complete.state, 'success');
  const incomplete = run(rows, {}, []);
  assert.deepEqual(incomplete.notRun, files);
  assert.equal(incomplete.state, 'failure');
});

test('a skipped own-server job is not a result', () => {
  assert.equal(run([{ name: job, conclusion: 'skipped' }]).state, 'pending');
});

test('a full run missing the own-server job is not green', () => {
  assert.equal(run([{ name: 'suite / Full-suite plan', conclusion: 'success' }]).state, 'pending');
});

test('a known red cannot cover a config that failed to start', () => {
  const log = red + `##[error]${configs[1]} failed: missing binary\n` + ended(configs[1], 1) + configs.slice(2).map(name => ended(name)).join('');
  const result = run([{ name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'failure');
  assert.match(result.own[0].error, /missing binary/);
});

test('a failed start with no exit line still counts against the run', () => {
  const log = red + `##[error]${configs[1]} failed: missing binary\n` + configs.slice(2).map(name => ended(name)).join('');
  const result = run([{ name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'failure');
});

test('a known red cannot cover a script cut short before the remaining configs', () => {
  const result = run([{ name: 'suite / ' + native, conclusion: 'failure', log: red + '##[error]Process completed with exit code 137.\n' }]);
  assert.equal(result.standing, 1);
  assert.notEqual(result.state, 'success');
});

test('all four configs finished, with only a known red', () => {
  const log = red + configs.slice(1).map(name => ended(name)).join('');
  const result = run([{ name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'success');
});

test('a green called suite can skip test selection', () => {
  assert.equal(run([{ name: 'suite / ' + native, conclusion: 'success', log: green },
    { name: 'suite / Select Vitest files', conclusion: 'skipped' }]).state, 'success');
});

test('even a green job needs a result for each distinct config', () => {
  const log = green.replace(configs[1], configs[0]);
  assert.equal(run([{ name: native, conclusion: 'success', log }]).state, 'pending');
});

test('no journeys are required when the full suite was not due', () => {
  assert.equal(run([{ name: job, conclusion: 'skipped' }], { FULL_CI: 'false' }).state, 'success');
  assert.equal(run([{ name: 'Is a run due', conclusion: 'success' }, { name: 'suite', conclusion: 'skipped' }]).state, 'success');
});
