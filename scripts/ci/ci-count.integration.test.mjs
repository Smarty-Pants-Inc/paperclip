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
const noFlows = 'ci-count: edited flows {"flows":[],"report":[]}\n';
const gate = (files = [], server = 'The whole suite runs: package.json.') => ({ name: 'Full-suite plan', conclusion: 'success',
  log: server + '\n' + noFlows + 'ci-count: browser plan ' + JSON.stringify({ base, head, shards: 'skip', journeys: files.length ? 'changed' : 'skip', files }) + '\n' });

// Job names from a hosted run, independent of the reader's source of expected lanes.
const numbered = (n, name) => Array.from({ length: n }, (_, i) => name(`${i + 1}/${n}`));
const fullLanes = [
  ...[...numbered(18, n => `server (${n})`), 'chat (1/1)', 'workspaces-a (1/1)', 'workspaces-b (1/1)', 'workspaces-c']
    .map(label => `General tests (${label})`),
  ...['static checks', 'rust', ...numbered(3, n => `vitest package (${n})`), ...numbered(24, n => `vitest native server (${n})`)]
    .map(label => `Verify Paperclip Runner (${label})`),
  ...numbered(4, n => `Verify serialized server suites (${n})`),
  ...numbered(2, n => `Runner support suite (${n})`),
  'Sandbox provider tests',
].map(name => ({ name, conclusion: 'success' }));
const runFull = (jobs, ...args) => run([...fullLanes, ...jobs], ...args);

function run(jobs, env = {}, files) {
  const dir = mkdtempSync(join(tmpdir(), 'ci-count-'));
  const out = join(dir, 'result.json');
  const known = join(dir, 'known.json');
  writeFileSync(known, JSON.stringify({ standing: [{ title, error: 'Error: pin not visible' }] }));
  writeFileSync(join(dir, 'gh'), `#!/usr/bin/env node
const jobs = JSON.parse(process.env.JOBS);
const files = JSON.parse(process.env.FILES || '[]');
const base = '${base}', head = '${head}', merge = 'c'.repeat(40);
const path = process.argv.find(arg => arg.startsWith('repos/'));
if (path.includes('/jobs?')) jobs.forEach(({ name, conclusion }, id) => console.log(JSON.stringify({ id, name, conclusion })));
else if (path.endsWith('/logs')) process.stdout.write(jobs[path.split('/').at(-2)].log ?? '');
else if (path.includes('/files?')) files.forEach(file => console.log(file));
else if (path.endsWith('/pulls/1')) console.log(JSON.stringify({ head: { sha: head }, labels: process.env.FULL ? [{name:'full-ci'}] : [] }));
else if (path.endsWith('/runs/42') && process.argv.includes('.head_sha')) console.log(head);
else if (path.endsWith('/runs/42')) console.log(JSON.stringify({ event: process.env.EVENT || 'pull_request', path: '.github/workflows/count-start.yml',
  referenced_workflows: [{path: 'example/project/.github/workflows/fix-line-ci.yml@' + merge, ref: 'refs/pull/1/merge', sha: merge}],
  pull_requests: [{ number: 1, base: { sha: process.env.LIVE_BASE || base, ref: 'future-line' }, head: { sha: head } }] }));
else if (path.endsWith('/git/commits/' + merge)) console.log(JSON.stringify({parents: [{sha:base}, {sha:process.env.MERGED_HEAD || head}]}));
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
  assert.equal(runFull([gate(), skip, shard], {}, ['ui/src/App.tsx']).state, 'success');
  assert.equal(runFull([gate(), skip, shard], { LIVE_BASE: 'd'.repeat(40) }, []).state, 'success');
  assert.equal(runFull([gate(), skip, shard], { MERGED_HEAD: 'e'.repeat(40) }, []).state, 'pending');
  assert.equal(runFull([shard, { name: native, conclusion: 'success', log: green }]).state, 'pending');
  for (const plan of [undefined, { ...gate(), log: '' }, { ...gate(), conclusion: 'cancelled' },
    { ...gate(), log: gate().log.replace(base, head) }]) {
    assert.equal(runFull([plan, skip].filter(Boolean), {}, []).state, 'pending');
  }
  for (const env of [{ FULL: '1' }, { EVENT: 'workflow_dispatch' }]) assert.equal(runFull([gate(), skip], env, []).state, 'pending');
  assert.equal(runFull([gate(), skip]).state, 'pending');
  assert.equal(runFull([gate(), { ...skip, conclusion: 'cancelled' }], {}, []).state, 'pending');
  assert.equal(runFull([gate(), skip], {}, ['.github/workflows/fix-line-ci.yml']).state, 'pending');
});

test('a selected browser file and its changed config each need their own evidence', () => {
  const file = 'tests/e2e/pinned-navigation.journey.ts', config = 'tests/e2e/' + configs[0];
  const files = [file, config];
  const result = log => runFull([gate(files), { name: 'suite / ' + native, conclusion: 'success', log }], {}, files);
  const passed = '  ✓  1 [chromium] › ' + file + ':10:1 › a pin survives a reload\n';
  assert.equal(result(passed + ended(configs[0])).state, 'success');
  assert.deepEqual(result(ended(configs[0])).notRun, [file]);
  assert.deepEqual(result(passed).notRun, [config]);
  assert.notEqual(runFull([gate(), { name: job, conclusion: 'skipped' }], {}, files).state, 'success');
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
  jobs.push(shard);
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
    gate([], 'ci-count: server plan ' + JSON.stringify({ chosen: 2, held: 0, files })),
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
  assert.equal(runFull([{ name: job, conclusion: 'skipped' }]).state, 'pending');
});

test('a full run missing the own-server job is not green', () => {
  assert.equal(runFull([{ name: 'suite / Full-suite plan', conclusion: 'success' }]).state, 'pending');
});

test('a known red cannot cover a config that failed to start', () => {
  const log = red + `##[error]${configs[1]} failed: missing binary\n` + ended(configs[1], 1) + configs.slice(2).map(name => ended(name)).join('');
  const result = runFull([shard, { name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'failure');
  assert.match(result.own[0].error, /missing binary/);
});

test('a failed start with no exit line still counts against the run', () => {
  const log = red + `##[error]${configs[1]} failed: missing binary\n` + configs.slice(2).map(name => ended(name)).join('');
  const result = runFull([shard, { name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'failure');
});

test('a known red cannot cover a script cut short before the remaining configs', () => {
  const result = runFull([shard, { name: 'suite / ' + native, conclusion: 'failure', log: red + '##[error]Process completed with exit code 137.\n' }]);
  assert.equal(result.standing, 1);
  assert.notEqual(result.state, 'success');
});

test('all four configs finished, with only a known red', () => {
  const log = red + configs.slice(1).map(name => ended(name)).join('');
  const result = runFull([shard, { name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'success');
});

test('a green called suite can skip test selection', () => {
  assert.equal(runFull([shard, { name: 'suite / ' + native, conclusion: 'success', log: green },
    { name: 'suite / Select Vitest files', conclusion: 'skipped' }]).state, 'success');
});

test('even a green job needs a result for each distinct config', () => {
  const log = green.replace(configs[1], configs[0]);
  assert.equal(runFull([shard, { name: native, conclusion: 'success', log }]).state, 'pending');
});

test('no journeys are required when the full suite was not due', () => {
  assert.equal(run([{ name: job, conclusion: 'skipped' }], { FULL_CI: 'false' }).state, 'success');
  assert.equal(run([{ name: 'Is a run due', conclusion: 'success' }, { name: 'suite', conclusion: 'skipped' }]).state, 'success');
});

const one = 'server/src/first.test.ts';
const list = files => 'ci-count: server plan ' + JSON.stringify({ chosen: files.length, held: 7, files }) + '\n';
const lane = log => ({ name: 'suite / General tests (server (1/1))', conclusion: 'success', log });
const own = { name: native, conclusion: 'success', log: green };
const shard = { name: 'suite / e2e shard (1/1)', conclusion: 'success', log: '' };
const planned = log => ({ name: 'suite / Full-suite plan', conclusion: 'success', log: log + '\n' + noFlows });
test('every counted workflow selects the whole suite in both the gate and the reader', () => {
  const selector = fileURLToPath(new URL('./near-suites.mjs', import.meta.url));
  for (const workflow of ['count-start', 'e2e-native', 'fix-line-ci']) {
    const file = `.github/workflows/${workflow}.yml`;
    const selection = execFileSync(process.execPath, [selector, '--print', file], { encoding: 'utf8' });
    assert.equal(selection.split('\n')[0], 'the whole suite: ' + file);
    assert.equal(runFull([gate(), own, shard], {}, [file]).state, 'success');
  }
});

test('a full run needs every hosted server and Runner lane, even if a workflow removes a whole job', () => {
  const files = ['.github/workflows/fix-line-ci.yml'];
  const whole = [planned('The whole suite runs: ' + files[0] + '.'), own, shard];
  const missing = run(whole, {}, files);
  assert.equal(missing.state, 'pending');
  for (const lane of fullLanes) assert.ok(missing.unread.some(reason => reason.includes(lane.name)), lane.name);

  const jobs = fullLanes.map(lane => ({ ...lane, name: 'suite / ' + lane.name }));
  assert.equal(run([...whole, ...jobs], {}, files).state, 'success');
  const last = jobs.find(j => j.name.endsWith('(24/24))'));
  last.conclusion = 'skipped';
  const skipped = run([...whole, ...jobs], {}, files);
  assert.equal(skipped.state, 'pending');
  assert.ok(skipped.unread.some(reason => reason.includes('24/24')));
  last.conclusion = 'cancelled';
  const cancelled = run([...whole, ...jobs], {}, files);
  assert.equal(cancelled.state, 'pending');
  assert.deepEqual(cancelled.unread, [last.name + ': cancelled']);
  assert.equal(run([own, shard, ...fullLanes.slice(1)]).state, 'pending');
});

test('a policy failure without a test title reports the change and the failed check', () => {
  const policy = { name: 'suite / policy', conclusion: 'failure', log: [
    '##[group]Run pnpm check:node-version', '##[endgroup]',
    'Node version policy check failed:',
    '- tests/fast-flows/package.json: engines.node must be >=24.11.0, found missing',
    '##[error]Process completed with exit code 1.',
  ].join('\n') };
  const result = runFull([gate(), own, shard, policy], {}, ['tests/fast-flows/package.json']);
  assert.equal(result.state, 'failure');
  assert.equal(result.titles, 0);
  assert.equal(result.own.length, 1);
  assert.equal(result.own[0].job, policy.name);
  assert.match(result.own[0].title, /pnpm check:node-version/);
  assert.match(result.own[0].error, /tests\/fast-flows\/package\.json: engines\.node must be/);
});

const probe = (name, jobs, files) => test('probe: ' + name, () => assert.notEqual(run(jobs, {}, files).state, 'success'));
probe('a tick, but every case skipped itself', [planned(list([one])), lane(` ✓ ${one} (2 tests | 2 skipped) 2ms`), own, shard], []);
probe('the same in a changed file', [planned(list([one])), lane(` ✓ ${one} (2 tests | 2 skipped) 2ms`), own, shard], [one]);
probe('the gate chose files, and its list is cut off', [planned('540 server test files are near the change or always run; 3031 wait for the landing and the night.\n'), lane(''), own, shard], []);
probe('a server list although the change edits the workflow', [planned(list([one])), lane(` ✓ ${one} (2 tests)`), own, shard], ['.github/workflows/fix-line-ci.yml']);
probe('no browser shard at all', [planned(list([one])), lane(` ✓ ${one} (2 tests)`), own], []);
test('control: the same run, whole', () => assert.equal(run([planned(list([one])), lane(` ✓ ${one} (2 tests)`), own, shard], {}, []).state, 'success'));
probe('missing one shard', [planned(list([one])), lane(` ✓ ${one} (2 tests)`), own, { ...shard, name: 'e2e shard (2/2)' }], []);
probe('no gate output', [planned(''), own, shard], []);
probe('shard absent in a manual run', [...fullLanes, own]);
probe('one shard twice cannot replace the other', [...fullLanes, own, ...Array(2).fill({ ...shard, name: 'e2e shard (1/2)' })]);
probe('suite failure before any case ran', [planned(list([one])), lane(` ❯ ${one} (15 tests | 15 skipped)`), own, shard], []);
test('changed files disabled by the trusted CI test rule or base lists do not need results', () => {
  const files = ['server/src/modules/wake-queue/application/fresh-issue-run.test.ts',
    'packages/adapter-utils/src/execution-phase.test.ts', 'ui/src/App.deep-link-routing.test.tsx'];
  const result = run([planned(list([files[0]])), own, shard], {}, files);
  assert.equal(result.state, 'success');
  assert.equal(result.server.chosen, 0);
  assert.ok(result.server.omitted[0].includes(files[0]));
});

test('the journeys in two parts: every config ends in one of them', () => {
  const shard = { name: 'e2e shard (1/1)', conclusion: 'success', log: ended('specs') + ended('journeys') + ended('serial-journeys') };
  const part = (number, names, conclusion = 'success', log = '') => ({ name: `suite / ${native} (${number}/2)`, conclusion, log: log + names.map(name => ended(name)).join('') });
  const first = part(1, [configs[1]]), second = part(2, [configs[3], configs[0], configs[2]]);
  assert.equal(runFull([shard, first, second]).state, 'success');
  assert.equal(runFull([shard, first]).state, 'pending');
  assert.equal(runFull([shard, first, part(2, [configs[3], configs[0]])]).state, 'pending');
  assert.equal(runFull([shard, first, { ...second, conclusion: 'skipped', log: '' }]).state, 'pending');
  assert.equal(runFull([shard, first, part(2, [configs[3], configs[2]], 'failure', red)]).state, 'success');
});

test('full shards prove both configs only after every required command finished', () => {
  const files = ['tests/e2e/playwright.config.ts', 'tests/e2e/fork-journeys.playwright.config.ts'];
  const gate = planned('The whole suite runs: label full-ci.');
  const first = { ...shard, name: 'e2e shard (1/2)', log: ended('specs') + ended('journeys') };
  const last = { ...shard, name: 'e2e shard (2/2)', log: first.log + ended('serial-journeys') };
  const result = () => runFull([gate, own, first, last], { FULL: '1' }, files);
  assert.equal(result().state, 'success');
  last.log = first.log;
  assert.deepEqual(result().notRun, [files[1]]);
  first.log = ended('journeys');
  assert.deepEqual(result().notRun, files);
});

test('the fork config needs journeys on every shard and serial journeys on any one shard', () => {
  const file = 'tests/e2e/fork-journeys.playwright.config.ts';
  const shards = numbered(16, n => ({ ...shard, name: `suite / e2e shard (${n})`, log: ended('specs') + ended('journeys') }));
  const result = () => runFull([planned('The whole suite runs: label full-ci.'), own, ...shards], { FULL: '1' }, [file]);
  const incomplete = () => {
    const verdict = result();
    assert.deepEqual(verdict.notRun, [file]);
    assert.equal(verdict.state, 'pending');
  };
  shards[4].log += ended('serial-journeys');
  assert.equal(result().state, 'success');
  shards[4].log = shards[0].log;
  incomplete();
  shards[1].log += ended('serial-journeys');
  assert.equal(result().state, 'success');
  shards[15].log = ended('specs');
  incomplete();
});

test('a change to a browser test needs the gate to say which flows it edits', () => {
  const file = 'tests/e2e/fork-journeys.playwright.config.ts';
  const jobs = [planned('The whole suite runs: label full-ci.'), own, { ...shard, log: ended('specs') + ended('journeys') + ended('serial-journeys') }];
  assert.equal(runFull(jobs, { FULL: '1' }, [file]).state, 'success');
  for (const line of ['', 'ci-count: edited flows {"flows":[', 'ci-count: edited flows {"flows":[]}\n', noFlows + noFlows]) {
    const gate = { ...jobs[0], log: jobs[0].log.replace(noFlows, line) };
    assert.equal(runFull([gate, ...jobs.slice(1)], { FULL: '1' }, [file]).state, 'pending');
  }
});

test('a failed suite load with zero tests does not prove a changed file ran', () => {
  const log = ` ❯ ${one} (0 test)\n FAIL  ${one} [ ${one} ]\nError: cannot load the suite\n`;
  const result = run([planned(list([one])), { ...lane(log), conclusion: 'failure' }, own, shard], {}, [one]);
  assert.deepEqual(result.notRun, [one]);
  assert.equal(result.server.reallyRun, 0);
  const full = runFull([planned('The whole suite runs: label full-ci.'), { ...lane(log), conclusion: 'failure' },
    own, shard], { FULL: '1' }, [one]);
  assert.deepEqual(full.notRun, [one]);
});
