import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { unitTestFiles } from './unit-gate.mjs';
import { checkKnown, judge, learn, readFailures } from './ci-count.mjs';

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
    > 18 | expect(pin).toBeVisible();
         | ^
        at /home/runner/work/paperclip/paperclip/tests/e2e/pinned-navigation.journey.ts:18:9

  1 failed
##[error]${configs[0]} failed: exit 1
` + ended(configs[0], 1);

// Only GitHub stands in. The count reads a real checkout, fetches the jobs and their logs, and writes its verdict.
const base = 'a'.repeat(40), head = 'b'.repeat(40);
const gate = (files = [], server = 'The whole suite runs: package.json.') => ({ name: 'Full-suite plan', conclusion: 'success',
  log: server + '\nci-count: browser plan ' + JSON.stringify({ base, head, shards: 'skip', journeys: files.length ? 'changed' : 'skip', files }) + '\n' });

// Job names from a hosted run, independent of the reader's source of expected lanes.
const numbered = (n, name) => Array.from({ length: n }, (_, i) => name(`${i + 1}/${n}`));
const checks = ['policy', 'Build', 'Typecheck + Release Registry', 'Docker context integrity'];
const saveBuilds = { name: 'Save the builds and packages that the lanes read', conclusion: 'success' };
const fullLanes = [
  ...checks, 'Canary Dry Run',
  ...[...numbered(18, n => `server (${n})`), 'chat (1/1)', 'workspaces-a (1/1)', 'workspaces-b (1/1)', 'workspaces-c']
    .map(label => `General tests (${label})`),
  ...['static checks', 'rust', ...numbered(3, n => `vitest package (${n})`), ...numbered(24, n => `vitest native server (${n})`)]
    .map(label => `Verify Paperclip Runner (${label})`),
  ...numbered(4, n => `Verify serialized server suites (${n})`),
  ...numbered(2, n => `Runner support suite (${n})`),
  'Sandbox provider tests',
].map(name => ({ name, conclusion: 'success' }));
const runFull = (jobs, env, files, options) => run([...fullLanes, ...(files ? [] : [saveBuilds]), ...jobs], env, files, options);

function run(jobs, env = {}, files, { baseline = red, twin, refresh = false, list, refuseLearn = false } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'ci-count-'));
  const out = join(dir, 'result.json');
  const known = join(dir, 'known.json');
  const standing = readFailures(baseline).flatMap(failure =>
    failure.errors.map(shown => ({ title: failure.title, file: failure.file, ...shown })));
  if (refresh) standing.forEach(row => { row.reviewOnly = true; });
  writeFileSync(known, JSON.stringify(list ?? (twin ? { byDesign: standing.map(row => ({ ...row, twin })) } : { standing, summaryJobs: ['verify', 'e2e'] })));
  writeFileSync(join(dir, 'gh'), `#!/usr/bin/env node
const jobs = JSON.parse(process.env.JOBS);
const files = JSON.parse(process.env.FILES || '[]');
const base = '${base}', head = '${head}', merge = 'c'.repeat(40);
const path = process.argv.find(arg => arg.startsWith('repos/'));
if (path.includes('/jobs?')) jobs.forEach(({ name, conclusion, status = "completed", labels = ['linux'], steps = [] }, id) => console.log(JSON.stringify({ id, name, conclusion, status, labels, steps })));
else if (path.endsWith('/logs')) process.stdout.write(jobs[path.split('/').at(-2)].log ?? '');
else if (path.includes('/files?')) {
  files.forEach(filename => console.log(JSON.stringify({ filename, status: 'modified' })));
  JSON.parse(process.env.REMOVED || '[]').forEach(filename => console.log(JSON.stringify({ filename, status: 'removed' })));
}
else if (path.endsWith('/pulls/1')) console.log(JSON.stringify({ head: { sha: head }, labels: process.env.FULL ? [{name:'full-ci'}] : [] }));
else if (path.endsWith('/runs/42')) console.log(JSON.stringify({ id: Number(process.env.RUN_ID || 42), head_sha: head,
  event: process.env.EVENT || (process.env.FILES ? 'pull_request' : 'push'),
  path: process.env.WORKFLOW || (process.env.FILES ? '.github/workflows/count-start.yml' : '.github/workflows/fix-line-ci.yml'),
  referenced_workflows: [{path: 'example/project/.github/workflows/fix-line-ci.yml@' + merge, ref: 'refs/pull/1/merge', sha: merge}],
  pull_requests: [{ number: 1, base: { sha: process.env.LIVE_BASE || base, ref: 'future-line' }, head: { sha: head } }] }));
else if (path.endsWith('/git/commits/' + merge)) console.log(JSON.stringify({parents: [{sha:base}, {sha:process.env.MERGED_HEAD || head}]}));
else if (path.includes('/compare/')) console.log(head);
else throw new Error(path);
`, { mode: 0o755 });
  const args = [count, '--run', '42', '--repo', 'example/project', '--base', 'abcd1234', '--known', known];
  if (refuseLearn) {
    assert.throws(() => execFileSync(process.execPath, [...args, '--learn', out], {
      env: { PATH: dir + delimiter + process.env.PATH, JOBS: JSON.stringify(jobs), ...env },
      stdio: 'pipe',
    }), /Not a whole run/);
    assert.equal(existsSync(out), false);
    return;
  }
  if (refresh) {
    const clean = [...fullLanes, saveBuilds, ...browser, own];
    execFileSync(process.execPath, [...args, '--learn', known], {
      env: { PATH: dir + delimiter + process.env.PATH, JOBS: JSON.stringify(clean) },
    });
    assert.equal(JSON.parse(readFileSync(known, 'utf8')).standing[0].reviewOnly, true);
  }
  const stdout = execFileSync(process.execPath, [...args, '--out', out,
    ...(files ? ['--pr', '1', '--line', 'future-line'] : [])], {
    encoding: 'utf8', env: { PATH: dir + delimiter + process.env.PATH, JOBS: JSON.stringify(jobs), FILES: JSON.stringify(files), HEAD_SHA: head, ...env },
  });
  const result = JSON.parse(readFileSync(out, 'utf8'));
  assert.ok(stdout.includes(result.line));
  return result;
}

function strictRun(jobs, env = {}, baseline, twin, refresh) {
  const suite = env.FULL_CI === 'false' ? jobs : [...fullLanes, saveBuilds, ...browser, ...jobs];
  return run(suite, env, undefined, { baseline, twin, refresh });
}

// Keep the three failing report formats that previously allowed a different
// failure through. Exercise the whole counter, including the final job state.
function compare(baseline, ...plants) {
  const countRun = log => strictRun([{ name: 'reported tests', conclusion: 'failure', log }], { FULL_CI: 'false' }, baseline);
  assert.equal(countRun(baseline).standing, 1);
  for (const log of plants) {
    const result = countRun(log);
    assert.equal(result.state, 'failure');
    assert.equal(result.standing, 0);
    assert.equal(result.own.length, 1);
    assert.equal(result.changed.length, 1);
  }
}

test('a Node assertion compares the actual value and its location independently', () => {
  const log = `test at scripts/probe-antigravity-metadata.test.mjs:116:1
✖ probe environment has only explicit sterile settings and cannot inherit credentials (1.2ms)
  AssertionError [ERR_ASSERTION]: Expected values to be strictly equal:

  'true' !== '1'

      at TestContext.<anonymous> (${new URL('../../scripts/probe-antigravity-metadata.test.mjs', import.meta.url)}:121:10)
`;
  compare(log, log.replace("'true'", "'0'"), log.replace(':121:', ':120:'));
  assert.throws(() => checkKnown({ standing: [{ title, error: 'AssertionError: Expected values to be strictly equal:' }] }), /Missing/);
});

test('identical HTTP policy assertions at different sites are distinct', () => {
  const log = ` FAIL  src/__tests__/http-log-policy.test.ts > shouldSilenceHttpSuccessLog > silences successful polling endpoints
AssertionError: expected false to be true // Object.is equality
- Expected
+ Received
- true
+ false
 ❯ src/__tests__/http-log-policy.test.ts:163:7
    163|     ).toBe(true);
       |       ^
`;
  compare(log, log.replaceAll('163', '149'), log + 'Caused by: Error: another fault');
});

test('the same assertion in a different file or folder is a new failure', () => {
  const report = path => ` FAIL  server/src/check.integration.test.ts > checks both requests
AssertionError: expected 503 to be 202
 ❯ ${path}:3:18
      3| expect(status).toBe(202)
       |                ^
 ❯ server/src/check.integration.test.ts:24:2
`;
  const site = 'server/src/followup.ts';
  const original = report(site);
  compare(original, report('server/src/retry.ts'), report('server/other/followup.ts'),
    original.replace(' ❯ ' + site + ':3:18', ''), report('/outside/checkout/' + site));
  const hosted = report('/home/runner/work/paperclip/paperclip/' + site);
  const local = report(fileURLToPath(new URL('../../' + site, import.meta.url)));
  for (const log of [hosted, local]) {
    const result = strictRun([{ name: 'reported tests', conclusion: 'failure', log }], { FULL_CI: 'false' }, original);
    assert.equal(result.standing, 1);
  }
});

test('a second error after a Vitest code frame needs no repeated FAIL heading', () => {
  const report = ` FAIL  server/src/__tests__/authorization-retained-rows.test.ts > authorization with retained rows > decides like a fresh read
AssertionError: expected [ Array(1) ] to deeply equal []
 ❯ src/__tests__/authorization-retained-rows.test.ts:96:122
     96| expect(retainedQueries).toEqual([]);
       |                         ^
     97| }
     98|     }
`;
  const divider = '\n⎯⎯⎯[1/6]⎯\n';
  const extra = 'Error: second independent failure after code frame';
  const original = report + divider;
  const changed = report + extra + '\n' + divider;
  const bare = new Error().stack;
  compare(original, changed, report + bare + divider, report + new TypeError().stack + divider,
    report.replace('     96|', extra + '\n     96|') + divider,
    report.replace('     97|', extra + '\n     97|') + divider,
    report + 'TypeError [ERR_INVALID_ARG_TYPE]: another cause\n' + divider);
  assert.equal(readFailures(report + bare + divider)[0].errors[1].error, 'Error');
  assert.equal(readFailures(original + bare)[0].errors.length, 1);
  const [first, second] = readFailures(changed)[0].errors;
  assert.deepEqual(first, readFailures(original)[0].errors[0]);
  assert.deepEqual(second, { error: extra, at: '' });
  assert.equal(readFailures(original + extra)[0].errors.length, 1);
});

test('a changed queued message inside a multiline received value stays red', () => {
  const log = ` FAIL  src/components/TaskChatThread.test.tsx > TaskChatThread Paperclip Runner queue > keeps a chat follow-up in the conversation while its previous turn finishes
AssertionError: expected <div …(2)>…(2)</div> to be null
- Expected:
null
+ Received:
<div>
  ${'  <br/>\\n'.repeat(80)}
  <span>waiting message</span>
</div>
 ❯ src/components/TaskChatThread.test.tsx:6599:71
    6599|     expect(pane?.closest('section')).toBeNull();
        |     ^
`;
  compare(log, log.replace('waiting message', '(message lost)'));
});

test('an unrelated commit check has no runner labels or steps, but a real failed step counts', () => {
  const suite = { name: native, conclusion: 'success', log: green };
  const check = { name: 'Vitest / separate', conclusion: 'failure', labels: [], steps: [], log: 'Error: failed' };
  assert.equal(strictRun([suite, check]).state, 'success');
  assert.equal(strictRun([suite, { ...check, steps: [1] }]).state, 'failure');
  assert.equal(strictRun([suite, { ...check, labels: ['linux'] }]).state, 'failure');
  assert.equal(strictRun([suite, { ...check, conclusion: 'cancelled' }]).state, 'pending');
  assert.equal(strictRun([{ ...check, name: native, conclusion: 'skipped' }]).state, 'pending');
});

test('a skipped counterpart cannot clear a by-design failure in a full or partial file', () => {
  const file = 'src/companion.fork.integration.test.ts';
  const countWith = log => strictRun([
    { name: native, conclusion: 'failure', log: red + configs.slice(1).map(name => ended(name)).join('') },
    { name: 'counterpart', conclusion: 'success', log },
  ], {}, red, file + ' > pin remains visible');
  const complete = ' ✓ ' + file + ' (2 tests) 12ms';
  assert.equal(countWith(complete).byDesign.length, 1);
  for (const summary of [
    ' ✓ ' + file + ' (2 tests | 1 skipped) 12ms',
    ' ↓ ' + file + ' (2 tests | 2 skipped)',
    ' ✓ ' + file + ' (0 tests)',
    ' ✓ ' + file + ' (2 tests | 1 todo)',
    '',
  ]) {
    const result = countWith(summary);
    assert.equal(result.state, 'failure', summary);
    assert.equal(result.byDesign.length, 0);
    assert.equal(result.own.length, 1);
  }
});

test('a clean refresh does not turn a tracked fault into an exemption when it returns', () => {
  const log = red + configs.slice(1).map(name => ended(name)).join('');
  const result = strictRun([{ name: native, conclusion: 'failure', log }], {}, red, undefined, true);
  assert.equal(result.own.length, 1);
  assert.equal(result.standing, 0);
});

test('a skipped required suite is a validator failure, not a redundant summary', () => {
  const log = "AssertionError [ERR_ASSERTION]: general_tests\n  actual: 'skipped',\n  expected: 'success',\n";
  const result = strictRun([{ name: native, conclusion: 'success', log: green },
    { name: 'general_tests', conclusion: 'skipped' }, { name: 'suite / verify', conclusion: 'failure', log }]);
  assert.equal(result.state, 'failure');
  assert.match(result.own[0].title, /verify/);
});

test('same Node title and filename in two directories cannot share a standing row', () => {
  const log = `test at a/demo.test.mjs:2:1
✖ same name (1.2ms)
  AssertionError [ERR_ASSERTION]: Expected values to be strictly equal:
  1 !== 2
      at TestContext.<anonymous> (${new URL('../../a/demo.test.mjs', import.meta.url)}:4:5)
`;
  const other = log.replaceAll('a/demo', 'b/demo');
  compare(log, other);
  const both = strictRun([{ name: 'both', conclusion: 'failure', log: log + other }], { FULL_CI: 'false' }, log);
  assert.equal(both.state, 'failure');
  assert.equal(both.standing, 1);
  assert.deepEqual(both.own.map(entry => entry.file), ['b/demo.test.mjs']);
});

// Exercise the signer's reader entry point, with its verified pull request context.
test('the strict count gives the signer evidence only for allowed skips on the tested merge', () => {
  const known = checkKnown(JSON.parse(readFileSync(new URL('./known-reds.json', import.meta.url), 'utf8')));
  const workflow = readFileSync(new URL('../../.github/workflows/fix-line-ci.yml', import.meta.url), 'utf8');
  const name = id => new RegExp('^  ' + id + ':\\n    name: (.+)$', 'm').exec(workflow)[1];
  const pr = { base: 'a'.repeat(40), head: 'b'.repeat(40), files: ['ui/src/App.tsx'], fullCi: false };
  const checkout = 'Uses: example/project/.github/workflows/fix-line-ci.yml@refs/pull/1/merge (' + 'c'.repeat(40) + ')\n'
    + 'HEAD is now at cccccccc Merge ' + pr.head + ' into ' + pr.base + '\n';
  const gate = { name: name('gate'), id: 1, status: 'completed', conclusion: 'success', log: checkout };
  const release = { ...gate, id: 2, name: name('canary_scope'),
    log: checkout + 'No release inputs changed; skipping Canary Dry Run.\n' };
  const skip = (id, name) => ({ id, name, status: 'completed', conclusion: 'skipped' });
  const jobs = [gate, release, skip(3, name('test_selection')), skip(4, name('count_own_reds')),
    skip(5, name('canary_dry_run')), skip(12, name('save_runner_builds')), { ...gate, id: 6, name: native, log: green }];
  const ids = (jobs, context = pr) => judge({ jobs, known, pr: context }).verifiedSkippedJobIds;
  assert.deepEqual(ids(jobs), [3, 4, 5, 12]);
  assert.deepEqual(ids([...jobs, skip(7, 'Build'), skip(8, 'General tests (server (1/8))'),
    skip(9, 'e2e shard (5/16)'), skip(10, 'renamed Count of own reds')]), [3, 4, 5, 12]);
  assert.deepEqual(ids(jobs, null), []);
  assert.deepEqual(ids(jobs, { ...pr, head: pr.base }), []);
  for (const file of ['fix-line-ci', 'count-start', 'e2e-native']) {
    const edit = { ...pr, files: [`.github/workflows/${file}.yml`] };
    // A workflow edit still needs manual review. Only the same-merge release proof stands.
    assert.deepEqual(ids(jobs, edit), [5]);
    assert.deepEqual(ids([gate, { ...release, log: checkout }, ...jobs.slice(2)], edit), []);
    const whole = [{ ...gate, log: checkout + 'The whole suite runs: workflow edit.' }, release,
      ...fullLanes.filter(j => j.name !== name('canary_dry_run')), ...jobs.slice(2), ...browser];
    assert.equal(judge({ jobs: whole, known, pr: edit }).state, 'success');
  }
  assert.deepEqual(ids([{ ...gate, logError: 'cut off' }, ...jobs.slice(1)]), []);
  assert.deepEqual(ids([gate, { ...release, log: checkout }, ...jobs.slice(2)]), [3, 4, 12]);
  assert.deepEqual(ids([gate, { ...release, log: release.log.replaceAll('cccccccc', 'dddddddd') }, ...jobs.slice(2)]), [3, 4, 12]);
  assert.deepEqual(ids([...jobs, skip(3, 'other'), skip(11, name('count_own_reds'))]), [5, 12]);
  for (const change of [{ status: 'queued' }, { conclusion: 'cancelled' }, { steps: [{ name: 'Set up job' }] }]) {
    assert.deepEqual(ids(jobs.map(j => j.conclusion === 'skipped' ? { ...j, ...change } : j)), []);
  }
});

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
    { name: 'suite / Full-suite plan', conclusion: 'success', log: machines + 'ci-count: server plan ' + JSON.stringify(plan) + '\n' },
    { name: 'suite / General tests (server (1/1))', conclusion: 'success', log: [
      ' ✓ server/src/first.test.ts (2 tests)', ' ✓ server/src/first.test.ts (2 tests)',
      ' ↓ server/src/second.test.ts (1 test | 1 skipped)', ' ✓ server/src/extra.test.ts (1 test)',
      ' ↓ ' + live + ' (1 test | 1 skipped)',
    ].join('\n') },
    { name: native, conclusion: 'success', log: green },
  ];
  jobs.push(...nearSupport, sandbox, ...browser);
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
    gate([], machines + 'ci-count: server plan ' + JSON.stringify({ chosen: 2, held: 0, files })),
    { name: job, conclusion: 'skipped' }, ...nearSupport,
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
  const incomplete = run([...rows, sandbox], {}, []);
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
  const result = runFull([...browser, { name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'failure');
  assert.match(result.own[0].error, /missing binary/);
});

test('a failed start with no exit line still counts against the run', () => {
  const log = red + `##[error]${configs[1]} failed: missing binary\n` + configs.slice(2).map(name => ended(name)).join('');
  const result = runFull([...browser, { name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'failure');
});

test('a known red cannot cover a script cut short before the remaining configs', () => {
  const result = runFull([...browser, { name: 'suite / ' + native, conclusion: 'failure', log: red + '##[error]Process completed with exit code 137.\n' }]);
  assert.equal(result.standing, 1);
  assert.notEqual(result.state, 'success');
});

test('all four configs finished, with only a known red', () => {
  const log = red + configs.slice(1).map(name => ended(name)).join('');
  const result = runFull([...browser, { name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'success');
});

test('a green called suite can skip test selection', () => {
  assert.equal(runFull([...browser, { name: 'suite / ' + native, conclusion: 'success', log: green },
    { name: 'suite / Select Vitest files', conclusion: 'skipped' }]).state, 'success');
});

test('even a green job needs a result for each distinct config', () => {
  const log = green.replace(configs[1], configs[0]);
  assert.equal(runFull([...browser, { name: native, conclusion: 'success', log }]).state, 'pending');
});

test('no journeys are required when the full suite was not due', () => {
  assert.equal(run([{ name: job, conclusion: 'skipped' }], { FULL_CI: 'false' }).state, 'success');
  assert.equal(run([{ name: 'Is a run due', conclusion: 'success' }, { name: 'suite', conclusion: 'skipped' }]).state, 'success');
});

const one = 'server/src/first.test.ts';
const list = files => 'ci-count: server plan ' + JSON.stringify({ chosen: files.length, held: 7, files }) + '\n';
const lane = log => ({ name: 'suite / General tests (server (1/1))', conclusion: 'success', log });
const own = { name: native, conclusion: 'success', log: green };
const shard = { name: 'suite / e2e shard (1/16)', conclusion: 'success', log: ended('specs') + ended('journeys') };
const browser = numbered(16, n => ({ ...shard, name: `suite / e2e shard (${n})` }));
browser[4].log += ended('serial-journeys');
const machines = 'Machines: 4 for the server and the workspaces, 1 for the Runner.\n';
const workspaceB = fullLanes.find(j => j.name.includes('workspaces-b'));
const sandbox = { name: 'Sandbox provider tests', conclusion: 'success' };
const nearSupport = [
  ...fullLanes.filter(j => j !== workspaceB && !/^(Verify Paperclip Runner|General tests \(server|Sandbox provider tests)/.test(j.name)),
  { name: 'Verify Paperclip Runner (vitest native server (1/1))', conclusion: 'success' },
];
const selected = [...nearSupport, sandbox, ...browser];
const planned = log => ({ name: 'suite / Full-suite plan', conclusion: 'success',
  log: (log.includes('ci-count: server plan ') ? machines : '') + log });

test('every counted workflow selects the whole suite in both the gate and the reader', () => {
  const selector = fileURLToPath(new URL('./near-suites.mjs', import.meta.url));
  for (const workflow of ['count-start', 'e2e-native', 'fix-line-ci']) {
    const file = `.github/workflows/${workflow}.yml`;
    const selection = execFileSync(process.execPath, [selector, '--print', file], { encoding: 'utf8' });
    assert.equal(selection.split('\n')[0], 'the whole suite: ' + file);
    assert.equal(runFull([gate(), own, ...browser], {}, [file]).state, 'success');
  }
});

test('a full run needs every hosted server and Runner lane, even if a workflow removes a whole job', () => {
  const files = ['.github/workflows/fix-line-ci.yml'];
  const whole = [planned('The whole suite runs: ' + files[0] + '.'), own, ...browser];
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
  assert.equal(run([own, saveBuilds, ...browser, ...fullLanes.slice(1)]).state, 'pending');
});

test('a policy failure without a test title reports the change and the failed check', () => {
  const policy = { name: 'suite / policy', conclusion: 'failure', log: [
    '##[group]Run pnpm check:node-version', '##[endgroup]',
    'Node version policy check failed:',
    '- tests/fast-flows/package.json: engines.node must be >=24.11.0, found missing',
    '##[error]Process completed with exit code 1.',
  ].join('\n') };
  const result = run([...fullLanes.filter(j => j.name !== 'policy'), gate(), own, ...browser, policy], {}, ['tests/fast-flows/package.json']);
  assert.equal(result.state, 'failure');
  assert.equal(result.titles, 0);
  assert.equal(result.own.length, 1);
  assert.equal(result.own[0].job, policy.name);
  assert.match(result.own[0].title, /pnpm check:node-version/);
  assert.match(result.own[0].error, /tests\/fast-flows\/package\.json: engines\.node must be/);
});

const probe = (name, jobs, files) => test('probe: ' + name, () => assert.notEqual(run(jobs, {}, files).state, 'success'));
probe('a tick, but every case skipped itself', [planned(list([one])), lane(` ✓ ${one} (2 tests | 2 skipped) 2ms`), own, ...selected], []);
probe('the same in a changed file', [planned(list([one])), lane(` ✓ ${one} (2 tests | 2 skipped) 2ms`), own, ...selected], [one]);
probe('the gate chose files, and its list is cut off', [planned('540 server test files are near the change or always run; 3031 wait for the landing and the night.\n'), lane(''), own, ...selected], []);
probe('a server list although the change edits the workflow', [planned(list([one])), lane(` ✓ ${one} (2 tests)`), own, ...selected], ['.github/workflows/fix-line-ci.yml']);
probe('no browser shard at all', [planned(list([one])), lane(` ✓ ${one} (2 tests)`), own, ...nearSupport, sandbox], []);
test('control: the same run, whole', () => assert.equal(run([planned(list([one])), lane(` ✓ ${one} (2 tests)`), own, ...selected], {}, []).state, 'success'));
probe('missing one shard', [planned(list([one])), lane(` ✓ ${one} (2 tests)`), own, ...nearSupport, sandbox, ...browser.slice(1)], []);
probe('no gate output', [planned(''), own, ...selected], []);
probe('shard absent in a manual run', [...fullLanes, saveBuilds, own]);
probe('one shard twice cannot replace the other', [...fullLanes, saveBuilds, own, ...browser.slice(1), browser[1]]);
probe('suite failure before any case ran', [planned(list([one])), lane(` ❯ ${one} (15 tests | 15 skipped)`), own, ...selected], []);
test('changed files disabled by the trusted CI test rule or base lists do not need results', () => {
  const disabled = unitTestFiles();
  const files = ['server/src/', 'packages/', 'ui/src/'].map(prefix => {
    const file = disabled.find(path => path.startsWith(prefix));
    assert.ok(file, `No disabled test under ${prefix}`);
    return file;
  });
  const gate = planned(list([files[0]]));
  gate.log = gate.log.replace('Machines: 4', 'Machines: 5');
  const result = run([gate, own, lane(''), ...selected, workspaceB], {}, files);
  assert.equal(result.state, 'success');
  assert.equal(result.server.chosen, 0);
  assert.ok(result.server.omitted[0].includes(files[0]));
});

test('the journeys in two parts: every config ends in one of them', () => {
  const part = (number, names, conclusion = 'success', log = '') => ({ name: `suite / ${native} (${number}/2)`, conclusion, log: log + names.map(name => ended(name)).join('') });
  const first = part(1, [configs[1]]), second = part(2, [configs[3], configs[0], configs[2]]);
  assert.equal(runFull([...browser, first, second]).state, 'success');
  assert.equal(runFull([...browser, first]).state, 'pending');
  assert.equal(runFull([...browser, first, part(2, [configs[3], configs[0]])]).state, 'pending');
  assert.equal(runFull([...browser, first, { ...second, conclusion: 'skipped', log: '' }]).state, 'pending');
  assert.equal(runFull([...browser, first, part(2, [configs[3], configs[2]], 'failure', red)]).state, 'success');
});

test('full shards prove both configs only after every required command finished', () => {
  const files = ['tests/e2e/playwright.config.ts', 'tests/e2e/fork-journeys.playwright.config.ts'];
  const gate = planned('The whole suite runs: label full-ci.');
  const first = { ...browser[0] };
  const last = { ...browser[15], log: first.log + ended('serial-journeys') };
  const middle = browser.slice(1, -1).map(j => ({ ...j, log: first.log }));
  const result = () => runFull([gate, own, first, ...middle, last], { FULL: '1' }, files);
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

test('the full count requires the fixed checks and journeys even when no config changed', () => {
  const files = ['.github/workflows/fix-line-ci.yml'];
  const jobs = [gate(), ...fullLanes, own, ...browser];
  const count = rows => run(rows, {}, files);
  assert.equal(count(jobs).state, 'success');
  for (const name of checks) {
    const omitted = count(jobs.filter(j => j.name !== name));
    assert.equal(omitted.state, 'pending');
    assert.ok(omitted.unread.some(s => s.includes(name)), name);
  }
  for (const index of [4, 15]) {
    const without = jobs.map(j => j === browser[index] ? { ...j, log: index === 4 ? shard.log : ended('specs') } : j);
    assert.equal(count(without).state, 'pending');
  }
  const push = [...fullLanes, own, ...browser, { ...saveBuilds, conclusion: 'skipped' }];
  assert.equal(run(push).state, 'pending');
  assert.equal(run([...fullLanes, own, ...browser, saveBuilds]).state, 'success');
});

test('only a verified manual run may skip saving the builds outside a pull request', () => {
  const jobs = [...fullLanes, own, ...browser, { ...saveBuilds, conclusion: 'skipped' }];
  const manual = { EVENT: 'workflow_dispatch' };
  assert.equal(run(jobs, manual).state, 'success');
  for (const env of [{ EVENT: 'push' }, { EVENT: 'unknown' }, { ...manual, RUN_ID: '43' },
    { ...manual, WORKFLOW: '.github/workflows/other.yml' }]) {
    assert.equal(run(jobs, env).state, 'pending');
  }
  assert.equal(run(jobs.slice(0, -1), manual).state, 'pending');
  assert.equal(run([...jobs.slice(0, -1), { ...saveBuilds, conclusion: 'cancelled' }], manual).state, 'pending');
  const refresh = { jobs: jobs.map((j, i) => ({ ...j, id: i + 1, status: 'completed' })),
    known: {}, run: 42, base, event: 'workflow_dispatch' };
  assert.doesNotThrow(() => learn(refresh));
  assert.throws(() => learn({ ...refresh, event: 'push' }), /Not a whole run/);
});

test('a skipped suite or a trigger without any planned work cannot write a baseline', () => {
  const trigger = { name: 'Is a run due', conclusion: 'success' };
  const skipped = { name: 'suite', conclusion: 'skipped' };
  for (const jobs of [[trigger, skipped], [trigger], []]) {
    run(jobs, {}, undefined, { refuseLearn: true });
  }
  run([trigger], { FULL_CI: 'false' }, undefined, { refuseLearn: true });
});

test('a selected run can use eighteen server lanes without the optional workspace', () => {
  const gate = planned(list([one]));
  gate.log = gate.log.replace('Machines: 4', 'Machines: 21');
  const lanes = fullLanes.filter(j => j.name.startsWith('General tests (server')).map(j => ({ ...j }));
  lanes[0].log = ` ✓ ${one} (1 test)`;
  assert.equal(run([gate, ...lanes, ...selected, own], {}, []).state, 'success');
  assert.equal(run([gate, ...lanes.slice(0, -1), ...selected, own], {}, []).state, 'pending');
});

test('a selected run cannot lose Build, a server lane, a Runner lane or a browser shard', () => {
  const jobs = [planned(list([one])), lane(` ✓ ${one} (1 test)`), ...selected, own];
  for (const name of ['Build', jobs[1].name, nearSupport.at(-1).name, browser.at(-1).name]) {
    const without = run(jobs.filter(j => j.name !== name), {}, []);
    assert.equal(without.state, 'pending', name);
    assert.ok(without.unread.some(s => s.includes(name.replace(/^suite \/ /, ''))), name);
  }
});

test('a deleted package input selects its Runner lanes but needs no test result itself', () => {
  const gate = planned(list([one]));
  gate.log = gate.log.replace('Machines: 4', 'Machines: 5').replace('1 for the Runner', '6 for the Runner');
  const pkg = fullLanes.filter(j => j.name.startsWith('Verify Paperclip Runner') && !j.name.includes('native server'));
  const jobs = [gate, lane(` ✓ ${one} (1 test)`), ...selected, workspaceB, ...pkg, own];
  const env = { REMOVED: JSON.stringify(['packages/shared/src/old.integration.test.ts']) };
  assert.equal(run(jobs, env, []).state, 'success');
  assert.equal(run(jobs.filter(j => j !== pkg[0]), env, []).state, 'pending');
  assert.equal(run(jobs.filter(j => j !== workspaceB), env, []).state, 'pending');
});

test('open on the line requires every error, an unchanged file and the entire evidence window', () => {
  const file = 'server/src/example.integration.test.ts';
  const log = ` FAIL  ${file} > example > persists a restart
Error: missing acknowledgement
 ❯ ${file}:43:7
     43| expect(reply).toBeDefined();
       |        ^
Error: cleanup did not finish
 ❯ ${file}:58:3
     58| afterEach(cleanup);
       |   ^
⎯⎯⎯[1/1]⎯
`;
  const [failure] = readFailures(log);
  assert.equal(failure.errors.length, 2);
  const runs = Array.from({ length: 10 }, (_, i) => 100 + i);
  const open = failure.errors.map(shown => ({ file, title: failure.title, ...shown, runs }));
  const list = { open, openRuns: runs };
  const read = (text, files = [], rows = list) => runFull([gate(), own, ...browser,
    { name: 'test results', conclusion: 'failure', log: text }], {}, files, { list: rows });
  const exact = read(log);
  assert.equal(exact.state, 'success');
  assert.equal(exact.open.length, 1);
  assert.match(exact.line, /0 OWN, 1 open on the line/);
  for (const changed of [read(log.replace('cleanup did not finish', 'different failure')), read(log, [file]),
    read(log.replace(file + ':43', 'server/src/other.ts:43')),
    read(log.replace(file + ':43', 'server/other/example.integration.test.ts:43')),
    read(log, [], { ...list, open: open.slice(0, 1) })]) {
    assert.equal(changed.own.length, 1);
    assert.equal(changed.open.length, 0);
    assert.equal(changed.state, 'failure');
  }
  assert.throws(() => checkKnown({ ...list, open: [{ ...open[0], runs: runs.slice(1) }] }), /open evidence/);
  const green = [gate(), ...fullLanes, own, ...browser, { name: 'results', conclusion: 'success', log: ` ✓ ${file} (2 tests)` }];
  assert.deepEqual(run(green, {}, [], { list }).cleared, [failure.title]);
  assert.deepEqual(run(green.slice(0, -1), {}, [], { list }).cleared, []);
});

test('a failed suite load with zero tests does not prove a changed file ran', () => {
  const log = ` ❯ ${one} (0 test)\n FAIL  ${one} [ ${one} ]\nError: cannot load the suite\n`;
  const result = run([planned(list([one])), { ...lane(log), conclusion: 'failure' }, own, ...selected], {}, [one]);
  assert.deepEqual(result.notRun, [one]);
  assert.equal(result.server.reallyRun, 0);
  const full = runFull([planned('The whole suite runs: label full-ci.'), { ...lane(log), conclusion: 'failure' },
    own, ...browser], { FULL: '1' }, [one]);
  assert.deepEqual(full.notRun, [one]);
});
