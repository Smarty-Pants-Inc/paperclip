import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { checkKnown, judge, readFailures } from './ci-count.mjs';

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

  1 failed
##[error]${configs[0]} failed: exit 1
` + ended(configs[0], 1);

// Only GitHub stands in. The count reads a real checkout, fetches the jobs and their logs, and writes its verdict.
function run(jobs, env = {}, baseline = red, twin, refresh = false) {
  const dir = mkdtempSync(join(tmpdir(), 'ci-count-'));
  const out = join(dir, 'result.json');
  const known = join(dir, 'known.json');
  const standing = readFailures(baseline).flatMap(failure =>
    failure.errors.map(shown => ({ title: failure.title, file: failure.file, ...shown })));
  if (refresh) standing.forEach(row => { row.reviewOnly = true; });
  writeFileSync(known, JSON.stringify(twin ? { byDesign: standing.map(row => ({ ...row, twin })) } : { standing, summaryJobs: ['verify', 'e2e'] }));
  writeFileSync(join(dir, 'gh'), `#!/usr/bin/env node
const jobs = JSON.parse(process.env.JOBS);
const path = process.argv.find(arg => arg.startsWith('repos/'));
if (path.includes('/jobs?')) jobs.forEach(({ name, conclusion, labels = ['linux'], steps = [] }, id) => console.log(JSON.stringify({ id, name, conclusion, labels, steps })));
else if (path.endsWith('/logs')) process.stdout.write(jobs[path.split('/').at(-2)].log);
else if (path.endsWith('/runs/42')) console.log('abcd1234');
else throw new Error(path);
`, { mode: 0o755 });
  const args = [count, '--run', '42', '--repo', 'example/project', '--base', 'abcd1234', '--known', known];
  if (refresh) {
    const clean = [{ name: native, conclusion: 'success', log: green }];
    execFileSync(process.execPath, [...args, '--learn', known], {
      env: { PATH: dir + delimiter + process.env.PATH, JOBS: JSON.stringify(clean) },
    });
    assert.equal(JSON.parse(readFileSync(known, 'utf8')).standing[0].reviewOnly, true);
  }
  const stdout = execFileSync(process.execPath, [...args, '--out', out], {
    encoding: 'utf8', env: { PATH: dir + delimiter + process.env.PATH, JOBS: JSON.stringify(jobs), ...env },
  });
  const result = JSON.parse(readFileSync(out, 'utf8'));
  assert.ok(stdout.includes(result.line));
  return result;
}

// Keep the three failing report formats that previously allowed a different
// failure through. Exercise the whole counter, including the final job state.
function compare(baseline, ...plants) {
  const countRun = log => run([{ name: 'reported tests', conclusion: 'failure', log }], { FULL_CI: 'false' }, baseline);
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

      at TestContext.<anonymous> (file:///checkout/scripts/probe-antigravity-metadata.test.mjs:121:10)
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
  compare(original, changed);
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
  assert.equal(run([suite, check]).state, 'success');
  assert.equal(run([suite, { ...check, steps: [1] }]).state, 'failure');
  assert.equal(run([suite, { ...check, labels: ['linux'] }]).state, 'failure');
  assert.equal(run([{ ...check, name: native, conclusion: 'skipped' }]).state, 'pending');
});

test('a skipped counterpart cannot clear a by-design failure in a full or partial file', () => {
  const file = 'src/companion.fork.integration.test.ts';
  const countWith = log => run([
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
  const result = run([{ name: native, conclusion: 'failure', log }], {}, red, undefined, true);
  assert.equal(result.own.length, 1);
  assert.equal(result.standing, 0);
});

test('a skipped required suite is a validator failure, not a redundant summary', () => {
  const log = "AssertionError [ERR_ASSERTION]: general_tests\n  actual: 'skipped',\n  expected: 'success',\n";
  const result = run([{ name: native, conclusion: 'success', log: green },
    { name: 'general_tests', conclusion: 'skipped' }, { name: 'suite / verify', conclusion: 'failure', log }]);
  assert.equal(result.state, 'failure');
  assert.match(result.own[0].title, /verify/);
});

test('same Node title and filename in two directories cannot share a standing row', () => {
  const log = `test at a/demo.test.mjs:2:1
✖ same name (1.2ms)
  AssertionError [ERR_ASSERTION]: Expected values to be strictly equal:
  1 !== 2
      at TestContext.<anonymous> (file:///checkout/a/demo.test.mjs:4:5)
`;
  const other = log.replaceAll('a/demo', 'b/demo');
  compare(log, other);
  const both = run([{ name: 'both', conclusion: 'failure', log: log + other }], { FULL_CI: 'false' }, log);
  assert.equal(both.state, 'failure');
  assert.equal(both.standing, 1);
  assert.deepEqual(both.own.map(entry => entry.file), ['b/demo.test.mjs']);
});

// Exercise the signer's reader entry point, not the CLI (which has no verified pull request context).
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
    skip(5, name('canary_dry_run')), { ...gate, id: 6, name: native, log: green }];
  const ids = (jobs, context = pr) => judge({ jobs, known, pr: context }).verifiedSkippedJobIds;
  assert.deepEqual(ids(jobs), [3, 4, 5]);
  assert.deepEqual(ids([...jobs, skip(7, 'Build'), skip(8, 'General tests (server (1/8))'),
    skip(9, 'e2e shard (5/16)'), skip(10, 'renamed Count of own reds')]), [3, 4, 5]);
  assert.deepEqual(ids(jobs, null), []);
  assert.deepEqual(ids(jobs, { ...pr, head: pr.base }), []);
  assert.deepEqual(ids(jobs, { ...pr, files: ['.github/workflows/fix-line-ci.yml'] }), []);
  assert.deepEqual(ids([{ ...gate, logError: 'cut off' }, ...jobs.slice(1)]), []);
  assert.deepEqual(ids([gate, { ...release, log: checkout }, ...jobs.slice(2)]), [3, 4]);
  assert.deepEqual(ids([gate, { ...release, log: release.log.replaceAll('cccccccc', 'dddddddd') }, ...jobs.slice(2)]), [3, 4]);
  assert.deepEqual(ids([...jobs, skip(3, 'other'), skip(11, name('count_own_reds'))]), [5]);
  for (const change of [{ status: 'queued' }, { conclusion: 'cancelled' }, { steps: [{ name: 'Set up job' }] }]) {
    assert.deepEqual(ids(jobs.map(j => j.conclusion === 'skipped' ? { ...j, ...change } : j)), []);
  }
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
  assert.notEqual(run([{ name: native, conclusion: 'success', log }]).state, 'success');
});

test('no journeys are required when the full suite was not due', () => {
  assert.equal(run([{ name: job, conclusion: 'skipped' }], { FULL_CI: 'false' }).state, 'success');
  assert.equal(run([{ name: 'Is a run due', conclusion: 'success' }, { name: 'suite', conclusion: 'skipped' }]).state, 'success');
});
