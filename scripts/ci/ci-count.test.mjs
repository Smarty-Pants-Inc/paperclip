import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { describe, errorShape, judge, plain, readFailures } from './ci-count.mjs';

const stamp = '2026-12-23T04:08:50.1234567Z ';
const lines = (...rows) => rows.map((row) => stamp + row).join('\n');
const unit = (title, error) => lines(` FAIL   @paperclipai/server  src/a.test.ts > ${title}`, error, ' ❯ src/a.test.ts:3:1', '');
const STANDING = '@paperclipai/server src/a.test.ts > suite > stands';
const known = {
  line: 'b5648fc2ee952b2903ca01b225f298668331db5c', summaryJobs: ['verify'],
  standing: [{ title: STANDING, error: 'AssertionError: expected # to be #' }],
  intermittent: [{ file: 'a.test.ts', title: 'sometimes', error: 'Error: Test timed out in 30000ms.' }],
  byDesign: [{ file: 'a.test.ts', title: 'refused now', error: 'AssertionError: expected 403 to be 200', twin: 'server/src/twin.fork.test.ts > group > is saved for the other person' }],
  jobs: [{ job: '^Canary', errors: ['release registry answered'] }],
};
const red = (name, ...logs) => ({ name, conclusion: 'failure', log: logs.join('\n') });

test('reads the titles and errors of Vitest, Playwright and node --test, without colours, line numbers and durations', () => {
  const log = [unit('suite > one', '\u001b[31mAssertionError\u001b[39m: expected 1 to be 2'),
    lines(' FAIL   runner-e2e-support  source.test.ts [ source.test.ts ]', 'Error: Cannot find module'),
    lines('  1) [chromium] › tests/e2e/b.spec.ts:231:7 › Board › opens (uuid) ───────', '', '    Error: expect(locator).toBeVisible() failed'),
    lines('✖ pins the archives (4.72ms)', '  AssertionError [ERR_ASSERTION]: not equal', '✖ failing tests:')].join('\n');
  assert.deepEqual(readFailures(log), [
    { title: '@paperclipai/server src/a.test.ts > suite > one', error: 'AssertionError: expected 1 to be 2' },
    { title: 'runner-e2e-support source.test.ts [ source.test.ts ]', error: 'Error: Cannot find module' },
    { title: '[chromium] › tests/e2e/b.spec.ts › Board › opens (uuid)', error: 'Error: expect(locator).toBeVisible() failed' },
    { title: 'pins the archives', error: 'AssertionError [ERR_ASSERTION]: not equal' },
  ]);
  assert.equal(plain('a   b (retry #1) (12.3s)'), 'a b');
  assert.equal(errorShape('left 12 at /tmp/x-3f2a1b4c5d6e in 1.5 s'), 'left # at /tmp/x-# in # s');
});

test('a red of the line counts for nothing, and another error under the same title is reported', () => {
  const same = judge({ jobs: [red('server', unit('suite > stands', 'AssertionError: expected 3 to be 4'))], known });
  assert.deepEqual([same.state, same.standing, same.changed.length], ['success', 1, 0]);
  const other = judge({ jobs: [red('server', unit('suite > stands', 'Error: Cannot reach the database'))], known });
  assert.deepEqual([other.state, other.changed.length], ['success', 1]);
});

test('a new red is the change\'s own', () => {
  const verdict = judge({ jobs: [red('server', unit('suite > new', 'AssertionError: no'))], known });
  assert.equal(verdict.state, 'failure');
  assert.match(describe(verdict, 7, known.line), /^run 7 on tip b5648fc2: 1 to read: new$/);
});

test('a chance red passes only with its known error, and never in a test file that the change edits', () => {
  const jobs = [red('server', unit('suite > sometimes', 'Error: Test timed out in 45000ms.'))];
  assert.equal(judge({ jobs, known }).state, 'success');
  assert.equal(judge({ jobs, known, ownTests: ['server/src/a.test.ts'] }).own.length, 1);
  assert.equal(judge({ jobs: [red('server', unit('suite > sometimes', 'AssertionError: lost a message'))], known }).state, 'failure');
});

test('a red by design needs its error and its twin green in the same run', () => {
  const log = unit('suite > refused now', 'AssertionError: expected 403 to be 200');
  const twin = { name: 'other', conclusion: 'success', log: lines(' ✓  @paperclipai/server  src/twin.fork.test.ts (3 tests) 20ms') };
  assert.equal(judge({ jobs: [red('server', log), twin], known }).state, 'success');
  assert.equal(judge({ jobs: [red('server', log)], known }).state, 'failure');
  const twinRed = red('other', lines(' ❯  @paperclipai/server  src/twin.fork.test.ts (3 tests | 1 failed) 20ms',
    ' FAIL   @paperclipai/server  src/twin.fork.test.ts > group > is saved for the other person', 'AssertionError: lost'));
  assert.equal(judge({ jobs: [red('server', log), twinRed], known }).own.length, 2);
  const twinSkipped = { name: 'other', conclusion: 'success', log: lines(' ↓  @paperclipai/server  src/twin.fork.test.ts (3 tests | 3 skipped)') };
  assert.equal(judge({ jobs: [red('server', log), twinSkipped], known }).state, 'failure');
});

test('a job without a result gives no verdict, however green the rest is', () => {
  for (const job of [{ name: 'x', conclusion: 'cancelled' }, { name: 'x', conclusion: null }, { name: 'x', conclusion: 'timed_out' }, { name: 'x', conclusion: 'failure', log: '' }]) {
    assert.equal(judge({ jobs: [job, { name: 'ok', conclusion: 'success' }], known }).state, 'pending');
  }
});

test('a job that is red without a title passes only if every error in it is known', () => {
  const canary = (...errors) => red('Canary Dry Run', lines(...errors.map((error) => `##[error]${error}`), '##[error]Process completed with exit code 1.'));
  assert.equal(judge({ jobs: [canary('The release registry answered 404')], known }).state, 'success');
  assert.equal(judge({ jobs: [canary('The release registry answered 404', 'No space left')], known }).state, 'failure');
  assert.equal(judge({ jobs: [canary()], known }).state, 'failure');
  assert.equal(judge({ jobs: [red('Policy', lines('##[error]Do not commit pnpm-lock.yaml'))], known }).state, 'failure');
  assert.equal(judge({ jobs: [red('verify', lines('##[error]Process completed with exit code 1.'))], known }).state, 'success');
});

test('the change\'s own test files have to run, not only to be skipped', () => {
  const jobs = [{ name: 'server', conclusion: 'success', log: lines(' ✓  @paperclipai/server  src/ran.test.ts (1 test) 5ms') }];
  assert.equal(judge({ jobs, known, ownTests: ['server/src/ran.test.ts'] }).state, 'success');
  assert.deepEqual(judge({ jobs, known, ownTests: ['server/src/forgotten.test.ts'] }).notRun, ['server/src/forgotten.test.ts']);
  const skipped = [{ name: 'server', conclusion: 'success', log: lines(' ↓  @paperclipai/server  src/needs-runner.test.ts (4 tests | 4 skipped)', 'Selected src/needs-runner.test.ts') }];
  assert.deepEqual(judge({ jobs: skipped, known, ownTests: ['server/src/needs-runner.test.ts'] }).notRun, ['server/src/needs-runner.test.ts']);
});

test('every chance and by-design row of the list names its error, and the list is one line per title', () => {
  const list = JSON.parse(readFileSync(new URL('./known-reds.json', import.meta.url), 'utf8'));
  assert.match(list.line, /^[0-9a-f]{40}$/);
  for (const row of [...list.intermittent, ...list.byDesign]) assert.ok(row.title && row.file && row.error && row.seen, JSON.stringify(row));
  for (const row of list.byDesign) assert.ok(row.twin, JSON.stringify(row));
  assert.equal(new Set(list.standing.map((row) => plain(row.title))).size, list.standing.length);
});
