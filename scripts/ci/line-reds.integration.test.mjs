import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const script = fileURLToPath(new URL('./line-reds.mjs', import.meta.url));
const hoursAgo = (hours) => new Date(Date.now() - hours * 3_600_000).toISOString();

/** A real repository with one older commit and three landings. `more` are further test files. */
function line(more = []) {
  const root = mkdtempSync(join(tmpdir(), 'line-reds-'));
  const git = (...args) => execFileSync('git', ['-C', root, ...args], { encoding: 'utf8',
    env: { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.test', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.test' } }).trim();
  git('init', '-q');
  mkdirSync(join(root, 'pkg/src'), { recursive: true });
  writeFileSync(join(root, 'pkg/package.json'), '{"name":"@example/pkg"}');
  for (const name of ['known', 'broken', 'chance', ...more]) writeFileSync(join(root, `pkg/src/${name}.test.ts`), '');
  const shas = ['start', 'One (#11)', 'Two (#12)', 'Three (#13)'].map((subject, index) => {
    writeFileSync(join(root, 'step'), String(index));
    git('add', '-A');
    git('commit', '-qm', subject);
    return git('rev-parse', 'HEAD');
  });
  git('update-ref', 'refs/remotes/origin/future-line', 'HEAD');
  return { root, shas };
}

const failure = (title, error, source, { line = 5, got = 'x' } = {}) => `\n FAIL  ${title}\nAssertionError: ${error}\n\n- Expected\n+ Received\n\n- wanted\n+ ${got}\n\n ❯ ${title.split(' > ')[0]}:${line}:3\n      ${line}|   ${source}\n       |   ^\n`;
const stamp = (text) => text.split('\n').map((row) => `2027-01-01T00:00:00.0000000Z ${row}`).join('\n');
/** A lane of the full run: it names the package before the file. */
const lane = (reds) => stamp(` RUN  v5.0.3 /home/runner/work/project/project/empty\n\nNo test files found, exiting with code 0\n RUN  v5.0.3 /home/runner/work/project/project\n \u2713 @example/pkg src/other.test.ts (3 tests) 5ms\n${['known', 'broken', 'chance'].map((name) => ` \u276f @example/pkg src/${name}.test.ts (2 tests | 1 failed) 5ms`).join('\n')}\n${reds.map(([name, error, source, more]) => failure(more?.whole ? `@example/pkg src/${name}.test.ts [ src/${name}.test.ts ]` : `@example/pkg src/${name}.test.ts > ${more?.title ?? 'works'}`, error, source, more)).join('')}\n Test Files  1 failed (4)\n##[error]Process completed with exit code 1.`);
/** The same file alone, as selected-vitest.py prints it. */
const alone = (files) => files.map(([name, error, source, more]) => stamp([`Running node /home/runner/work/project/project/source/scripts/ci/run-selected-vitest.mjs --reporter=verbose /home/runner/work/project/project/source/pkg/src/${name}.test.ts`,
  ' RUN  v5.0.3 /home/runner/work/project/project/source/pkg', error ? failure(`src/${name}.test.ts > ${more?.title ?? 'works'}`, error, source, more) : more?.skipped ? ` \u2193 src/${name}.test.ts > works` : ` \u2713 src/${name}.test.ts > ${more?.only ?? 'works'} 12ms`, ...(more?.skippedToo ? [` \u2193 src/${name}.test.ts > ${more.skippedToo}`] : []), ' Test Files  1 passed (1)', '      Tests  1 passed (1)'].join('\n').split('\n').map((row) => `| ${row}`).join('\n'))).join('\n');

/** Only GitHub stands in: `gh` answers from a table, and keeps what is posted. */
function github(answers) {
  const bin = mkdtempSync(join(tmpdir(), 'line-reds-gh-'));
  writeFileSync(join(bin, 'answers.json'), JSON.stringify(answers));
  writeFileSync(join(bin, 'gh'), `#!/usr/bin/env node
const fs = require('node:fs');
const args = process.argv.slice(2);
const path = args.find((arg) => arg.startsWith('repos/')).replace('repos/example/project/', '');
if (args.includes('POST')) {
  fs.appendFileSync(${JSON.stringify(join(bin, 'posted'))}, JSON.stringify({ path, body: args.at(-1).replace('body=', '') }) + '\\n');
  console.log(JSON.stringify({ html_url: 'https://example.test/' + path }));
} else {
  const answer = JSON.parse(fs.readFileSync(${JSON.stringify(join(bin, 'answers.json'))}))[path.replace(/[?&]per_page=.*/, '')];
  if (answer === undefined) { console.error('gh: Not Found (HTTP 404) ' + path); process.exit(1); }
  process.stdout.write(typeof answer === 'string' ? answer : JSON.stringify(answer));
}
`, { mode: 0o755 });
  const answer = (path, value) => writeFileSync(join(bin, 'answers.json'), JSON.stringify(Object.assign(answers, { [path]: value })));
  return { bin, answer, posted: () => { try { return readFileSync(join(bin, 'posted'), 'utf8').trim().split('\n').map((row) => JSON.parse(row)); } catch { return []; } } };
}

const runs = 'actions/workflows/fix-line-ci.yml/runs?branch=future-line&event=push&status=completed';
const run = (id, sha, ended, conclusion = 'failure') => ({ status: 'completed', path: '.github/workflows/fix-line-ci.yml', event: 'push', head_branch: 'future-line', repository: { full_name: 'example/project' }, head_repository: { full_name: 'example/project' }, id, head_sha: sha, conclusion, created_at: hoursAgo(ended + 1), updated_at: hoursAgo(ended) });
const job = (id, name, conclusion = 'failure') => ({ id, name, conclusion, html_url: `https://example.test/job/${id}`, labels: ['ubuntu-latest'], steps: [{}] });
const known = { summaryJobs: [], intermittent: [], byDesign: [] };

/** The workflow's own run: one machine for the repeat. */
const watched = (again, conclusion = 'success') => ({ 'actions/runs/9/jobs': { jobs: [job(90, 'again 0', conclusion)] }, 'actions/jobs/90/logs': alone(again) });

function step(root, { bin }, name, ...args) {
  writeFileSync(join(bin, 'known.json'), JSON.stringify(known));
  const done = spawnSync(process.execPath, [script, name, '--repo', 'example/project', '--root', root, '--known', join(bin, 'known.json'), '--state', join(bin, 'state.json'), '--report', join(bin, 'report.json'), ...args],
    { encoding: 'utf8', env: { ...process.env, PATH: bin + delimiter + process.env.PATH, GITHUB_OUTPUT: '', GITHUB_STEP_SUMMARY: '' } });
  return { ...done, read: (file) => JSON.parse(readFileSync(join(bin, file), 'utf8')) };
}

const OLD = ['known', 'expected 1 to be 2', 'expect(first()).toBe(2)', { title: 'an old red' }];
const BROKEN = ['broken', 'expected [] to deeply equal [ 1 ]', 'expect(rows).toEqual([1])'];
const CHANCE = ['chance', 'expected false to be true', 'expect(done).toBe(true)'];
const GREEN = [['broken']];
const named = (title, name = 'broken') => [name, ...BROKEN.slice(1), { title }];

/** What a full run shows that is new against the older one, and what its files say when they run again. */
function play({ more, old = [OLD], now, again = now, change = () => ({}) }) {
  const { root, shas } = line(more);
  const hub = github({
    [runs]: { workflow_runs: [run(2, shas[3], 1), run(1, shas[0], 5)] },
    'actions/runs/2': run(2, shas[3], 1),
    'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)')] },
    'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)')] },
    'actions/jobs/20/logs': lane(now),
    'actions/jobs/10/logs': lane(old),
    ...watched(again),
    'actions/artifacts?name=line-reds': { artifacts: [] },
    ...change(),
  });
  const compared = step(root, hub, 'compare', '--run', '2');
  assert.equal(compared.status, 0, compared.stderr);
  const told = step(root, hub, 'tell', '--watch', '9');
  assert.deepEqual(hub.posted(), []);
  return { status: told.status, text: told.stdout, open: told.read('report.json').open, state: compared.read('state.json') };
}

const twoLanes = (id, log) => () => ({ [`actions/runs/${id}/jobs`]: { jobs: [job(id * 10, 'server (1/2)'), job(id * 10 + 1, 'server (2/2)')] }, ...(log === undefined ? {} : { [`actions/jobs/${id * 10 + 1}/logs`]: log }) });
const stopped = alone(GREEN).split('\n').filter((row) => !/Test Files|Tests /.test(row)).join('\n');

const SUITE = named('a suite');
const failedSuite = lane([SUITE]).replace(/^(\S+ )(?= FAIL)/m, '$1⎯⎯⎯⎯ Failed Suites 1 ⎯⎯⎯⎯\n$1');
/** The same suite, and then a test of the same title with the same error. */
const suiteAndCase = failedSuite.replace(/^(\S+ )(?= Test Files +1 failed)/m, `$1⎯⎯⎯⎯ Failed Tests 1 ⎯⎯⎯⎯\n${stamp(failure('@example/pkg src/broken.test.ts > a suite', ...BROKEN.slice(1)))}\n$1`);
/** The file again: a test with the suite's title is green, and the suite's own case is skipped. */
const besideSuite = [['broken', '', '', { only: 'a suite', skippedToo: 'a suite > waits for a reply' }]];

/** Each of these is one new red that somebody has to look at: it stands in the list, and the step is red. */
const LISTED = {
  'red again with the same error': { given: { now: [OLD, BROKEN] }, why: /commit: red$/ },
  'another error than in the full run': { given: { now: [BROKEN], again: [['broken', 'no connection', 'await setUp()']] }, why: /another error$/ },
  'skipped when it runs again': { given: { now: [BROKEN], again: [['broken', '', '', { skipped: true }]] }, why: /skipped$/ },
  'skipped, while one with nearly the same name passes': { given: { now: [BROKEN], again: [['broken', '', '', { only: 'works (5ms)', skippedToo: 'works' }]] }, why: /no result$/ },
  'no result from the repeat': { given: { now: [BROKEN], again: [] }, why: /no result$/ },
  'a repeat that was stopped after its green': { given: { now: [BROKEN], change: () => watched(GREEN, 'cancelled') }, why: /no result$/ },
  'a repeat whose log was cut off after its green': { given: { now: [BROKEN], change: () => ({ 'actions/jobs/90/logs': stopped }) }, why: /no result$/ },
  'red before with another error': { given: { old: [['broken', 'expected 1 to be 2', 'expect(first()).toBe(2)']], now: [BROKEN] }, why: /commit: red$/ },
  'a whole file that failed': { given: { now: [[...BROKEN, { whole: true }]], again: GREEN }, why: /no result; a whole file or suite failed, so its cases may not have run$/ },
  'a case of a file that failed as a whole before': { given: { old: [[...BROKEN, { whole: true }]], now: [BROKEN] }, why: /commit: red; its whole file or suite failed in the older run, so this case can be older$/ },
  'a suite that failed before its cases': { given: { now: [], change: () => ({ 'actions/jobs/20/logs': failedSuite }) }, why: /; a whole file or suite failed, so its cases may not have run$/ },
  'a case of a suite that failed before its cases in the older run': { given: { now: [named('a suite > works')], change: () => ({ 'actions/jobs/10/logs': failedSuite }) }, why: /commit: red; its whole file or suite failed in the older run, so this case can be older$/ },
  'a suite that failed, where a test of the same title was red before': { given: { old: [SUITE], now: [], change: () => ({ 'actions/jobs/20/logs': failedSuite }) }, why: /no result; a whole file or suite failed/ },
  'a test, where a suite of the same title failed before': { given: { now: [SUITE], change: () => ({ 'actions/jobs/10/logs': failedSuite }) }, why: /commit: red; its whole file or suite failed in the older run/ },
  'a suite that failed beside a red test of the same title': { given: { old: [SUITE], now: [], change: () => ({ 'actions/jobs/20/logs': suiteAndCase }) }, why: /no result; a whole file or suite failed/ },
  'a suite, where only a test of the same title is green in the repeat': { given: { now: [], again: besideSuite, change: () => ({ 'actions/jobs/20/logs': failedSuite }) }, why: /no result; a whole file or suite failed/ },
  'a suite that fails again with the same error': { given: { now: [], change: () => ({ 'actions/jobs/20/logs': failedSuite, ...watched([SUITE]), 'actions/jobs/90/logs': alone([SUITE]).replace(/^(\S+ \| )(?= FAIL)/m, '$1⎯⎯⎯⎯ Failed Suites 1 ⎯⎯⎯⎯\n$1') }) }, why: /commit: red; a whole file or suite failed/ },
  'a test, where only a suite of the same title fails in the repeat': { given: { now: [SUITE], change: () => ({ 'actions/jobs/90/logs': alone([SUITE]).replace(/^(\S+ \| )(?= FAIL)/m, '$1⎯⎯⎯⎯ Failed Suites 1 ⎯⎯⎯⎯\n$1') }) }, why: /commit: no result$/ },
  'its file did not run in the older run': { given: { now: [BROKEN], change: () => ({ 'actions/jobs/10/logs': lane([OLD]).replace(/^.*broken\.test.*\n/m, '') }) }, why: /commit: red; this file did not run in the older run$/ },
  'an error outside any test': { given: { now: [OLD], change: twoLanes(2, stamp('⎯⎯⎯⎯ Unhandled Rejection ⎯⎯⎯⎯⎯\nError: socket closed\n Test Files  3 passed (3)\n     Errors  1 error')) }, why: /^not run again: it can't run alone here$/, lane: '2/2' },
};
for (const [what, { given, why, lane: shard = '1/2' }] of Object.entries(LISTED)) {
  test(`a new red stands in the list: ${what}`, () => {
    const { status, open, text } = play(given);
    assert.deepEqual([status, open.length], [1, 1]);
    assert.match(open[0].why, why);
    assert.ok(text.includes(`- ${open[0].name}\n  - \`${open[0].error}\``), text);
    assert.match(text, /^::error title=line-reds open::run=2 new reds=1$/m);
    assert.match(text, /Landings in between: \w+ One \(#11\), \w+ Two \(#12\), \w+ Three \(#13\)/);
    assert.ok(text.includes(`[server (${shard})](https://example.test/job/2${shard === '1/2' ? 0 : 1})`), text);
  });
}

test('reds that were all green when run again stay in the list, and call nobody', () => {
  const { status, open, text } = play({ now: [BROKEN], again: GREEN });
  assert.deepEqual([status, open.length], [0, 1]);
  assert.match(text, /red by chance: green when run again[^\n]*by chance in 1 full run: 2/);
  assert.doesNotMatch(text, /::error/);
});

test('a suite that failed in both full runs is not new', () => {
  const { status, open } = play({ now: [], change: () => ({ 'actions/jobs/10/logs': failedSuite, 'actions/jobs/20/logs': failedSuite }) });
  assert.deepEqual([status, open], [0, []]);
});

test('one that is red again is not hidden by one that was green', () => {
  const { status, open, text } = play({ now: [BROKEN, CHANCE], again: [BROKEN, ['chance']] });
  assert.deepEqual([status, open.map((red) => red.chance).sort()], [1, [false, true]]);
  assert.match(text, /new reds=1$/m);
});

test('with more new reds than can run again, every one still stands in the list', () => {
  const many = Array.from({ length: 65 }, (_, index) => named('works', `many${index}`));
  const { status, open, state } = play({ more: many.map(([name]) => name), now: many });
  assert.deepEqual([status, open.length, state.again.flatMap(({ files }) => files).length], [1, 65, 60]);
  assert.equal(open.filter((red) => /^not run again: more than 60 files have new reds/.test(red.why)).length, 5);
});

test('an old red that moved down or shows other values is not new', () => {
  const { status, open } = play({ old: [OLD, [...CHANCE, { got: 'one' }]], now: [[...OLD.slice(0, 3), { title: 'an old red', line: 9 }], [...CHANCE, { got: 'two' }]], again: [] });
  assert.deepEqual([status, open], [0, []]);
});

test('a lane whose log is missing, empty or cut off in either full run makes the step red', () => {
  const cut = lane([OLD]).replace(/^.*Test Files.*\n/m, '');
  for (const id of [1, 2]) for (const [log, shown] of [[undefined, 'no log'], ['', 'red, but its log shows no result'], [stamp('##[group]Run pnpm install\nResolving packages'), 'red, but its log shows no result'], [cut, 'not read to its end']]) {
    const { status, text } = play({ now: [OLD], change: twoLanes(id, log) });
    assert.equal(status, 1, `${id} ${shown}`);
    assert.ok(text.includes(`- ${id === 1 ? 'in the older run: ' : ''}server (2/2): ${shown}`), text);
  }
});

test('a lane that was lost in either full run makes the step red', () => {
  for (const [lost, end] of [['1', 'cancelled'], ['2', 'cancelled'], ['1', 'failure'], ['2', 'failure']]) {
    const { root, shas } = line();
    const lanes = (id) => ({ jobs: [job(Number(`${id}0`), 'server (1/2)'), ...(id === lost ? [job(99, 'server (2/2)', end)] : [])] });
    const hub = github({
      [runs]: { workflow_runs: [run(2, shas[3], 1), run(1, shas[0], 5)] },
      'actions/runs/2': run(2, shas[3], 1),
      'actions/runs/2/jobs': lanes('2'),
      'actions/runs/1/jobs': lanes('1'),
      'actions/jobs/20/logs': lane([OLD]),
      'actions/jobs/10/logs': lane([OLD]),
      'actions/jobs/99/logs': '',
      'actions/runs/9/jobs': { jobs: [] },
      'actions/artifacts?name=line-reds': { artifacts: [] },
    });
    assert.equal(step(root, hub, 'compare', '--run', '2').status, 0);
    const told = step(root, hub, 'tell', '--watch', '9');
    assert.equal(told.status, 1);
    assert.match(told.stdout, /server \(2\/2\): (?:cancelled|red, but its log shows no result)/);
  }
});

test('only full runs of the line are compared, each with one of an earlier landing', () => {
  const { root, shas } = line();
  const jobs = (id) => ({ [`actions/runs/${id}/jobs`]: { jobs: [job(id * 10, 'server (1/1)')] }, [`actions/jobs/${id * 10}/logs`]: lane([OLD]) });
  const good = run(2, shas[2], 3);
  const wrong = { path: '.github/workflows/other.yml', event: 'pull_request', head_branch: 'feature', head_repository: { full_name: 'stranger/project' }, head_sha: 'f'.repeat(40) };
  // Run 3 stands on a later landing and ended first.
  const all = { [runs]: { workflow_runs: [good, run(3, shas[3], 4), run(1, shas[0], 9)] }, ...jobs(1), ...jobs(2), ...jobs(3), 'actions/runs/1': run(1, shas[0], 9), 'actions/runs/2': good, 'actions/runs/3': run(3, shas[3], 4) };
  const hub = github(all);
  const compared = step(root, hub, 'compare', '--run', '2');
  assert.equal(compared.status, 0, compared.stderr);
  assert.equal(compared.read('state.json').before.id, 1);
  assert.notEqual(step(root, hub, 'compare', '--run', '2', '--before', '3').status, 0);
  for (const [field, value] of Object.entries(wrong)) {
    hub.answer('actions/runs/2', { ...good, [field]: value });
    assert.match(step(root, hub, 'compare', '--run', '2', '--before', '1').stderr, /is no full run of future-line/, field);
    hub.answer('actions/runs/2', good);
    hub.answer('actions/runs/1', { ...run(1, shas[0], 9), [field]: value });
    assert.match(step(root, hub, 'compare', '--run', '2', '--before', '1').stderr, /is no full run of future-line/, field);
    hub.answer('actions/runs/1', run(1, shas[0], 9));
  }
});

test('a line whose full runs are all cut off is red after six hours', () => {
  const { root, shas } = line();
  const hub = github({ [runs]: { workflow_runs: [run(3, shas[3], 0, 'cancelled'), run(1, shas[0], 7)] }, 'actions/runs/3': run(3, shas[3], 0, 'cancelled') });
  assert.equal(step(root, hub, 'compare', '--run', '3').status, 0);
  const told = step(root, hub, 'tell', '--watch', '9');
  assert.equal(told.status, 1);
  assert.match(told.stdout, /^::error title=line-reds stale::last=1 hours=7 landings since=3$/m);
  assert.match(told.stdout, /Too old\.\*\* Last full run that finished: \[1\].*7 h ago; 3 landings since/);
});
