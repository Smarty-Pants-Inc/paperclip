import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const script = fileURLToPath(new URL('./line-reds.mjs', import.meta.url));
const hoursAgo = (hours) => new Date(Date.now() - hours * 3_600_000).toISOString();

/** `edit` changes more in a landing. A real repository with one older commit and three landings; and the third splits split.test.ts. */
function line(edit = () => {}) {
  const root = mkdtempSync(join(tmpdir(), 'line-reds-'));
  const git = (...args) => execFileSync('git', ['-C', root, ...args], { encoding: 'utf8',
    env: { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.test', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.test' } }).trim();
  git('init', '-q');
  mkdirSync(join(root, 'pkg/src'), { recursive: true });
  writeFileSync(join(root, 'pkg/package.json'), '{"name":"@example/pkg"}');
  for (const name of ['known', 'broken', 'chance', 'split', 'late']) writeFileSync(join(root, `pkg/src/${name}.test.ts`), '');
  const shas = ['start', 'One (#11)', 'Two (#12)', 'Three (#13)'].map((subject, index) => {
    if (index === 1) writeFileSync(join(root, 'pkg/src/chance.test.ts'), 'one more case');
    if (index === 3) {
      rmSync(join(root, 'pkg/src/split.test.ts'));
      for (const part of [1, 2]) writeFileSync(join(root, `pkg/src/split.part-${part}.test.ts`), '');
    }
    edit(index, (name, text) => writeFileSync(join(root, `pkg/src/${name}.test.ts`), text), git);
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
const lane = (reds) => stamp(` RUN  v5.0.3 /home/runner/work/project/project/empty\n\nNo test files found, exiting with code 0\n RUN  v5.0.3 /home/runner/work/project/project\n \u2713 @example/pkg src/other.test.ts (3 tests) 5ms\n${['known', 'broken', 'chance', 'late'].map((name) => ` \u276f @example/pkg src/${name}.test.ts (2 tests | 1 failed) 5ms`).join('\n')}\n${reds.map(([name, error, source, more]) => failure(`@example/pkg src/${name}.test.ts > ${more?.title ?? 'works'}`, error, source, more)).join('')}\n Test Files  1 failed (4)\n##[error]Process completed with exit code 1.`);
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

/** The workflow's own run: one machine for the repeat, then two for each commit from the older run's to the newest. */
const watched = (again, ...commits) => {
  const logs = commits.flatMap((entry) => (Array.isArray(entry[0]?.[0]) ? entry : [entry, entry]));
  return {
    'actions/runs/9/jobs': { jobs: [job(90, 'again 0', 'success'), ...logs.map((_, id) => job(91 + id, `alone ${id}`, 'success'))] },
    'actions/jobs/90/logs': alone(again),
    ...Object.fromEntries(logs.map((files, id) => [`actions/jobs/${91 + id}/logs`, alone(files)])),
  };
};

function step(root, { bin }, name, ...args) {
  writeFileSync(join(bin, 'known.json'), JSON.stringify(known));
  const done = spawnSync(process.execPath, [script, name, '--repo', 'example/project', '--root', root, '--known', join(bin, 'known.json'), '--state', join(bin, 'state.json'), '--report', join(bin, 'report.json'), ...args],
    { encoding: 'utf8', env: { ...process.env, PATH: bin + delimiter + process.env.PATH, GITHUB_OUTPUT: '', GITHUB_STEP_SUMMARY: '' } });
  return { ...done, read: (file) => JSON.parse(readFileSync(join(bin, file), 'utf8')) };
}

const OLD = ['known', 'expected 1 to be 2', 'expect(first()).toBe(2)', { title: 'an old red' }];
const BROKEN = ['broken', 'expected [] to deeply equal [ 1 ]', 'expect(rows).toEqual([1])'];
const CHANCE = ['chance', 'expected false to be true', 'expect(done).toBe(true)'];
const LATE = ['late', 'expected null to be 4', 'expect(added).toBe(4)'];

/** `comments` stand on the pull requests already. One new red from the older full run to the newest, with what its file says alone on each commit. */
function play({ edit, old = [OLD], now, again = now, commits, comments = {}, change = () => ({}) }) {
  const { root, shas } = line(edit);
  const hub = github({
    [runs]: { workflow_runs: [run(2, shas[3], 1), run(1, shas[0], 5)] },
    'actions/runs/2': run(2, shas[3], 1),
    'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)')] },
    'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)')] },
    'actions/jobs/20/logs': lane(now),
    'actions/jobs/10/logs': lane(old),
    ...watched(again, ...commits),
    'actions/artifacts?name=line-reds': { artifacts: [] },
    ...change(),
    ...Object.fromEntries(shas.map((sha) => [`commits/${sha}/pulls`, []])),
    ...Object.fromEntries([11, 12, 13].map((pull) => [`issues/${pull}/comments`, comments[pull] ?? []])),
  });
  assert.equal(step(root, hub, 'compare', '--run', '2').status, 0);
  const narrowed = step(root, hub, 'narrow', '--watch', '9');
  assert.equal(narrowed.status, 0, narrowed.stderr);
  const told = step(root, hub, 'tell', '--watch', '9');
  const { open } = told.read('report.json');
  return { status: told.status, text: told.stdout, posted: hub.posted(), open, state: narrowed.read('state.json') };
}

const GREEN = [['broken']];
const named = (title, name = 'broken') => [name, ...BROKEN.slice(1), { title }];

test('the one clear case: green twice before the landing, red twice with the same error since', () => {
  const { status, posted, open, state } = play({ now: [OLD, BROKEN], commits: [GREEN, GREEN, [BROKEN], [BROKEN]] });
  assert.deepEqual([status, open, posted.map(({ path }) => path)], [0, [], ['issues/12/comments']]);
  assert.match(posted[0].body, /^<!-- line-reds:2 -->\n/);
  assert.match(posted[0].body, /broken\.test\.ts > works[\s\S]*green \(2x\), \w+ green \(2x\), \w+ red \(2x\), \w+ red \(2x\)/);
  assert.equal(state.alone.length, 8);
});

const CLEAR = { now: [BROKEN], commits: [GREEN, GREEN, [BROKEN], [BROKEN]] };
/** The third of the eight machines after the repeat: its second look at the first landing's commit has no end. */
const stopped = (conclusion) => {
  const jobs = watched([BROKEN], ...CLEAR.commits)['actions/runs/9/jobs'].jobs.map((entry) => (entry.id === 93 ? { ...entry, conclusion } : entry));
  return { 'actions/runs/9/jobs': { jobs }, 'actions/jobs/93/logs': alone(GREEN).split('\n').filter((row) => !/Test Files|Tests /.test(row)).join('\n') };
};

/** Each of these has to stand in the open list, with a link and the landings in between, and nobody may be named. */
const OPEN = {
  'red every other time': { now: [BROKEN], commits: [GREEN, GREEN, [BROKEN], [[BROKEN], GREEN]] },
  'red, green and red again between the landings': { now: [BROKEN], commits: [GREEN, [BROKEN], GREEN, [BROKEN]] },
  'red on the older commit, too': { now: [BROKEN], commits: [[BROKEN], [BROKEN], [BROKEN], [BROKEN]] },
  'one run on the commit before': { now: [BROKEN], commits: [GREEN, [GREEN, []], [BROKEN], [BROKEN]] },
  'one run on a later commit': { now: [BROKEN], commits: [GREEN, [BROKEN], [[BROKEN], []], [BROKEN]] },
  'another error alone than in the full run': { now: [BROKEN], again: [['broken', 'no connection', 'await setUp()']], commits: [] },
  'green beside an unrelated error before': { now: [BROKEN], commits: [[GREEN, [['broken', 'no connection', 'await setUp()']]], [BROKEN], [BROKEN], [BROKEN]] },
  'skipped alone': { now: [BROKEN], again: [['broken', '', '', { skipped: true }]], commits: [] },
  'skipped before, while one with nearly the same name passed': { now: [BROKEN], commits: [[['broken', '', '', { only: 'works (5ms)', skippedToo: 'works' }]], [BROKEN], [BROKEN], [BROKEN]] },
  'red before with another error': { old: [['broken', 'expected 1 to be 2', 'expect(first()).toBe(2)']], now: [BROKEN], commits: [GREEN, [BROKEN], [BROKEN], [BROKEN]] },
  'red before in another file': { old: [['known', ...BROKEN.slice(1)]], now: [BROKEN], commits: [GREEN, [BROKEN], [BROKEN], [BROKEN]] },
  'a new case in an old file': { now: [named('a new one')], commits: [GREEN, GREEN, [named('a new one')], [named('a new one')]] },
  'renamed while a neighbour with the same error was mended': { old: [BROKEN], now: [named('works well')], commits: [[BROKEN], [BROKEN], [named('works well')], [named('works well')]] },
  // The file is there from the second landing on. The first two commits get no machine.
  'its file moved': { edit: (index, write, git) => { if (index === 0) write('here', 'a case\n'.repeat(20)); if (index === 2) git('mv', 'pkg/src/here.test.ts', 'pkg/src/there.test.ts'); }, now: [named('works', 'there')], commits: [[named('works', 'there')], [named('works', 'there')]] },
  'its file was split after it broke': { now: [named('works', 'split.part-2')], commits: [[named('works', 'split.part-2')]] },
  'an older red lane with an empty log': { ...CLEAR, change: () => ({ 'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)'), job(11, 'server (1/2)')] }, 'actions/jobs/11/logs': '' }) },
  'an older red lane that ends in its install': { ...CLEAR, change: () => ({ 'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)'), job(11, 'server (1/2)')] }, 'actions/jobs/11/logs': stamp('##[group]Run pnpm install\nResolving packages') }) },
  'an older red lane with nothing but an error outside any test': { ...CLEAR, change: () => ({ 'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)'), job(11, 'server (1/2)')] }, 'actions/jobs/11/logs': stamp('⎯⎯⎯⎯ Unhandled Rejection ⎯⎯⎯⎯⎯\nError: socket closed\n Test Files  3 passed (3)\n     Errors  1 error') }) },
  'a newer lane without a log': { ...CLEAR, change: () => ({ 'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)'), job(21, 'server (2/2)')] } }) },
  'a newer lane whose log was cut off': { ...CLEAR, change: () => ({ 'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)'), job(21, 'server (2/2)')] }, 'actions/jobs/21/logs': lane([OLD]).replace(/^.*Test Files.*\n/m, '') }) },
  'an older lane without a log': { ...CLEAR, change: () => ({ 'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)'), job(11, 'server (1/2)')] } }) },
  'an older lane whose log was cut off': { ...CLEAR, change: () => ({ 'actions/jobs/10/logs': lane([OLD]).replace(/^.*Test Files.*\n/m, '') }) },
  'an older job that was red before its tests': { ...CLEAR, change: () => ({ 'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)'), job(11, 'server (1/2)')] }, 'actions/jobs/11/logs': stamp('##[group]Run pnpm install\n##[error]no space left') }) },
  'its file did not run in the older run': { ...CLEAR, change: () => ({ 'actions/jobs/10/logs': lane([OLD]).replace(/^.*broken\.test.*\n/m, '') }) },
  'a repeat that was stopped after its green': { ...CLEAR, change: () => stopped('cancelled') },
  'a repeat whose log was cut off after its green': { ...CLEAR, change: () => stopped('success') },
  'no result from the repeat': { now: [BROKEN], again: [], commits: [] },
};
for (const [what, given] of Object.entries(OPEN)) {
  test(`open, and nobody is named: ${what}`, () => {
    const { status, posted, open, text } = play(given);
    assert.deepEqual([status, posted, open.length], [1, [], 1]);
    assert.match(text, /^::error title=line-reds open::run=2 new reds without a landing=1$/m);
    assert.match(text, /Landings in between: \w+ One \(#11\), \w+ Two \(#12\), \w+ Three \(#13\)/);
    assert.match(text, /\[server \(1\/2\)\]\(https:\/\/example\.test\/job\/20\)/);
  });
}

test('reds that were all green when run again stay in the list, and call nobody', () => {
  const { status, posted, open, text } = play({ now: [BROKEN], again: GREEN, commits: [] });
  assert.deepEqual([status, posted, open.length], [0, [], 1]);
  assert.match(text, /red by chance: green when run again[^\n]*by chance in 1 full run: 2/);
  assert.doesNotMatch(text, /::error/);
});

test('a comment names 20 cases in full, and the others stay open', () => {
  const titles = Array.from({ length: 23 }, (_, index) => `case ${'x'.repeat(200)} ${String.fromCharCode(97 + index)}`);
  const [green, red] = [titles.map((only) => ['broken', '', '', { only }]), titles.map((title) => named(title))];
  const { status, posted, open } = play({ now: red, commits: [green, green, red, red] });
  assert.deepEqual([status, posted.length, open.length], [1, 1, 3]);
  const told = titles.filter((title) => posted[0].body.includes(`- pkg/src/broken.test.ts > ${title}\n`));
  assert.equal(told.length, 20);
  assert.ok(open.every((entry) => !told.some((title) => entry.name.endsWith(title))));
  assert.match(open[0].why, /one of 23 cases, and the comment on #12 names only 20/);
});

test('when the landings are too many to run each, all stay open', () => {
  const many = Array.from({ length: 25 }, (_, index) => named('works', `many${index}`));
  const { posted, open, state } = play({ edit: (index, write) => { if (index === 0) many.forEach(([name]) => write(name, '')); }, now: many, commits: [] });
  assert.deepEqual([posted, state.alone, open.length], [[], [], 25]);
  assert.match(open[0].why, /3 landings are too many/);
});

test('an old red that moved down or shows other values is not new', () => {
  const { status, open } = play({ old: [OLD, [...CHANCE, { got: 'one' }]], now: [[...OLD.slice(0, 3), { title: 'an old red', line: 9 }], [...CHANCE, { got: 'two' }]], again: [], commits: [] });
  assert.deepEqual([status, open], [0, []]);
});

test('a case is told once on a pull request, whichever full run finds it', () => {
  const given = { now: [BROKEN, LATE], commits: [[['broken'], ['late']], [['broken'], ['late']], [BROKEN, LATE], [BROKEN, LATE]] };
  const [{ body }] = play(given).posted;
  const said = (login, text) => ({ 12: [{ user: { login }, body: text, html_url: 'https://example.test/before' }] });
  const ours = 'github-actions[bot]';
  const other = body.replace(':2 -->', ':7 -->');
  const withoutLate = (text) => text.replace(/- pkg\/src\/late[\s\S]*?(?=\n\n)/, '');
  assert.equal(play({ ...given, comments: said('stranger', other) }).posted.length, 1);
  const before = play({ ...given, comments: said(ours, other) });
  assert.deepEqual([before.status, before.posted], [0, []]);
  const [rest] = play({ ...given, comments: said(ours, withoutLate(other)) }).posted;
  assert.match(rest.body, /late\.test/);
  assert.doesNotMatch(rest.body, /broken\.test/);
  // The same full run looked at twice: a second comment would wake nobody, so the case stays open.
  const again = play({ ...given, comments: said(ours, withoutLate(body)) });
  assert.deepEqual([again.status, again.posted, again.open.map((red) => red.file)], [1, [], ['pkg/src/late.test.ts']]);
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
