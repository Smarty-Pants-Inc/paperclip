import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const script = fileURLToPath(new URL('./line-reds.mjs', import.meta.url));
const hoursAgo = (hours) => new Date(Date.now() - hours * 3_600_000).toISOString();

/** `edit` changes more in a landing. A real repository with one older commit and three landings; late.test.ts comes with the second, and the third splits split.test.ts. */
function line(edit = () => {}) {
  const root = mkdtempSync(join(tmpdir(), 'line-reds-'));
  const git = (...args) => execFileSync('git', ['-C', root, ...args], { encoding: 'utf8',
    env: { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.test', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.test' } }).trim();
  git('init', '-q');
  mkdirSync(join(root, 'pkg/src'), { recursive: true });
  writeFileSync(join(root, 'pkg/package.json'), '{"name":"@example/pkg"}');
  for (const name of ['known', 'broken', 'chance', 'split']) writeFileSync(join(root, `pkg/src/${name}.test.ts`), '');
  const shas = ['start', 'One (#11)', 'Two (#12)', 'Three (#13)'].map((subject, index) => {
    if (index === 1) writeFileSync(join(root, 'pkg/src/chance.test.ts'), 'one more case');
    if (index === 2) writeFileSync(join(root, 'pkg/src/late.test.ts'), '');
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
const lane = (reds) => stamp(` RUN  v5.0.3 /home/runner/work/project/project\n \u2713 @example/pkg src/other.test.ts (3 tests) 5ms\n${['known', 'broken', 'chance'].map((name) => ` \u276f @example/pkg src/${name}.test.ts (2 tests | 1 failed) 5ms`).join('\n')}\n${reds.map(([name, error, source, more]) => failure(`@example/pkg src/${name}.test.ts > ${more?.title ?? 'works'}`, error, source, more)).join('')}\n##[error]Process completed with exit code 1.`);
/** The same file alone, as selected-vitest.py prints it. */
const alone = (files) => files.map(([name, error, source, more]) => stamp([`Running node /home/runner/work/project/project/source/scripts/ci/run-selected-vitest.mjs --reporter=verbose /home/runner/work/project/project/source/pkg/src/${name}.test.ts`,
  ' RUN  v5.0.3 /home/runner/work/project/project/source/pkg', error ? failure(`src/${name}.test.ts > ${more?.title ?? 'works'}`, error, source, more) : more?.skipped ? ` \u2193 src/${name}.test.ts > works` : ` \u2713 src/${name}.test.ts > ${more?.only ?? 'works'} 12ms`, ...(more?.skippedToo ? [` \u2193 src/${name}.test.ts > ${more.skippedToo}`] : []), '      Tests  1 passed (1)'].join('\n').split('\n').map((row) => `| ${row}`).join('\n'))).join('\n');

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
const run = (id, sha, ended, conclusion = 'failure') => ({ id, head_sha: sha, conclusion, created_at: hoursAgo(ended + 1), updated_at: hoursAgo(ended) });
const job = (id, name, conclusion = 'failure') => ({ id, name, conclusion, labels: ['ubuntu-latest'], steps: [{}] });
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

const OLD = ['known', 'expected 1 to be 2', 'expect(first()).toBe(2)'];
const OTHER = ['known', 'expected 7 to be 9', 'expect(second()).toBe(9)'];
const BROKEN = ['broken', 'expected [] to deeply equal [ 1 ]', 'expect(rows).toEqual([1])'];
const CHANCE = ['chance', 'expected false to be true', 'expect(done).toBe(true)'];
const LATE = ['late', 'expected null to be 4', 'expect(added).toBe(4)'];

test('each new red goes to the landing that brought it; a chance red is listed, and an old one is left alone', () => {
  const { root, shas } = line();
  const again = [OTHER, BROKEN, ['chance'], LATE];
  const hub = github({
    [runs]: { workflow_runs: [run(2, shas[3], 1), run(3, shas[3], 2, 'cancelled'), run(1, shas[0], 5)] },
    'actions/runs/2': run(2, shas[3], 1),
    // A check of another workflow stands among the jobs. It is no job of this run.
    'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)'), { id: 21, name: 'Vitest / other', conclusion: 'failure', labels: [], steps: [] }] },
    'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)')] },
    'actions/jobs/20/logs': lane([OLD, OTHER, BROKEN, CHANCE, LATE]),
    'actions/jobs/10/logs': lane([OLD]),
    ...watched(again, [OLD, ['broken']], [OTHER, ['broken']], [OTHER, BROKEN, LATE], again),
    'actions/artifacts?name=line-reds': { artifacts: [] },
    ...Object.fromEntries(shas.map((sha) => [`commits/${sha}/pulls`, []])),
    ...Object.fromEntries([11, 12].map((pull) => [`issues/${pull}/comments`, []])),
  });
  const compared = step(root, hub, 'compare', '--run', '2');
  assert.equal(compared.status, 0, compared.stderr);
  assert.deepEqual(compared.read('state.json').reds.map((red) => red.file).sort(), ['broken', 'chance', 'known', 'late'].map((name) => `pkg/src/${name}.test.ts`));
  const narrowed = step(root, hub, 'narrow', '--watch', '9');
  assert.equal(narrowed.status, 0, narrowed.stderr);
  assert.deepEqual(narrowed.read('state.json').alone.map((machine) => [machine.sha, machine.files.length]), [[shas[0], 2], [shas[1], 2], [shas[2], 3], [shas[3], 3]].flatMap((machine) => [machine, machine]));

  const told = step(root, hub, 'tell', '--watch', '9');
  assert.equal(told.status, 0, told.stdout + told.stderr);
  const posted = Object.fromEntries(hub.posted().map(({ path, body }) => [path, body]));
  assert.deepEqual(Object.keys(posted).sort(), ['issues/11/comments', 'issues/12/comments']);
  assert.match(posted['issues/11/comments'], /known\.test\.ts > works[\s\S]*expected 7 to be 9/);
  assert.match(posted['issues/12/comments'], /broken\.test\.ts > works/);
  assert.match(posted['issues/12/comments'], /late\.test\.ts > works[\s\S]*not there yet/);
  assert.doesNotMatch(Object.values(posted).join(), /chance\.test/);
  const report = told.read('report.json');
  assert.deepEqual(report.chance.map(({ file, runs: seen, count }) => [file, seen, count]), [['pkg/src/chance.test.ts', [2], 1]]);
  assert.match(told.stdout, /Last full run that finished: \[2\]/);

  // Another full run has told two of the three already. A stranger's comment of the same form counts for nothing.
  const said = (login, body) => ({ user: { login }, body, html_url: 'https://example.test/before' });
  hub.answer('issues/11/comments', [said('stranger', posted['issues/11/comments'])]);
  hub.answer('issues/12/comments', [said('github-actions[bot]', posted['issues/12/comments'].replace(/:2 -->/, ':7 -->').replace(/- pkg\/src\/late[\s\S]*?(?=\n\n)/, ''))]);
  assert.equal(step(root, hub, 'tell', '--watch', '9').status, 0);
  const more = hub.posted().slice(2);
  assert.deepEqual(more.map(({ path }) => path).sort(), ['issues/11/comments', 'issues/12/comments']);
  const second = more.find(({ path }) => path.includes('/12/')).body;
  assert.match(second, /late\.test\.ts > works/);
  assert.doesNotMatch(second, /broken\.test/);
  hub.answer('issues/11/comments', [said('github-actions[bot]', posted['issues/11/comments'].replace(/:2 -->/, ':7 -->'))]);
  hub.answer('issues/12/comments', [said('github-actions[bot]', posted['issues/12/comments'].replace(/:2 -->/, ':7 -->'))]);
  const third = step(root, hub, 'tell', '--watch', '9');
  assert.equal(third.status, 0, third.stderr);
  assert.equal(hub.posted().length, 4, 'nothing is said twice');
  assert.match(third.stdout, /told there before/);

  // A second look at the same full run finds a case that its comment doesn't name. That is no "told before".
  hub.answer('issues/12/comments', [said('github-actions[bot]', posted['issues/12/comments'].replace(/- pkg\/src\/late[\s\S]*?(?=\n\n)/, ''))]);
  const late = step(root, hub, 'tell', '--watch', '9');
  assert.equal(late.status, 1);
  assert.equal(hub.posted().length, 4);
  assert.deepEqual(late.read('report.json').open.map((red) => red.file), ['pkg/src/late.test.ts']);
  assert.deepEqual(late.read('report.json').told.flatMap((entry) => entry.reds.map((red) => red.file)).sort(), ['pkg/src/broken.test.ts', 'pkg/src/known.test.ts']);
  assert.doesNotMatch(told.stdout, /::error/);
});

test('what has no clear landing accuses nobody, and the step is red', () => {
  const { root, shas } = line();
  const hub = github({
    [runs]: { workflow_runs: [run(2, shas[3], 1), run(1, shas[0], 5)] },
    'actions/runs/2': run(2, shas[3], 1),
    'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)')] },
    'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)')] },
    'actions/jobs/20/logs': lane([BROKEN, CHANCE, ['known', 'expected 3 to be 4', 'expect(third()).toBe(4)']]),
    'actions/jobs/10/logs': lane([OLD]),
    ...watched([BROKEN, CHANCE, OTHER], [BROKEN, ['chance'], OLD], [BROKEN, CHANCE, OLD], [BROKEN, ['chance'], OLD], [BROKEN, CHANCE, OTHER]),
    'actions/artifacts?name=line-reds': { artifacts: [] },
  });
  assert.equal(step(root, hub, 'compare', '--run', '2').status, 0);
  assert.equal(step(root, hub, 'narrow', '--watch', '9').status, 0);
  const told = step(root, hub, 'tell', '--watch', '9');
  assert.equal(told.status, 1);
  assert.deepEqual(hub.posted(), []);
  assert.match(told.stdout, /^::error title=line-reds open::run=2 new reds without a landing=2$/m);
  assert.deepEqual(told.read('report.json').open.map((red) => [red.file, red.why]).sort(), [
    ['pkg/src/broken.test.ts', 'alone it is red on the commit of the older run, too'],
    ['pkg/src/known.test.ts', 'alone it fails with another error than in the full run'],
  ]);
});

test('a test that fails every other time accuses nobody, and neither does a single run', () => {
  const { root, shas } = line();
  const fine = [['broken'], ['chance']];
  const hub = github({
    [runs]: { workflow_runs: [run(2, shas[3], 1), run(1, shas[0], 5)] },
    'actions/runs/2': run(2, shas[3], 1),
    'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)')] },
    'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)')] },
    'actions/jobs/20/logs': lane([BROKEN, CHANCE]),
    'actions/jobs/10/logs': lane([OLD]),
    // One machine was lost on the second landing. The chance red looks like the third landing's until its second run there.
    ...watched([BROKEN, CHANCE], fine, fine, [[['chance']], []], [[BROKEN, CHANCE], [BROKEN, ['chance']]]),
    'actions/jobs/95/logs': alone(fine),
    'actions/artifacts?name=line-reds': { artifacts: [] },
  });
  assert.equal(step(root, hub, 'compare', '--run', '2').status, 0);
  assert.equal(step(root, hub, 'narrow', '--watch', '9').status, 0);
  const told = step(root, hub, 'tell', '--watch', '9');
  assert.equal(told.status, 1);
  assert.deepEqual(hub.posted(), []);
  const report = told.read('report.json');
  assert.deepEqual(report.chance.map((red) => red.file), ['pkg/src/chance.test.ts']);
  assert.deepEqual(report.open.map((red) => [red.file, red.why]), [['pkg/src/broken.test.ts', 'a commit has fewer than two results, and that is not enough to name a landing']]);
});

test('two runs are needed on every commit, and a case that is skipped alone names nobody', () => {
  const { root, shas } = line();
  const red = [BROKEN, ['chance', '', '', { skipped: true }]];
  const hub = github({
    [runs]: { workflow_runs: [run(2, shas[3], 1), run(1, shas[0], 5)] },
    'actions/runs/2': run(2, shas[3], 1),
    'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)')] },
    'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)')] },
    'actions/jobs/20/logs': lane([BROKEN, CHANCE]),
    'actions/jobs/10/logs': lane([OLD]),
    // Green before the first landing and red since; but on the second landing one of the two machines was lost.
    ...watched(red, [['broken']], [BROKEN], [[BROKEN], []], [BROKEN]),
    'actions/artifacts?name=line-reds': { artifacts: [] },
  });
  assert.equal(step(root, hub, 'compare', '--run', '2').status, 0);
  assert.equal(step(root, hub, 'narrow', '--watch', '9').status, 0);
  const told = step(root, hub, 'tell', '--watch', '9');
  assert.equal(told.status, 1);
  assert.deepEqual(hub.posted(), []);
  assert.deepEqual(told.read('report.json').open.map((entry) => [entry.file, entry.why]).sort(), [
    ['pkg/src/broken.test.ts', 'a commit has fewer than two results, and that is not enough to name a landing'],
    ['pkg/src/chance.test.ts', 'it is skipped when its file runs alone'],
  ]);
});

test('a lane that was lost in either full run makes the step red', () => {
  for (const lost of ['1', '2']) {
    const { root, shas } = line();
    const lanes = (id) => ({ jobs: [job(Number(`${id}0`), 'server (1/2)'), ...(id === lost ? [job(99, 'server (2/2)', 'cancelled')] : [])] });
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
    assert.match(told.stdout, /server \(2\/2\): cancelled/);
  }
});

test('an old red that only moved down, or shows other values each time, accuses nobody', () => {
  const { root, shas } = line();
  const moved = [...OLD, { line: 9 }];
  const varies = (got) => [...CHANCE, { got }];
  const hub = github({
    [runs]: { workflow_runs: [run(2, shas[3], 1), run(1, shas[0], 5)] },
    'actions/runs/2': run(2, shas[3], 1),
    'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)')] },
    'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)')] },
    'actions/jobs/20/logs': lane([moved, varies('two')]),
    'actions/jobs/10/logs': lane([OLD, varies('one')]),
    ...watched([varies('three')], ...[1, 2, 3, 4].map((id) => [[varies(`on ${id}`)], [varies(`again on ${id}`)]])),
    'actions/artifacts?name=line-reds': { artifacts: [] },
  });
  const compared = step(root, hub, 'compare', '--run', '2');
  assert.equal(compared.status, 0, compared.stderr);
  assert.ok(!compared.read('state.json').reds.some((red) => red.file.includes('known')));
  assert.equal(step(root, hub, 'narrow', '--watch', '9').status, 0);
  const told = step(root, hub, 'tell', '--watch', '9');
  assert.equal(told.status, 0, told.stdout + told.stderr);
  assert.deepEqual(hub.posted(), []);
});

test('a file that was split later, or a case that was added to an old file, still leads to the right landing', () => {
  const { root, shas } = line();
  const error = CHANCE.slice(1);
  const split = (name) => [name, ...BROKEN.slice(1)];
  const hub = github({
    [runs]: { workflow_runs: [run(2, shas[3], 1), run(1, shas[0], 5)] },
    'actions/runs/2': run(2, shas[3], 1),
    'actions/runs/2/jobs': { jobs: [job(20, 'server (1/2)')] },
    'actions/runs/1/jobs': { jobs: [job(10, 'server (2/2)')] },
    'actions/jobs/20/logs': lane([split('split.part-2'), ['chance', ...error]]),
    'actions/jobs/10/logs': lane([OLD]),
    ...watched([split('split.part-2'), ['chance', ...error]], [['split'], ['chance', '', '', { only: 'another case' }]], [['split'], ['chance', ...error]], [split('split'), ['chance', ...error]], [split('split.part-2'), ['chance', ...error]]),
    'actions/artifacts?name=line-reds': { artifacts: [] },
    ...Object.fromEntries(shas.map((sha) => [`commits/${sha}/pulls`, []])),
    ...Object.fromEntries([11, 12].map((pull) => [`issues/${pull}/comments`, []])),
  });
  assert.equal(step(root, hub, 'compare', '--run', '2').status, 0);
  const narrowed = step(root, hub, 'narrow', '--watch', '9');
  assert.deepEqual(narrowed.read('state.json').alone.map((machine) => machine.files.some((file) => file.endsWith('/split.test.ts'))), [true, true, true, true, true, true, false, false]);
  const told = step(root, hub, 'tell', '--watch', '9');
  assert.equal(told.status, 0, told.stdout + told.stderr);
  const posted = Object.fromEntries(hub.posted().map(({ path, body }) => [path, body]));
  assert.deepEqual(Object.keys(posted).sort(), ['issues/11/comments', 'issues/12/comments']);
  assert.match(posted['issues/11/comments'], /chance\.test\.ts > works/);
  assert.match(posted['issues/12/comments'], /split\.test\.ts > works/);
});

/** One new red from the older full run to the newest, with what its file says alone on each commit. */
function play({ edit, old = [OLD], now, again = now, commits }) {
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
    ...Object.fromEntries(shas.map((sha) => [`commits/${sha}/pulls`, []])),
    ...Object.fromEntries([11, 12, 13].map((pull) => [`issues/${pull}/comments`, []])),
  });
  assert.equal(step(root, hub, 'compare', '--run', '2').status, 0);
  const narrowed = step(root, hub, 'narrow', '--watch', '9');
  assert.equal(narrowed.status, 0, narrowed.stderr);
  const told = step(root, hub, 'tell', '--watch', '9');
  const { open, varies } = told.read('report.json');
  return { status: told.status, posted: hub.posted().map(({ path }) => path), open: open.map((red) => red.why), varies: varies.map((red) => red.why), state: narrowed.read('state.json') };
}

test('a case that moves from one part of a file to another is followed to the landing that broke it', () => {
  const red = (part) => [`move.part-${part}`, ...BROKEN.slice(1)];
  const other = (part) => [`move.part-${part}`, '', '', { only: 'another case' }];
  const { posted, state } = play({
    edit: (index, write) => { if (index === 0 || index === 2) [1, 2].forEach((part) => write(`move.part-${part}`, (part === 1) === (index === 0) ? 'the case' : 'another case')); },
    now: [red(2)],
    commits: [[['move.part-1'], other(2)], [red(1), other(2)], [red(2)], [red(2)]],
  });
  assert.deepEqual(posted, ['issues/11/comments']);
  assert.deepEqual(state.alone.map((machine) => machine.files.length), [2, 2, 2, 2, 1, 1, 1, 1]);
});

test('a part that no machine read to its end leaves the case open', () => {
  const red = ['move.part-2', ...BROKEN.slice(1)];
  const { posted, open } = play({
    edit: (index, write) => { if (index === 0 || index === 2) [1, 2].forEach((part) => write(`move.part-${part}`, (part === 1) === (index === 0) ? 'the case' : 'another case')); },
    now: [red],
    commits: [[['move.part-2', '', '', { only: 'another case' }]], [['move.part-2', '', '', { only: 'another case' }]], [red], [red]],
  });
  assert.deepEqual(posted, []);
  assert.deepEqual(open, ['a commit has fewer than two results, and that is not enough to name a landing']);
});

test('two different errors before the landing are no agreement', () => {
  const { posted, open } = play({ now: [OTHER], commits: [[[OLD], [['known', 'expected null to include 3', 'expect(list).toInclude(3)']]], [OTHER], [OTHER], [OTHER]] });
  assert.deepEqual(posted, []);
  assert.deepEqual(open, ['its error reads differently from run to run']);
});

test('a skipped case is not green because one with nearly the same name passed', () => {
  const close = ['broken', '', '', { only: 'works (5ms)', skippedToo: 'works' }];
  const note = ['broken', '', '', { only: 'works [on Linux]', skippedToo: 'works [not here]' }];
  for (const before of [close, note]) {
    const { posted, open } = play({ now: [BROKEN], commits: [[before], [BROKEN], [BROKEN], [BROKEN]] });
    assert.deepEqual(posted, []);
    assert.deepEqual(open, ['a commit has fewer than two results, and that is not enough to name a landing']);
  }
});

test('an old red with a new name, or in a file that moved, is not put on the landing that moved it', () => {
  const named = ['broken', ...BROKEN.slice(1), { title: 'works well' }];
  const both = play({ old: [BROKEN], now: [named], again: [], commits: [[], [], [], []] });
  assert.deepEqual([both.status, both.posted, both.varies], [0, [], ['an old red with a new name, before: pkg/src/broken.test.ts > works']]);

  const rename = (index, write) => { if (index === 2) write('broken', 'works well'); };
  const between = play({ edit: rename, now: [named], commits: [[['broken']], [BROKEN], [named], [named]] });
  assert.deepEqual([between.posted, between.open], [[], ['before, the same failure has the name "works"']]);

  const there = ['there', ...BROKEN.slice(1)];
  const move = (index, write, git) => { if (index === 0) write('here', 'a case\n'.repeat(20)); if (index === 2) git('mv', 'pkg/src/here.test.ts', 'pkg/src/there.test.ts'); };
  const moved = play({ edit: move, now: [there], commits: [[there], [there]] }); // No machine for the two commits without the file.
  assert.deepEqual([moved.posted, moved.open], [[], ['its file was moved there from pkg/src/here.test.ts']]);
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
