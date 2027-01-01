#!/usr/bin/env node
/**
 * line-reds.mjs: a full run on the line has ended. Which reds are new, which landing brought them, and who hears of it?
 *
 * Pull requests run only the tests near their change, so a fault further away shows here first. Three steps, each in a job of
 * .github/workflows/line-reds.yml; the tests in between run on machines that hold no token:
 *   compare  the reds of this run against those of the last full run that finished, by case, error and failing line.
 *            A case that was red before with another error is new.
 *   narrow   reads the repeat of the new reds on the same commit. Green there: "red by chance", listed and counted, never
 *            dropped. Red again: the same files run twice more on this commit, on every landing between the two runs and on
 *            the older run's commit. One run each would do for a real fault, but a test that fails every other time would
 *            then look like one, and somebody would be accused for nothing.
 *   tell     names the landing from which on a case is red, and comments on its pull request. What has no clear landing is
 *            listed, and makes this step red.
 * Every report names the last full run that finished and its age. Older than six hours although something has landed since is
 * a red of its own.
 *
 * Usage: node scripts/ci/line-reds.mjs compare --run ID [--before ID] [--age-only] --state FILE
 *        node scripts/ci/line-reds.mjs narrow|tell --watch ID --state FILE [--report FILE] [--dry-run]
 * By hand, with logs of other runs of the same files: --log COMMIT=JOB_ID instead of --watch, as often as needed.
 * Needs a checkout of the line with its history, and `gh` with a token that reads Actions; `tell` writes comments.
 */
import { execFile, execFileSync } from 'node:child_process';
import { appendFileSync, existsSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseArgs, promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import * as count from './ci-count.mjs';
import { ghApi } from './gh-api.mjs';

const { errorShape, filesRun, jobErrors, outsideErrors, plain, readFailures, redParts } = count;
/** The count's own rule for "the same red", once the line has it. Without an error there is no key, and no key never matches. */
const failureKey = count.failureKey ?? (({ title, error, at }) => (error ? JSON.stringify([plain(title), errorShape(error), plain(at ?? '')]) : null));
const exec = promisify(execFile);
const WORKFLOW = 'fix-line-ci.yml';
const ARTIFACT = 'line-reds';
const STALE_HOURS = 6;
// Setting a machine up takes about four minutes, and one slow file up to an hour.
const FILES_PER_MACHINE = 4;
const MOST_FILES = 60;
const MOST_LANDINGS = 12;
const MOST_MACHINES = 48;
const COUNT_JOB = /^Count of own reds/;

const { values, positionals } = parseArgs({ allowPositionals: true, options: {
  run: { type: 'string' }, before: { type: 'string' }, 'age-only': { type: 'boolean' }, watch: { type: 'string' },
  log: { type: 'string', multiple: true, default: [] }, state: { type: 'string' }, report: { type: 'string' }, 'dry-run': { type: 'boolean' },
  repo: { type: 'string', default: process.env.GITHUB_REPOSITORY }, line: { type: 'string', default: 'future-line' },
  root: { type: 'string', default: fileURLToPath(new URL('../..', import.meta.url)) },
  known: { type: 'string', default: fileURLToPath(new URL('./known-reds.json', import.meta.url)) } } });
const api = `repos/${values.repo}`;
const git = (...args) => execFileSync('git', ['-C', values.root, ...args], { encoding: 'utf8', maxBuffer: 1 << 28 }).trim();
const short = (sha) => sha.slice(0, 10);
const runLink = (id) => `https://github.com/${values.repo}/actions/runs/${id}`;

/** GitHub sometimes doesn't answer, and a red that is lost here is old news for the next run. What isn't there stays so. */
async function ask(path, options) {
  for (let attempt = 1; ; attempt += 1) {
    try { return await ghApi(path, options); } catch (error) {
      if (attempt >= 4 || /HTTP 4(?!29|03)\d\d/.test(error.message)) throw error;
      await new Promise((done) => setTimeout(done, attempt * 5_000));
    }
  }
}

async function pages(path, field) {
  const rows = [];
  for (let page = 1; ; page += 1) {
    const found = (await ask(`${path}${path.includes('?') ? '&' : '?'}per_page=100&page=${page}`))[field];
    rows.push(...found);
    if (found.length < 100) return rows;
  }
}

async function eachOf(list, work, width = 5) {
  const rest = [...list];
  await Promise.all(Array.from({ length: width }, async () => { while (rest.length) await work(rest.shift()); }));
}

/**
 * One case, one error, one failing line: `loose`. `strict` also holds the count's digest of the values under the error.
 * The line counts by its text, not by its number: a landing that adds lines above an old red didn't break it. A long message is
 * cut off in the log, in the middle of an id too: such an id says nothing.
 */
function keysOf(name, { error, at }) {
  const text = (error ?? '').replace(/\b[0-9a-f]{8}-[0-9a-f-]{3,}/g, '#');
  const line = (at ?? '').replace(/^\d+(?:: |$)|:\d+$/g, '');
  const short = text.replace(/ \| (?:detail|diff) [0-9a-f]{20}.*$/, '');
  return { strict: failureKey({ title: name, error: text, at: line }), loose: failureKey({ title: name, error: short, at: line }), nameless: failureKey({ title: '', error: short, at: line }) };
}
const only = (list) => [...new Set(list.filter(Boolean))];

/** A large file is split into parts, and its cases move from one to another. That's no news about a case. */
const whole = (file) => file.replace(/\.part-\d+(?=\.)/, '');

/** The case without the package's name in front: a full run prints it, a run of single files doesn't. */
function nameOf({ title, file }) {
  return /\.test\.\w+(?: |$)/.test(title) && file && !title.startsWith('[') ? [whole(file), ...title.split(' > ').slice(1)].join(' > ') : title;
}

const packageDirs = () => Object.fromEntries(git('ls-files', 'package.json', '*/package.json').split('\n')
  .map((path) => [JSON.parse(readFileSync(join(values.root, path), 'utf8')).name, path.replace(/\/?package\.json$/, '')]).filter(([name]) => name));

/** A check that another workflow put on the commit is listed among a run's jobs, too. It has no machine and no steps. */
const isJob = (job) => job.conclusion === 'skipped' || Boolean(job.labels?.length || job.steps?.length);

/** Every red of a full run, and the test files that ran in it. */
async function readRun(id, known, dirs) {
  const jobs = (await pages(`${api}/actions/runs/${id}/jobs`, 'jobs')).filter((job) => isJob(job) && !COUNT_JOB.test(job.name));
  const run = { reds: new Map(), names: new Set(), ran: new Set(), unread: [], jobs: jobs.length };
  const add = (name, red) => {
    const keys = keysOf(name, red);
    run.reds.set(keys.strict ?? `no error ${name}`, { ...red, name, ...keys });
    run.names.add(name);
  };
  await eachOf(jobs.filter((job) => job.conclusion !== 'skipped'), async (job) => {
    if (!['success', 'failure'].includes(job.conclusion)) run.unread.push(`${job.name}: ${job.conclusion ?? 'not finished'}`);
    let log;
    try { log = await ask(`${api}/actions/jobs/${job.id}/logs`, { json: false }); } catch (error) { run.unread.push(`${job.name}: no log (${error.message.slice(0, 120)})`); return; }
    for (const file of filesRun(log, dirs)) run.ran.add(file);
    if (job.conclusion === 'success' || known.summaryJobs?.includes(job.name)) return;
    for (const failure of readFailures(log, dirs)) {
      const name = nameOf(failure);
      for (const shown of failure.errors) add(name, { title: failure.title, file: failure.file, ...shown, job: job.name });
    }
    for (const error of outsideErrors(log)) add(`outside any test: ${errorShape(error)}`, { title: '', file: '', error, at: '', job: job.name });
    for (const part of redParts(log)) {
      if (readFailures(part.text, dirs).length || outsideErrors(part.text).length) continue;
      const error = jobErrors(part.text).find((line) => !/^Process completed with exit code/.test(line)) ?? part.text.split('\n').find((line) => /^\s*\w*Error\b/.test(line))?.trim() ?? 'red without a test title';
      // A case can move to another shard from run to run; a job without a title is named without its shard.
      const name = `job ${job.name.replace(/ \(\d+\/\d+\)/, '')}: ${part.name}`;
      add(name, { title: '', file: '', error: error.slice(0, 300), at: '', job: job.name });
    }
  });
  return run;
}

/** Landings after `from` up to and with `to`, oldest first. */
const landings = (from, to) => git('log', '--first-parent', '--reverse', '--format=%H %s', `${from}..${to}`).split('\n').filter(Boolean)
  .map((row) => ({ sha: row.slice(0, 40), subject: row.slice(41) }));

/** The last full run that finished before `limit`. A run that a newer landing cut off is none. */
async function finishedRuns() {
  const { workflow_runs: runs } = await ask(`${api}/actions/workflows/${WORKFLOW}/runs?branch=${values.line}&event=push&status=completed&per_page=100`);
  return runs.filter((run) => ['success', 'failure'].includes(run.conclusion))
    .map(({ id, head_sha: sha, created_at: started, updated_at: ended }) => ({ id, sha, started, ended })).sort((one, two) => (one.started < two.started ? 1 : -1));
}

function ageOf(last) {
  if (!last) return { text: 'No full run on the line has finished yet.', stale: true };
  const hours = Math.round((Date.now() - Date.parse(last.ended)) / 360_000) / 10;
  const since = landings(last.sha, `origin/${values.line}`).length;
  return { ...last, hours, since, stale: hours > STALE_HOURS && since > 0,
    text: `Last full run that finished: [${last.id}](${runLink(last.id)}) on ${short(last.sha)}, ${hours} h ago; ${since} landing${since === 1 ? '' : 's'} since.` };
}

/** Vitest files can run alone. Browser flows, Rust tests and whole jobs can't yet. */
const canRepeat = (red) => /\.test\.[cm]?[jt]sx?$/.test(red.file) && red.name.startsWith(whole(red.file)) && !red.file.startsWith('tests/runner-e2e/');
/** The file, or the parts it was split into, with what stands in each. */
function partsAt(sha, file) {
  return git('ls-tree', sha, '--', file.slice(0, file.lastIndexOf('/') + 1)).split('\n').map((row) => row.split('\t'))
    .filter(([, path]) => path && whole(path) === whole(file)).map(([blob, path]) => ({ blob, path }));
}
const sameParts = (one, two, file) => JSON.stringify(partsAt(one, file)) === JSON.stringify(partsAt(two, file));
/** What has to run on a commit for one case: every part, unless they are the newest commit's own. A case can move from part to part. */
const filesFor = (sha, file, head) => (sameParts(sha, head, file) ? [file] : partsAt(sha, file).map(({ path }) => path));
function machines(sha, files, head) {
  const list = only(files.flatMap((file) => filesFor(sha, file, head)));
  return Array.from({ length: Math.ceil(list.length / FILES_PER_MACHINE) }, (_, index) => ({ sha, files: list.slice(index * FILES_PER_MACHINE, (index + 1) * FILES_PER_MACHINE) }));
}

function output(state, name, list) {
  state[name] = list.map((entry, id) => ({ id, ...entry }));
  writeFileSync(values.state, JSON.stringify(state, null, 1));
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `machines=${JSON.stringify(state[name].map(({ id, sha, files }) => ({ id, request: JSON.stringify({ sha, files }) })))}\n`);
}

async function compare() {
  const finished = await finishedRuns();
  const state = { age: ageOf(finished[0]), reds: [], again: [], alone: [] };
  const run = values['age-only'] ? null : await ask(`${api}/actions/runs/${values.run}`);
  if (!run || !['success', 'failure'].includes(run.conclusion)) {
    output(state, 'again', []);
    console.log(`${run ? `Run ${values.run} was ${run.conclusion ?? 'not finished'}: nothing to compare. ` : ''}${state.age.text}`);
    return;
  }
  const before = values.before ? await ask(`${api}/actions/runs/${values.before}`).then(({ id, head_sha: sha }) => ({ id, sha })) : finished.find((old) => old.id !== run.id && old.started < run.created_at);
  if (!before) throw new Error('No earlier full run to compare with');
  const known = JSON.parse(readFileSync(values.known, 'utf8'));
  const dirs = packageDirs();
  const then = await readRun(before.id, known, dirs);
  const now = await readRun(run.id, known, dirs);
  if (!now.ran.size) throw new Error(`Run ${run.id} is ${run.conclusion}, but no log shows a test that ran`);
  const designed = new Set((known.byDesign ?? []).map((row) => keysOf(nameOf({ title: plain(row.title), file: row.file }), row).loose));
  const redBefore = new Set([...then.reds.values()].map((red) => red.loose).filter(Boolean));
  state.run = { id: run.id, sha: run.head_sha, files: now.ran.size, reds: now.names.size, unread: now.unread };
  state.before = { id: before.id, sha: before.sha, files: then.ran.size, reds: then.names.size, unread: then.unread };
  const still = new Set([...now.reds.values()].map((red) => red.loose));
  state.gone = [...redBefore].filter((key) => !still.has(key)).length;
  state.landings = landings(before.sha, run.head_sha);
  const listed = new Set();
  // Gone under the old name, here with the same error on the same line: renamed in its file, or moved to another with its title.
  const oldNames = new Map();
  for (const red of then.reds.values()) if (red.nameless && red.file && !now.names.has(red.name)) oldNames.set(red.nameless, [...(oldNames.get(red.nameless) ?? []), red.name]);
  const sameCase = (one, two) => one.split(' > ')[0] === two.split(' > ')[0] || one.split(' > ').slice(1).join() === two.split(' > ').slice(1).join();
  state.reds = [...now.reds.values()].filter((red) => !red.strict || (!then.reds.has(red.strict) && !designed.has(red.loose)))
    // The same failure as before, only with other values under it: new only if those values come again when it's repeated.
    .map((red) => ({ ...red, sameFailure: red.loose ? redBefore.has(red.loose) : then.names.has(red.name) }))
    .map((red) => ({ ...red, by: red.sameFailure ? 'strict' : 'loose', key: red.sameFailure ? red.strict : red.loose }))
    .filter((red) => !red.key || (!listed.has(red.key) && listed.add(red.key)))
    .map((red) => ({ ...red, oldName: then.names.has(red.name) ? undefined : oldNames.get(red.nameless)?.find((name) => sameCase(name, red.name)) }))
    .map((red) => ({ ...red, wasRed: then.names.has(red.name), ranBefore: !canRepeat(red) || [...then.ran].some((file) => whole(file) === whole(red.file)), repeat: canRepeat(red) && !red.oldName }));
  const files = [...new Set(state.reds.filter((red) => red.repeat).map((red) => red.file))].sort();
  for (const red of state.reds) if (files.indexOf(red.file) >= MOST_FILES) red.repeat = false;
  output(state, 'again', machines(run.head_sha, files.slice(0, MOST_FILES), run.head_sha));
  console.log(`${state.reds.length} new reds against run ${before.id}; ${files.length} files to repeat. ${state.age.text}`);
}

/**
 * What a run of single files says (.github/scripts/selected-vitest.py prints every line with "| " before it): each red with its
 * errors, and each case that is printed as passed. Only those two are evidence.
 */
function readAlone(log, dirs, machine) {
  const text = log.replace(/^(\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z )\| ?/gm, '$1').replace(/(\/home\/runner\/work\/[^/\s]+\/[^/\s]+)\/source\b/g, '$1');
  const passes = [];
  for (const chunk of text.split(/^(?=\S+ Running node \S+run-selected-vitest)/m)) {
    const file = /run-selected-vitest\.mjs .* \/home\/runner\/work\/[^/\s]+\/[^/\s]+\/(\S+)/.exec(chunk)?.[1];
    if (!file) continue;
    const pass = { machine, path: file, file: whole(file), red: new Map(), green: new Set(), skipped: new Set(), lines: new Map() };
    for (const failure of readFailures(chunk, dirs)) for (const shown of failure.errors) {
      const name = nameOf({ ...failure, file });
      pass.red.set(name, [...(pass.red.get(name) ?? []), keysOf(name, shown)]);
    }
    for (const [, sign, text] of chunk.matchAll(/^\S+ +([✓×↓]) (?:\S+ )?\S+\.test\.\w+ > (.*)$/gm)) {
      // A case that ended has its time behind it. One that was skipped has none, but can have a reason in brackets.
      const titles = sign === '↓' ? [text, text.replace(/ \[[^\]]*\]$/, '')] : [text.replace(/ \d+ms(?: \((?:retry|repeat) x\d+\))*$/, '')];
      for (const title of only(titles)) {
        const name = `${pass.file} > ${plain(title)}`;
        pass.lines.set(name, (pass.lines.get(name) ?? 0) + 1);
        if (sign !== '×') pass[sign === '✓' ? 'green' : 'skipped'].add(name);
      }
    }
    // A file that didn't load, or a machine that was lost, ran none of its cases: then a missing case says nothing.
    pass.whole = /^\S+ +Tests +.*\d+ (?:passed|failed)/m.test(chunk) && !pass.red.has(pass.file);
    passes.push(pass);
  }
  return passes;
}

/**
 * How one case ended on one commit, over all runs of its file there, and on how many machines. Red is only the very failure
 * that the full run showed: a case that fails alone with another error, for want of something a lane has, proves nothing.
 */
function outcome(red, sha, head, passes, before = []) {
  const mine = passes.filter((pass) => pass.file === whole(red.file));
  // The names are compared without times and retries in them. Where two cases then read the same, neither says anything.
  if (mine.some((pass) => pass.lines.get(red.name) > 1)) return { kind: 'no result', times: 0 };
  const ended = [...before, ...mine.flatMap((pass) => {
    const shown = pass.red.get(red.name);
    if (!shown) return pass.green.has(red.name) ? [{ kind: 'green', machine: pass.machine }] : [];
    if (red.key && shown.some((keys) => keys[red.by] === red.key)) return [{ kind: 'red', machine: pass.machine }];
    return [{ kind: 'another error', which: JSON.stringify(only(shown.map((keys) => keys.loose)).sort()), machine: pass.machine }];
  })];
  const kinds = only(ended.map(({ kind }) => kind));
  const times = new Set(ended.map(({ machine }) => machine)).size;
  if (kinds.length > 1) return { kind: kinds.includes('green') ? 'red and green' : 'changing errors', times };
  if (kinds[0] === 'another error' && new Set(ended.map(({ which }) => which)).size > 1) return { kind: 'changing errors', times };
  if (kinds.length) return { kind: kinds[0], times };
  if (mine.some((pass) => pass.skipped.has(red.name))) return { kind: 'skipped', times };
  const files = filesFor(sha, red.file, head);
  if (!files.length) return { kind: 'not there yet', times: 2 };
  // It's missing for sure only when every part was read to its end, and when something else stands in them than on the newest commit.
  const ran = Math.min(...files.map((path) => new Set(mine.filter((pass) => pass.whole && pass.path === path).map(({ machine }) => machine)).size));
  return ran && !sameParts(sha, head, red.file) ? { kind: 'not there yet', times: ran } : { kind: 'no result', times: 0 };
}

/** A case that isn't there before the landing can be an old red with a new name, or stand in a file that the landing moved. */
function onlyMoved(red, before, after, passes) {
  const names = new Set(passes.filter((pass) => pass.file === whole(red.file)).flatMap((pass) => [...pass.red].filter(([, shown]) => shown.some((keys) => keys.nameless && keys.nameless === red.nameless)).map(([name]) => name)));
  if (names.size) return `before, the same failure has the name "${[...names][0].split(' > ').at(-1)}"`;
  if (partsAt(before, red.file).length) return null;
  const moved = git('diff', '--name-status', '-M', '--diff-filter=R', before, after).split('\n').map((row) => row.split('\t')).find(([, , to]) => to && whole(to) === whole(red.file));
  return moved ? `its file was moved there from ${moved[1]}` : null;
}

/** Results by commit, from the jobs of this workflow or from jobs named by hand. */
async function results(state, kind) {
  const found = new Map();
  const dirs = packageDirs();
  const jobs = values.watch ? (await pages(`${api}/actions/runs/${values.watch}/jobs`, 'jobs')).flatMap((job) => {
    const id = new RegExp(`^${kind} (\\d+)$`).exec(job.name)?.[1];
    const machine = id === undefined ? null : state[kind][Number(id)];
    return machine ? [{ id: job.id, sha: machine.sha }] : [];
  }) : values.log.map((pair) => ({ sha: git('rev-parse', pair.split('=')[0]), id: pair.split('=')[1] }));
  await eachOf(jobs, async ({ id, sha }) => {
    if (!found.has(sha)) found.set(sha, []);
    // A machine that was lost leaves no log. Its cases stay without a result, and the report says so.
    const log = await ask(`${api}/actions/jobs/${id}/logs`, { json: false }).catch((error) => { console.log(`No log of job ${id}: ${error.message.slice(0, 200)}`); return ''; });
    found.get(sha).push(...readAlone(log, dirs, id));
  });
  return found;
}

async function narrow() {
  const state = JSON.parse(readFileSync(values.state, 'utf8'));
  const again = (await results(state, 'again')).get(state.run?.sha) ?? [];
  for (const red of state.reds.filter((entry) => entry.repeat)) {
    const { kind } = outcome(red, state.run.sha, state.run.sha, again);
    red.again = kind === 'red and green' ? 'green' : kind;
  }
  const files = [...new Set(state.reds.filter((red) => red.again === 'red').map((red) => red.file))];
  const between = (state.landings ?? []).slice(0, -1);
  // Too many landings for a machine each: every n-th, and the report names the stretch that is left.
  const most = Math.max(1, Math.min(MOST_LANDINGS, Math.floor(MOST_MACHINES / 2 / (Math.ceil(files.length / FILES_PER_MACHINE) || 1)) - 2));
  const step = Math.ceil(between.length / most) || 1;
  state.commits = files.length ? [state.before.sha, ...between.filter((_, index) => index % step === step - 1).map((landing) => landing.sha), state.run.sha] : [];
  output(state, 'alone', state.commits.flatMap((sha) => { const once = machines(sha, files, state.run.sha); return [...once, ...once]; }));
  console.log(`${files.length} files are red again; to run twice on each of ${state.commits.length} commits.`);
}

/** From which landing on is the case red? Only an unbroken stretch of red after something else counts, with two runs that agree on every commit. */
function findLanding(red, commits, seen, landed) {
  const at = commits.map((sha, index) => outcome(red, sha, commits.at(-1), seen.get(sha) ?? [], index === commits.length - 1 ? [{ kind: 'red', machine: 'again' }] : []));
  const row = commits.map((sha, index) => `${short(sha)} ${at[index].kind}${['not there yet', 'no result', 'skipped'].includes(at[index].kind) ? '' : ` (${at[index].times}x)`}`);
  const kinds = at.map(({ kind }) => kind);
  if (kinds.includes('red and green')) return { row, chance: true };
  let first = kinds.length;
  while (first > 0 && kinds[first - 1] === 'red') first -= 1;
  if (first === 0) return { row, why: 'alone it is red on the commit of the older run, too' };
  if (kinds.includes('changing errors')) return { row, why: 'its error reads differently from run to run' };
  if (at.some(({ kind, times }) => times < 2 || ['no result', 'skipped'].includes(kind))) return { row, why: 'a commit has fewer than two results, and that is not enough to name a landing' };
  if (kinds.slice(0, first).includes('red')) return { row, chance: true };
  // Another error before is a clear "before" only for a case that was red in the older full run, too.
  if (kinds[first - 1] === 'another error' && !red.wasRed) return { row, why: 'red with another error on the commit before' };
  if (kinds[first - 1] === 'not there yet') {
    const moved = onlyMoved(red, commits[first - 1], commits[first], seen.get(commits[first - 1]) ?? []);
    if (moved) return { row, why: moved };
  }
  const from = first === 1 ? 0 : landed.findIndex((landing) => landing.sha === commits[first - 1]) + 1;
  const to = landed.findIndex((landing) => landing.sha === commits[first]);
  return from === to ? { row, landing: landed[to] } : { row, why: `one of ${to - from + 1} landings, ${short(landed[from].sha)} to ${short(landed[to].sha)}` };
}

async function pullOf(landing) {
  // A commit belongs to every pull request that contains it; only the one that was merged as this commit landed here.
  const pulls = await ask(`${api}/commits/${landing.sha}/pulls`);
  return pulls.find((pull) => pull.merge_commit_sha === landing.sha)?.number
    ?? Number(/^Merge pull request #(\d+) |\(#(\d+)\)$/.exec(landing.subject)?.slice(1).find(Boolean)) ?? null;
}

const quote = (text) => `\`${text.replace(/`/g, "'").slice(0, 300) || 'no error line found'}\``;
const shownCase = (red) => `${red.name}\n  - ${quote(red.error)}${red.at ? ` at ${quote(red.at)}` : ''}`;

function comment(state, landing, reds) {
  return [`<!-- line-reds:${state.run.id} -->`,
    `**${reds.length === 1 ? 'A test is' : `${reds.length} tests are`} red on \`${values.line}\` since this change landed.** Please mend ${reds.length === 1 ? 'it' : 'them'} in a new pull request, or take the change out.`, '',
    // GitHub takes 65,536 characters, and a landing can break hundreds of cases.
    reds.map((red, index) => (index < 20 ? `- ${shownCase(red)}\n  - ${red.row.join(', ')}` : `- ${red.name}`)).join('\n').slice(0, 60_000), '',
    `Found in the [full run](${runLink(state.run.id)}) on ${short(state.run.sha)}, red each time it ran again on the same commit. The [full run before](${runLink(state.before.id)}) was on ${short(state.before.sha)}${reds.some((red) => red.wasRed) ? '; where a case was red there already, it had another error' : ''}. The rows say how each case ended when its file ran alone, from the older commit to this one.`].join('\n');
}

/** Chance reds of earlier reports, so that the count goes on from run to run. */
async function chanceSoFar() {
  if (!values.watch) return [];
  const { artifacts } = await ask(`${api}/actions/artifacts?name=${ARTIFACT}&per_page=50`);
  const rows = [];
  const dir = mkdtempSync(join(tmpdir(), 'line-reds-'));
  await eachOf(artifacts.filter((artifact) => !artifact.expired), async ({ workflow_run: run }) => {
    const into = join(dir, String(run.id));
    // Only the count is missing then, and nobody waits for it.
    await exec('gh', ['run', 'download', String(run.id), '-R', values.repo, '-n', ARTIFACT, '-D', into]).catch((error) => console.log(`No report of run ${run.id}: ${error.message.slice(0, 200)}`));
    const file = join(into, 'report.json');
    if (existsSync(file)) rows.push(...(JSON.parse(readFileSync(file, 'utf8')).chance ?? []));
  });
  return rows;
}

async function tell() {
  const state = JSON.parse(readFileSync(values.state, 'utf8'));
  const report = { age: state.age, run: state.run, before: state.before, landings: state.landings, told: [], open: [], chance: [], varies: [] };
  if (state.run) {
    const seen = await results(state, 'alone');
    // The same failure as before with other values, and no landing to name: nothing new that somebody has to look at.
    const open = (red, why) => (red.sameFailure ? report.varies : report.open).push({ ...red, why });
    const owners = new Map();
    for (const red of state.reds) {
      if (red.oldName) report.varies.push({ ...red, why: `an old red with a new name, before: ${red.oldName}` });
      else if (!red.repeat) open(red, 'not repeated: it can\'t run alone here');
      else if (red.again === 'green') report.chance.push(red);
      else if (red.again !== 'red') open(red, { 'another error': 'alone it fails with another error than in the full run', 'changing errors': 'its error reads differently from run to run', skipped: 'it is skipped when its file runs alone' }[red.again] ?? 'the repeat gave no result');
      else {
        const found = findLanding(red, state.commits, seen, state.landings);
        red.row = found.row;
        if (found.landing) owners.set(found.landing.sha, { landing: found.landing, reds: [...(owners.get(found.landing.sha)?.reds ?? []), red] });
        else if (found.chance) report.chance.push(red);
        else open(red, found.why);
      }
    }
    const known = JSON.parse(readFileSync(values.known, 'utf8'));
    // The key is made anew from each row: the rule can have changed since a report was written.
    const history = [...await chanceSoFar(), ...(known.intermittent ?? [])].map((row) => ({ key: keysOf(nameOf({ title: plain(row.title), file: row.file }), row).loose, runs: row.runs ?? [] }));
    report.chance = report.chance.map((red) => {
      const runs = [...new Set([state.run.id, ...history.filter((row) => red.loose && row.key === red.loose).flatMap((row) => row.runs)])].sort((one, two) => one - two);
      return { name: red.name, title: red.title, file: red.file, error: red.error, at: red.at, row: red.row, runs, count: runs.length };
    });
    for (const { landing, reds } of owners.values()) {
      const pull = await pullOf(landing);
      if (!pull) { reds.forEach((red) => open(red, `since ${short(landing.sha)}, which has no pull request`)); continue; }
      const entry = { pull, landing, reds, body: comment(state, landing, reds) };
      report.told.push(entry);
      if (values['dry-run']) continue;
      const ours = [];
      for (let page = 1, found; page === 1 || found.length === 100; page += 1) {
        found = await ask(`${api}/issues/${pull}/comments?per_page=100&page=${page}`);
        ours.push(...found.filter((text) => text.user?.login === 'github-actions[bot]' && text.body?.startsWith('<!-- line-reds:')));
      }
      // Each landing has a full run of its own, so several runs find the same fault. Its author hears of a case once.
      const named = (red) => ours.find((text) => text.body.includes(`\n- ${red.name}\n`));
      const fresh = reds.filter((red) => !named(red));
      const sameRun = ours.find((text) => text.body.startsWith(`<!-- line-reds:${state.run.id} -->`));
      if (!fresh.length) Object.assign(entry, { toldBefore: true, link: named(reds[0]).html_url });
      else if (sameRun) {
        // This run has written there already, and a second comment of the same run wakes nobody. So somebody has to look.
        fresh.forEach((red) => open(red, `since ${short(landing.sha)}, but found only after this run's comment on #${pull}, which doesn't name it`));
        Object.assign(entry, { toldBefore: true, link: sameRun.html_url, reds: reds.filter(named) });
      } else {
        entry.body = comment(state, landing, fresh);
        entry.link = JSON.parse((await exec('gh', ['api', '-X', 'POST', `${api}/issues/${pull}/comments`, '-f', `body=${entry.body}`])).stdout).html_url;
      }
    }
  }
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows, ''] : []);
  const text = [`## Reds on \`${values.line}\``, '', `${state.age.stale ? '**Too old.** ' : ''}${state.age.text}`, '',
    ...(state.run ? [`[Run ${state.run.id}](${runLink(state.run.id)}) on ${short(state.run.sha)}: ${state.run.reds} red cases, ${state.run.files} test files seen. Before it, [run ${state.before.id}](${runLink(state.before.id)}) on ${short(state.before.sha)}: ${state.before.reds} red cases, ${state.before.files} files. ${state.reds.length} reds are new, ${state.gone} are gone, ${state.landings.length} landings lie between.`, ''] : []),
    ...list('Since a landing', report.told.filter((entry) => entry.reds.length).flatMap(({ pull, landing, link, toldBefore, reds }) => [`- ${link ? `[#${pull}](${link})` : `#${pull}`}, ${short(landing.sha)}${link ? `, told there${toldBefore ? ' before' : ''}` : ', not told (dry run)'}`, ...reds.map((red) => `  - ${shownCase(red).replace(/\n/g, '\n  ')}\n    - ${red.row.join(', ')}`)])),
    ...list('New, and no landing found', report.open.map((red) => `- ${shownCase(red)}\n  - ${red.why}${red.row ? `: ${red.row.join(', ')}` : ''}${red.ranBefore ? '' : '; the file didn\'t run in the older run'}`)),
    ...list('Red by chance: green at least once when run again', report.chance.map((red) => `- ${shownCase(red)}${red.row ? `\n  - ${red.row.join(', ')}` : ''}\n  - red by chance in ${red.count} full run${red.count === 1 ? '' : 's'}: ${red.runs.join(', ')}`)),
    ...list('The same failure as before, with other values under it or another name', report.varies.map((red) => `- ${red.name}\n  - ${red.why}`)),
    ...list('Jobs without a whole result', [...(state.run?.unread ?? []).map((row) => `- ${row}`), ...(state.before?.unread ?? []).map((row) => `- in the older run: ${row}`)])].join('\n');
  console.log(text);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
  if (values.report) writeFileSync(values.report, JSON.stringify(report, null, 1));
  // Red while somebody still has to look: nobody was told of these, a part of either run can't be read, or no full run gets to its end.
  // Two fixed lines, numbers only, for whoever reads this job's annotations: these reds belong to no pull request.
  if (report.open.length) console.log(`::error title=line-reds open::run=${state.run.id} new reds without a landing=${report.open.length}`);
  if (state.age.stale) console.log(`::error title=line-reds stale::last=${state.age.id ?? 'none'} hours=${state.age.hours ?? 'none'} landings since=${state.age.since ?? 'none'}`);
  if (report.open.length || state.run?.unread.length || state.before?.unread.length || state.age.stale) process.exitCode = 1;
}

await { compare, narrow, tell }[positionals[0]]();
