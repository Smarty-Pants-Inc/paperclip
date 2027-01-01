#!/usr/bin/env node
/**
 * line-reds.mjs: a full run on the line has ended. Which reds are new, which landing brought them, and who hears of it?
 *
 * Pull requests run only the tests near their change, so a fault further away shows here first. Three steps, each in a job of
 * .github/workflows/line-reds.yml; the tests in between run on machines that hold no token:
 *   compare  the reds of this run against those of the last full run that finished, by case, error and failing line.
 *            A case that was red before with another error is new.
 *   narrow   reads the repeat of the new reds on the same commit. What is red again with the same error runs twice more, on
 *            this commit, on every landing between the two runs and on the older run's commit.
 *   tell     names a landing in one clear case only (see findLanding), and comments on its pull request. Everything else is
 *            open: listed with its link, what was seen and the landings in between. That makes this step red, and a person
 *            reads it, unless every red was green when it ran again. Nothing is left out of the list.
 * Only what was read to its end counts, in the full runs and in the repeats.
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
const MOST_MACHINES = 48;
const MOST_TOLD = 20;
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
 * One case, one error, one failing line. The line counts by its text, not by its number, and the values under an error don't
 * count: both change without a new fault. A long message is cut off in the log, in the middle of an id too: such an id says
 * nothing. Without an error there is no key, and no key never matches.
 */
const keyOf = (name, { error, at }) => failureKey({ title: name,
  error: (error ?? '').replace(/\b[0-9a-f]{8}-[0-9a-f-]{3,}/g, '#').replace(/ \| (?:detail|diff) [0-9a-f]{20}.*$/, ''), at: (at ?? '').replace(/^\d+(?:: |$)|:\d+$/g, '') });
const only = (list) => [...new Set(list.filter(Boolean))];

/** The case without the package's name in front: a full run prints it, a run of single files doesn't. */
function nameOf({ title, file }) {
  return /\.test\.\w+(?: |$)/.test(title) && file && !title.startsWith('[') ? [file, ...title.split(' > ').slice(1)].join(' > ') : title;
}

const packageDirs = () => Object.fromEntries(git('ls-files', 'package.json', '*/package.json').split('\n')
  .map((path) => [JSON.parse(readFileSync(join(values.root, path), 'utf8')).name, path.replace(/\/?package\.json$/, '')]).filter(([name]) => name));

/** A check that another workflow put on the commit is listed among a run's jobs, too. It has no machine and no steps. */
const isJob = (job) => job.conclusion === 'skipped' || Boolean(job.labels?.length || job.steps?.length);

/** Every red of a full run, and the test files that ran in it. */
async function readRun(id, known, dirs) {
  const jobs = (await pages(`${api}/actions/runs/${id}/jobs`, 'jobs')).filter((job) => isJob(job) && !COUNT_JOB.test(job.name));
  const run = { reds: new Map(), names: new Set(), ran: new Set(), unread: [], noCase: [], jobs: jobs.length };
  let added = 0;
  const add = (name, red) => {
    added += 1;
    const key = keyOf(name, red);
    run.reds.set(key ?? `no error ${name}`, { ...red, name, key });
    run.names.add(name);
  };
  await eachOf(jobs.filter((job) => job.conclusion !== 'skipped'), async (job) => {
    if (!['success', 'failure'].includes(job.conclusion)) run.unread.push(`${job.name}: ${job.conclusion ?? 'not finished'}`);
    let log;
    try { log = await ask(`${api}/actions/jobs/${job.id}/logs`, { json: false }); } catch (error) { run.unread.push(`${job.name}: no log (${error.message.slice(0, 120)})`); return; }
    // Each start of Vitest ends with a count of its files, or says that it found none. Without that the log was cut off, and what came after is unknown.
    const plainLog = log.replace(/\x1b\[[0-9;]*m/g, '');
    if ((plainLog.match(/^\S+ +RUN +v\d/gm) ?? []).length > (plainLog.match(/^\S+ +(?:Test Files +.*\(\d+\)|No test files found)/gm) ?? []).length) run.unread.push(`${job.name}: not read to its end`);
    for (const file of filesRun(log, dirs)) run.ran.add(file);
    if (job.conclusion === 'success' || known.summaryJobs?.includes(job.name)) return;
    const before = added;
    const failures = readFailures(log, dirs);
    if (!failures.length) run.noCase.push(job.name);
    for (const failure of failures) {
      const name = nameOf(failure);
      for (const shown of failure.errors) add(name, { title: failure.title, file: failure.file, ...shown, job: job.name, link: job.html_url });
    }
    for (const error of outsideErrors(log)) add(`outside any test: ${errorShape(error)}`, { title: '', file: '', error, at: '', job: job.name, link: job.html_url });
    for (const part of redParts(log)) {
      if (readFailures(part.text, dirs).length || outsideErrors(part.text).length) continue;
      const error = jobErrors(part.text).find((line) => !/^Process completed with exit code/.test(line)) ?? part.text.split('\n').find((line) => /^\s*\w*Error\b/.test(line))?.trim() ?? 'red without a test title';
      // A case can move to another shard from run to run; a job without a title is named without its shard.
      const name = `job ${job.name.replace(/ \(\d+\/\d+\)/, '')}: ${part.name}`;
      add(name, { title: '', file: '', error: error.slice(0, 300), at: '', job: job.name, link: job.html_url });
    }
    // Red, and nothing in its log says why: what this lane would have shown is unknown.
    if (added === before && job.conclusion === 'failure') run.unread.push(`${job.name}: red, but its log shows no result`);
  });
  return run;
}

/** Landings after `from` up to and with `to`, oldest first. */
const landings = (from, to) => git('log', '--first-parent', '--reverse', '--format=%H %s', `${from}..${to}`).split('\n').filter(Boolean)
  .map((row) => ({ sha: row.slice(0, 40), subject: row.slice(41) }));

/** The last full run that finished before `limit`. A run that a newer landing cut off is none. */
const isFinished = (run) => run.status === 'completed' && ['success', 'failure'].includes(run.conclusion);
async function finishedRuns() {
  const { workflow_runs: runs } = await ask(`${api}/actions/workflows/${WORKFLOW}/runs?branch=${values.line}&event=push&status=completed&per_page=100`);
  return runs.filter(isFinished)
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
const canRepeat = (red) => /\.test\.[cm]?[jt]sx?$/.test(red.file) && red.name.startsWith(red.file) && !red.file.startsWith('tests/runner-e2e/');
function machines(sha, files) {
  const there = new Set(git('ls-tree', '--name-only', sha, '--', ...files).split('\n'));
  const list = files.filter((file) => there.has(file));
  return Array.from({ length: Math.ceil(list.length / FILES_PER_MACHINE) }, (_, index) => ({ sha, files: list.slice(index * FILES_PER_MACHINE, (index + 1) * FILES_PER_MACHINE) }));
}

function output(state, name, list) {
  state[name] = list.map((entry, id) => ({ id, ...entry }));
  writeFileSync(values.state, JSON.stringify(state, null, 1));
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `machines=${JSON.stringify(state[name].map(({ id, sha, files }) => ({ id, request: JSON.stringify({ sha, files }) })))}\n`);
}

/** Started by hand, the numbers can be anything. Only a full run that a landing on the line started may send its commit to the machines. */
function checkRun(run, line) {
  const wrong = run.path?.split('@')[0] !== `.github/workflows/${WORKFLOW}` || run.event !== 'push' || run.head_branch !== values.line
    || run.repository?.full_name !== values.repo || run.head_repository?.full_name !== values.repo || !line.includes(run.head_sha);
  if (wrong) throw new Error(`Run ${run.id} is no full run of ${values.line}`);
  return run;
}

async function compare() {
  const finished = await finishedRuns();
  const state = { age: ageOf(finished[0]), reds: [], again: [], alone: [] };
  const run = values['age-only'] ? null : await ask(`${api}/actions/runs/${values.run}`);
  const line = git('rev-list', '--first-parent', `origin/${values.line}`).split('\n');
  if (run) checkRun(run, line);
  if (!run || !isFinished(run)) {
    output(state, 'again', []);
    console.log(`${run ? `Run ${values.run} was ${run.conclusion ?? 'not finished'}: nothing to compare. ` : ''}${state.age.text}`);
    return;
  }
  // Runs can end in another order than they began. The older one stands on an earlier landing, whenever it ended.
  const earlier = (sha) => line.indexOf(sha) > line.indexOf(run.head_sha);
  const before = values.before ? await ask(`${api}/actions/runs/${values.before}`).then((old) => ({ ...checkRun(old, line), sha: old.head_sha }))
    : finished.filter((old) => earlier(old.sha)).sort((one, two) => line.indexOf(one.sha) - line.indexOf(two.sha))[0];
  if (!before) throw new Error('No earlier full run to compare with');
  if (values.before && !(isFinished(before) && earlier(before.sha))) throw new Error(`Run ${before.id} is no finished full run from before run ${run.id}`);
  const known = JSON.parse(readFileSync(values.known, 'utf8'));
  const dirs = packageDirs();
  const then = await readRun(before.id, known, dirs);
  const now = await readRun(run.id, known, dirs);
  if (!now.ran.size) throw new Error(`Run ${run.id} is ${run.conclusion}, but no log shows a test that ran`);
  state.run = { id: run.id, sha: run.head_sha, files: now.ran.size, reds: now.names.size, unread: now.unread };
  state.before = { id: before.id, sha: before.sha, files: then.ran.size, reds: then.names.size, unread: then.unread };
  state.gone = [...then.reds.keys()].filter((key) => !now.reds.has(key)).length;
  state.landings = landings(before.sha, run.head_sha);
  // By the title alone: a case that was red before in another file, or with another error, is no clear case either.
  const titleOf = (name) => name.split(' > ').slice(1).join(' > ') || name;
  const titles = new Set([...then.names].map(titleOf));
  // A landing is named only on two whole runs. "Not red before" needs more proof: its file ran, and no lane was red without naming a case.
  const readWhole = !now.unread.length && !then.unread.length && !then.noCase.length && ![...then.names].some((name) => name.startsWith('job '));
  state.reds = [...now.reds.values()].filter((red) => !red.key || !then.reds.has(red.key))
    .map((red) => ({ ...red, redBefore: titles.has(titleOf(red.name)), ruledOut: readWhole && then.ran.has(red.file) && !then.names.has(red.file), repeat: canRepeat(red) }));
  const files = [...new Set(state.reds.filter((red) => red.repeat).map((red) => red.file))].sort();
  for (const red of state.reds) if (files.indexOf(red.file) >= MOST_FILES) red.repeat = false;
  output(state, 'again', machines(run.head_sha, files.slice(0, MOST_FILES)));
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
    const pass = { machine, file, red: new Map(), green: new Set(), skipped: new Set(), lines: new Map() };
    for (const failure of readFailures(chunk, dirs)) for (const shown of failure.errors) {
      const name = nameOf({ ...failure, file });
      pass.red.set(name, [...(pass.red.get(name) ?? []), keyOf(name, shown)]);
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
    // A file counts only when it was read to its end.
    if (/^\S+ +Test Files +.*\(\d+\)/m.test(chunk) && /^\S+ +Tests +.*\(\d+\)/m.test(chunk)) passes.push(pass);
  }
  return passes;
}

/** How one case ended on one commit, over all runs of its file there, and on how many machines. Red is only the very failure of the full run. */
function outcome(red, sha, passes) {
  const mine = passes.filter((pass) => pass.file === red.file);
  // The names are compared without times and retries in them. Where two cases then read the same, neither says anything.
  if (mine.some((pass) => pass.lines.get(red.name) > 1)) return { kind: 'no result', times: 0 };
  const ended = mine.flatMap(({ machine, red: reds, green, skipped }) => {
    const shown = reds.get(red.name);
    const kind = shown ? (red.key && shown.includes(red.key) ? 'red' : 'another error') : green.has(red.name) ? 'green' : skipped.has(red.name) ? 'skipped' : null;
    return kind ? [{ kind, machine }] : [];
  });
  return { kind: only(ended.map(({ kind }) => kind)).sort().join(' and ') || 'no result', times: new Set(ended.map(({ machine }) => machine)).size };
}

/** Results by commit, from the jobs of this workflow or from jobs named by hand. */
async function results(state, kind) {
  const found = new Map();
  const dirs = packageDirs();
  const jobs = values.watch ? (await pages(`${api}/actions/runs/${values.watch}/jobs`, 'jobs')).flatMap((job) => {
    const id = new RegExp(`^${kind} (\\d+)$`).exec(job.name)?.[1];
    const machine = id === undefined ? null : state[kind][Number(id)];
    return machine ? [{ id: job.id, sha: machine.sha, conclusion: job.conclusion }] : [];
  }) : values.log.map((pair) => ({ sha: git('rev-parse', pair.split('=')[0]), id: pair.split('=')[1] }));
  await eachOf(jobs, async ({ id, sha, conclusion }) => {
    if (!found.has(sha)) found.set(sha, []);
    // Red tests don't make such a job red. So any other end means that it was lost or stopped, and nothing in its log counts.
    if ((conclusion ?? (await ask(`${api}/actions/jobs/${id}`)).conclusion) !== 'success') { console.log(`Job ${id} did not get to its end`); return; }
    const log = await ask(`${api}/actions/jobs/${id}/logs`, { json: false }).catch((error) => { console.log(`No log of job ${id}: ${error.message.slice(0, 200)}`); return ''; });
    found.get(sha).push(...readAlone(log, dirs, id));
  });
  return found;
}

async function narrow() {
  const state = JSON.parse(readFileSync(values.state, 'utf8'));
  const again = (await results(state, 'again')).get(state.run?.sha) ?? [];
  for (const red of state.reds.filter((entry) => entry.repeat)) {
    const { kind } = outcome(red, state.run.sha, again);
    red.again = kind;
  }
  const files = [...new Set(state.reds.filter((red) => red.again === 'red').map((red) => red.file))];
  const between = (state.landings ?? []).slice(0, -1);
  // Every commit has to run, or no landing can be named. More than this is too much work for one look.
  const commits = [state.before?.sha, ...between.map((landing) => landing.sha), state.run?.sha];
  const wanted = files.length ? commits.length * 2 * Math.ceil(files.length / FILES_PER_MACHINE) : 0;
  state.tooMany = wanted > MOST_MACHINES;
  state.commits = files.length && !state.tooMany ? commits : [];
  output(state, 'alone', state.commits.flatMap((sha) => { const once = machines(sha, files); return [...once, ...once]; }));
  console.log(`${files.length} files are red again; to run twice on each of ${state.commits.length} commits.`);
}

/**
 * Which landing broke the case? One is named only if the same title in the same file was green twice on every commit before it
 * and red twice, with the full run's error, on it and every later one, and if no case of this title was red in the older full
 * run. Everything else is open: moved, renamed, new, red with another error, green now and then, or not run to its end.
 */
function findLanding(red, commits, seen, landed) {
  const at = commits.map((sha) => outcome(red, sha, seen.get(sha) ?? []));
  const row = commits.map((sha, index) => `${short(sha)} ${at[index].kind}${at[index].times ? ` (${at[index].times}x)` : ''}`);
  const first = at.findIndex(({ kind }) => kind !== 'green');
  const clear = first > 0 && at.every(({ kind, times }, index) => kind === (index < first ? 'green' : 'red') && times >= 2);
  if (red.redBefore) return { row, why: 'a case of this title was red in the older full run, too' };
  if (!red.ruledOut) return { row, why: 'one of the two full runs was not read whole, or this file did not run in the older one, so the title can have been red before' };
  return clear ? { row, landing: landed.find((landing) => landing.sha === commits[first]) } : { row, why: 'no clear change from green to red' };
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
    ...reds.map((red) => `- ${shownCase(red)}\n  - ${red.row.join(', ')}`), '',
    `Found in the [full run](${runLink(state.run.id)}) on ${short(state.run.sha)}, red each time it ran again on the same commit. The [full run before](${runLink(state.before.id)}) was on ${short(state.before.sha)}. The rows say how each case ended when its file ran alone, from the older commit to this one.`].join('\n');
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
    if (existsSync(file)) rows.push(...(JSON.parse(readFileSync(file, 'utf8')).open ?? []).filter((red) => red.chance));
  });
  return rows;
}

async function tell() {
  const state = JSON.parse(readFileSync(values.state, 'utf8'));
  const report = { age: state.age, run: state.run, before: state.before, landings: state.landings, told: [], open: [] };
  if (state.run) {
    const seen = await results(state, 'alone');
    const open = (red, why, more = {}) => report.open.push({ ...red, why, ...more });
    const owners = new Map();
    for (const red of state.reds) {
      if (!red.repeat) open(red, 'not repeated: it can\'t run alone here');
      else if (red.again === 'green') open(red, 'red by chance: green when run again on the same commit', { chance: true });
      else if (red.again !== 'red') open(red, `run again on the same commit: ${red.again}`);
      else if (state.tooMany) open(red, `red again, but ${state.landings.length} landings are too many to run each`);
      else {
        const found = findLanding(red, state.commits, seen, state.landings);
        red.row = found.row;
        if (found.landing) owners.set(found.landing.sha, { landing: found.landing, reds: [...(owners.get(found.landing.sha)?.reds ?? []), red] });
        else open(red, found.why, { chance: found.row.some((text) => / green and red /.test(text)) });
      }
    }
    const known = JSON.parse(readFileSync(values.known, 'utf8'));
    // The key is made anew from each row: the rule can have changed since a report was written.
    const history = [...await chanceSoFar(), ...(known.intermittent ?? [])].map((row) => ({ key: keyOf(nameOf({ title: plain(row.title), file: row.file }), row), runs: row.runs ?? [] }));
    for (const red of report.open.filter((entry) => entry.chance && entry.key)) {
      red.runs = [...new Set([state.run.id, ...history.filter((row) => row.key === red.key).flatMap((row) => row.runs)])].sort((one, two) => one - two);
    }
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
      const unsaid = reds.filter((red) => !named(red));
      // A comment has room for so many cases in full. What isn't in it has not been told.
      const fresh = unsaid.slice(0, MOST_TOLD);
      const sameRun = ours.find((text) => text.body.startsWith(`<!-- line-reds:${state.run.id} -->`));
      if (!fresh.length) Object.assign(entry, { toldBefore: true, link: named(reds[0]).html_url });
      else if (sameRun) {
        // This run has written there already, and a second comment of the same run wakes nobody. So somebody has to look.
        unsaid.forEach((red) => open(red, `since ${short(landing.sha)}, but found only after this run's comment on #${pull}, which doesn't name it`));
        Object.assign(entry, { toldBefore: true, link: sameRun.html_url, reds: reds.filter(named) });
      } else {
        unsaid.slice(MOST_TOLD).forEach((red) => open(red, `since ${short(landing.sha)}, one of ${unsaid.length} cases, and the comment on #${pull} names only ${MOST_TOLD}`));
        Object.assign(entry, { reds: reds.filter((red) => named(red) || fresh.includes(red)), body: comment(state, landing, fresh) });
        entry.link = JSON.parse((await exec('gh', ['api', '-X', 'POST', `${api}/issues/${pull}/comments`, '-f', `body=${entry.body}`])).stdout).html_url;
      }
    }
  }
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows, ''] : []);
  const text = [`## Reds on \`${values.line}\``, '', `${state.age.stale ? '**Too old.** ' : ''}${state.age.text}`, '',
    ...(state.run ? [`[Run ${state.run.id}](${runLink(state.run.id)}) on ${short(state.run.sha)}: ${state.run.reds} red cases, ${state.run.files} test files seen. Before it, [run ${state.before.id}](${runLink(state.before.id)}) on ${short(state.before.sha)}: ${state.before.reds} red cases, ${state.before.files} files. ${state.reds.length} reds are new, ${state.gone} are gone, ${state.landings.length} landings lie between.`, ''] : []),
    ...list('Since a landing', report.told.filter((entry) => entry.reds.length).flatMap(({ pull, landing, link, toldBefore, reds }) => [`- ${link ? `[#${pull}](${link})` : `#${pull}`}, ${short(landing.sha)}${link ? `, told there${toldBefore ? ' before' : ''}` : ', not told (dry run)'}`, ...reds.map((red) => `  - ${shownCase(red).replace(/\n/g, '\n  ')}\n    - ${red.row.join(', ')}`)])),
    ...(report.open.length ? [`### Open: new, and no landing is named`, `Landings in between: ${state.landings.map(({ sha, subject }) => `${short(sha)} ${subject.replace(/^Merge pull request (#\d+) from \S+$/, '$1')}`).join(', ')}`, ''] : []),
    ...list('The cases', report.open.map((red) => `- ${shownCase(red)}\n  - ${red.why}${red.runs ? `; by chance in ${red.runs.length} full run${red.runs.length === 1 ? '' : 's'}: ${red.runs.join(', ')}` : ''}${red.row ? `\n  - ${red.row.join(', ')}` : ''}\n  - [${red.job}](${red.link})`)),
    ...list('Jobs without a whole result', [...(state.run?.unread ?? []).map((row) => `- ${row}`), ...(state.before?.unread ?? []).map((row) => `- in the older run: ${row}`)])].join('\n');
  console.log(text);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
  if (values.report) writeFileSync(values.report, JSON.stringify(report, null, 1));
  // Red while somebody still has to look: nobody was told of these, a part of either run can't be read, or no full run gets to its end.
  // Two fixed lines, numbers only, for whoever reads this job's annotations: these reds belong to no pull request.
  // Nobody is called for reds that were all green when they ran again. They stay in the list, with their count.
  const unsettled = report.open.filter((red) => red.again !== 'green').length;
  if (unsettled) console.log(`::error title=line-reds open::run=${state.run.id} new reds without a landing=${unsettled}`);
  if (state.age.stale) console.log(`::error title=line-reds stale::last=${state.age.id ?? 'none'} hours=${state.age.hours ?? 'none'} landings since=${state.age.since ?? 'none'}`);
  if (unsettled || state.run?.unread.length || state.before?.unread.length || state.age.stale) process.exitCode = 1;
}

await { compare, narrow, tell }[positionals[0]]();
