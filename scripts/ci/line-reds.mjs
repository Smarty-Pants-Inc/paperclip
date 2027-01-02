#!/usr/bin/env node
/**
 * line-reds.mjs: a full run on the line has ended. Which reds are new?
 *
 * Pull requests run only the tests near their change, so a fault further away shows here first. Two steps, each in a job of
 * .github/workflows/line-reds.yml; the tests in between run on machines that hold no token:
 *   compare  the reds of this run against those of the last full run that finished, by case, error and failing line.
 *            A case that was red before with another error is new.
 *   tell     reads the repeat of the new reds on the same commit and writes one list: each case with its error, its link, how
 *            it ended when it ran again, and the landings in between. It names no landing and writes to nobody. The step is
 *            red while somebody has to look, and green when every new red was green when it ran again.
 * Every report names the last full run that finished and its age. Older than six hours although something has landed since is
 * a red of its own.
 *
 * Usage: node scripts/ci/line-reds.mjs compare --run ID [--before ID] [--age-only] --state FILE
 *        node scripts/ci/line-reds.mjs tell --watch ID --state FILE [--report FILE]
 * By hand, with the log of another run of the same files on the same commit: --log JOB_ID instead of --watch, as often as needed.
 * Needs a checkout of the line with its history, and `gh` with a token that reads Actions.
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
const COUNT_JOB = /^Count of own reds/;

const { values, positionals } = parseArgs({ allowPositionals: true, options: {
  run: { type: 'string' }, before: { type: 'string' }, 'age-only': { type: 'boolean' }, watch: { type: 'string' },
  log: { type: 'string', multiple: true, default: [] }, state: { type: 'string' }, report: { type: 'string' },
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

/**
 * The case without the package's name in front: a full run prints it, a run of single files doesn't. A file or suite that failed
 * as a whole is no case: a test can have its very title. Its name begins with words that no test's name begins with.
 */
const WHOLE = 'whole file or suite: ';
function nameOf({ title, file, suite }) {
  if (!/\.test\.\w+(?: |$)/.test(title) || !file || title.startsWith('[')) return title;
  const steps = title.split(' > ').slice(1);
  return `${suite || !steps.length ? WHOLE : ''}${[file, ...steps].join(' > ')}`;
}

/** The count gives one entry for each title. So the failed suites are read apart from the failed tests. */
function failuresOf(log, dirs) {
  const without = (kind) => {
    let part = '';
    return log.split('\n').filter((line) => {
      const bare = line.replace(/\x1b\[[0-9;]*m/g, '');
      part = /⎯+ Failed (Suites|Tests) \d+ ⎯+\s*$/.exec(bare)?.[1] ?? (/^\S+ +Test Files /.test(bare) ? '' : part);
      return part !== kind;
    }).join('\n');
  };
  return [...readFailures(without('Suites'), dirs), ...readFailures(without('Tests'), dirs).filter((failure) => failure.suite)];
}

const packageDirs = () => Object.fromEntries(git('ls-files', 'package.json', '*/package.json').split('\n')
  .map((path) => [JSON.parse(readFileSync(join(values.root, path), 'utf8')).name, path.replace(/\/?package\.json$/, '')]).filter(([name]) => name));

/** A check that another workflow put on the commit is listed among a run's jobs, too. It has no machine and no steps. */
const isJob = (job) => job.conclusion === 'skipped' || Boolean(job.labels?.length || job.steps?.length);

/** Every red of a full run, and the test files that ran in it. */
async function readRun(id, known, dirs) {
  const jobs = (await pages(`${api}/actions/runs/${id}/jobs`, 'jobs')).filter((job) => isJob(job) && !COUNT_JOB.test(job.name));
  const run = { reds: new Map(), names: new Set(), ran: new Set(), unread: [], jobs: jobs.length };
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
    for (const failure of failuresOf(log, dirs)) {
      const name = nameOf(failure);
      for (const shown of failure.errors) add(name, { title: failure.title, file: failure.file, whole: name.startsWith(WHOLE), ...shown, job: job.name, link: job.html_url });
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

/** The full runs that finished, newest first. A run that a newer landing cut off is none. */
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
const canRepeat = (red) => /\.test\.[cm]?[jt]sx?$/.test(red.file) && (red.whole || red.name.startsWith(red.file)) && !red.file.startsWith('tests/runner-e2e/');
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

/** Where the older run says nothing about this case: then it can have been red there already. */
function unseenBefore(then, { file, name, whole }) {
  if (!file || whole) return null;
  if ([...then.reds.values()].some((old) => old.whole && `${WHOLE}${name} > `.startsWith(`${old.name} > `))) return 'its whole file or suite failed in the older run, so this case can be older';
  return then.ran.has(file) ? null : 'this file did not run in the older run';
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
  state.reds = [...now.reds.values()].filter((red) => !red.key || !then.reds.has(red.key)).map((red) => ({ ...red, repeat: canRepeat(red), unseen: unseenBefore(then, red) }));
  const files = [...new Set(state.reds.filter((red) => red.repeat).map((red) => red.file))].sort();
  for (const red of state.reds) if (files.indexOf(red.file) >= MOST_FILES) Object.assign(red, { repeat: false, tooMany: true });
  output(state, 'again', machines(run.head_sha, files.slice(0, MOST_FILES)));
  console.log(`${state.reds.length} new reds against run ${before.id}; ${files.length} files to repeat. ${state.age.text}`);
}

/**
 * What a run of single files says (.github/scripts/selected-vitest.py prints every line with "| " before it): each red with its
 * errors, and each case that is printed as passed. Only those two are evidence.
 */
function readAlone(log, dirs) {
  const text = log.replace(/^(\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z )\| ?/gm, '$1').replace(/(\/home\/runner\/work\/[^/\s]+\/[^/\s]+)\/source\b/g, '$1');
  const passes = [];
  for (const chunk of text.split(/^(?=\S+ Running node \S+run-selected-vitest)/m)) {
    const file = /run-selected-vitest\.mjs .* \/home\/runner\/work\/[^/\s]+\/[^/\s]+\/(\S+)/.exec(chunk)?.[1];
    if (!file) continue;
    const pass = { file, red: new Map(), green: new Set(), skipped: new Set(), lines: new Map() };
    for (const failure of failuresOf(chunk, dirs)) for (const shown of failure.errors) {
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

/**
 * How one case ended when its file ran again. Red is only the very failure of the full run. A whole file or suite is never green:
 * the repeat prints a line for each case, and none for the suite around them.
 */
function outcome(red, passes) {
  const mine = passes.filter((pass) => pass.file === red.file);
  // The names are compared without times and retries in them. Where two cases then read the same, neither says anything.
  if (mine.some((pass) => pass.lines.get(red.name) > 1)) return 'no result';
  const ended = mine.map(({ red: reds, green, skipped }) => {
    const shown = reds.get(red.name);
    if (shown) return red.key && shown.includes(red.key) ? 'red' : 'another error';
    return green.has(red.name) ? 'green' : skipped.has(red.name) ? 'skipped' : null;
  });
  return only(ended).sort().join(' and ') || 'no result';
}

/** What the repeats say, from the jobs of this workflow or from jobs named by hand. */
async function repeats() {
  const passes = [];
  const dirs = packageDirs();
  const jobs = values.watch ? (await pages(`${api}/actions/runs/${values.watch}/jobs`, 'jobs')).filter((job) => /^again \d+$/.test(job.name))
    : await Promise.all(values.log.map((id) => ask(`${api}/actions/jobs/${id}`)));
  await eachOf(jobs, async ({ id, conclusion }) => {
    // Red tests don't make such a job red. So any other end means that it was lost or stopped, and nothing in its log counts.
    if (conclusion !== 'success') { console.log(`Job ${id} did not get to its end`); return; }
    const log = await ask(`${api}/actions/jobs/${id}/logs`, { json: false }).catch((error) => { console.log(`No log of job ${id}: ${error.message.slice(0, 200)}`); return ''; });
    passes.push(...readAlone(log, dirs));
  });
  return passes;
}

const quote = (text) => `\`${text.replace(/`/g, "'").slice(0, 300) || 'no error line found'}\``;
const shownCase = (red) => `${red.name}\n  - ${quote(red.error)}${red.at ? ` at ${quote(red.at)}` : ''}`;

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
  const report = { age: state.age, run: state.run, before: state.before, landings: state.landings, open: [] };
  if (state.run) {
    const passes = state.reds.some((red) => red.repeat) ? await repeats() : [];
    report.open = state.reds.map((red) => {
      const again = red.repeat ? outcome(red, passes) : null;
      const why = again === 'green' ? 'red by chance: green when run again on the same commit'
        : again ? `run again on the same commit: ${again}`
          : red.tooMany ? `not run again: more than ${MOST_FILES} files have new reds` : 'not run again: it can\'t run alone here';
      const whole = red.whole ? 'a whole file or suite failed, so its cases may not have run' : null;
      return { ...red, again, chance: again === 'green', why: only([why, whole, red.unseen]).join('; ') };
    });
    const known = JSON.parse(readFileSync(values.known, 'utf8'));
    // The key is made anew from each row: the rule can have changed since a report was written.
    const history = [...await chanceSoFar(), ...(known.intermittent ?? [])].map((row) => ({ key: keyOf(nameOf({ title: plain(row.title), file: row.file }), row), runs: row.runs ?? [] }));
    for (const red of report.open.filter((entry) => entry.chance && entry.key)) {
      red.runs = [...new Set([state.run.id, ...history.filter((row) => row.key === red.key).flatMap((row) => row.runs)])].sort((one, two) => one - two);
    }
  }
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows, ''] : []);
  const text = [`## Reds on \`${values.line}\``, '', `${state.age.stale ? '**Too old.** ' : ''}${state.age.text}`, '',
    ...(state.run ? [`[Run ${state.run.id}](${runLink(state.run.id)}) on ${short(state.run.sha)}: ${state.run.reds} red cases, ${state.run.files} test files seen. Before it, [run ${state.before.id}](${runLink(state.before.id)}) on ${short(state.before.sha)}: ${state.before.reds} red cases, ${state.before.files} files. ${state.reds.length} reds are new, ${state.gone} are gone, ${state.landings.length} landings lie between.`, ''] : []),
    ...(report.open.length ? [`### New reds`, `Landings in between: ${state.landings.map(({ sha, subject }) => `${short(sha)} ${subject.replace(/^Merge pull request (#\d+) from \S+$/, '$1')}`).join(', ')}`, ''] : []),
    ...list('The cases', report.open.map((red) => `- ${shownCase(red)}\n  - ${red.why}${red.runs ? `; by chance in ${red.runs.length} full run${red.runs.length === 1 ? '' : 's'}: ${red.runs.join(', ')}` : ''}\n  - [${red.job}](${red.link})`)),
    ...list('Jobs without a whole result', [...(state.run?.unread ?? []).map((row) => `- ${row}`), ...(state.before?.unread ?? []).map((row) => `- in the older run: ${row}`)])].join('\n');
  console.log(text);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
  if (values.report) writeFileSync(values.report, JSON.stringify(report, null, 1));
  // Red while somebody has to look: a new red isn't shown to be chance, a part of either run can't be read, or no full run gets to its end.
  // Nobody is called for reds that were all green when they ran again. They stay in the list, with their count.
  const unsettled = report.open.filter((red) => !red.chance).length;
  if (unsettled) console.log(`::error title=line-reds open::run=${state.run.id} new reds=${unsettled}`);
  if (state.age.stale) console.log(`::error title=line-reds stale::last=${state.age.id ?? 'none'} hours=${state.age.hours ?? 'none'} landings since=${state.age.since ?? 'none'}`);
  if (unsettled || state.run?.unread.length || state.before?.unread.length || state.age.stale) process.exitCode = 1;
}

await { compare, tell }[positionals[0]]();
