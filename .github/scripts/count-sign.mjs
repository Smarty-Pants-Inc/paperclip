// Read the latest finished Count start attempt. Only the trusted line supplies
// executable code and exceptions. The PR supplies paths, never executable files.
import { execFile } from 'node:child_process';
import { appendFileSync, existsSync, readFileSync, realpathSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual, promisify } from 'node:util';
import { repeatPrefix, repeatHints } from './count-repeat.mjs';

const exec = promisify(execFile);
const { REPO, RUN, ATTEMPT, HEAD_SHA, TIP, LINE, SOURCE, ENDED } = process.env;
const api = async (path, ...flags) => (await exec('gh', ['api', ...flags, `${REPO}/${path}`], {
  maxBuffer: 1 << 28, encoding: 'utf8',
})).stdout;
const json = path => JSON.parse(readFileSync(path, 'utf8'));
const finished = item => item.status === 'completed' && ['success', 'failure'].includes(item.conclusion);

export async function reader(line) {
  const counter = await import(pathToFileURL(resolve(line, 'scripts/ci/ci-count.mjs')));
  const known = counter.checkKnown(json(resolve(line, 'scripts/ci/known-reds.json')));
  if (typeof counter.failureKey !== 'function' || !known.standing.every(row =>
    typeof row.at === 'string' && typeof row.file === 'string' && counter.failureKey(row))) return null;
  const paths = (await exec('git', ['-C', line, 'ls-files', '-z', 'package.json', '*/package.json'])).stdout;
  const dirs = Object.fromEntries(paths.split('\0').filter(Boolean).map(path =>
    [json(resolve(line, path)).name, path.replace(/\/?package\.json$/, '')]).filter(([name]) => name));
  const estimates = {};
  for (const file of ['scripts/general-server-shard-durations.json', 'packages/paperclip-runner/scripts/vitest-lane-durations.json']) {
    const path = resolve(line, file);
    if (existsSync(path)) Object.assign(estimates, json(path).durations);
  }
  // Keep intermittent failures for a person even when repeats pass.
  return { counter, known: { ...known, intermittent: (known.intermittent ?? []).filter(row => row.reviewOnly) }, dirs, estimates };
}

// The run's PR entry identifies the line and head, but its base SHA can move.
// TIP is the first parent of the tested merge, verified by the workflow.
function planContext(run, pull, paths, changes) {
  if (run.event !== 'pull_request' || run.path !== '.github/workflows/count-start.yml' ||
      String(run.id) !== RUN || run.head_sha !== HEAD_SHA || !/^[a-f0-9]{40}$/.test(TIP) ||
      !Array.isArray(pull.labels)) return;
  const matches = run.pull_requests.filter(entry => entry.number === pull.number &&
    entry.base.ref === LINE && entry.head.sha === HEAD_SHA &&
    entry.base.repo.id === run.repository.id && entry.head.repo.id === run.repository.id);
  if (matches.length !== 1) return;
  // Deleted and previous names affect lane selection, but are not tests due.
  const changedPaths = changes.flatMap(c => c.previous_filename ? [c.previous_filename, c.filename] : [c.filename]);
  return { base: TIP, head: HEAD_SHA, files: paths, changedPaths,
    fullCi: changes.length >= 3000 || pull.labels.some(label => label.name === 'full-ci') };
}

// These are the restores: true rows in native-session-executor.test.ts.
// The same failure can hide a skipped restore. Match the case, not a line
// number or error, until the test can distinguish those paths.
const restartTitle = 'restores the saved session after a restart';
function restoreCase({ file, title }) {
  if (!file.endsWith('/native-session-executor.test.ts') || !title.includes(restartTitle)) return false;
  const [, left, backup] = /\(left: (.+), claimed: true, backup: (.+)\)$/.exec(title) ?? [];
  if (backup === 'damaged') return left === 'nothing';
  if (backup === 'stored remotely') return left === 'nothing' || left === 'half the provider directory';
  return backup === 'matching' && (
    ['nothing', 'staged files', 'a cut-off Runner state', 'a cut-off provider state',
      'only the Runner directory', 'half the provider directory'].includes(left) ||
    left.startsWith('half the provider directory, before the') // Vitest can shorten this title.
  );
}

// Older strict readers can match the first assertion but ignore an error
// after its frame. Only guard a potential success; let newer readers name it.
function hasTrailingError(log) {
  if (!log?.includes('FAIL') && !log?.includes('✖')) return false;
  let inFailure = false;
  let afterFrame = false;
  let bareError = false;
  for (const raw of log.split('\n')) {
    const line = raw.replace(/\x1b\[[0-9;]*m/g, '').replace(/^\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z /, '').trim();
    // An error without a message prints its name alone, then a stack.
    const stack = /^(?:❯|at)\s+/.test(line);
    if (bareError && stack) return true;
    bareError = afterFrame && /^\w*Error$/.test(line);
    const heading = /^(?:FAIL\s|✖ )/.test(line);
    if (heading || /^(?:⎯{3,}|##\[|test at |\[check:static\] --- )/.test(line)) {
      inFailure = heading;
      afterFrame = false;
    } else if (inFailure && (stack || /^\|\s*\^/.test(line))) {
      afterFrame = true;
    } else if (afterFrame && /^\w*Error(?: \[\w+\])?:/.test(line)) {
      return true;
    }
  }
  return false;
}

export function count({ jobs, files, conclusion, run, pull, repeats }, { counter, known, dirs, estimates }) {
  const paths = files.filter(file => file.status !== 'removed').map(file => file.filename);
  const ownTests = paths.filter(counter.holdsTests);
  const pr = run && pull && planContext(run, pull, paths, files);
  // The reusable workflow prefixes names with "suite / "; the line's summaryJobs use bare names.
  const suite = jobs.map(job => {
    const name = job.name.replace(/^suite \/ /, '');
    // Only the line's reader knows which jobs may be skipped for this change.
    if (job.status === 'completed' && job.conclusion === 'skipped') return { ...job, name };
    let logError;
    if (job.lostRunner) {
      logError = `hosted runner lost, job ${job.id}`;
    } else if (!finished(job) || !job.steps.some(step => step.name === 'Complete job' && step.conclusion === 'success')) {
      logError = `no complete result (${job.conclusion})`;
    } else if (!/^[\dT:.-]+Z Cleaning up orphan processes\r?$/m.test(job.log ?? '')) {
      logError = 'missing or incomplete log';
    }
    return { ...job, name, logError };
  });
  const verdict = counter.judge({ jobs: suite, known, ownTests, dirs, ...(pr && { pr }) });
  // This contract also applies on clean runs with no repeat jobs or skips.
  if (!Array.isArray(verdict.open) || !Array.isArray(verdict.verifiedSkippedJobIds)) {
    verdict.unread.push('The reader did not report open failures and verified skips.');
  } else if (!pr) {
    verdict.unread.push('Could not confirm the tested pull request.');
  }
  // An API record proves that a job was skipped, not that skipping it was
  // allowed. Only the trusted reader can confirm that from this run's plan.
  const verifiedSkips = new Set(Array.isArray(verdict.verifiedSkippedJobIds) ? verdict.verifiedSkippedJobIds : []);
  for (const job of suite) {
    if (job.conclusion === 'skipped' && !verifiedSkips.has(job.id)) {
      verdict.unread.push(`${job.name}: the reader did not confirm this skip`);
    }
    if (verdict.state === 'success' && hasTrailingError(job.log)) {
      verdict.unread.push(`${job.name}: check the extra error after the test failure`);
    }
  }
  const restoreFailures = new Set();
  if (files.some(file => [file.filename, file.previous_filename].some(path =>
    path?.startsWith('server/src/services/native-runtime/')))) {
    for (const job of suite) {
      if (!job.log?.includes(restartTitle)) continue;
      for (const failure of counter.readFailures(job.log, dirs)) {
        if (restoreCase(failure)) restoreFailures.add(failure.title);
      }
    }
    for (const title of restoreFailures) verdict.unread.push(`Review the session restore by hand: ${title}`);
  }
  if (!jobs.some(job => job.name.startsWith('suite / ') && finished(job) &&
      !known.summaryJobs.includes(job.name.slice('suite / '.length)))) {
    verdict.unread.push('No test suite ran.');
  }
  if (files.some(file => [file.filename, file.previous_filename].some(path =>
    /^\.github\/workflows\/(count-start|fix-line-ci|e2e-native|count-repeat)\.yml$/.test(path)))) {
    verdict.unread.push('The change edits the test workflow. Check what it ran.');
  }
  const failures = suite.filter(job => job.conclusion === 'failure');
  // A failed aggregate is only a repeat if it reports a failed dependency.
  for (const job of failures.filter(job => known.summaryJobs.includes(job.name))) {
    if (!job.log?.includes("actual: 'failure'")) verdict.unread.push(`${job.name}: check the summary failure`);
  }
  if (conclusion !== (failures.length ? 'failure' : 'success') ||
      (failures.length && failures.every(job => known.summaryJobs.includes(job.name)))) {
    verdict.unread.push('The run result is not explained by the test jobs.');
  }
  // No repeat can reduce OWN, supply a missing original job, or grant success.
  const fresh = verdict.own.length;
  const { notes, problems } = repeatHints(verdict.own, repeats, suite, dirs, estimates, counter.plain);
  for (const problem of problems) verdict.unread.push('Check repeats: ' + problem);
  const missing = verdict.unread.length + verdict.notRun.length;
  const state = fresh ? 'failure' : missing || verdict.state !== 'success' ? 'error' : 'success';
  // Older readers do not report open failures. Never infer zero or copy titles into a status.
  const counts = `${fresh} OWN` + (Array.isArray(verdict.open) ? `, ${verdict.open.length} open on the line` : '');
  const description = state === 'success' ? `${counts}. All required results are present.`
    : `${counts}, ${missing} missing or unverified. ${fresh + missing} to read by hand.` +
      (restoreFailures.size ? ' Check session restores.' : '');
  const original = counter.report(verdict, description);
  return { state, description, verdict, report: [original, ...notes].join('\n'), originalLength: original.length };
}

const escape = text => text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');

// Cut only whole hint lines. The original report gets the full step budget
// if necessary (1 MiB after escaping, with room for the heading and notice).
function summary({ report, description, originalLength, verdict }) {
  const limit = 120_000;
  if (!report || report.length <= limit) return escape(report ?? description);
  const end = Math.max(originalLength, report.lastIndexOf('\n', limit));
  const text = escape(report.slice(0, end));
  if (Buffer.byteLength(text) < 1_000_000) {
    return end === report.length ? text : text + '\nSome repeat hints omitted for length. Read the worker logs.';
  }
  // The original alone exceeds the step budget. Keep all names, not assertion
  // values, in the judge log where workflow commands are disabled.
  for (const gap of [...verdict.unread, ...verdict.notRun]) console.log('COUNT missing ' + JSON.stringify(gap));
  for (const { job, title } of verdict.own) console.log('COUNT own ' + JSON.stringify([job, title]));
  return escape(description) + '\nReport too long. See COUNT missing and COUNT own in the judge log for all names.';
}

// Job names alone cannot authenticate a repeat. Require the local reusable
// workflow at the tested merge and unchanged callers all the way to the base.
async function verifyRepeats(run, workers) {
  const path = '.github/workflows/count-repeat.yml';
  if (!workers.length && !run.referenced_workflows.some(w => w.path.includes('/' + path + '@'))) return;
  const merge = process.env.MERGE;
  const uses = run.referenced_workflows.filter(w => w.path === `${run.repository.full_name}/${path}@${merge}` && w.sha === merge);
  if (uses.length !== 1) throw Error('No unique tested repeat workflow');
  const blob = async (file, revision) => JSON.parse(await api(`contents/.github/workflows/${file}.yml?ref=${revision}`)).sha;
  await Promise.all(['count-start', 'fix-line-ci', 'count-repeat'].map(async file => {
    const [before, after] = await Promise.all([blob(file, TIP), blob(file, merge)]);
    if (!before || before !== after) throw Error('The pull request changes the repeat workflow');
  }));
  for (const job of workers) {
    if (!finished(job) || !job.steps?.some(step => step.name === 'Complete job' && step.conclusion === 'success') ||
        !/^[\dT:.-]+Z Cleaning up orphan processes\r?$/m.test(job.log ?? '')) job.logError = 'Incomplete repeat';
  }
  return { jobs: workers, commits: { merge, base: TIP } };
}

const disconnect = 'The hosted runner lost communication with the server. Anything in your workflow that terminates the runner process, starves it for CPU/Memory, or blocks its network access can cause this error.';

async function lostRunner(job) {
  if (job.conclusion !== 'failure' || job.steps.some(step => step.conclusion === 'failure')) return false;
  const notes = JSON.parse(await api(`check-runs/${job.id}/annotations?per_page=100`, '--paginate', '--slurp')).flat();
  const failures = notes.filter(note => note.annotation_level === 'failure');
  return failures.length > 0 && failures.every(note => note.path === '.github' &&
    note.start_line === 1 && note.end_line === 1 && note.message === disconnect);
}

function sameExecution(job, previous) {
  return job.started_at === previous.started_at && job.completed_at === previous.completed_at &&
    job.conclusion === previous.conclusion && job.runner_id > 0 && job.runner_id === previous.runner_id &&
    job.runner_name === previous.runner_name && isDeepStrictEqual(job.steps, previous.steps);
}

function verifiedAfter(job, earliest) {
  const start = Date.parse(job.started_at);
  const end = Date.parse(job.completed_at);
  return start >= earliest && end >= start && job.steps?.length > 0 && job.steps.every(step => {
    const from = Date.parse(step.started_at);
    const to = Date.parse(step.completed_at);
    return step.status === 'completed' && start <= from && from <= to && to <= end;
  });
}

function nextRoster(previous, jobs, attempt, seenIds) {
  if (!jobs.length || new Set(jobs.map(job => job.name)).size !== jobs.length ||
      (previous && jobs.length !== previous.size)) {
    throw Error('Incomplete or ambiguous Count jobs');
  }
  const roster = new Map();
  let lastRunnerEnd;
  for (const job of jobs) {
    if (job.run_id !== attempt.id || job.run_attempt !== attempt.run_attempt || job.head_sha !== attempt.head_sha ||
        job.status !== 'completed' || !Number.isSafeInteger(job.id) || job.id <= 0 ||
        (previous && !previous.has(job.name))) throw Error('Unexpected job for this Count attempt');

    // An ID addresses a single log. A fresh job must not reuse any older ID,
    // including one about to be restored for a different lane.
    if (seenIds.has(job.id)) throw Error('Duplicate Count job ID across the run');
    seenIds.add(job.id);

    // GitHub reissues IDs even for unchanged jobs. Use the original evidence
    // only for an exact execution match, never to fill a hole in this roster.
    if (previous && job.conclusion !== 'skipped') {
      const start = Date.parse(job.started_at);
      const boundary = Date.parse(attempt.run_started_at);
      if (!Number.isFinite(start) || !Number.isFinite(boundary)) throw Error('Missing execution time');
      if (start < boundary) {
        const prior = previous.get(job.name);
        if (!sameExecution(job, prior)) throw Error('Unverified earlier execution');
        roster.set(job.name, prior);
        continue;
      }
      if (job.name.startsWith('suite / Verify Paperclip Runner (')) {
        const end = Date.parse(job.completed_at);
        if (!(end >= start)) throw Error('Inconsistent Runner execution time');
        lastRunnerEnd = Math.max(lastRunnerEnd ?? boundary, end);
      }
    }
    roster.set(job.name, job);
  }
  const verify = roster.get('suite / verify');
  if (lastRunnerEnd !== undefined && (verify?.run_attempt !== attempt.run_attempt ||
      !finished(verify) || !verifiedAfter(verify, lastRunnerEnd))) {
    throw Error('Missing fresh verification of Runner jobs');
  }
  return roster;
}

export async function countJobs(run, pr) {
  const path = `actions/runs/${RUN}/attempts`;
  const seenIds = new Set();
  let roster;
  for (let number = 1; number <= Number(ATTEMPT); number++) {
    const attempt = number === Number(ATTEMPT) ? run : JSON.parse(await api(`${path}/${number}`));
    const callers = attempt.referenced_workflows.filter(w => w.ref === `refs/pull/${pr}/merge` &&
      w.path === `${run.repository.full_name}/.github/workflows/fix-line-ci.yml@${w.sha}`);
    if (String(attempt.id) !== RUN || attempt.run_attempt !== number || attempt.head_sha !== HEAD_SHA ||
        attempt.status !== 'completed' || attempt.path !== run.path || attempt.event !== run.event ||
        callers.length !== 1 || callers[0].sha !== process.env.MERGE) throw Error('Different Count or tested merge');

    const pages = JSON.parse(await api(`${path}/${number}/jobs?per_page=100`, '--paginate', '--slurp'));
    const jobs = pages.flatMap(page => page.jobs);
    if (pages.some(page => page.total_count !== jobs.length)) throw Error('Incomplete Count page');
    roster = nextRoster(roster, jobs, attempt, seenIds);
  }
  const jobs = [...roster.values()];
  for (const job of jobs) {
    if (await lostRunner(job)) job.lostRunner = true;
  }
  return jobs;
}

async function main() {
  const run = json('run.json');
  const pull = json('pull.json');
  const jobs = await countJobs(run, pull.number);
  const lost = jobs.filter(job => job.lostRunner);
  const loss = lost.length > 0 && {
    state: 'error',
    description: `Hosted runner lost in job ${lost[0].id}. No verdict until the missing results are available.`,
    report: lost.map(job => `${job.name}: hosted runner lost (${job.runner_name}, job ${job.id}, attempt ${job.run_attempt}). No verdict.`).join('\n'),
  };
  const source = await reader('line');
  if (!source) return loss || { state: 'error', description: 'The line cannot compare whole assertions yet. Read the failed tests by hand.' };
  const files = JSON.parse(await api(`pulls/${pull.number}/files?per_page=100`, '--paginate', '--slurp')).flat();
  const now = JSON.parse(await api(`pulls/${pull.number}`));
  if (files.length !== pull.changed_files || files.length !== now.changed_files ||
      now.head.sha !== HEAD_SHA || now.base.ref !== LINE || now.base.sha !== pull.base.sha || now.state !== 'open') {
    throw new Error('The pull request moved or the changed file list is incomplete');
  }
  for (let i = 0; i < jobs.length; i += 6) {
    await Promise.all(jobs.slice(i, i + 6).map(async job => {
      if (job.lostRunner) return;
      // An interrupted optional pass may still have complete first-pass records.
      const interrupted = job.name.startsWith(repeatPrefix) && ['cancelled', 'timed_out'].includes(job.conclusion);
      if (finished(job) || interrupted) {
        job.log = await api(`actions/jobs/${job.id}/logs`, '--allow-escape-sequences').catch(() => '');
      }
    }));
  }
  // Failed workflow verification withholds success and all hints, not the
  // original failure report. Never send a failed API response to the summary.
  const repeats = await verifyRepeats(run, jobs.filter(job => job.name.startsWith(repeatPrefix)))
    .catch(() => ({ problem: 'Could not verify the tested repeat workflow' }));
  const original = jobs.filter(job => !job.name.startsWith(repeatPrefix));
  const result = count({ jobs: original, files, conclusion: ENDED, run, pull, repeats }, source);
  if (!loss) return result;
  const prefix = loss.report + '\n';
  return { ...result, ...loss, report: prefix + result.report, originalLength: prefix.length + result.originalLength };
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  const result = await main();
  // No free-form text from logs goes into workflow commands, outputs or statuses.
  const text = summary(result);
  appendFileSync(process.env.GITHUB_STEP_SUMMARY,
    `Count ${RUN}, attempt ${ATTEMPT}, tested base ${TIP}. Reader: ${LINE} at ${SOURCE}.\n\n<pre>${text}</pre>\n`);
  appendFileSync(process.env.GITHUB_OUTPUT, `state=${result.state}\ndescription=${result.description}\n`);
}
