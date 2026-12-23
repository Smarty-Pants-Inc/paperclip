#!/usr/bin/env node
/**
 * ci-count.mjs: which red tests of a full run belong to the change under test?
 *
 * The line itself has red tests. This job reads every failed job of the run, takes each failing title with its
 * error, and compares them with scripts/ci/known-reds.json:
 *   standing      red on the line's own full run; the same title is enough, another error than there is reported
 *   intermittent  red by chance; title AND error have to match
 *   byDesign      red on purpose; title AND error have to match, and the named twin has to be green in this run
 *   jobs          jobs that are red without a test title; every error in the log has to be a named one
 *   summaryJobs   jobs that only repeat the result of others
 * Whatever is left is the change's own until a person has read it. A job that was cut off, or a log that is missing,
 * gives no verdict at all: an unread result is never a green one.
 *
 * Usage: node scripts/ci/ci-count.mjs --run ID [--repo OWNER/REPO] [--pr N] [--base REF] [--out FILE] [--post CONTEXT]
 * --learn FILE writes the run's own reds as the new `standing` (only from a run of the line itself, read by a person).
 * Needs `gh` with a token that may read Actions; --post also needs statuses: write.
 */
import { execFile } from 'node:child_process';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { promisify, parseArgs } from 'node:util';
import { fileURLToPath } from 'node:url';

const exec = promisify(execFile);
const SELF = /^Count of own reds/;
const strip = (text) => text.replace(/\x1b\[[0-9;]*m/g, '').replace(/^\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z ?/gm, '');
/** One spelling for a title: single spaces, no line numbers, no durations. */
export const plain = (title) => title.replace(/\s+/g, ' ').replace(/:\d+:\d+(?= ›)/, '').replace(/ \((?:retry #\d+|[\d.]+m?s)\)/g, '').trim();
/** Errors differ in ids, times and paths between runs; compare what is left. */
export const errorShape = (error) => error.replace(/[0-9a-f]{8}-[0-9a-f-]{27}|\b[0-9a-f]{12,}\b|\d+(?:\.\d+)?/g, '#').replace(/\s+/g, ' ').trim();

const ERROR_LINE = /(?:^|\s)(?:\w*Error\b|Error:|Test timeout|expected |Hook timed out|Unhandled)/;

/** Failing titles of one job's log, each with its first error line. */
export function readFailures(log) {
  const lines = strip(log).split('\n');
  const found = new Map();
  const errorAfter = (index, stop) => {
    for (const line of lines.slice(index + 1, index + 30)) {
      if (stop.test(line)) continue;
      if (ERROR_LINE.test(line)) return line.trim().slice(0, 300);
    }
    return '';
  };
  lines.forEach((line, index) => {
    // Vitest: " FAIL  project  file > suite > title", or " FAIL  project  file [ file ]" for a file that did not load.
    const vitest = /^\s*FAIL\s+((?:\S+\s+)?\S+\.(?:test|spec)\.\w+\s+(?:>.*|\[ .* \]))\s*$/.exec(line);
    // Playwright: "  1) [chromium] › file:10:3 › title ──".
    const browser = /^\s+\d+\) (\[[^\]]+\] › \S+ › .*?)\s*─*$/.exec(line);
    // node --test prints the file with the title only in its own list.
    const node = /^✖ (?!failing tests)(.+?) \([\d.]+ms\)$/.exec(line);
    const hit = vitest ?? browser ?? node;
    if (!hit) return;
    const title = plain(hit[1]);
    const error = errorAfter(index, /^\s*FAIL\s|^\s+\d+\) \[|^✖ /);
    if (!found.get(title)) found.set(title, error);
  });
  return [...found].map(([title, error]) => ({ title, error }));
}

/** The annotated error lines of a job, for jobs that fail without a test title. */
export const jobErrors = (log) => [...new Set(strip(log).split('\n').filter((line) => /^##\[error\]/.test(line)).map((line) => line.slice(9).trim()))];

const matches = (entry, { title, error }) => title.includes(plain(entry.title)) && (!entry.file || title.includes(entry.file))
  && (entry.error === undefined || errorShape(error).includes(errorShape(entry.error)));

/**
 * @param {{ jobs: { name: string, conclusion: string | null, log?: string }[], known: object, ownTests?: string[] }} input
 */
export function judge({ jobs, known, ownTests = [] }) {
  const standing = new Map((known.standing ?? []).map((entry) => [plain(entry.title), entry.error]));
  const verdict = { own: [], unread: [], standing: 0, changed: [], chance: [], byDesign: [], notRun: [], titles: 0 };
  const seen = new Map();
  for (const job of jobs) {
    if (job.conclusion === 'success' || job.conclusion === 'skipped') continue;
    if (job.conclusion !== 'failure') { verdict.unread.push(`${job.name}: ${job.conclusion ?? 'not finished'}`); continue; }
    if (known.summaryJobs?.includes(job.name)) continue;
    if (!job.log) { verdict.unread.push(`${job.name}: no log${job.logError ? ` (${job.logError})` : ''}`); continue; }
    const failures = readFailures(job.log);
    for (const failure of failures) if (!seen.has(failure.title)) seen.set(failure.title, { ...failure, job: job.name });
    if (failures.length) continue;
    const errors = jobErrors(job.log).filter((line) => !/^Process completed with exit code/.test(line));
    const row = (known.jobs ?? []).find((entry) => new RegExp(entry.job).test(job.name));
    // Every error of the job has to be a known one: a second, new error must not hide behind the first.
    const fresh = errors.filter((line) => !row?.errors.some((text) => errorShape(line).includes(errorShape(text))));
    if (!row || fresh.length || !errors.length) verdict.own.push({ title: `job ${job.name}`, error: (fresh[0] ?? errors[0] ?? 'red without a test title').slice(0, 300), job: job.name });
  }
  verdict.titles = seen.size;
  // Vitest marks a file whose tests were all skipped with an arrow. A test that needs a real Runner is skipped in every lane but its own.
  const ran = (file) => jobs.some((job) => job.log && strip(job.log).split('\n').some((line) => line.includes(file.split('/').at(-1))
    && /[✓✔❯✘×]|FAIL|\bok \d/.test(line) && !/^\s*↓/.test(line)));
  /** "file > group > title": the file ran, and no failing title carries the twin's. A green title is not printed by itself. */
  const twinGreen = (twin) => {
    const [file, ...title] = twin.split(' > ');
    return ran(file) && ![...seen.keys()].some((failing) => failing.includes(file.split('/').at(-1)) && failing.includes(plain(title.at(-1) ?? '')));
  };
  for (const failure of seen.values()) {
    if (standing.has(failure.title)) {
      verdict.standing += 1;
      const before = standing.get(failure.title);
      if (before && failure.error && errorShape(before) !== errorShape(failure.error)) verdict.changed.push(failure);
      continue;
    }
    const design = (known.byDesign ?? []).find((entry) => entry.error && matches(entry, failure));
    if (design && design.twin && twinGreen(design.twin)) { verdict.byDesign.push(failure); continue; }
    const chance = (known.intermittent ?? []).find((entry) => entry.error && matches(entry, failure));
    // A chance failure in a file the change itself edits is read by a person.
    if (chance && !ownTests.some((file) => failure.title.includes(file.split('/').at(-1)))) { verdict.chance.push(failure); continue; }
    verdict.own.push(failure);
  }
  for (const file of ownTests) if (!ran(file)) verdict.notRun.push(file);
  verdict.state = verdict.unread.length ? 'pending' : verdict.own.length || verdict.notRun.length ? 'failure' : 'success';
  return verdict;
}

export function describe(verdict, runId, tip) {
  const head = `run ${runId} on tip ${tip.slice(0, 8)}: `;
  const text = verdict.state === 'pending' ? `no verdict, ${verdict.unread.length} job(s) without a result: ${verdict.unread[0]}`
    : verdict.state === 'success' ? `0 OWN (${verdict.standing} standing, ${verdict.chance.length} known by chance)`
      : verdict.own.length ? `${verdict.own.length} to read: ${verdict.own.map((entry) => entry.title.split(/ [>›] /).at(-1)).join('; ')}`
        : `own test did not run: ${verdict.notRun.map((file) => file.split('/').at(-1)).join('; ')}`;
  return (head + text).slice(0, 140);
}

export function report(verdict, line) {
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows.map((row) => (typeof row === 'string' ? `- ${row}` : `- ${row.title}\n  - \`${row.error || 'no error line found'}\` (${row.job})`)), ''] : []);
  return [`## ${line}`, '', `${verdict.titles} failing titles, ${verdict.standing} of them standing on the line.`, '',
    ...list('To read: the change\'s own until cleared', verdict.own), ...list('No result', verdict.unread),
    ...list('Own test files that did not run', verdict.notRun), ...list('Known by chance (title and error match)', verdict.chance),
    ...list('Red by design (twin green)', verdict.byDesign), ...list('Standing, but with another error than on the line', verdict.changed)].join('\n');
}

async function gh(args, tries = 4) {
  for (let attempt = 1; ; attempt += 1) {
    try { return (await exec('gh', ['api', ...args], { maxBuffer: 1 << 28 })).stdout; } catch (error) {
      if (attempt >= tries) throw error;
      await new Promise((done) => setTimeout(done, attempt * 3_000));
    }
  }
}

/** A log carries colour codes. gh 2.107 prints them only with this flag, and an older gh does not know the flag. */
async function jobLog(path) {
  try { return await gh(['--allow-escape-sequences', path], 1); } catch (error) {
    if (!/unknown flag/.test(String(error.stderr))) return gh(['--allow-escape-sequences', path]);
    return gh([path]);
  }
}

async function main() {
  const { values } = parseArgs({ options: { run: { type: 'string' }, repo: { type: 'string', default: process.env.GITHUB_REPOSITORY },
    pr: { type: 'string' }, base: { type: 'string', default: '' }, out: { type: 'string' }, post: { type: 'string' }, learn: { type: 'string' },
    known: { type: 'string', default: fileURLToPath(new URL('./known-reds.json', import.meta.url)) } } });
  const known = JSON.parse(readFileSync(values.known, 'utf8'));
  const { repo, run } = values;
  const listed = (await gh([`repos/${repo}/actions/runs/${run}/jobs?per_page=100`, '--paginate', '--jq', '.jobs[]|{id,name,conclusion}|@json']))
    .trim().split('\n').map((line) => JSON.parse(line)).filter((job) => !SELF.test(job.name));
  const files = values.pr ? (await gh([`repos/${repo}/pulls/${values.pr}/files?per_page=100`, '--paginate', '--jq', '.[]|select(.status!="removed")|.filename'])).trim().split('\n') : [];
  const ownTests = files.filter((file) => /\.(test|spec|journey)\.(ts|tsx|mjs|js)$/.test(file));
  // Green logs are needed only to see that the change's own tests ran and that a twin is green.
  const wanted = listed.filter((job) => job.conclusion === 'failure' || ((ownTests.length || known.byDesign?.length) && job.conclusion === 'success'));
  for (let index = 0; index < wanted.length; index += 6) {
    await Promise.all(wanted.slice(index, index + 6).map(async (job) => {
      job.log = await jobLog(`repos/${repo}/actions/jobs/${job.id}/logs`).catch((error) => { job.logError = String(error.stderr || error.message).trim().slice(0, 120); return ''; });
    }));
  }
  if (values.learn) {
    const learned = judge({ jobs: listed, known: { ...known, standing: [], intermittent: [], byDesign: [] }, ownTests: [] });
    if (learned.unread.length) throw new Error(`Not a whole run: ${learned.unread.join('; ')}`);
    const standing = learned.own.filter((entry) => !entry.title.startsWith('job ')).map(({ title, error }) => ({ title, error }))
      .sort((one, two) => (one.title < two.title ? -1 : 1));
    writeFileSync(values.learn, `${JSON.stringify({ ...known, line: values.base || known.line, run: Number(run), standing }, null, 1)}\n`);
    console.log(`${standing.length} standing titles; jobs without a title: ${learned.own.filter((entry) => entry.title.startsWith('job ')).map((entry) => `${entry.job}: ${entry.error}`).join(' | ') || 'none'}`);
    return;
  }
  const verdict = judge({ jobs: listed, known, ownTests });
  const line = describe(verdict, run, values.base || known.line);
  const text = report(verdict, line);
  console.log(text);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
  if (values.out) writeFileSync(values.out, JSON.stringify({ line, ...verdict }, null, 1));
  if (values.post && values.pr) {
    const head = (await gh([`repos/${repo}/pulls/${values.pr}`, '--jq', '.head.sha'])).trim();
    if (process.env.HEAD_SHA && process.env.HEAD_SHA !== head) { console.log(`The head moved to ${head.slice(0, 8)}; nothing posted.`); return; }
    await gh(['-X', 'POST', `repos/${repo}/statuses/${head}`, '-f', `state=${verdict.state}`, '-f', `context=${values.post}`, '-f', `description=${line}`]);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) await main();
