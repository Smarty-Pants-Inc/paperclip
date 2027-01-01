// Run on a separate, read-only machine. Neither the planner nor the signer
// imports the checkout under test. Only the workers run the selected files.
import { execFile } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import { promisify } from 'node:util';
import { reader } from './count-sign.mjs';
import { schedule, repeatPrefix } from './count-repeat.mjs';

const { GITHUB_REPOSITORY: repo, GITHUB_RUN_ID: run, GITHUB_RUN_ATTEMPT: attempt,
  GITHUB_SHA: merge, HEAD_SHA: head, PR, GITHUB_OUTPUT, GITHUB_STEP_SUMMARY } = process.env;
const exec = promisify(execFile);
const get = async (path, ...flags) => (await exec('gh', ['api', ...flags, 'repos/' + repo + '/' + path],
  { maxBuffer: 1 << 28, encoding: 'utf8' })).stdout;
const pages = async path => JSON.parse(await get(path + '?per_page=100', '--paginate', '--slurp'));

function emptyPlan() {
  // The signer checks why the matrix did not run, not just the job status.
  console.log('COUNT no Vitest files to repeat');
  return 'No Vitest files to repeat.';
}

async function plan() {
  const pull = JSON.parse(await get('pulls/' + PR));
  if (pull.state !== 'open' || pull.head.repo?.full_name !== repo || pull.head.sha !== head ||
      pull.base.repo.full_name !== repo || pull.base.ref !== 'future-line' || attempt !== '1') return 'No eligible head.';
  const { parents } = JSON.parse(await get('git/commits/' + merge));
  if (parents.length !== 2 || parents[1].sha !== head) return 'No tested pair.';
  const base = parents[0].sha;
  const line = (await exec('git', ['-C', 'line', 'rev-parse', 'HEAD'])).stdout.trim();
  const where = JSON.parse(await get(`compare/${line}...${base}?per_page=1`)).status;
  if (!['identical', 'behind'].includes(where)) return 'Base not on the line.';
  const source = await reader('line');
  if (!source) return 'The line cannot compare whole assertions yet.';
  const { counter, known, dirs } = source;
  const files = (await pages('pulls/' + PR + '/files')).flat();
  if (files.length !== pull.changed_files) return 'Missing pull request files.';
  const ownTests = files.filter(f => f.status !== 'removed').map(f => f.filename).filter(counter.holdsTests);
  const records = await pages(`actions/runs/${run}/attempts/${attempt}/jobs`);
  // A passing counterpart can explain a by-design red. Without its log
  // the plan can disagree with the final count about the entire matrix.
  const completed = records.flatMap(p => p.jobs).filter(job => job.status === 'completed' &&
    ['success', 'failure'].includes(job.conclusion) && job.name.startsWith('suite / ') &&
    !job.name.startsWith(repeatPrefix));
  if (!completed.some(job => job.conclusion === 'failure')) return emptyPlan();
  const jobs = [];
  for (let i = 0; i < completed.length; i += 6) {
    jobs.push(...await Promise.all(completed.slice(i, i + 6).map(async job => {
      if (String(job.run_id) !== run || String(job.run_attempt) !== attempt || job.head_sha !== head) {
        throw Error('Different run, attempt or head');
      }
      return { ...job, name: job.name.slice(8), log: await get('actions/jobs/' + job.id + '/logs', '--allow-escape-sequences') };
    })));
  }
  // A partial judgment can only schedule work, never grant a pass or a skip.
  const verdict = counter.judge({ jobs, known, dirs, ownTests });
  if (!Array.isArray(verdict.verifiedSkippedJobIds) || !Array.isArray(verdict.open)) return 'Waiting for the combined reader.';
  const { files: paths, groups, manual } = schedule(verdict.own, jobs, dirs, source.estimates);
  if (paths.length > 40) return 'Over 40 files. No repeats; investigate the count.';
  for (const file of manual) console.log('Read by hand (over 480 seconds): ' + file);
  if (!groups.length) return emptyPlan();
  const matrix = { group: groups, target: [{ side: 'merge', sha: merge }, { side: 'base', sha: base }] };
  appendFileSync(GITHUB_OUTPUT, 'matrix=' + JSON.stringify(matrix) + '\n');
  return `Repeating ${paths.length - manual.length} files at ${merge} and ${base}, shortest first. A second round is optional. Reader: ${line}.`;
}

appendFileSync(GITHUB_STEP_SUMMARY, (await plan()) + '\n');
