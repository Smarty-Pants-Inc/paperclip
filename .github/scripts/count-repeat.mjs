// Select files once for the entire count. The signer recomputes the set from
// the completed attempt; repeat outcomes are never inputs to the count.
const vitest = /^(?:[\w@-][\w.@-]*\/)*[\w@-][\w.@-]*\.(?:test|spec)\.[cm]?[jt]sx?$/;
const caseName = title => title.slice(title.indexOf(' > ') + 3);
const isTest = row => !row.suite && vitest.test(row.file) && row.title.includes(' > ') &&
  !row.title.includes(' › ') && !/^tests\/(?:e2e|browser)\//.test(row.file);

export function planFiles(rows) {
  return [...new Set(rows.filter(isTest).map(row => row.file))].sort();
}

export function batches(files) {
  if (!files.length || files.length > 40) return [];
  // Three workers per revision, one wave. Each file skips one worker and
  // runs once on each of the other two, in separate checkouts.
  const groups = [0, 1, 2].map(skip => files.filter((_, i) => i % 3 !== skip)).filter(group => group.length);
  return groups.map((paths, i) => ({ id: i + 1, files: paths,
    rust: paths.some(path => /^(server|packages\/paperclip-runner)\//.test(path)) }));
}

export const repeatPrefix = 'suite / repeat / ';

// Only read the worker's own records, not the child output prefixed with "| ".
// A missing, clipped or contradictory file contributes no hint for that leg.
function readBatch(job, sha, files) {
  if (job?.status !== 'completed' || job.conclusion !== 'success' || job.logError || !job.log) return;
  const results = new Map();
  let checkout = false;
  let file;
  let cases;
  let incomplete;
  for (const raw of job.log.split('\n')) {
    const line = raw.replace(/^\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z /, '').replace(/\r$/, '');
    if (!line.startsWith('COUNT ')) continue;
    if (line === 'COUNT checkout ' + sha && !checkout) {
      checkout = true;
    } else if (checkout && !file && line.startsWith('COUNT file ')) {
      file = line.slice('COUNT file '.length);
      if (file !== files[results.size]) return;
      cases = new Map();
      incomplete = false;
    } else if (file && line === 'COUNT clipped') {
      incomplete = true;
    } else if (file && line.startsWith('COUNT case ')) {
      const item = JSON.parse(line.slice('COUNT case '.length));
      if (!Array.isArray(item) || item.length !== 2 || typeof item[0] !== 'string' || !item[0]) return;
      const [name, status] = item;
      if (cases.has(name) || !['passed', 'failed'].includes(status)) incomplete = true;
      cases.set(name, status);
    } else if (file && line.startsWith('COUNT end ')) {
      const complete = !incomplete && cases.size && line === 'COUNT end ' + cases.size;
      results.set(file, complete ? cases : undefined);
      file = undefined;
    } else return;
  }
  if (!file && results.size === files.length) return results;
}

function collect(files, { jobs, commits }) {
  if (files.length > 40) throw Error('Over 40 files; investigate the count');
  const plans = jobs.filter(j => j.name === repeatPrefix + 'Plan');
  const plan = plans[0];
  const start = Date.parse(plan?.started_at);
  if (plans.length !== 1 || !Number.isFinite(start) || plan.status !== 'completed' ||
      plan.conclusion !== 'success' || plan.logError || !plan.log) throw Error('Missing or incomplete repeat plan');
  if (!files.length) {
    const idle = jobs.find(j => j !== plan);
    if (jobs.length !== 2 || idle?.name.trimEnd() !== repeatPrefix + 'Vitest  batch' ||
        idle.status !== 'completed' || idle.conclusion !== 'skipped' || !Array.isArray(idle.steps) || idle.steps.length ||
        !/^([\dT:.-]+Z )?COUNT no Vitest files to repeat\r?$/m.test(plan.log)) {
      throw Error('Unexpected skip or no proof of an empty repeat plan');
    }
    jobs = plans;
  }
  if (jobs.some(j => !(Date.parse(j.started_at) >= start && Date.parse(j.completed_at) >= Date.parse(j.started_at) &&
      Date.parse(j.completed_at) <= start + 20 * 60_000))) throw Error('Invalid repeat timing or over 20 minutes');

  const groups = batches(files);
  const runs = new Map(files.map(file => [file, []]));
  if (jobs.length !== 1 + 2 * groups.length) throw Error('Incomplete repeat matrix');
  for (const side of ['merge', 'base']) {
    for (const group of groups) {
      const match = jobs.filter(j => j.name === repeatPrefix + 'Vitest ' + side + ' batch ' + group.id);
      if (match.length !== 1) throw Error('Missing or ambiguous repeat job');
      const result = readBatch(match[0], commits[side], group.files);
      for (const file of group.files) runs.get(file).push(result?.get(file));
    }
  }
  return runs;
}

function hint(row, runs) {
  const results = isTest(row) ? runs.get(row.file) : undefined;
  const values = [0, 1, 2, 3].map(i => results?.[i]?.get(caseName(row.title)));
  const colors = values.map(value => value === 'failed' ? 'red' : value === 'passed' ? 'green' : '?');
  const label = colors.every(c => c === 'red') ? 'red in all four'
    : colors.every(c => c === 'green') ? 'green in all four'
    : colors.join() === 'red,red,green,green' ? 'red only with the change' : 'unclear';
  const title = row.file && !row.title.includes(row.file) ? row.file + ' | ' + row.title : row.title;
  return '- ' + title + ' — ' + label + ' (merge: ' + colors.slice(0, 2).join(', ') +
    '; base: ' + colors.slice(2).join(', ') + ')';
}

// Never receive or update a verdict. These colors describe executions of a
// named case, not whether their errors, assertion sites or siblings match.
export function repeatHints(own, repeats) {
  let runs = new Map();
  let problem = repeats?.problem;
  if (repeats && !problem) {
    try {
      runs = collect(planFiles(own), repeats);
      if ([...runs.values()].some(legs => legs.some(leg => !leg))) problem = 'Incomplete repeat results';
    } catch (error) {
      problem = error instanceof SyntaxError ? 'Unreadable repeat record' : error.message;
    }
  }
  const notes = own.length ? ['### Repeat hints only — decide each original failure by hand.',
    'Colors do not establish the same error. ? means no usable result.',
    ...own.map(row => hint(row, runs)), ''] : [];
  return { notes, problem };
}
