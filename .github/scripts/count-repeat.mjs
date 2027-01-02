import { inventory } from './repeat-inventory.mjs';

// Select files once for the entire count. The signer recomputes the set from
// the completed attempt; repeat outcomes are never inputs to the count.
const vitest = /^(?:[\w@-][\w.@-]*\/)*[\w@-][\w.@-]*\.(?:test|spec)\.[cm]?[jt]sx?$/;
const caseName = title => title.slice(title.indexOf(' > ') + 3);
const isTest = row => !row.suite && vitest.test(row.file) && row.title.includes(' > ') &&
  !row.title.includes(' › ') && !/^tests\/(?:e2e|browser)\//.test(row.file);

export function planFiles(rows) {
  return [...new Set(rows.filter(isTest).map(row => row.file))].sort();
}

export function schedule(rows, jobs, dirs, estimates = {}) {
  const files = planFiles(rows);
  const data = inventory(files, jobs, dirs, estimates);
  const cost = file => data.get(file).ms || Infinity;
  const manual = files.filter(file => data.get(file).ms > 480_000);
  const selected = files.filter(file => !manual.includes(file)).sort((a, b) => cost(a) - cost(b));
  // Distribute a single shortest-first pass over up to three workers per side.
  const groups = files.length > 40 ? [] : [0, 1, 2]
    .map(slot => selected.filter((_, i) => i % 3 === slot)).filter(paths => paths.length)
    .map((paths, i) => ({ id: i + 1, files: paths,
      rust: paths.some(path => /^(server|packages\/paperclip-runner)\//.test(path)) }));
  return { files, data, manual, groups };
}

export const repeatPrefix = 'suite / repeat / ';

// Keep only closed file records, even if a later file or round was cut off.
// Child output is prefixed with "| " and cannot start a record.
function readBatch(job, sha, files, problems) {
  const pass = [new Map(), new Map()];
  const incomplete = () => problems.add('Incomplete repeat: ' + job.name);
  if (job.status !== 'completed' || job.conclusion !== 'success' || job.logError || !job.log) incomplete();
  const lines = (job.log ?? '').replace(/^\uFEFF?[\dT:.-]+Z /gm, '').replace(/\r$/gm, '').split('\n');
  let current;
  let checkout = false;
  let round = 0;
  try {
    for (const line of lines) {
      if (!line.startsWith('COUNT ')) continue;
      const results = pass[round];
      if (!checkout && line === 'COUNT checkout ' + sha) {
        checkout = true;
      } else if (checkout && !current && !round && results.size === files.length && line === 'COUNT second ' + sha) {
        round = 1;
      } else if (checkout && !current && line.startsWith('COUNT file ')) {
        const file = line.slice('COUNT file '.length);
        if (file !== files[results.size]) throw Error();
        current = { file, cases: new Map() };
      } else if (current && line === 'COUNT clipped') {
        current.invalid = true;
      } else if (current && line.startsWith('COUNT case ')) {
        let item;
        try {
          item = JSON.parse(line.slice('COUNT case '.length));
        } catch {
          current.invalid = true;
          continue;
        }
        if (!Array.isArray(item) || item.length !== 2 || typeof item[0] !== 'string' || !item[0] ||
            current.cases.has(item[0]) || !['passed', 'failed', 'skipped'].includes(item[1])) {
          current.invalid = true;
        } else current.cases.set(item[0], item[1]);
      } else if (current && /^COUNT end -?\d+$/.test(line)) {
        // A closed invalid record consumes its planned slot, never its
        // neighbour's. Without a boundary we cannot safely advance.
        const { file, cases, invalid } = current;
        const valid = !invalid && cases.size && line === 'COUNT end ' + cases.size;
        if (!valid) problems.add('No result: ' + file + ' in ' + job.name);
        results.set(file, valid ? cases : undefined);
        current = undefined;
      } else throw Error();
    }
  } catch {
    incomplete();
  }
  if (current || pass[0].size !== files.length) incomplete();
  return pass;
}

function collect({ files, groups }, { jobs, commits }, runs, problems) {
  if (files.length > 40) throw Error('Over 40 files; investigate the count');
  const plans = jobs.filter(j => j.name === repeatPrefix + 'Plan');
  const plan = plans[0];
  const start = Date.parse(plan?.started_at);
  if (plans.length !== 1 || !Number.isFinite(start) || plan.status !== 'completed' ||
      plan.conclusion !== 'success' || plan.logError || !plan.log) throw Error('Missing or incomplete repeat plan');
  if (!groups.length) {
    const idle = jobs.find(j => j !== plan);
    if (jobs.length !== 2 || idle?.name.trimEnd() !== repeatPrefix + 'Vitest  batch' ||
        idle.status !== 'completed' || idle.conclusion !== 'skipped' || !Array.isArray(idle.steps) || idle.steps.length ||
        !/^([\dT:.-]+Z )?COUNT no Vitest files to repeat\r?$/m.test(plan.log)) {
      throw Error('Unexpected skip or no proof of an empty repeat plan');
    }
    jobs = plans;
  }
  if (jobs.some(j => !(Date.parse(j.started_at) >= start && Date.parse(j.completed_at) >= Date.parse(j.started_at)))) {
    throw Error('Invalid repeat timing');
  }
  if (jobs.some(j => Date.parse(j.completed_at) > start + 1_200_000)) {
    problems.add('Repeat exceeded 1,200 seconds');
  }

  if (jobs.length !== 1 + 2 * groups.length) problems.add('Incomplete repeat matrix');
  for (const side of ['merge', 'base']) {
    for (const group of groups) {
      const name = repeatPrefix + 'Vitest ' + side + ' batch ' + group.id;
      const match = jobs.filter(j => j.name === name);
      if (match.length !== 1) {
        problems.add('Missing or ambiguous repeat job: ' + name);
        continue;
      }
      const [first, second] = readBatch(match[0], commits[side], group.files, problems);
      for (const file of group.files) {
        const offset = side === 'merge' ? 0 : 2;
        runs.get(file)[offset] = first.get(file);
        // In a stopped or late job keep the first, closed file records.
        if (match[0].conclusion === 'success' && !match[0].logError &&
            Date.parse(match[0].completed_at) <= start + 1_200_000) {
          runs.get(file)[offset + 1] = second.get(file);
        }
      }
    }
  }
}

function hint(title, results = [], name) {
  const values = [0, 1, 2, 3].map(i => results[i]?.get(name));
  const color = value => value === 'failed' ? 'red' : value === 'passed' ? 'green' : value ?? 'no result';
  const finished = i => ['failed', 'passed'].includes(values[i]);
  const once = finished(0) && finished(2);
  const twice = once && finished(1) && finished(3);
  const show = results[1] || results[3];
  const colors = (show ? values : [values[0], values[2]]).map(color);
  const label = colors.every(c => c === 'red') ? (twice ? 'red in all four' : 'red in both')
    : colors.every(c => c === 'green') ? (twice ? 'green in all four' : 'green in both')
    : ['red,red,green,green', 'red,green'].includes(colors.join()) ? 'red only with the change' : 'unclear';
  const split = colors.length / 2;
  return '- ' + title + ' — ' + (twice ? 'twice' : once ? 'once' : 'incomplete') + ': ' + label +
    ' (merge: ' + colors.slice(0, split).join(', ') + '; base: ' + colors.slice(split).join(', ') + ')';
}

// Check names from original green and red jobs as well as all readable
// repeats. A second round that was never started is not a missing case.
function caseHints(own, runs, data, problems, plain) {
  const original = new Map();
  const ambiguous = new Set();
  for (const row of own.filter(isTest)) {
    if (!original.has(row.file)) original.set(row.file, new Set());
    original.get(row.file).add(caseName(row.title));
  }
  const others = [];
  for (const [file, legs] of runs) {
    const reported = legs.filter(Boolean);
    if (!reported.length) continue;
    const info = data.get(file);
    const names = new Set([...info.names, ...original.get(file), ...reported.flatMap(leg => [...leg.keys()])]);
    // The reader normalizes headings; the worker retains exact Vitest titles.
    // A second spelling can make an exact match refer to the wrong neighbour.
    for (const name of names) {
      const key = plain(name);
      if (key !== name && original.get(file).has(key)) ambiguous.add(file + ' > ' + key);
    }
    for (const name of names) {
      if (ambiguous.has(file + ' > ' + plain(name))) continue;
      if (reported.every(leg => leg.get(name) === 'passed')) continue;
      const title = file + ' > ' + name;
      if (reported.some(leg => !leg.has(name) || leg.get(name) === 'skipped')) {
        problems.add('Missing or skipped repeat case: ' + title);
      }
      if (!original.get(file).has(name)) others.push(hint(title, legs, name));
    }
    if (info.total > names.size) problems.add('Unidentified original cases: ' + file + ' (' + (info.total - names.size) + ')');
  }
  const lines = own.map(row => {
    const title = row.file && !row.title.includes(row.file) ? row.file + ' | ' + row.title : row.title;
    if (!isTest(row)) return hint(title);
    const name = caseName(row.title);
    if (ambiguous.has(row.file + ' > ' + name)) {
      problems.add('Ambiguous repeat title: ' + title);
      return hint(title);
    }
    return hint(title, runs.get(row.file), name);
  });
  if (others.length) lines.push('', 'Other cases observed (not added to OWN):', ...others);
  return lines;
}

// Never receive or update a verdict. Original failures stay in the count.
export function repeatHints(own, repeats, jobs, dirs, estimates, plain) {
  const problems = new Set();
  const runs = new Map();
  const plan = schedule(own, jobs, dirs, estimates);
  if (repeats?.problem) problems.add(repeats.problem);
  else if (repeats) {
    for (const group of plan.groups) for (const file of group.files) runs.set(file, []);
    try {
      collect(plan, repeats, runs, problems);
    } catch (error) {
      problems.add(error.message);
    }
  }
  const notes = own.length ? ['### Repeat hints only — decide each original failure by hand.',
    'Colors apply to one case, not a whole file or the cause.',
    ...plan.manual.map(file => 'Read by hand (over 480 seconds): ' + file),
    ...caseHints(own, runs, plan.data, problems, plain), ''] : [];
  return { notes, problems: [...problems] };
}
