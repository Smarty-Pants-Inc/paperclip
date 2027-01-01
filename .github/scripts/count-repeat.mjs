// Select files once for the entire count. The signer recomputes the set from
// the completed attempt; the partial plan is not permission to clear a red.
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

// Match the whole failure, including all the assertions under one title.
// A selected run can omit the project prefix in Vitest's displayed name.
function signature(row, counter) {
  if (!row.errors?.length || row.errors.some(e => !e.at || !e.error?.trim())) return;
  const keys = row.errors.map(e => counter.failureKey({
    file: row.file, title: caseName(row.title), error: e.error, at: e.at,
  }));
  if (keys.every(Boolean)) return JSON.stringify([...new Set(keys)].sort());
}

// Never automatically clear a Stop, lost delivery or duplicate execution.
// Use the file and assertion too: parameterized titles can omit the subject.
function manual(row, known) {
  // The two-server continuation guard can report two runs without using
  // the word "twice". Keep its no-replay suite with a person.
  if (row.file === 'server/src/__tests__/resolved-no-provider-hold.fork.integration.test.ts') return true;
  const text = [row.file, row.title, ...row.errors.flatMap(e => [e.at, e.error])].join(' ');
  return row.reviewOnly || [...known.standing, ...(known.intermittent ?? []), ...(known.open ?? [])]
    .some(item => item.reviewOnly && item.title === row.title) ||
    /expect\(runs\)\.toHaveLength\(1\)|stop|cancel|abort|interrupt|steer|messag|deliver|undelivered|lost (?:input|turn)|not (?:sent|received)|dropped (?:input|turn)|twice|double|duplicat|more than once|(?:exactly|only|at most) once|(?:another|second|two) (?:start|launch|run|execution|turn)|re-?execut/i.test(text);
}

// The selected worker prefixes child output with "| ". The other lines here
// are its own per-file boundaries and per-case JSON, not shell commands.
function evidence(job, sha, files, { counter, dirs }) {
  const results = new Map();
  let current;
  let checkout;
  for (const raw of job.log.split('\n')) {
    const line = raw.replace(/^\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z /, '').replace(/\r$/, '');
    if (line.startsWith('| ')) {
      if (current) current.log.push(line.slice(2));
    } else if (line === 'COUNT clipped' && current) {
      current.clipped = true;
    } else if (line.startsWith('COUNT checkout ')) {
      if (checkout || line !== 'COUNT checkout ' + sha) throw Error('Wrong repeat checkout');
      checkout = true;
    } else if (line.startsWith('COUNT file ')) {
      const file = line.slice('COUNT file '.length);
      if (!checkout || current || file !== files[results.size]) throw Error('Unexpected repeat file');
      current = { file, cases: [], log: [] };
    } else if (line.startsWith('COUNT case ')) {
      const [name, status] = JSON.parse(line.slice('COUNT case '.length));
      current.cases.push({ name: counter.plain(name), status });
    } else if (line.startsWith('COUNT end ')) {
      const { file, cases, log } = current;
      const output = log.join('\n');
      const errors = counter.readFailures(output, dirs);
      const failed = cases.filter(c => c.status === 'failed');
      const complete = !current.clipped && line === 'COUNT end ' + cases.length && cases.length > 0 &&
        !counter.outsideErrors(output).length && errors.length === failed.length &&
        errors.every(f => !f.suite && f.file === file && failed.some(c => c.name === caseName(f.title)));
      results.set(file, complete ? { cases, errors } : null);
      current = null;
    }
  }
  if (current || results.size !== files.length) throw Error('Incomplete repeat log');
  return results;
}

function outcome(row, result, counter) {
  if (!result) return;
  const name = caseName(row.title);
  const named = result.cases.filter(c => c.name === name);
  if (named.length !== 1) return;
  const failures = result.errors.filter(f => caseName(f.title) === name);
  if (named[0].status === 'passed' && !failures.length) return 'passed';
  if (named[0].status === 'failed' && failures.length === 1) return signature(failures[0], counter);
}

export const repeatPrefix = 'suite / repeat / ';

function collect(jobs, files, commits, source) {
  if (files.length > 40) throw Error('Over 40 files; the count needs investigation');
  const plans = jobs.filter(j => j.name === repeatPrefix + 'Plan');
  const start = Date.parse(plans[0]?.started_at);
  if (plans.length !== 1 || !Number.isFinite(start)) throw Error('Missing repeat plan');
  if (jobs.some(j => !(Date.parse(j.started_at) >= start && Date.parse(j.completed_at) >= Date.parse(j.started_at) &&
      Date.parse(j.completed_at) <= start + 20 * 60_000))) throw Error('Invalid repeat timing or over 20 minutes');
  if (jobs.some(j => j.status !== 'completed' || j.conclusion !== 'success' || !j.log || j.logError)) {
    throw Error('A repeat was interrupted or could not be read');
  }
  const runs = new Map(files.map(file => [file, []]));
  const groups = batches(files);
  if (jobs.length !== 1 + 2 * groups.length) throw Error('Incomplete repeat matrix');
  for (const side of ['merge', 'base']) {
    for (const group of groups) {
      const match = jobs.filter(j => j.name === repeatPrefix + `Vitest ${side} batch ${group.id}`);
      if (match.length !== 1) throw Error('Missing or ambiguous repeat job');
      const result = evidence(match[0], commits[side], group.files, source);
      for (const file of group.files) runs.get(file).push(result.get(file));
    }
  }
  return runs;
}

export function resolveRepeats(verdict, jobs, commits, source) {
  const { counter, known } = source;
  const files = planFiles(verdict.own);
  const notes = [];
  let results = new Map();
  if (!files.length && (jobs.filter(j => j.name === repeatPrefix + 'Plan').length !== 1 ||
      jobs.some(j => j.name === repeatPrefix + 'Plan' ? j.conclusion !== 'success' || j.logError : j.conclusion !== 'skipped'))) {
    verdict.unread.push('Unexpected or incomplete repeat plan.');
  }
  if (files.length) {
    try {
      results = collect(jobs, files, commits, source);
      const elapsed = Math.max(...jobs.map(j => Date.parse(j.completed_at))) - Math.min(...jobs.map(j => Date.parse(j.started_at)));
      notes.push(`Repeated ${files.length} files in ${Math.ceil(elapsed / 1000)} seconds. Merge ${commits.merge}; base ${commits.base}.`);
    } catch (error) {
      verdict.unread.push('Check repeats: ' + error.message);
    }
  }
  const original = verdict.own;
  verdict.own = [];
  for (const row of original) {
    // A policy/build failure with no test case is still a failure.
    if (!row.file || row.suite) {
      verdict.own.push(row);
      continue;
    }
    const key = isTest(row) && signature(row, counter);
    const outcomes = results.get(row.file)?.map(run => outcome(row, run, counter));
    if (!key || manual(row, known) || outcomes?.length !== 4 || !outcomes.every(Boolean)) {
      verdict.unread.push('Read by hand: ' + row.title);
      continue;
    }
    const [a, b, c, d] = outcomes;
    if (a === key && b === key && c === 'passed' && d === 'passed') verdict.own.push(row);
    else if (source.ownTests.includes(row.file)) verdict.unread.push('The change edits this test: ' + row.title);
    else if (a === 'passed' && b === 'passed' && c === d) notes.push('Chance (passed twice): ' + row.title);
    else if (a === key && b === key && c === key && d === key) notes.push('Same error on the line: ' + row.title);
    else verdict.unread.push('Inconsistent repeats: ' + row.title);
  }
  if (original.length && verdict.state === 'failure' && !verdict.own.length) {
    verdict.state = verdict.unread.length || verdict.notRun.length ? 'pending' : 'success';
  }
  return notes;
}
