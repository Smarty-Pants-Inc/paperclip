import { readFileSync } from 'node:fs';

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

// Only master supplies exceptions. Admission review must exclude Stop, lost
// or doubled input, credentials and other parties' data. Do not infer that
// policy from words in a title. Check the named reviewer's actual approval
// on the exact list proposal, not an assertion in the PR being counted.
const id = value => Number.isSafeInteger(value) && value > 0;
export async function verifiedChances(pull, api) {
  const list = JSON.parse(readFileSync(new URL('./count-chance.json', import.meta.url), 'utf8'));
  const verified = [];
  if (!id(pull.user?.id)) return verified;
  for (const entry of list) {
    const { file, title, reason, proposal, approvedById } = entry;
    if (!id(proposal) || !id(approvedById) || approvedById === pull.user.id ||
        typeof reason !== 'string' || !reason.trim() ||
        list.filter(e => e.file === file && e.title === title).length !== 1) continue;
    const path = 'pulls/' + proposal;
    const change = JSON.parse(await api(path));
    if (!change.merged || change.base.ref !== 'master' || !id(change.user?.id) ||
        change.user.id === approvedById || !/^[a-f0-9]{40}$/.test(change.head.sha)) continue;
    const reviews = JSON.parse(await api(path + '/reviews?per_page=100', '--paginate', '--slurp')).flat();
    const last = reviews.filter(review => review.user?.id === approvedById && review.state !== 'COMMENTED').at(-1);
    if (last?.state !== 'APPROVED' || last.commit_id !== change.head.sha ||
        !['MEMBER', 'OWNER', 'COLLABORATOR'].includes(last.author_association)) continue;
    const approved = JSON.parse(await api('contents/.github/scripts/count-chance.json?ref=' + change.head.sha,
      '-H', 'Accept: application/vnd.github.raw+json'));
    if (approved.some(e => e.file === file && e.title === title && e.reason === reason &&
        e.proposal === proposal && e.approvedById === approvedById)) verified.push(entry);
  }
  return verified;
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
      current = { file, cases: new Map(), log: [] };
    } else if (line.startsWith('COUNT case ')) {
      const item = JSON.parse(line.slice('COUNT case '.length));
      if (!Array.isArray(item) || item.length !== 2 || typeof item[0] !== 'string') throw Error('Invalid repeat case');
      const name = counter.plain(item[0]);
      if (!name || current.cases.has(name)) throw Error('Missing or duplicate repeat title in ' + current.file);
      current.cases.set(name, item[1]);
    } else if (line.startsWith('COUNT end ')) {
      const { file, cases, log } = current;
      const output = log.join('\n');
      const errors = counter.readFailures(output, dirs);
      const failed = new Set([...cases].filter(([, status]) => status === 'failed').map(([name]) => name));
      const totals = [...output.matchAll(/^\s*Tests\s+.*\((\d+)\)\s*$/gm)];
      const complete = !current.clipped && cases.size > 0 && line === 'COUNT end ' + cases.size &&
        totals.length === 1 && Number(totals[0][1]) === cases.size && !counter.outsideErrors(output).length;
      // Never accept an arbitrary worker status as a failure signature.
      for (const [name, status] of cases) if (status !== 'passed') cases.set(name, null);
      for (const error of errors) {
        const name = caseName(error.title);
        if (!isTest(error) || error.file !== file || !failed.delete(name)) throw Error('Unmatched error in ' + file);
        cases.set(name, signature(error, counter));
      }
      results.set(file, complete && !failed.size ? cases : null);
      current = null;
    }
  }
  if (current || results.size !== files.length) throw Error('Incomplete repeat log');
  return results;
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

// Use the original failures, not a lookup by title in an exceptions list.
// Also preserve the file totals and any verbose case names the first run
// printed, so removing the same sibling on all four workers cannot clear it.
function originalFiles(files, rows, { counter, known, dirs, suite = [] }) {
  const original = new Map(files.map(file => [file, { names: new Set(), totals: new Set(), failures: new Map() }]));
  function remember(row) {
    const file = original.get(row.file);
    if (!file || !isTest(row)) return;
    const name = caseName(row.title);
    file.names.add(name);
    const previous = file.failures.get(name);
    if (previous && previous.title !== row.title) file.ambiguous = true;
    file.failures.set(name, row);
  }
  for (const job of suite) {
    if (job.conclusion !== 'failure' || job.logError || known.summaryJobs.includes(job.name)) continue;
    for (const row of counter.readFailures(job.log, dirs)) remember(row);
    const text = job.log.replace(/\x1b\[[0-9;]*m/g, '').replace(/^\uFEFF?[\dT:.-]+Z /gm, '');
    for (const line of text.split('\n')) {
      const hit = /^\s*[✓❯✘×↓]\s+(?:(\S+)\s+)?(\S+\.(?:test|spec)\.\w+) (?:\((\d+) tests?\b|> (.+))/.exec(line);
      if (!hit) continue;
      const [, project, path, total, title] = hit;
      const full = [dirs[project], path].filter(Boolean).join('/');
      for (const [file, info] of original) {
        if (file !== full && !(!project && file.endsWith('/' + path))) continue;
        if (total) info.totals.add(Number(total));
        else info.names.add(counter.plain(title.replace(/\s+[\d.]+m?s\s*$/, '')));
      }
    }
  }
  // The reader merges all errors for a title across the original jobs.
  for (const row of rows) remember(row);
  return original;
}

// Prove the entire file before clearing any of its failures. A passing
// neighbour is not evidence for a missing, skipped or inconsistent case.
function compareFile(file, runs, original, counter) {
  const problems = new Map();
  const owned = new Set();
  const line = new Set();
  if (original.ambiguous || runs?.length !== 4 || runs.some(run => !run)) {
    problems.set(null, 'Incomplete or ambiguous repeats: ' + file);
    return { problems, owned, line };
  }
  const names = new Set([...original.names, ...runs.flatMap(run => [...run.keys()])]);
  if ([...original.totals].some(n => n !== names.size)) problems.set(null, 'Test count changed: ' + file);
  for (const name of names) {
    const outcomes = runs.map(run => run.get(name));
    if (outcomes.every(value => value === 'passed')) continue;
    const row = original.failures.get(name);
    const key = row && signature(row, counter);
    if (key && outcomes.every(value => value === key)) {
      line.add(name);
      continue;
    }
    const [a, b, c, d] = outcomes;
    if (key && a === key && b === key && c === 'passed' && d === 'passed') owned.add(name);
    else problems.set(name, 'Read incomplete or different results: ' + file + ' > ' + name);
  }
  return { problems, owned, line };
}

export function resolveRepeats(verdict, jobs, commits, source) {
  const { counter } = source;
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
      notes.push(`Repeated ${files.length} file${files.length === 1 ? '' : 's'} in ${Math.ceil(elapsed / 1000)} seconds. Merge ${commits.merge}; base ${commits.base}.`);
    } catch (error) {
      verdict.unread.push('Check repeats: ' + error.message);
    }
  }
  const initial = verdict.own;
  let chanceCandidates = 0;
  verdict.own = initial.filter(row => !row.file || row.suite);
  for (const row of initial.filter(row => row.file && !row.suite && !isTest(row))) {
    verdict.unread.push('Read by hand: ' + row.title);
  }
  const original = originalFiles(files, [...(verdict.open ?? []), ...initial], source);
  for (const [file, info] of original) {
    const candidates = initial.filter(row => isTest(row) && row.file === file);
    const { problems, owned, line } = compareFile(file, results.get(file), info, counter);
    verdict.unread.push(...problems.values());
    for (const name of owned) {
      const row = info.failures.get(name);
      if (candidates.includes(row)) verdict.own.push(row);
      else verdict.unread.push('New merge failure during repeat: ' + file + ' > ' + name);
    }
    for (const row of candidates) {
      const name = caseName(row.title);
      const label = file + ' > ' + name;
      if (owned.has(name) || problems.has(name)) continue;
      if (problems.size || owned.size) {
        verdict.unread.push('Cannot clear the whole file: ' + label);
      } else if (source.ownTests.includes(file) || !signature(row, counter)) {
        verdict.unread.push('Check changed or unverified test: ' + row.title);
      } else if (line.has(name)) {
        verdict.open.push(row);
      } else {
        chanceCandidates++;
        const exact = file + ' | ' + row.title;
        if (source.approvals?.some(e => e.file === file && e.title === row.title)) {
          notes.push('Approved chance (four passes): ' + exact);
        } else {
          verdict.unread.push('Chance candidate (four passes, not approved): ' + exact);
        }
      }
    }
  }
  if (initial.length && verdict.state === 'failure' && !verdict.own.length) {
    verdict.state = verdict.unread.length || verdict.notRun.length ? 'pending' : 'success';
  }
  notes.push('Chance candidates with four complete passes: ' + chanceCandidates);
  return notes;
}
