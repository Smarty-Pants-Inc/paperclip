import { readFileSync } from 'node:fs';
import { vitestProof } from './count-vitest-proof.mjs';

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

// Without a unique association between the error and its stack, keep
// multi-error and unlocated cases for a person.
function signature(row, counter, proof) {
  const name = caseName(row.title);
  const sites = proof?.sites.get(name);
  if (!sites || row.errors?.length !== 1) return;
  const { at, error } = row.errors[0];
  if (!at || !error?.trim()) return;
  const key = counter.failureKey({ file: row.file, title: name, error, at });
  if (key) return JSON.stringify([key, sites]);
}

// Only master supplies exceptions. Admission review must exclude Stop, lost
// or doubled input, credentials and other parties' data. Do not infer that
// policy from words in a title. Check the named reviewer's actual approval
// on the exact list proposal, not an assertion in the PR being counted.
const id = value => Number.isSafeInteger(value) && value > 0;
async function authors(pull, api) {
  // A PR opener can be a different person from any of the writers. GitHub
  // lists at most 250 commits here. An incomplete or unlinked list proves
  // nothing; co-author trailers do not supply verified account IDs either.
  if (!id(pull.number) || !id(pull.commits) || pull.commits > 250) return;
  const commits = JSON.parse(await api('pulls/' + pull.number + '/commits?per_page=100', '--paginate', '--slurp')).flat();
  if (commits.length !== pull.commits || new Set(commits.map(c => c.sha)).size !== pull.commits ||
      commits.at(-1).sha !== pull.head.sha || commits.some(c => !/^[a-f0-9]{40}$/.test(c.sha) ||
        !id(c.author?.id) || typeof c.commit?.message !== 'string' || /co-authored-by\s*:/i.test(c.commit.message))) return;
  return new Set(commits.flatMap(c => [c.author.id, c.committer?.id]));
}

export async function verifiedChances(pull, api) {
  const list = JSON.parse(readFileSync(new URL('./count-chance.json', import.meta.url), 'utf8'));
  const verified = [];
  if (!list.length || !id(pull.user?.id)) return verified;
  const writers = await authors(pull, api);
  if (!writers) return verified;
  for (const entry of list) {
    const { file, title, reason, proposal, approvedById } = entry;
    if (!id(proposal) || !id(approvedById) || approvedById === pull.user.id || writers.has(approvedById) ||
        typeof reason !== 'string' || !reason.trim() ||
        list.filter(e => e.file === file && e.title === title).length !== 1) continue;
    const path = 'pulls/' + proposal;
    const change = JSON.parse(await api(path));
    if (!change.merged || change.base.ref !== 'master' || !id(change.user?.id) ||
        change.user.id === approvedById || !/^[a-f0-9]{40}$/.test(change.head.sha)) continue;
    if (change.number !== proposal) continue;
    const proposers = await authors(change, api);
    if (!proposers || proposers.has(approvedById)) continue;
    const reviews = JSON.parse(await api(path + '/reviews?per_page=100', '--paginate', '--slurp')).flat();
    const last = reviews.filter(review => review.user?.id === approvedById && review.state !== 'COMMENTED').at(-1);
    if (last?.state !== 'APPROVED' || last.commit_id !== change.head.sha ||
        !['MEMBER', 'OWNER', 'COLLABORATOR'].includes(last.author_association)) continue;
    // An approval of a later, unrelated PR containing an inherited list
    // is not an approval of the entry. Require a new case on this proposal.
    if (!/^[a-f0-9]{40}$/.test(change.base.sha)) continue;
    const entries = async ref => JSON.parse(await api('contents/.github/scripts/count-chance.json?ref=' + ref,
      '-H', 'Accept: application/vnd.github.raw+json'));
    const before = await entries(change.base.sha);
    if (before.some(e => e.file === file && e.title === title)) continue;
    const approved = await entries(change.head.sha);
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
      if (!name || name !== item[0] || current.cases.has(name)) throw Error('Missing or duplicate repeat title in ' + current.file);
      current.cases.set(name, item[1]);
    } else if (line.startsWith('COUNT end ')) {
      const { file, cases, log } = current;
      const output = log.join('\n');
      const errors = counter.readFailures(output, dirs);
      const proof = vitestProof(output, dirs).get(file);
      const failed = new Set([...cases].filter(([, status]) => status === 'failed').map(([name]) => name));
      const incomplete = [...cases].filter(([, status]) => status !== 'passed' && status !== 'failed');
      const totals = [...output.matchAll(/^\s*Tests\s+.*\((\d+)\)\s*$/gm)];
      const complete = proof && !proof.invalid && cases.size === proof.cases.size &&
        [...cases].every(([name, status]) => proof.cases.get(name) === status) &&
        !current.clipped && cases.size > 0 && line === 'COUNT end ' + cases.size &&
        totals.length === 1 && Number(totals[0][1]) === cases.size && !counter.outsideErrors(output).length;
      // Never accept an arbitrary worker status as a failure signature.
      for (const [name, status] of cases) if (status !== 'passed') cases.set(name, null);
      for (const error of errors) {
        const name = caseName(error.title);
        if (!isTest(error) || error.file !== file || !failed.delete(name)) throw Error('Unmatched error in ' + file);
        cases.set(name, signature(error, counter, proof));
      }
      results.set(file, { cases, complete: complete && !failed.size, incomplete });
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
  if (!files.length) {
    const inactive = jobs.filter(j => j.name !== repeatPrefix + 'Plan');
    if (inactive.length !== 1 || inactive[0].status !== 'completed' || inactive[0].conclusion !== 'skipped' ||
        inactive[0].name.trimEnd() !== repeatPrefix + 'Vitest  batch' ||
        !/^([\dT:.-]+Z )?COUNT no Vitest files to repeat\r?$/m.test(plans[0].log ?? '')) {
      throw Error('Unexpected skip or no proof of an empty repeat plan');
    }
    jobs = plans;
  }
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

// Keep evidence from one complete original invocation per file. The reader
// combines errors across jobs; do not splice together their case lists.
function originalFiles(files, rows, { counter, known, dirs, suite = [] }) {
  const original = new Map(files.map(file => [file, { failures: new Map() }]));
  function remember(row) {
    const info = original.get(row.file);
    if (!info || !isTest(row)) return;
    const name = caseName(row.title);
    const previous = info.failures.get(name);
    if (previous && previous.title !== row.title) info.ambiguous = true;
    info.failures.set(name, row);
  }
  const review = [...known.standing, ...(known.intermittent ?? [])].filter(entry => entry.reviewOnly);
  if (!original.size) return original;
  for (const job of suite) {
    if (job.conclusion !== 'failure' || job.logError || known.summaryJobs.includes(job.name)) continue;
    const reports = vitestProof(job.log, dirs);
    for (const row of counter.readFailures(job.log, dirs)) {
      const info = original.get(row.file);
      if (!info || !isTest(row)) continue;
      const proof = reports.get(row.file);
      if (!proof || proof.invalid || proof.cases.get(caseName(row.title)) !== 'failed' ||
          (info.proof && info.proof !== proof)) info.ambiguous = true;
      info.proof = proof;
      remember(row);
    }
  }
  for (const row of rows) remember(row);
  for (const [file, info] of original) {
    for (const [name, row] of info.failures) {
      if (!signature(row, counter, info.proof)) info.ambiguous = true;
      if (review.some(entry => entry.file === file && caseName(counter.plain(entry.title)) === name)) info.review = true;
    }
  }
  return original;
}

// Prove the entire file before clearing any of its failures. A passing
// neighbour is not evidence for a missing, skipped or inconsistent case.
function compareFile(file, runs, original, counter) {
  const problems = new Map();
  const owned = new Set();
  const line = new Set();
  for (const run of runs ?? []) {
    for (const [name] of run.incomplete) problems.set(name, 'No repeat result: ' + file + ' > ' + name);
  }
  if (original.review || original.ambiguous || !original.proof || runs?.length !== 4 || runs.some(run => !run.complete)) {
    const reason = original.review ? 'Review-only failure' : 'Incomplete or ambiguous original or repeat evidence';
    problems.set(null, reason + ': ' + file);
    return { problems, owned, line };
  }
  const names = original.proof.cases;
  for (const run of runs) {
    for (const name of run.cases.keys()) {
      if (!names.has(name)) problems.set(name, 'Unexpected repeat case: ' + file + ' > ' + name);
    }
  }
  for (const name of names.keys()) {
    const outcomes = runs.map(run => run.cases.get(name));
    if (outcomes.every(value => value === 'passed')) continue;
    const row = original.failures.get(name);
    const key = row && signature(row, counter, original.proof);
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
  try {
    results = collect(jobs, files, commits, source);
    if (files.length) {
      const elapsed = Math.max(...jobs.map(j => Date.parse(j.completed_at))) - Math.min(...jobs.map(j => Date.parse(j.started_at)));
      notes.push(`Repeated ${files.length} file${files.length === 1 ? '' : 's'} in ${Math.ceil(elapsed / 1000)} seconds. Merge ${commits.merge}; base ${commits.base}.`);
    }
  } catch (error) {
    verdict.unread.push('Check repeats: ' + error.message);
  }
  const initial = verdict.own;
  let chanceCandidates = 0;
  // Repeats have no authority over browser, suite or job failures.
  verdict.own = initial.filter(row => !isTest(row));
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
      } else if (source.ownTests.includes(file) || !signature(row, counter, info.proof)) {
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
