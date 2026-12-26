// Signs `review-trial` on the head of a pull request into fix-line or future-line. review-sign.yml runs this file as it stands
// on `master`. It only asks GitHub's API: it never fetches or runs a file of a pull request.
import { readFileSync } from 'node:fs';

const LINES = ['fix-line', 'future-line'];
// The two reviews: the check's name, and the App that has to have written it.
const FIRST = { name: 'Paperclip Review', app: 6092669 };
const SECOND = { name: 'Paperclip Review (second reader)', app: 6340618 };
// What needs the second reader too: changes to credentials and access, by path or title, and the files of the full run and its count.
// The last two are those of `second_reader_for_the_count` in .mergify.yml.
const CREDENTIAL_FILE = /(secret|credential|oauth|api[-_]?key|redact|organization-grant|connection-access|tool-access|tool-gateway|authorization|permission|trust-preset|provider-input)/i;
const CREDENTIAL_TITLE = /(secret|credential|redact|mask|oauth|api[-_]?key|token)/i;
const COUNT_FILE = /^(\.github\/(workflows\/(fix-line-ci|count-start|count-sign)\.yml$|actions\/)|scripts\/(ci|ci-profile)\/)/;
// The programs that the full run starts by name, itself or through package.json.
const COUNT_PROGRAM = /^(\.github\/scripts\/(check-lockfile-release-age|check-pr-migration-order|check-refresh-report-proof|lockfile-trust)|tests\/runner-e2e\/(run-unit|source-sdk-public-inputs)|scripts\/(check-(docker-deps-stage|module-boundaries|no-git-push|node-version-policy|query-error-rendering|release-package-bootstrap|test-budget)|ci-typecheck-lane|e2e-shard|ensure-(plugin-build-deps|workspace-package-links)|release-package-map|run-(typecheck-build-gaps|vitest-stable)|runner-(debug|release)-crate-cache|test-sandbox-providers|typecheck-test-(programs|projects)))\.mjs$|^scripts\/(release|server-boot-smoke)\.sh$/;
// The second reader may not read what its own model wrote. This label says that another one did. Without it, or without a
// second reader, somebody else has to have read the change: see secondReading.
const secondReaderMayRead = (pull) => pull.labels.some((label) => label.name === 'writer/gpt-6.3');
// The user of our own App, by its number. Anybody may comment here, so nobody else's comment counts.
const OURS = 333979660;

const { GITHUB_API_URL, GITHUB_REPOSITORY, GH_TOKEN, RUN_URL } = process.env;
const REVIEW = 'review-trial';
const countName = (line) => line === 'future-line' ? 'ci-count-trial-future-line' : 'ci-count-trial';

async function call(path, body) {
  for (let attempt = 1; ; attempt++) {
    const answer = await fetch(`${GITHUB_API_URL}/repos/${GITHUB_REPOSITORY}${path}`, {
      method: body ? 'POST' : 'GET',
      headers: { authorization: `Bearer ${GH_TOKEN}`, accept: 'application/vnd.github+json' },
      body: body && JSON.stringify(body),
    });
    if (answer.ok) return answer.json();
    const text = `${body ? 'POST' : 'GET'} ${path}: ${answer.status} ${await answer.text()}`;
    if (answer.status < 500 || attempt === 3) throw Object.assign(new Error(text), { status: answer.status });
    await new Promise((resolve) => setTimeout(resolve, attempt * 2000));
  }
}
async function* pages(path, key) {
  for (let page = 1; ; page++) {
    const answer = await call(`${path}${path.includes('?') ? '&' : '?'}per_page=100&page=${page}`);
    const part = key ? answer[key] : answer;
    yield* part;
    if (part.length < 100) return;
  }
}
async function list(path, key) {
  const all = [];
  for await (const one of pages(path, key)) all.push(one);
  return all;
}
const commit = (sha) => call(`/git/commits/${sha}`);
const tipOf = async (line) => (await call(`/git/ref/heads/${line}`)).object.sha;

const passed = (text) => ({ state: 'success', text });
const waits = (text) => ({ state: 'pending', text });

// Neither the opaque check id nor check.pull_requests identifies the request that started
// a review. /commits/{sha}/pulls omits closed, unmerged requests. Look across *all* bases.
// A different head now isn't enough either: it might have advanced or been replaced.
async function ambiguous(pull, started, open) {
  async function possible(other) {
    if (other.number === pull.number || Date.parse(other.created_at) > started || Date.parse(other.closed_at) < started) return false;
    if (other.head.sha === pull.head.sha) return true;
    if (Date.parse(other.updated_at) < started) return false;
    const events = await list(`/issues/${other.number}/events`);
    if (events.some((e) => ['head_ref_force_pushed', 'head_ref_restored'].includes(e.event) && Date.parse(e.created_at) >= started)) return true;
    try {
      const { status } = await call(`/compare/${pull.head.sha}...${other.head.sha}?per_page=1`);
      return status !== 'diverged' && status !== 'behind';
    } catch (error) {
      if (error.status === 404 || error.status === 422) return true; // history unavailable
      throw error;
    }
  }
  for (const other of open) if (await possible(other)) return true;
  for await (const other of pages('/pulls?state=closed&sort=updated&direction=desc')) {
    if (other.closed_at && Date.parse(other.updated_at) < started) break;
    if (await possible(other)) return true;
  }
  return false;
}

async function review({ name, app }, pull, since, open) {
  const runs = await list(`/commits/${pull.head.sha}/check-runs?check_name=${encodeURIComponent(name)}&app_id=${app}&filter=all`, 'check_runs');
  const newest = runs
    .filter((run) => run.app?.id === app && run.name === name && run.head_sha === pull.head.sha)
    .sort((a, b) => b.id - a.id)[0];
  if (newest?.status !== 'completed') return waits(`Waits for ${name}.`);
  const started = Date.parse(newest.started_at);
  if (started < since) return waits(`${name} read this head before it came to ${pull.base.ref}. It has to read it again.`);
  if (!(started > since)) return waits(`Cannot date ${name} after #${pull.number} came to ${pull.base.ref}. Request a fresh review here.`);
  if (await ambiguous(pull, started, open)) return waits(`Cannot tie ${name} to #${pull.number}. Keep this head on one pull request and request a fresh review here.`);
  const ended = { score: newest.output.title, at: newest.completed_at };
  if (newest.conclusion !== 'success') return { state: 'failure', text: `${name} hasn't passed: ${newest.output.title || newest.conclusion}.`, ...ended };
  return { ...passed(`${name} has passed.`), ...ended };
}

// "Second reading: yes for <full commit>, review <n>/5." on the pull request, as a line of its own: somebody who didn't write
// this head has read it, and it may land. It has to name this commit and the score of the newest review, and to be younger
// than that review. The newest such line for the commit counts, so "no" takes a "yes" back. A review of 2/5 or 1/5 needs the
// longer line, "Second reading: yes for <full commit>, review 2/5, let in by name.": the maintainer who decides on such a
// change has said yes to this one.
async function secondReading(pull, first) {
  const lines = (await list(`/issues/${pull.number}/comments`))
    .filter((comment) => comment.user.id === OURS && Date.parse(comment.created_at) >= Date.parse(first.at))
    .flatMap((comment) => [...comment.body.matchAll(/^Second reading: (yes|no) for ([0-9a-f]{40})(?:, review (\d\/5)(, let in by name)?)?\.?\s*$/gm)])
    .filter(([, , commit]) => commit === pull.head.sha);
  const [, answer, , score, byName] = lines.at(-1) ?? [];
  return { read: answer === 'yes' && score === first.score, byName };
}

async function whySecond(pull) {
  if (CREDENTIAL_TITLE.test(pull.title)) return 'credentials or access, by its title';
  let seen = 0;
  for await (const file of pages(`/pulls/${pull.number}/files`)) {
    seen++;
    for (const path of [file.filename, file.previous_filename ?? '']) {
      if (CREDENTIAL_FILE.test(path)) return 'credentials or access';
      if (COUNT_FILE.test(path) || COUNT_PROGRAM.test(path)) return 'the full run or its count';
    }
  }
  // GitHub lists 3,000 files at most.
  return seen < pull.changed_files ? 'more files than GitHub lists' : null;
}

// Does it take back the line's newest landing, and nothing else? Then the merged tree is the tree from before that landing.
// A head that holds the line's tip merges to its own tree, so the head's tree is the one to compare.
async function pureRevert(pull) {
  const line = pull.base.ref;
  const tip = await commit(await tipOf(line));
  if (tip.parents.length !== 2) return null; // every landing here is a merge of one pull request
  const [before, head] = await Promise.all([commit(tip.parents[0].sha), commit(pull.head.sha)]);
  if (head.tree.sha !== before.tree.sha || head.tree.sha === tip.tree.sha) return null;
  if ((await call(`/compare/${tip.sha}...${head.sha}?per_page=1`)).status !== 'ahead') return null;
  return passed(`Takes back exactly the newest landing on ${line}, ${tip.sha.slice(0, 8)}. It still has to be read.`);
}

const isQueue = (pull) => pull.user.login === 'mergify[bot]' && pull.head.ref.startsWith('mergify/merge-queue/');

// GitHub returns newest first; contexts are case insensitive.
async function latest(head, names) {
  const current = new Map();
  for await (const status of pages(`/commits/${head}/statuses`)) {
    const name = status.context.toLowerCase();
    if (names.includes(name) && !current.has(name)) current.set(name, status);
    if (current.size === names.length) break;
  }
  return current;
}

async function sourceCount(head, line) {
  const name = countName(line);
  const newest = (await latest(head, [name])).get(name);
  if (newest?.creator?.login !== 'github-actions[bot]') return 'pending';
  return newest.state === 'error' ? 'failure' : newest.state;
}

// Walk the signed first-parent chain. Each merge names its source: do not substitute
// a different request that now happens to point to the same second parent.
async function queueCopy(pull, open, watched) {
  const line = pull.base.ref;
  const inside = [];
  let at = pull.head.sha;
  do {
    const made = await commit(at);
    const own = made.verification.verified && made.committer.email === 'commit-signer@mergify.com';
    const number = Number(/^Merge of PR (\d+)$/.exec(made.message?.trim())?.[1]);
    if (!own || !number || made.parents.length !== 2) return waits(`The merge queue didn't make a recognized merge at ${at.slice(0, 8)}.`);
    const head = made.parents[1].sha;
    watched.add(head);
    const [one, ...more] = open.filter((other) => other.head.sha === head);
    if (one?.number !== number || more.length || one.base.ref !== line || isQueue(one)) {
      return waits(`The merge queue's copy of ${head.slice(0, 8)}, which isn't the head of #${number} alone into ${line}.`);
    }
    const verdict = await judge(one, open);
    if (verdict.state !== 'success') return { ...verdict, text: `The merge queue's copy of #${number}. ${verdict.text}` };
    inside.push(one);
    at = made.parents[0].sha;
  } while (!['identical', 'behind'].includes((await call(`/compare/${line}...${at}?per_page=1`)).status));

  const counts = await Promise.all(inside.map((one) => sourceCount(one.head.sha, line)));
  const state = counts.includes('failure') ? 'failure' : counts.every((s) => s === 'success') ? 'success' : 'pending';
  const sources = inside.map((one) => `#${one.number}`).join(' and ');
  return { ...passed(`The merge queue's copy of ${sources}, which passed.`), count: { state, text: `Count for ${sources} into ${line}: ${state}.` } };
}

async function judge(listed, open) {
  // The list response lacks changed_files, needed to recognize a truncated file list.
  const pull = await call(`/pulls/${listed.number}`);
  if (identity(pull) !== identity(listed)) return waits(`#${listed.number} changed. Check its current head again.`);
  const revert = await pureRevert(pull);
  if (revert) return revert;
  const moves = (await list(`/issues/${pull.number}/events`)).filter((event) => ['base_ref_changed', 'automatic_base_change_succeeded'].includes(event.event));
  const since = Math.max(...[pull, ...moves].map((event) => Date.parse(event.created_at)));
  const first = await review(FIRST, pull, since, open);
  if (first.state === 'pending') return first;
  const { read, byName } = await secondReading(pull, first);
  let text = first.text;
  if (first.state !== 'success') {
    if (!/^[1-4]\/5$/.test(first.score)) return first;
    const low = /^[12]/.test(first.score);
    if (!read || (low && !byName)) return { ...first, text: `${first.text} It needs "Second reading: yes"${low ? ', "let in by name",' : ''} for this commit.` };
    text = low ? `Let in by name: Paperclip Review ${first.score}.` : `Paperclip Review ${first.score}, and "Second reading: yes" for this commit.`;
  }
  const why = await whySecond(pull);
  if (!why) return passed(text);
  const second = await review(SECOND, pull, since, open);
  if (second.state === 'failure') return { ...second, text: `Changes ${why}. ${second.text}` };
  if (read) return passed(first.state === 'success' ? 'Paperclip Review has passed, and "Second reading: yes" for this commit.' : text);
  if (!secondReaderMayRead(pull)) return waits(`Changes ${why}. It needs "Second reading: yes" for this commit.`);
  return second.state === 'success' ? passed('Both reviews have passed.') : waits(`Changes ${why}. ${second.text}`);
}

const openPulls = () => list('/pulls?state=open');
const identity = (p) => JSON.stringify([p.number, p.state, p.head.sha, p.head.ref, p.base.ref, p.title, secondReaderMayRead(p)]);
const onLine = (p) => LINES.includes(p.base.ref);

// A status belongs to a commit, not a request. Recheck uniqueness across all bases
// and the inputs of every source, not just the outer draft, before publishing.
async function evaluate(head) {
  const open = await openPulls();
  const pulls = open.filter((p) => p.head.sha === head);
  const pull = pulls.find((p) => onLine(p) && isQueue(p)) ?? pulls.find(onLine);
  if (!pull) {
    console.log(`Nothing is signed: no open pull request into ${LINES.join(' or ')} has the head ${head.slice(0, 8)}.`);
    return;
  }

  const watched = new Set([head]);
  const queue = isQueue(pull);
  let verdict = pulls.length > 1
    ? waits(`${pulls.map((one) => `#${one.number}`).sort().join(' and ')} have the same head. Only one of them may be open.`)
    : queue ? await queueCopy(pull, open, watched) : await judge(pull, open);
  const names = queue ? [REVIEW, countName(pull.base.ref)] : [REVIEW];
  const current = await latest(head, names);
  const now = await openPulls();
  if (!now.some((p) => p.number === pull.number && p.head.sha === head && onLine(p))) {
    console.log(`Nothing is signed: #${pull.number} has changed meanwhile.`);
    return;
  }
  const snapshot = (rows) => rows.filter((p) => watched.has(p.head.sha)).map(identity).sort().join('\n');
  if (snapshot(open) !== snapshot(now)) verdict = waits('A pull request changed during review. Check the current heads again.');
  // A negative decision must replace *both* old successes, not just omit a write.
  const writes = [];
  for (const context of names) {
    const { state, text } = context === REVIEW ? verdict : verdict.count ?? verdict;
    const description = text.slice(0, 139);
    const last = current.get(context);
    if (last?.creator?.login === 'github-actions[bot]' && last.state === state && last.description === description) continue;
    writes.push({ state, context, description, target_url: RUN_URL });
  }
  return writes;
}

async function signHead(head) {
  // Comments, landings and review events need not share an Actions concurrency
  // group. Recompute after a write, including comments, tip, count and sources.
  for (let pass = 0; pass < 2; pass++) {
    const writes = await evaluate(head);
    if (!writes?.length) return;
    for (const status of writes) {
      console.log(`${status.context} on ${head.slice(0, 8)}: ${status.state}. ${status.description}`);
      await call(`/statuses/${head}`, status);
    }
  }
}

// A landing invalidates reverts of the previous tip, even on a draft.
async function landed(sha, line, open, heads) {
  const newest = await commit(sha);
  const last = await commit(newest.parents[0].sha);
  const before = await commit(last.parents[0].sha);
  const tookBack = async (pull) => Date.parse(pull.updated_at) >= Date.parse(last.committer.date) && (await commit(pull.head.sha)).tree.sha === before.tree.sha;
  for (const pull of open) {
    if (pull.base.ref === line && (!pull.draft || await tookBack(pull))) heads.add(pull.head.sha);
  }
}

const { check_run: check, workflow_run: run, issue, schedule } = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH));
const open = await openPulls();
const heads = new Set();
if (issue) heads.add((await call(`/pulls/${issue.number}`)).head.sha);
else if (check) heads.add(check.head_sha);
else if (run?.event === 'push') await landed(run.head_sha, run.head_branch, open, heads);
else if (run?.event === 'pull_request') heads.add(run.head_sha);

// Look at every open queue copy, not just children of the event SHA: the
// source may have moved away. Count sign runs on master, not the source SHA.
for (const pull of open.filter(onLine)) {
  if (isQueue(pull) || (schedule && open.some((p) => p.number !== pull.number && p.head.sha === pull.head.sha))) heads.add(pull.head.sha);
}
let failed;
for (const head of heads) {
  try {
    await signHead(head);
  } catch (error) {
    console.log(`${head}: ${error.message}`); // the others still get their turn
    failed = error;
  }
}
if (failed) throw failed;
