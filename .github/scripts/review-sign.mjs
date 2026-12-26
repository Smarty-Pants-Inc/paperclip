// Signs `review-trial` on the head of a pull request into fix-line or future-line. review-sign.yml runs this file as it stands
// on `master`. It only asks GitHub's API: it never fetches or runs a file of a pull request.
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';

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

const { action, check_run: check, workflow_run: run, issue, schedule } = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH));
const landing = run?.event === 'push';
let budget = landing ? 60 : 30;
const fresh = new Map();
const observed = new Map();
let remaining = Infinity;
async function get(path, cache = fresh) {
  if (!cache.has(path)) cache.set(path, await call(path));
  return cache.get(path);
}
async function call(path, body, withCursor = false) {
  if (remaining < 1) throw new Error('GitHub rate limit exhausted.');
  if (--budget < 0) throw new Error('Review sign request budget exhausted.');
  const answer = await fetch(`${GITHUB_API_URL}/repos/${GITHUB_REPOSITORY}${path}`, {
    method: body ? 'POST' : 'GET',
    headers: { authorization: `Bearer ${GH_TOKEN}`, accept: 'application/vnd.github+json' },
    body: body && JSON.stringify(body),
  });
  if (!answer.ok) {
    const message = (await answer.json().catch(() => ({}))).message ?? '';
    const limited = answer.status === 429 || answer.headers.get('x-ratelimit-remaining') === '0' || /rate limit/i.test(message);
    throw new Error(`${limited ? 'GitHub rate limit exhausted' : 'GitHub request failed'}: ${answer.status} ${path}: ${message}`);
  }
  if (answer.headers.has('x-ratelimit-remaining')) remaining = Number(answer.headers.get('x-ratelimit-remaining'));
  const rows = await answer.json();
  if (!withCursor) return rows;
  const next = /<([^>]+)>; rel="next"/.exec(answer.headers.get('link'))?.[1];
  const after = next && new URL(next).searchParams.get('after');
  if ((next || rows.length === 100) && !after) throw new Error('Missing GitHub activity cursor.');
  return { rows, after };
}
async function* pages(path, key, cache) {
  for (let page = 1; ; page++) {
    const answer = await get(`${path}${path.includes('?') ? '&' : '?'}per_page=100&page=${page}`, cache);
    const part = key ? answer[key] : answer;
    yield* part;
    if (part.length < 100) return;
  }
}
async function list(path, key, cache) {
  const all = [];
  for await (const one of pages(path, key, cache)) all.push(one);
  return all;
}
// A commit cannot change. Never cache a mutable result like a check or a tip here.
const commits = new Map();
function commit(sha) {
  if (!commits.has(sha)) commits.set(sha, call(`/git/commits/${sha}`));
  return commits.get(sha);
}
const tipOf = async (line) => (await get(`/git/ref/heads/${line}`)).object.sha;

const passed = (text) => ({ state: 'success', text });
const waits = (text) => ({ state: 'pending', text });

// A busy week can be over a hundred pages. Only scheduled jobs extend the
// shared history. On every use, read the new end through an overlap with the
// saved range. A cold or disconnected range never proves a review unique.
const file = '.review-history.json';
const saved = existsSync(file) ? JSON.parse(readFileSync(file)) : {};
const month = Math.floor(Date.now() / 86400000) * 86400000 - 30 * 86400000;

async function pullHistory(limit) {
  // All states, most recently changed first. Closed unmerged requests are
  // not promised by /commits/{sha}/pulls. Keep one row per request.
  const old = saved.pulls ?? [];
  const pulls = new Map();
  let page = 1;
  let through = Infinity;
  while (limit-- > 0) {
    const rows = await call(`/pulls?state=all&sort=updated&direction=desc&per_page=100&page=${page}`);
    for (const p of rows) {
      pulls.set(p.number, {
        number: p.number, ref: p.head.ref, head: p.head.sha, base: p.base.ref,
        open: p.state === 'open', draft: p.draft, created: Date.parse(p.created_at), updated: Date.parse(p.updated_at),
        closed: p.closed_at ? Date.parse(p.closed_at) : null,
      });
    }
    through = rows.length < 100 ? 0 : Date.parse(rows.at(-1).updated_at);
    if (!through) break;
    if (old.length && through < old[0].updated) {
      for (const p of old) if (!pulls.has(p.number)) pulls.set(p.number, p);
      through = Math.min(through, saved.pullFloor);
    }
    if (!through || (!schedule && through < old[0]?.updated)) break;
    page = Math.max(page + 1, Math.floor(pulls.size / 100) + 1);
  }
  return { pulls: [...pulls.values()].sort((a, b) => b.updated - a.updated), pullFloor: through };
}

async function activityHistory(limit) {
  // GitHub paginates repository activity by cursor, not page number.
  // Store changes newest first. To recover a branch at a review's start,
  // roll it back to "before" the first subsequent change, not its ancestor.
  const changes = [];
  let cursor;
  let joined = false;
  let first;
  let floor;
  do {
    const path = '/activity?per_page=100&direction=desc' + (cursor ? '&after=' + encodeURIComponent(cursor) : '');
    const { rows, after } = await call(path, null, true);
    first ??= rows[0]?.id;
    cursor = after;
    floor = after ? Date.parse(rows.at(-1).timestamp) : 0;
    for (const row of rows) {
      if (!joined && saved.first && row.id === saved.first) {
        changes.push(...saved.changes);
        cursor = saved.cursor;
        floor = saved.floor;
        joined = true;
        break;
      }
      if (row.ref.startsWith('refs/heads/')) {
        changes.push({ ref: row.ref.slice(11), before: row.before, time: Date.parse(row.timestamp) });
      }
    }
  } while (schedule && cursor && floor > month && --limit > 0);
  return { changes: changes.filter((c) => c.time >= month), first, cursor, floor: Math.max(month, floor) };
}

let history;
async function refresh() {
  const pulls = await pullHistory(schedule ? 4 : 2);
  const activity = await activityHistory(schedule ? 11 : 1);
  history = { ...pulls, ...activity };
}

async function newestCheck(head, { name, app }) {
  const runs = await list(`/commits/${head}/check-runs?check_name=${encodeURIComponent(name)}&app_id=${app}&filter=all`, 'check_runs');
  return runs
    .filter((run) => run.app?.id === app && run.name === name && run.head_sha === head)
    .sort((a, b) => b.id - a.id)[0];
}

async function review({ name, app }, pull) {
  const newest = await newestCheck(pull.head.sha, { name, app });
  if (newest?.status !== 'completed') return waits(`Waits for ${name}.`);
  const moves = (await list(`/issues/${pull.number}/events`)).filter((event) => ['base_ref_changed', 'automatic_base_change_succeeded'].includes(event.event));
  const since = Math.max(...[pull, ...moves].map((event) => Date.parse(event.created_at)));
  const started = Date.parse(newest.started_at);
  if (started < since) return waits(`${name} read this head before it came to ${pull.base.ref}. It has to read it again.`);
  if (!(started > since)) return waits(`Cannot date ${name} after #${pull.number} came to ${pull.base.ref}. Request a fresh review here.`);
  if (!history) await refresh();
  if (!(started > history.floor && started > history.pullFloor)) {
    return waits(`History does not cover ${name}. Re-run after the scheduled updates or request a fresh review here.`);
  }
  const atStart = new Map();
  for (const change of history.changes) {
    if (change.time < started) break;
    atStart.set(change.ref, change.before);
  }
  if (atStart.has(pull.head.ref) && atStart.get(pull.head.ref) !== pull.head.sha) {
    return waits(`#${pull.number} did not have this head when ${name} started. Request a fresh review here.`);
  }
  for (const other of history.pulls) {
    if (other.number === pull.number || other.created > started || (other.closed && other.closed < started)) continue;
    const head = atStart.get(other.ref) ?? other.head;
    if (head !== pull.head.sha) continue;
    // A request may have been closed during the review and reopened later.
    const events = await list(`/issues/${other.number}/events`);
    const previous = events.filter((e) => ['closed', 'reopened'].includes(e.event) && Date.parse(e.created_at) < started).at(-1);
    if (previous?.event === 'closed') continue;
    return waits(`#${other.number} also had this head when ${name} started. Request a fresh review on #${pull.number} alone.`);
  }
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
  const detail = await get(`/pulls/${pull.number}`);
  return seen < detail.changed_files ? 'more files than GitHub lists' : null;
}

// Does it take back the line's newest landing, and nothing else? Then the merged tree is the tree from before that landing.
// A head that holds the line's tip merges to its own tree, so the head's tree is the one to compare.
async function pureRevert(pull) {
  const line = pull.base.ref;
  // The association's base.sha can still be the base from when the PR opened.
  const tip = await commit(await tipOf(line));
  if (tip.parents.length !== 2) return null; // every landing here is a merge of one pull request
  const before = await commit(tip.parents[0].sha);
  const head = await commit(pull.head.sha);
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
  for (const path of fresh.keys()) {
    if (path.startsWith(`/commits/${head}/statuses?`)) {
      observed.set(path, (rows) => rows.find((s) => s.context.toLowerCase() === name));
    }
  }
  if (newest?.creator?.login !== 'github-actions[bot]') return 'pending';
  return newest.state === 'error' ? 'failure' : newest.state;
}

// Walk the signed first-parent chain. Each merge names its source: do not substitute
// a different request that now happens to point to the same second parent.
async function queueCopy(pull, watched) {
  const line = pull.base.ref;
  const inside = [];
  let at = pull.head.sha;
  do {
    const made = await commit(at);
    const own = made.verification.verified && made.committer.email === 'commit-signer@mergify.com';
    const number = Number(/^Merge of PR (\d+)$/.exec(made.message?.trim())?.[1]);
    if (!own || !number || made.parents.length !== 2) return waits(`The merge queue didn't make a recognized merge at ${at.slice(0, 8)}.`);
    const head = made.parents[1].sha;
    const [one, ...more] = await inspect(head, watched);
    if (one?.number !== number || more.length || one.base.ref !== line || isQueue(one)) {
      return waits(`The merge queue's copy of ${head.slice(0, 8)}, which isn't the head of #${number} alone into ${line}.`);
    }
    const verdict = await judge(one);
    if (verdict.state !== 'success') return { ...verdict, text: `The merge queue's copy of #${number}. ${verdict.text}` };
    inside.push(one);
    at = made.parents[0].sha;
  } while (!['identical', 'behind'].includes((await get(`/compare/${line}...${at}?per_page=1`)).status));

  const counts = [];
  for (const one of inside) counts.push(await sourceCount(one.head.sha, line));
  const state = counts.includes('failure') ? 'failure' : counts.every((s) => s === 'success') ? 'success' : 'pending';
  const sources = inside.map((one) => `#${one.number}`).join(' and ');
  return { ...passed(`The merge queue's copy of ${sources}, which passed.`), count: { state, text: `Count for ${sources} into ${line}: ${state}.` } };
}

async function judge(pull) {
  const verdict = await reading(pull);
  if (verdict.state === 'success') return verdict;
  const revert = await pureRevert(pull);
  if (revert) observed.set(`/git/ref/heads/${pull.base.ref}`, (x) => x.object.sha);
  return revert ?? verdict;
}

async function reading(pull) {
  const first = await review(FIRST, pull);
  if (first.state === 'pending') return first;
  let why;
  if (first.state === 'success') {
    why = await whySecond(pull);
    if (!why) return passed(first.text);
  }
  const { read, byName } = await secondReading(pull, first);
  let text = first.text;
  if (first.state !== 'success') {
    if (!/^[1-4]\/5$/.test(first.score)) return first;
    const low = /^[12]/.test(first.score);
    if (!read || (low && !byName)) return { ...first, text: `${first.text} It needs "Second reading: yes"${low ? ', "let in by name",' : ''} for this commit.` };
    text = low ? `Let in by name: Paperclip Review ${first.score}.` : `Paperclip Review ${first.score}, and "Second reading: yes" for this commit.`;
  }
  why ??= await whySecond(pull);
  if (!why) return passed(text);
  const second = await review(SECOND, pull);
  if (second.state === 'failure') return { ...second, text: `Changes ${why}. ${second.text}` };
  if (read) return passed(first.state === 'success' ? 'Paperclip Review has passed, and "Second reading: yes" for this commit.' : text);
  if (!secondReaderMayRead(pull)) return waits(`Changes ${why}. It needs "Second reading: yes" for this commit.`);
  return second.state === 'success' ? passed('Both reviews have passed.') : waits(`Changes ${why}. ${second.text}`);
}

async function inspect(head, watched, cache = fresh) {
  const rows = await list(`/commits/${head}/pulls`, null, cache);
  const pulls = rows.filter((p) => p.head.sha === head && p.state === 'open');
  watched.set(head, pulls.map(identity).sort().join('\n'));
  return pulls;
}
const identity = (p) => JSON.stringify([p.number, p.state, p.head.sha, p.head.ref, p.base.ref, p.base.sha, p.title, secondReaderMayRead(p)]);
const onLine = (p) => LINES.includes(p.base.ref);

// A status belongs to a commit, not a request. Recheck uniqueness across all bases
// and the inputs of every source, not just the outer draft, before publishing.
async function evaluate(head) {
  // Review start and check creation often describe the very same new
  // head. A still-running review doesn't need two identical pending writes.
  // Never use this shortcut for a pass, a queue verdict or a completion.
  if ((action === 'created' && check?.name === FIRST.name && check.head_sha === head) ||
      (run?.event === 'pull_request' && run.head_sha === head)) {
    const last = (await latest(head, [REVIEW])).get(REVIEW);
    if (last?.creator?.login === 'github-actions[bot]' && last.state === 'pending' &&
        last.description === `Waits for ${FIRST.name}.` && ['queued', 'in_progress'].includes((await newestCheck(head, FIRST))?.status)) return;
  }
  const watched = new Map();
  const pulls = await inspect(head, watched);
  const pull = pulls.find((p) => onLine(p) && isQueue(p)) ?? pulls.find(onLine);
  if (!pull) {
    console.log(`Nothing is signed: no open pull request into ${LINES.join(' or ')} has the head ${head.slice(0, 8)}.`);
    return;
  }

  const queue = isQueue(pull);
  const verdict = pulls.length > 1
    ? waits(`${pulls.map((one) => `#${one.number}`).sort().join(' and ')} have the same head. Only one of them may be open.`)
    : queue ? await queueCopy(pull, watched) : await judge(pull);
  const names = queue ? [REVIEW, countName(pull.base.ref)] : [REVIEW];
  const current = await latest(head, names);
  return { head, pull, watched, verdict, names, current };
}

async function verify({ head, pull, watched, verdict, names, current }, cache) {
  const checked = new Map();
  const now = await inspect(head, checked, cache);
  if (!now.some((p) => p.number === pull.number && p.head.sha === head && onLine(p))) {
    console.log(`Nothing is signed: #${pull.number} has changed meanwhile.`);
    return;
  }
  for (const sha of watched.keys()) {
    if (sha !== head) await inspect(sha, checked, cache);
    if (watched.get(sha) !== checked.get(sha)) verdict = waits('A pull request changed during review. Check the current heads again.');
  }
  // A negative decision must replace *both* old successes, not just omit a write.
  const writes = [];
  for (const context of names) {
    const { state, text } = context === REVIEW ? verdict : verdict.count ?? verdict;
    const description = text.slice(0, 139);
    const last = current.get(context);
    if (last?.creator?.login === 'github-actions[bot]' && last.state === state && last.description === description) continue;
    writes.push({ head, status: { state, context, description, target_url: RUN_URL } });
  }
  return writes;
}

// Re-read the mutable inputs that can overtake a write. A status we just
// posted isn't itself an input. Only a change needs another full decision.
async function changed(plans) {
  // A lone pending check cannot be made green by a title or label change.
  // Its review can still finish while we write, so always re-read the check.
  const watched = new Map(plans.flatMap((plan) =>
    plan.names.length === 1 && plan.verdict.text === `Waits for ${FIRST.name}.` ? [] : [...plan.watched],
  ));
  const checked = new Map();
  const reread = new Map();
  let different = false;
  for (const [head, snapshot] of watched) {
    await inspect(head, checked, reread);
    if (checked.get(head) !== snapshot) different = true;
  }
  for (const [path, original] of fresh) {
    // If the head or title already changed, let the next pass fetch just the
    // checks that the new decision needs.
    if (different) break;
    const select = observed.get(path) ?? (path.includes('/check-runs?') || path.includes('/comments?') ? (x) => x : null);
    if (select && JSON.stringify(select(await get(path, reread))) !== JSON.stringify(select(original))) different = true;
  }
  fresh.clear();
  for (const [path, result] of reread) fresh.set(path, result);
  return different;
}

// A source and all its queue copies share a read pass. Stage all decisions
// before the first write. Re-read after publication to catch an overtake.
async function publish(heads) {
  for (let pass = 0; pass < 2; pass++) {
    const plans = [];
    for (const head of heads) {
      const plan = await evaluate(head);
      if (plan) plans.push(plan);
    }
    const checked = new Map();
    const writes = [];
    for (const plan of plans) writes.push(...(await verify(plan, checked) ?? []));
    if (!writes.length) return;
    if (writes.length > remaining) throw new Error('Insufficient GitHub rate limit remaining for statuses.');
    if (writes.length > budget) throw new Error('Insufficient review sign request budget for statuses.');
    for (const { head, status } of writes) {
      console.log(`${status.context} on ${head.slice(0, 8)}: ${status.state}. ${status.description}`);
      await call(`/statuses/${head}`, status);
    }
    if (pass || !(await changed(plans))) return;
    // A single queue ref can itself contain several heads. Only the
    // correction of a raced multi-head verdict can need a second batch.
    if (!landing && !schedule && heads.size === 1 && plans[0].watched.size > 1) budget += 30;
    observed.clear();
  }
}

// A revert of the previous tip has that tip as an ancestor but does not
// contain the new landing. Do not re-sign the entire ready queue.
async function landed(sha, line, heads) {
  const newest = await commit(sha);
  const last = await commit(newest.parents[0].sha);
  const before = await commit(last.parents[0].sha);
  const contains = async (tip) => (await list(`/commits/${tip}/pulls`))
    .filter((p) => p.base.ref === line && p.state === 'open');
  const after = new Set((await contains(sha)).map((p) => p.head.sha));
  for (const p of await contains(last.sha)) {
    if (!after.has(p.head.sha) && (await commit(p.head.sha)).tree.sha === before.tree.sha) heads.add(p.head.sha);
  }
}

const heads = new Set();
if (schedule) {
  await refresh();
  const open = history.pulls.filter((p) => p.open);
  const seen = new Set();
  const shared = new Set();
  for (const p of open) {
    if (seen.has(p.head)) shared.add(p.head);
    seen.add(p.head);
  }
  for (const p of open) {
    if (LINES.includes(p.base) && (shared.has(p.head) || p.ref.startsWith('mergify/merge-queue/'))) heads.add(p.head);
  }
  // Recover missed starts one ready head at a time, not on every landing.
  // Backfill has priority; leave room even on a quiet, still-cold round.
  const ready = open.filter((p) => !p.draft && LINES.includes(p.base) && !heads.has(p.head));
  if (!heads.size && ready.length && budget > 15 && history.pullFloor === 0) {
    const next = ready[Math.floor(Date.now() / 600000) % ready.length];
    const last = (await latest(next.head, [REVIEW])).get(REVIEW);
    if (!last || last.description?.startsWith('History does not cover ')) heads.add(next.head);
  }
  if (process.env.GITHUB_OUTPUT && JSON.stringify(saved) !== JSON.stringify(history)) {
    writeFileSync(file, JSON.stringify(history));
    appendFileSync(process.env.GITHUB_OUTPUT, 'changed=true\n');
  }
} else {
  if (issue) heads.add((await call(`/pulls/${issue.number}`)).head.sha);
  else if (check) heads.add(check.head_sha);
  else if (landing) await landed(run.head_sha, run.head_branch, heads);
  else if (run?.event === 'pull_request') heads.add(run.head_sha);
  // A new source head is no longer an ancestor of the old draft. Discover
  // queue refs directly; verify the bot and signed merge chain as before.
  const refs = await call('/git/matching-refs/heads/mergify/merge-queue/');
  for (const ref of refs) heads.add(ref.object.sha);
}
// A sweep of multiple heads can include a whole stack of dependent drafts.
if (!landing && (heads.size > 1 || (schedule && heads.size))) budget += 30;
await publish(heads);
