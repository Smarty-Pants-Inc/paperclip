// Signs `review-trial` on the head of a pull request into fix-line or future-line. review-sign.yml runs this file as it stands
// on `master`. It only asks GitHub's API: it never fetches or runs a file of a pull request.
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';

const LINES = ['fix-line', 'future-line'];
// The number of each of the two bots, a label and not a key. It goes into the mark on each of the bot's checks (see `mark`).
// Both come from the repository variables of these names, through review-sign.yml. A bot that is set up anew gets a new number.
// Then none of its reviews counts any more, and its variable has to be changed.
const BOTS = ['PAPERCLIP_REVIEW_BOT', 'PAPERCLIP_REVIEW_SECOND_READER_BOT'];
const unusable = BOTS.filter((name) => !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(process.env[name]));
// Without a number every review would look like one for another pull request. So say what is wrong, and never the value.
if (unusable.length) throw new Error(`Nothing is signed. Not set, or not the number of a bot: repository variable ${unusable.join(' and ')}.`);
// The two reviews: the check's name, the App that has to have written it, and the number of its bot.
const FIRST = { name: 'Paperclip Review', app: 6092669, bot: process.env[BOTS[0]] };
const SECOND = { name: 'Paperclip Review (second reader)', app: 6340618, bot: process.env[BOTS[1]] };
// What needs the second reader too: changes to credentials and access, by path or title, and the files of the full run and its count.
// The two lists for the full run and its count stand only here.
const CREDENTIAL_FILE = /(secret|credential|oauth|api[-_]?key|redact|organization-grant|connection-access|tool-access|tool-gateway|authorization|permission|trust-preset|provider-input)/i;
const CREDENTIAL_TITLE = /(secret|credential|redact|mask|oauth|api[-_]?key|token)/i;
const COUNT_FILE = /^(\.github\/(workflows\/(fix-line-ci|count-start)\.yml$|actions\/)|scripts\/(ci|ci-profile)\/)/;
// The programs that the full run starts by name, itself or through package.json.
const COUNT_PROGRAM = /^(\.github\/scripts\/(check-lockfile-release-age|check-pr-migration-order|check-refresh-report-proof|lockfile-trust)|tests\/runner-e2e\/(run-unit|source-sdk-public-inputs)|scripts\/(check-(docker-deps-stage|module-boundaries|no-git-push|node-version-policy|query-error-rendering|release-package-bootstrap|test-budget)|ci-typecheck-lane|e2e-shard|ensure-(plugin-build-deps|workspace-package-links)|release-package-map|run-(typecheck-build-gaps|vitest-stable)|runner-(debug|release)-crate-cache|test-sandbox-providers|typecheck-test-(programs|projects)))\.mjs$|^scripts\/(release|server-boot-smoke)\.sh$/;
// The second reader may not read what its own model wrote. This label says that another one did. Without it, or without a
// second reader, somebody else has to have read the change: see secondReading.
const secondReaderMayRead = (pull) => pull.labels.some((label) => label.name === 'writer/gpt-6.3');
// The user of our own App, by its number. Anybody may comment here, so nobody else's comment counts.
const OURS = 333979660;

const { GITHUB_API_URL, GITHUB_REPOSITORY, GH_TOKEN, RUN_URL } = process.env;
const REVIEW = 'review-trial';

const { action, check_run: check, workflow_run: run, issue, schedule } = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH));
let budget = run?.event === 'push' ? 60 : 30; // requests, to find the heads, and then for each of them
let remaining = Infinity;
const fresh = new Map();
const used = new Set(); // what the decision on this head has read of it
const observed = new Map();
async function get(path, cache = fresh) {
  if (cache === fresh) used.add(path);
  if (!cache.has(path)) cache.set(path, await call(path));
  return cache.get(path);
}
const call = (path, body) => request(`/repos/${GITHUB_REPOSITORY}${path}`, body);
async function request(path, body) {
  if (remaining < 1) throw new Error('GitHub rate limit exhausted.');
  if (--budget < 0) throw new Error('Review sign request budget exhausted.');
  const answer = await fetch(GITHUB_API_URL + path, {
    method: body ? 'POST' : 'GET',
    headers: { authorization: `Bearer ${GH_TOKEN}`, accept: 'application/vnd.github+json' },
    body: body && JSON.stringify(body),
  });
  if (answer.headers.has('x-ratelimit-remaining')) remaining = Number(answer.headers.get('x-ratelimit-remaining'));
  const result = await (answer.ok ? answer.json() : answer.json().catch(() => ({})));
  // GraphQL says no with a 200 and a list of errors.
  if (answer.ok && !result.errors) return result;
  const message = result.errors?.map((error) => error.message).join(' ') ?? result.message ?? '';
  const limited = answer.status === 429 || remaining === 0 || /rate limit/i.test(message);
  if (limited) remaining = 0;
  throw new Error(`${limited ? 'GitHub rate limit exhausted' : 'GitHub request failed'}: ${answer.status} ${path}: ${message}`);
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

// The bot marks each check with the pull request and the commit that the review was for. The commit alone doesn't say it,
// because another pull request can have had the same head. The mark never counts without the bot's own App.
const mark = ({ bot }, pull) => createHash('sha256')
  .update(JSON.stringify(['paperclip.github.review-check.v1', String(pull.base.repo.id), bot, pull.number, pull.head.sha]))
  .digest('hex');

async function review(reader, pull) {
  const { name, app } = reader;
  const runs = (await list(`/commits/${pull.head.sha}/check-runs?check_name=${encodeURIComponent(name)}&app_id=${app}&filter=all`, 'check_runs'))
    .filter((run) => run.app?.id === app && run.name === name);
  const newest = runs.filter((run) => run.external_id === mark(reader, pull)).sort((a, b) => b.id - a.id)[0];
  if (!newest) return waits(runs.length ? `${name} read this head for another pull request. #${pull.number} needs its own review.` : `Waits for ${name}.`);
  if (newest.status !== 'completed') return { ...waits(`Waits for ${name}.`), reading: true };
  const good = newest.conclusion === 'success';
  const moves = (await list(`/issues/${pull.number}/events`)).filter((event) => ['base_ref_changed', 'automatic_base_change_succeeded'].includes(event.event));
  const read = moves.every((move) => Date.parse(newest.started_at) > Date.parse(move.created_at));
  // The second reader's "no" to a commit goes along when the pull request moves to another line. Anything else is read again.
  if (!read && (good || reader === FIRST)) return waits(`${name} read this head before it came to ${pull.base.ref}. It has to read it again.`);
  const ended = { score: newest.output.title, at: newest.completed_at };
  if (!good) return { state: 'failure', text: `${name} hasn't passed: ${newest.output.title || newest.conclusion}.`, ...ended };
  return { ...passed(`${name} has passed.`), ...ended };
}

// "Second reading: yes for <full commit>, review <n>/5." on the pull request, as a line of its own: somebody who didn't write
// this head has read it, and it may land. It has to name this commit and the score of the newest review, and to be younger
// than that review. A review of 2/5 or 1/5 needs the longer line, "Second reading: yes for <full commit>, review 2/5, let in
// by name.": the maintainer who decides on such a change has said yes to this one.
// "Second reading: no for <commit>" takes a "yes" back, whatever follows it. The newest comment with either line counts.
async function secondReading(pull, first) {
  const { sha } = pull.head;
  // A code block, an HTML comment and a quote all begin with one of these four signs. So a "yes" has to stand before any of them.
  const yes = new RegExp(`^(?:[^\`~<>]*\\n)?Second reading: yes for ${sha}, review (\\d/5)(, let in by name)?\\.?[ \\t]*(?:\\r?\\n|$)`);
  const no = /^[^\w>\n]*Second reading: no for ([0-9a-f]{7,40})/gim;
  const comments = (await list(`/issues/${pull.number}/comments`)).filter((comment) => comment.user?.id === OURS);
  for (const { body, created_at } of comments.reverse()) {
    if ([...body.matchAll(no)].some(([, commit]) => sha.startsWith(commit.toLowerCase()))) return { no: true };
    const [line, score, byName] = yes.exec(body) ?? [];
    if (line) return { yes: score === first.score && Date.parse(created_at) >= Date.parse(first.at), byName };
  }
  return {};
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

const isQueue = (pull) => pull.user?.login === 'mergify[bot]' && pull.head.ref.startsWith('mergify/merge-queue/');

// GitHub returns newest first; contexts are case insensitive.
async function latest(head) {
  for await (const status of pages(`/commits/${head}/statuses`)) {
    if (status.context.toLowerCase() === REVIEW) return status;
  }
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
    inside.push(`#${number}`);
    at = made.parents[0].sha;
  } while (!['identical', 'behind'].includes((await get(`/compare/${line}...${at}?per_page=1`)).status));

  return passed(`The merge queue's copy of ${inside.join(' and ')}, which passed.`);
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
  const { yes, no, byName } = await secondReading(pull, first);
  let text = 'Paperclip Review has passed, and "Second reading: yes" for this commit.';
  if (first.state !== 'success') {
    if (!/^[1-4]\/5$/.test(first.score)) return first;
    const low = /^[12]/.test(first.score);
    if (!yes || (low && !byName)) return { ...first, text: `${first.text} It needs "Second reading: yes"${low ? ', "let in by name",' : ''} for this commit.` };
    text = low ? `Let in by name: Paperclip Review ${first.score}.` : `Paperclip Review ${first.score}, and "Second reading: yes" for this commit.`;
  }
  if (no) return { state: 'failure', text: '"Second reading: no" stands for this commit. It needs a newer "Second reading: yes".' };
  // A score below 5/5 that isn't a pass is the second reader's "no". It holds for every change, and no "yes" helps against it.
  const second = await review(SECOND, pull);
  if (second.state === 'failure' && /^[1-4]\/5$/.test(second.score)) return second;
  const why = await whySecond(pull);
  if (!why && first.state === 'success') return passed(first.text);
  // Nor does a "yes" help while that review is still going.
  if (second.reading || (why && second.state === 'failure')) return { ...second, text: `${why ? `Changes ${why}. ` : ''}${second.text}` };
  if (yes) return passed(text);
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
const onLine = (line) => LINES.includes(line);
const short = (text) => text.slice(0, 139); // GitHub takes 140 characters
const shared = (numbers) => short(`${numbers.map((number) => `#${number}`).sort().join(' and ')} have the same head. Only one of them may be open.`);
const CHANGED = 'A pull request changed during review. Check the current heads again.';

// A status belongs to a commit, not a request. Recheck uniqueness across all bases
// and the inputs of every source, not just the outer draft, before publishing.
async function evaluate(head) {
  used.clear();
  const watched = new Map();
  const pulls = await inspect(head, watched);
  const pull = pulls.find((p) => onLine(p.base.ref) && isQueue(p)) ?? pulls.find((p) => onLine(p.base.ref));
  if (!pull) {
    console.log(`Nothing is signed: no open pull request into ${LINES.join(' or ')} has the head ${head.slice(0, 8)}.`);
    return;
  }
  const verdict = pulls.length > 1 ? waits(shared(pulls.map((one) => one.number))) : isQueue(pull) ? await queueCopy(pull, watched) : await judge(pull);
  return { head, pull, watched, verdict, last: await latest(head) };
}

async function verify({ head, pull, watched, verdict, last }) {
  const checked = new Map();
  const now = await inspect(head, checked, new Map());
  if (!now.some((p) => p.number === pull.number && onLine(p.base.ref))) {
    console.log(`Nothing is signed: #${pull.number} has changed meanwhile.`);
    return;
  }
  for (const sha of watched.keys()) {
    if (sha !== head) await inspect(sha, checked, new Map());
    if (watched.get(sha) !== checked.get(sha)) verdict = waits(CHANGED);
  }
  // A negative decision must replace an old success, not just omit a write.
  const { state, text } = verdict;
  if (last?.creator?.login === 'github-actions[bot]' && last.state === state && last.description === short(text)) return;
  return { state, context: REVIEW, description: short(text), target_url: RUN_URL };
}

// Re-read the mutable inputs that can overtake a write. A status we just
// posted isn't itself an input. Only a change needs another full decision.
async function changed({ watched }) {
  const checked = new Map();
  const reread = new Map();
  let different = false;
  for (const [head, snapshot] of watched) {
    await inspect(head, checked, reread);
    if (checked.get(head) !== snapshot) different = true;
  }
  for (const path of used) {
    // If the head or title already changed, let the next pass fetch just the
    // checks that the new decision needs.
    if (different) break;
    const select = observed.get(path) ?? (path.includes('/check-runs?') || path.includes('/comments?') ? (x) => x : null);
    if (select && JSON.stringify(select(await get(path, reread))) !== JSON.stringify(select(fresh.get(path)))) different = true;
  }
  if (different) fresh.clear();
  for (const [path, result] of reread) fresh.set(path, result);
  return different;
}

// Decide first, then write. Re-read after publication to catch an overtake.
async function publish(head) {
  for (let pass = 0; pass < 2; pass++) {
    const plan = await evaluate(head);
    const status = plan && await verify(plan);
    if (!status) return;
    console.log(`${REVIEW} on ${head.slice(0, 8)}: ${status.state}. ${status.description}`);
    await call(`/statuses/${head}`, status);
    if (pass || !(await changed(plan))) return;
    observed.clear();
  }
}

// A revert of the previous tip has that tip as an ancestor but does not
// contain the new landing. Do not re-sign the entire ready queue.
async function landed(sha, line) {
  const newest = await commit(sha);
  const last = await commit(newest.parents[0].sha);
  const before = await commit(last.parents[0].sha);
  const contains = async (tip) => (await list(`/commits/${tip}/pulls`))
    .filter((p) => p.base.ref === line && p.state === 'open');
  const after = new Set((await contains(sha)).map((p) => p.head.sha));
  const heads = [];
  for (const p of await contains(last.sha)) {
    if (!after.has(p.head.sha) && (await commit(p.head.sha)).tree.sha === before.tree.sha) heads.push(p.head.sha);
  }
  return heads;
}

// The round, every ten minutes. Nothing starts this workflow when another pull request gives up a shared head, and a start can
// get lost. So the round asks what stands on the head of every open pull request, a hundred to a request, and takes up again:
// a hold for a shared head that is no longer shared, or the other way round; a decision that waited for a change to settle; a
// review that has ended while its head still waits for it; and what only holds until the next landing.
const OPEN = `query($owner: String!, $name: String!, $after: String) { repository(owner: $owner, name: $name) {
  pullRequests(states: OPEN, first: 100, after: $after) { pageInfo { hasNextPage endCursor } nodes {
    number isDraft baseRefName headRefOid commits(last: 1) { nodes { commit {
      status { context(name: "${REVIEW}") { description } }
      checkSuites(last: 1, filterBy: { appId: ${FIRST.app} }) { nodes {
        checkRuns(first: 1, filterBy: { checkName: "${FIRST.name}", checkType: LATEST }) { nodes { status } } } } } } } } } } }`;
async function due() {
  const [owner, name] = GITHUB_REPOSITORY.split('/');
  const numbers = new Map();
  const open = [];
  for (let after = null, more = true; more;) {
    const { nodes, pageInfo } = (await request('/graphql', { query: OPEN, variables: { owner, name, after } })).data.repository.pullRequests;
    for (const { number, isDraft, baseRefName, headRefOid: head, commits } of nodes) {
      numbers.set(head, [...numbers.get(head) ?? [], number]);
      if (onLine(baseRefName)) open.push({ head, isDraft, ...commits.nodes[0]?.commit });
    }
    ({ hasNextPage: more, endCursor: after } = pageInfo);
  }
  const heads = [];
  const unsigned = [];
  for (const { head, isDraft, status, checkSuites } of open) {
    const text = status?.context?.description;
    const ended = checkSuites?.nodes[0]?.checkRuns.nodes[0]?.status === 'COMPLETED';
    if (numbers.get(head).length > 1 ? text !== shared(numbers.get(head))
      : / have the same head\. |^Takes back /.test(text) || text === CHANGED || (ended && text === `Waits for ${FIRST.name}.`)) heads.push(head);
    else if (!text && !isDraft) unsigned.push(head);
  }
  // Heads without any status, at the start all of them, one a round.
  if (unsigned.length) heads.push(unsigned[Math.floor(Date.now() / 600000) % unsigned.length]);
  return heads;
}

async function started() {
  if (schedule) return due();
  if (issue) return [(await call(`/pulls/${issue.number}`)).head.sha];
  if (check) return [check.head_sha];
  if (run?.event === 'push') return landed(run.head_sha, run.head_branch);
  return run?.event === 'pull_request' ? [run.head_sha] : [];
}

// One head that can't be read doesn't keep the others waiting. The run still ends red, with the reason.
async function attempt(step) {
  try {
    return await step();
  } catch (error) {
    console.error(error);
    process.exitCode = 1;
  }
}

// A review that starts only takes back what an earlier one has said. A new head gets its first status after "Review start".
if (action === 'created' && check?.name === FIRST.name &&
    [undefined, `Waits for ${FIRST.name}.`].includes((await latest(check.head_sha))?.description)) process.exit();
const heads = await attempt(started) ?? [];
// A new source head is no longer an ancestor of the old draft. Discover
// queue refs directly; verify the bot and signed merge chain as before.
const copies = (await attempt(() => call('/git/matching-refs/heads/mergify/merge-queue/')) ?? []).map((ref) => ref.object.sha);
for (const head of new Set([...heads, ...copies])) {
  budget = copies.includes(head) ? 60 : 30; // a copy is as good as all the pull requests in it
  await attempt(() => publish(head));
}
