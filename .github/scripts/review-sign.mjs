// Signs `review` on the head of a pull request into fix-line or future-line. review-sign.yml runs this file as it stands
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

const { GITHUB_API_URL, GITHUB_REPOSITORY, GH_TOKEN, APP_TOKEN, SIGN_BY, SIGN_NAME, COUNT_BY, COUNT_NAME, RUN_URL } = process.env;

async function call(path, body) {
  for (let attempt = 1; ; attempt++) {
    const answer = await fetch(`${GITHUB_API_URL}/repos/${GITHUB_REPOSITORY}${path}`, {
      method: body ? 'POST' : 'GET',
      headers: { authorization: `Bearer ${path === '/check-runs' ? APP_TOKEN : GH_TOKEN}`, accept: 'application/vnd.github+json' },
      body: body && JSON.stringify(body),
    });
    if (answer.ok) return answer.json();
    const text = `${body ? 'POST' : 'GET'} ${path}: ${answer.status} ${await answer.text()}`;
    if (answer.status < 500 || attempt === 3) throw new Error(text);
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

const passed = (text, tip) => ({ state: 'success', text, tip });
const waits = (text) => ({ state: 'pending', text });

// The newest result of one review on this head. It has to have started after the pull request came to this line: the same
// head can have been read in another pull request, or against another branch.
async function review({ name, app }, pull, since) {
  const runs = await list(`/commits/${pull.head.sha}/check-runs?check_name=${encodeURIComponent(name)}&app_id=${app}&filter=all`, 'check_runs');
  const newest = runs.filter((run) => run.app.id === app).sort((a, b) => b.id - a.id)[0];
  if (newest?.status !== 'completed') return waits(`Waits for ${name}.`);
  if (Date.parse(newest.started_at) < since) return waits(`${name} read this head before it came to ${pull.base.ref}. It has to read it again.`);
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
  return passed(`Takes back exactly the newest landing on ${line}, ${tip.sha.slice(0, 8)}. It still has to be read.`, tip.sha);
}

// The merge queue tests a pull request that is behind its line on a draft of its own, and there it asks for every check that
// GitHub requires. That draft may pass if the queue itself made it, from the line and heads that pass. The count is carried
// over in the same way, because no full run starts on such a draft.
async function queueCopy(pull) {
  if (pull.user.login !== 'mergify[bot]' || !pull.head.ref.startsWith('mergify/merge-queue/')) return null;
  const line = pull.base.ref;
  const inside = [];
  let counted = true;
  let at = pull.head.sha;
  do {
    const made = await commit(at);
    // The signature is checked by GitHub against the account that owns this address.
    const own = made.verification.verified && made.committer.email === 'commit-signer@mergify.com';
    if (!own || made.parents.length !== 2) return waits(`The merge queue didn't make ${at.slice(0, 8)}.`);
    const head = made.parents[1].sha;
    const [one, ...more] = (await openPulls(head)).filter((other) => other.base.ref === line);
    if (!one || more.length) return waits(`The merge queue's copy of ${head.slice(0, 8)}, which isn't the head of one open pull request into ${line}.`);
    const verdict = await judge(one);
    if (verdict.state !== 'success') return { ...verdict, text: `The merge queue's copy of #${one.number}. ${verdict.text}` };
    inside.push(`#${one.number}`);
    counted &&= await countPassed(head);
    at = made.parents[0].sha;
  } while (!['identical', 'behind'].includes((await call(`/compare/${line}...${at}?per_page=1`)).status));
  return { ...passed(`The merge queue's copy of ${inside.join(' and ')}, which passed.`), counted };
}

async function countPassed(head) {
  if (COUNT_BY === 'app') {
    const runs = await list(`/commits/${head}/check-runs?check_name=${COUNT_NAME}&app_id=${SECOND.app}&filter=all`, 'check_runs');
    return runs.sort((a, b) => b.id - a.id)[0]?.conclusion === 'success';
  }
  const newest = (await list(`/commits/${head}/statuses`)).find((status) => status.context === COUNT_NAME);
  return newest?.state === 'success' && newest.creator.login === 'github-actions[bot]';
}

async function judge(pull) {
  const known = (await queueCopy(pull)) ?? (await pureRevert(pull));
  if (known) return known;
  const moves = (await list(`/issues/${pull.number}/events`)).filter((event) => ['base_ref_changed', 'automatic_base_change_succeeded'].includes(event.event));
  const since = Math.max(...[pull, ...moves].map((event) => Date.parse(event.created_at)));
  const first = await review(FIRST, pull, since);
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
  const second = await review(SECOND, pull, since);
  if (second.state === 'failure') return { ...second, text: `Changes ${why}. ${second.text}` };
  if (read) return passed(first.state === 'success' ? 'Paperclip Review has passed, and "Second reading: yes" for this commit.' : text);
  if (!secondReaderMayRead(pull)) return waits(`Changes ${why}. It needs "Second reading: yes" for this commit.`);
  return second.state === 'success' ? passed('Both reviews have passed.') : waits(`Changes ${why}. ${second.text}`);
}

async function openPulls(head, numbers = []) {
  const listed = (await list(`/commits/${head}/pulls`)).filter((pull) => pull.head.sha === head).map((pull) => pull.number);
  const pulls = await Promise.all([...new Set([...listed, ...numbers])].map((number) => call(`/pulls/${number}`)));
  return pulls.filter((pull) => pull.state === 'open' && pull.head.sha === head);
}

async function sign(head, { state, text }, name = SIGN_NAME, by = SIGN_BY) {
  const title = text.slice(0, 139);
  console.log(`${name} on ${head.slice(0, 8)}: ${state}. ${text}`);
  if (by !== 'app') return call(`/statuses/${head}`, { state, context: name, description: title, target_url: RUN_URL });
  // Without a result the check stays in progress, so it is never green. The newest check of a name counts.
  const result = state === 'pending' ? { status: 'in_progress' } : { status: 'completed', conclusion: state };
  return call('/check-runs', { name, head_sha: head, details_url: RUN_URL, output: { title, summary: text }, ...result });
}

// A signature belongs to the commit and shows in every pull request with that head. So it is given only if one is open.
async function signHead(head, numbers) {
  const pulls = await openPulls(head, numbers);
  const pull = pulls.find((one) => LINES.includes(one.base.ref));
  if (!pull) return console.log(`Nothing is signed: no open pull request into ${LINES.join(' or ')} has the head ${head.slice(0, 8)}.`);
  const verdict = pulls.length > 1 ? waits(`${pulls.map((one) => `#${one.number}`).join(' and ')} have the same head. Only one of them may be open.`) : await judge(pull);
  const same = (one) => JSON.stringify([one.state, one.head.sha, one.base.ref, one.title]);
  const now = await call(`/pulls/${pull.number}`);
  if (same(now) !== same(pull)) return console.log(`Nothing is signed: #${pull.number} has changed meanwhile, and that starts this workflow again.`);
  await sign(head, verdict);
  if (verdict.counted) await sign(head, verdict, COUNT_NAME, COUNT_BY);
  // A landing in between: its own run may have looked before this signature was there.
  if (verdict.tip && (await tipOf(pull.base.ref)) !== verdict.tip) await sign(head, await judge(pull));
}

// After a landing the one before it is no longer the newest, so a pull request that took that one back has to be read first.
// Every ready pull request is looked at again too: that finds one whose run was lost, or that was open before this existed.
async function landed(sha, line) {
  const newest = await commit(sha);
  const last = await commit(newest.parents[0].sha);
  const before = await commit(last.parents[0].sha);
  // A head that holds the last landing was pushed after it.
  const tookBack = async (pull) => Date.parse(pull.updated_at) >= Date.parse(last.committer.date) && (await commit(pull.head.sha)).tree.sha === before.tree.sha;
  let failed;
  for (const pull of await list(`/pulls?base=${line}&state=open`)) {
    try {
      if (!pull.draft || (await tookBack(pull))) await signHead(pull.head.sha, [pull.number]);
    } catch (error) {
      console.log(`#${pull.number}: ${error.message}`); // the others still get their turn
      failed = error;
    }
  }
  if (failed) throw failed;
}

const { check_run: check, workflow_run: run, issue } = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH));
if (issue) await signHead((await call(`/pulls/${issue.number}`)).head.sha, [issue.number]);
else if (run?.event === 'push') await landed(run.head_sha, run.head_branch);
else {
  const named = check ? check.pull_requests.map((pull) => pull.number) : [Number(/^Review #(\d+)$/.exec(run.display_title)?.[1])];
  await signHead((check ?? run).head_sha, named.filter(Boolean));
}
