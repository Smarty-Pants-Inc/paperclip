import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { CONTEXT, handle, readComment, reply } from "./set-review.mjs";

const COMMIT = "a".repeat(40), OTHER = "b".repeat(40), APP = { login: "smarty-fleet-write[bot]", type: "Bot" };
const at = "2026-12-28T00:00:00Z";
const ask = (first = "/review", change = {}) => [first, ...Object.entries({ commit: COMMIT, "written-by": "00000001", ...change }).map(([name, value]) => `${name}: ${value}`)].join("\n");
const word = (reader, model, { kind = "/pass", commit = COMMIT, user = APP, updated_at = at } = {}) => ({ user, created_at: at, updated_at, body: `${kind}\ncommit: ${commit}\nreader: ${reader}\nmodel: ${model}${kind === "/pass" ? "\nordinary: yes" : ""}` });
const two = [word("00000002", "m1"), word("00000003", "m2")];
const ordinary = [{ filename: "ui/src/components/Row.tsx", changes: 2, patch: "@@\n-old\n+new" }];

/** GitHub as the script sees it, with what it wrote. */
function github({ pull = {}, comments = two, timeline = [], files = ordinary, statuses = [], checks = [], moves = null } = {}) {
  const written = []; let pulls = 0;
  const page = (list, path) => { const number = Number(/[?&]page=(\d+)/.exec(path)[1]); return list.slice((number - 1) * 100, number * 100); };
  const api = async (...args) => {
    const path = args[0];
    if (path === "-X") { written.push(args); return {}; }
    if (path.includes("/comments?")) return page(comments, path);
    if (path.includes("/timeline?")) return page(timeline, path);
    if (path.includes("/files?")) return page(files, path);
    if (path.includes("/statuses?")) return page(statuses, path);
    if (path.includes("/check-runs?")) return { check_runs: page(checks, path) };
    pulls += 1;
    return { state: "open", title: "Show the row again", labels: [], changed_files: files.length, head: { sha: moves && pulls > 1 ? moves : COMMIT }, ...pull };
  };
  return { api, written };
}
async function run(given, body = ask()) {
  const { api, written } = github(given);
  return { ...await handle({ repository: "o/r", number: 7, body, api }), written };
}
const refused = (result, words) => {
  assert.equal(result.set, false); assert.equal(result.written.length, 0, "nothing is written"); assert.match(result.problems.join("\n"), words);
};

test("two readers with two models who didn't write it: review is set on that commit, and nothing else", async () => {
  const result = await run();
  assert.equal(result.set, true, result.problems.join()); assert.equal(result.written.length, 1);
  assert.ok(result.written[0].includes(`repos/o/r/statuses/${COMMIT}`));
  assert.deepEqual(result.written[0].filter((arg) => /^(context|state)=/.test(arg)), ["state=success", "context=review"]);
  assert.match(result.text, /00000002 and 00000003/); assert.equal(CONTEXT, "review");
});

test("a dry run sets nothing", async () => {
  const result = await run({}, ask("/review dry"));
  assert.equal(result.written.length, 0); assert.match(reply(result), /Everything fits/);
});

test("one word, a word on another commit, or a word of somebody else's account isn't enough", async () => {
  refused(await run({ comments: two.slice(1) }), /I find 1/);
  refused(await run({ comments: [two[0], word("00000003", "m2", { commit: OTHER })] }), /I find 1/);
  refused(await run({ comments: [two[0], word("00000003", "m2", { user: { login: "somebody", type: "User" } })] }), /I find 1/);
  refused(await run({ comments: [two[0], word("00000003", "m2", { user: { login: "smarty-fleet-write[bot]", type: "User" } })] }), /I find 1/);
  refused(await run({ comments: [two[0], two[0]] }), /I find 1/);
});

test("the readers are two agents and two models, and neither wrote it", async () => {
  refused(await run({ comments: [two[0], word("00000003", "m1")] }), /same model/);
  refused(await run({}, ask("/review", { "written-by": "00000001, 00000003" })), /who wrote it has passed it[^]*I find 1/);
});

test("a no stays a no until there is a new commit", async () => {
  const no = (reader = "00000003", change = {}) => word(reader, "m2", { kind: "/no", ...change });
  refused(await run({ comments: [...two, no("00000004")] }), /said no/);
  refused(await run({ comments: [no(), ...two] }), /said no/);
  refused(await run({ comments: [no("00000001"), ...two] }), /said no/);
  // Even a no that is written badly, or without its commit, is one.
  refused(await run({ comments: [...two, { ...no(), body: `/no\ncommit: ${COMMIT}\nbecause of the name` }] }), /said no/);
  refused(await run({ comments: [...two, { ...no(), body: "/no" }] }), /no without its full commit/);
  assert.equal((await run({ comments: [no("00000004", { commit: OTHER }), ...two] })).set, true);
});

test("a comment that was changed or deleted could have been a no", async () => {
  refused(await run({ comments: [...two, word("00000004", "m3", { updated_at: "2026-12-28T01:00:00Z" })] }), /changed after it was written/);
  refused(await run({ timeline: [{ event: "comment_deleted" }] }), /was deleted here/);
});

test("a pass with a condition is no pass, and a proper one after it is", async () => {
  const conditional = { ...two[1], body: `${two[1].body}\nif the name is changed` };
  refused(await run({ comments: [two[0], conditional] }), /I find 1, and 1 with a line that I can't read/);
  assert.equal((await run({ comments: [two[0], conditional, two[1]] })).set, true);
});

test("never where the security label stands or ever stood", async () => {
  refused(await run({ pull: { labels: [{ name: "lane-b" }] } }), /stands or stood here/);
  refused(await run({ timeline: [...Array(120).fill({ event: "commented" }), { event: "labeled", label: { name: "lane-b" } }, { event: "unlabeled", label: { name: "lane-b" } }] }), /stands or stood here/);
});

test("changes that a person reads are refused by their files, title or lines", async () => {
  for (const filename of [".github/workflows/x.yml", ".mergify.yml", "scripts/ci/set-review.mjs", "server/src/services/secrets.ts", "server/src/routes/auth.ts", "server/src/services/agent-permissions.ts",
    "packages/db/src/migrations/0700_x.sql", "server/src/services/workspace-cleanup.ts", "Dockerfile", "server/vitest.config.ts",
    "server/src/services/agent-person-authz.ts", "server/src/services/memberships.ts", "server/src/services/access-grants.ts", "server/src/services/source-trust.ts", "server/src/lib/visibility.ts",
    "server/src/services/read-scope.ts", "packages/db/src/schema/board_api_keys.ts", "server/src/services/primary-agent-gates.ts", "server/src/services/tool-gateway.ts", "server/src/services/principal.ts",
    "server/src/services/budgets.ts", "server/src/services/outbound-email.ts", "server/src/services/slack.ts", "server/src/services/environment-lease-settlement.ts", "server/src/services/native-harness-backup.ts",
    "server/src/services/run-identity.ts", "server/src/services/paperclip-runner-tool-authority.ts", "server/src/services/agent-direction.fork.ts", "server/src/services/workspace-recovery-source.ts",
    "server/src/services/workspace-restore.ts", "server/src/services/remote-workspace.ts", "server/src/services/native-session-resume.ts", "server/src/services/conversation-keep-rule.ts",
    "server/src/services/native-history-store.ts", "server/src/services/object-run-log-store.ts", "server/src/storage/object-store.ts",
    "package.json", "ui/package.json", "pnpm-lock.yaml", "packages/paperclip-runner/runner/Cargo.lock"]) {
    refused(await run({ files: [{ filename, changes: 1, patch: "+a" }] }), /isn't an ordinary change/);
  }
  refused(await run({ files: [{ filename: "ui/src/Row.tsx", previous_filename: "ui/src/Login.tsx", changes: 0 }] }), /isn't an ordinary change/);
  for (const patch of ["+  await db.delete(issues)", "+await sql`DELETE FROM issues`", "+rmSync(folder)", "-  server.listen(3000)", "+if (req.actor.type === 'board')", "-assertCompanyAccess(req, id)", "+  throw forbidden('no')", "+res.status(403)"]) refused(await run({ files: [{ filename: "server/src/x.ts", changes: 1, patch }] }), /a line that/);
  refused(await run({ files: [{ filename: "server/src/x.ts", changes: 9000 }] }), /can't see/);
  refused(await run({ pull: { title: "Rotate a credential" } }), /its title/);
  refused(await run({ pull: { changed_files: 3001 } }), /I see 1 of 3001 files/);
});

test("a test more in the list of suites is ordinary, a test less isn't", async () => {
  const list = (patch, status = "modified") => ({ files: [...ordinary, { filename: "scripts/run-vitest-stable-fork-native-suites.json", status, changes: 2, patch }] });
  assert.equal((await run(list('@@\n-  "a.test.ts"\n+  "a.test.ts",\n+  "b.test.ts"'))).set, true);
  refused(await run(list('@@\n-  "a.test.ts",\n+  "b.test.ts",')), /the tests' own rules/);
  refused(await run(list('@@\n-  "a.test.ts",', "modified")), /the tests' own rules/);
  refused(await run(list(undefined, "removed")), /the tests' own rules/);
});

test("a test that is taken away or switched off is refused, a new one is ordinary", async () => {
  const file = (status, patch) => ({ files: [...ordinary, { filename: "server/src/services/row.test.ts", status, changes: 1, patch }] });
  refused(await run(file("removed", "@@\n-it('works')")), /taken away/);
  for (const patch of ["+it.skip('works')", "+describe.only('x')", "+  it.todo('later')", "+(false ? describe : describe.skip)('x')", "+(support.supported ? it : it.skip)('x'); it.skip('y')"]) refused(await run(file("modified", patch)), /switched off/);
  assert.equal((await run(file("added", "@@\n+it('works', () => { req.actor; })"))).set, true);
  for (const patch of ["+const boxIt = boxSupported ? realIt : realIt.skip;", "+(support.supported ? describe : describe.skip)('x')", "+const suite = existsSync(binary()) ? describeEmbedded : describe.skip;"]) {
    assert.equal((await run(file("modified", patch))).set, true, patch);
  }
});

test("fewer looks at the company than before are refused; a moved line isn't one", async () => {
  const file = (patch) => ({ files: [{ filename: "server/src/x.ts", status: "modified", changes: 2, patch }] });
  refused(await run(file("-  .where(and(eq(issues.companyId, companyId), eq(issues.id, id)))\n+  .where(eq(issues.id, id))")), /fewer looks at the company/);
  refused(await run(file("-  .where(eq(issues.companyId, companyId))\n+  // companyId, companyId")), /fewer looks at the company/);
  assert.equal((await run(file("-  .where(eq(issues.companyId, companyId))\n+    .where(eq(issues.companyId, companyId))"))).set, true);
});

test("a pass has to say that it read an ordinary change", async () => {
  refused(await run({ comments: [two[0], { ...two[1], body: two[1].body.replace("\nordinary: yes", "") }] }), /I find 1, and 1 with a line/);
});

test("a new head, a closed pull request, or a change while it looks", async () => {
  refused(await run({ pull: { head: { sha: OTHER } } }), /Its head is/);
  refused(await run({ pull: { state: "closed" } }), /is closed/);
  refused(await run({ moves: OTHER }), /changed while I looked/);
});

test("a hand-set no stays, and other marks and checks have to be good", async () => {
  refused(await run({ statuses: [{ context: "review", state: "failure" }] }), /to failure on this commit/);
  refused(await run({ statuses: [{ context: "ci-count", state: "failure" }] }), /`ci-count` is failure/);
  refused(await run({ checks: [{ name: "Build", status: "in_progress", conclusion: null }] }), /hasn't ended/);
  refused(await run({ checks: [{ name: "Tests", status: "completed", conclusion: "failure" }] }), /`ci-count` isn't set/);
  assert.equal((await run({ checks: [{ name: "Tests", status: "completed", conclusion: "failure" }], statuses: [{ context: "ci-count", state: "success" }, { context: "ci-count", state: "pending" }] })).set, true);
});

test("a trial signer's mark holds nothing up, whatever it says; a name like it still does", async () => {
  for (const state of ["pending", "failure", "error"]) assert.equal((await run({ statuses: [{ context: "review-trial", state }] })).set, true, state);
  refused(await run({ statuses: [{ context: "review-trial-2", state: "failure" }] }), /`review-trial-2` is failure/);
  refused(await run({ statuses: [{ context: "review-trial", state: "failure" }, { context: "ci-count", state: "failure" }] }), /`ci-count` is failure/);
});

test("names are refused and never repeated on the public page", async () => {
  const result = await run({}, ask("/review", { "written-by": "Some Name" }));
  refused(result, /ids of all who wrote/); assert.doesNotMatch(reply(result), /Some Name/);
  assert.equal(readComment("looks good to me"), null); assert.equal(readComment("/passing"), null);
});

test("the workflow has only the rights it needs and listens only to our app", () => {
  const workflow = readFileSync(new URL("../../.github/workflows/set-review.yml", import.meta.url), "utf8");
  assert.match(workflow, /^permissions: \{\}$/m); assert.match(workflow, /comment\.user\.login == 'smarty-fleet-write\[bot\]'/);
  assert.deepEqual([...workflow.matchAll(/^ {6}([a-z-]+): write$/gm)].map((match) => match[1]), ["issues", "pull-requests", "statuses"]);
  assert.doesNotMatch(workflow, /\$\{\{[^}]*comment\.body[^}]*\}\}/); assert.doesNotMatch(workflow, /secrets\./);
});
