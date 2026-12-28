import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { CONTEXT, handle, readComment, reply } from "./set-ci-count.mjs";

const COMMIT = "a".repeat(40), OTHER = "b".repeat(40);
const comment = (change = {}, first = "/ci-count") => [first, ...Object.entries({ commit: COMMIT, run: "123", "asked-by": "0123abcd", "read-by": "89abcdef",
  reasons: "5555aaaa", ...change }).filter(([, value]) => value !== null).map(([name, value]) => `${name}: ${value}`)].join("\n");
const green = ["policy", "Typecheck + Release Registry", "Build"].map((name) => ({ name, conclusion: "success", status: "completed" }));
const shards = (total, conclusion = "failure") => Array.from({ length: total }, (_, index) => ({ name: `General tests (server (${index + 1}/${total}))`, conclusion, status: "completed" }));

/** GitHub as the script sees it, with what it wrote. */
function github({ pull = {}, run = {}, jobs = [...green, ...shards(8)], moves = null, statuses = [] } = {}) {
  const written = []; let pulls = 0;
  const api = async (...args) => {
    if (args[0] === "-X") { written.push(args); return {}; }
    if (args[0].includes("/jobs?")) { const page = Number(/&page=(\d+)/.exec(args[0])[1]); return { jobs: jobs.slice((page - 1) * 100, page * 100) }; }
    if (args[0].includes("/statuses?")) return statuses;
    if (args[0].includes("/actions/runs/")) return { path: ".github/workflows/fix-line-ci.yml", head_sha: COMMIT, status: "completed", ...run };
    pulls += 1;
    return { state: "open", draft: true, labels: [], head: { sha: moves && pulls > 1 ? moves : COMMIT }, ...pull };
  };
  return { api, written };
}
async function ask(body, given) {
  const { api, written } = github(given);
  return { ...await handle({ repository: "o/r", number: 7, body, api }), written };
}
const refused = (result, words) => {
  assert.equal(result.set, false); assert.equal(result.written.length, 0, "nothing is written"); assert.match(result.problems.join("\n"), words);
};

test("a whole count that somebody else has read sets ci-count on that commit, and nothing else", async () => {
  const result = await ask(comment());
  assert.equal(result.set, true); assert.equal(result.written.length, 1);
  assert.ok(result.written[0].includes(`repos/o/r/statuses/${COMMIT}`));
  assert.deepEqual(result.written[0].filter((arg) => /^(context|state)=/.test(arg)), ["state=success", "context=ci-count"]);
});

test("no comment can name another status", async () => {
  assert.equal(CONTEXT, "ci-count");
  refused(await ask(`${comment()}\ncontext: review`), /can't read line 7/);
  refused(await ask(comment({ "read-by": "x -f context=review" })), /must be an id/);
});

test("a dry run checks and sets nothing", async () => {
  const result = await ask(comment({}, "/ci-count dry"));
  assert.equal(result.set, false); assert.equal(result.written.length, 0); assert.match(reply(result), /Everything fits/);
});

test("asker and reader have to be two", async () => {
  refused(await ask(comment({ "read-by": "0123abcd" })), /are the same/);
  refused(await ask(comment({ "read-by": null })), /`read-by` is missing/);
});

test("names and words are refused and never repeated on the public page", async () => {
  for (const field of ["asked-by", "read-by", "reasons"]) {
    const result = await ask(comment({ [field]: "Some Name" }));
    refused(result, /must be an id/); assert.doesNotMatch(reply(result), /Some Name/);
  }
  const result = await ask(`${comment()}\nSome Name wrote this`);
  refused(result, /can't read line 7/); assert.doesNotMatch(reply(result), /Some Name/);
});

test("only the head of now, only an open pull request", async () => {
  refused(await ask(comment({ commit: OTHER })), /Its head is/);
  refused(await ask(comment({ commit: COMMIT.slice(0, 12) })), /40 characters/);
  refused(await ask(comment(), { pull: { state: "closed" } }), /is closed/);
  refused(await ask(comment(), { moves: OTHER }), /changed while I looked/);
});

test("the run has to be a finished count of this commit", async () => {
  refused(await ask(comment(), { run: { head_sha: OTHER } }), /not this commit/);
  refused(await ask(comment(), { run: { status: "in_progress" } }), /isn't finished/);
  refused(await ask(comment(), { run: { path: ".github/workflows/pr.yml" } }), /isn't a count/);
});

test("the run has to be whole", async () => {
  refused(await ask(comment(), { jobs: [...green, ...shards(8).slice(1)] }), /only 7 of 8 parts/);
  refused(await ask(comment(), { jobs: [...green, ...shards(7), { ...shards(8)[7], conclusion: "cancelled" }] }), /has no result \(cancelled\)/);
  refused(await ask(comment(), { jobs: [...green, ...shards(8), { name: "Verify", conclusion: "skipped" }] }), /has no result \(skipped\)/);
  refused(await ask(comment(), { jobs: green }), /can't be a whole count/);
  assert.equal((await ask(comment(), { jobs: [...green, ...shards(8), { name: "Select Vitest files", conclusion: "skipped" }] })).set, true);
});

test("policy, types and build have to be green, also under a caller's name", async () => {
  refused(await ask(comment(), { jobs: [...green.slice(1), ...shards(8)] }), /"policy" isn't in the run/);
  refused(await ask(comment(), { jobs: [{ ...green[0] }, { ...green[1], conclusion: "failure" }, green[2], ...shards(8)] }), /"Typecheck \+ Release Registry" isn't green/);
  const called = [...green, ...shards(8)].map((job) => ({ ...job, name: `count / ${job.name}` }));
  assert.equal((await ask(comment(), { jobs: called, run: { path: ".github/workflows/count-start.yml" } })).set, true);
});

test("jobs beyond the first page count too", async () => {
  refused(await ask(comment(), { jobs: [...green, ...shards(110), { name: "Late", conclusion: "cancelled" }] }), /"Late" has no result/);
});

test("a ready pull request without hold needs the word that it may land", async () => {
  const ready = { pull: { draft: false } };
  refused(await ask(comment(), ready), /can land within a minute/);
  assert.equal((await ask(comment({ land: "yes" }), ready)).set, true);
  assert.equal((await ask(comment(), { pull: { draft: false, labels: [{ name: "hold" }] } })).set, true);
  refused(await ask(comment({ land: "soon" }), ready), /can only be `yes`/);
});

test("a no that somebody set on this commit is never overwritten", async () => {
  const no = { context: "ci-count", state: "failure", description: "1 own red" }, yes = { context: "ci-count", state: "success" };
  refused(await ask(comment(), { statuses: [no, yes] }), /to failure on this commit: 1 own red/);
  assert.equal((await ask(comment(), { statuses: [{ ...no, context: "review" }, { ...no, state: "pending" }] })).set, true);
});

test("a comment that only looks like the command is refused", () => {
  assert.ok(readComment("/ci-counter").problems.length > 0);
  assert.ok(readComment(`/ci-count please\n${comment()}`).problems.length > 0);
  assert.match(readComment(`${comment()}\nrun: 5`).problems.join(), /twice/);
});

test("the workflow has only the rights it needs and listens only to our app", () => {
  const workflow = readFileSync(new URL("../../.github/workflows/set-ci-count.yml", import.meta.url), "utf8");
  assert.match(workflow, /^permissions: \{\}$/m);
  assert.match(workflow, /comment\.user\.login == 'smarty-fleet-write\[bot\]'/);
  assert.deepEqual([...workflow.matchAll(/^ {6}([a-z-]+): write$/gm)].map((match) => match[1]), ["issues", "pull-requests", "statuses"]);
  assert.doesNotMatch(workflow, /\$\{\{[^}]*comment\.body[^}]*\}\}/, "the comment never becomes part of a command");
  assert.doesNotMatch(workflow, /secrets\./);
});
