#!/usr/bin/env node
/**
 * set-ci-count.mjs: sets the commit status `ci-count` on a pull request, on the word of the one who has read its count.
 *
 * `ci-count` says: a whole test run of exactly this commit has been read by name, and no red in it is the change's own.
 * It is one of the marks the merge queue waits for. The workflow set-ci-count.yml runs this for a comment of the form
 *
 *   /ci-count
 *   commit: <full 40 characters>
 *   run: <number of the whole run>
 *   asked-by: <id of the one who asks, its first 8 characters>
 *   read-by: <id of the one who has read the run, somebody else>
 *   reasons: <id of the message that holds the reason for each red>
 *   land: yes          only if the pull request is ready, has no `hold`, and may land at once
 *
 * `/ci-count dry` checks the same and sets nothing. This page is public, so the three are ids and never names or words.
 *
 * It refuses, and says why, unless: the pull request is open; the commit is its head now; the run belongs to that commit,
 * is finished and whole (every group of tests below is there with all its parts, no job is cancelled or skipped without need);
 * the pull request leaves the workflows and the tests' own scripts alone, because the run used its copy of them;
 * policy, types and build are green; asker and
 * reader are two; nobody has set the mark to `failure` on this commit; and a ready pull request without `hold` is meant to land. The name of the status is fixed here, so no
 * comment can set another one. Whether the reasons are right, a program can't tell: that stays the reader's answer.
 */
import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { promisify } from "node:util";
import { pathToFileURL } from "node:url";

export const CONTEXT = "ci-count";
const RUN_WORKFLOWS = new Set([".github/workflows/fix-line-ci.yml", ".github/workflows/count-start.yml"]);
const MUST_BE_GREEN = ["policy", "Typecheck + Release Registry", "Build"];
// Neither is a test: one picks files for smaller runs, the other adds up the reds of this one.
const MAY_BE_SKIPPED = new Set(["Select Vitest files", "Count of own reds"]);
/** The groups of a whole count, with the fewest parts each may have. A pull request can't leave one out unseen. */
export const GROUPS = [["General tests (chat", 1], ["General tests (server", 8], ["General tests (workspaces-a", 1], ["General tests (workspaces-b", 1], ["General tests (workspaces-c", 1],
  ["Docker context integrity", 1], ["Sandbox provider tests", 1], ["Runner support suite", 2], ["Verify Paperclip Runner (rust", 1], ["Verify Paperclip Runner (static checks", 1],
  ["Verify Paperclip Runner (vitest native server", 6], ["Verify Paperclip Runner (vitest package", 3], ["Verify serialized server suites", 4], ["Canary Dry Run", 1], ["e2e shard", 5]];
/** Files that decide what a count is. A change to them is read and marked by hand. */
const COUNT_RULES = /^(\.github|scripts\/ci)\//;
const FIELDS = new Set(["commit", "run", "asked-by", "read-by", "reasons", "land"]);

/** The comment as fields, or the reasons why it can't be read. */
export function readComment(body) {
  const lines = String(body ?? "").replace(/\r/g, "").split("\n").map((line) => line.trim()).filter(Boolean);
  const command = /^\/ci-count(?:\s+(dry))?$/.exec(lines[0] ?? "");
  if (!command) return { problems: ["The first line must be `/ci-count` or `/ci-count dry`."] };
  const fields = {}, problems = [];
  for (const [index, line] of lines.slice(1).entries()) {
    const match = /^([a-z-]+):\s*(.+)$/.exec(line);
    if (!match || !FIELDS.has(match[1])) problems.push(`I can't read line ${index + 2}. Allowed are only: ${[...FIELDS].join(", ")}.`);
    else if (match[1] in fields) problems.push(`\`${match[1]}\` stands there twice.`);
    else fields[match[1]] = match[2].trim();
  }
  if (!/^[0-9a-f]{40}$/.test(fields.commit ?? "")) problems.push("`commit` must be the full commit, 40 characters.");
  if (!/^[1-9]\d{0,14}$/.test(fields.run ?? "")) problems.push("`run` must be the number of the run.");
  for (const name of ["asked-by", "read-by", "reasons"]) {
    if (!fields[name]) problems.push(`\`${name}\` is missing.`);
    else if (!/^[0-9a-f]{8}$/.test(fields[name])) problems.push(`\`${name}\` must be an id, 8 characters of 0-9 and a-f. No names here, this page is public.`);
  }
  if (fields["asked-by"] && fields["asked-by"] === fields["read-by"]) problems.push("Asker and reader are the same. Nobody answers for a count they ask for themselves.");
  if (fields.land !== undefined && fields.land !== "yes") problems.push("`land` can only be `yes`.");
  return { problems, dry: command[1] === "dry", commit: fields.commit, run: fields.run, askedBy: fields["asked-by"], readBy: fields["read-by"],
    reasons: fields.reasons, land: fields.land === "yes" };
}

/** A ready pull request without `hold` lands as soon as its last mark is there. */
const landsNow = (pull) => !pull.draft && !pull.labels.some((label) => label.name === "hold");

/** What stands against the mark. Nothing in it = the mark may be set. */
export function checkCount({ request, pull, run, jobs, statuses, files }) {
  const problems = [];
  // The newest of each name. A no that somebody set stays until a new commit is there.
  const last = statuses.find((status) => status.context === CONTEXT);
  if (last && ["failure", "error"].includes(last.state)) problems.push(`Somebody has set \`${CONTEXT}\` to ${last.state} on this commit: ${last.description ?? "no reason given"}`);
  if (pull.state !== "open") problems.push(`The pull request is ${pull.state}.`);
  if (pull.head.sha !== request.commit) problems.push(`Its head is ${pull.head.sha} now, the word was for ${request.commit}. A new head needs a new count.`);
  if (landsNow(pull) && !request.land) problems.push("It is ready and has no `hold`: with this mark it can land within a minute. If that is meant, add the line `land: yes`.");
  if (!RUN_WORKFLOWS.has(run.path)) problems.push(`Run ${request.run} isn't a count, it's ${run.path}.`);
  if (run.head_sha !== request.commit) problems.push(`Run ${request.run} tested ${run.head_sha}, not this commit.`);
  if (run.status !== "completed") problems.push(`Run ${request.run} isn't finished: ${run.status}.`);
  // A reusable workflow puts its caller's name in front: "count / Build".
  const named = jobs.map((job) => ({ ...job, name: job.name.replace(/^[^/()]+ \/ /, "") }));
  for (const job of named) {
    if (job.conclusion === "success" || job.conclusion === "failure") continue;
    if (job.conclusion === "skipped" && MAY_BE_SKIPPED.has(job.name)) continue;
    problems.push(`Job "${job.name}" has no result (${job.conclusion ?? job.status}), so the run isn't whole.`);
  }
  for (const name of MUST_BE_GREEN) {
    const found = named.filter((job) => job.name === name);
    if (found.length === 0) problems.push(`Job "${name}" isn't in the run.`);
    else if (found.some((job) => job.conclusion !== "success")) problems.push(`Job "${name}" isn't green.`);
  }
  const touched = files.filter((file) => COUNT_RULES.test(file.filename) || COUNT_RULES.test(file.previous_filename ?? ""));
  if (files.length !== pull.changed_files) problems.push(`I see ${files.length} of ${pull.changed_files} files, so I can't tell whether it changes the count itself.`);
  if (touched.length > 0) problems.push(`It changes what a count is (${touched[0].filename}), and the run used its own copy. Such a change is marked by hand.`);
  for (const [group, fewest] of GROUPS) {
    const found = named.filter((job) => job.name === group || job.name.startsWith(`${group} (`) || job.name.startsWith(`${group})`)).length;
    if (found < fewest) problems.push(`Of "${group.replace(/\(/, "")}" the run has ${found} jobs, a whole count has at least ${fewest}.`);
  }
  // "General tests (server (3/8))": each part of a divided job has to be there.
  const parts = new Map();
  for (const job of named) {
    const match = /^(.*)\((\d+)\/(\d+)\)\)*$/.exec(job.name);
    if (!match) continue;
    const key = `${match[1]}(/${match[3]})`;
    parts.set(key, { total: Number(match[3]), seen: (parts.get(key)?.seen ?? new Set()).add(Number(match[2])) });
  }
  for (const [key, { total, seen }] of parts) if (seen.size !== total) problems.push(`Of "${key}" only ${seen.size} of ${total} parts are in the run.`);
  return problems;
}

const execute = promisify(execFile);
async function gh(...args) {
  const { stdout } = await execute("gh", ["api", ...args], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024, timeout: 120_000 });
  return stdout.trim() ? JSON.parse(stdout) : null;
}

/** `api` is GitHub; tests give their own. Returns { set, problems, text }. */
export async function handle({ repository, number, body, api = gh }) {
  const request = readComment(body);
  if (request.problems.length > 0) return { set: false, problems: request.problems };
  const base = `repos/${repository}`;
  const pull = await api(`${base}/pulls/${number}`);
  const run = await api(`${base}/actions/runs/${request.run}`);
  const jobs = [];
  for (let page = 1; ; page += 1) {
    const part = (await api(`${base}/actions/runs/${request.run}/jobs?filter=latest&per_page=100&page=${page}`)).jobs;
    jobs.push(...part);
    if (part.length < 100) break;
  }
  // The combined status has the newest entry of each name, however many there are.
  const { statuses } = await api(`${base}/commits/${request.commit}/status?per_page=100`);
  const files = [];
  for (let page = 1; page <= 30; page += 1) {
    const part = await api(`${base}/pulls/${number}/files?per_page=100&page=${page}`);
    files.push(...part);
    if (part.length < 100) break;
  }
  const problems = checkCount({ request, pull, run, jobs, statuses, files });
  if (problems.length > 0) return { set: false, problems };
  const red = jobs.filter((job) => job.conclusion === "failure").length;
  const about = `Run ${request.run} on ${request.commit}: ${jobs.length} jobs, ${red} with reds. Read by ${request.readBy}, asked for by ${request.askedBy}. Reasons: ${request.reasons}`;
  if (request.dry) return { set: false, problems: [], text: `Everything fits. This was a dry run, nothing is set.\n\n${about}` };
  // The head can have moved, and `hold` or the draft can be gone, while the run was looked at.
  const now = await api(`${base}/pulls/${number}`);
  if (now.head.sha !== request.commit || now.state !== "open" || (landsNow(now) && !request.land)) return { set: false, problems: ["The pull request changed while I looked. Please ask again."] };
  const description = `run ${request.run}: read by ${request.readBy}`.replace(/\s+/g, " ").slice(0, 140);
  await api("-X", "POST", `${base}/statuses/${request.commit}`, "-f", "state=success", "-f", `context=${CONTEXT}`, "-f", `description=${description}`,
    "-f", `target_url=https://github.com/${repository}/actions/runs/${request.run}`);
  const landing = landsNow(now) ? " It can land now." : "";
  return { set: true, problems: [], text: `\`${CONTEXT}\` is set on ${request.commit}.${landing}\n\n${about}` };
}

export function reply({ problems, text }) {
  return problems.length > 0 ? `\`${CONTEXT}\` is **not** set:\n\n${problems.map((problem) => `- ${problem}`).join("\n")}` : text;
}

async function main() {
  const event = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH, "utf8")), repository = process.env.GITHUB_REPOSITORY;
  let result;
  try {
    result = await handle({ repository, number: event.issue.number, body: event.comment.body });
  } catch (error) {
    // Unread is never good: say so and set nothing.
    console.error(error);
    result = { set: false, problems: ["I couldn't read everything I need from GitHub. Nothing was checked to the end; please ask again."] };
  }
  const text = reply(result);
  console.log(text);
  await gh("-X", "POST", `repos/${repository}/issues/${event.issue.number}/comments`, "-f", `body=${text}`);
  if (result.problems.length > 0) process.exitCode = 1;
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) await main();
