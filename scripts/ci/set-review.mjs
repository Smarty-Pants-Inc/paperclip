#!/usr/bin/env node
/**
 * set-review.mjs: sets the commit status `review` on an ORDINARY pull request, after two readers have passed it.
 *
 * Each reader writes a comment of their own on the pull request:
 *
 *   /pass                                 or /no
 *   commit: <full 40 characters>
 *   reader: <the reader's id, first 8 characters>
 *   model: m<number of the reader's model in the private list>
 *   ordinary: yes                         (in a pass: read, not guessed; the names below can miss a kind)
 *
 * Then somebody asks for the mark, and the workflow set-review.yml runs this:
 *
 *   /review                               or `/review dry`: check only
 *   commit: <full 40 characters>
 *   written-by: <ids of all who wrote any version of it, with commas>
 *
 * It refuses, and says why, unless: the pull request is open and the commit is its head; two readers with two ids and two
 * models have passed exactly this commit, and neither wrote it; no reader ever said no to it (a no stays until there is a new
 * commit, whatever comes after it, and a comment that was changed or deleted could have been one); the label `lane-b` never
 * stood there; no file and no title belongs to the kinds that a person reads (GATED below); no check of the commit is red
 * or still running, but the tests that `ci-count` answers for; and nobody has set the mark to `failure` on this commit.
 *
 * The name of the status is fixed here. This page is public, so ids stand here and never names or words.
 * A program can't tell whether an id is true. It stands under our app's name for good, and the readers check it.
 */
import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { promisify } from "node:util";
import { pathToFileURL } from "node:url";

export const CONTEXT = "review";
const TRIAL = "review-trial";
export const OUR_APP = "smarty-fleet-write[bot]";
const SECURITY_LABEL = "lane-b";
/** Changes that need more than two passes and this program. Rather one too many than one too few: a mark by hand costs minutes. */
const GATED_PATHS = [
  [/^\.github\//, "GitHub's own rules and workflows"], [/^\.mergify\.yml$/, "the merge queue's rules"], [/^scripts\/ci\//, "the tests' own rules"],
  [/(^|\/)(vitest|playwright)\.[^/]*config\.|known-reds|unit-gate|run-vitest-stable/, "the tests' own rules"],
  [/(^|\/)migrations\//, "a database step"], [/(^|\/)(Dockerfile|docker-compose[^/]*|[^/]*\.service)$/, "how the server is started"],
  [/(^|\/)(package\.json|pnpm-lock\.yaml|pnpm-workspace\.yaml|Cargo\.(toml|lock)|\.npmrc)$|(^|\/)patches\/|provider-pack|runner-image|build-inputs/, "what we build from"],
  [/secret|credential|password|token|oauth|authz|auth[-./]|authoriz|authentic|login|sign-?in|session-key|encrypt|redact|mask|api[-_]?key/i, "keys or login"],
  [/permission|privacy|private|access|member|grant|trust|visib|scope|principal|gates?\b|[-_/]role|polic(y|ies)|impersonat|tool-gateway|identity|authority|direction/i, "who may see or do what"],
  [/sandbox-?guard|safeguard|allow-?list|deny-?list|egress|firewall|network-policy/i, "a safeguard"],
  [/delete|deletion|purge|cleanup|retention|prune|erase|destroy/i, "something that deletes"], [/snapshot|backup|lease-settle|settle.*lease|workspace-(recovery|restore)|remote-workspace|session-resume|conversation-keep|history-store|object-(run-log-)?store/i, "the only copy of somebody's work"],
  [/budget|spend|pric(e|ing)|billing/i, "money"], [/e-?mail|outbound|slack|telegram|discord|webhook/i, "words that leave the house"],
];
const GATED_TITLE = /secret|credential|mask|password|token|permission|access|login|private|delete|purge|security|budget|e-?mail/i;
/** Changed lines that say more than a file's name. */
const GATED_LINES = [
  [/\b(DROP|TRUNCATE)\s+(TABLE|COLUMN|SCHEMA)\b|\bDELETE\s+FROM\b|\.delete\(\s*[a-z]\w*\s*\)/i, "deletes rows"], [/\brm(Sync)?\(|\bunlink(Sync)?\(|\brm\s+-rf\b/, "deletes files"],
  [/\.listen\(|0\.0\.0\.0/, "opens a port"], [/\breq\.actor\b|\bassert\w*(Access|Board|Admin|Owner|Company|Permission|Role)\w*\(|\bforbidden\(|\b403\b/, "asks who may do it"],
];
const TEST_FILE = /(\.test\.|\.spec\.|\.journey\.|__tests__\/)/;
const TEST_SWITCHED_OFF = /(^|[^\w.])(it|test|describe|suite|x?it|xdescribe)\.(skip|only|todo|fails)\b|(^|[^\w.])x(it|describe)\(/;
/** `support.supported ? describe : describe.skip` switches nothing off: the machine decides whether the test can run. */
const BY_MACHINE = /\b(\w*[sS]upport\w*(\.supported)?|existsSync\([^?]*\))\s*\?\s*\w+\s*:\s*\w+\.skip\b/g;
/** Whether the change looks at the company in fewer places than before. A line that only moved, or came back in another form, doesn't count. */
const looks = (patch, sign) => (patch ?? "").split("\n").filter((line) => line[0] === sign && !/^\s*(\/\/|\*|\/\*)/.test(line.slice(1))).join("\n").match(/\bcompanyId\b/g)?.length ?? 0;

/** Lists of tests: a line more is a test more, and ordinary. A line less isn't. */
const TEST_LISTS = /^scripts\/run-vitest-stable-fork-native-suites\.json$/;
function onlyAdds(patch) {
  const lines = (sign) => (patch ?? "").split("\n").filter((line) => line.startsWith(sign)).map((line) => line.slice(1).trim().replace(/,$/, ""));
  const added = lines("+");
  return patch !== undefined && lines("-").every((line) => added.includes(line));
}

const ID = /^[0-9a-f]{8}$/;

/** One of our comments as { command, fields, problems }, or null if it isn't one. */
export function readComment(body) {
  const lines = String(body ?? "").replace(/\r/g, "").split("\n").map((line) => line.trim()).filter(Boolean);
  const command = /^\/(pass|no|review|review dry)$/.exec(lines[0] ?? "")?.[1];
  if (!command) return null;
  const allowed = command.startsWith("review") ? ["commit", "written-by"] : ["commit", "reader", "model", "ordinary"], fields = {}, problems = [];
  for (const [index, line] of lines.slice(1).entries()) {
    const match = /^([a-z-]+):\s*(.+)$/.exec(line);
    if (!match || !allowed.includes(match[1])) problems.push(`I can't read line ${index + 2}. Allowed are only: ${allowed.join(", ")}.`);
    else if (match[1] in fields) problems.push(`\`${match[1]}\` stands there twice.`);
    else fields[match[1]] = match[2].trim();
  }
  if (!/^[0-9a-f]{40}$/.test(fields.commit ?? "")) problems.push("`commit` must be the full commit, 40 characters.");
  if (command.startsWith("review")) {
    const writers = (fields["written-by"] ?? "").split(",").map((id) => id.trim()).filter(Boolean);
    if (writers.length === 0 || writers.some((id) => !ID.test(id))) problems.push("`written-by` must be the ids of all who wrote a version, 8 characters each. No names here, this page is public.");
    fields.writers = writers;
  } else {
    if (!ID.test(fields.reader ?? "")) problems.push("`reader` must be an id, 8 characters.");
    if (!/^m\d{1,3}$/.test(fields.model ?? "")) problems.push("`model` must be a number from the list, like m3.");
    if (command === "pass" && fields.ordinary !== "yes") problems.push("A pass here needs the line `ordinary: yes`: the reader has read that it touches none of the kinds that a person marks.");
  }
  return { command, fields, problems };
}

/** What stands against the mark, and who has passed the commit. */
export function checkReview({ request, pull, comments, timeline, files, statuses, checks }) {
  const problems = [], commit = request.commit;
  if (pull.state !== "open") problems.push(`The pull request is ${pull.state}.`);
  if (pull.head.sha !== commit) problems.push(`Its head is ${pull.head.sha} now, the word was for ${commit}. Each push needs two new words, an empty one too.`);
  const lastMark = statuses.find((status) => status.context === CONTEXT);
  if (lastMark && ["failure", "error"].includes(lastMark.state)) problems.push(`Somebody has set \`${CONTEXT}\` to ${lastMark.state} on this commit. That stays until there is a new one.`);

  if (pull.labels.some((label) => label.name === SECURITY_LABEL) || timeline.some((event) => event.event === "labeled" && event.label?.name === SECURITY_LABEL)) {
    problems.push(`The label \`${SECURITY_LABEL}\` stands or stood here. Such a change gets its mark by hand only.`);
  }
  const gated = new Set();
  if (GATED_TITLE.test(pull.title)) gated.add("its title");
  if (files.length !== pull.changed_files) problems.push(`I see ${files.length} of ${pull.changed_files} files, so I can't judge the change.`);
  for (const file of files) {
    if (TEST_LISTS.test(file.filename) && file.status === "modified" && onlyAdds(file.patch)) continue;
    const isTest = TEST_FILE.test(file.filename);
    if (isTest && file.status === "removed") gated.add(`a test that is taken away (${file.filename})`);
    if (isTest && (file.patch ?? "").split("\n").some((line) => line.startsWith("+") && TEST_SWITCHED_OFF.test(line.replace(BY_MACHINE, "")))) gated.add(`a test that is switched off (${file.filename})`);
    for (const name of [file.filename, file.previous_filename].filter(Boolean)) for (const [pattern, what] of GATED_PATHS) if (pattern.test(name)) gated.add(`${what} (${file.filename})`);
    if (isTest) continue;
    if (looks(file.patch, "-") > looks(file.patch, "+")) gated.add(`fewer looks at the company than before (${file.filename})`);
    // GitHub leaves the text out of very large files. Unseen is never ordinary.
    if (file.patch === undefined && file.changes > 0) gated.add(`a file whose text I can't see (${file.filename})`);
    for (const line of (file.patch ?? "").split("\n")) if (/^[+-]/.test(line)) for (const [pattern, what] of GATED_LINES) if (pattern.test(line)) gated.add(`a line that ${what} (${file.filename})`);
  }
  if (gated.size > 0) problems.push(`This isn't an ordinary change. It touches ${[...gated].slice(0, 6).join("; ")}. Its mark is set by hand.`);

  // A no on this commit stays a no, whatever the same reader writes after it. Only a new commit takes it away.
  const passes = new Map(); let noes = 0, openNoes = 0, unread = 0;
  for (const comment of comments) {
    if (comment.user?.login !== OUR_APP || comment.user?.type !== "Bot") continue;
    const word = readComment(comment.body);
    if (!word || word.command.startsWith("review") || (/^[0-9a-f]{40}$/.test(word.fields.commit ?? "") && word.fields.commit !== commit)) continue;
    if (word.command === "no") word.fields.commit === commit ? noes += 1 : openNoes += 1;
    else if (comment.updated_at !== comment.created_at) problems.push("A reader's word on this commit was changed after it was written. It could have been a no, so this commit gets its mark by hand.");
    else if (word.problems.length > 0) unread += 1;
    else passes.set(word.fields.reader, word);
  }
  if (noes > 0) problems.push("A reader has said no to this commit. Only a new commit takes that away.");
  if (openNoes > 0) problems.push("A no without its full commit stands here, so I can't tell what it meant. This pull request gets its mark by hand.");
  if (timeline.some((event) => event.event === "comment_deleted")) problems.push("A comment was deleted here. It could have been a no, so this pull request gets its mark by hand.");
  const readers = [...passes.values()].filter((word) => !request.writers.includes(word.fields.reader));
  if (readers.length < passes.size) problems.push("One who wrote it has passed it. That doesn't count.");
  if (readers.length < 2) problems.push(`Two readers have to pass exactly this commit. I find ${readers.length}${unread > 0 ? `, and ${unread} with a line that I can't read. A pass has four lines after \`/pass\` and no condition` : ""}.`);
  else if (new Set(readers.map((word) => word.fields.model)).size < 2) problems.push("The readers have the same model. It takes two.");

  // Tests on this line have known reds; `ci-count` answers for those. Without it, no red and no running check passes.
  const counted = statuses.find((status) => status.context === "ci-count")?.state === "success";
  for (const check of checks) {
    if (/^Mergify /.test(check.name) || check.name === "Set review") continue;
    if (check.status !== "completed") problems.push(`Check "${check.name}" hasn't ended.`);
    else if (!["success", "neutral", "skipped"].includes(check.conclusion) && !counted) problems.push(`Check "${check.name}" is ${check.conclusion}, and \`ci-count\` isn't set.`);
  }
  // `review-trial` only tries out a signer. Nothing waits for it.
  for (const name of new Set(statuses.map((status) => status.context))) {
    if (name === TRIAL) continue;
    const last = statuses.find((status) => status.context === name);
    if (name !== CONTEXT && last.state !== "success") problems.push(`The mark \`${name}\` is ${last.state}.`);
  }
  return { problems, readers: readers.map((word) => word.fields.reader) };
}

const execute = promisify(execFile);
async function gh(...args) {
  const { stdout } = await execute("gh", ["api", ...args], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024, timeout: 120_000 });
  return stdout.trim() ? JSON.parse(stdout) : null;
}
async function all(api, path, pick = (page) => page) {
  const found = [];
  for (let page = 1; page <= 40; page += 1) {
    const part = pick(await api(`${path}${path.includes("?") ? "&" : "?"}per_page=100&page=${page}`));
    found.push(...part);
    if (part.length < 100) return found;
  }
  throw new Error(`more than 4000 entries at ${path}`);
}

/** `api` is GitHub; tests give their own. */
export async function handle({ repository, number, body, api = gh }) {
  const asked = readComment(body);
  if (!asked?.command.startsWith("review")) return { set: false, problems: ["The first line must be `/review` or `/review dry`."] };
  if (asked.problems.length > 0) return { set: false, problems: asked.problems };
  const base = `repos/${repository}`, request = { commit: asked.fields.commit, writers: asked.fields.writers };
  const [pull, comments, timeline, files, statuses, checks] = [await api(`${base}/pulls/${number}`), await all(api, `${base}/issues/${number}/comments`),
    await all(api, `${base}/issues/${number}/timeline`), await all(api, `${base}/pulls/${number}/files`), await all(api, `${base}/commits/${request.commit}/statuses`),
    await all(api, `${base}/commits/${request.commit}/check-runs`, (page) => page.check_runs)];
  const { problems, readers } = checkReview({ request, pull, comments, timeline, files, statuses, checks });
  if (problems.length > 0) return { set: false, problems };
  const about = `${request.commit}: passed by ${readers.join(" and ")}, written by ${request.writers.join(", ")}.`;
  if (asked.command === "review dry") return { set: false, problems: [], text: `Everything fits. This was a dry run, nothing is set.\n\n${about}` };
  // Looked at once more: the head, the label and the words can have changed in the meantime.
  const now = await api(`${base}/pulls/${number}`), later = await all(api, `${base}/issues/${number}/comments`);
  if (now.head.sha !== request.commit || now.state !== "open" || now.labels.some((label) => label.name === SECURITY_LABEL) || later.length !== comments.length) {
    return { set: false, problems: ["The pull request changed while I looked. Please ask again."] };
  }
  await api("-X", "POST", `${base}/statuses/${request.commit}`, "-f", "state=success", "-f", `context=${CONTEXT}`, "-f", `description=passed by two readers: ${readers.join(", ")}`.slice(0, 152));
  return { set: true, problems: [], text: `\`${CONTEXT}\` is set on ${about}` };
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
