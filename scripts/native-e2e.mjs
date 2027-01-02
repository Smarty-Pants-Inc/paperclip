#!/usr/bin/env node
// Runs the Playwright configs the e2e shards leave out, as listed in
// tests/e2e/native-configs.json. A strict config's failure fails the run; a
// report config's failure is a warning with its recorded reason, so a red
// suite stays visible without blocking until it is fixed and made strict.
//
//   node scripts/native-e2e.mjs --check   only the listing guard: every
//                                         tests/e2e/playwright-*.config.ts
//                                         is listed, every listed one exists
//   node scripts/native-e2e.mjs           the guard, then every config
//   node scripts/native-e2e.mjs --part=1/9   the guard, then the first of nine
//                                         parts. "seconds" in the list says how
//                                         long each config takes on GitHub; two
//                                         numbers cut it in two pieces
//   node scripts/native-e2e.mjs --journeys --part=1/2   only the configs marked
//                                         "journeys": those Fix-line CI also
//                                         runs, before a merge
//   node scripts/native-e2e.mjs --part=1/2 --flows=JSON   the configs and pieces that
//                                         scripts/ci/edited-flows.mjs put into this
//                                         part, because a pull request edits them
//     --ended=FILE                        also writes a line there as each
//                                         config ends
//   node scripts/native-e2e.mjs --whole=DIR   reads those files of all parts, and
//                                         is red if a config or a piece has no end
//                                         there, or more than one
//
// The job prebuilds server/ui-dist (PAPERCLIP_E2E_SKIP_UI_BUILD=1): the
// native configs add a NODE_OPTIONS loader that the server's own UI build
// child inherits and cannot run under. Native configs need
// PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY (doc/composer-stop.md).
import { spawn } from "node:child_process";
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { deal, labelOf, piecesOf } from "./ci/flow-parts.mjs";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const E2E = path.join(ROOT, "tests/e2e");
const LIST = path.join(E2E, "native-configs.json");
const SHARD_CONFIG = "playwright.config.ts";

function readList() {
  const list = JSON.parse(readFileSync(LIST, "utf8"));
  if (list.version !== 1 || !Array.isArray(list.configs)) throw new Error(`${LIST}: version 1 with a configs array required`);
  for (const entry of list.configs) {
    if (!["strict", "report"].includes(entry.mode)) throw new Error(`${entry.config}: mode must be strict or report`);
    if (entry.mode === "report" && !entry.reason) throw new Error(`${entry.config}: a report config needs its reason`);
    if (entry.journeys && entry.mode !== "strict") throw new Error(`${entry.config}: a config that runs before a merge must be strict`);
    if (entry.journeys && Array.isArray(entry.seconds)) throw new Error(`${entry.config}: a config that runs before a merge stays in one piece, the count wants its one end`);
    if (entry.server && !["local_trusted", "authenticated"].includes(entry.server)) throw new Error(`${entry.config}: unknown server ${entry.server}`);
    if (entry.server && !Number.isInteger(entry.port)) throw new Error(`${entry.config}: a server config needs its port`);
  }
  return list.configs;
}

function check(configs) {
  const listed = configs.map((entry) => entry.config);
  const present = readdirSync(E2E).filter((name) => /^playwright-.+\.config\.ts$/.test(name));
  const problems = [
    ...present.filter((name) => !listed.includes(name)).map((name) => `${name} is not listed in tests/e2e/native-configs.json, so no CI job runs it`),
    ...listed.filter((name) => !present.includes(name)).map((name) => `${name} is listed but missing`),
    ...listed.filter((name, i) => listed.indexOf(name) !== i).map((name) => `${name} is listed twice`),
    ...listed.filter((name) => name === SHARD_CONFIG).map((name) => `${name} belongs to the e2e shards`),
  ];
  for (const problem of problems) console.error(`::error title=native e2e listing::${problem}`);
  return problems.length === 0;
}

function run(command, args, env, label) {
  return new Promise((resolve) => {
    const child = spawn(command, args, { cwd: ROOT, env, stdio: "inherit", detached: label === "server" });
    child.once("error", (error) => resolve({ code: 1, error }));
    child.once("close", (code, signal) => resolve({ code: code ?? 1, signal }));
    if (label === "server") resolve({ child });
  });
}

async function waitForHealth(port, seconds) {
  const deadline = Date.now() + seconds * 1000;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`http://127.0.0.1:${port}/api/health`);
      if (response.ok) return true;
    } catch {}
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  return false;
}

function stopGroup(child) {
  try { process.kill(-child.pid, "SIGTERM"); } catch {}
}

async function runConfig(entry) {
  const name = entry.config.replace(/^playwright-|\.config\.ts$/g, "") + (entry.piece ? `-${entry.piece.replace("/", "-of-")}` : "");
  if (entry.server === "authenticated" && !option("flows")) return { name, outcome: "not run", detail: entry.reason };
  const env = { ...process.env, PAPERCLIP_E2E_SKIP_LLM: "true" };
  // Whoever edits this one needs its result: its server asks people to sign in, and the test reads that server's config.
  if (entry.server === "authenticated") {
    env.PAPERCLIP_HOME = mkdtempSync(path.join(tmpdir(), "native-e2e-"));
    env.PAPERCLIP_CONFIG = env.PAPERCLIP_E2E_CONFIG_PATH = path.join(env.PAPERCLIP_HOME, "config.json");
    env.PAPERCLIP_DEPLOYMENT_MODE = "authenticated";
    env.BETTER_AUTH_SECRET ??= "playwright-e2e-native-auth-secret";
  }
  if (entry.native) {
    for (const key of ["PAPERCLIP_STOP_FAKE_CODEX", "PAPERCLIP_RUNNER_BINARY"]) {
      if (!env[key] || !existsSync(env[key])) return { name, outcome: "failed", detail: `${key} must name a built binary` };
    }
  }
  let server = null;
  if (entry.server) {
    env.PAPERCLIP_E2E_PORT = String(entry.port);
    const serverEnv = { ...env, PORT: String(entry.port), PAPERCLIP_INSTANCE_ID: `native-e2e-${name}` };
    ({ child: server } = await run(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"], serverEnv, "server"));
    if (!(await waitForHealth(entry.port, 240))) {
      stopGroup(server);
      return { name, outcome: "failed", detail: `its ${entry.server} server never answered /api/health on ${entry.port}` };
    }
  }
  console.log(`::group::${labelOf(entry)} (${entry.mode})`);
  // Each config keeps its own HTML report: the reporter empties its folder at
  // every finish, and the configs share tests/e2e/playwright-report. The
  // environment value wins over a config's outputFolder.
  const reportEnv = { ...env, PLAYWRIGHT_HTML_OUTPUT_DIR: path.join(ROOT, "tests/e2e/playwright-report", `native-${name}`) };
  const result = await run("npx", ["playwright", "test", "--config", path.join("tests/e2e", entry.config), "--output", path.join("tests/e2e/test-results", `native-${name}`), ...(entry.piece ? [`--shard=${entry.piece}`] : [])], reportEnv);
  console.log("::endgroup::");
  if (server) stopGroup(server);
  return { name, code: result.code, outcome: result.code === 0 ? "passed" : "failed", detail: result.code === 0 ? "" : `exit ${result.code}${result.signal ? ` (${result.signal})` : ""}` };
}

/** The value of --name=value. */
const option = (name) => process.argv.find((arg) => arg.startsWith(`--${name}=`))?.slice(name.length + 3);

function summarize(title, text) {
  console.log(text);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `## ${title}\n\n${text}\n`);
}

/** A part that was cut off names nothing by itself: hold what all parts wrote down against the list. */
function whole(due, dir) {
  const files = existsSync(dir) ? readdirSync(dir, { recursive: true }).filter((name) => name.endsWith(".jsonl")) : [];
  const ends = files.flatMap((name) => readFileSync(path.join(dir, name), "utf8").split("\n").flatMap((line) => {
    // A line that was cut off while it was written is no end.
    try { return [JSON.parse(line)]; } catch { return []; }
  }));
  let complete = true;
  const rows = due.map((entry) => {
    const label = labelOf(entry);
    const mine = ends.filter((end) => end.config === label);
    if (mine.length !== 1) {
      complete = false;
      console.log(`::error title=native e2e whole::${label} ${mine.length ? `ended ${mine.length} times` : "did not end in any part"}`);
    }
    const shown = (key) => mine.map((end) => end[key]).join(", ") || "-";
    return `| ${label} | ${entry.mode} | ${shown("part")} | ${shown("seconds")} | ${mine.length ? shown("outcome") : "did not end"} |`;
  });
  summarize("Native e2e, all parts", ["| config | mode | part | seconds | result |", "| --- | --- | --- | --- | --- |", ...rows].join("\n"));
  return complete;
}

const configs = readList();
if (!check(configs)) process.exit(1);
if (option("whole")) process.exit(whole(piecesOf(configs), option("whole")) ? 0 : 1);
if (process.argv.includes("--check")) {
  console.log(`native e2e listing: ${configs.length} configs, none unlisted`);
  process.exit(0);
}

/** The flows that the first job of Fix-line CI names, and whether their failure counts, as it says. */
function named(flows) {
  const pieces = piecesOf(configs);
  return flows.map(({ flow, mode }) => {
    const entry = pieces.find((piece) => labelOf(piece) === flow);
    if (!entry) throw new Error(`${flow} is not in tests/e2e/native-configs.json`);
    return { ...entry, mode };
  });
}

const wanted = process.argv.includes("--journeys") ? configs.filter((entry) => entry.journeys) : piecesOf(configs);
const [, part = "1", parts = "1"] = /^--part=([1-9])\/([1-9])$/.exec(process.argv.find((arg) => arg.startsWith("--part")) ?? "--part=1/1") ?? [null, "0"];
if (!Number(part) || Number(part) > Number(parts)) throw new Error("--part=N/M required, with N up to M");
const due = option("flows") ? named(JSON.parse(option("flows"))) : deal(wanted, Number(parts))[Number(part) - 1].entries;
if (!due.length) throw new Error(`part ${part}/${parts} has no config: fewer parts are enough`);
const ordered = [...due.filter((entry) => entry.mode === "strict"), ...due.filter((entry) => entry.mode === "report")];
const rows = [];
const endedFile = option("ended");
if (endedFile) mkdirSync(path.dirname(endedFile), { recursive: true });
let strictFailed = false;
for (const entry of ordered) {
  const started = Date.now();
  const result = await runConfig(entry);
  rows.push({ ...result, mode: entry.mode, reason: entry.reason ?? "" });
  if (result.outcome !== "passed" && entry.mode === "strict") {
    strictFailed = true;
    console.log(`::error title=native e2e strict::${labelOf(entry)} ${result.outcome}: ${result.detail}`);
  } else if (result.outcome !== "passed") {
    const why = result.detail && result.detail !== entry.reason ? ` (${result.detail})` : "";
    console.log(`::warning title=native e2e report-only::${labelOf(entry)} ${result.outcome}${why}; listed reason: ${entry.reason}`);
  }
  // Close this config after its diagnostic, including when it could not start.
  console.log(`ci-count: ${labelOf(entry)} ended with ${result.code ?? 1}`);
  if (endedFile) appendFileSync(endedFile, `${JSON.stringify({ config: labelOf(entry), part: `${part}/${parts}`, seconds: Math.round((Date.now() - started) / 1000), outcome: result.outcome })}\n`);
}

summarize("Native e2e", [
  "| config | mode | result | detail |",
  "| --- | --- | --- | --- |",
  ...rows.map((row) => `| ${row.name} | ${row.mode} | ${row.outcome} | ${[...new Set([row.detail, row.mode === "report" ? row.reason : ""])].filter(Boolean).join("; ")} |`),
].join("\n"));
process.exit(strictFailed ? 1 : 0);
