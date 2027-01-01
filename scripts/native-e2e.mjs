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
//   node scripts/native-e2e.mjs --journeys --part=1/2   the guard, then the first
//                                         of two parts of the configs marked
//                                         "journeys": those Fix-line CI also
//                                         runs, before a merge. "seconds" in the
//                                         list says how long each takes there
//
// The job prebuilds server/ui-dist (PAPERCLIP_E2E_SKIP_UI_BUILD=1): the
// native configs add a NODE_OPTIONS loader that the server's own UI build
// child inherits and cannot run under. Native configs need
// PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY (doc/composer-stop.md).
import { spawn } from "node:child_process";
import { appendFileSync, existsSync, mkdtempSync, readdirSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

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

// Route the files in the base plan through the configs that own them. A config change selects that entire config.
function changedConfigs(configs, files) {
  const owners = new Map();
  for (const entry of configs) {
    // All the dedicated configs name their files as literals, either one string or a list.
    const source = readFileSync(path.join(E2E, entry.config), "utf8");
    const match = /^\s*testMatch:\s*(.+?),?\s*$/m.exec(source);
    if (!match) throw new Error(`Cannot read testMatch in ${entry.config}`);
    for (const file of [JSON.parse(match[1])].flat()) owners.set(file, entry.config);
  }
  const byConfig = new Map();
  for (const file of files) {
    if (!file.startsWith("tests/e2e/") || file.split("/").includes("..")) throw new Error("Invalid browser file");
    const name = file.slice("tests/e2e/".length);
    const local = path.join(path.dirname(name), SHARD_CONFIG);
    const config = name.endsWith(".config.ts") ? name : owners.get(name)
      ?? (name.endsWith(".fork.journey.ts") ? "fork-journeys.playwright.config.ts"
        : existsSync(path.join(E2E, local)) ? local : SHARD_CONFIG);
    if (!byConfig.has(config)) byConfig.set(config, []);
    if (name !== config) byConfig.get(config).push(file);
  }
  if (!byConfig.size) throw new Error("No changed browser files to run");
  return [...byConfig].map(([config, tests]) => ({
    ...configs.find(entry => entry.config === config), config, mode: "strict",
    tests: files.includes("tests/e2e/" + config) ? [] : tests,
  }));
}

async function runConfig(entry) {
  const name = entry.config.replace(/^playwright-|\.config\.ts$/g, "");
  if (entry.server === "authenticated" && !entry.tests) return { name, outcome: "not run", detail: entry.reason };
  const env = { ...process.env, PAPERCLIP_E2E_SKIP_LLM: "true" };
  if (entry.server === "authenticated") {
    env.PAPERCLIP_HOME = mkdtempSync(path.join(tmpdir(), "browser-auth-"));
    env.PAPERCLIP_CONFIG = env.PAPERCLIP_E2E_CONFIG_PATH = path.join(env.PAPERCLIP_HOME, "config.json");
    env.PAPERCLIP_DEPLOYMENT_MODE = "authenticated";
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
  console.log(`::group::${entry.config} (${entry.mode})`);
  // Each config keeps its own HTML report: the reporter empties its folder at
  // every finish, and the configs share tests/e2e/playwright-report. The
  // environment value wins over a config's outputFolder.
  const reportEnv = { ...env, PLAYWRIGHT_HTML_OUTPUT_DIR: path.join(ROOT, "tests/e2e/playwright-report", `native-${name}`) };
  // Playwright treats positional paths as regular expressions. Match only complete paths, never a similarly named spec.
  const filters = entry.tests ? ["--workers=1", ...entry.tests.map(file => file.replace(/[.*+?^${}()[\]\\]/g, "\\$&") + "$")] : [];
  const result = await run("npx", ["playwright", "test", "--config", path.join("tests/e2e", entry.config),
    "--output", path.join("tests/e2e/test-results", `native-${name}`), ...filters], reportEnv);
  console.log("::endgroup::");
  if (server) stopGroup(server);
  return { name, code: result.code, outcome: result.code === 0 ? "passed" : "failed", detail: result.code === 0 ? "" : `exit ${result.code}${result.signal ? ` (${result.signal})` : ""}` };
}

const configs = readList();
if (!check(configs)) process.exit(1);
if (process.argv.includes("--check")) {
  console.log(`native e2e listing: ${configs.length} configs, none unlisted`);
  process.exit(0);
}

/** The longest config first, each to the part that has the least so far. Every part gets the same answer. */
function partOf(entries, [part, parts]) {
  const shares = Array.from({ length: parts }, () => ({ seconds: 0, entries: [] }));
  for (const entry of [...entries].sort((a, b) => (b.seconds ?? 60) - (a.seconds ?? 60))) {
    const share = shares.reduce((least, next) => (next.seconds < least.seconds ? next : least));
    share.seconds += entry.seconds ?? 60;
    share.entries.push(entry);
  }
  return shares[part - 1].entries;
}

const changed = process.env.CHANGED_BROWSER_FILES;
const wanted = changed ? changedConfigs(configs, JSON.parse(changed))
  : process.argv.includes("--journeys") ? configs.filter((entry) => entry.journeys) : configs;
const [, part = "1", parts = "1"] = /^--part=([1-9])\/([1-9])$/.exec(process.argv.find((arg) => arg.startsWith("--part")) ?? "--part=1/1") ?? [null, "0"];
if (!Number(part) || Number(part) > Number(parts)) throw new Error("--part=N/M required, with N up to M");
const due = partOf(wanted, [Number(part), Number(parts)]);
if (!due.length) throw new Error(`part ${part}/${parts} has no config: fewer parts are enough`);
const ordered = [...due.filter((entry) => entry.mode === "strict"), ...due.filter((entry) => entry.mode === "report")];
const rows = [];
let strictFailed = false;
for (const entry of ordered) {
  const result = await runConfig(entry);
  rows.push({ ...result, mode: entry.mode, reason: entry.reason ?? "" });
  if (result.outcome !== "passed" && entry.mode === "strict") {
    strictFailed = true;
    console.log(`::error title=native e2e strict::${entry.config} ${result.outcome}: ${result.detail}`);
  } else if (result.outcome !== "passed") {
    const why = result.detail && result.detail !== entry.reason ? ` (${result.detail})` : "";
    console.log(`::warning title=native e2e report-only::${entry.config} ${result.outcome}${why}; listed reason: ${entry.reason}`);
  }
  // Close this config after its diagnostic, including when it could not start.
  console.log(`ci-count: ${entry.config} ended with ${result.code ?? 1}`);
}

const summary = [
  "| config | mode | result | detail |",
  "| --- | --- | --- | --- |",
  ...rows.map((row) => `| ${row.name} | ${row.mode} | ${row.outcome} | ${[...new Set([row.detail, row.mode === "report" ? row.reason : ""])].filter(Boolean).join("; ")} |`),
].join("\n");
console.log(summary);
if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `## Native e2e\n\n${summary}\n`);
process.exit(strictFailed ? 1 : 0);
