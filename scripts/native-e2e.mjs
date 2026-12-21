#!/usr/bin/env node
// Runs the Playwright configs the e2e shards leave out: every
// tests/e2e/playwright-*.config.ts. One runs strict unless
// tests/e2e/native-configs.json lists it with other settings, so a new config
// needs no entry there. A strict config's failure fails the run; a report
// config's failure is a warning with its recorded reason, so a red suite stays
// visible without blocking until it is fixed and made strict.
//
//   node scripts/native-e2e.mjs --check   only the guard: every listed config
//                                         exists, and Playwright finds every
//                                         *.fork.spec.ts from a config this
//                                         job runs (needs the dependencies)
//   node scripts/native-e2e.mjs           the guard, then every config
//
// The job prebuilds server/ui-dist (PAPERCLIP_E2E_SKIP_UI_BUILD=1): the
// native configs add a NODE_OPTIONS loader that the server's own UI build
// child inherits and cannot run under. Native configs need
// PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY (doc/composer-stop.md).
import { execFile, spawn } from "node:child_process";
import { appendFileSync, existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const E2E = path.join(ROOT, "tests/e2e");
const LIST = path.join(E2E, "native-configs.json");
const SHARD_CONFIG = "playwright.config.ts";
const present = readdirSync(E2E).filter((name) => /^playwright-.+\.config\.ts$/.test(name));

function readList() {
  const list = JSON.parse(readFileSync(LIST, "utf8"));
  if (list.version !== 1 || !Array.isArray(list.configs)) throw new Error(`${LIST}: version 1 with a configs array required`);
  for (const entry of list.configs) {
    if (!["strict", "report"].includes(entry.mode)) throw new Error(`${entry.config}: mode must be strict or report`);
    if (entry.mode === "report" && !entry.reason) throw new Error(`${entry.config}: a report config needs its reason`);
    if (entry.server && !["local_trusted", "authenticated"].includes(entry.server)) throw new Error(`${entry.config}: unknown server ${entry.server}`);
    if (entry.server && !Number.isInteger(entry.port)) throw new Error(`${entry.config}: a server config needs its port`);
  }
  const unlisted = present.filter((name) => !list.configs.some((entry) => entry.config === name));
  return [...list.configs, ...unlisted.map((config) => ({ config, mode: "strict" }))];
}

// The spec files in which Playwright finds a test when it runs this config.
// Its JSON also holds the web server's environment, so only its error messages are ever printed.
async function specsOf({ config }) {
  const args = ["playwright", "test", "--config", path.join("tests/e2e", config), "--list", "--reporter=json"];
  // Listing starts no server, so it must not ask for the prebuilt UI.
  const options = { cwd: ROOT, env: { ...process.env, PAPERCLIP_E2E_SKIP_LLM: "true", PAPERCLIP_E2E_SKIP_UI_BUILD: "" }, maxBuffer: 64 * 1024 * 1024 };
  const [stdout, stderr] = await new Promise((resolve) => execFile("npx", args, options, (_error, ...output) => resolve(output)));
  let list;
  try { list = JSON.parse(stdout); } catch { return { files: [], errors: [/^\w*Error: .*/m.exec(stderr)?.[0] ?? "no JSON list"] }; }
  return {
    files: list.suites.map((suite) => path.resolve(list.config.rootDir, suite.file)),
    errors: list.errors.map((error) => (error.message ?? "unknown error").split("\n")[0]),
  };
}

async function check(configs) {
  const listed = configs.map((entry) => entry.config);
  // runConfig never starts an authenticated-server config, so it covers no spec.
  const lists = await Promise.all(configs.filter((entry) => present.includes(entry.config) && entry.server !== "authenticated")
    .map(async (entry) => ({ config: entry.config, ...(await specsOf(entry)) })));
  const found = new Set(lists.flatMap((list) => list.files));
  const problems = [
    ...lists.flatMap((list) => list.errors.map((error) => `${list.config}: Playwright cannot list its tests: ${error}`)),
    // The default config ignores *.fork.spec.ts, so one that no other config finds would never run.
    ...readdirSync(E2E, { recursive: true }).filter((name) => name.endsWith(".fork.spec.ts") && !found.has(path.join(E2E, name)))
      .map((name) => `${name}: no tests/e2e/playwright-*.config.ts that this job runs finds a test in it; name it *.fork.journey.ts to run it on the shared server, or give it a config`),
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
  const name = entry.config.replace(/^playwright-|\.config\.ts$/g, "");
  if (entry.server === "authenticated") return { name, outcome: "not run", detail: entry.reason };
  const env = { ...process.env, PAPERCLIP_E2E_SKIP_LLM: "true" };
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
  const result = await run("npx", ["playwright", "test", "--config", path.join("tests/e2e", entry.config), "--output", path.join("tests/e2e/test-results", `native-${name}`)], reportEnv);
  console.log("::endgroup::");
  if (server) stopGroup(server);
  return { name, outcome: result.code === 0 ? "passed" : "failed", detail: result.code === 0 ? "" : `exit ${result.code}${result.signal ? ` (${result.signal})` : ""}` };
}

const configs = readList();
if (!(await check(configs))) process.exit(1);
if (process.argv.includes("--check")) {
  console.log(`native e2e listing: ${configs.length} configs, every fork spec is found by one`);
  process.exit(0);
}

const ordered = [...configs.filter((entry) => entry.mode === "strict"), ...configs.filter((entry) => entry.mode === "report")];
const rows = [];
let strictFailed = false;
for (const entry of ordered) {
  const result = await runConfig(entry);
  rows.push({ ...result, mode: entry.mode, reason: entry.reason ?? "" });
  if (result.outcome === "passed") continue;
  if (entry.mode === "strict") {
    strictFailed = true;
    console.log(`::error title=native e2e strict::${entry.config} ${result.outcome}: ${result.detail}`);
  } else {
    const why = result.detail && result.detail !== entry.reason ? ` (${result.detail})` : "";
    console.log(`::warning title=native e2e report-only::${entry.config} ${result.outcome}${why}; listed reason: ${entry.reason}`);
  }
}

const summary = [
  "| config | mode | result | detail |",
  "| --- | --- | --- | --- |",
  ...rows.map((row) => `| ${row.name} | ${row.mode} | ${row.outcome} | ${[...new Set([row.detail, row.mode === "report" ? row.reason : ""])].filter(Boolean).join("; ")} |`),
].join("\n");
console.log(summary);
if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `## Native e2e\n\n${summary}\n`);
process.exit(strictFailed ? 1 : 0);
