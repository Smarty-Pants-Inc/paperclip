// Compare the full line on both trees. A PR's short list is not a loss:
// those tests still run on push. Run from the tested merge, with dependencies
// installed, passing its first parent (the target branch) as the base.
import { execFile, execFileSync } from "node:child_process";
import { existsSync, globSync, mkdtempSync, readFileSync, rmSync, symlinkSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import { promisify } from "node:util";

const head = process.cwd();
const { parse } = createRequire(join(head, "package.json"))("yaml");
const base = process.argv[2];
const scope = process.argv[3] ?? "--all";
const only = process.argv[4]; // The folder whose list this process prints: the two lists are made side by side.
if (!["--all", "--core", "--browser"].includes(scope)) throw new Error("Unknown inventory scope");
if (scope === "--core" && !only) {
  console.log("Node and Vitest only: browser files not checked here. See the browser report in the journeys job; if skipped, browser files not checked.");
}
if (!/^[a-f0-9]{40}$/.test(base ?? "")) throw new Error("Expected a base commit SHA");
const run = (cwd, command, ...args) => execFileSync(command, args, {
  cwd, encoding: "utf8", maxBuffer: 64 << 20, env: { ...process.env, CI: "true" },
});
const tracked = (cwd, ...paths) =>
  run(cwd, "git", "ls-files", "-z", "--", ...paths).split("\0").filter(Boolean);
const read = (cwd, file) => readFileSync(join(cwd, file), "utf8");

// A server file must be both discoverable and assigned. Request one partition
// per group to get the union without rebuilding the plan for every machine.
function serverPlan(cwd) {
  const lane = group => JSON.parse(execFileSync(process.execPath, [
    "scripts/run-vitest-stable.mjs", "--dry-run", "--shard-index", "0", "--shard-count", "1",
    ...(group ? ["--mode", "general", "--group", group] : ["--mode", "serialized"]),
  ], {
    cwd, encoding: "utf8", maxBuffer: 64 << 20,
    env: { ...process.env, CI: "true", PAPERCLIP_CI_FULL: "1", PAPERCLIP_CI_NATIVE_RUNNER_LANE: "1",
      PAPERCLIP_CI_TEST_SELECTION: "", PAPERCLIP_CI_EXCLUDE_NIGHTLY: "" },
  }));
  return new Set([
    ...lane("general-server-without-chat").selectedGeneralServerSuites,
    ...lane("general-server-native-runner").selectedGeneralServerSuites,
    ...lane("general-chat").selectedChatSuites,
    ...lane().selectedSerializedSuites,
  ]);
}

// Read the commands, not comments, from the workflow. These are the direct
// test invocations and the tests[] arrays used by the policy job.
function commands(job) {
  // YAML parses bare false as a boolean, but Actions expressions are strings.
  const disabled = value => value === false || /^\s*(?:false|\$\{\{\s*false\s*\}\})\s*$/i.test(value);
  if (disabled(job?.if)) return [];
  return (job?.steps ?? []).filter(step => step.run && !disabled(step.if))
    .map(step => step.run.replace(/(^|\s)#.*$/gm, "$1"));
}

function nodeFiles(cwd, jobs, node) {
  const direct = [];
  const launched = [];
  const patterns = text => [...text.matchAll(/(?:^|[\s('"])(?:\.\/)?((?:scripts|\.github|tests)\/[\w.*?/-]+\.(?:test|node-test)\.[cm]?[jt]s)\b/gm)]
    .flatMap(([, pattern]) => globSync(pattern, { cwd }));
  for (const step of [...commands(jobs.policy), ...commands(jobs.docker_context_integrity)]) {
    for (const [, runner, args] of step.matchAll(/\bnode\s+("\$CI_NODE_TEST"|--test|scripts\/ci-profile\/node-test\.mjs)\s+([^;\n]+)/g)) {
      const paths = args.includes('${tests[@]}') ? patterns(step) : patterns(args);
      (runner === "--test" ? direct : launched).push(...paths);
    }
  }
  if (commands(jobs.typecheck_release_registry).some(cmd => cmd.includes("pnpm run test:release-registry"))) {
    launched.push(...patterns(JSON.parse(read(cwd, "package.json")).scripts["test:release-registry"]));
  }
  if (commands(jobs.verify_runner_e2e_support).some(cmd => /run-unit\.mjs|test:e2e:runner:unit/.test(cmd))) {
    launched.push(...JSON.parse(node("tests/runner-e2e/run-unit.mjs", "--dry-run")).nodeTestFiles);
  }
  const prep = JSON.parse(node("packages/paperclip-runner/scripts/run-prep-tests.mjs", "--dry-run"));
  launched.push(...prep.files.map(file => "packages/paperclip-runner/" + file),
    ...tracked(cwd, "packages/paperclip-eval-kernel/test/*.test.mjs"));
  // The older launcher runs everything. Newer trees expose the same selector
  // that is used when starting node --test.
  const selected = JSON.parse(node("--input-type=module", "-e",
    'import * as gate from "./scripts/ci/unit-gate.mjs"; const files = process.argv.slice(1);' +
    'console.log(JSON.stringify(gate.nodeTestArgs && files.length ? gate.nodeTestArgs(files) : files))',
    ...launched.filter(file => existsSync(join(cwd, file)))));
  return [...direct, ...selected];
}

function browserFiles(cwd, jobs, node) {
  const files = new Set();
  function list(config, ...args) {
    // Only discovery may return an empty list: compare it to the base so
    // every lost journey is named. Collection errors must still fail.
    const report = JSON.parse(node("node_modules/@playwright/test/cli.js", "test", "--list", "--pass-with-no-tests", "--reporter=json",
      "--config", "tests/e2e/" + config, ...args));
    if (report.errors.length) throw new Error("Playwright discovery failed: " + config);
    for (const suite of report.suites) files.add(relative(cwd, join(report.config.rootDir, suite.file)));
  }
  const line = commands(jobs.e2e_shards).join("\n");
  if (line.includes("pnpm run test:e2e")) {
    const specs = node("scripts/e2e-shard.mjs", "--shard-index", "0", "--shard-count", "1").trim().split(/\s+/);
    list("playwright.config.ts", ...specs);
  }
  const projects = ["fork-parallel", "fork-serial"].filter(project => line.includes("--project " + project));
  if (projects.length) list("fork-journeys.playwright.config.ts", ...projects.map(project => "--project=" + project));
  if (jobs.own_server_journeys?.with?.journeys) {
    for (const entry of JSON.parse(read(cwd, "tests/e2e/native-configs.json")).configs) {
      if (entry.journeys) list(entry.config);
    }
  }
  return files;
}

function inventory(cwd) {
  const node = (...args) => run(cwd, process.execPath, ...args);
  const { jobs } = parse(read(cwd, ".github/workflows/fix-line-ci.yml"));
  if (scope === "--browser") return browserFiles(cwd, jobs, node);
  const files = new Set();
  function vitest(...args) {
    const rows = JSON.parse(node("node_modules/vitest/vitest.mjs", "list",
      "--filesOnly", "--json", "--maxWorkers=2", ...args));
    for (const row of rows) files.add(relative(cwd, row.file));
  }
  vitest("--exclude", "**/dist/**");
  if (!files.size) throw new Error("Empty root test inventory");
  const assigned = serverPlan(cwd);
  for (const file of files) {
    if (file.startsWith("server/") && !assigned.has(file)) files.delete(file);
  }
  vitest("--root", "packages/paperclip-runner");
  vitest("--config", "tests/runner-e2e/vitest.config.ts");
  const providers = JSON.parse(node("--input-type=module", "-e",
    'import {providersWithTests} from "./scripts/test-sandbox-providers.mjs";' +
    'console.log(JSON.stringify(providersWithTests({root:process.cwd()})))'));
  for (const provider of providers) vitest("--root", provider);

  for (const file of nodeFiles(cwd, jobs, node)) files.add(file);
  if (scope === "--all") for (const file of browserFiles(cwd, jobs, node)) files.add(file);
  const packageLauncher = read(cwd, "packages/paperclip-runner/scripts/run-pr-vitest-lane.mjs");
  for (const [, file] of packageLauncher.matchAll(/"(server\/test-baselines\/[\w./-]+\.test\.ts)"/g)) {
    if (existsSync(join(cwd, file))) files.add(file);
  }
  return files;
}

if (only) {
  const files = JSON.stringify([...inventory(only)]);
  await new Promise(done => process.stdout.write(files, done));
  process.exit(0);
}

// Look for the subject of an unlisted test in its path or case titles, not
// incidental imports, permission fields or credentials in shared setup.
const sensitive = [
  /secret|credential|(?:api|private|signing)[-_ ]?key|password|bearer|redact|(?:access|auth|refresh|session)[-_ ]?token/i,
  /forbidden|private[-_ ]?word|(?:customer|client)[-_ ]?name|censor/i,
  /auth[zn]|authori[sz]|permission|access|membership|denied|unauthenticated|\b40[13]\b/i,
  /(?:cross|other|another|foreign|wrong|different|between)[-_ ]?(?:tenant|company|companies|client|user|workspace)/i,
  /(?:tenant|company|client)[-_ ]?(?:isolation|boundary|scope)|(?:run|provider|session)[-_ ]?trace/i,
];

function protects(file, source) {
  if (sensitive.some(rule => rule.test(file))) return true;
  const titles = source.matchAll(/(?:\b(?:describe|suite|it|test)\w*(?:\.\w+)*|\))\s*\(\s*["'`]([^\n]+)/g);
  for (const [, title] of titles) if (sensitive.some(rule => rule.test(title))) return true;
  return /\b(?:toBe|toEqual|expect|status)\(\s*40[13]\s*\)/.test(source);
}

// An exact move must still be selected. A move to a disabled name or to a
// directory outside discovery is a loss, even if Git calls it a rename.
function moves() {
  const changes = run(head, "git", "diff", "--name-status", "-z", "--find-renames=100%",
    "--diff-filter=R", base, "--").split("\0");
  const result = new Map();
  for (let i = 0; i < changes.length - 1; i += 3) {
    if (changes[i] === "R100") result.set(changes[i + 1], changes[i + 2]);
  }
  return result;
}

// Only an unmodified, conflict-free Git revert of one first-parent change
// qualifies. Test the candidate in the disposable base checkout. A shallow
// or otherwise unprovable rollback stays red.
function exactRevert(before, file) {
  try {
    if (!run(before, "git", "show", "-s", "--format=%P", base).trim()) {
      run(before, "git", "fetch", "--quiet", "--no-tags", "--filter=blob:none", "--depth=64", "origin", base);
    }
    // A workflow-only revert changes selection without touching the test.
    // Use the sole changed path in that case, never as a substitute for
    // checking the complete tree produced by Git below.
    const changed = run(head, "git", "diff", "--name-only", "--no-renames", "-z", base, "--").split("\0").filter(Boolean);
    const candidate = changed.length === 1 ? changed[0] : file;
    const landed = run(before, "git", "log", "--first-parent", "-1", "--format=%H", base, "--", candidate).trim();
    if (!landed) return false;
    run(before, "git", "revert", "--no-commit", "--mainline", "1", landed);
    const expected = run(before, "git", "write-tree").trim();
    run(head, "git", "diff", "--quiet", expected, "--");
    return true;
  } catch {
    return false;
  }
}

function retirements(cwd) {
  const file = "scripts/ci/test-retirements.json";
  return existsSync(join(cwd, file)) ? JSON.parse(read(cwd, file)) : {};
}

// A list of files can only get shorter when a file goes or moves, or when something changes that chooses them. Most
// pull requests do neither, and then there's nothing to compare. A browser test is found by loading its file, so
// there any change below tests/e2e counts.
function nothingToLose() {
  const changes = run(head, "git", "diff", "--name-status", "-z", "--no-renames", base, "--").split("\0");
  for (let i = 0; i < changes.length - 1; i += 2) {
    const [status, file] = [changes[i], changes[i + 1]];
    if (status !== "A" && status !== "M") return false;
    if (/^(?:\.github|scripts)\/|(?:^|\/)(?:package|tsconfig[^/]*)\.json$|(?:^|\/)[^/]*config[^/]*\.\w+$|(?:^|\/)scripts\/|^tests\/[^/]*$|\.ya?ml$|^\.[^/]+$/.test(file)) return false;
    if (scope !== "--core" && file.startsWith("tests/e2e/")) return false;
    if (status === "A" && !/\.(?:tsx?|mjs|md|sql|css|svg|png)$/.test(file)) return false;
  }
  return changes.length > 1;
}
if (nothingToLose()) {
  console.log("No file was deleted or moved, and nothing that chooses tests has changed: no test can be lost.");
  process.exit(0);
}

const scratch = mkdtempSync(join(tmpdir(), "test-gate-"));
const before = join(scratch, "base");
try {
  run(head, "git", "worktree", "add", "--quiet", "--detach", before, base);
  try {
    // Use the same installed toolchain for both inventories. Do not install
    // packages or run their build scripts a second time.
    for (const manifest of tracked(before, "package.json", "**/package.json")) {
      const modules = join(dirname(manifest), "node_modules");
      if (existsSync(join(head, modules))) symlinkSync(join(head, modules), join(before, modules), "dir");
    }
    // Listing the reasoning-display journey needs a prebuilt UI on both
    // sides. No browser or server is started by Playwright --list.
    if (scope !== "--core" && existsSync(join(head, "server/ui-dist/index.html"))) {
      symlinkSync(join(head, "server/ui-dist"), join(before, "server/ui-dist"), "dir");
    }
    const { guards, pendingReview = [] } = JSON.parse(read(before, "scripts/ci/unit-gate-keep.json"));
    const { always } = JSON.parse(read(before, "scripts/ci/near-suites.json"));
    const protectedFiles = new Set([...guards, ...pendingReview, ...always]);
    const declared = retirements(head);
    const renamed = moves();
    const list = async folder => {
      const { stdout } = await promisify(execFile)(process.execPath, [process.argv[1], base, scope, folder], { cwd: head, maxBuffer: 64 << 20 });
      return new Set(JSON.parse(stdout));
    };
    const [previous, current] = await Promise.all([list(before), list(head)]);
    const lost = [...previous].filter(file => !current.has(file) && !current.has(renamed.get(file))).sort();
    console.log(`Line test files: base ${previous.size}, change ${current.size}, no longer selected ${lost.length}`);
    const guardsLost = lost.filter(file => protectedFiles.has(file) || protects(file, read(before, file)));
    const rollback = guardsLost.length > 0 && exactRevert(before, guardsLost[0]);
    for (const file of lost) {
      const guard = guardsLost.includes(file);
      const reason = typeof declared[file] === "string" ? declared[file].trim() : "";
      const label = rollback ? "Exact revert" : guard ? "LOST GUARD" : "Not selected";
      console.log(`${label}: ${JSON.stringify(file)}${reason ? " — " + JSON.stringify(reason) : ""}`);
    }
    if (guardsLost.length && !rollback) {
      console.log("Restore the lost guards. For intentional removals, ask the merge lead to sign the exact PR head " +
        "and list of files on the pull request. One signature may cover the whole list. A reason alone is not approval.");
      process.exitCode = 1;
    }
  } finally {
    run(head, "git", "worktree", "remove", "--force", before);
  }
} finally {
  rmSync(scratch, { recursive: true, force: true });
}
