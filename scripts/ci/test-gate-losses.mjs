// Compare the full line on both trees. A PR's short list is not a loss:
// those tests still run on push. Run from the tested merge, with dependencies
// installed, passing its first parent (the target branch) as the base.
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";

const head = process.cwd();
const base = process.argv[2];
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

function inventory(cwd) {
  const node = (...args) => run(cwd, process.execPath, ...args);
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

  const support = JSON.parse(node("tests/runner-e2e/run-unit.mjs", "--dry-run"));
  const prep = JSON.parse(node("packages/paperclip-runner/scripts/run-prep-tests.mjs", "--dry-run"));
  const registry = JSON.parse(read(cwd, "package.json")).scripts["test:release-registry"];
  // Also include direct Node test commands and script arrays from the workflow.
  const workflow = read(cwd, ".github/workflows/fix-line-ci.yml");
  const policy = workflow.matchAll(/(?:^|[\s('"])(?:\.\/)?(scripts\/[\w./-]+\.test\.[cm]?[jt]s)\b/gm);
  const packageLauncher = read(cwd, "packages/paperclip-runner/scripts/run-pr-vitest-lane.mjs");
  const extra = [
    ...Array.from(packageLauncher.matchAll(/"(server\/test-baselines\/[\w./-]+\.test\.ts)"/g), match => match[1]),
    ...Array.from(policy, match => match[1]),
    ...support.nodeTestFiles,
    ...prep.files.map(file => "packages/paperclip-runner/" + file),
    ...registry.split(/\s+/).filter(file => /\.test\.[cm]?[jt]s$/.test(file)),
    ...node("scripts/e2e-shard.mjs", "--shard-index", "0", "--shard-count", "1").trim().split(/\s+/),
    ...tracked(cwd, "tests/e2e/*.fork.journey.ts", ".github/scripts/tests/*.test.mjs",
      "packages/paperclip-eval-kernel/test/*.test.mjs"),
  ];
  for (const file of extra) if (file && existsSync(join(cwd, file))) files.add(file);
  return files;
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
  const titles = source.matchAll(/\b(?:describe|suite|it|test)(?:\.\w+)*\s*\(\s*["'`]([^\n]+)/g);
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

// Deliberate withdrawals (including reverts) need a visible, file-specific
// explanation in the reviewed diff. An old entry cannot authorize a new loss.
function retirements(cwd) {
  const file = "scripts/ci/test-retirements.json";
  return existsSync(join(cwd, file)) ? JSON.parse(read(cwd, file)) : {};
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
    const { guards, pendingReview = [] } = JSON.parse(read(before, "scripts/ci/unit-gate-keep.json"));
    const { always } = JSON.parse(read(before, "scripts/ci/near-suites.json"));
    const protectedFiles = new Set([...guards, ...pendingReview, ...always]);
    const prior = retirements(before);
    const declared = retirements(head);
    const renamed = moves();
    const previous = inventory(before);
    const current = inventory(head);
    const lost = [...previous].filter(file => !current.has(file) && !current.has(renamed.get(file))).sort();
    console.log(`Line test files: base ${previous.size}, change ${current.size}, no longer selected ${lost.length}`);
    for (const file of lost) {
      const guard = protectedFiles.has(file) || protects(file, read(before, file));
      const reason = typeof declared[file] === "string" ? declared[file].trim() : "";
      if (reason && reason !== prior[file]?.trim()) {
        console.log(`Declared ${guard ? "guard" : "test"} retirement: ${JSON.stringify(file)} — ${JSON.stringify(reason)}`);
      } else {
        console.log(`${guard ? "LOST GUARD" : "Not selected"}: ${JSON.stringify(file)}`);
        if (guard) process.exitCode = 1;
      }
    }
    if (process.exitCode) {
      console.log("Restore the guard. For an intentional retirement, include the exact path and a new reason " +
        'for review in scripts/ci/test-retirements.json: { "path/to/test": "why this is being removed" }.');
    }
  } finally {
    run(head, "git", "worktree", "remove", "--force", before);
  }
} finally {
  rmSync(scratch, { recursive: true, force: true });
}
