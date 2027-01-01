// Fork-only guard for scripts/run-vitest-stable-fork-native-suites.json.
// Upstream's shard tests pin upstream's native-runner list; this case covers
// the fork's list in a lane declared by PAPERCLIP_CI_NATIVE_RUNNER_LANE=1.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { API_AUTHORITY_VITEST_ARGS } from "../../packages/paperclip-runner/scripts/check-api-authority.mjs";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const script = path.join(repoRoot, "scripts", "run-vitest-stable.mjs");
const forkSuites = JSON.parse(readFileSync(path.join(repoRoot, "scripts", "run-vitest-stable-fork-native-suites.json"), "utf8"));

function dryRunJson(args) {
  const env = { ...process.env, GITHUB_WORKFLOW: "Fix-line CI", PAPERCLIP_CI_NATIVE_RUNNER_LANE: "1" };
  for (const key of ["PAPERCLIP_CI_FULL", "PAPERCLIP_CI_EXCLUDE_NIGHTLY", "PAPERCLIP_CI_NIGHTLY_SUITES_FILE", "PAPERCLIP_CI_TEST_SELECTION"]) delete env[key];
  const result = spawnSync(process.execPath, [script, ...args, "--dry-run"], { cwd: repoRoot, encoding: "utf8", env });
  assert.equal(result.status, 0, `expected success for ${args.join(" ")}: ${result.stderr}`);
  return JSON.parse(result.stdout);
}

test("every fork-listed native suite exists, runs in the native lane, and never in the general shards", () => {
  assert.ok(forkSuites.length > 0);
  assert.equal(new Set(forkSuites).size, forkSuites.length);
  const native = dryRunJson(["--mode", "general", "--group", "general-server-native-runner"]).selectedGeneralServerSuites;
  const general = ["general-server-without-chat", "general-server-without-chat-or-native-runner"].flatMap((group) =>
    Array.from({ length: 20 }, (_, index) => dryRunJson([
      "--mode", "general", "--group", group, "--shard-index", String(index), "--shard-count", "20",
    ]).selectedGeneralServerSuites)).flat();
  assert.ok(general.length > 0 && general.every((file) => typeof file === "string"));
  for (const suite of forkSuites) {
    assert.ok(existsSync(path.join(repoRoot, suite)), `missing fork native suite: ${suite}`);
    assert.equal(native.filter((file) => file === suite).length, 1, `fork suite must run once in the native lane: ${suite}`);
    assert.ok(!general.includes(suite), `fork suite must not run in a general shard: ${suite}`);
  }
});

// These skip their cases, and stay green, where no Runner binary is built.
const needsRunner = /\b(?:realProcessIt|nativeBinaries)\b|existsSync\(\s*defaultCapabilityRunnerdBinary\(\)/;
const definesGate = /export const (?:realProcessIt|nativeBinaries)\b/;
// One case of this suite is red with a Runner. Its repair puts it on the list and takes it out here.
const waitingForRepair = ["server/src/services/native-runtime/refused-turn-lets-go.fork.integration.test.ts"];

test("every server suite that skips without a Runner runs in a lane that has one", () => {
  const files = readdirSync(path.join(repoRoot, "server/src"), { recursive: true })
    .filter((file) => file.endsWith(".ts"))
    .map((file) => ({ file: `server/src/${file}`, text: readFileSync(path.join(repoRoot, "server/src", file), "utf8") }));
  const isSuite = ({ file }) => file.endsWith(".test.ts");
  // A helper can hold the cases, so that the suite itself never names the gate.
  const helpers = files.filter((entry) => !isSuite(entry) && needsRunner.test(entry.text) && !definesGate.test(entry.text))
    .map(({ file }) => `/${path.basename(file, ".ts")}.js"`);
  const gated = files.filter((entry) => isSuite(entry)
    && (needsRunner.test(entry.text) || helpers.some((helper) => entry.text.includes(helper)))).map(({ file }) => file);
  assert.ok(gated.length > 0 && helpers.length > 0);

  const withRunner = new Set([
    ...dryRunJson(["--mode", "general", "--group", "general-server-native-runner"]).selectedGeneralServerSuites,
    ...API_AUTHORITY_VITEST_ARGS,
  ]);
  for (const suite of waitingForRepair) {
    assert.ok(!withRunner.has(suite), `${suite} has its Runner now: take it out of waitingForRepair`);
  }
  assert.deepEqual(gated.filter((file) => !withRunner.has(file) && !waitingForRepair.includes(file)), [],
    "these suites skip cases in CI: add them to scripts/run-vitest-stable-fork-native-suites.json");
});
