import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import vm from "node:vm";
import test from "node:test";
import { planTasks } from "../../.github/scripts/ci-plan.mjs";
import { ciAlwaysFiles } from "./unit-gate.mjs";

const workflow = readFileSync(".github/workflows/pr-trusted.yml", "utf8");
const block = (job) => workflow.split(`\n  ${job}:\n`)[1].split(/\n  [a-z0-9_]+:\n/)[0];
const plan = planTasks({ config: JSON.parse(readFileSync("turbo.json", "utf8")),
  lanes: JSON.parse(readFileSync(".github/ci-task-matrix.json", "utf8")), paths: ["ui/src/pages/Inbox.tsx"] });
const evaluate = (expression, needs, cancelled = false) => vm.runInNewContext(expression, {
  needs, fromJSON: JSON.parse, toJSON: JSON.stringify, always: () => true, cancelled: () => cancelled,
});

test("failed, timed-out, skipped and unavailable selectors fail closed instead of restoring the full suite", () => {
  for (const result of ["failure", "cancelled", "skipped", "success"]) {
    const needs = { gate: { result: "success", outputs: { full_ci: "true", plan: JSON.stringify(plan) } },
      test_selection: { result, outputs: {} } };
    for (const name of ["general_tests", "verify_serialized_server", "verify_paperclip_runner", "verify_runner_e2e_support", "sandbox_provider_tests", "unit_extra"]) {
      const condition = block(name).match(/if: \$\{\{ (.*) \}\}/)[1];
      assert.equal(evaluate(condition, needs), result === "success", `${name}: ${result}`);
      assert.equal(evaluate(condition, needs, true), false, "cancellation must not start more runners");
    }
  }
});

test("a published selection controls the matrix and the required aggregate", () => {
  const compact = { include: [plan.jobs.general_tests.matrix.include[0]] };
  const needs = { gate: { result: "success", outputs: { full_ci: "false", plan: JSON.stringify(plan) } },
    test_selection: { result: "success", outputs: { general_matrix: JSON.stringify(compact) } } };
  const matrix = block("general_tests").match(/matrix: \$\{\{ (.*) \}\}/)[1];
  assert.equal(evaluate(matrix, needs).include.length, 1);
  const aggregate = block("verify");
  const names = aggregate.match(/needs: \[([^\]]+)\]/)[1].split(", ");
  const code = aggregate.split("          node --input-type=module <<'NODE'\n")[1].split("\n          NODE")[0]
    .split("\n").map((line) => line.slice(10)).join("\n");
  const required = ["general_tests", "verify_serialized_server", "verify_paperclip_runner", "verify_runner_e2e_support", "sandbox_provider_tests", "unit_extra"];
  const results = Object.fromEntries(names.map(name => [name, { result:
    ["gate", "policy", "test_selection", ...required].includes(name) ? "success" : "skipped" }]));
  const run = () => spawnSync(process.execPath, ["--input-type=module", "-e", code], { encoding: "utf8",
    env: { ...process.env, FULL_CI: "false", CI_PLAN: JSON.stringify(plan), CI_RESULTS: JSON.stringify(results) } });
  assert.equal(run().status, 0);
  for (const job of ["test_selection", ...required]) {
    for (const result of ["failure", "cancelled", "skipped"]) {
      results[job].result = result;
      assert.notEqual(run().status, 0, `${job}: ${result}`);
    }
    results[job].result = "success";
  }
  assert.ok(aggregate.includes("needs.test_selection.outputs.plan || needs.gate.outputs.plan"));
});

test("only a successful uploaded selection admits dependent jobs and downloads never ignore failures", () => {
  const selection = block("test_selection");
  assert.match(selection, /fetch-depth: 0/);
  assert.ok(selection.indexOf("Select unit files") < selection.indexOf("Upload validated unit selection"));
  assert.match(selection, /timeout-minutes: 10/);
  assert.match(selection, /if-no-files-found: error/);
  assert.doesNotMatch(selection, /CI_VITEST_SELECTION|continue-on-error/);
  for (const job of ["general_tests", "verify_serialized_server"]) {
    assert.match(block(job), /needs.test_selection.result == 'success'/);
    assert.match(block(job), /uses: \.\/\.github\/actions\/setup-ci-dependencies/);
  }
  const setup = readFileSync(".github/actions/setup-ci-dependencies/action.yml", "utf8");
  const download = setup.split("    - name: Download this head's per-change unit selection")[1].split("    - name:")[0];
  assert.match(download, /uses: actions\/download-artifact@/);
  assert.doesNotMatch(download, /continue-on-error/);
});

test("failed-job retries use the original same-head selector artifact and reject stale or incomplete manifests", t => {
  const directory = mkdtempSync(path.join(tmpdir(), "ci-retry-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const artifact = path.join(directory, "selection.json");
  const head = execFileSync("git", ["rev-parse", "HEAD"], { encoding: "utf8" }).trim();
  const valid = { version: 1, head, files: [...ciAlwaysFiles()] };
  const run = value => {
    writeFileSync(artifact, JSON.stringify(value));
    return spawnSync(process.execPath, ["--input-type=module", "-e", "import { ciSelectedFiles } from './scripts/ci/unit-gate.mjs'; ciSelectedFiles();"], {
      encoding: "utf8", env: { ...process.env, CI: "true", PAPERCLIP_CI_UNIT_SELECTION: artifact },
    });
  };
  assert.equal(run(valid).status, 0);
  assert.notEqual(run({ ...valid, head: "0".repeat(40) }).status, 0);
  assert.notEqual(run({ ...valid, files: valid.files.slice(1) }).status, 0);
  const selection = block("test_selection");
  assert.match(selection, /name: unit-selection\n/);
  assert.match(selection, /overwrite: true/);
  for (const download of [block("policy"), readFileSync(".github/actions/setup-ci-dependencies/action.yml", "utf8")]) {
    assert.match(download, /name: unit-selection\n/);
    assert.doesNotMatch(download, /unit-selection-\$\{\{ github.run_attempt/);
  }
});
