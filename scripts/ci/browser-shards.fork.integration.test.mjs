import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { readFileSync, readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import test from "node:test";

const shardCount = 8;
const root = fileURLToPath(new URL("../../", import.meta.url));
const read = file => readFileSync(new URL("../../" + file, import.meta.url), "utf8");

test("the PR uses this repository's protected master and sends the selected files to Playwright", () => {
  const repo = process.env.GITHUB_REPOSITORY ?? execFileSync("git", ["remote", "get-url", "origin"],
    { cwd: root, encoding: "utf8" }).trim().match(/github\.com[:/]([\w.-]+\/[\w.-]+?)(?:\.git)?$/)?.[1];
  assert.ok(repo, "expected a GitHub repository");
  const job = read(".github/workflows/pr.yml").split(/^  ci:\s*$/m)[1]?.split(/^  [\w-]+:/m)[0];
  assert.equal(job?.match(/^    uses: (\S+)\s*$/m)?.[1], repo + "/.github/workflows/pr-trusted.yml@master");
  const workflow = read(".github/workflows/pr-trusted.yml");
  assert.doesNotMatch(workflow, /pnpm run test:e2e --\s/);
  assert.match(workflow, /pnpm run test:e2e \$specs\b/);
});

test("the fork's e2e aggregate requires every selected shard and the full matrix", () => {
  const workflow = read(".github/workflows/pr-trusted.yml");
  assert.match(workflow, /^  e2e_shards:\s*$/m);
  const aggregate = workflow.split(/^  e2e:\s*$/m)[1]?.split(/^  [\w-]+:/m)[0];
  assert.ok(aggregate, "missing e2e aggregate");
  assert.match(aggregate, /^    name: e2e$/m);
  assert.match(aggregate, /^    if: \$\{\{ always\(\) \}\}$/m);
  const needs = aggregate.match(/^    needs: \[(gate, (?:policy, )?e2e_shards)\]$/m);
  assert.ok(needs, "aggregate must depend on the gate and shard matrix");

  // Exercise the workflow's own aggregate program, including a skipped suite.
  const program = aggregate.split("node --input-type=module <<'NODE'\n")[1]?.split("\n          NODE")[0];
  assert.ok(program, "missing e2e aggregate program");
  function runAggregate(full, shardResult) {
    const results = Object.fromEntries(needs[1].split(", ").map(name =>
      [name, { result: name === "e2e_shards" ? shardResult : "success" }]));
    const result = spawnSync(process.execPath, ["--input-type=module", "-e", program], {
      encoding: "utf8",
      env: { ...process.env, FULL_CI: String(full), CI_PLAN: "", CI_RESULTS: JSON.stringify(results) },
    });
    assert.ifError(result.error);
    assert.equal(result.signal, null);
    return result.status;
  }
  assert.equal(runAggregate(true, "success"), 0);
  assert.equal(runAggregate(false, "skipped"), 0);
  for (const result of ["failure", "cancelled", "skipped"]) {
    assert.notEqual(runAggregate(true, result), 0, "aggregate accepted a " + result + " shard");
  }

  const entries = JSON.parse(read(".github/ci-task-matrix.json")).e2e_shards;
  assert.equal(entries.length, shardCount);
  assert.deepEqual(entries.map(row => row.shard_index).sort((a, b) => a - b),
    Array.from({ length: shardCount }, (_, index) => index));
  for (const row of entries) {
    assert.equal(row.shard_count, shardCount);
    assert.equal(row.shard_label, `${row.shard_index + 1}/${shardCount}`);
  }
});

test("the browser shard CLI assigns every enabled spec exactly once", () => {
  const ignored = JSON.parse(read("tests/e2e/playwright.config.ts").match(/testIgnore:\s*(\[[^\]]*\])/)[1]);
  const expected = readdirSync(new URL("../../tests/e2e/", import.meta.url))
    .filter(file => file.endsWith(".spec.ts") && !ignored.includes(file))
    .map(file => "tests/e2e/" + file);
  const selected = [];
  for (let index = 0; index < shardCount; index++) {
    const files = execFileSync(process.execPath, ["scripts/e2e-shard.mjs",
      "--shard-index", String(index), "--shard-count", String(shardCount)], { cwd: root, encoding: "utf8" }).trim();
    assert.ok(files, `Empty browser shard ${index}`);
    selected.push(...files.split(/\s+/));
  }
  assert.deepEqual(selected.sort(), expected.sort());
});
