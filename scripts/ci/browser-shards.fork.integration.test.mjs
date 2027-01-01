import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync, readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import test from "node:test";

const root = fileURLToPath(new URL("../../", import.meta.url));
const read = file => readFileSync(new URL("../../" + file, import.meta.url), "utf8");

test("the PR uses this repository's protected master and sends the selected files to Playwright", () => {
  const repo = process.env.GITHUB_REPOSITORY ?? execFileSync("git", ["remote", "get-url", "origin"],
    { cwd: root, encoding: "utf8" }).trim().match(/github\.com[:/]([\w.-]+\/[\w.-]+?)(?:\.git)?$/)?.[1];
  assert.ok(repo, "expected a GitHub repository");
  const job = read(".github/workflows/pr.yml").split(/^  ci:\s*$/m)[1]?.split(/^  [\w-]+:/m)[0];
  assert.equal(job?.match(/^    uses: (\S+)\s*$/m)?.[1], repo + "/.github/workflows/pr-trusted.yml@master");
  const workflow = read(".github/workflows/pr-trusted.yml");
  assert.match(workflow, /pnpm run test:e2e \$specs\b/);
  assert.match(workflow, /^  e2e:\s*$/m);
});

test("the browser shard CLI assigns every enabled spec exactly once", () => {
  const ignored = JSON.parse(read("tests/e2e/playwright.config.ts").match(/testIgnore:\s*(\[[^\]]*\])/)[1]);
  const expected = readdirSync(new URL("../../tests/e2e/", import.meta.url))
    .filter(file => file.endsWith(".spec.ts") && !ignored.includes(file))
    .map(file => "tests/e2e/" + file);
  const selected = [];
  for (let index = 0; index < 8; index++) {
    const files = execFileSync(process.execPath, ["scripts/e2e-shard.mjs",
      "--shard-index", String(index), "--shard-count", "8"], { cwd: root, encoding: "utf8" }).trim();
    assert.ok(files, `Empty browser shard ${index}`);
    selected.push(...files.split(/\s+/));
  }
  assert.deepEqual(selected.sort(), expected.sort());
});
