// Unit files outside the root/Runner/support/provider lanes, plus standalone
// Node suites. No API keys or live provider executions are used by this runner.
import { execFileSync, spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { parseSync } from "oxc-parser";
import { ciSelectedFiles, ciUnitGateEnabled, repoRoot } from "./unit-gate.mjs";

const configs = [
  "tests/restart-chaos/vitest.config.ts",
  "tests/runner-acceptance/vitest.config.ts",
  "tests/lifecycle-baseline/vitest.config.ts",
  "server/vitest.backup-qualification.config.ts",
  "scripts/ci/vitest-loose-units.config.ts",
  "packages/kv-demo-mcp-server/vitest.config.ts",
  "packages/google-sheets-mcp-server/vitest.config.ts",
  "packages/teams-catalog/vitest.config.ts",
  "packages/mcp-server/vitest.config.ts",
  "packages/tailscale-https-broker/vitest.config.ts",
  "packages/plugins/paperclip-plugin-fake-sandbox/vitest.config.ts",
  "packages/plugins/plugin-workspace-diff/vitest.config.ts",
  "packages/plugins/plugin-llm-wiki/vitest.config.ts",
  "packages/plugins/examples/plugin-orchestration-smoke-example/vitest.config.ts",
  "packages/plugins/examples/plugin-authoring-smoke-example/vitest.config.ts",
];
const tracked = execFileSync("git", ["ls-files", "-z"], { cwd: repoRoot, encoding: "utf8", maxBuffer: 32 * 1024 * 1024 }).split("\0").filter(Boolean);
const allowed = ciUnitGateEnabled() ? ciSelectedFiles() : null;
const nodeFiles = tracked.filter(file => /\.(?:test|node-test)\.[cm]?[jt]s$/.test(file)
  && (!allowed || allowed.has(file))
  && parseSync(file, readFileSync(path.join(repoRoot, file), "utf8")).program.body
    .some(statement => statement.type === "ImportDeclaration" && statement.source.value === "node:test"));
const tasks = configs.filter(config => !allowed || [...allowed].some(file => file.startsWith(path.dirname(config) + "/")))
  .map(config => ({ cwd: path.dirname(config), args: [path.join(repoRoot, "node_modules/vitest/vitest.mjs"), "run", "--config", path.basename(config)], env: process.env }));
if (!allowed) for (const layer of ["runner", "integration", "grading"]) tasks.push({ cwd: ".", args: [path.join(repoRoot, "node_modules/vitest/vitest.mjs"), "run", "--config", "tests/lifecycle-baseline/vitest.config.ts"], env: { ...process.env, LIFECYCLE_BASELINE_LAYER: layer } });
if (nodeFiles.length) tasks.push({ cwd: ".", args: ["scripts/ci-profile/node-test.mjs", ...nodeFiles], env: process.env });
if (process.argv.includes("--dry-run")) {
  console.log(JSON.stringify({ nodeFiles, tasks: tasks.map(({ cwd, args }) => ({ cwd, args })) }, null, 2));
} else {
  let failed = false;
  for (const task of tasks) {
    console.log(`[unit-supplement] ${task.cwd}: ${task.args.slice(0, 4).join(" ")}`);
    const result = spawnSync(process.execPath, task.args, { cwd: path.join(repoRoot, task.cwd), env: task.env, stdio: "inherit" });
    if (result.error) console.error(result.error.message);
    if (result.status !== 0) failed = true;
  }
  process.exitCode = failed ? 1 : 0;
}
