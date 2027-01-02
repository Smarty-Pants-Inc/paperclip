#!/usr/bin/env node

// Runs the tests of the packages under packages/ that no other job of the full run plays.
//
// The full run plays the projects of vitest.config.ts, the sandbox providers (test-sandbox-providers.mjs) and the Runner
// with its eval kernel ("Verify Paperclip Runner"). Any other package with a test file is played here, without the unit
// tests that ci/unit-gate.mjs switches off. A package with nothing else is left out. There is no list to keep: a new
// package is found by its test files, and one without a test script fails the run.
//
// The `Sandbox provider tests` job in .github/workflows/fix-line-ci.yml runs this script.

import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import vitestConfig from "../vitest.config.ts";
import { unitTestFiles, unitTestsOff } from "./ci/unit-gate.mjs";
import { SANDBOX_PROVIDERS } from "./typecheck-test-programs.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const playedElsewhere = new Set([
  ...vitestConfig.test.projects,
  ...SANDBOX_PROVIDERS,
  "packages/paperclip-runner",
  "packages/paperclip-eval-kernel",
]);

function packageOf(file) {
  let directory = path.posix.dirname(file);
  while (directory !== "." && !existsSync(path.join(root, directory, "package.json"))) directory = path.posix.dirname(directory);
  return directory;
}

const off = new Set(unitTestsOff() ? unitTestFiles() : []);
// -z: without it Git puts a name with other than plain letters in quotes, and the file would be missed.
const testFiles = execFileSync("git", ["ls-files", "-z", "packages"], { cwd: root, encoding: "utf8", maxBuffer: 1 << 26 })
  .split("\0")
  .filter((file) => /\.(?:test|spec)\.[cm]?[jt]sx?$/.test(file) && !off.has(file));
const packages = [...new Set(testFiles.map(packageOf))].filter((directory) => !playedElsewhere.has(directory)).sort();

for (const script of ["ensure-workspace-package-links.mjs", "ensure-plugin-build-deps.mjs"]) {
  const { status } = spawnSync("node", [path.join("scripts", script)], { cwd: root, stdio: "inherit" });
  if (status !== 0) process.exit(status ?? 1);
}

const failed = [];
for (const directory of packages) {
  console.log(`\n[test:other-packages] ${directory}`);
  const manifest = JSON.parse(readFileSync(path.join(root, directory, "package.json"), "utf8"));
  if (typeof manifest.scripts?.test !== "string") {
    console.error(`::error title=Other packages::${directory} has test files, but no job plays them: give it a test script`);
    failed.push(directory);
    continue;
  }
  const { status } = spawnSync("pnpm", ["test"], { cwd: path.join(root, directory), stdio: "inherit" });
  if (status !== 0) failed.push(directory);
}

console.log(`\n[test:other-packages] ${packages.length - failed.length} of ${packages.length} packages passed`);
if (failed.length > 0) {
  console.error(`[test:other-packages] failed: ${failed.join(", ")}`);
  process.exitCode = 1;
}
