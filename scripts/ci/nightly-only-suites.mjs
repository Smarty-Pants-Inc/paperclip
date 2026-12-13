import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ciScriptsDir = path.dirname(fileURLToPath(import.meta.url));
export const PR_WORKFLOW_NAME = "PR";

export function resolveNightlyOnlySuitesPath({
  repoRoot = process.cwd(),
  env = process.env,
} = {}) {
  const override = env.PAPERCLIP_CI_NIGHTLY_SUITES_FILE?.trim();
  if (override) {
    return path.resolve(repoRoot, override);
  }
  return path.join(ciScriptsDir, "nightly-only-suites.json");
}

export function loadNightlyOnlySuites(manifestPath, env = process.env) {
  if (!existsSync(manifestPath)) {
    return new Set();
  }
  let parsed;
  try {
    parsed = JSON.parse(readFileSync(manifestPath, "utf8"));
  } catch (error) {
    throw new Error(`Failed to parse nightly-only suites manifest ${manifestPath}: ${error.message}`);
  }
  const entries = Array.isArray(parsed) ? parsed : parsed?.suites;
  if (!Array.isArray(entries)) {
    throw new Error(`Nightly-only suites manifest ${manifestPath} must contain a "suites" array.`);
  }
  const suites = new Set();
  for (const entry of entries) {
    const suitePath = typeof entry === "string" ? entry : entry?.path;
    if (typeof suitePath !== "string" || suitePath.trim() === "") {
      throw new Error(`Invalid entry in nightly-only suites manifest ${manifestPath}.`);
    }
    suites.add(suitePath.trim().split(path.sep).join("/"));
  }
  if (manifestPath !== path.join(ciScriptsDir, "nightly-only-suites.json")) return suites;
  return withoutSuitesChangedByPullRequest(suites, env);
}

// A pull request still runs a nightly-only suite that it changes, or whose own
// source file it changes (`x.test.ts` and `x.integration.test.ts` -> `x.ts`).
// Any failure to read the change keeps today's exclusion.
export function withoutSuitesChangedByPullRequest(suites, env = process.env) {
  if (suites.size === 0 || env.GITHUB_EVENT_NAME !== "pull_request" || !isNightlyExclusionEnabled(env)) return suites;
  const changed = pullRequestChangedFiles(env);
  for (const suite of changed ? suites : []) {
    if (changed.has(suite) || changed.has(suite.replace(/(?:\.integration)?\.test(\.[cm]?[jt]sx?)$/, "$1"))) {
      suites.delete(suite);
    }
  }
  return suites;
}

// The job checks out its merge commit at depth 1. Read the names it changes
// against its first parent (the base) from a blobless fetch in a scratch
// repository, once per job: later processes read the saved list.
export function pullRequestChangedFiles(env = process.env) {
  const sha = env.GITHUB_SHA?.trim() ?? "";
  if (!/^[0-9a-f]{40}$/.test(sha) || !env.GITHUB_REPOSITORY) return null;
  const saved = path.join(os.tmpdir(), `paperclip-pr-changed-files-${sha}`);
  if (existsSync(saved)) return new Set(readFileSync(saved, "utf8").split("\n").filter(Boolean));
  const directory = mkdtempSync(path.join(os.tmpdir(), "nightly-suites-"));
  const git = (...args) => execFileSync("git", ["-C", directory, ...args], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"], timeout: 30_000 });
  try {
    git("init", "--quiet", "--bare");
    git("fetch", "--quiet", "--no-tags", "--filter=blob:none", "--depth=2", `${env.GITHUB_SERVER_URL || "https://github.com"}/${env.GITHUB_REPOSITORY}.git`, sha);
    const names = git("diff", "--name-only", "--no-renames", `${sha}^1`, sha);
    writeFileSync(saved, names);
    return new Set(names.split("\n").filter(Boolean));
  } catch {
    return null;
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

export function isNightlyExclusionEnabled(env = process.env) {
  const fullOverride = env.PAPERCLIP_CI_FULL?.trim().toLowerCase();
  if (fullOverride === "1" || fullOverride === "true") {
    return false;
  }
  const excludeOverride = env.PAPERCLIP_CI_EXCLUDE_NIGHTLY?.trim().toLowerCase();
  if (excludeOverride === "0" || excludeOverride === "false") {
    return false;
  }
  if (excludeOverride === "1" || excludeOverride === "true") {
    return true;
  }
  return env.GITHUB_WORKFLOW === PR_WORKFLOW_NAME;
}

export function activeNightlySuitesForEnv({
  repoRoot = process.cwd(),
  env = process.env,
} = {}) {
  if (!isNightlyExclusionEnabled(env)) {
    return new Set();
  }
  return loadNightlyOnlySuites(resolveNightlyOnlySuitesPath({ repoRoot, env }), env);
}
