// @ts-check
// Fork-only per-change unit policy. Local verification and the nightly opt out.
import { execFileSync } from "node:child_process";
import { existsSync, globSync, readFileSync, statSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

export const repoRoot = fileURLToPath(new URL("../../", import.meta.url));
export const ciUnitGateEnabled = () => process.env.PAPERCLIP_CI_UNIT_GATE !== "off"
  && (process.env.GITHUB_ACTIONS === "true" || process.env.CI === "true" || process.env.CI === "1");
export function ciAlwaysFiles() {
  const list = JSON.parse(readFileSync(new URL("./unit-gate-always.json", import.meta.url), "utf8"));
  if (list.version !== 1 || !Array.isArray(list.files) || !list.files.length) throw new Error("Invalid ALWAYS unit list");
  return new Set(list.files.map(entry => entry.path));
}
/** @type {Set<string> | undefined} */
let selected;
export function ciSelectedFiles() {
  if (selected) return selected;
  const always = ciAlwaysFiles();
  const selectionPath = process.env.PAPERCLIP_CI_UNIT_SELECTION;
  // A launcher outside the PR workflow still runs the guards, never the full suite.
  if (!selectionPath) return selected = always;
  const selection = JSON.parse(readFileSync(path.resolve(repoRoot, selectionPath), "utf8"));
  const head = execFileSync("git", ["rev-parse", "HEAD"], { cwd: repoRoot, encoding: "utf8" }).trim();
  if (selection.version !== 1 || selection.head !== head || !Array.isArray(selection.files)
    || selection.files.some(file => typeof file !== "string" || path.isAbsolute(file) || file.split("/").includes(".."))
    || [...always].some(file => !selection.files.includes(file))) throw new Error("Invalid/stale per-change unit selection");
  return selected = new Set(selection.files);
}
/** @type {Set<string> | undefined} */
let off;
export function ciOffFiles() {
  if (off) return off;
  // Every tracked file is covered, including previously unclassified files and
  // unconventional integration filenames. This is not the old retirement list.
  const tracked = execFileSync("git", ["ls-files", "-z"], { cwd: repoRoot, encoding: "utf8", maxBuffer: 32 * 1024 * 1024 }).split("\0").filter(Boolean);
  const allowed = ciSelectedFiles();
  return off = new Set(tracked.filter(file => !allowed.has(file)));
}
export function ciVitestExcludes() {
  // Only test-like sources need exclusion; excluding config/setup modules is
  // unnecessary and makes every project carry thousands of unrelated patterns.
  return [...ciOffFiles()].filter(file => /\.(?:test|spec|node-test|integration)\.[cm]?[jt]sx?$/.test(file))
    .map(file => path.join(repoRoot, file).replaceAll("\\", "/"));
}
const reportedProjects = new WeakSet();
/** @param {{ project: import("vitest/node").TestProject }} context */
export async function reportVitestSelection({ project }) {
  if (reportedProjects.has(project)) return;
  reportedProjects.add(project);
  const configFile = project.vite.config.configFile;
  if (!configFile) throw new Error("CI unit gate requires a named config file");
  const { testFiles, typecheckTestFiles } = await project.globTestFiles();
  const files = [...testFiles, ...typecheckTestFiles].map(file => path.relative(repoRoot, file).replaceAll("\\", "/"));
  const allowed = ciSelectedFiles();
  if (files.some(file => !allowed.has(file))) throw new Error("Vitest discovered a file outside the per-change unit selection");
  // Zero is legitimate when no allowed file belongs to this config. Unlike the
  // old static empty allowlist, it is derived from this head's positive list.
  process.stderr.write(`[unit-gate] ${path.relative(repoRoot, configFile)} selected=${new Set(files).size} mode=always+affected\n`);
}
/** @param {string[]} args @param {string} [cwd] */
export function ciNodeTestArgs(args, cwd = process.cwd()) {
  if (!ciUnitGateEnabled()) return args;
  const allowed = ciSelectedFiles();
  const before = new Set();
  const result = args.flatMap(arg => {
    if (arg.startsWith("-")) return [arg];
    if (!/\.(?:test|spec|node-test)\.[cm]?[jt]sx?$/.test(arg)) {
      const candidate = path.resolve(cwd, arg);
      if (existsSync(candidate) && statSync(candidate).isDirectory()) throw new Error(`Implicit Node test directory is not allowed: ${arg}`);
      return [arg];
    }
    const expanded = /[*?[]/.test(arg) ? globSync(arg, { cwd }) : [arg];
    if (!expanded.length) throw new Error(`Node unit pattern matched no files: ${arg}`);
    return expanded.filter(file => {
      const relative = path.relative(repoRoot, path.resolve(cwd, file)).replaceAll("\\", "/");
      before.add(relative);
      if (!existsSync(path.resolve(cwd, file))) throw new Error(`Missing Node unit file: ${relative}`);
      return allowed.has(relative);
    });
  });
  const files = result.filter(arg => !arg.startsWith("-") && /\.(?:test|spec|node-test)\.[cm]?[jt]sx?$/.test(arg));
  process.stderr.write(`[unit-gate] node:${path.relative(repoRoot, cwd) || "."} selected=${files.length} excluded=${before.size - files.length}\n`);
  // Never allow Node's implicit directory discovery, including option values.
  return files.length ? result : [];
}
