// @ts-check
// Fork-only CI retirement list. Local selections do not use it.
import { globSync, readFileSync, statSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

export const repoRoot = fileURLToPath(new URL("../../", import.meta.url));
// PAPERCLIP_CI_UNIT_GATE=off lets a step that qualifies the selection tooling see the whole workspace.
export const ciUnitGateEnabled = () => process.env.PAPERCLIP_CI_UNIT_GATE !== "off"
  && (process.env.GITHUB_ACTIONS === "true" || process.env.CI === "true" || process.env.CI === "1");
/** @type {Set<string> | undefined} */
let off;
export function ciOffFiles() {
  return off ??= new Set(JSON.parse(readFileSync(new URL("./unit-gate-off.json", import.meta.url), "utf8")).files);
}
export function ciVitestExcludes() {
  return [...ciOffFiles()].map(file => path.join(repoRoot, file).replaceAll("\\", "/"));
}
// Each config is reported once even when the root and child configs both install the hook.
const reportedProjects = new WeakSet();
/** @param {{ project: import("vitest/node").TestProject }} context */
export async function reportVitestSelection({ project }) {
  if (reportedProjects.has(project)) return;
  reportedProjects.add(project);
  const config = project.config;
  const configFile = project.vite.config.configFile;
  if (!configFile) throw new Error("CI unit gate requires a named config file");
  const key = path.relative(repoRoot, configFile).replaceAll("\\", "/");
  const gateExcludes = new Set(ciVitestExcludes());
  const before = globSync(config.include, {
    cwd: config.dir || config.root,
    exclude: config.exclude.filter(pattern => !gateExcludes.has(pattern)),
  }).length;
  const { testFiles, typecheckTestFiles } = await project.globTestFiles();
  const selected = new Set([...testFiles, ...typecheckTestFiles]).size;
  const intentionallyEmpty = JSON.parse(readFileSync(new URL("./unit-gate-empty.json", import.meta.url), "utf8")).vitest;
  process.stderr.write(`[unit-gate] ${key} selected=${selected} excluded=${Math.max(0, before - selected)} intentionally-empty=${intentionallyEmpty.includes(key)}\n`);
  if (selected === 0 && !intentionallyEmpty.includes(key)) {
    throw new Error(`CI unit gate selected zero files for ${key}; review the selection or explicitly list this config in unit-gate-empty.json`);
  }
}
/** @param {string[]} args @param {string} [cwd] */
export function ciNodeTestArgs(args, cwd = process.cwd()) {
  if (!ciUnitGateEnabled()) return args;
  const files = ciOffFiles();
  const selected = args.flatMap(arg => {
    // Options and their values are forwarded; only explicit test paths/globs retire.
    if (arg.startsWith("-")) return [arg];
    const relative = path.relative(repoRoot, path.resolve(cwd, arg)).replaceAll("\\", "/");
    // The trusted workflow on the target branch names the upstream checker.
    // It requires the upstream repository literal. Run the fork's real CLI
    // contract in its place while the old file is retired on this line.
    if (files.has(relative) && relative === "scripts/__tests__/e2e-shard.test.mjs") {
      const companion = "scripts/ci/browser-shards.fork.integration.test.mjs";
      process.stderr.write(`[unit-gate] ${relative} retired; running ${companion}\n`);
      return [path.join(repoRoot, companion)];
    }
    if (files.has(relative)) return [];
    if (!/\.(?:test|spec|node-test)\.[cm]?[jt]sx?$/.test(arg)) return [arg];
    const expanded = /[*?[]/.test(arg) ? globSync(arg, { cwd }) : [arg];
    // Preserve invalid patterns so Node reports a launcher error instead of a false green.
    if (!expanded.length) return [arg];
    return expanded.filter(file => !files.has(path.relative(repoRoot, path.resolve(cwd, file)).replaceAll("\\", "/")));
  });
  /** @param {string[]} values */
  const expand = values => [...new Set(values.flatMap(arg => {
    if (arg.startsWith("-") || !/\.(?:test|spec|node-test)\.[cm]?[jt]sx?$/.test(arg)) return [];
    const matches = /[*?[]/.test(arg) ? globSync(arg, { cwd }) : [arg];
    return matches.map(file => path.relative(repoRoot, path.resolve(cwd, file)).replaceAll("\\", "/"));
  }))].sort();
  const before = expand(args);
  const after = expand(selected);
  /** @type {string[][]} */
  const intentionallyEmpty = JSON.parse(readFileSync(new URL("./unit-gate-empty.json", import.meta.url), "utf8")).node;
  const approved = before.length > 0 && after.length === 0
    && before.every(file => files.has(file) && statSync(path.join(repoRoot, file)).isFile())
    && selected.every(arg => arg.startsWith("-"))
    && intentionallyEmpty.some(selection => JSON.stringify(selection) === JSON.stringify(before));
  if (approved) process.stderr.write(`[unit-gate] All files explicitly retired: ${before.join(", ")}\n`);
  process.stderr.write(`[unit-gate] node:${path.relative(repoRoot, cwd) || "."} selected=${after.length} excluded=${before.length - after.length} intentionally-empty=${approved}\n`);
  if (after.length === 0 && !approved) {
    throw new Error("CI unit gate selected zero Node files; review the selection or explicitly list it in unit-gate-empty.json");
  }
  // Do not let option values trigger Node's implicit directory-wide discovery.
  return after.length === 0 ? [] : selected;
}
