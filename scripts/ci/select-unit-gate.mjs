// Select once per PR head. Local pnpm verify keeps its conservative policy.
import { execFileSync } from "node:child_process";
import { appendFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { ciAlwaysFiles } from "./unit-gate.mjs";
import { selectDirectTests } from "./direct-unit-tests.mjs";
import { mergeDiff } from "../../.github/scripts/ci-diff.mjs";

export async function selectUnitGate({ head, changed, root = process.cwd(), planner = selectDirectTests }) {
  let affected;
  try {
    affected = await planner({ root, changed });
  } catch (error) {
    affected = { kind: "broad", reason: error.message };
  }
  const always = ciAlwaysFiles();
  const candidates = [...new Set(affected.selectedFiles ?? [])].sort();
  const capped = candidates.length > 150;
  const broad = affected.kind !== "selected" || capped;
  return { version: 1, head, changed, mode: broad ? "always-only" : "always+affected",
    reason: capped ? "affected set too large: covered by the nightly run; running ALWAYS only."
      : broad ? `Broader verification: ${affected.reason}; running ALWAYS only. The nightly covers the full unit suite.`
      : affected.reason ?? "Direct affected selection",
    always: always.size, affected: broad ? 0 : candidates.length,
    directCandidates: candidates.length, affectedCap: 150, capped,
    files: [...new Set([...always, ...(broad ? [] : candidates)])].sort() };
}

// Keep ownership, but do not pay for the old full-suite shard count. The stable
// runner partitions the allowed inventory before applying its duration weights.
export function unitMatrices(files = [...ciAlwaysFiles()]) {
  const allowed = new Set(files);
  const inventory = (mode, group) => JSON.parse(execFileSync(process.execPath,
    ["scripts/run-vitest-stable.mjs", "--mode", mode, ...(group ? ["--group", group] : []),
      "--shard-index", "0", "--shard-count", "1", "--dry-run"],
    { env: { ...process.env, PAPERCLIP_CI_UNIT_GATE: "off" }, encoding: "utf8", maxBuffer: 16 * 1024 * 1024 }));
  const serverFiles = inventory("general", "general-server-without-chat").selectedGeneralServerSuites;
  const routeFiles = inventory("serialized").selectedSerializedSuites;
  const serverCount = Math.min(12, Math.max(3, Math.ceil(serverFiles.filter(file => allowed.has(file)).length / 180)));
  const serializedCount = Math.min(9, Math.max(2, Math.ceil(routeFiles.filter(file => allowed.has(file)).length / 45)));
  const workspaceCount = files.filter(file => /^(ui|cli)\//.test(file)).length > 200 ? 2 : 1;
  const original = JSON.parse(readFileSync(new URL("../../.github/ci-task-matrix.json", import.meta.url), "utf8"));
  const general = [];
  for (const group of [...new Set(original.general_tests.map(entry => entry.group))]) {
    const first = original.general_tests.find(entry => entry.group === group);
    const count = group === "general-server-without-chat" ? serverCount : group === "general-workspaces-a" ? workspaceCount : 1;
    for (let index = 0; index < count; index++) general.push({ ...first,
      ...(first.shard_count ? { shard_index: index, shard_count: count } : {}),
      group_label: first.group_label.replace(/\(\d+\/\d+\)/, `(${index + 1}/${count})`) });
  }
  const serialized = Array.from({ length: serializedCount }, (_, index) => ({ ...original.verify_serialized_server[0], shard_index: index, shard_count: serializedCount, shard_label: `${index + 1}/${serializedCount}` }));
  const runner = original.verify_paperclip_runner.filter(entry => !entry.command.includes("--package-lane=")
    || entry.command.includes("--package-lane=1/"))
    .map(entry => entry.command.includes("--package-lane=")
      ? { ...entry, lane_label: "vitest package (1/1)", command: "test:typescript:vitest --package-lane=1/1" }
      : entry.command === "check:runner" ? { ...entry, lane_label: "rust typecheck", command: "typecheck:rust" } : entry);
  return { general_matrix: { include: general }, serialized_matrix: { include: serialized }, runner_matrix: { include: runner } };
}

async function main() {
  const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();
  const head = git("rev-parse", "HEAD");
  let changed;
  if (process.env.UNIT_GATE_BASE) changed = git("diff", "--name-only", `${process.env.UNIT_GATE_BASE}...HEAD`).split("\n").filter(Boolean);
  else changed = mergeDiff(head, process.env.UNIT_GATE_PR_HEAD).changed;
  const result = await selectUnitGate({ head, changed });
  mkdirSync(".ci-unit-gate", { recursive: true });
  writeFileSync(".ci-unit-gate/selection.json", JSON.stringify(result, null, 2) + "\n");
  if (process.env.GITHUB_OUTPUT) for (const [key, value] of Object.entries(unitMatrices(result.files))) appendFileSync(process.env.GITHUB_OUTPUT, `${key}=${JSON.stringify(value)}\n`);
  const summary = `### Per-change unit selection\n\n${result.mode}: ${result.files.length} files (${result.always} ALWAYS; ${result.affected} affected before deduplication).\n\nDirect candidates before the cap: ${result.directCandidates}; cap: ${result.affectedCap}.\n\n${result.reason}\n\nNo test is deleted. Non-selected files run in the full nightly suite.\n`;
  console.log(summary);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary);
}
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) main().catch(error => { console.error(error); process.exitCode = 1; });
