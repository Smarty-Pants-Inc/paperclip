// Executable policy assertions, not new product test cases.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { ciAlwaysFiles, ciNodeTestArgs, ciOffFiles, ciSelectedFiles, ciUnitGateEnabled, repoRoot } from "./unit-gate.mjs";
import { selectUnitGate, unitMatrices } from "./select-unit-gate.mjs";

const list = JSON.parse(readFileSync(new URL("./unit-gate-always.json", import.meta.url), "utf8"));
const allowedClasses = new Set(["session-trace", "client-or-principal-data", "credential", "money", "recorded-fault"]);
const always = ciAlwaysFiles();
assert.equal(always.size, list.files.length, "ALWAYS paths must be unique");
for (const entry of list.files) {
  assert.ok(existsSync(new URL(`../../${entry.path}`, import.meta.url)), `Missing ALWAYS file: ${entry.path}`);
  assert.ok(entry.classes.length && entry.classes.every(kind => allowedClasses.has(kind)));
  assert.ok(entry.evidence.length && entry.evidence.every(evidence => evidence.reason && evidence.ref));
  if (entry.classes.includes("recorded-fault")) assert.ok(entry.evidence.some(evidence => evidence.faultIssues?.length));
}
const head = execFileSync("git", ["rev-parse", "HEAD"], { cwd: repoRoot, encoding: "utf8" }).trim();
const fallback = await selectUnitGate({ head, changed: ["package.json"], planner: async () => ({ kind: "broad", reason: "exit 2 / broad input" }) });
assert.equal(fallback.mode, "always-only");
assert.deepEqual(fallback.files, [...always].sort());
assert.match(fallback.reason, /ALWAYS only.*nightly/);
const candidate = "scripts/check-no-git-push.test.mjs";
assert.ok(!always.has(candidate), "Choose a non-ALWAYS affected example");
const affected = await selectUnitGate({ head, changed: [candidate], planner: async () => ({ kind: "selected", selectedFiles: [candidate] }) });
assert.ok(affected.files.includes(candidate));
assert.equal(affected.files.length, always.size + 1);
const unavailable = await selectUnitGate({ head, changed: [candidate], planner: async () => { throw new Error("selector unavailable"); } });
assert.deepEqual(unavailable.files, [...always].sort());
const saved = { CI: process.env.CI, GITHUB_ACTIONS: process.env.GITHUB_ACTIONS, gate: process.env.PAPERCLIP_CI_UNIT_GATE, selection: process.env.PAPERCLIP_CI_UNIT_SELECTION };
try {
  process.env.CI = "true";
  delete process.env.PAPERCLIP_CI_UNIT_GATE;
  delete process.env.PAPERCLIP_CI_UNIT_SELECTION;
  assert.ok(ciUnitGateEnabled());
  assert.deepEqual(ciSelectedFiles(), always);
  assert.ok(ciOffFiles().has(candidate));
  const guard = [...always].find(file => file.endsWith(".test.mjs"));
  assert.ok(guard);
  assert.deepEqual(ciNodeTestArgs([guard, candidate], repoRoot), [guard]);
  assert.deepEqual(ciNodeTestArgs([candidate], repoRoot), []);
  assert.deepEqual(ciNodeTestArgs(["--test-name-pattern", "anything", candidate], repoRoot), []);
  assert.throws(() => ciNodeTestArgs(["missing-unit.test.mjs"], repoRoot), /Missing Node unit file/);
  process.env.PAPERCLIP_CI_UNIT_GATE = "off";
  assert.ok(!ciUnitGateEnabled());
  assert.deepEqual(ciNodeTestArgs([candidate], repoRoot), [candidate]);
} finally {
  for (const [key, value] of Object.entries({ CI: saved.CI, GITHUB_ACTIONS: saved.GITHUB_ACTIONS, PAPERCLIP_CI_UNIT_GATE: saved.gate, PAPERCLIP_CI_UNIT_SELECTION: saved.selection })) {
    if (value === undefined) delete process.env[key]; else process.env[key] = value;
  }
}
const matrices = unitMatrices();
assert.equal(matrices.general_matrix.include.filter(entry => entry.group === "general-server-without-chat").length, 3);
assert.equal(matrices.serialized_matrix.include.length, 2);
assert.equal(matrices.runner_matrix.include.filter(entry => entry.command.startsWith("test:typescript:vitest --package-lane")).length, 1);
console.log(`Unit gate assertions passed: ${always.size} guards, affected union, broad/unavailable fallback, exact Node selection, no implicit discovery, nightly opt-out, compact matrices.`);
