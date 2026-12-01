// Executable policy assertions, not new product test cases.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { ciAlwaysFiles, ciNodeTestArgs, ciOffFiles, ciSelectedFiles, ciUnitGateEnabled, repoRoot } from "./unit-gate.mjs";
import { selectUnitGate, unitMatrices } from "./select-unit-gate.mjs";
import { directTestIndex, selectDirectTests } from "./direct-unit-tests.mjs";

const list = JSON.parse(readFileSync(new URL("./unit-gate-always.json", import.meta.url), "utf8"));
const allowedClasses = new Set(["session-trace", "client-or-principal-data", "credential", "money", "recorded-fault"]);
const always = ciAlwaysFiles();
assert.equal(always.size, list.files.length, "ALWAYS paths must be unique");
assert.equal(list.ownershipBase, "1b1861c29d13427bac196932c19cb683c930e205");
const forkChanges = new Set(execFileSync("git", ["log", "--format=", "--name-only", "--no-renames", `${list.ownershipBase}..${list.ownershipHead}`], { cwd: repoRoot, encoding: "utf8" }).split("\n").filter(Boolean));
const realIndex = directTestIndex();
// Narrowing must preserve every prior never-OK guard of fork code, not merely
// prove that the paths left in the list qualify.
const priorAudit = JSON.parse(execFileSync("git", ["show", `${list.ownershipHead}:scripts/ci/unit-gate-always.json`], { cwd: repoRoot, encoding: "utf8", maxBuffer: 32 * 1024 * 1024 }));
const guardsOfChangedSource = new Set([...forkChanges].filter(file => !/\.(?:test|spec|node-test|integration)\.[cm]?[jt]sx?$/.test(file)).flatMap(realIndex.guardsFor));
for (const entry of priorAudit.files) {
  const eligible = forkChanges.has(entry.path) || guardsOfChangedSource.has(entry.path)
    || (entry.classes.includes("recorded-fault") && entry.evidence.some(evidence => evidence.faultIssues?.length));
  assert.equal(always.has(entry.path), eligible, `Prior guard has wrong fork/nightly policy: ${entry.path}`);
}
for (const entry of list.files) {
  assert.ok(existsSync(new URL(`../../${entry.path}`, import.meta.url)), `Missing ALWAYS file: ${entry.path}`);
  assert.ok(entry.classes.length && entry.classes.every(kind => allowedClasses.has(kind)));
  assert.ok(entry.evidence.length && entry.evidence.every(evidence => evidence.reason && evidence.ref));
  if (entry.classes.includes("recorded-fault")) assert.ok(entry.evidence.some(evidence => evidence.faultIssues?.length));
  const ownership = entry.ownership;
  assert.ok(ownership, `Missing fork/fault ownership: ${entry.path}`);
  if (ownership.kind === "fork-changed-test") assert.ok(forkChanges.has(entry.path));
  else if (ownership.kind === "tests-fork-changed-source") {
    assert.ok(ownership.sources.length);
    for (const source of ownership.sources) {
      assert.ok(forkChanges.has(source.path), `Source not changed by fork: ${source.path}`);
      assert.ok(realIndex.guardsFor(source.path).includes(entry.path), `Missing direct/own-test/source-read tie: ${entry.path} -> ${source.path}`);
    }
  } else assert.equal(ownership.kind, "recorded-fault");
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
const realHealth = await selectUnitGate({ head, changed: ["server/src/routes/health.ts"] });
assert.equal(realHealth.mode, "always+affected");
assert.deepEqual(realHealth.files, [...new Set([...always, ...realIndex.testsFor("server/src/routes/health.ts")])].sort());
assert.ok(realHealth.directCandidates > 0, "Exercise the real selector contract, not only injected planners");
assert.equal(realHealth.directCandidates, realIndex.testsFor("server/src/routes/health.ts").length);
for (const size of [150, 151]) {
  const candidates = Array.from({ length: size }, (_, index) => `fixture-${index}.test.ts`);
  const selection = await selectUnitGate({ head, changed: ["src/shared.ts"], planner: async () => ({ kind: "selected", selectedFiles: [...candidates, candidates[0]] }) });
  assert.equal(selection.directCandidates, size, "Cap counts unique files, before ALWAYS deduplication");
  assert.equal(selection.capped, size > 150);
  assert.equal(selection.affected, size > 150 ? 0 : size);
  if (size > 150) {
    assert.deepEqual(selection.files, [...always].sort());
    assert.match(selection.reason, /affected set too large: covered by the nightly run/);
  } else assert.ok(candidates.every(file => selection.files.includes(file)));
}
// Temporary import fixtures exercise policy, not new product test cases.
const fixture = mkdtempSync(path.join(tmpdir(), "unit-direct-"));
try {
  const sources = {
    "packages/example/package.json": JSON.stringify({ name: "@example/core", exports: { ".": "./dist/index.js", "./*": "./src/*.ts" } }),
    "packages/example/src/index.ts": "export const value = 1;",
    "packages/example/src/item.ts": "export const value = 1;",
    "server/src/routes/health.ts": "export const health = 1;",
    "server/src/routes/helper.ts": "export { health } from './health.js';",
    "server/src/routes/dotted.name.ts": "export const value = 1;",
    "server/src/routes/esm.mts": "export const value = 1;",
    "server/src/routes/esm.ts": "export const value = 2;",
    "server/src/__tests__/resolution.test.ts": "import '../routes/dotted.name'; import '../routes/esm.mjs';",
    "server/src/routes/health.test.ts": "export {};",
    "server/src/routes/__tests__/health.spec.ts": "export {};",
    "server/src/__tests__/health.test.ts": "export {};",
    "server/src/__tests__/direct.test.ts": "import { health } from '../routes/health.js';",
    "server/src/__tests__/source-read.test.ts": "import { readFileSync } from 'node:fs'; readFileSync(new URL('../routes/health.ts', import.meta.url), 'utf8');",
    "server/src/__tests__/dynamic.test.ts": "await import('../routes/health.ts');",
    "server/src/__tests__/mock.test.ts": "vi.mock('../routes/health');",
    "server/src/__tests__/require.test.mjs": "const h = require('../routes/health.js');",
    "server/src/__tests__/transitive.test.ts": "import { health } from '../routes/helper.js';",
    "server/src/__tests__/deleted.test.ts": "import { gone } from '../routes/deleted.js';",
    "server/src/__tests__/package.test.ts": "import { value } from '@example/core'; import type { value as V } from '@example/core/item';",
    "ui/src/lib/model.ts": "export const model = 1;",
    "ui/src/lib/model.test.ts": "export {};",
    "ui/src/lib/alias.test.ts": "import { model } from '@/lib/model';",
    "ui/src/lib/style.css": "body {}",
    "ui/src/lib/style.test.ts": "import './style.css';",
  };
  for (const [file, content] of Object.entries(sources)) {
    mkdirSync(path.dirname(path.join(fixture, file)), { recursive: true });
    writeFileSync(path.join(fixture, file), content);
  }
  const select = changed => selectDirectTests({ root: fixture, tracked: Object.keys(sources), changed }).selectedFiles;
  assert.deepEqual(select(["server/src/routes/health.ts"]), ["server/src/__tests__/direct.test.ts", "server/src/__tests__/dynamic.test.ts", "server/src/__tests__/health.test.ts", "server/src/__tests__/mock.test.ts", "server/src/__tests__/require.test.mjs", "server/src/routes/__tests__/health.spec.ts", "server/src/routes/health.test.ts"]);
  assert.ok(directTestIndex({ root: fixture, tracked: Object.keys(sources) }).guardsFor("server/src/routes/health.ts").includes("server/src/__tests__/source-read.test.ts"), "Source readers retain guard ownership, but are not DIRECT affected imports");
  assert.deepEqual(select(["server/src/routes/deleted.ts"]), ["server/src/__tests__/deleted.test.ts"]);
  assert.deepEqual(select(["server/src/routes/dotted.name.ts"]), ["server/src/__tests__/resolution.test.ts"]);
  assert.deepEqual(select(["server/src/routes/esm.mts"]), ["server/src/__tests__/resolution.test.ts"]);
  assert.deepEqual(select(["server/src/routes/esm.ts"]), []);
  assert.deepEqual(select(["packages/example/src/index.ts"]), ["server/src/__tests__/package.test.ts"]);
  assert.deepEqual(select(["packages/example/src/item.ts"]), ["server/src/__tests__/package.test.ts"]);
  assert.deepEqual(select(["ui/src/lib/model.ts"]), ["ui/src/lib/alias.test.ts", "ui/src/lib/model.test.ts"]);
  assert.deepEqual(select(["ui/src/lib/style.css"]), ["ui/src/lib/style.test.ts"]);
  assert.deepEqual(select(["server/src/__tests__/transitive.test.ts"]), ["server/src/__tests__/transitive.test.ts"]);
} finally { rmSync(fixture, { recursive: true, force: true }); }
const saved = { CI: process.env.CI, GITHUB_ACTIONS: process.env.GITHUB_ACTIONS, gate: process.env.PAPERCLIP_CI_UNIT_GATE, selection: process.env.PAPERCLIP_CI_UNIT_SELECTION };
try {
  process.env.CI = "true";
  delete process.env.PAPERCLIP_CI_UNIT_GATE;
  delete process.env.PAPERCLIP_CI_UNIT_SELECTION;
  assert.ok(ciUnitGateEnabled());
  assert.deepEqual(ciSelectedFiles(), always);
  assert.ok(ciOffFiles().has(candidate));
  // The fork-owned list need not have an mjs guard. Argument filtering also
  // handles TypeScript test paths; this assertion does not execute the file.
  const guard = [...always].find(file => file.endsWith(".test.ts"));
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
console.log(`Unit gate assertions passed: ${always.size} fork/fault guards; direct own/import selection (no transitive closure), alias/package/type/dynamic/mock/require/deleted-source resolution; 150/151 cap; affected union; broad/unavailable fallback; exact Node selection; no implicit discovery; nightly opt-out; compact matrices.`);
