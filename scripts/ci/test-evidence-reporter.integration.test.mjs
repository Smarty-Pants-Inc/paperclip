import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { closeSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { evidenceFileEnv, evidencePrefix, evidenceSpoolEnv } from "./test-evidence-reporter.mjs";

// Each case starts the real Vitest on planted files, as a CI lane does, and reads what it printed.
const repo = fileURLToPath(new URL("../..", import.meta.url));
const reporter = path.join(repo, "scripts/ci/test-evidence-reporter.mjs");

function plant(t, files) {
  const root = realpathSync(mkdtempSync(path.join(tmpdir(), "test-evidence-")));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  mkdirSync(path.join(root, ".git"));
  symlinkSync(path.join(repo, "node_modules"), path.join(root, "node_modules"), "dir");
  // The lane runs in a package, so a path relative to the working directory would be wrong.
  const all = { "pkg/vitest.config.mjs": 'export default {test:{name:"planted",include:["src/*.test.mjs"]}}', ...files };
  for (const [name, text] of Object.entries(all)) {
    mkdirSync(path.dirname(path.join(root, name)), { recursive: true });
    writeFileSync(path.join(root, name), text);
  }
  return root;
}

function run(root, { args = [], environment = {}, reporters = [reporter] } = {}) {
  const env = { ...process.env, NO_COLOR: "1", ...environment };
  for (const key of ["NODE_TEST_CONTEXT", "GITHUB_ACTIONS", "GITHUB_STEP_SUMMARY", "FORCE_COLOR", evidenceFileEnv, evidenceSpoolEnv]) if (!(key in environment)) delete env[key];
  const result = spawnSync(process.execPath, [path.join(repo, "node_modules/vitest/vitest.mjs"), "run", "--maxWorkers=2",
    "--reporter=default", ...reporters.map((file) => `--reporter=${file}`), ...args],
  { cwd: path.join(root, "pkg"), env, encoding: "utf8", timeout: 60_000, maxBuffer: 1 << 26 });
  assert.equal(result.error, undefined);
  return { ...result, records: read(result.stderr) };
}

/** As a reader has to do it: whole only with an end whose number is that of the cases that came. */
function read(text) {
  const records = new Map();
  for (const line of text.split("\n").filter((entry) => entry.startsWith(evidencePrefix))) {
    const { version, id, kind, ...row } = JSON.parse(line.slice(evidencePrefix.length));
    assert.equal(version, 1);
    if (kind === "file") records.set(id, { ...row, cases: [] });
    else if (kind === "case") records.get(id).cases.push(row);
    else records.get(id).end = row;
  }
  for (const record of records.values()) {
    assert.equal(record.end.count, record.cases.length);
    assert.equal(record.collected, record.cases.length);
    assert.deepEqual(record.cases.map((row) => row.index), record.cases.map((_, index) => index));
  }
  return [...records.values()];
}

const helper = (lines) => `${"\n".repeat(lines)}import { expect } from "vitest";\nexport const check = (seen) => expect(seen).toBe(202);\n`;
const mixed = `import { describe, expect, test } from "vitest";
import { check as first } from "./first.mjs";
import { check as second } from "./second.mjs";
describe("HTTP", () => {
  describe("Retry > once", () => {
    test("same name", () => { first(503); });
    test("same name", () => { second(503); });
    test("green", () => {});
    test.skip("left out", () => {});
    test.todo("later");
    test("skips itself", (context) => context.skip("no machine for it"));
    test("two errors", () => { expect.soft(1).toBe(2); expect.soft(-3).toBe(4); });
    test("lines", () => { throw new TypeError("one\\ntwo " + process.cwd() + "/x ##[error]no\\u2028end"); });
  });
});
`;

test("a red file names every case, and for each error every place in the checkout", (t) => {
  const root = plant(t, { "pkg/src/mixed.test.mjs": mixed, "pkg/src/first.mjs": helper(0), "pkg/src/second.mjs": helper(4),
    "pkg/src/green.test.mjs": 'import { test } from "vitest"; test("green", () => {});' });
  const { status, records, stderr } = run(root);
  assert.equal(status, 1);
  assert.equal(records.length, 1, "the green file prints nothing");
  const [{ file, project, cases, end }] = records;
  assert.deepEqual([file, project, end], ["pkg/src/mixed.test.mjs", "planted", { count: 8, complete: true, incomplete: [], errors: [] }]);
  assert.deepEqual(cases.map(({ title, status }) => [title.join("|"), status]), [
    ["HTTP|Retry > once|same name", "failed"], ["HTTP|Retry > once|same name", "failed"], ["HTTP|Retry > once|green", "passed"],
    ["HTTP|Retry > once|left out", "skipped"], ["HTTP|Retry > once|later", "todo"], ["HTTP|Retry > once|skips itself", "skipped"],
    ["HTTP|Retry > once|two errors", "failed"], ["HTTP|Retry > once|lines", "failed"]]);

  // The same words and the same name from two source files: only the places tell them apart.
  const [one, two] = cases.map((row) => row.errors[0]);
  assert.deepEqual([one.name, one.message], ["AssertionError", "expected 503 to be 202 // Object.is equality"]);
  assert.deepEqual([two.name, two.message], [one.name, one.message]);
  assert.deepEqual(one.sites, [{ file: "pkg/src/first.mjs", line: 2, column: 45 }, { file: "pkg/src/mixed.test.mjs", line: 6, column: 31 }]);
  assert.deepEqual(two.sites, [{ file: "pkg/src/second.mjs", line: 6, column: 45 }, { file: "pkg/src/mixed.test.mjs", line: 7, column: 31 }]);
  assert.deepEqual(cases[6].errors.map((error) => error.message), ["expected 1 to be 2 // Object.is equality", "expected -3 to be 4 // Object.is equality"]);

  // The whole message, in one line of the log, without the folder of this machine.
  assert.equal(cases[7].errors[0].message, "one\ntwo <root>/pkg/x ##[error]no\u2028end");
  const printed = stderr.split("\n").filter((entry) => entry.startsWith(evidencePrefix)).join("\n");
  assert.ok(!printed.includes(root) && !printed.includes("##[") && !printed.includes("\u2028"));
});

test("what stands only in the diff, in a property or in the cause changes the hash", (t) => {
  const file = (value, status, cause) => `import { afterEach, expect, test } from "vitest";
afterEach(({ task }) => { if (task.name === "clean-up") throw Object.assign(new Error("request rejected"), { statusCode: ${status} }); });
test("diff", () => expect({ a: 1, b: [1, 2], c: "${"x".repeat(60)}", d: ${value} }).toEqual({}));
test("property", () => { throw Object.assign(new Error("request rejected"), { statusCode: ${status} }); });
test("cause", () => { throw new Error("no", { cause: new Error("${cause}") }); });
test("clean-up", () => {});
test("nothing more", () => { throw new Error("no"); });`;
  const hashes = (source) => run(plant(t, { "pkg/src/a.test.mjs": source })).records[0].cases.map((row) => row.errors[0].detailSha256);
  const before = hashes(file(1, 503, "one"));
  assert.ok(before.slice(0, 4).every((hash) => /^[0-9a-f]{64}$/.test(hash)));
  assert.equal(before[4], undefined);
  assert.deepEqual(hashes(file(1, 503, "one")), before, "another folder, the same error");
  const after = hashes(file(2, 409, "two"));
  for (const index of [0, 1, 2, 3]) assert.notEqual(after[index], before[index]);
});

test("absent, empty and unusual details never share a hash, and one that can't be told is not whole", (t) => {
  const values = ["{}", "{ a: undefined }", "{ a: null }", "{ a: '' }", "{ a: 'undefined' }", "{ a: 0 }", "{ a: -0 }", "{ a: NaN }", "{ a: [] }", "{ a: {} }",
    "{ a: [undefined] }", "{ cause: '' }", "{ cause: new Error('') }", "{ b: undefined, a: 0 }"];
  const source = (list) => `import { test } from "vitest";\n${list.map((value, index) => `test("${index}", () => { throw Object.assign(new Error("same"), ${value}); });`).join("\n")}`;
  const { cases, end } = run(plant(t, { "pkg/src/a.test.mjs": source(values) })).records[0];
  assert.equal(end.complete, true);
  assert.equal(new Set(cases.map((row) => row.errors[0].detailSha256)).size, values.length);
  const unknown = run(plant(t, { "pkg/src/a.test.mjs": source(["{ $undefined: 'x' }"]) })).records[0];
  assert.deepEqual([unknown.cases[0].errors[0].detailSha256, unknown.end.incomplete], [undefined, ["unreadable-detail"]]);
});

test("a property that the log hides is named, and one of a cause is in the hash", (t) => {
  const source = (status) => `import { AssertionError } from "node:assert";
import { expect, test } from "vitest";
const rejected = () => Object.assign(new AssertionError({ message: "rejected" }), { statusCode: ${status} });
${status ? 'test("itself", () => { throw rejected(); });' : 'test("plain", () => { throw new AssertionError({ message: "rejected", actual: 1, expected: 2 }); }); test("matcher", () => expect(1).toBe(2));'}
test("cause", () => { throw new Error("no", { cause: rejected() }); });`;
  const read = (status, name) => run(plant(t, { "pkg/src/a.test.mjs": source(status) }), { args: ["-t", name] }).records[0];
  assert.deepEqual(read(503, "itself").end.incomplete, ["unprinted-property"]);
  assert.deepEqual(read(0, "plain|matcher").end.incomplete, []);
  const [one, two] = [503, 409].map((status) => read(status, "cause"));
  assert.deepEqual([one.end.complete, two.end.complete], [true, true]);
  assert.notEqual(one.cases.at(-1).errors[0].detailSha256, two.cases.at(-1).errors[0].detailSha256);
});

test("a stack that was cut before the caller is not whole, and a whole one of the same length is", (t) => {
  // A library and a helper of ours, each deep enough to push the caller out of the ten lines that Node keeps.
  const root = plant(t, { "pkg/node_modules/walk/package.json": '{ "name": "walk", "type": "module", "main": "index.js" }',
    "pkg/node_modules/walk/index.js": "export const walk = (depth, visit) => (depth ? walk(depth - 1, visit) : visit());",
    "pkg/src/list.mjs": "export const list = (depth, visit) => (depth ? list(depth - 1, visit) : visit());",
    "pkg/src/cut.test.mjs": `import { test, vi } from "vitest";
import { walk } from "walk";
import { list } from "./list.mjs";
const fail = () => { throw new Error("request rejected"); };
const settled = async (depth) => { if (depth) return await settled(depth - 1); await null; fail(); };
test("short", () => fail());
test("library short", () => walk(3, fail));
test("mock short", () => list(3, vi.fn(fail)));
test("async short", async () => { await settled(3); });
test("no answer", async () => { await new Promise(() => {}); }, 50);
test("timer", async () => { await new Promise((_, reject) => setTimeout(() => { try { list(5, fail); } catch (error) { reject(error); } }, 1)); });
test("library deep", () => walk(12, fail));
test("helper deep", () => list(12, fail));
test("mock deep", () => list(12, vi.fn(fail)));
test("async deep", async () => { await settled(12); });
test("cause deep", () => { try { walk(12, fail); } catch (cause) { throw new Error("outer", { cause }); } });` });
  const reasons = (name) => run(root, { args: ["-t", name] }).records[0].end.incomplete;
  assert.deepEqual(reasons("short|no answer|timer"), []);
  for (const name of ["library deep", "helper deep", "mock deep", "async deep", "cause deep"]) assert.deepEqual(reasons(name), ["cut-stack"], name);
  // In one file the reason stands on the errors that it is about, and on no other.
  const [{ cases, end }] = run(root).records;
  assert.deepEqual([end.complete, end.incomplete], [false, ["cut-stack"]]);
  assert.deepEqual(cases.filter((row) => row.errors.some((error) => error.incomplete)).map((row) => row.title[0]),
    ["library deep", "helper deep", "mock deep", "async deep", "cause deep"]);
});

test("a file that breaks off is never whole, and none of its cases passed", (t) => {
  const source = `import { test } from "vitest";
test("first", () => {});
test("dies", async () => { await new Promise((done) => setTimeout(done, 300)); process.kill(process.pid, "SIGKILL"); });
test("never", () => {});`;
  const root = plant(t, { "pkg/src/dies.test.mjs": source,
    "stop.mjs": 'export default class { onTestCaseReady(testCase) { if (testCase.name === "dies") process.exit(1); } }' });
  // Its own process is killed; then the whole run is ended, as the reporter of stuck files does.
  for (const reporters of [[reporter], [reporter, path.join(root, "stop.mjs")]]) {
    const { status, records } = run(root, { reporters });
    assert.equal(status, 1);
    assert.equal(records.length, 1);
    assert.equal(records[0].end.complete, false);
    assert.ok(records[0].end.incomplete.includes("file-not-finished"));
    assert.deepEqual(records[0].cases.slice(1).map((row) => row.status), ["incomplete", "incomplete"]);
  }
});

test("errors outside a case stand at the end, and the cases behind them have no result", (t) => {
  const root = plant(t, {
    "pkg/src/hooks.test.mjs": `import { afterAll, beforeAll, describe, test } from "vitest";
describe("before", () => { beforeAll(() => { throw new Error("no set-up"); }); test("a", () => {}); test.skip("b", () => {}); });
describe("after", () => { afterAll(() => { throw new Error("no clean-up"); }); test("c", () => {}); });`,
    "pkg/src/load.test.mjs": 'import "./absent.mjs"; import { test } from "vitest"; test("a", () => {});' });
  const records = Object.fromEntries(run(root).records.map((record) => [path.basename(record.file), record]));
  const hooks = records["hooks.test.mjs"];
  assert.deepEqual(hooks.cases.map((row) => row.status), ["incomplete", "skipped", "passed"]);
  assert.deepEqual(hooks.end.errors.map(({ suite, message, sites }) => [suite, message, sites.length]), [[["before"], "no set-up", 1], [["after"], "no clean-up", 1]]);
  assert.deepEqual([hooks.end.complete, hooks.end.incomplete], [false, ["case-without-result"]]);
  const load = records["load.test.mjs"];
  assert.deepEqual([load.cases, load.end.complete, load.end.incomplete, load.end.errors.length], [[], false, ["not-collected"], 1]);
});

test("a repeated case and a place that Vitest hides are not whole", (t) => {
  const root = plant(t, {
    "pkg/src/again.test.mjs": 'import { test } from "vitest"; let runs = 0; test("again", () => { throw new Error("run " + runs++); });',
    "packages/db/dist/index.js": 'export function built() { throw new Error("built"); }',
    "pkg/src/built.test.mjs": 'import { test } from "vitest"; import { built } from "../../packages/db/dist/index.js"; test("built", () => built());' });
  const again = run(root, { args: ["--retry=1", "src/again"] }).records[0];
  assert.deepEqual([again.cases[0].errors.length, again.cases[0].incomplete, again.end.incomplete], [2, ["repeated-case"], ["repeated-case"]]);
  const built = run(root, { args: ["src/built"] }).records[0];
  assert.deepEqual(built.cases[0].errors[0].sites.map((site) => site.file), ["packages/db/dist/index.js", "pkg/src/built.test.mjs"]);
  assert.deepEqual(built.end.incomplete, ["unmapped-sites"]);
});

test("a very large file comes whole through a pipe", (t) => {
  const root = plant(t, { "pkg/src/large.test.mjs": `import { test } from "vitest";
test.each(Array.from({ length: 4000 }, (_, index) => index))("case %i ${"with a long name ".repeat(8)}", (index) => { if (index === 3999) throw new Error("last"); });` });
  const [{ cases, end }] = run(root).records;
  assert.deepEqual([cases.length, cases[3999].status, end.complete], [4000, "failed", true]);
});

test("a lane that runs through Turbo gives whole records and leaves the other lines whole", (t) => {
  const cases = 1500;
  const vitest = `node node_modules/vitest/vitest.mjs run --root pkg --maxWorkers=2 --reporter=default --reporter=${reporter}`;
  const json = (value) => JSON.stringify(value);
  const files = { ".gitignore": "node_modules\n.turbo*\n", "turbo.json": json({ globalDependencies: [], globalEnv: ["CI_TASK_CACHE_SCOPE", "PAPERCLIP_*"],
    tasks: { "//#ci:server": { inputs: ["pkg/**"], outputs: [], cache: true } } }),
  "package.json": json({ name: "planted", private: true, packageManager: "npm@10.0.0", workspaces: ["packages/*"], scripts: { "test:run:general": vitest } }),
  "packages/one/package.json": json({ name: "one", private: true }),
  "package-lock.json": json({ name: "planted", lockfileVersion: 3, packages: { "": { name: "planted" } } }) };
  for (const name of ["a", "b"]) files[`pkg/src/${name}.test.mjs`] = `import { test } from "vitest";
test.each(Array.from({ length: ${cases} }, (_, index) => index))("case %i ${"with a long name ".repeat(4)}", (index) => { if (index === 7) throw new Error("planted"); });`;
  files["pkg/src/green.test.mjs"] = 'import { test } from "vitest"; test("green", () => {});';
  const root = plant(t, files);
  rmSync(path.join(root, ".git"), { recursive: true });
  for (const file of ["scripts/ci/run-task.mjs", "scripts/ci/execution-plan.mjs", "scripts/ci/test-selection-manifest.mjs", ".github/scripts/ci-inputs.mjs"]) {
    mkdirSync(path.dirname(path.join(root, file)), { recursive: true });
    copyFileSync(path.join(repo, file), path.join(root, file));
  }
  // Turbo itself is the real one. Only the command that looks it up in this repository is replaced.
  mkdirSync(path.join(root, "bin"));
  writeFileSync(path.join(root, "bin/pnpm"), `#!/bin/sh\n[ "$1" = --version ] && { echo 9.15.4; exit; }\nshift 2\nexec "${repo}/node_modules/.bin/turbo" "$@"\n`, { mode: 0o755 });
  const git = (...args) => assert.equal(spawnSync("git", ["-c", "user.name=CI", "-c", "user.email=ci@example.invalid", ...args], { cwd: root }).status, 0);
  git("init", "-q"); git("add", "."); git("commit", "-qm", "planted");
  const env = { ...process.env, PATH: `${root}/bin:${process.env.PATH}`, NO_COLOR: "1", GITHUB_ACTIONS: "true", CI_TASK: "ci:server", CI_TASK_ARGS: "[]", CI_FORCE_TASKS: "true",
    PAPERCLIP_CI_TEST_SELECTION: "", TURBO_TOKEN: "", TURBO_TEAM: "" };
  for (const key of ["NODE_TEST_CONTEXT", evidenceFileEnv]) delete env[key];
  // Both streams in one file, as they stand in the log of a job.
  const log = path.join(root, ".turbo-log");
  const output = openSync(log, "a");
  const result = spawnSync(process.execPath, ["scripts/ci/run-task.mjs"], { cwd: root, env, stdio: ["ignore", output, output], timeout: 90_000 });
  closeSync(output);
  const text = readFileSync(log, "utf8");
  assert.equal(result.status, 1, text.slice(-2_000));
  const records = read(text);
  assert.deepEqual(records.map(({ file, cases: rows, end }) => [file, rows.length, end.complete]).sort(),
    [["pkg/src/a.test.mjs", cases, true], ["pkg/src/b.test.mjs", cases, true]]);
  // Turbo tears a line only now and then. Behind its last words it can't.
  const lines = text.split("\n");
  const ended = lines.findLastIndex((entry) => /^\s*Tasks:\s/.test(entry));
  assert.ok(ended >= 0 && lines.findIndex((entry) => entry.startsWith(evidencePrefix)) > ended);
  // The count reads from these lines that a file ran.
  for (const name of ["a", "b"]) assert.ok(lines.some((entry) => new RegExp(`^ ❯ .*src/${name}\\.test\\.mjs \\(${cases} tests \\| 1 failed\\)`).test(entry)), name);
});

test("with a file to write to, green files are written too, and nothing is printed", (t) => {
  const root = plant(t, { "pkg/src/green.test.mjs": 'import { test } from "vitest"; test("green", () => {}); test.skip("left out", () => {});' });
  const output = path.join(root, "evidence.jsonl");
  const { status, records } = run(root, { environment: { [evidenceFileEnv]: output } });
  assert.deepEqual([status, records], [0, []]);
  const [{ file, cases, end }] = read(readFileSync(output, "utf8"));
  assert.deepEqual([file, cases.map((row) => row.status), end.complete], ["pkg/src/green.test.mjs", ["passed", "skipped"], true]);

  // A red file gives the same in both ways.
  const red = plant(t, { "pkg/src/mixed.test.mjs": mixed, "pkg/src/first.mjs": helper(0), "pkg/src/second.mjs": helper(4) });
  const written = path.join(red, "evidence.jsonl");
  run(red, { environment: { [evidenceFileEnv]: written } });
  assert.deepEqual(read(readFileSync(written, "utf8")), run(red).records);

  // A fault of the reporter itself leaves a green run green, and says so.
  const broken = run(root, { environment: { [evidenceFileEnv]: path.join(root, "absent", "evidence.jsonl") } });
  assert.equal(broken.status, 0);
  assert.match(broken.stderr, /^test evidence reporter: no record \(ENOENT\)$/m);
});

test("the lanes load it on GitHub Actions only", () => {
  for (const config of ["vitest.config.ts", "packages/paperclip-runner/vitest.config.ts", "server/vitest.config.ts"]) {
    const file = path.join(repo, config);
    const reporters = (environment) => {
      const env = { ...process.env, ...environment };
      if (!environment.GITHUB_ACTIONS) delete env.GITHUB_ACTIONS;
      const result = spawnSync(process.execPath, ["--input-type=module", "-e",
        `const { default: config } = await import(${JSON.stringify(pathToFileURL(file).href)}); console.log("\\n" + JSON.stringify(config.test.reporters ?? []));`],
      { cwd: path.dirname(file), env, encoding: "utf8" });
      assert.equal(result.status, 0, result.stderr);
      return JSON.parse(result.stdout.trim().split("\n").at(-1)).filter((entry) => String(entry).includes("test-evidence-reporter"));
    };
    const [wired, ...more] = reporters({ GITHUB_ACTIONS: "true" });
    assert.ok(wired && !more.length && existsSync(path.resolve(path.dirname(file), wired)), config);
    assert.deepEqual(reporters({}), [], config);
  }
});
