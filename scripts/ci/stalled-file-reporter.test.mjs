import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import test from "node:test";
import StalledFileReporter, { defaultStallMs, stallAnnotation, stalledFileReporterEnabled, stallLimitMs }
  from "./stalled-file-reporter.mjs";

const root = fileURLToPath(new URL("../../", import.meta.url));
const reporterPath = fileURLToPath(new URL("./stalled-file-reporter.mjs", import.meta.url));

test("the stall limit defaults to eight minutes and accepts a positive override", () => {
  assert.equal(stallLimitMs({}), defaultStallMs);
  assert.equal(defaultStallMs, 8 * 60_000);
  assert.equal(stallLimitMs({ PAPERCLIP_VITEST_FILE_STALL_MS: " 1500 " }), 1500);
  assert.equal(stallLimitMs({ PAPERCLIP_VITEST_FILE_STALL_MS: "" }), defaultStallMs);
  for (const value of ["0", "-5", "1.5", "soon"]) {
    assert.throws(() => stallLimitMs({ PAPERCLIP_VITEST_FILE_STALL_MS: value }), /positive integer/, value);
  }
});

test("the reporter watches in GitHub Actions, or wherever the limit is set", () => {
  assert.equal(stalledFileReporterEnabled({}), false);
  assert.equal(stalledFileReporterEnabled({ GITHUB_ACTIONS: "true" }), true);
  assert.equal(stalledFileReporterEnabled({ PAPERCLIP_VITEST_FILE_STALL_MS: "1000" }), true);
});

test("a file stops the run only once it makes no progress for the whole limit", () => {
  let now = 0;
  const lines = [], exits = [];
  const cancels = [];
  const reporter = new StalledFileReporter({ limitMs: 1000, now: () => now, write: line => lines.push(line),
    exit: code => exits.push(code), root: "/repo", graceMs: 0 });
  reporter.onInit({ cancelCurrentRun: reason => { cancels.push(reason); return Promise.resolve(); } });
  const moduleId = "/repo/server/src/stuck.test.ts";
  const testCase = { fullName: "suite > waits forever", module: { moduleId } };
  reporter.onTestModuleStart({ moduleId });
  reporter.onTestModuleStart({ moduleId: "/repo/server/src/healthy.test.ts" });
  now = 900; reporter.onTestCaseReady(testCase);
  now = 1800; reporter.onTestCaseResult({ fullName: "ok", module: { moduleId: "/repo/server/src/healthy.test.ts" } });
  reporter.check();
  assert.deepEqual(lines, [], "progress 900 ms ago is not a stall");
  now = 1900; reporter.check();
  assert.equal(lines.length, 2);
  assert.match(lines[0], /^::error file=server\/src\/stuck\.test\.ts,title=Test file stopped making progress::/);
  assert.match(lines[0], /while in: test "suite > waits forever"/);
  assert.equal(lines[1], "[stalled-file-reporter] stopping the run; files still running: server/src/healthy.test.ts, server/src/stuck.test.ts");
  assert.deepEqual(cancels, ["stalled-file"]);
  reporter.check();
  assert.equal(lines.length, 2, "a stopped run reports once");
  process.exitCode = 0;
});

test("finished files and hooks count as progress", () => {
  let now = 0;
  const lines = [];
  const reporter = new StalledFileReporter({ limitMs: 1000, now: () => now, write: line => lines.push(line), exit: () => {}, root: "/repo" });
  const moduleId = "/repo/a.test.ts";
  reporter.onTestModuleStart({ moduleId });
  now = 800; reporter.onHookStart({ name: "beforeAll", entity: { moduleId } });
  now = 1600; reporter.check();
  assert.deepEqual(lines, []);
  reporter.onTestModuleEnd({ moduleId });
  now = 10_000; reporter.check();
  assert.deepEqual(lines, []);
  assert.equal(stallAnnotation({ file: "a,b:c.test.ts", progressAt: 0, step: "x\ny" }, 90_000),
    "::error file=a%2Cb%3Ac.test.ts,title=Test file stopped making progress::a,b:c.test.ts made no progress for 1.5 min while in: x%0Ay."
      + " The run was stopped so this job fails with the file's name instead of reaching its time limit.");
});

test("a file that never finishes loading is named from the moment it is queued", () => {
  let now = 0;
  const lines = [];
  const reporter = new StalledFileReporter({ limitMs: 1000, now: () => now, write: line => lines.push(line), exit: () => {}, root: "/repo", graceMs: 0 });
  reporter.onTestModuleQueued({ moduleId: "/repo/server/src/top-level-await.test.ts" });
  now = 1000; reporter.check();
  assert.match(lines[0] ?? "", /^::error file=server\/src\/top-level-await\.test\.ts,.*while in: loading the file\./);
  process.exitCode = 0;
});

const progressEventPrefix = "@@stalled-file-reporter-test ";

function waitForVitest(args, options) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, { ...options, stdio: ["ignore", "pipe", "pipe"] });
    const output = [];
    const events = [];
    let pending = "";
    let hung = false;
    let hangTimer = null;
    // The same hang guard as the old spawnSync timeout, renewed whenever the
    // child reports progress. A CPU-starved machine can spend a long time
    // starting Vitest before the reporter's own timer starts; that startup is
    // not the reporter failing to stop a stall.
    const armHangGuard = () => {
      clearTimeout(hangTimer);
      hangTimer = setTimeout(() => {
        hung = true;
        child.kill("SIGKILL");
      }, 60_000);
    };
    armHangGuard();
    const readEvents = (text) => {
      pending += text;
      let newline;
      while ((newline = pending.indexOf("\n")) !== -1) {
        const line = pending.slice(0, newline);
        pending = pending.slice(newline + 1);
        const at = line.indexOf(progressEventPrefix);
        if (at === -1) continue;
        try {
          events.push(JSON.parse(line.slice(at + progressEventPrefix.length)));
          armHangGuard();
        } catch {
          // Not one of our progress events; the reporter output assertion will
          // still see the full text.
        }
      }
    };
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", chunk => { output.push(chunk); readEvents(chunk); });
    child.stderr.on("data", chunk => { output.push(chunk); readEvents(chunk); });
    child.on("error", error => { clearTimeout(hangTimer); reject(error); });
    child.on("close", (status, signal) => {
      clearTimeout(hangTimer);
      resolve({ status, signal, output: output.join(""), events, hung, endedAt: Date.now() });
    });
  });
}

// The failure this guards: a test awaiting a promise that never settles, with
// a test timeout longer than the CI job, holds Vitest until the job is
// cancelled and never prints the file's name.
for (const [label, body, steps] of [
  ["a test that never settles", 'import { test } from "vitest";\nimport { writeFileSync } from "node:fs";\ntest("waits forever", () => { writeFileSync(process.env.PAPERCLIP_WATCHDOG_TEST_STARTED, "started"); return new Promise(() => {}); }, 600_000);\n', ['test "waits forever"']],
  ["a top-level await that never settles", 'import { test } from "vitest";\nawait new Promise(() => {});\ntest("never collected", () => {});\n', ["loading the file"]],
]) test(`a real Vitest run with ${label} fails fast and names the file`, async () => {
  const directory = realpathSync(mkdtempSync(path.join(tmpdir(), "stalled-file-reporter-")));
  try {
    const stuckFile = path.join(directory, "stuck.test.mjs");
    writeFileSync(stuckFile, body);
    writeFileSync(path.join(directory, "quick.test.mjs"), `import { test } from "vitest";
test("passes", () => {});
`);
    const startedMarker = path.join(directory, "started");
    const fixtureReporter = path.join(directory, "record-progress.mjs");
    const anchorKind = label === "a test that never settles" ? "test-body" : "file-load";
    writeFileSync(fixtureReporter, `
import Base from ${JSON.stringify(pathToFileURL(reporterPath).href)};
import { existsSync } from "node:fs";
const eventPrefix = ${JSON.stringify(progressEventPrefix)};
const emit = (event, extra = {}) => {
  process.stderr.write(eventPrefix + JSON.stringify({ event, at: Date.now(), ...extra }) + "\\n");
};
export default class extends Base {
  pendingStuckCase = null;
  anchored = false;
  constructor(options) {
    super(options);
    emit("reporter-constructed");
  }
  onTestRunStart() {
    emit("test-run-start");
    return super.onTestRunStart();
  }
  onTestModuleQueued(testModule) {
    const result = super.onTestModuleQueued(testModule);
    if (${JSON.stringify(anchorKind)} === "file-load" && testModule.moduleId === ${JSON.stringify(stuckFile)} && !this.anchored) {
      this.anchored = true;
      emit("stall-anchor");
    }
    return result;
  }
  anchorStuckTest(testCase) {
    if (this.pendingStuckCase !== testCase) return;
    this.pendingStuckCase = null;
    this.anchored = true;
    super.onTestCaseReady(testCase);
    emit("stall-anchor");
  }
  onTestCaseReady(testCase) {
    if (${JSON.stringify(anchorKind)} === "test-body" && testCase.module.moduleId === ${JSON.stringify(stuckFile)}) {
      this.pendingStuckCase = testCase;
      if (existsSync(${JSON.stringify(startedMarker)})) this.anchorStuckTest(testCase);
      return;
    }
    super.onTestCaseReady(testCase);
  }
  check() {
    if (${JSON.stringify(anchorKind)} === "test-body") {
      if (this.pendingStuckCase) {
        if (!existsSync(${JSON.stringify(startedMarker)})) return;
        this.anchorStuckTest(this.pendingStuckCase);
      }
      // Match the real fixture: do not let the loading-file timer fire before
      // the test body has started.
      if (!this.anchored) return;
    }
    const wasStopped = this.stopped;
    super.check();
    if (!wasStopped && this.stopped) emit("stalled-fired");
  }
}
`);
    const configFile = path.join(directory, "vitest.config.mjs");
    writeFileSync(configFile, `export default ${JSON.stringify({ test: { include: ["*.test.mjs"],
      reporters: ["default", [fixtureReporter, { limitMs: 1500, graceMs: 5000, root: directory }]] } })};`);
    const result = await waitForVitest([path.join(root, "node_modules/vitest/vitest.mjs"), "run",
      "--config", configFile, "--root", directory], {
      cwd: directory,
      env: { ...process.env, GITHUB_ACTIONS: "", PAPERCLIP_VITEST_FILE_STALL_MS: "", PAPERCLIP_WATCHDOG_TEST_STARTED: startedMarker },
    });
    const output = result.output;
    assert.equal(result.signal, null, `Vitest was still running after 60 s without progress:\n${output}`);
    assert.notEqual(result.status, 0, output);
    const anchor = result.events.find(event => event.event === "stall-anchor");
    const fired = result.events.find(event => event.event === "stalled-fired");
    assert.ok(anchor, `no stall-anchor event was recorded:\n${output}`);
    assert.ok(fired, `the reporter did not fire:\n${output}`);
    assert.ok(fired.at - anchor.at < 30_000, `reporter took ${fired.at - anchor.at} ms to fire:\n${output}`);
    assert.ok(result.endedAt - anchor.at < 30_000, `took ${result.endedAt - anchor.at} ms from the stall to exit:\n${output}`);
    assert.match(output, /::error file=stuck\.test\.mjs,title=Test file stopped making progress::stuck\.test\.mjs made no progress/);
    assert.ok(steps.some(step => output.includes(`while in: ${step}.`)), output);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
