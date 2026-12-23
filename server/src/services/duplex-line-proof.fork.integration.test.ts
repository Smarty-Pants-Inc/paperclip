import { spawn } from "node:child_process";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, expect, it } from "vitest";

// The proof script as an operator starts it, with a sandbox provider that runs its
// commands on this machine. A sandbox of it is a folder in `root`, so what the script
// leaves behind is read from the disk and not from its own words.
const HANG_GUARD_MS = 120_000;
let root: string;
beforeEach(async () => { root = await mkdtemp(path.join(os.tmpdir(), "line-proof-test-")); });
afterEach(async () => { await rm(root, { recursive: true, force: true }); });

async function prove(config: object = {}, env: Record<string, string> = {}) {
  const child = spawn(process.execPath, ["--import", import.meta.resolve("tsx"), "scripts/duplex-line-proof.ts"], {
    cwd: path.join(import.meta.dirname, "../.."), stdio: ["ignore", "pipe", "inherit"],
    env: { ...process.env, COUNT: "40", BOXES: "2", REMOVE_TRIES: "2", BOX_CWD: path.join(root, "workspace"), PROVIDER_CONFIG: JSON.stringify({ root, ...config }), ...env },
  });
  let output = "";
  child.stdout.on("data", (chunk) => { output += chunk; });
  const exitCode = await new Promise((resolve) => child.on("close", resolve));
  const left = (await readdir(root)).filter((name) => name.startsWith("box-"));
  return { exitCode, verdict: /^(?:PASS|FAIL).*$/m.exec(output)?.[0] ?? output, left };
}

it("passes when the held line outlives the others and every sandbox is gone", async () => {
  expect(await prove()).toEqual({ exitCode: 0, verdict: "PASS", left: [] });
}, HANG_GUARD_MS);

it.each([
  ["refuses every removal", { refuseRemoval: true }],
  ["answers a removal but keeps the sandbox", { keepAfterRemoval: true }],
])("fails and names every sandbox when the provider %s", async (_name, config) => {
  const { exitCode, verdict, left } = await prove(config);
  expect(left).toHaveLength(2);
  expect(exitCode).toBe(1);
  expect(verdict).toMatch(/^FAIL: /);
  for (const sandbox of left) expect(verdict).toContain(`SANDBOX LEFT, remove it by hand: ${sandbox}`);
}, HANG_GUARD_MS);

it("fails when the worker dies, and still removes every sandbox", async () => {
  const { exitCode, verdict, left } = await prove({}, { WORKER_ENV: JSON.stringify({ DIE_AT_LINE: "20" }), REMOVE_TRIES: "30" });
  expect(exitCode).toBe(1);
  expect(verdict).toContain("the worker was replaced");
  expect(left).toEqual([]);
}, HANG_GUARD_MS);
