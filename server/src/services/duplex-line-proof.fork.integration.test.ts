import { spawn } from "node:child_process";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, expect, it } from "vitest";

// The proof script as an operator starts it, with a sandbox provider that runs its
// commands on this machine. A sandbox of it is a folder in `root`, so what the script
// leaves behind is read from the disk and not from its own words.
const HANG_GUARD_MS = 120_000;
const SECRET = "a-credential-in-a-provider-error";
let root: string;
beforeEach(async () => { root = await mkdtemp(path.join(os.tmpdir(), "line-proof-test-")); });
afterEach(async () => { await rm(root, { recursive: true, force: true }); });

type Stop = { signal: NodeJS.Signals; to: "script" | "group"; at: string };

/** Run the script to its end. `stop` sends it a signal as soon as it has printed `stop.at`. */
async function prove(config: object = {}, env: Record<string, string> = {}, stop?: Stop) {
  const child = spawn(process.execPath, ["--import", import.meta.resolve("tsx"), "scripts/duplex-line-proof.ts"], {
    cwd: path.join(import.meta.dirname, "../.."), stdio: ["ignore", "pipe", "pipe"], detached: true,
    // Nothing else of this process's environment: a provider or its key set there must not reach a test.
    env: { PATH: process.env.PATH, HOME: root, TMPDIR: root, COUNT: "40", BOXES: "2", REMOVE_TRIES: "2", BOX_CWD: path.join(root, "workspace"), PROVIDER_CONFIG: JSON.stringify({ root, secret: SECRET, ...config }), ...env },
  });
  let output = "", errors = "";
  child.stdout.on("data", (chunk) => {
    const before = output;
    output += chunk;
    // A terminal sends Ctrl-C to the whole group, so the provider's worker gets it as well.
    if (stop && !before.includes(stop.at) && output.includes(stop.at)) process.kill(stop.to === "group" ? -child.pid! : child.pid!, stop.signal);
  });
  child.stderr.on("data", (chunk) => { errors += chunk; });
  const exitCode = await new Promise((resolve) => child.on("close", resolve));
  const left = (await readdir(root)).filter((name) => name.startsWith("box-"));
  return { exitCode, verdict: /^(?:PASS|FAIL).*$/m.exec(output)?.[0] ?? output, left, printed: output + errors };
}

it("passes when the held line outlives the others and every sandbox is gone", async () => {
  expect(await prove()).toMatchObject({ exitCode: 0, verdict: "PASS", left: [] });
}, HANG_GUARD_MS);

it.each([
  ["refuses every removal", "refuse-removal", 2],
  ["answers a removal but keeps the sandbox", "keep", 2],
  ["answers for the first sandbox when asked for another", "mix-up", 1],
])("fails and names every sandbox left when the provider %s", async (_name, fault, count) => {
  const { exitCode, verdict, left, printed } = await prove({ fault });
  expect(left).toHaveLength(count);
  expect(exitCode).toBe(1);
  expect(verdict).toMatch(/^FAIL: /);
  for (const sandbox of left) expect(verdict).toContain(`SANDBOX LEFT, remove it by hand: ${sandbox}`);
  expect(printed).not.toContain(SECRET);
}, HANG_GUARD_MS);

it("fails when a creation loses its answer, and still removes the sandbox it made", async () => {
  const { exitCode, verdict, left } = await prove({ fault: "lose-answer" });
  expect(exitCode).toBe(1);
  expect(verdict).toMatch(/^FAIL: /);
  expect(left).toEqual([]);
}, HANG_GUARD_MS);

it.each([
  ["nobody can find its sandbox", "hide"],
  ["the look for its sandbox answers with another one", "find-first"],
])("fails and names the creation when %s", async (_name, fault) => {
  const { exitCode, verdict, left } = await prove({ fault });
  expect(exitCode).toBe(1);
  expect(left).toHaveLength(1);
  expect(verdict).toContain(`SANDBOX MAY BE LEFT, look for creation ${left[0]!.replace("box-", "")} at the provider`);
}, HANG_GUARD_MS);

it("fails when the worker dies, and still removes every sandbox", async () => {
  const { exitCode, verdict, left } = await prove({}, { WORKER_ENV: JSON.stringify({ DIE_AT_LINE: "20" }), REMOVE_TRIES: "30" });
  expect(exitCode).toBe(1);
  expect(verdict).toContain("the worker was replaced");
  expect(left).toEqual([]);
}, HANG_GUARD_MS);

it.each<[string, Record<string, string>, string]>([
  ["the provider's settings are not valid JSON", { PROVIDER_CONFIG: `{"apiKey":"${SECRET}"` }, "PROVIDER_CONFIG is not valid JSON"],
  ["the worker's settings are not valid JSON", { WORKER_ENV: `{"KEY":"${SECRET}"` }, "WORKER_ENV is not valid JSON"],
  ["the worker dies at its start", { WORKER_ENV: JSON.stringify({ DIE_AT_START: SECRET }) }, "the proof stopped"],
])("fails without repeating what it was given when %s", async (_name, env, reason) => {
  const { exitCode, verdict, printed } = await prove({}, env);
  expect(exitCode).toBe(1);
  expect(verdict).toMatch(/^FAIL: /);
  expect(verdict).toContain(reason);
  expect(printed).not.toContain(SECRET);
}, HANG_GUARD_MS);

it.each<[string, Stop]>([
  ["Ctrl-C while lines close", { signal: "SIGINT", to: "group", at: "500 closes" }],
  ["SIGTERM while lines close", { signal: "SIGTERM", to: "script", at: "500 closes" }],
  ["SIGHUP while lines close", { signal: "SIGHUP", to: "group", at: "500 closes" }],
  ["SIGTERM while sandboxes are made", { signal: "SIGTERM", to: "script", at: "is made" }],
])("fails and still removes every sandbox on %s", async (_name, stop) => {
  const { exitCode, verdict, left } = await prove({}, { COUNT: "4200", REMOVE_TRIES: "30" }, stop);
  expect(exitCode).toBe(1);
  expect(verdict).toContain(`stopped by ${stop.signal}`);
  expect(left).toEqual([]);
}, HANG_GUARD_MS);
