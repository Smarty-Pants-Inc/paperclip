// Fork-only guards. Upstream's sandbox-callback-bridge.test.ts stays byte for byte.
//
// Guards: a bridge ends with the start that began it. One that stays behind keeps its port until somebody ends it by hand.
// The real bridge program and the real shell commands run here. The provider is missing: `around` decides what becomes of
// a command and of its answer.
import { execFile, execFileSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";

import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { createSandboxCallbackBridgeAsset, startSandboxCallbackBridgeServer } from "./sandbox-callback-bridge.js";

type Execute = CommandManagedRuntimeRunner["execute"];
type Around = (script: string, run: () => ReturnType<Execute>) => ReturnType<Execute>;
const TOKEN = "the-secret-word";
const isLaunch = (script: string) => script.includes("nohup"), isWait = (script: string) => script.includes("Timed out waiting for bridge readiness");
const isEnd = (script: string) => script.includes('kill "$pid"');

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  vi.restoreAllMocks();
});

async function computer() {
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-end-"));
  /** The bridges that run in this computer. */
  const bridges = () => execFileSync("ps", ["-A", "-ww", "-o", "pid=,args="], { encoding: "utf8" }).split("\n")
    .map((line) => /^\s*(\d+)\s+(\S+)\s+(\S+)$/.exec(line.trimEnd()))
    .filter((found) => found?.[3]!.startsWith(root) && found[3]!.endsWith("paperclip-bridge-server.mjs")).map((found) => Number(found![1]));
  cleanups.push(async () => {
    for (const pid of bridges()) process.kill(pid, "SIGKILL");
    await rm(root, { recursive: true, force: true });
  });
  const bridgeAsset = await createSandboxCallbackBridgeAsset();
  cleanups.push(bridgeAsset.cleanup);
  const start = (around: Around = (_script, run) => run()) => startSandboxCallbackBridgeServer({ remoteCwd: root, bridgeAsset, bridgeToken: TOKEN,
    assetRemoteDir: path.join(root, "server"), queueDir: path.join(root, "queue"),
    runner: { execute: (input) => around(input.args?.at(-1) ?? "", () => new Promise((resolve) => {
      const child = execFile(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs, env: { ...process.env, ...input.env } },
        (error, stdout, stderr) => resolve({ exitCode: error ? (typeof error.code === "number" ? error.code : null) : 0,
          signal: null, timedOut: error?.killed === true, stdout, stderr, pid: null, startedAt: "" }));
      child.stdin!.on("error", () => undefined);
      child.stdin!.end(input.stdin ?? "");
    })) } });
  return { start, bridges };
}
const lost = () => Promise.reject(new Error("the answer was lost"));

it.each([
  ["the answer to its launch is lost", isLaunch],
  ["the answer that it's ready is lost", isWait],
])("leaves no bridge behind when a start falls: %s", async (_when, which) => {
  const { start, bridges } = await computer();
  let began: number[] = [];
  await expect(start(async (script, run) => {
    const answer = await run();
    if (which(script)) { began = bridges(); return lost(); }
    return answer;
  })).rejects.toThrow("the answer was lost");
  expect(began, "it was begun").toHaveLength(1);
  await expect.poll(bridges, { timeout: 5_000 }).toEqual([]);
}, 30_000);

it("begins no bridge when the computer carries out the launch only after the start has fallen", async () => {
  const { start, bridges } = await computer();
  let carryOut!: () => ReturnType<Execute>;
  await expect(start((script, run) => {
    if (!isLaunch(script)) return run();
    carryOut = run;
    return lost();
  })).rejects.toThrow("the answer was lost");
  await carryOut();
  expect(bridges()).toEqual([]);
}, 30_000);

it.each(["once", "twice"])("tells of an end that fails %s, and tries it once more", async (times) => {
  const { start, bridges } = await computer();
  const told = vi.spyOn(console, "warn").mockImplementation(() => undefined);
  let ends = 0;
  const bridge = await start((script, run) => isEnd(script) && ++ends <= (times === "once" ? 1 : 2) ? lost() : run());
  expect(bridges()).toHaveLength(1);
  if (times === "once") await bridge.stop();
  else await expect(bridge.stop()).rejects.toThrow("the answer was lost");
  expect(ends).toBe(2);
  expect(told).toHaveBeenCalledTimes(times === "once" ? 1 : 2);
  expect(JSON.stringify(told.mock.calls)).not.toContain(TOKEN);
  if (times === "once") expect(bridges()).toEqual([]);
}, 30_000);

it("a start that falls, and one that ends, leave the bridge of another session alone, also in the same folder", async () => {
  const { start, bridges } = await computer();
  const first = await start(), other = await start();
  await expect(start(async (script, run) => { const answer = await run(); return isWait(script) ? lost() : answer; })).rejects.toThrow("lost");
  await first.stop();
  expect(bridges()).toHaveLength(1);
  expect((await fetch(other.baseUrl)).status, "it answers: no token, no entry").toBe(401);
  await other.stop();
  expect(bridges()).toEqual([]);
}, 30_000);
