// Fork: a session's GitHub bridge can be paused when a run ends and taken up again by the next one. Real bridge, real
// server in the "sandbox", real commands; the sandbox is a directory of this machine.
import { execFile } from "node:child_process";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { createNativeGitHubAccess } from "./native-github-access.js";

const scope = { companyId: "company-a", agentId: "agent-a", issueId: "task-a" };
const LOOK_MS = 100;
const cleanups: (() => Promise<unknown>)[] = [];
beforeEach(() => { vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_POLL_INTERVAL_MS", String(LOOK_MS)); });
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  vi.unstubAllEnvs();
});

async function session(options: { deferTransportCheck?: boolean; runs?: (command: string) => Promise<void> } = {}) {
  const root = await mkdtemp(path.join(tmpdir(), "native-github-pause-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  const commands: number[] = [], lines: string[] = [], askedFor: string[] = [];
  const execute: CommandManagedRuntimeRunner["execute"] = async input => {
    commands.push(Date.now());
    lines.push([input.command, ...input.args ?? []].join(" "));
    await options.runs?.(input.command);
    const startedAt = new Date().toISOString();
    const child = promisify(execFile)(input.command, input.args ?? [], { cwd: input.cwd ?? root, env: { ...process.env, ...input.env }, timeout: 15_000 });
    child.child.stdin?.on("error", () => undefined);
    child.child.stdin?.end(input.stdin ?? "");
    return { ...await child, exitCode: 0, signal: null, timedOut: false, pid: null, startedAt };
  };
  const access = await createNativeGitHubAccess({ scope, cwd: root, env: { PATH: process.env.PATH }, deferTransportCheck: options.deferTransportCheck,
    target: { kind: "remote", transport: "sandbox", providerKey: "test", remoteCwd: root, runner: { execute }, streamRunLogs: false },
    resolveCredentials: async ({ runId }) => { askedFor.push(runId); return { status: "available", env: { GH_TOKEN: `token-of-${runId}` } }; } });
  cleanups.push(() => access.stop());
  const ask = async () => {
    const response = await fetch(`${access.env.PAPERCLIP_GITHUB_BROKER_URL}/runtime-tools/github/credentials`, { method: "POST", body: "{}",
      headers: { authorization: `Bearer ${access.env.PAPERCLIP_GITHUB_BRIDGE_TOKEN}`, "content-type": "application/json" } });
    return { status: response.status, body: JSON.stringify(await response.json()) };
  };
  return { access, ask, commands, lines, askedFor, activate: (runId: string) => access.activate({ ...scope, runId }),
    /** Requests that lie in the sandbox and wait for the host. */
    waiting: async () => (await readdir(root, { recursive: true })).filter(name => name.includes("/queue/requests/") && name.endsWith(".json")).length,
    silent: () => vi.waitFor(() => expect(Date.now() - commands.at(-1)!).toBeGreaterThan(20 * LOOK_MS), { timeout: 15_000, interval: LOOK_MS }) };
}

it("asks the sandbox nothing while paused, and refuses what lay there before the next run", async () => {
  const s = await session();
  const release = s.activate("stopped");
  expect(await s.ask()).toMatchObject({ status: 200, body: expect.stringContaining("token-of-stopped") });
  s.access.pause();
  await s.silent();
  const left = s.ask();
  await vi.waitFor(async () => expect(await s.waiting()).toBe(1));
  release();
  s.activate("next");
  await s.access.queueCleared;
  expect(await left).toMatchObject({ status: 403, body: expect.not.stringContaining("token-of") });
  expect(s.askedFor).toEqual(["stopped"]);
  expect(await s.ask()).toMatchObject({ status: 200, body: expect.stringContaining("token-of-next") });
  expect(s.askedFor).toEqual(["stopped", "next"]);
}, 60_000);

it("serves a request of a session's first run, and of the next one when there was no pause", async () => {
  const s = await session();
  const release = s.activate("first");
  await s.access.queueCleared;
  expect(await s.ask()).toMatchObject({ status: 200, body: expect.stringContaining("token-of-first") });
  release();
  s.activate("second");
  expect(await s.ask()).toMatchObject({ status: 200, body: expect.stringContaining("token-of-second") });
}, 60_000);

it("answers the same run's waiting request when the run goes on", async () => {
  const s = await session();
  s.activate("same");
  s.access.pause();
  await s.silent();
  const asked = s.ask();
  await vi.waitFor(async () => expect(await s.waiting()).toBe(1));
  void s.access.resume();
  expect(await asked).toMatchObject({ status: 200, body: expect.stringContaining("token-of-same") });
}, 60_000);

it("ends without another look at the queue when it was paused", async () => {
  const s = await session();
  s.activate("stopped");
  expect((await s.ask()).status).toBe(200);
  s.access.pause();
  await s.silent();
  const sent = s.lines.length;
  await s.access.stop();
  const after = s.lines.slice(sent);
  expect(after.some(line => line.includes("kill")), "its server in the sandbox is ended").toBe(true);
  expect(after.filter(line => line.includes("queue/requests"))).toEqual([]);
}, 60_000);

it("sends no command at all once another controller has the run, and a later stop adds none", async () => {
  const s = await session();
  s.activate("lost");
  expect((await s.ask()).status).toBe(200);
  const before = s.commands.length;
  await s.access.abandon();
  // A look that was under way when the run was lost has been sent; nothing follows it.
  expect(s.commands.length).toBeLessThanOrEqual(before + 1);
  const sent = s.commands.length;
  await s.access.stop();
  await s.silent();
  expect(s.commands).toHaveLength(sent);
}, 60_000);

it("does not repeat a failed first check while paused, and has a working bridge after it", async () => {
  let refuse = true;
  const s = await session({ deferTransportCheck: true, runs: async command => {
    if (command === "node" && refuse) throw new Error("the provider refused the command");
  } });
  const release = s.activate("cancelled");
  s.access.pause();
  // The first repeat of a failed check comes after five seconds.
  await vi.waitFor(() => expect(Date.now() - s.commands.at(-1)!).toBeGreaterThan(7_000), { timeout: 20_000, interval: LOOK_MS });
  release();
  refuse = false;
  s.activate("next");
  await vi.waitFor(async () => expect(await s.ask()).toMatchObject({ status: 200, body: expect.stringContaining("token-of-next") }),
    { timeout: 30_000, interval: 500 });
}, 90_000);
