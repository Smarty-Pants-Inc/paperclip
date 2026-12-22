import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { expect, it, vi } from "vitest";
import { createNativeGitHubAccess } from "./native-github-access.js";

// A real gateway and host, with the sandbox commands executed in a temporary
// directory. Run B asks just after an empty scan: the next scan is further
// away than the idle gateway's two-second grace, but well inside its normal SLA.
it.each([false, true])("serves the next GitHub run from the host (one failed marker removal: %s)", async (failOnce) => {
  vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_POLL_INTERVAL_MS", "3500");
  vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS", "3500");
  const directory = await mkdtemp(join(tmpdir(), "paperclip-fork-github-bridge-resume-"));
  const scope = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID() };
  const runB = randomUUID();
  const hostRuns: string[] = [];
  let scans = 0;
  let queue = "";
  let commandCount = 0;
  let resuming = false;
  let attempts = 0;
  let writingMarker = false;
  let cleanupDuringWrite = false;
  const execute: CommandManagedRuntimeRunner["execute"] = async (command) => {
    commandCount++;
    const script = command.args?.[1] ?? "";
    if (resuming && script === `rm -rf '${queue}/inactive'`) {
      attempts++;
      if (failOnce && attempts === 1) throw new Error("fixture: sandbox command interrupted");
      if (failOnce) {
        // Let the gateway observe the old marker before the retry succeeds.
        await vi.waitFor(async () => {
          expect((await readdir(join(queue, "requests"))).some((name) => name.endsWith(".json"))).toBe(true);
        });
      }
    }
    const writesMarker = queue && script.includes(`response_path='${queue}/inactive'`);
    if (writesMarker) writingMarker = true;
    if (writingMarker && script.startsWith("rm -rf -- ")) cleanupDuringWrite = true;
    const startedAt = new Date().toISOString();
    const child = promisify(execFile)(command.command, command.args ?? [], {
      cwd: command.cwd ?? directory, env: { ...process.env, ...command.env },
      timeout: 15_000, maxBuffer: 4 * 1024 * 1024,
    });
    child.child.stdin?.on("error", () => undefined);
    child.child.stdin?.end(command.stdin ?? "");
    const result = await child.finally(() => { if (writesMarker) writingMarker = false; });
    if (queue && script.includes(`${queue}/requests'/*.json`)) scans++;
    return { ...result, startedAt, exitCode: 0, signal: null, timedOut: false, pid: null };
  };
  let broker: Awaited<ReturnType<typeof createNativeGitHubAccess>> | undefined;
  try {
    await promisify(execFile)("/usr/bin/git", ["init", "-q", directory]);
    broker = await createNativeGitHubAccess({
      scope, cwd: directory, env: { PATH: process.env.PATH },
      target: { kind: "remote", transport: "sandbox", providerKey: "fake-boat", remoteCwd: directory,
        runner: { execute }, streamRunLogs: false },
      resolveCredentials: async ({ runId }) => { hostRuns.push(runId); return { status: "unavailable", runId }; },
    });
    expect(broker.ready).toBe(true);
    const { env } = broker;
    queue = join(env.PAPERCLIP_GITHUB_LAUNCHER_DIR, "paperclip-bridge", "queue");
    const request = () => fetch(`${env.PAPERCLIP_GITHUB_BROKER_URL}/runtime-tools/github/credentials`, {
      method: "POST", body: "{}", headers: {
        authorization: `Bearer ${env.PAPERCLIP_GITHUB_BRIDGE_TOKEN}`, "content-type": "application/json",
      },
    });
    const marker = join(queue, "inactive");
    const releaseA = broker.activate({ ...scope, runId: randomUUID() });
    await vi.waitFor(() => expect(scans > 0 && !existsSync(marker)).toBe(true));
    releaseA();
    await vi.waitFor(() => expect(existsSync(marker)).toBe(true));
    const pausedAt = commandCount;
    const idle = await request();
    expect(idle.status).toBe(403);
    expect(await idle.json()).toEqual({ error: "No active GitHub run" });
    expect(commandCount).toBe(pausedAt);
    expect(hostRuns).toEqual([]);

    resuming = true;
    const beforeResume = scans;
    const releaseB = broker.activate({ ...scope, runId: runB });
    await vi.waitFor(() => expect(scans > beforeResume && attempts > 0).toBe(true));
    const active = await request();
    expect(active.status).toBe(200);
    expect(await active.json()).toEqual({ status: "unavailable", runId: runB });
    expect(hostRuns).toEqual([runB]);
    expect(attempts).toBe(failOnce ? 2 : 1);
    expect(existsSync(marker)).toBe(false);
    // Immediate teardown must not let a late marker recreate the launcher root.
    releaseB();
    await broker.stop();
    expect(cleanupDuringWrite).toBe(false);
    expect(existsSync(env.PAPERCLIP_GITHUB_LAUNCHER_DIR)).toBe(false);
  } finally {
    await broker?.stop();
    vi.unstubAllEnvs();
    await rm(directory, { recursive: true, force: true });
  }
}, 45_000);

// A command that an ended run left behind asks while no run is active. The next run starts before the gateway's grace is over.
// That run can belong to another person, so the old command must get the refusal it would have had, never the new run's answer.
it.each([0, 1_000])("denies what was asked while idle, although the next run starts %i ms later", async (waitMs) => {
  const directory = await mkdtemp(join(tmpdir(), "paperclip-fork-github-bridge-handoff-"));
  const scope = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID() };
  const runB = randomUUID(), hostRuns: string[] = [];
  const execute: CommandManagedRuntimeRunner["execute"] = async (command) => {
    const startedAt = new Date().toISOString();
    const child = promisify(execFile)(command.command, command.args ?? [], {
      cwd: command.cwd ?? directory, env: { ...process.env, ...command.env }, timeout: 15_000, maxBuffer: 4 * 1024 * 1024,
    });
    child.child.stdin?.on("error", () => undefined);
    child.child.stdin?.end(command.stdin ?? "");
    return { ...await child, startedAt, exitCode: 0, signal: null, timedOut: false, pid: null };
  };
  let broker: Awaited<ReturnType<typeof createNativeGitHubAccess>> | undefined;
  try {
    await promisify(execFile)("/usr/bin/git", ["init", "-q", directory]);
    broker = await createNativeGitHubAccess({
      scope, cwd: directory, env: { PATH: process.env.PATH },
      target: { kind: "remote", transport: "sandbox", providerKey: "fake-boat", remoteCwd: directory,
        runner: { execute }, streamRunLogs: false },
      resolveCredentials: async ({ runId }) => { hostRuns.push(runId); return { status: "unavailable", runId }; },
    });
    const { env } = broker;
    const queue = join(env.PAPERCLIP_GITHUB_LAUNCHER_DIR, "paperclip-bridge", "queue"), marker = join(queue, "inactive");
    const request = async () => {
      const response = await fetch(`${env.PAPERCLIP_GITHUB_BROKER_URL}/runtime-tools/github/credentials`, { method: "POST", body: "{}",
        headers: { authorization: `Bearer ${env.PAPERCLIP_GITHUB_BRIDGE_TOKEN}`, "content-type": "application/json" } });
      return [response.status, await response.json()];
    };
    broker.activate({ ...scope, runId: randomUUID() })();
    await vi.waitFor(() => expect(existsSync(marker)).toBe(true));
    const old = request();
    await vi.waitFor(async () => expect((await readdir(join(queue, "requests"))).filter((name) => name.endsWith(".json"))).toHaveLength(1));
    await new Promise((resolve) => setTimeout(resolve, waitMs));
    const releaseB = broker.activate({ ...scope, runId: runB });
    expect(await old).toEqual([403, { error: "No active GitHub run" }]);
    expect(hostRuns, "the host never saw it").toEqual([]);
    expect(await request()).toEqual([200, { status: "unavailable", runId: runB }]);
    expect(hostRuns).toEqual([runB]);
    releaseB();
  } finally {
    await broker?.stop();
    await rm(directory, { recursive: true, force: true });
  }
}, 45_000);

/** A warm session between two runs, on a box whose bridge commands can be made slow or left hanging. */
async function idleSession() {
  const directory = await mkdtemp(join(tmpdir(), "paperclip-fork-github-bridge-boundary-"));
  const scope = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID() };
  const hostRuns: string[] = [];
  const box = { slowMs: 0, hang: (_script: string) => false };
  let free = () => {};
  const freed = new Promise<void>((resolve) => { free = resolve; });
  const execute: CommandManagedRuntimeRunner["execute"] = async (command) => {
    const startedAt = new Date().toISOString();
    if (box.hang(command.args?.[1] ?? "")) await freed;
    else if (box.slowMs) await new Promise((resolve) => setTimeout(resolve, box.slowMs));
    const child = promisify(execFile)(command.command, command.args ?? [], {
      cwd: command.cwd ?? directory, env: { ...process.env, ...command.env }, timeout: 15_000, maxBuffer: 4 * 1024 * 1024,
    });
    child.child.stdin?.on("error", () => undefined);
    child.child.stdin?.end(command.stdin ?? "");
    return { ...await child, startedAt, exitCode: 0, signal: null, timedOut: false, pid: null };
  };
  await promisify(execFile)("/usr/bin/git", ["init", "-q", directory]);
  const broker = await createNativeGitHubAccess({
    scope, cwd: directory, env: { PATH: process.env.PATH },
    target: { kind: "remote", transport: "sandbox", providerKey: "fake-boat", remoteCwd: directory, runner: { execute }, streamRunLogs: false },
    resolveCredentials: async ({ runId }) => { hostRuns.push(runId); return { status: "unavailable", runId }; },
  });
  const queue = join(broker.env.PAPERCLIP_GITHUB_LAUNCHER_DIR, "paperclip-bridge", "queue"), marker = join(queue, "inactive");
  const request = async () => {
    const response = await fetch(`${broker.env.PAPERCLIP_GITHUB_BROKER_URL}/runtime-tools/github/credentials`, { method: "POST", body: "{}",
      headers: { authorization: `Bearer ${broker.env.PAPERCLIP_GITHUB_BRIDGE_TOKEN}`, "content-type": "application/json" } });
    return [response.status, await response.json()];
  };
  const queued = async () => (await readdir(join(queue, "requests"))).filter((name) => name.endsWith(".json")).length;
  return { broker, scope, box, hostRuns, marker, request, queued,
    end: async () => { free(); await broker.stop(); await rm(directory, { recursive: true, force: true }); } };
}

// The turn of the next run waits for `runBoundary()`: only then can its first command ask.
it.each([0, 50, 3_000])("answers the first request of the next run, on a box whose commands take %i ms", async (slowMs) => {
  const f = await idleSession(), runB = randomUUID();
  try {
    f.broker.activate({ ...f.scope, runId: randomUUID() })();
    await vi.waitFor(() => expect(existsSync(f.marker)).toBe(true));
    const old = f.request();
    await vi.waitFor(async () => expect(await f.queued()).toBe(1));
    f.box.slowMs = slowMs;
    const release = f.broker.activate({ ...f.scope, runId: runB });
    await f.broker.runBoundary?.();
    const first = f.request();
    expect(await first).toEqual([200, { status: "unavailable", runId: runB }]);
    expect(await old, "what stood in the queue before").toEqual([403, { error: "No active GitHub run" }]);
    expect(f.hostRuns).toEqual([runB]);
    f.box.slowMs = 0;
    release();
  } finally { await f.end(); }
}, 45_000);

it("a box that answers nothing holds the next run's turn for some seconds only", async () => {
  const f = await idleSession();
  try {
    expect(await Promise.race([Promise.resolve(f.broker.runBoundary?.()).then(() => "at once"), new Promise((resolve) => setTimeout(resolve, 500, "waits"))]),
      "nothing to wait for while the bridge polls").toBe("at once");
    f.broker.activate({ ...f.scope, runId: randomUUID() })();
    await vi.waitFor(() => expect(existsSync(f.marker)).toBe(true));
    f.box.hang = () => true;
    const release = f.broker.activate({ ...f.scope, runId: randomUUID() }), since = performance.now();
    await f.broker.runBoundary!();
    expect(performance.now() - since).toBeGreaterThan(1_000);
    expect(performance.now() - since).toBeLessThan(10_000);
    release();
  } finally { await f.end(); }
}, 45_000);

it("the end of a session does not wait for a marker that the box never finishes writing", async () => {
  const f = await idleSession();
  try {
    let writing = false;
    const release = f.broker.activate({ ...f.scope, runId: randomUUID() });
    f.box.hang = (script) => script.includes(`response_path='${f.marker}'`) && (writing = true);
    release();
    await vi.waitFor(() => expect(writing).toBe(true));
    const since = performance.now();
    await f.broker.stop();
    expect(performance.now() - since).toBeLessThan(6_000);
  } finally { await f.end(); }
}, 45_000);
