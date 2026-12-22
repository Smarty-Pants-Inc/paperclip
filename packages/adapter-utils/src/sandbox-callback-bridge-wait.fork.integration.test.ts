// Fork-only guards (Smarty-Pants-Inc/paperclip). Upstream's
// sandbox-callback-bridge.test.ts stays byte for byte; keep fork guards here.
//
// Guards: an idle file bridge lets its listing wait inside the sandbox
// (`waitForJsonFiles`) instead of asking for the queue every `idleMaxMs`.
//
// The timing cases drive the real worker and the real command-managed queue
// client against a virtual sandbox on fake timers, so they count the commands a
// provider would see. The script cases run the real command in real shells.
import { execFile, spawnSync } from "node:child_process";
import { chmod, mkdir, mkdtemp, rename, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { startAdapterExecutionTargetPaperclipBridge } from "./execution-target.js";
import * as callbackBridge from "./sandbox-callback-bridge.js";
import {
  createCommandManagedSandboxCallbackBridgeQueueClient,
  sandboxCallbackBridgeDirectories,
  startSandboxCallbackBridgeWorker,
  type SandboxCallbackBridgeQueueClient,
} from "./sandbox-callback-bridge.js";
import type { RunProcessResult } from "./server-utils.js";

const QUEUE_DIR = "/virtual-bridge/wait";
const DIRS = sandboxCallbackBridgeDirectories(QUEUE_DIR);
// One command's way to the box and back. With it, a 2 s idle poll is the
// 2.08 s cadence measured on a real server.
const ROUND_TRIP_MS = 80;

function result(stdout = "", exitCode: number | null = 0, stderr = ""): RunProcessResult {
  return { exitCode, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt: new Date().toISOString() };
}

function requestJson(id: string): string {
  return `${JSON.stringify({ id, method: "GET", path: "/api/agents/me", query: "", headers: {}, body: "",
    createdAt: new Date().toISOString() })}\n`;
}

type QueueCommand = { kind: "list" | "wait"; at: number; endedAt: number | null };

/** A sandbox that holds the queue files in memory and answers the queue client's commands. */
function virtualSandbox() {
  const files = new Map<string, string>();
  const commands: QueueCommand[] = [];
  const control = {
    /** Replaces the outcome of the next wait command. */
    nextWait: null as null | ((names: () => string[]) => Promise<RunProcessResult>),
    failResponseWrites: false,
  };
  const later = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
  const names = () => [...files.keys()]
    .filter((file) => file.startsWith(`${DIRS.requestsDir}/`) && file.endsWith(".json"))
    .map((file) => path.posix.basename(file));
  const listing = () => result(names().map((name) => `${name}\n`).join(""));
  const firstPath = (script: string) => script.match(/'(\/virtual-bridge\/[^']+)'/)?.[1] ?? "";
  const runner: CommandManagedRuntimeRunner = {
    execute: async (input) => {
      const script = input.args?.at(-1) ?? "";
      const ticks = Number(script.match(/-lt (\d+)/)?.[1] ?? 0);
      const isWait = script.includes("sleep 0.2") && ticks > 0;
      if (!isWait && !script.includes("basename")) {
        await later(ROUND_TRIP_MS);
        if (script.includes("cat > \"$temp_path\"")) {
          if (control.failResponseWrites) return result("", 1, "write refused");
          const responsePath = script.match(/^response_path='([^']+)'$/m)?.[1] ?? "";
          files.set(responsePath, input.stdin ?? "");
          return result("{\"wrote\":true}\n");
        }
        const file = firstPath(script);
        if (script.startsWith("wc -c")) return result(`${Buffer.byteLength(files.get(file) ?? "")}\n`);
        if (script.includes("| base64")) return result(Buffer.from(files.get(file) ?? "").toString("base64"));
        if (script.startsWith("rm -rf")) files.delete(file);
        return result();
      }
      const command: QueueCommand = { kind: isWait ? "wait" : "list", at: Date.now(), endedAt: null };
      commands.push(command);
      try {
        const override = isWait ? control.nextWait : null;
        if (override) {
          control.nextWait = null;
          return await override(names);
        }
        await later(ROUND_TRIP_MS / 2);
        for (let tick = 0; isWait && tick < ticks && names().length === 0; tick += 1) await later(200);
        const seen = listing();
        await later(ROUND_TRIP_MS / 2);
        return seen;
      } finally {
        command.endedAt = Date.now();
      }
    },
  };
  return { files, commands, control, runner, listing, later };
}

async function startIdleWorker(
  options: Partial<Parameters<typeof startSandboxCallbackBridgeWorker>[0]> & {
    adaptClient?: (client: SandboxCallbackBridgeQueueClient) => SandboxCallbackBridgeQueueClient;
  } = {},
) {
  const { adaptClient, ...workerOptions } = options;
  const sandbox = virtualSandbox();
  const base = createCommandManagedSandboxCallbackBridgeQueueClient({ runner: sandbox.runner, remoteCwd: "/", shellCommand: "sh" });
  const pickedUp = new Map<string, number>();
  const failures: string[] = [];
  const starting = startSandboxCallbackBridgeWorker({
    client: adaptClient ? adaptClient(base) : base,
    queueDir: QUEUE_DIR,
    idleMaxMs: 2000,
    authorizeRequest: async () => null,
    handleRequest: async (request) => { pickedUp.set(request.id, Date.now()); return { status: 200, body: "OK" }; },
    runtimeSpan: async (name, run) => {
      try {
        return await run();
      } catch (error) {
        if (name === "sandbox.callbackBridge.workerFailed") failures.push((error as Error).message);
        throw error;
      }
    },
    ...workerOptions,
  });
  await vi.advanceTimersByTimeAsync(ROUND_TRIP_MS);
  const worker = await starting;
  const queue = (id: string) => sandbox.files.set(`${DIRS.requestsDir}/${id}.json`, requestJson(id));
  const answered = (id: string) => sandbox.files.has(`${DIRS.responsesDir}/${id}.json`);
  const since = (from: number) => sandbox.commands.filter((command) => command.at >= from);
  const openWaits = () => sandbox.commands.filter((command) => command.kind === "wait" && command.endedAt === null).length;
  /** Runs the clock until `done` or `limitMs`, in 10 ms steps. */
  const runUntil = async (done: () => boolean, limitMs: number) => {
    for (let spent = 0; spent < limitMs && !done(); spent += 10) await vi.advanceTimersByTimeAsync(10);
    return done();
  };
  /** Runs the clock to `offsetMs` after the next poll begins. */
  const afterNextPoll = async (offsetMs: number) => {
    const count = sandbox.commands.length;
    expect(await runUntil(() => sandbox.commands.length > count, 30_000)).toBe(true);
    await vi.advanceTimersByTimeAsync(sandbox.commands.at(-1)!.at + offsetMs - Date.now());
  };
  const stop = async () => {
    const stopping = worker.stop();
    await vi.advanceTimersByTimeAsync(40_000);
    await stopping;
  };
  return { ...sandbox, worker, pickedUp, failures, queue, answered, since, openWaits, runUntil, afterNextPoll, stop };
}

describe("idle file bridge: the listing waits in the sandbox", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
  });

  it("costs a quiet box about 7 commands a minute", async () => {
    const bridge = await startIdleWorker();
    try {
      await vi.advanceTimersByTimeAsync(10_000);
      const from = Date.now();
      await vi.advanceTimersByTimeAsync(600_000);
      const count = bridge.since(from).length / 10;
      process.stdout.write(`[measure] commands in a quiet minute, over 10 minutes: ${count}\n`);
      expect(count).toBeLessThanOrEqual(8);
      expect(count).toBeGreaterThanOrEqual(6);
      expect(bridge.failures).toEqual([]);
    } finally {
      await bridge.stop();
    }
  });

  it("sees a request that lands 0.3 s after a poll at once", async () => {
    const bridge = await startIdleWorker();
    try {
      await vi.advanceTimersByTimeAsync(10_000);
      await bridge.afterNextPoll(300);
      const landedAt = Date.now();
      bridge.queue("early");
      expect(await bridge.runUntil(() => bridge.pickedUp.has("early"), 5_000)).toBe(true);
      const pickupMs = bridge.pickedUp.get("early")! - landedAt;
      process.stdout.write(`[measure] pick-up of a request 0.3 s after a poll: ${pickupMs} ms\n`);
      // The look every 0.2 s, the way back, and the size and body reads.
      expect(pickupMs).toBeLessThanOrEqual(200 + 3 * ROUND_TRIP_MS + 10);
    } finally {
      await bridge.stop();
    }
  });

  it("measures 50 pick-ups spread over the poll cycle, with the wait on and off", async () => {
    for (const waitHoldMs of [0, undefined]) {
      const bridge = await startIdleWorker({ waitHoldMs });
      try {
        const times: number[] = [];
        for (let attempt = 0; attempt < 50; attempt += 1) {
          // Idle long enough to be back at the longest idle wait, then land at a
          // different point of the cycle each time.
          await vi.advanceTimersByTimeAsync(12_000 + attempt * 167);
          const landedAt = Date.now();
          bridge.queue(`try-${attempt}`);
          expect(await bridge.runUntil(() => bridge.pickedUp.has(`try-${attempt}`), 5_000)).toBe(true);
          times.push(bridge.pickedUp.get(`try-${attempt}`)! - landedAt);
        }
        times.sort((left, right) => left - right);
        process.stdout.write(`[measure] 50 pick-ups, wait ${waitHoldMs === 0 ? "off" : "on"}: `
          + `median ${times[25]} ms, p95 ${times[47]} ms, max ${times[49]} ms\n`);
        if (waitHoldMs === undefined) expect(times[49]).toBeLessThanOrEqual(200 + 4 * ROUND_TRIP_MS + 10);
      } finally {
        await bridge.stop();
      }
    }
  });

  it("polls exactly as before when it is off, when the client cannot wait, and without idle backoff", async () => {
    const pollTimes = async (options: Parameters<typeof startIdleWorker>[0]) => {
      const bridge = await startIdleWorker(options);
      const from = Date.now();
      await vi.advanceTimersByTimeAsync(20_000);
      const polls = bridge.commands.map((command) => ({ kind: command.kind, at: command.at - from }));
      await bridge.stop();
      return polls;
    };
    const withoutMethod = (client: SandboxCallbackBridgeQueueClient) => ({ ...client, waitForJsonFiles: undefined });
    const off = await pollTimes({ waitHoldMs: 0 });
    expect(off.every((poll) => poll.kind === "list")).toBe(true);
    // 100 ms doubling to 2 s, each after the listing's own round trip.
    expect(off.slice(1).map((poll, index) => poll.at - off[index]!.at).slice(0, 8))
      .toEqual([180, 280, 480, 880, 1680, 2080, 2080, 2080]);
    expect(await pollTimes({ adaptClient: withoutMethod })).toEqual(off);
    const noBackoff = await pollTimes({ idleMaxMs: undefined });
    expect(noBackoff.every((poll) => poll.kind === "list")).toBe(true);
  });

  it("stops inside its drain time while a wait is open, and serves a request queued just before", async () => {
    const bridge = await startIdleWorker();
    const unhandled: unknown[] = [];
    const onUnhandled = (error: unknown) => unhandled.push(error);
    process.on("unhandledRejection", onUnhandled);
    try {
      await vi.advanceTimersByTimeAsync(10_000);
      // This wait never sees a file and fails long after the stop.
      bridge.control.nextWait = async () => { await bridge.later(9_000); throw new Error("sandbox went away"); };
      expect(await bridge.runUntil(() => bridge.control.nextWait === null, 10_000)).toBe(true);
      await vi.advanceTimersByTimeAsync(500);
      bridge.queue("last");
      const stopAt = Date.now();
      let stoppedAt = 0;
      const stopping = bridge.worker.stop().then(() => { stoppedAt = Date.now(); });
      expect(await bridge.runUntil(() => stoppedAt > 0, 2_000)).toBe(true);
      await stopping;
      process.stdout.write(`[measure] stop with a wait open and one request queued: ${stoppedAt - stopAt} ms\n`);
      expect(bridge.openWaits()).toBe(1);
      expect(bridge.answered("last")).toBe(true);
      const commandsAtStop = bridge.commands.length;
      await vi.advanceTimersByTimeAsync(30_000);
      expect(bridge.commands).toHaveLength(commandsAtStop);
      expect(bridge.failures).toEqual([]);
      expect(unhandled).toEqual([]);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it.each(["failed", "cut", "hung"] as const)("counts a %s wait as one transient poll failure", async (how) => {
    const bridge = await startIdleWorker();
    try {
      await vi.advanceTimersByTimeAsync(10_000);
      bridge.control.nextWait = async () => {
        if (how === "hung") return await new Promise<RunProcessResult>(() => undefined);
        await bridge.later(3_000);
        if (how === "failed") throw new Error("connection reset");
        return result("", null, "terminated");
      };
      expect(await bridge.runUntil(() => bridge.control.nextWait === null, 10_000)).toBe(true);
      const openedAt = bridge.commands.at(-1)!.at;
      expect(await bridge.runUntil(() => bridge.failures.length > 0, 30_000)).toBe(true);
      // Hung: today's 10 s on top of the 8 s hold, and before the 20 s watchdog.
      expect(Date.now() - openedAt).toBeLessThanOrEqual(how === "hung" ? 18_010 : 3_010);
      if (how === "hung") expect(Date.now() - openedAt).toBeGreaterThanOrEqual(18_000);
      const failedAt = Date.now();
      bridge.queue("after");
      expect(await bridge.runUntil(() => bridge.answered("after"), 1_000)).toBe(true);
      // The poll after a lost wait is a plain listing.
      expect(bridge.since(failedAt)[0]!.kind).toBe("list");
      await vi.advanceTimersByTimeAsync(60_000);
      expect(bridge.failures).toHaveLength(1);
      expect(bridge.failures[0]).toContain("transient poll failure 1; retrying");
      expect(bridge.commands.at(-1)!.kind).toBe("wait");
    } finally {
      await bridge.stop();
    }
  });

  it.each([2000, 5000])("never trips the watchdog on a slow but healthy wait (idleMaxMs %i)", async (idleMaxMs) => {
    const bridge = await startIdleWorker({ idleMaxMs });
    try {
      for (let wait = 0; wait < 5; wait += 1) {
        bridge.control.nextWait = async () => { await bridge.later(17_900); return bridge.listing(); };
        expect(await bridge.runUntil(() => bridge.control.nextWait === null, 30_000)).toBe(true);
        const open = bridge.commands.at(-1)!;
        expect(await bridge.runUntil(() => open.endedAt !== null, 20_000)).toBe(true);
        expect(open.endedAt! - open.at).toBeGreaterThanOrEqual(17_900);
      }
      expect(bridge.failures).toEqual([]);
    } finally {
      await bridge.stop();
    }
  });

  it("keeps a wait shorter than the watchdog allows", async () => {
    const bridge = await startIdleWorker({ waitHoldMs: 600_000 });
    try {
      await vi.advanceTimersByTimeAsync(120_000);
      const waits = bridge.commands.filter((command) => command.kind === "wait" && command.endedAt !== null);
      expect(waits.length).toBeGreaterThan(0);
      expect(Math.max(...waits.map((wait) => wait.endedAt! - wait.at))).toBeLessThanOrEqual(10_000 + ROUND_TRIP_MS);
      expect(bridge.failures).toEqual([]);
    } finally {
      await bridge.stop();
    }
  });

  it.each(["healthy", "dead"] as const)("gives expectRequest() its request in under a second while a %s wait is open", async (state) => {
    const bridge = await startIdleWorker();
    try {
      await vi.advanceTimersByTimeAsync(10_000);
      if (state === "dead") {
        bridge.control.nextWait = async () => { await bridge.later(12_000); return bridge.listing(); };
        expect(await bridge.runUntil(() => bridge.control.nextWait === null, 10_000)).toBe(true);
      } else {
        await bridge.afterNextPoll(100);
      }
      await vi.advanceTimersByTimeAsync(500);
      expect(bridge.openWaits()).toBe(1);
      const answered = bridge.worker.expectRequest!();
      await vi.advanceTimersByTimeAsync(150);
      const landedAt = Date.now();
      bridge.queue("expected");
      expect(await bridge.runUntil(() => bridge.pickedUp.has("expected"), 5_000)).toBe(true);
      expect(bridge.pickedUp.get("expected")! - landedAt).toBeLessThan(1_000);
      answered();
      // The wait it left is not joined by a second one, and waiting comes back.
      let most = 0;
      for (let step = 0; step < 300; step += 1) {
        await vi.advanceTimersByTimeAsync(100);
        most = Math.max(most, bridge.openWaits());
      }
      expect(most).toBe(1);
      expect(bridge.commands.at(-1)!.kind).toBe("wait");
      expect(bridge.failures).toEqual([]);
    } finally {
      await bridge.stop();
    }
  });

  it("does not wait on a queue that holds only an in-flight request", async () => {
    // The handler never settles and no response can be written, so its request
    // file stays listed for as long as the test looks.
    const counts: number[] = [];
    for (const waitHoldMs of [0, undefined]) {
      const bridge = await startIdleWorker({ waitHoldMs, pollIntervalMs: 1000,
        iterationTimeoutMs: 500, handleRequest: () => new Promise(() => undefined) });
      try {
        await vi.advanceTimersByTimeAsync(10_000);
        bridge.control.failResponseWrites = true;
        bridge.queue("stuck");
        await vi.advanceTimersByTimeAsync(20_000);
        const from = Date.now();
        await vi.advanceTimersByTimeAsync(60_000);
        const polls = bridge.since(from);
        expect(polls.every((poll) => poll.kind === "list")).toBe(true);
        counts.push(polls.length);
      } finally {
        bridge.control.failResponseWrites = false;
        await bridge.stop();
      }
    }
    expect(counts[1]).toBe(counts[0]);
  });

  it("asks no more often than before when a wait comes back early and empty", async () => {
    const bridge = await startIdleWorker({ adaptClient: (client) => ({ ...client,
      waitForJsonFiles: async (dir: string) => await client.listJsonFiles(dir) }) });
    try {
      await vi.advanceTimersByTimeAsync(10_000);
      const from = Date.now();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(bridge.since(from).length).toBeLessThanOrEqual(30);
    } finally {
      await bridge.stop();
    }
  });

  it.each([
    [undefined, undefined],
    ["", undefined],
    ["invalid", undefined],
    ["0", 0],
    ["4000", 4000],
    ["-1", 0],
    ["600000", 10_000],
  ] as const)("reads PAPERCLIP_SANDBOX_BRIDGE_WAIT_HOLD_MS=%s as %s", async (configured, expected) => {
    vi.useRealTimers();
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_WAIT_HOLD_MS", configured);
    const workerSpy = vi.spyOn(callbackBridge, "startSandboxCallbackBridgeWorker")
      .mockImplementation(async () => ({ stop: async () => undefined }));
    vi.spyOn(callbackBridge, "startSandboxCallbackBridgeServer").mockImplementation(async ({ queueDir }) => ({
      baseUrl: "http://127.0.0.1:3100", host: "127.0.0.1", port: 3100, pid: 0,
      directories: sandboxCallbackBridgeDirectories(queueDir), stop: async () => undefined,
    }));
    const bridge = await startAdapterExecutionTargetPaperclipBridge({
      runId: "run-wait-hold", adapterKey: "codex", runtimeRootDir: null, hostApiToken: "token",
      hostApiUrl: "http://127.0.0.1:3100", enableSandboxDuplexBridge: false,
      target: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", timeoutMs: 30_000,
        streamRunLogs: false, runner: { execute: async () => result() } },
    });
    await bridge?.stop();
    expect(workerSpy.mock.calls[0]![0].waitHoldMs).toBe(expected);
  });
});

it("leaves no wait open after the whole bridge stops", async () => {
  vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS", "200");
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-wait-stop-"));
  let openWaits = 0;
  let bridge: Awaited<ReturnType<typeof startAdapterExecutionTargetPaperclipBridge>> = null;
  const soon = async (done: () => boolean, limitMs: number) => {
    const from = performance.now();
    while (!done() && performance.now() - from < limitMs) await new Promise((resolve) => setTimeout(resolve, 10));
    return performance.now() - from;
  };
  try {
    bridge = await startAdapterExecutionTargetPaperclipBridge({
      runId: "run-wait-stop", adapterKey: "codex", runtimeRootDir: null, hostApiToken: "token",
      hostApiUrl: "http://127.0.0.1:3100", enableSandboxDuplexBridge: false,
      target: { kind: "remote", transport: "sandbox", remoteCwd: root, timeoutMs: 30_000, streamRunLogs: false,
        runner: { execute: (input) => new Promise((resolve) => {
          const isWait = input.args?.at(-1)?.includes("sleep 0.2") === true;
          if (isWait) openWaits += 1;
          const child = execFile(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs,
            env: { ...process.env, ...input.env } }, (error, stdout, stderr) => {
            if (isWait) openWaits -= 1;
            resolve(result(stdout, error ? 1 : 0, stderr));
          });
          child.stdin?.end(input.stdin ?? "");
        }) } },
    });
    await soon(() => openWaits === 1, 5_000);
    expect(openWaits).toBe(1);
    await bridge!.stop();
    bridge = null;
    // The gateway's stop ends the wait at its next look, not at the 8 s hold.
    expect(await soon(() => openWaits === 0, 5_000)).toBeLessThan(1_000);
  } finally {
    vi.unstubAllEnvs();
    await bridge?.stop();
    await rm(root, { recursive: true, force: true });
  }
}, 20_000);

const busybox = spawnSync("busybox", ["true"]).status === 0;

describe.each(["sh", "bash", ...(busybox ? ["busybox"] : [])])("waitForJsonFiles in %s", (shell) => {
  const cleanup: string[] = [];
  afterEach(async () => {
    for (const dir of cleanup.splice(0)) await rm(dir, { recursive: true, force: true });
  });

  async function realQueue(extraPath?: string) {
    const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-wait-"));
    cleanup.push(root);
    const dirs = sandboxCallbackBridgeDirectories(path.join(root, "it's a queue"));
    await mkdir(dirs.requestsDir, { recursive: true });
    const runner: CommandManagedRuntimeRunner = {
      execute: (input) => new Promise((resolve) => {
        const args = [...(input.args ?? [])];
        execFile(shell === "busybox" ? "busybox" : input.command, shell === "busybox" ? ["sh", ...args] : args, {
          cwd: input.cwd, timeout: input.timeoutMs,
          env: { ...process.env, ...(extraPath ? { PATH: `${extraPath}:${process.env.PATH}` } : {}) },
        }, (error, stdout, stderr) => resolve(result(stdout, error ? 1 : 0, stderr)));
      }),
    };
    const client = createCommandManagedSandboxCallbackBridgeQueueClient({ runner, remoteCwd: root,
      shellCommand: shell === "bash" ? "bash" : "sh" });
    const publish = async (name: string) => {
      const file = path.join(dirs.requestsDir, name);
      await writeFile(`${file}.tmp`, "{}");
      await rename(`${file}.tmp`, file);
    };
    const timed = async (holdMs: number) => {
      const started = performance.now();
      const names = await client.waitForJsonFiles!(dirs.requestsDir, holdMs);
      return { names, ms: performance.now() - started };
    };
    return { root, dirs, client, publish, timed };
  }

  it("prints the names listJsonFiles prints, at once when files are there", async () => {
    const { client, dirs, publish, timed } = await realQueue();
    for (const name of ["b.json", "a.json", "with space.json"]) await publish(name);
    await writeFile(path.join(dirs.requestsDir, "half.json.tmp"), "{");
    const { names, ms } = await timed(5_000);
    expect(names).toEqual(["a.json", "b.json", "with space.json"]);
    expect(names).toEqual(await client.listJsonFiles(dirs.requestsDir));
    expect(ms).toBeLessThan(1_000);
  });

  it("returns soon after a file appears, and empty once the hold has passed", async () => {
    const { publish, timed } = await realQueue();
    const empty = await timed(1_000);
    expect(empty.names).toEqual([]);
    expect(empty.ms).toBeGreaterThanOrEqual(1_000);
    expect(empty.ms).toBeLessThan(2_500);
    const waiting = timed(8_000);
    await new Promise((resolve) => setTimeout(resolve, 500));
    await publish("late.json");
    const late = await waiting;
    expect(late.names).toEqual(["late.json"]);
    expect(late.ms).toBeLessThan(2_000);
  });

  it("ends when the gateway that writes the requests is stopped", async () => {
    const { dirs, timed } = await realQueue();
    await writeFile(dirs.pidFile, "1\n");
    const waiting = timed(8_000);
    await new Promise((resolve) => setTimeout(resolve, 500));
    await rm(dirs.pidFile);
    const ended = await waiting;
    expect(ended.names).toEqual([]);
    expect(ended.ms).toBeGreaterThanOrEqual(500);
    expect(ended.ms).toBeLessThan(2_000);
  });

  // busybox runs its own sleep, which no PATH entry replaces.
  it.skipIf(shell === "busybox")("keeps its hold where sleep takes whole seconds only", async () => {
    const bin = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-sleep-"));
    cleanup.push(bin);
    await writeFile(path.join(bin, "sleep"), "#!/bin/sh\ncase \"$1\" in *.*) echo 'invalid interval' >&2; exit 1;; esac\nexec /bin/sleep \"$1\"\n");
    await chmod(path.join(bin, "sleep"), 0o755);
    const { timed } = await realQueue(bin);
    const { names, ms } = await timed(2_000);
    expect(names).toEqual([]);
    expect(ms).toBeGreaterThanOrEqual(2_000);
    expect(ms).toBeLessThan(3_500);
  });
});
