// Fork-only guards (Smarty-Pants-Inc/paperclip). Upstream's
// sandbox-callback-bridge.test.ts stays byte for byte; keep fork guards here.
//
// Guards: an idle file bridge lets its listing wait inside the sandbox
// (`waitForJsonFiles`) instead of asking for the queue every `idleMaxMs`.
//
// The bridge cases run the whole file bridge: the real factory, worker, gateway
// process, shell commands and queue files, with a real HTTP server as the API.
// Only the provider is missing: the runner starts each command on this machine.
import { execFile, spawnSync, type ChildProcess } from "node:child_process";
import { channel } from "node:diagnostics_channel";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { startAdapterExecutionTargetPaperclipBridge } from "./execution-target.js";
import {
  createCommandManagedSandboxCallbackBridgeQueueClient,
  sandboxCallbackBridgeDirectories,
} from "./sandbox-callback-bridge.js";
import type { RunProcessResult } from "./server-utils.js";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  vi.unstubAllEnvs();
});

async function tempDir(prefix: string) {
  const dir = await mkdtemp(path.join(os.tmpdir(), prefix));
  cleanups.push(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

/** Starts one command as a real process. */
function run(
  command: string,
  args: string[],
  input: { cwd?: string; env?: Record<string, string>; stdin?: string; timeoutMs?: number },
) {
  let child!: ChildProcess;
  const done = new Promise<RunProcessResult>((resolve) => {
    child = execFile(command, args, { cwd: input.cwd, timeout: input.timeoutMs, env: { ...process.env, ...input.env } },
      (error, stdout, stderr) => resolve({
        exitCode: error ? (typeof error.code === "number" ? error.code : null) : 0,
        signal: null, timedOut: false, stdout, stderr, pid: null, startedAt: "",
      }));
    // A command that does not read its input can end before the input is written.
    child.stdin!.on("error", () => undefined);
    child.stdin!.end(input.stdin ?? "");
  });
  return { child, done };
}

async function until(done: () => boolean, limitMs: number) {
  const from = performance.now();
  while (!done() && performance.now() - from < limitMs) await sleep(10);
  return done();
}

type QueuePoll = { waits: boolean; limitMs: number; at: number; endedAt: number | null; child: ChildProcess };

/** Starts the whole file bridge, with an idle maximum of 200 ms unless `env` says otherwise. */
async function startBridge(options: {
  env?: Record<string, string | undefined>;
  timeoutSec?: number;
  delayGatewayMs?: number;
  /** How long the API takes to answer. */
  apiMs?: number;
  /** Once true, the box is stopped: it takes no new command. */
  boxGone?: () => boolean;
  /** Replaces the reply of one listing, waiting or plain, which has already started. */
  onPoll?: (poll: QueuePoll, reply: Promise<RunProcessResult>, gatewayRuns: boolean) => Promise<RunProcessResult>;
} = {}) {
  const env = { PAPERCLIP_SANDBOX_BRIDGE_POLL_INTERVAL_MS: undefined, PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS: "200",
    PAPERCLIP_SANDBOX_BRIDGE_WAIT_HOLD_MS: undefined, ...options.env };
  for (const [name, value] of Object.entries(env)) vi.stubEnv(name, value);
  const root = await tempDir("paperclip-bridge-wait-");
  const pidFile = path.join(root, ".paperclip-runtime/codex/paperclip-bridge/queue/server.pid");

  const arrivals: number[] = [];
  const api = createServer((request, response) => {
    arrivals.push(performance.now());
    request.resume();
    setTimeout(() => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end("{\"ok\":true}");
    }, options.apiMs ?? 0);
  });
  await new Promise<void>((resolve) => api.listen(0, "127.0.0.1", resolve));
  cleanups.push(async () => { api.closeAllConnections(); await new Promise((resolve) => api.close(resolve)); });

  const polls: QueuePoll[] = [];
  const failures: string[] = [];
  const bridge = (await startAdapterExecutionTargetPaperclipBridge({
    runId: "run-wait", adapterKey: "codex", runtimeRootDir: null, hostApiToken: "token",
    hostApiUrl: `http://127.0.0.1:${(api.address() as AddressInfo).port}`, enableSandboxDuplexBridge: false,
    timeoutSec: options.timeoutSec ?? 30,
    runtimeSpan: async (name, work) => {
      try {
        return await work();
      } catch (error) {
        if (name === "sandbox.callbackBridge.workerFailed") failures.push((error as Error).message);
        throw error;
      }
    },
    target: { kind: "remote", transport: "sandbox", remoteCwd: root, timeoutMs: 30_000, streamRunLogs: false,
      runner: { execute: async (input) => {
        const script = input.args?.at(-1) ?? "";
        if (options.boxGone?.()) throw new Error("sandbox is not running");
        if (script.includes("nohup") && options.delayGatewayMs) await sleep(options.delayGatewayMs);
        const { child, done } = run(input.command, input.args ?? [], input);
        if (!script.includes("basename")) return await done;
        const poll: QueuePoll = { waits: script.includes("sleep 0.2"), limitMs: input.timeoutMs!, at: performance.now(), endedAt: null, child };
        polls.push(poll);
        try {
          return await (options.onPoll ? options.onPoll(poll, done, existsSync(pidFile)) : done);
        } finally {
          poll.endedAt = performance.now();
        }
      } } },
  }))!;
  let stopped = false;
  const stop = async () => { stopped = true; await bridge.stop(); };
  cleanups.push(async () => { if (!stopped) await stop(); });

  /** One request from inside the sandbox, through the gateway. Returns the time until the API saw it. */
  const request = async () => {
    const seen = arrivals.length;
    const sentAt = performance.now();
    const response = await fetch(`${bridge.env.PAPERCLIP_API_URL}/api/agents/me`,
      { headers: { authorization: `Bearer ${bridge.env.PAPERCLIP_API_KEY}` } });
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true });
    return arrivals[seen]! - sentAt;
  };
  const openWaits = () => polls.filter((poll) => poll.waits && poll.endedAt === null);
  /** A wait that has been open long enough to be more than a listing on its way. */
  const waiting = (openMs = 400) => openWaits().some((poll) => performance.now() - poll.at > openMs);
  return { bridge, pidFile, polls, failures, stop, request, openWaits, waiting };
}

describe("idle file bridge: the listing waits in the sandbox", () => {
  it("takes few commands and sees a request at once", async () => {
    const { polls, failures, request, waiting } = await startBridge({ env: { PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS: "2000" } });
    await sleep(6_000);
    const before = polls.length;
    await sleep(8_500);
    const quietPolls = polls.length - before;
    // Land 0.3 s after a listing, or somewhere in a wait.
    const count = polls.length;
    await until(() => polls.length > count || waiting(), 9_000);
    await sleep(300);
    const pickupMs = await request();
    process.stdout.write(`[measure] listing commands in 8.5 quiet seconds: ${quietPolls}; request seen after ${Math.round(pickupMs)} ms\n`);
    expect.soft(quietPolls).toBeLessThanOrEqual(2);
    expect.soft(pickupMs).toBeLessThan(1_000);
    expect(failures).toEqual([]);
  }, 40_000);

  it.each([
    ["off with a hold of 0", { PAPERCLIP_SANDBOX_BRIDGE_WAIT_HOLD_MS: "0" }, null],
    ["off without an idle maximum", { PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS: undefined }, null],
    ["on with its own hold", { PAPERCLIP_SANDBOX_BRIDGE_WAIT_HOLD_MS: "1000" }, 1_000],
  ] as const)("is %s", async (_name, env, holdMs) => {
    const { polls, request } = await startBridge({ env });
    await sleep(3_500);
    const waits = polls.filter((poll) => poll.waits);
    if (holdMs === null) {
      expect(waits).toEqual([]);
      expect(polls.length).toBeGreaterThan(5);
    } else {
      const longest = Math.max(...waits.filter((poll) => poll.endedAt !== null).map((poll) => poll.endedAt! - poll.at));
      expect(longest).toBeGreaterThanOrEqual(holdMs);
      expect(longest).toBeLessThan(holdMs + 1_500);
    }
    await request();
  }, 20_000);

  it.each([
    ["with a wait open", 0],
    ["when the listing began before the gateway was ready", 1_500],
  ])("ends a wait soon after a stop %s", async (_name, delayGatewayMs) => {
    const { polls, stop, openWaits, waiting } = await startBridge({ delayGatewayMs });
    expect(polls.some((poll) => poll.waits) || await until(() => polls.some((poll) => poll.waits), 5_000)).toBe(true);
    if (delayGatewayMs === 0) expect(await until(waiting, 5_000)).toBe(true);
    const stopAt = performance.now();
    await stop();
    expect(performance.now() - stopAt).toBeLessThan(2_000);
    // The next look ends it, not the 8 s hold, and no later one begins.
    expect(await until(() => openWaits().length === 0, 1_000)).toBe(true);
    const count = polls.length;
    await sleep(500);
    expect(polls).toHaveLength(count);
  }, 20_000);

  it("takes a box that is gone as a normal end of a wait", async () => {
    // A provider does not tell an open command that its box was stopped: the
    // command comes back at its own time limit, here long after the bridge's stop.
    let gone = false;
    let lost: QueuePoll | null = null;
    const { pidFile, polls, failures, stop, waiting } = await startBridge({
      env: { PAPERCLIP_SANDBOX_BRIDGE_WAIT_HOLD_MS: "2000" }, boxGone: () => gone,
      onPoll: async (poll, reply, gatewayRuns) => {
        if (!poll.waits || !gatewayRuns || lost !== null) return await reply;
        lost = poll;
        await sleep(poll.limitMs);
        return { ...await reply, exitCode: null, timedOut: true, stdout: "" };
      },
    });
    expect(await until(waiting, 5_000)).toBe(true);
    gone = true;
    const wait = lost!;
    wait.child.kill("SIGKILL");
    process.kill(Number(await readFile(pidFile, "utf8")), "SIGKILL");
    const stopAt = performance.now();
    await stop();
    expect(performance.now() - stopAt).toBeLessThan(2_000);
    expect(wait.endedAt).toBeNull();
    const count = polls.length;
    // The hold and 10 s: no longer than the worker itself would wait for it.
    expect(await until(() => wait.endedAt !== null, 14_000)).toBe(true);
    expect(wait.endedAt! - wait.at).toBeLessThan(12_500);
    await sleep(200);
    expect(polls).toHaveLength(count);
    expect(failures).toEqual([]);
  }, 30_000);

  it("opens no second wait beside one that never returns", async () => {
    let release!: () => void;
    const released = new Promise<void>((resolve) => { release = resolve; });
    let hung: QueuePoll | null = null;
    const { polls, failures, request, openWaits } = await startBridge({
      // The hold and the command limit both end inside this case.
      env: { PAPERCLIP_SANDBOX_BRIDGE_WAIT_HOLD_MS: "1000" }, timeoutSec: 10,
      onPoll: async (poll, reply, gatewayRuns) => {
        if (poll.waits && hung === null && gatewayRuns) { hung = poll; await released; }
        return await reply;
      },
    });
    expect(await until(() => hung !== null, 5_000)).toBe(true);
    // The host gives up on it after the hold and 10 s.
    expect(await until(() => failures.length > 0, 13_000)).toBe(true);
    const gaveUpAt = polls.length;
    await sleep(2_500);
    expect(openWaits()).toEqual([hung]);
    expect(polls.length - gaveUpAt).toBeGreaterThan(5);
    expect(polls.slice(gaveUpAt).every((poll) => !poll.waits)).toBe(true);
    await request();
    expect(failures).toHaveLength(1);
    expect(failures[0]).toContain("transient poll failure 1; retrying");
    release();
    expect(await until(() => openWaits().some((poll) => poll !== hung), 3_000)).toBe(true);
  }, 40_000);

  it("counts a killed wait as one transient failure and goes on with a listing", async () => {
    let killed: QueuePoll | null = null;
    const { polls, failures, request, waiting } = await startBridge({
      onPoll: async (poll, reply, gatewayRuns) => {
        if (poll.waits && killed === null && gatewayRuns) { killed = poll; await sleep(300); poll.child.kill("SIGKILL"); }
        return await reply;
      },
    });
    expect(await until(() => failures.length > 0, 5_000)).toBe(true);
    await request();
    expect(polls[polls.indexOf(killed!) + 1]!.waits).toBe(false);
    expect(await until(waiting, 5_000)).toBe(true);
    expect(failures).toHaveLength(1);
    expect(failures[0]).toContain("transient poll failure 1; retrying");
  }, 20_000);

  it("leaves the step after a long wait its whole time", async () => {
    // Every step is slow but inside its own limit: 18 s for a wait, 10 s for a
    // listing or a request. Together they pass the 20 s of the watchdog and the
    // 4 s between its looks. The three bridges run side by side.
    const waitMs = 17_000;
    const stepMs = 8_500;
    const longWait = async (options: { apiMs?: number; listingMs?: number }) => {
      let long: QueuePoll | null = null;
      let slowed = false;
      const started = await startBridge({ apiMs: options.apiMs, onPoll: async (poll, reply, gatewayRuns) => {
        if (long === null && poll.waits && gatewayRuns) {
          long = poll;
          await sleep(waitMs);
        } else if (long !== null && long.endedAt === null && !slowed && options.listingMs) {
          slowed = true;
          await sleep(options.listingMs);
        }
        return await reply;
      } });
      expect(await until(() => long !== null, 5_000)).toBe(true);
      return started;
    };
    const expectedLate = async ({ bridge, request }: Awaited<ReturnType<typeof startBridge>>) => {
      await sleep(waitMs - 1_000);
      const answer = request();
      await sleep(300);
      const answered = bridge.expectRequest!();
      await answer;
      answered();
    };
    const [slowRequest, slowRequestAfterWake, slowListingAfterWake] = [
      await longWait({ apiMs: stepMs }),
      await longWait({ apiMs: stepMs }),
      await longWait({ listingMs: stepMs }),
    ];
    const outcomes = await Promise.allSettled([
      slowRequest.request(),
      expectedLate(slowRequestAfterWake),
      expectedLate(slowListingAfterWake),
    ]);
    expect(outcomes.map((outcome) => outcome.status)).toEqual(["fulfilled", "fulfilled", "fulfilled"]);
    expect([slowRequest, slowRequestAfterWake, slowListingAfterWake].map((each) => each.failures)).toEqual([[], [], []]);
  }, 60_000);

  it("restarts the watchdog when a wait returns names before a slow listing", async () => {
    // Each command finishes within its own limit (18 s and 10 s), but together
    // they span the watchdog's 20 s timeout and its 4 s check interval.
    let wait: QueuePoll | undefined;
    let name = "";
    let listed: string | undefined;
    const { request, waiting, openWaits, failures, stop } = await startBridge({
      onPoll: async (poll, reply) => {
        const result = await reply;
        // Hold the real replies in transit, counting from each command's start.
        if (poll === wait) {
          name = result.stdout.trim();
          await sleep(poll.at + 17_000 - performance.now());
        } else if (wait?.endedAt && !poll.waits && listed === undefined) {
          listed = result.stdout.split("\n")[0];
          await sleep(poll.at + 8_500 - performance.now());
        }
        return result;
      },
    });
    expect(await until(waiting, 5_000)).toBe(true);
    wait = openWaits()[0]!;

    // Only the API serves HTTP in this process; the gateway runs in its own.
    const arrivals = channel("http.server.request.start");
    let apiCalls = 0;
    const countCall = () => { apiCalls++; };
    arrivals.subscribe(countCall);
    try {
      await request();
      await stop();
    } finally {
      arrivals.unsubscribe(countCall);
    }
    expect(name).toMatch(/^[\w-]+\.json$/);
    expect(listed).toBe(name);
    expect(apiCalls).toBe(1);
    expect(failures).toEqual([]);
  }, 60_000);

  it.each([
    ["ends", false],
    ["is expected and wakes", true],
  ] as const)("brings the text on the next poll when a request %s a wait", async (_how, wake) => {
    const { getBridgeBodyReservedBytesForTest } = await import("./http2-bridge-server.js");
    let wait: QueuePoll | undefined;
    let answered: (() => void) | undefined;
    let wokeWhileOpen = false;
    const replies = new Map<QueuePoll, string>();
    const { bridge, polls, openWaits, waiting, request, failures } = await startBridge({
      onPoll: async (poll, reply) => {
        const result = await reply;
        replies.set(poll, result.stdout);
        if (poll === wait && wake) {
          // The file is there. Keep the wait's reply in transit so only the
          // expected request can start the next poll, not the names coming back.
          answered = bridge.expectRequest!();
          wokeWhileOpen = await until(() => polls.at(-1) !== wait, 5_000);
        }
        return result;
      },
    });
    expect(await until(() => waiting(1_000), 5_000)).toBe(true);
    wait = openWaits()[0]!;
    expect(getBridgeBodyReservedBytesForTest()).toBe(0);
    try {
      await request();
    } finally {
      answered?.();
    }
    expect(failures).toEqual([]);
    expect(await until(() => wait!.endedAt !== null, 5_000)).toBe(true);
    expect(wokeWhileOpen).toBe(wake);
    const name = replies.get(wait)!.trim();
    expect(name).toMatch(/^[\w-]+\.json$/);
    const next = polls[polls.indexOf(wait) + 1]!;
    const [listed, copy] = (replies.get(next) ?? "").split("\n");
    expect(listed).toBe(name);
    expect(next.waits).toBe(false);
    expect(copy).toMatch(/^\t\d+ /);
    const text = Buffer.from(copy!.split(" ")[1]!, "base64").toString("utf8");
    expect(JSON.parse(text).path).toBe("/api/agents/me");
  }, 20_000);

  it("gives an expected request its answer in under a second while a wait is open", async () => {
    const { bridge, request, waiting } = await startBridge();
    expect(await until(waiting, 5_000)).toBe(true);
    const answered = bridge.expectRequest!();
    const pickupMs = await request();
    answered();
    expect(pickupMs).toBeLessThan(1_000);
  }, 20_000);
});

describe("file bridge across a pause", () => {
  // A silence window is the observation, not a delay for the worker to get ready.
  // Fail on the first command, including reads and writes, not just another listing.
  async function expectSilence(ms: number) {
    const starts = channel("child_process");
    await new Promise<void>((resolve, reject) => {
      const started = () => {
        clearTimeout(deadline);
        starts.unsubscribe(started);
        reject(new Error("command during pause"));
      };
      const deadline = setTimeout(() => {
        starts.unsubscribe(started);
        resolve();
      }, ms);
      starts.subscribe(started);
    });
  }

  async function withOpenWait() {
    const state = await startBridge();
    expect(await until(state.waiting, 5_000)).toBe(true);
    const [wait] = state.openWaits();
    return { ...state, wait: wait! };
  }

  it("resumes with a plain poll long after an empty wait ends", async () => {
    const { bridge, wait, polls, failures } = await withOpenWait();
    const next = polls.length;
    bridge.pause!();
    await expectSilence(12_000);
    expect(wait.endedAt).not.toBeNull();
    expect(wait.child.exitCode).toBe(0);
    await bridge.resume!({ refuseQueued: true });
    expect(polls[next]?.waits).toBe(false);
    expect(failures).toEqual([]);
  }, 30_000);

  it("resumes with a plain poll even if a plain poll was still in flight at pause", async () => {
    // The first empty poll after serving a request will reach the idle maximum
    // *after* the pause. There is not yet an idle wait for pause to end.
    let served = false;
    let pause!: () => void;
    const { bridge, polls, failures, request } = await startBridge({
      onPoll: async (poll, reply) => {
        const result = await reply;
        if (!poll.waits && result.stdout.trim()) served = true;
        else if (!poll.waits && served) { served = false; pause(); }
        return result;
      },
    });
    const paused = new Promise<void>((resolve) => {
      pause = () => { bridge.pause!(); resolve(); };
    });
    await request();
    await paused;
    const next = polls.length;
    await expectSilence(1_000);
    await bridge.resume!({ refuseQueued: true });
    expect(polls[next]?.waits).toBe(false);
    expect(failures).toEqual([]);
  }, 20_000);

  it.each(["still open", "already returned names"])("refuses only the old request with the wait %s", async (outcome) => {
    const { bridge, wait, polls, failures, request } = await withOpenWait();
    const next = polls.length;
    let names = "";
    wait.child.stdout!.on("data", chunk => { names += chunk; });
    // Hold the real listing process across the handover in the first order.
    const held = outcome === "still open";
    if (held) expect(wait.child.kill("SIGSTOP")).toBe(true);
    try {
      bridge.pause!();
      const queued = fetch(`${bridge.env.PAPERCLIP_API_URL}/api/agents/me`,
        { headers: { authorization: `Bearer ${bridge.env.PAPERCLIP_API_KEY}` } });
      await expectSilence(1_500);
      const { readdir } = await import("node:fs/promises");
      const files = await readdir(path.join(bridge.env.PAPERCLIP_BRIDGE_QUEUE_DIR!, "requests"));
      expect(files.filter(name => name.endsWith(".json"))).toHaveLength(1);
      expect(wait.endedAt === null).toBe(held);
      if (!held) expect(files).toContain(names.trim());
      await bridge.resume!({ refuseQueued: true });
      expect(polls[next]?.waits).toBe(false);
      const old = await queued;
      expect(old.status).toBe(403);
      expect(await old.json()).toEqual({ error: "The run that sent this request has ended." });
      await request();
      if (held) expect(wait.endedAt).toBeNull();
      expect(failures).toEqual([]);
    } finally {
      if (held) wait.child.kill("SIGCONT");
    }
  }, 20_000);

  it("does not report a wait lost three seconds into a pause", async () => {
    const { bridge, wait, failures, polls } = await withOpenWait();
    const next = polls.length;
    bridge.pause!();
    const loss = setTimeout(() => wait.child.kill("SIGKILL"), 3_000);
    try {
      await expectSilence(4_000);
    } finally {
      clearTimeout(loss);
    }
    expect(wait.endedAt).not.toBeNull();
    expect(wait.child.exitCode).toBeNull();
    expect(wait.child.signalCode).toBe("SIGKILL");
    expect(failures).toEqual([]);
    await bridge.resume!({ refuseQueued: true });
    expect(polls[next]?.waits).toBe(false);
  }, 20_000);

  it.each(["stop", "abandon"])("starts no worker command on %s with a wait open", async (action) => {
    const { bridge, wait, failures, stop, pidFile } = await withOpenWait();
    const starts = channel("child_process");
    const commands: ChildProcess[] = [];
    const record = (message: unknown) => { commands.push((message as { process: ChildProcess }).process); };
    starts.subscribe(record);
    try {
      if (action === "stop") {
        bridge.pause!(); // A paused bridge stops the gateway, then stops the worker without draining.
        await stop();
      } else {
        await bridge.abandon!();
      }
      expect(await until(() => wait.endedAt !== null, 15_000)).toBe(true);
      // A failure that the ended wait causes is reported just after its end.
      await until(() => failures.length > 0, 300);
      expect(commands).toHaveLength(action === "stop" ? 1 : 0);
      if (action === "stop") expect(commands[0]!.spawnargs.at(-1)).toContain('kill "$pid"');
      expect(failures).toEqual([]);
    } finally {
      starts.unsubscribe(record);
      // Abandon leaves the gateway to its new owner. Here that is the test.
      if (action === "abandon") process.kill(Number(await readFile(pidFile, "utf8")), "SIGTERM");
    }
  }, 25_000);
});

const busybox = spawnSync("busybox", ["true"]).status === 0;

describe.each(["sh", "bash", ...(busybox ? ["busybox"] : [])])("waitForJsonFiles in %s", (shell) => {
  async function realQueue(options: { extraPath?: string; gateway?: boolean } = {}) {
    const root = await tempDir("paperclip-bridge-wait-");
    const dirs = sandboxCallbackBridgeDirectories(path.join(root, "it's a queue"));
    await mkdir(dirs.requestsDir, { recursive: true });
    if (options.gateway !== false) await writeFile(dirs.pidFile, "1\n");
    const runner: CommandManagedRuntimeRunner = {
      execute: (input) => run(shell === "busybox" ? "busybox" : input.command,
        shell === "busybox" ? ["sh", ...(input.args ?? [])] : input.args ?? [],
        { ...input, ...(options.extraPath ? { env: { PATH: `${options.extraPath}:${process.env.PATH}` } } : {}) }).done,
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
    return { dirs, client, publish, timed };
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
    await sleep(500);
    await publish("late.json");
    const late = await waiting;
    expect(late.names).toEqual(["late.json"]);
    expect(late.ms).toBeLessThan(2_000);
  }, 20_000);

  it("ends when the gateway that writes the requests is stopped", async () => {
    const { dirs, timed } = await realQueue();
    const waiting = timed(8_000);
    await sleep(500);
    await rm(dirs.pidFile);
    const ended = await waiting;
    expect(ended.names).toEqual([]);
    expect(ended.ms).toBeGreaterThanOrEqual(500);
    expect(ended.ms).toBeLessThan(2_000);
  }, 20_000);

  it("is a plain listing while no gateway runs", async () => {
    const { publish, timed } = await realQueue({ gateway: false });
    const empty = await timed(8_000);
    expect(empty.names).toEqual([]);
    expect(empty.ms).toBeLessThan(1_000);
    await publish("early.json");
    expect((await timed(8_000)).names).toEqual(["early.json"]);
  }, 20_000);

  // busybox runs its own sleep, which no PATH entry replaces.
  it.skipIf(shell === "busybox")("keeps its hold where sleep takes whole seconds only", async () => {
    const extraPath = await tempDir("paperclip-bridge-sleep-");
    await writeFile(path.join(extraPath, "sleep"),
      "#!/bin/sh\ncase \"$1\" in *.*) echo 'invalid interval' >&2; exit 1;; esac\nexec /bin/sleep \"$1\"\n");
    await chmod(path.join(extraPath, "sleep"), 0o755);
    const { timed } = await realQueue({ extraPath });
    const { names, ms } = await timed(2_000);
    expect(names).toEqual([]);
    expect(ms).toBeGreaterThanOrEqual(2_000);
    expect(ms).toBeLessThan(3_500);
  }, 20_000);
});
