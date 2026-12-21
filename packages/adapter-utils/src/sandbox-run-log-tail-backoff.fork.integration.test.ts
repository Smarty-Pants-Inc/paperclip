// Black box: a real local sandbox runner executes the wrapped agent command and
// every run-log tail read as separate shell processes against real log files.
// The test reads only process timestamps, emitted log chunks and the final
// process result. No stream internals, clocks or command results are mocked.
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { runAdapterExecutionTargetProcess, type AdapterSandboxExecutionTarget } from "./execution-target.js";
import { createSandboxRunLogTailFactory } from "./sandbox-run-log-stream.js";
import { shellQuote } from "./ssh.js";

type LogEvent = { stream: "stdout" | "stderr"; chunk: string };
type Tick = { startedAt: number };

const cleanupDirs: string[] = [];

afterEach(async () => {
  await Promise.all(cleanupDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

function createWaiter() {
  const listeners = new Set<() => void>();
  return {
    wake() {
      for (const listener of [...listeners]) listener();
    },
    waitUntil(predicate: () => boolean, timeoutMs: number, message: string): Promise<void> {
      if (predicate()) return Promise.resolve();
      return new Promise<void>((resolve, reject) => {
        let timer: NodeJS.Timeout;
        const check = () => {
          if (!predicate()) return;
          clearTimeout(timer);
          listeners.delete(check);
          resolve();
        };
        timer = setTimeout(() => {
          listeners.delete(check);
          reject(new Error(message));
        }, timeoutMs);
        listeners.add(check);
      });
    },
  };
}

function createLocalRunner(ticks: Tick[] = [], onTick?: () => void) {
  const children = new Set<ChildProcess>();
  const execute: CommandManagedRuntimeRunner["execute"] = (request) =>
    new Promise((resolve, reject) => {
      const startedAt = new Date().toISOString();
      const script = request.args?.[1] ?? "";
      const isTailTick = script.includes("__PAPERCLIP_RUN_LOG_STDOUT__");
      if (isTailTick) {
        ticks.push({ startedAt: performance.now() });
        onTick?.();
      }
      const child = spawn(request.command, request.args ?? [], {
        cwd: request.cwd,
        env: { ...process.env, ...request.env },
        stdio: ["ignore", "pipe", "pipe"],
      });
      children.add(child);
      let stdout = "";
      let stderr = "";
      let timedOut = false;
      const deadline = request.timeoutMs && request.timeoutMs > 0
        ? setTimeout(() => {
            timedOut = true;
            child.kill("SIGKILL");
          }, request.timeoutMs)
        : undefined;
      child.stdout?.on("data", (data: Buffer) => {
        stdout += data.toString("utf8");
      });
      child.stderr?.on("data", (data: Buffer) => {
        stderr += data.toString("utf8");
      });
      child.once("error", (error) => {
        if (deadline) clearTimeout(deadline);
        children.delete(child);
        reject(error);
      });
      child.once("close", (exitCode, signal) => {
        if (deadline) clearTimeout(deadline);
        children.delete(child);
        resolve({
          exitCode,
          signal,
          timedOut,
          stdout,
          stderr,
          pid: child.pid ?? null,
          startedAt,
        });
      });
    });
  return {
    execute,
    killAll() {
      for (const child of children) child.kill("SIGKILL");
    },
  };
}

async function createRoot(prefix: string): Promise<string> {
  const root = await mkdtemp(path.join(os.tmpdir(), prefix));
  cleanupDirs.push(root);
  return root;
}

function combined(events: LogEvent[], stream: "stdout" | "stderr"): string {
  return events.filter((event) => event.stream === stream).map((event) => event.chunk).join("");
}

function median(values: number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)]!;
}

describe("sandbox run-log tail cadence (fork integration)", () => {
  it("backs off reads while the run is quiet, below the busy rate", async () => {
    const root = await createRoot("paperclip-log-tail-backoff-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const stopBusyFile = path.join(root, "stop-busy");
    const doneFile = path.join(root, "done");
    const ticks: Tick[] = [];
    const events: LogEvent[] = [];
    const waiter = createWaiter();
    const runner = createLocalRunner(ticks, () => waiter.wake());
    const target: AdapterSandboxExecutionTarget = {
      kind: "remote",
      transport: "sandbox",
      providerKey: "local-test",
      remoteCwd: root,
      timeoutMs: 30_000,
      runner,
    };
    const factory = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: root,
      logsDir,
      shellCommand: "bash",
    });
    let quietStartTickIndex: number | null = null;
    let stdout = "";
    const script = [
      "i=0",
      `while [ ! -f ${shellQuote(stopBusyFile)} ]; do`,
      "  printf 'busy-%s\\n' \"$i\"",
      "  i=$((i + 1))",
      "  sleep 0.05",
      "done",
      "printf 'QUIET-NOW\\n'",
      `while [ ! -f ${shellQuote(doneFile)} ]; do sleep 0.05; done`,
      "printf 'run-done\\n'",
    ].join("\n");

    const run = runAdapterExecutionTargetProcess(
      "run-log-tail-backoff",
      target,
      "/bin/bash",
      ["-c", script],
      {
        cwd: root,
        env: {},
        timeoutSec: 25,
        graceSec: 1,
        runLogTail: factory,
        onLog: async (stream, chunk) => {
          events.push({ stream, chunk });
          if (stream === "stdout") {
            stdout += chunk;
            if (quietStartTickIndex === null && stdout.includes("QUIET-NOW\n")) {
              // The marker arrived in the tick just pushed; every tick after it is quiet.
              quietStartTickIndex = ticks.length;
            }
          }
          waiter.wake();
        },
      },
    );
    let settled = false;
    void run.finally(() => {
      settled = true;
      waiter.wake();
    }).catch(() => undefined);
    try {
      await waiter.waitUntil(
        () => ticks.length >= 3 || settled,
        20_000,
        "the tail did not make three busy reads",
      );
      expect(settled).toBe(false);
      await writeFile(stopBusyFile, "");
      await waiter.waitUntil(
        () => quietStartTickIndex !== null || settled,
        20_000,
        "the quiet marker did not reach the log sink",
      );
      expect(quietStartTickIndex).not.toBeNull();
      const markerTickIndex = quietStartTickIndex! - 1;
      await waiter.waitUntil(
        () => ticks.length >= markerTickIndex + 5 || settled,
        20_000,
        "the tail did not make four quiet reads after the run became quiet",
      );
      expect(settled).toBe(false);

      const quietStart = quietStartTickIndex!;
      const quietTicks = ticks.slice(quietStart, quietStart + 4);
      expect(quietTicks).toHaveLength(4);
      const quietGaps = quietTicks.slice(1).map((tick, index) => tick.startedAt - quietTicks[index]!.startedAt);
      const busyTicks = ticks.slice(0, markerTickIndex);
      expect(busyTicks.length).toBeGreaterThanOrEqual(3);
      const busyGaps = busyTicks.slice(1).map((tick, index) => tick.startedAt - busyTicks[index]!.startedAt);
      const busyRateGap = median(busyGaps);
      const quietRateGap = Math.max(...quietGaps);

      expect(busyRateGap).toBeGreaterThan(0);
      expect(quietRateGap).toBeGreaterThan(busyRateGap * 2);

      await writeFile(doneFile, "");
      await run;
    } finally {
      await writeFile(doneFile, "").catch(() => undefined);
      if (!settled) {
        runner.killAll();
        await run.catch(() => undefined);
      }
    }
  }, 30_000);

  it("delivers bytes written just before finish, with nothing lost or repeated", async () => {
    const root = await createRoot("paperclip-log-tail-final-batch-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const triggerFile = path.join(root, "trigger-finish");
    const events: LogEvent[] = [];
    const waiter = createWaiter();
    const runner = createLocalRunner();
    const target: AdapterSandboxExecutionTarget = {
      kind: "remote",
      transport: "sandbox",
      providerKey: "local-test",
      remoteCwd: root,
      timeoutMs: 30_000,
      runner,
    };
    const factory = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: root,
      logsDir,
      shellCommand: "bash",
    });
    const script = [
      "printf 'prefix-stdout\\n'",
      "printf 'prefix-stderr\\n' >&2",
      `while [ ! -f ${shellQuote(triggerFile)} ]; do sleep 0.02; done`,
      "printf 'last-stdout-before-finish\\n'",
      "printf 'last-stderr-before-finish\\n' >&2",
    ].join("\n");
    const expectedStdout = "prefix-stdout\nlast-stdout-before-finish\n";
    const expectedStderr = "prefix-stderr\nlast-stderr-before-finish\n";

    const run = runAdapterExecutionTargetProcess(
      "run-log-tail-final-batch",
      target,
      "/bin/bash",
      ["-c", script],
      {
        cwd: root,
        env: {},
        timeoutSec: 25,
        graceSec: 1,
        runLogTail: factory,
        onLog: async (stream, chunk) => {
          events.push({ stream, chunk });
          waiter.wake();
        },
      },
    );
    let settled = false;
    void run.finally(() => {
      settled = true;
      waiter.wake();
    }).catch(() => undefined);
    try {
      await waiter.waitUntil(
        () => settled
          || (combined(events, "stdout").includes("prefix-stdout\n")
            && combined(events, "stderr").includes("prefix-stderr\n")),
        20_000,
        "the prefix did not stream while the command was still running",
      );
      expect(settled).toBe(false);
      expect(combined(events, "stdout")).not.toContain("last-stdout-before-finish");
      expect(combined(events, "stderr")).not.toContain("last-stderr-before-finish");

      // Release the last bytes and let the command exit; finish follows immediately.
      await writeFile(triggerFile, "");
      const result = await run;
      expect(result.exitCode).toBe(0);
      expect(combined(events, "stdout")).toBe(expectedStdout);
      expect(combined(events, "stderr")).toBe(expectedStderr);
      expect(result.stdout).toBe(expectedStdout);
      expect(result.stderr).toBe(expectedStderr);
    } finally {
      await writeFile(triggerFile, "").catch(() => undefined);
      if (!settled) {
        runner.killAll();
        await run.catch(() => undefined);
      }
    }
  }, 30_000);
});
