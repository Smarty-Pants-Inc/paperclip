// Black box: a real local sandbox runner executes the wrapped agent command and
// every run-log tail read as separate shell processes against real log files.
// The test reads only process timestamps, emitted log chunks and the final
// process result. No stream internals, clocks or command results are mocked.
import { spawn, type ChildProcess } from "node:child_process";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { runAdapterExecutionTargetProcess, type AdapterSandboxExecutionTarget } from "./execution-target.js";
import { createSandboxRunLogTailFactory, type SandboxRunLogSink } from "./sandbox-run-log-stream.js";
import { shellQuote } from "./ssh.js";
import { createUsageCheckpointLog } from "./usage-checkpoint.js";
import type { AdapterUsageCheckpoint } from "./types.js";

type LogEvent = { stream: "stdout" | "stderr"; chunk: string };
type Tick = { startedAt: number; finishedAt: number | null };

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

function createLocalRunner(ticks: Tick[] = [], onTick?: () => void, onTickComplete?: () => void) {
  const children = new Set<ChildProcess>();
  const execute: CommandManagedRuntimeRunner["execute"] = (request) =>
    new Promise((resolve, reject) => {
      const startedAt = new Date().toISOString();
      const script = request.args?.[1] ?? "";
      const isTailTick = script.includes("__PAPERCLIP_RUN_LOG_STDOUT__")
        || script.includes("__PAPERCLIP_RUN_LOG_EVENTS__");
      let tick: Tick | null = null;
      if (isTailTick) {
        tick = { startedAt: performance.now(), finishedAt: null };
        ticks.push(tick);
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
        if (tick) {
          tick.finishedAt = performance.now();
          onTickComplete?.();
        }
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

function createFifo(fifoPath: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = spawn("mkfifo", [fifoPath], { stdio: "ignore" });
    child.once("error", reject);
    child.once("close", (exitCode) => {
      if (exitCode === 0) resolve();
      else reject(new Error(`mkfifo exited with code ${exitCode}`));
    });
  });
}

async function sendFifo(fifoPath: string, message = "go"): Promise<void> {
  await writeFile(fifoPath, `${message}\n`);
}

function combined(events: LogEvent[], stream: "stdout" | "stderr"): string {
  return events.filter((event) => event.stream === stream).map((event) => event.chunk).join("");
}

function median(values: number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)]!;
}

async function runWrappedCommand(
  runner: ReturnType<typeof createLocalRunner>,
  factory: ReturnType<typeof createSandboxRunLogTailFactory>,
  root: string,
  script: string,
  sink: SandboxRunLogSink,
) {
  const handle = factory.create();
  const wrapped = handle.wrapCommand("/bin/bash", ["-c", script]);
  handle.start(sink);
  const result = await runner.execute({
    command: wrapped.command,
    args: wrapped.args,
    cwd: root,
    env: {},
    timeoutMs: 20_000,
  });
  return { handle, result };
}

describe("sandbox run-log tail cadence (fork integration)", () => {
  it("backs off reads while the run is quiet, below the busy rate", async () => {
    const root = await createRoot("paperclip-log-tail-backoff-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const busyFifo = path.join(root, "busy.fifo");
    const doneFifo = path.join(root, "done.fifo");
    await createFifo(busyFifo);
    await createFifo(doneFifo);
    const ticks: Tick[] = [];
    const events: LogEvent[] = [];
    const waiter = createWaiter();
    let stopBusy = false;
    let nextBusyIndex = 0;
    let quietRequested = false;
    const runner = createLocalRunner(ticks, () => {
      if (ticks.length >= 3) stopBusy = true;
      waiter.wake();
    });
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
      `exec 3<> ${shellQuote(busyFifo)}`,
      "printf 'busy-boot\\n'",
      "while IFS= read -r token <&3; do",
      "  if [ \"$token\" = \"quiet\" ]; then",
      "    printf 'QUIET-NOW\\n'",
      "    break",
      "  fi",
      "  printf 'busy-%s\\n' \"$token\"",
      "done",
      "exec 3>&-",
      `read -r _ < ${shellQuote(doneFifo)} || true`,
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
            } else if (quietStartTickIndex === null && stopBusy && !quietRequested) {
              quietRequested = true;
              await sendFifo(busyFifo, "quiet");
            } else if (quietStartTickIndex === null && !stopBusy) {
              nextBusyIndex += 1;
              await sendFifo(busyFifo, `busy-${nextBusyIndex}`);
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

      await sendFifo(doneFifo, "done");
      await run;
    } finally {
      if (!settled) {
        runner.killAll();
        await run.catch(() => undefined);
      }
    }
  }, 30_000);

  it("delivers bytes written just before finish, with nothing lost or repeated", async () => {
    const root = await createRoot("paperclip-log-tail-final-batch-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const triggerFifo = path.join(root, "trigger-finish.fifo");
    await createFifo(triggerFifo);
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
      `read -r _ < ${shellQuote(triggerFifo)} || true`,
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
      await sendFifo(triggerFifo, "release");
      const result = await run;
      expect(result.exitCode).toBe(0);
      expect(combined(events, "stdout")).toBe(expectedStdout);
      expect(combined(events, "stderr")).toBe(expectedStderr);
      expect(result.stdout).toBe(expectedStdout);
      expect(result.stderr).toBe(expectedStderr);
    } finally {
      if (!settled) {
        runner.killAll();
        await run.catch(() => undefined);
      }
    }
  }, 30_000);

  it("drains more than 64 KiB in bounded chunks when the tail is backed off at exit", async () => {
    const root = await createRoot("paperclip-log-tail-large-finish-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const startFifo = path.join(root, "start.fifo");
    const writtenFifo = path.join(root, "written.fifo");
    const exitFifo = path.join(root, "exit.fifo");
    await Promise.all([createFifo(startFifo), createFifo(writtenFifo), createFifo(exitFifo)]);
    const ticks: Tick[] = [];
    const events: LogEvent[] = [];
    const waiter = createWaiter();
    const runner = createLocalRunner(ticks, () => waiter.wake(), () => waiter.wake());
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
    const lineCount = 1600;
    const expectedStderr = Array.from(
      { length: lineCount },
      (_, index) => `stderr-line-${String(index).padStart(5, "0")}-0123456789abcdefghijklmnopqrstuvwxyz\n`,
    ).join("");
    expect(Buffer.byteLength(expectedStderr, "utf8")).toBeGreaterThan(64 * 1024);
    const script = [
      `read -r _ < ${shellQuote(startFifo)} || true`,
      `for ((i = 0; i < ${lineCount}; i += 1)); do`,
      "  printf 'stderr-line-%05d-0123456789abcdefghijklmnopqrstuvwxyz\\n' \"$i\"",
      "done >&2",
      `printf 'written\\n' > ${shellQuote(writtenFifo)}`,
      `read -r _ < ${shellQuote(exitFifo)} || true`,
    ].join("\n");

    const run = runAdapterExecutionTargetProcess(
      "run-log-tail-large-finish",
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
    let writtenRead: Promise<string> | null = null;
    try {
      await waiter.waitUntil(
        () => (ticks.length >= 5 && ticks[4]!.finishedAt !== null) || settled,
        20_000,
        "the tail did not finish five quiet reads before the burst",
      );
      expect(settled).toBe(false);
      const gaps = ticks.slice(1, 5).map((tick, index) => tick.startedAt - ticks[index]!.startedAt);
      const backedOff = gaps[2]! > gaps[0]! * 2 && gaps[3]! > gaps[0]! * 2;

      writtenRead = readFile(writtenFifo, "utf8");
      await sendFifo(startFifo, "write");
      await writtenRead;

      if (backedOff) {
        // The next tail read is still a full backoff interval away; exit now so
        // the unread burst reaches finish() in one piece.
        await sendFifo(exitFifo, "exit");
      } else {
        // A busy tail drains the burst while the command is still alive.
        await waiter.waitUntil(
          () => combined(events, "stderr") === expectedStderr || settled,
          20_000,
          "the burst did not stream before exit",
        );
        await sendFifo(exitFifo, "exit");
      }
      const result = await run;
      expect(result.exitCode).toBe(0);
      expect(result.stderr).toBe(expectedStderr);
      expect(combined(events, "stderr")).toBe(expectedStderr);
      const stderrChunks = events.filter((event) => event.stream === "stderr").map((event) => event.chunk);
      for (const chunk of stderrChunks) {
        expect(Buffer.byteLength(chunk, "utf8")).toBeLessThanOrEqual(64 * 1024);
      }
      expect(stderrChunks.length).toBeGreaterThan(1);
    } finally {
      if (!settled) {
        runner.killAll();
        await run.catch(() => undefined);
      }
    }
  }, 30_000);
  it("delivers a completed turn log and usage checkpoint when the worker is lost inside the backoff window", async () => {
    const root = await createRoot("paperclip-log-tail-worker-loss-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const turnFifo = path.join(root, "turn.fifo");
    await createFifo(turnFifo);
    const ticks: Tick[] = [];
    const baseRunner = createLocalRunner(ticks);
    const runner = {
      ...baseRunner,
      execute: async (request: Parameters<CommandManagedRuntimeRunner["execute"]>[0]) => {
        const script = request.args?.[1] ?? "";
        if (script.includes("__PAPERCLIP_RUN_LOG_")) return baseRunner.execute(request);
        await baseRunner.execute(request);
        throw new Error("worker lost after the turn completed");
      },
    };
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
    const traceLine = JSON.stringify({ type: "message", role: "assistant", content: "turn-complete-trace" });
    const usageLine = JSON.stringify({
      type: "agent_end",
      model: "pi-fixture",
      usage: { inputTokens: 120, outputTokens: 45, costUsd: 0.42 },
    });
    const script = [
      `read -r _ < ${shellQuote(turnFifo)} || true`,
      `printf '%s\\n' ${shellQuote(traceLine)}`,
      `printf '%s\\n' ${shellQuote(usageLine)}`,
    ].join("\n");
    const events: LogEvent[] = [];
    const checkpoints: AdapterUsageCheckpoint[] = [];
    const createPiLikeParser = () => {
      let usage = { inputTokens: 0, outputTokens: 0 };
      let costUsd: number | null = null;
      let sawAgentEnd = false;
      return (records: string): AdapterUsageCheckpoint => {
        for (const line of records.split("\n").filter(Boolean)) {
          const record = JSON.parse(line) as {
            type?: string;
            usage?: { inputTokens?: number; outputTokens?: number; costUsd?: number };
          };
          if (record.usage) {
            usage = {
              inputTokens: record.usage.inputTokens ?? usage.inputTokens,
              outputTokens: record.usage.outputTokens ?? usage.outputTokens,
            };
            if (typeof record.usage.costUsd === "number") costUsd = record.usage.costUsd;
          }
          if (record.type === "agent_end") sawAgentEnd = true;
        }
        return { usage, costUsd, complete: sawAgentEnd };
      };
    };
    const accountingLog = createUsageCheckpointLog(
      async (stream, chunk) => {
        events.push({ stream, chunk });
      },
      async (receipt) => {
        checkpoints.push(receipt);
      },
      createPiLikeParser(),
    );
    const run = runAdapterExecutionTargetProcess(
      "run-log-tail-worker-loss",
      target,
      "/bin/bash",
      ["-c", script],
      {
        cwd: root,
        env: {},
        timeoutSec: 25,
        graceSec: 1,
        runLogTail: factory,
        onLog: accountingLog,
      },
    );
    const rejection = expect(run).rejects.toThrow("worker lost after the turn completed");
    try {
      await new Promise((resolve) => {
        const deadline = Date.now() + 20_000;
        const check = () => {
          if (ticks.length >= 3 && ticks[2]!.finishedAt !== null) return resolve(undefined);
          if (Date.now() >= deadline) throw new Error("the tail did not back off to two seconds");
          setTimeout(check, 10);
        };
        check();
      });
      // The next quiet read is a full two-second backoff away. Complete the
      // turn and lose the worker now; durable delivery must not wait for it.
      await sendFifo(turnFifo, "turn-complete");
      await rejection;
      expect(combined(events, "stdout")).toContain(traceLine);
      expect(combined(events, "stdout")).toContain(usageLine);
      expect(checkpoints.at(-1)).toMatchObject({ costUsd: 0.42, complete: true });
    } finally {
      baseRunner.killAll();
      await run.catch(() => undefined);
    }
  }, 30_000);

  it("propagates a sink rejection and keeps the rejected bytes deliverable", async () => {
    const root = await createRoot("paperclip-log-tail-sink-error-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const runner = createLocalRunner();
    const factory = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: root,
      logsDir,
      shellCommand: "bash",
      pollIntervalMs: 60_000,
    });
    const events: LogEvent[] = [];
    let attempts = 0;
    const sink: SandboxRunLogSink = async (stream, chunk) => {
      attempts += 1;
      if (attempts === 1) throw new Error("sink unavailable");
      events.push({ stream, chunk });
    };
    const script = "printf 'sink-out\\n'; printf 'sink-err\\n' >&2";
    const { handle, result } = await runWrappedCommand(runner, factory, root, script, sink);
    try {
      await expect(handle.finish({ stdout: result.stdout, stderr: result.stderr })).rejects.toThrow("sink unavailable");
      await handle.finish({ stdout: result.stdout, stderr: result.stderr });
      expect(combined(events, "stdout")).toBe("sink-out\n");
      expect(combined(events, "stderr")).toBe("sink-err\n");
    } finally {
      runner.killAll();
    }
  }, 30_000);

  it("bounds every emission at 64 KiB when a four-byte character crosses the read boundary", async () => {
    const root = await createRoot("paperclip-log-tail-unicode-cap-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const runner = createLocalRunner();
    const factory = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: root,
      logsDir,
      shellCommand: "bash",
      pollIntervalMs: 60_000,
    });
    const events: LogEvent[] = [];
    const sink: SandboxRunLogSink = async (stream, chunk) => {
      events.push({ stream, chunk });
    };
    const prefixBytes = 64 * 1024 - 3;
    const suffixBytes = 64 * 1024 - 1;
    const expected = `${"a".repeat(prefixBytes)}\u{1F600}${"b".repeat(suffixBytes)}`;
    const script = [
      `head -c ${prefixBytes} /dev/zero | tr '\\0' a`,
      `printf '😀'`,
      `head -c ${suffixBytes} /dev/zero | tr '\\0' b`,
    ].join("\n");
    const { handle, result } = await runWrappedCommand(runner, factory, root, script, sink);
    try {
      await handle.finish({ stdout: result.stdout, stderr: result.stderr });
      expect(combined(events, "stdout")).toBe(expected);
      for (const event of events) {
        expect(Buffer.byteLength(event.chunk, "utf8")).toBeLessThanOrEqual(64 * 1024);
      }
    } finally {
      runner.killAll();
    }
  }, 30_000);

  it("emits interleaved stdout and stderr writes in producer order", async () => {
    const root = await createRoot("paperclip-log-tail-mixed-order-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const runner = createLocalRunner();
    const factory = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: root,
      logsDir,
      shellCommand: "bash",
      pollIntervalMs: 60_000,
    });
    const events: LogEvent[] = [];
    const sink: SandboxRunLogSink = async (stream, chunk) => {
      events.push({ stream, chunk });
    };
    const script = [
      "printf 'out-1\\n'",
      "sleep 0.02",
      "printf 'err-1\\n' >&2",
      "sleep 0.02",
      "printf 'out-2\\n'",
      "sleep 0.02",
      "printf 'err-2\\n' >&2",
    ].join("\n");
    const { handle, result } = await runWrappedCommand(runner, factory, root, script, sink);
    try {
      await handle.finish({ stdout: result.stdout, stderr: result.stderr });
      expect(result.stdout).toBe("out-1\nout-2\n");
      expect(result.stderr).toBe("err-1\nerr-2\n");
      const ordered = events.flatMap((event) =>
        event.chunk.split("\n").filter(Boolean).map((line) => `${event.stream}:${line}`),
      );
      expect(ordered).toEqual(["stdout:out-1", "stderr:err-1", "stdout:out-2", "stderr:err-2"]);
    } finally {
      runner.killAll();
    }
  }, 30_000);

  it("tails sandbox run log chunks with event-journal byte offsets and dedupes the final batch", async () => {
    const root = await createRoot("paperclip-log-tail-event-offsets-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const eventsLog = path.posix.join(logsDir, "run-1-events.log");
    const gateFifo = path.join(root, "gate.fifo");
    await createFifo(gateFifo);
    await mkdir(logsDir, { recursive: true });
    await writeFile(eventsLog, "");

    const stdoutText = "stdout-abc\n";
    const stderrText = "stderr-xyz\n";
    const baseRunner = createLocalRunner();
    const requests: Array<Parameters<CommandManagedRuntimeRunner["execute"]>[0]> = [];
    const runner = {
      ...baseRunner,
      execute: async (request: Parameters<CommandManagedRuntimeRunner["execute"]>[0]) => {
        requests.push(request);
        return baseRunner.execute(request);
      },
    };
    const factory = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: root,
      logsDir,
      pollIntervalMs: 1,
      maxChunkBytesPerTick: 7,
      tickTimeoutMs: 50,
    });
    const handle = factory.create();
    const events: LogEvent[] = [];
    const waiter = createWaiter();
    const script = [
      `exec 3<> ${shellQuote(gateFifo)}`,
      "printf 'stdo'",
      "read -r _ <&3",
      "printf 'stde' >&2",
      "read -r _ <&3",
      "printf 'ut-a'",
      "read -r _ <&3",
      "printf 'rr-x' >&2",
      "read -r _ <&3",
      "printf 'bc\\n'",
      "read -r _ <&3",
      "printf 'yz\\n' >&2",
      "read -r _ <&3",
    ].join("\n");
    const wrapped = handle.wrapCommand("/bin/sh", ["-c", script]);
    let releases = 0;
    try {
      const run = runner.execute({
        command: wrapped.command,
        args: wrapped.args,
        cwd: root,
        env: {},
        timeoutMs: 20_000,
      });
      const deadline = Date.now() + 5_000;
      while (Date.now() < deadline) {
        const existing = await readFile(eventsLog, "utf8");
        if (existing.split("\n").filter(Boolean).length >= 1) break;
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      handle.start(async (stream, chunk) => {
        events.push({ stream, chunk });
        if (releases < 6) {
          releases += 1;
          await sendFifo(gateFifo, "next");
        }
        waiter.wake();
      });
      const result = await run;
      expect(result.stdout).toBe(stdoutText);
      expect(result.stderr).toBe(stderrText);
      await handle.finish({ stdout: stdoutText, stderr: stderrText });

      expect(combined(events, "stdout")).toBe(stdoutText);
      expect(combined(events, "stderr")).toBe(stderrText);
      const lines = (await readFile(eventsLog, "utf8")).split("\n").filter(Boolean);
      expect(lines).toHaveLength(6);
      const expectedOffsets: number[] = [];
      let cursor = 0;
      for (const line of lines) {
        expectedOffsets.push(cursor + 1);
        cursor += Buffer.byteLength(`${line}\n`, "utf8");
      }
      const requestedOffsets: number[] = [];
      const tailRequests = requests.filter((request) =>
        (request.args?.[1] ?? "").includes("__PAPERCLIP_RUN_LOG_EVENTS__"));
      for (const request of tailRequests) {
        const scriptText = request.args?.[1] ?? "";
        for (const line of scriptText.split("\n")) {
          if (!line.includes("-events.log") || !line.includes("tail -c +")) continue;
          const match = line.match(/tail -c \+(\d+) /);
          if (match) requestedOffsets.push(Number(match[1]));
        }
      }
      expect(requestedOffsets.slice(0, lines.length)).toEqual(expectedOffsets);
      for (const request of tailRequests) {
        expect(request).toMatchObject({
          command: "sh",
          cwd: root,
          env: { PAPERCLIP_SANDBOX_EXEC_CHANNEL: "bridge" },
          timeoutMs: 50,
        });
      }
    } finally {
      runner.killAll();
    }
  }, 30_000);

  it("emits only the unstreamed final suffix when the tail loop stops early", async () => {
    const root = await createRoot("paperclip-log-tail-unstreamed-suffix-");
    const logsDir = path.posix.join(root, ".paperclip-runtime", "bridge", "logs");
    const eventsLog = path.posix.join(logsDir, "run-1-events.log");
    const gateFifo = path.join(root, "gate.fifo");
    await createFifo(gateFifo);

    const finalStdout = "prefix suffix\n";
    const events: LogEvent[] = [];
    const waiter = createWaiter();
    const baseRunner = createLocalRunner();
    let tickExecutions = 0;
    let failedTicks = 0;
    const runner = {
      ...baseRunner,
      execute: async (request: Parameters<CommandManagedRuntimeRunner["execute"]>[0]) => {
        const scriptText = request.args?.[1] ?? "";
        if (scriptText.includes("__PAPERCLIP_RUN_LOG_EVENTS__")) {
          tickExecutions += 1;
          if (tickExecutions > 1) {
            failedTicks += 1;
            return {
              exitCode: 1,
              signal: null,
              timedOut: false,
              stdout: "",
              stderr: "tail failed",
              pid: null,
              startedAt: new Date().toISOString(),
            };
          }
        }
        return baseRunner.execute(request);
      },
    };
    const factory = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: root,
      logsDir,
      pollIntervalMs: 1,
      maxChunkBytesPerTick: 10,
      tickTimeoutMs: 50,
      maxConsecutiveFailures: 1,
    });
    const handle = factory.create();
    const script = [
      `exec 3<> ${shellQuote(gateFifo)}`,
      "printf 'prefix '",
      "read -r _ <&3",
      "printf 'suffix\\n'",
    ].join("\n");
    const wrapped = handle.wrapCommand("/bin/sh", ["-c", script]);
    try {
      const run = runner.execute({
        command: wrapped.command,
        args: wrapped.args,
        cwd: root,
        env: {},
        timeoutMs: 20_000,
      });
      const deadline = Date.now() + 5_000;
      while (Date.now() < deadline) {
        const existing = await readFile(eventsLog, "utf8").catch(() => "");
        if (existing.split("\n").filter(Boolean).length >= 2) break;
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      handle.start(async (stream, chunk) => {
        events.push({ stream, chunk });
        waiter.wake();
      });
      await waiter.waitUntil(
        () => combined(events, "stdout") === "prefix ",
        20_000,
        "the tail did not emit the prefix before its loop stopped",
      );
      const failureDeadline = Date.now() + 5_000;
      while (failedTicks === 0 && Date.now() < failureDeadline) {
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      expect(failedTicks).toBeGreaterThan(0);
      await new Promise((resolve) => setTimeout(resolve, 20));

      await sendFifo(gateFifo, "release");
      const result = await run;
      expect(result.stdout).toBe(finalStdout);
      await handle.finish({ stdout: result.stdout, stderr: result.stderr });

      expect(combined(events, "stdout")).toBe(finalStdout);
      expect(events.filter((event) => event.stream === "stdout").map((event) => event.chunk).join("|"))
        .toBe("prefix |suffix\n");
      expect(combined(events, "stderr")).toContain("Run log streaming degraded");
    } finally {
      baseRunner.killAll();
    }
  }, 30_000);

});
