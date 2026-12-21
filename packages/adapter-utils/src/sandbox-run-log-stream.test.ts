import { afterEach, describe, expect, it, vi } from "vitest";
import { createSandboxRunLogTailFactory } from "./sandbox-run-log-stream.js";

const QUIET_TICK_OUTPUT = [
  "__PAPERCLIP_RUN_LOG_STDOUT__",
  "__PAPERCLIP_RUN_LOG_STDERR__",
  "__PAPERCLIP_RUN_LOG_END__",
  "",
].join("\n");

const BYTES_TICK_OUTPUT = [
  "__PAPERCLIP_RUN_LOG_STDOUT__",
  Buffer.from("x", "utf8").toString("base64"),
  "__PAPERCLIP_RUN_LOG_STDERR__",
  "__PAPERCLIP_RUN_LOG_END__",
  "",
].join("\n");

function tickResult(stdout: string) {
  return {
    exitCode: 0,
    signal: null,
    timedOut: false,
    stdout,
    stderr: "",
    pid: null,
    startedAt: new Date().toISOString(),
  };
}

async function advanceInSteps(totalMs: number, stepMs = 250): Promise<void> {
  for (let elapsed = 0; elapsed < totalMs; elapsed += stepMs) {
    await vi.advanceTimersByTimeAsync(stepMs);
  }
}

describe("sandbox run-log tail cadence", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("backs off quiet polls from 250 ms to a 2 s cap", async () => {
    vi.useFakeTimers();
    const originMs = Date.now();
    const callTimesMs: number[] = [];
    const runner = {
      execute: vi.fn(async () => {
        callTimesMs.push(Date.now() - originMs);
        return tickResult(QUIET_TICK_OUTPUT);
      }),
    };
    const tail = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: "/workspace",
      logsDir: "/workspace/.paperclip-runtime/codex/paperclip-bridge/queue/logs",
    }).create();

    tail.start(async () => {});
    try {
      await advanceInSteps(60_000);
      const gapsMs = callTimesMs.slice(1).map((time, index) => time - callTimesMs[index]!);

      expect(callTimesMs[0]).toBe(250);
      expect(callTimesMs).toHaveLength(32);
      expect(gapsMs.slice(0, 3)).toEqual([500, 1_000, 2_000]);
      expect(gapsMs.slice(3).every((gap) => gap === 2_000)).toBe(true);
      expect(callTimesMs[callTimesMs.length - 1]).toBe(59_750);
    } finally {
      await tail.abort();
    }
  });

  it("resets the back-off to 250 ms when a tick returns new bytes", async () => {
    vi.useFakeTimers();
    const originMs = Date.now();
    const callTimesMs: number[] = [];
    let calls = 0;
    const runner = {
      execute: vi.fn(async () => {
        calls += 1;
        callTimesMs.push(Date.now() - originMs);
        return tickResult(calls === 4 ? BYTES_TICK_OUTPUT : QUIET_TICK_OUTPUT);
      }),
    };
    const tail = createSandboxRunLogTailFactory({
      runner,
      remoteCwd: "/workspace",
      logsDir: "/workspace/.paperclip-runtime/codex/paperclip-bridge/queue/logs",
    }).create();

    tail.start(async () => {});
    try {
      await advanceInSteps(4_000);
      const gapsMs = callTimesMs.slice(1).map((time, index) => time - callTimesMs[index]!);

      expect(callTimesMs).toEqual([250, 750, 1_750, 3_750, 4_000]);
      expect(gapsMs).toEqual([500, 1_000, 2_000, 250]);
    } finally {
      await tail.abort();
    }
  });
});
