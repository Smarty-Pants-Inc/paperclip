import { execFileSync, spawn } from "node:child_process";
import { closeSync, mkdtempSync, openSync, rmSync, writeSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { startEventLoopStallMonitor, type EventLoopStall } from "./event-loop-stall-monitor.js";

// Fork suite. A server that waits in one blocking call cannot say afterwards which one it was. The stall line names it.
// Real calls on real files: only the monitor's two times are shorter than in the server.
const onLinux = process.platform === "linux" ? it : it.skip;

describe("the stall line names what the main thread waited for (fork)", () => {
  const ends: Array<() => void> = [];
  afterEach(() => { while (ends.length) ends.pop()!(); });
  const pause = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

  async function stallDuring(block: () => void) {
    const stalls: EventLoopStall[] = [];
    const monitor = startEventLoopStallMonitor({ log: stall => stalls.push(stall), intervalMs: 50, thresholdMs: 500 });
    ends.push(monitor.stop);
    await pause(1_000);
    stalls.length = 0;
    block();
    for (let tries = 0; tries < 200 && stalls.length === 0; tries += 1) await pause(20);
    return stalls[0]!;
  }

  onLinux("a pipe whose reader fell behind, as the reader of the log can", async () => {
    const directory = mkdtempSync(join(tmpdir(), "stall-waits-"));
    ends.push(() => rmSync(directory, { recursive: true, force: true }));
    const pipe = join(directory, "log");
    execFileSync("mkfifo", [pipe]);
    const reader = spawn("sh", ["-c", 'exec 3<"$1"; sleep 1.5; cat <&3 >/dev/null', "reader", pipe], { stdio: "ignore" });
    ends.push(() => { reader.kill(); });
    const stall = await stallDuring(() => {
      const descriptor = openSync(pipe, "w");
      try { writeSync(descriptor, Buffer.alloc(300_000)); } finally { closeSync(descriptor); }
    });
    process.stderr.write(`[stall waits] ${JSON.stringify({ likelyCause: stall.likelyCause, stallMs: stall.stallMs, waits: stall.waits.map(wait => ({ ...wait, file: wait.file?.split("/").pop() })) })}\n`);
    expect(stall.likelyCause).toBe("blocked_off_cpu");
    expect(stall.waits[0]).toMatchObject({ file: pipe });
    expect(stall.waits[0]!.samples).toBeGreaterThan(5);
  }, 30_000);

  onLinux("says that the main thread computed when it did", async () => {
    const stall = await stallDuring(() => { const until = Date.now() + 1_200; while (Date.now() < until); });
    expect(stall.likelyCause).toBe("main_thread_cpu");
    expect(stall.waits[0]).toMatchObject({ at: "running", syscall: null, file: null });
  }, 30_000);

  onLinux("leaves nothing of an earlier wait in the next line", async () => {
    await stallDuring(() => { execFileSync("sleep", ["1"]); });
    const stall = await stallDuring(() => { const until = Date.now() + 1_200; while (Date.now() < until); });
    expect(stall.waits.every(wait => wait.at === "running")).toBe(true);
  }, 30_000);
});
