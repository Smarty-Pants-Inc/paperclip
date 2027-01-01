import { execFileSync, spawn, spawnSync } from "node:child_process";
import { closeSync, mkdirSync, mkdtempSync, openSync, rmSync, writeSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import pino from "pino";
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

  /** A pipe of this name whose reader opens it and then reads nothing for a while. */
  function pipeWithSlowReader(folder: string, name: string) {
    const directory = join(mkdtempSync(join(tmpdir(), "stall-waits-")), folder), pipe = join(directory, name);
    ends.push(() => rmSync(join(directory, ".."), { recursive: true, force: true }));
    mkdirSync(directory);
    execFileSync("mkfifo", [pipe]);
    const reader = spawn("sh", ["-c", 'exec 3<"$1"; sleep 1.5; cat <&3 >/dev/null', "reader", pipe], { stdio: "ignore" });
    ends.push(() => { reader.kill(); });
    return pipe;
  }

  const stallOnPipe = (folder: string, name: string) => {
    const pipe = pipeWithSlowReader(folder, name);
    return stallDuring(() => {
      const descriptor = openSync(pipe, "w");
      try { writeSync(descriptor, Buffer.alloc(300_000)); } finally { closeSync(descriptor); }
    });
  };

  onLinux("a pipe whose reader fell behind, as the reader of the log can", async () => {
    const stall = await stallOnPipe("logs", "log");
    process.stderr.write(`[stall waits] ${JSON.stringify({ likelyCause: stall.likelyCause, stallMs: stall.stallMs, waits: stall.waits })}\n`);
    expect(stall.likelyCause).toBe("blocked_off_cpu");
    expect(stall.waits[0]).toMatchObject({ file: "pipe" });
    expect(stall.waits[0]!.samples).toBeGreaterThan(5);
  }, 30_000);

  // Another process, because this one's output is the test's own. It opens its output anew, so that a write to it waits.
  onLinux("the process's own output, when whoever reads the log falls behind", async () => {
    const pipe = pipeWithSlowReader("logs", "log");
    const script = `import { closeSync, openSync, writeSync } from "node:fs";
      import { startEventLoopStallMonitor } from ${JSON.stringify(new URL("./event-loop-stall-monitor.ts", import.meta.url).href)};
      startEventLoopStallMonitor({ log: stall => { writeSync(2, JSON.stringify(stall)); process.exit(0); }, intervalMs: 50, thresholdMs: 500 });
      setTimeout(() => { closeSync(1); openSync(${JSON.stringify(pipe)}, "w"); writeSync(1, Buffer.alloc(300_000)); }, 1_000);
      setTimeout(() => {}, 20_000);`;
    const { stderr } = spawnSync(process.execPath, ["--import", "tsx", "--input-type=module", "-e", script],
      { encoding: "utf8", cwd: fileURLToPath(new URL("..", import.meta.url)) });
    expect((JSON.parse(stderr) as EventLoopStall).waits[0]).toMatchObject({ file: "log output" });
  }, 60_000);

  // A name can hold a person's words or a key. The line says which kind of file it was, in words of its own.
  onLinux.each([
    ["control-plane-state.json", "state file"],
    [".control-plane-state.json.0b6f9d0e-5f43-4c7e-8b61-3f0f7d1f2a11.tmp", "state file"],
    ["Avery asked for the March ledger", "pipe"],
  ])("writes nothing that stands in a file's or a folder's name: %s", async (name, file) => {
    const stall = await stallOnPipe("key tok_made_up of Avery's bank", name);
    expect(stall.waits[0]).toMatchObject({ file });
    // The whole line, as the server's logger writes it.
    const lines: string[] = [];
    pino({}, { write: (line: string) => { lines.push(line); } }).warn({ eventLoopStall: stall }, "event loop blocked");
    expect(lines[0]).toContain("eventLoopStall");
    for (const word of ["Avery", "ledger", "tok_made_up", "bank", "stall-waits-", ".json", "0b6f9d0e", "/"]) expect(lines[0]).not.toContain(word);
  }, 30_000);

  // The first argument of other calls is a number, too, and can equal that of an open file: a child's, a count, a length.
  onLinux("names no file for a call that takes none", async () => {
    const stall = await stallDuring(() => { Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 1_200); });
    expect(stall.likelyCause).toBe("blocked_off_cpu");
    expect(stall.waits.length).toBeGreaterThan(0);
    for (const wait of stall.waits) expect(wait.file).toBeNull();
    const child = await stallDuring(() => { execFileSync("sleep", ["1.2"]); });
    expect(child.likelyCause).toBe("blocked_off_cpu");
    expect(child.waits.length).toBeGreaterThan(0);
    for (const wait of child.waits) expect(wait.file, JSON.stringify(child.waits)).toBeNull();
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
