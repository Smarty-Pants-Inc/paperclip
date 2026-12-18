// Fork suite. Before the system saves the files of a run whose predecessor's Runner could not be retired,
// the reopened sandbox must prove that every Runner recorded on it, and every tool it started, is gone.
// A resume can bring a stopped Runner back, so the proof is a new boot since each Runner started.
// Real processes and real files: a sandbox directory driven through the same command runner shape the
// remote sandbox uses, and a real writer process that keeps writing while the proof is asked.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { sandboxRunnersEndedByNewBoot } from "./sandbox-runner-port-holders.js";

const exec = promisify(execFile);

describe("a reopened sandbox proves its Runners ended before their files are saved (fork)", () => {
  let root: string;
  let runtimeRoot: string;
  const writers: ChildProcess[] = [];
  beforeEach(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "boot-proof-"));
    runtimeRoot = path.join(root, ".paperclip-runtime", "paperclip-runner");
    await fs.mkdir(path.join(runtimeRoot, "sessions"), { recursive: true });
  });
  afterEach(async () => {
    for (const writer of writers.splice(0)) if (writer.exitCode === null && writer.signalCode === null) {
      const exited = new Promise(done => writer.once("exit", done));
      writer.kill("SIGKILL");
      await exited;
    }
    await fs.rm(root, { recursive: true, force: true });
  });

  /** The sandbox's command runner: commands run in the sandbox directory, as on the remote allocation. */
  const runner: CommandManagedRuntimeRunner = {
    execute: async input => {
      try {
        const result = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? root, env: { ...process.env, ...input.env },
          timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024 });
        return { exitCode: 0, stdout: result.stdout, stderr: result.stderr, timedOut: false, signal: null, pid: process.pid,
          startedAt: new Date().toISOString() };
      } catch (error) {
        const failed = error as { code?: number; stdout?: string; stderr?: string };
        return { exitCode: typeof failed.code === "number" ? failed.code : 1, stdout: failed.stdout ?? "", stderr: failed.stderr ?? "",
          timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
      }
    },
  };
  const currentBoot = async () => (await fs.readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim();
  const startTicks = async (pid: number) => {
    const stat = await fs.readFile(`/proc/${pid}/stat`, "utf8");
    return stat.slice(stat.lastIndexOf(") ") + 2).trim().split(/\s+/)[19]!;
  };
  /** A session's Runner identity, as the Runner writes it: nonce, pid, start time, Runner id, boot fingerprint. */
  async function recordRunner(input: { pid: number; fingerprint: string | null; session?: string }) {
    const directory = path.join(runtimeRoot, "sessions", input.session ?? randomUUID().replaceAll("-", ""), "runner");
    await fs.mkdir(directory, { recursive: true });
    const runnerInstanceId = randomUUID();
    await fs.writeFile(path.join(directory, "runner-process.identity"),
      [`nonce${randomUUID().replaceAll("-", "")}`, String(input.pid), new Date().toISOString(), runnerInstanceId,
        ...(input.fingerprint ? [input.fingerprint] : [])].join("\n") + "\n");
    await fs.writeFile(path.join(directory, "runner-state.json"), JSON.stringify({ runId: randomUUID(), runnerInstanceId,
      outbox: [], pendingTerminalDelivery: null }));
  }
  /** A real process that keeps writing into the workspace, as the predecessor's Runner or one of its tools.
   * It reports each write on stdout, so a test waits on the write itself. */
  async function survivingWriter() {
    const target = path.join(root, "notes.txt");
    const writer = spawn(process.execPath, ["-e",
      `const fs=require("fs");let n=0;setInterval(()=>{fs.appendFileSync(${JSON.stringify(target)},"line "+n+"\\n");process.stdout.write("wrote "+(n++)+"\\n")},20);`],
      { stdio: ["ignore", "pipe", "ignore"] });
    writers.push(writer);
    await nextWrite(writer);
    return writer;
  }
  const nextWrite = (writer: ChildProcess) => new Promise<void>((done, failed) => {
    writer.stdout!.once("data", () => done());
    writer.once("error", failed);
  });
  const otherBoot = (boot: string) => {
    const flipped = boot[0] === "0" ? "1" : "0";
    return flipped + boot.slice(1);
  };

  it("refuses while the predecessor's Runner is still writing on the current boot", async () => {
    const writer = await survivingWriter();
    await recordRunner({ pid: writer.pid!, fingerprint: `linux:${await currentBoot()}:${await startTicks(writer.pid!)}` });
    const before = (await fs.stat(path.join(root, "notes.txt"))).size;
    expect(await sandboxRunnersEndedByNewBoot(runner, runtimeRoot)).toBe(false);
    // The writer is still writing after the answer: saving now would capture files that are changing.
    await nextWrite(writer);
    expect((await fs.stat(path.join(root, "notes.txt"))).size).toBeGreaterThan(before);
  });

  it("refuses when the Runner's process is gone but the boot is the same: a tool it started may still write", async () => {
    const writer = await survivingWriter();
    const fingerprint = `linux:${await currentBoot()}:${await startTicks(writer.pid!)}`;
    const exited = new Promise(done => writer.once("exit", done));
    writer.kill("SIGKILL");
    await exited;
    await recordRunner({ pid: writer.pid!, fingerprint });
    expect(await sandboxRunnersEndedByNewBoot(runner, runtimeRoot)).toBe(false);
  });

  it("passes when every recorded Runner started on an earlier boot", async () => {
    const boot = await currentBoot();
    await recordRunner({ pid: 4_000_000, fingerprint: `linux:${otherBoot(boot)}:123456` });
    await recordRunner({ pid: 4_000_001, fingerprint: `linux:${otherBoot(boot)}:654321` });
    expect(await sandboxRunnersEndedByNewBoot(runner, runtimeRoot)).toBe(true);
  });

  it.each([
    ["one Runner started on the current boot", "current"],
    ["one Runner's identity has no boot", "no_fingerprint"],
    ["one Runner's identity cannot be read", "malformed"],
  ] as const)("refuses when %s, even beside Runners of an earlier boot", async (_label, odd) => {
    const boot = await currentBoot();
    await recordRunner({ pid: 4_000_000, fingerprint: `linux:${otherBoot(boot)}:123456` });
    if (odd === "current") await recordRunner({ pid: process.pid, fingerprint: `linux:${boot}:${await startTicks(process.pid)}` });
    if (odd === "no_fingerprint") await recordRunner({ pid: 4_000_002, fingerprint: null });
    if (odd === "malformed") {
      const directory = path.join(runtimeRoot, "sessions", "brokensession", "runner");
      await fs.mkdir(directory, { recursive: true });
      await fs.writeFile(path.join(directory, "runner-process.identity"), "not an identity\n");
    }
    expect(await sandboxRunnersEndedByNewBoot(runner, runtimeRoot)).toBe(false);
  });

  it("refuses when no Runner is recorded at all: nothing proves the predecessor ended", async () => {
    expect(await sandboxRunnersEndedByNewBoot(runner, runtimeRoot)).toBe(false);
    await fs.rm(path.join(runtimeRoot, "sessions"), { recursive: true });
    expect(await sandboxRunnersEndedByNewBoot(runner, runtimeRoot)).toBe(false);
  });
});
