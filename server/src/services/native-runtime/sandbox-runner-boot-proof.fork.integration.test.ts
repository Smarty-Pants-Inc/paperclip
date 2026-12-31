// Fork suite. Before the system saves the files of a run whose predecessor's Runner could not be retired,
// the reopened sandbox must prove that every Runner recorded on it, and every tool it started, is gone.
// A resume can bring a stopped Runner back, so the proof is a new boot since each Runner started.
// Real processes and real files: a sandbox directory driven through the same command runner shape the
// remote sandbox uses, and a real writer process that keeps writing while the proof is asked.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync, readlinkSync, realpathSync } from "node:fs";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { activityLog, agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues,
  nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { logger } from "../../middleware/logger.js";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { crashedTurn, goOnFromCrashedTurn } from "./last-saved-turn.fork.js";
import { retireSandboxRunnerPortHolders, sandboxRunnerLineageEnded, sandboxRunnersEndedByNewBoot } from "./sandbox-runner-port-holders.js";

// The reap runs the built runnerd, as the existing fork suite for the relaunch-to-save proof does.
const describeWithRunnerd = process.platform === "linux" && existsSync(defaultCapabilityRunnerdBinary()) ? describe : describe.skip;

const exec = promisify(execFile);
/** The mark this suite's sandboxes put in the environment of every process they start. */
const SANDBOX_MARK_NAME = "PAPERCLIP_TEST_SANDBOX";
const SANDBOX_MARK = randomUUID();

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

  /** The sandbox's command runner: commands run in the sandbox directory, as on the remote allocation. Every process
   * the sandbox starts carries the sandbox's mark in its environment, wherever it later works. */
  const runner: CommandManagedRuntimeRunner = {
    execute: async input => {
      try {
        const result = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? root,
          env: { ...process.env, ...input.env, [SANDBOX_MARK_NAME]: SANDBOX_MARK },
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
  async function recordRunner(input: { pid: number; fingerprint: string | null; session?: string; runId?: string; runnerInstanceId?: string }) {
    const directory = path.join(runtimeRoot, "sessions", input.session ?? randomUUID().replaceAll("-", ""), "runner");
    await fs.mkdir(directory, { recursive: true });
    const runnerInstanceId = input.runnerInstanceId ?? randomUUID();
    await fs.writeFile(path.join(directory, "runner-process.identity"),
      [`nonce${randomUUID().replaceAll("-", "")}`, String(input.pid), new Date().toISOString(), runnerInstanceId,
        ...(input.fingerprint ? [input.fingerprint] : [])].join("\n") + "\n");
    await fs.writeFile(path.join(directory, "runner-state.json"), JSON.stringify({ runId: input.runId ?? randomUUID(), runnerInstanceId,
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

  // Boat's stop and resume keeps the boot, so a resumed sandbox never shows a new boot by itself. Without one,
  // each Runner of an ended run is stopped by its exact identity, and runnerd's own `reap-lineage` stops what its
  // journal recorded and proves it gone. Each sandbox is a real process tree under an init that adopts its
  // orphans, as a sandbox's init does; the reap runs the built runnerd, as the remote sandbox does.
  // A reap that a machine orphan refuses runs again (`sandboxRunner` below), so a case can take longer.
  describeWithRunnerd("without a new boot, an ended run's Runner is stopped and its recorded lineage reaped first", { timeout: 120_000 }, () => {
    let db: ReturnType<typeof createDb>;
    let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
    const inits: number[] = [];
    beforeAll(async () => {
      database = await startEmbeddedPostgresTestDatabase("sandbox-runner-lineage-");
      db = createDb(database.connectionString);
    }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
    beforeEach(async () => {
      await fs.mkdir(path.join(runtimeRoot, "bin"), { recursive: true });
      await fs.copyFile(defaultCapabilityRunnerdBinary(), path.join(runtimeRoot, "bin", "paperclip-runnerd"));
    });
    afterEach(async () => {
      for (const init of inits.splice(0)) for (const pid of [...tree(init), init]) {
        try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
      }
      await db.transaction(async tx => {
        await tx.execute(sql`set local client_min_messages = warning`);
        await tx.execute(sql`truncate companies cascade`);
      });
    });
    afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

    const statOf = (pid: number) => {
      try {
        const text = readFileSync(`/proc/${pid}/stat`, "utf8");
        const fields = text.slice(text.lastIndexOf(") ") + 2).split(" ");
        return { state: fields[0]!, ppid: Number(fields[1]), started: Number(fields[19]) };
      } catch { return null; }
    };
    const alive = (pid: number) => { const stat = statOf(pid); return stat !== null && stat.state !== "Z" && stat.state !== "X"; };
    /** Every process under `root`, read from the process table. */
    function tree(root: number) {
      const parents = new Map<number, number>();
      for (const name of readdirSync("/proc")) {
        if (!/^[1-9][0-9]*$/.test(name)) continue;
        const stat = statOf(Number(name));
        if (stat) parents.set(Number(name), stat.ppid);
      }
      return [...parents.keys()].filter(pid => {
        for (let at = parents.get(pid); at !== undefined && at > 1; at = parents.get(at)) if (at === root) return true;
        return false;
      });
    }

    // The sandbox's init: it adopts every orphan under it (a child subreaper) and reaps it.
    const INIT = [
      "import ctypes, os, subprocess, sys, time",
      "ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0)",
      "subprocess.Popen(sys.argv[1:])",
      "while True:",
      "    try: os.wait()",
      "    except ChildProcessError: time.sleep(0.05)",
    ].join("\n");
    // The Runner reports its pid and start tick. `tool` starts a detached tool (its own session) that appends to
    // the workspace and reports its pid and start tick; `tool_then_exit` also exits, so the init adopts the tool.
    const RUNNER = String.raw`
const {spawn}=require("child_process"),fs=require("fs");const [mode,file]=process.argv.slice(1);
const ticks=pid=>{const s=fs.readFileSync("/proc/"+pid+"/stat","utf8");return s.slice(s.lastIndexOf(") ")+2).split(" ")[19]};
const say=line=>process.stdout.write(line+"\n");
say("runner "+process.pid+" "+ticks(process.pid));
if(mode!=="idle"){const w=spawn(process.execPath,["-e","setInterval(()=>require('fs').appendFileSync(process.argv[1],'line\\n'),20)",file],
{detached:true,stdio:"ignore"});w.unref();say("tool "+w.pid+" "+ticks(w.pid))}
if(mode==="tool_then_exit")process.exit(0);setInterval(()=>{},1000)`;
    async function sandbox(mode: "idle" | "tool" | "tool_then_exit") {
      // Like runnerd, the Runner carries its instance id on its command line: the exact-identity stop checks it.
      const runnerInstanceId = randomUUID();
      const init = spawn("python3", ["-c", INIT, process.execPath, "-e", RUNNER, mode, path.join(root, "notes.txt"),
        "--runner-id", runnerInstanceId],
        { stdio: ["ignore", "pipe", "inherit"], env: { ...process.env, [SANDBOX_MARK_NAME]: SANDBOX_MARK } });
      inits.push(init.pid!);
      const lines = createInterface({ input: init.stdout! })[Symbol.asyncIterator]();
      const [, pid, ticks] = (await lines.next()).value!.split(" ");
      const tool = mode === "idle" ? null : (await lines.next()).value!.split(" ");
      return { init: init.pid!, runnerInstanceId, runner: { pid: Number(pid), started: Number(ticks) },
        tool: tool ? { pid: Number(tool[1]), started: Number(tool[2]) } : null };
    }
    async function run(status: string) {
      const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
      await db.insert(companies).values({ id: companyId, name: "Sandbox", issuePrefix: `S${companyId.replaceAll("-", "").slice(0, 7)}` });
      await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status });
      return { companyId, agentId, runId };
    }
    /** The Runner's identity, as `recordRunner` writes it, and its lineage journal, as durable runnerd writes it:
     * a writer marker naming the Runner, and one record naming each tool with the session it leads. */
    async function recordRunnerWithJournal(box: Awaited<ReturnType<typeof sandbox>>, runId: string, journal = true,
      session = randomUUID().replaceAll("-", "")) {
      await recordRunner({ pid: box.runner.pid, fingerprint: `linux:${await currentBoot()}:${box.runner.started}`, session, runId,
        runnerInstanceId: box.runnerInstanceId });
      if (!journal) return;
      const directory = path.join(runtimeRoot, "sessions", session, "runner", "process-lineage");
      await fs.mkdir(directory, { recursive: true });
      const writer = { pid: box.runner.pid, started: box.runner.started };
      await fs.writeFile(path.join(directory, `writer-${writer.pid}.json`),
        JSON.stringify({ schema: `paperclip.runner.process-lineage-writer.v${JOURNAL_VERSION}`, writer }));
      const tools = box.tool ? [[box.tool.pid, box.tool.started]] : [];
      await fs.writeFile(path.join(directory, "lineage-1.json"), JSON.stringify({ schema: `paperclip.runner.process-lineage.v${JOURNAL_VERSION}`,
        writer, root: null, members: tools, groups: tools, sessions: tools, sampled_through: await ticksNow() }));
    }
    /** The clock tick a process starting now gets: a live Runner's sampler reads the table up to the moment it writes. */
    const ticksNow = async () => Number((await exec("sh", ["-c", "cut -d ' ' -f 22 /proc/self/stat"])).stdout.trim());
    /** Moves a journal's last sample just past the named processes, and no further: a live Runner's sampler reads each
     * process it moves past and finds it outside the lineage, and here only the named processes were read that way.
     * It never moves past an orphan of a sandbox here: then it moves nothing and answers false. */
    async function sampleJournalAgain(directory: string, foreign: number[], own: { has: (pid: number) => boolean }) {
      const seen = foreign.flatMap(pid => { const stat = statOf(pid); return stat ? [stat.started] : []; });
      if (!seen.length) return true;
      // The reap counts an orphan that started at or after the last sample, so the sample moves one tick past them.
      const through = Math.max(...seen) + 1;
      const records: Array<[string, { sampled_through: number }]> = [];
      for (const name of await fs.readdir(directory).catch(() => [] as string[])) {
        if (!/^lineage-.*\.json$/.test(name)) continue;
        records.push([name, JSON.parse(await fs.readFile(path.join(directory, name), "utf8"))]);
      }
      const from = Math.min(through, ...records.map(([, record]) => record.sampled_through));
      for (const entry of readdirSync("/proc")) {
        if (!/^[1-9][0-9]*$/.test(entry)) continue;
        const pid = Number(entry), stat = statOf(pid);
        if (!stat || stat.state === "Z" || stat.started < from || stat.started >= through) continue;
        if ((stat.ppid === 1 || !alive(stat.ppid)) && own.has(pid)) return false;
      }
      for (const [name, record] of records) if (through > record.sampled_through) {
        await fs.writeFile(path.join(directory, name), JSON.stringify({ ...record, sampled_through: through }));
      }
      return true;
    }
    /** The version of runnerd's lineage journal and writer marker schemas. */
    const JOURNAL_VERSION = 1;
    /** Every process of this suite's sandboxes: each init and every process under it, any process carrying the
     * sandbox's mark in its environment (an orphan the sandbox started is no longer under its init, and it may work
     * in another directory), and any process working in the sandbox directory. A live process whose environment
     * cannot be read counts as the sandbox's. */
    const sandboxProcesses = () => {
      const under = new Set(inits.flatMap(init => [init, ...tree(init)]));
      const directory = realpathSync(root);
      const mark = `${SANDBOX_MARK_NAME}=${SANDBOX_MARK}`;
      return { has: (pid: number) => {
        if (under.has(pid)) return true;
        try {
          if (readFileSync(`/proc/${pid}/environ`, "utf8").split("\0").includes(mark)) return true;
        } catch { return alive(pid); }
        try {
          const cwd = readlinkSync(`/proc/${pid}/cwd`);
          return cwd === directory || cwd.startsWith(directory + path.sep);
        } catch { return alive(pid); }
      } };
    };
    /** How many times this case's runner ran a reap, retries included. */
    let reapAttempts = 0;
    // A real sandbox's process table holds only the sandbox's processes. Here the sandbox is a directory on the
    // machine running the suites, so the reap reads that machine's whole table. An orphan that another suite leaves
    // there after this Runner's last sample cannot be told from one of the Runner's tools, and the reap refuses it
    // (`unattributed_orphan`), as it must. In the native Runner lane, suites that run the real Runner launch script
    // on the host leave them all the time: each launch detaches the Runner's stderr trimmer (a double fork), an orphan
    // that loops every 15 s while its Runner lives. The journal here is written by hand at the start of a case, so it
    // stops sampling there, and every such orphan born later counts. A real Runner's sampler keeps reading the table
    // until the Runner is stopped, which moves its last sample past the processes it read and found outside its
    // lineage. So a refusal that names only processes outside this suite's sandboxes is the machine's, not the
    // sandbox's: the sandbox's runner moves the journal's last sample past those named processes, and only those, as
    // that sampler would, and runs the reap again, at most six times. Any other refusal, or one that names a process
    // of a sandbox here, is returned as it is.
    const sandboxRunner: CommandManagedRuntimeRunner = { execute: async input => {
      for (let attempt = 1; ; attempt++) {
        const result = await runner.execute(input);
        if (input.args?.[2] !== "paperclip-runner-lineage-reap") return result;
        reapAttempts++;
        if (attempt === 6) return result;
        let report: { reason?: unknown; remaining?: unknown };
        try { report = JSON.parse(result.stdout.trim().split("\n").pop() ?? ""); } catch { return result; }
        const remaining = Array.isArray(report.remaining) ? report.remaining.filter(pid => typeof pid === "number") : [];
        const own = sandboxProcesses();
        if (report.reason !== "unattributed_orphan" || !remaining.length || remaining.some(pid => own.has(pid))) return result;
        // The reap's journal directory: the Runner's state (a reap) or the kept copy it replays from.
        if (!await sampleJournalAgain(path.join(input.args[4]!, "process-lineage"), remaining, own)) return result;
      }
    } };
    const lineageEnded = (companyId: string) => sandboxRunnerLineageEnded({ db, companyId, runner: sandboxRunner, runtimeRoot });

    it("only a stop before the first Runner can explain an empty list, never a broken record", async () => {
      const companyId = randomUUID();
      const first = { db, companyId, runner: sandboxRunner, runtimeRoot, stoppedBeforeFirstRunner: true };
      expect(await lineageEnded(companyId)).toBe(false);
      expect(await sandboxRunnerLineageEnded(first)).toBe(true);
      await recordRunner({ pid: process.pid, fingerprint: null });
      expect(await sandboxRunnerLineageEnded(first)).toBe(false);
    });

    async function portHolder(status: "failed" | "succeeded" | "cancelled", mode: "idle" | "tool", leaseOwner: string | null = null) {
      const { companyId, agentId, runId } = await run(status);
      const box = await sandbox(mode);
      const session = randomUUID().replaceAll("-", "");
      await recordRunnerWithJournal(box, runId, status === "failed", session);
      const state = path.join(runtimeRoot, "sessions", session, "runner", "runner-state.json");
      if (status === "failed") {
        const issueId = randomUUID();
        await db.insert(issues).values({ id: issueId, companyId, title: "Interrupted turn" });
        await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, runnerInstanceId: box.runnerInstanceId })
          .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", leaseOwner });
        await fs.writeFile(state, JSON.stringify({ runId, runnerInstanceId: box.runnerInstanceId,
          outbox: [{ seq: 1 }, { seq: 2 }], pendingTerminalDelivery: null }));
      }
      const next = randomUUID();
      await db.insert(heartbeatRuns).values({ id: next, companyId, agentId, status: "running" });
      const admit = (runner = sandboxRunner, retireInProcess = async () => false) => retireSandboxRunnerPortHolders({
        db, companyId, agentId, runId: next, runner, runtimeRoot, ownSessionRoot: path.join(runtimeRoot, "sessions", "next"),
        providerLeaseId: "resumed", retireInProcess });
      return { box, companyId, runId, state, admit };
    }

    it("keeps the fresh start while a Runner or detached tool writes, and pins only under the sole lease", async () => {
      vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "1");
      try {
        const { companyId, agentId, runId: cut } = await run("failed"), box = await sandbox("tool");
        const sessionId = randomUUID(), issueId = randomUUID(), saved = randomUUID(), runId = randomUUID();
        const session = createHash("sha256").update(sessionId).digest("hex");
        await recordRunnerWithJournal(box, cut, true, session);
        await db.insert(issues).values({ id: issueId, companyId, title: "Resume" });
        const common = { companyId, agentId, issueId, nativeIssueId: issueId, nativeSessionId: sessionId, driverKind: "pi_rpc", runtimeMode: "native",
          runnerInstanceId: box.runnerInstanceId, runnerProfileJson: { sessionCheckpoint: { providerSessionId: "thread" },
            nativeExecutionInput: { session: { lifecyclePolicy: { mode: "warm" } } } } };
        await db.update(heartbeatRuns).set({ ...common, startedAt: new Date() }).where(eq(heartbeatRuns.id, cut));
        await db.insert(heartbeatRuns).values([{ ...common, id: saved, status: "succeeded", startedAt: new Date(Date.now() - 5000) },
          { companyId, agentId, issueId, id: runId, status: "running" }]);
        await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: cut, seq: 1, eventType: "turn.started" });
        await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: cut, phase: "terminal_failure" });
        await db.insert(nativeRunnerCheckpoints).values({ companyId, issueId, runId: saved, part: "header", material: {} });
        await db.insert(nativeHarnessBackups).values({ companyId, issueId, runId: saved, status: "current", manifestSha256: randomUUID(), scopeDigest: randomUUID(), reference: {} });
        const allocation = { companyId, issueId, provider: "sandbox", providerLeaseId: randomUUID() };
        await db.insert(environmentLeases).values({ ...allocation, heartbeatRunId: cut, status: "expired" });
        const [lease] = await db.insert(environmentLeases).values({ ...allocation, heartbeatRunId: runId }).returning();
        const binding = { companyId, agentId, issueId, sessionId, runId };
        const calls: string[] = [];
        const readOnly: CommandManagedRuntimeRunner = { execute: async command => {
          calls.push(command.args?.[2] ?? command.command, command.args?.at(-1) ?? "");
          return sandboxRunner.execute(command);
        } };
        type Input = Parameters<typeof crashedTurn>[1];
        const look = (files = "whole") => crashedTurn(db, { ...binding, context: { forceFreshSession: true, freshOnlyAfterUnfinishedRun: true },
          lease: lease as Input["lease"], environment: {} as Input["environment"], target: { kind: "remote", transport: "sandbox", remoteCwd: root,
            runner: readOnly, sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: allocation.providerLeaseId } },
          inspect: async () => ({ state: "active" as const, providerLeaseId: allocation.providerLeaseId, files }) });
        // Contradictory evidence must not let a live process through. The decision may not stop it either.
        await db.insert(activityLog).values({ companyId, actorType: "system", actorId: "workspace-recovery", action: "native.runner_lineage_reaped",
          entityType: "heartbeat_run", entityId: cut, runId: cut, details: { runnerPid: String(box.runner.pid), runnerInstanceId: box.runnerInstanceId,
            runnerStartFingerprint: `linux:${await currentBoot()}:${box.runner.started}` } });
        expect(await look()).toBeNull();
        expect(alive(box.runner.pid)).toBe(true);
        process.kill(box.runner.pid, "SIGKILL");
        await vi.waitFor(() => expect(alive(box.runner.pid)).toBe(false));
        expect(await look()).toBeNull(); // Still a live journal and writer despite the stale receipt.
        await db.delete(activityLog).where(eq(activityLog.entityId, cut));
        expect(await look()).toBeNull();
        const notes = path.join(root, "notes.txt"), before = (await fs.stat(notes)).size;
        await vi.waitFor(async () => expect((await fs.stat(notes)).size).toBeGreaterThan(before));
        expect(await lineageEnded(companyId)).toBe(true);
        expect(alive(box.tool!.pid)).toBe(false);
        expect(await look("missing")).toBeNull();
        const back = await look();
        if (!back || typeof back === "string") throw new Error("the real receipt did not open the save");
        expect(back.savedRunId).toBe(saved);
        for (const action of ["TERM", "KILL", "paperclip-runner-lineage-reap"]) expect(calls).not.toContain(action);
        // A second server acquired the same box after inspection but before the pin.
        await db.insert(environmentLeases).values(allocation);
        expect(await goOnFromCrashedTurn(db, binding, back)).toBe(false);
        const broken = path.join(runtimeRoot, "sessions", "broken", "runner");
        await fs.mkdir(broken, { recursive: true });
        await fs.symlink("missing", path.join(broken, "runner-process.identity"));
        expect(await look()).toBeNull();
      } finally { vi.unstubAllEnvs(); }
    });

    it("admits the next start on the same boot despite the failed turn's undelivered outbox", async () => {
      const { box, companyId, runId, state, admit } = await portHolder("failed", "idle");
      expect(alive(box.runner.pid)).toBe(true);
      expect(await admit()).toEqual([runId]);
      expect(alive(box.runner.pid)).toBe(false);
      expect(JSON.parse(await fs.readFile(state, "utf8")).outbox).toHaveLength(2);
      const receipts = await db.select({ details: activityLog.details }).from(activityLog).where(and(
        eq(activityLog.companyId, companyId), eq(activityLog.action, "native.runner_lineage_reaped"), eq(activityLog.entityId, runId)));
      expect(receipts).toMatchObject([{ details: { runnerInstanceId: box.runnerInstanceId, runnerPid: String(box.runner.pid) } }]);
    });

    it("refuses without stopping the failed turn's Runner while another controller holds its lease", async () => {
      const { box, admit } = await portHolder("failed", "idle", randomUUID());
      await expect(admit()).rejects.toThrow("runner_port_holder_owner_not_settled");
      expect(alive(box.runner.pid)).toBe(true);
    });

    it.each(["single", "batch"])("admits gone holders with just the inventory and PID probe: %s", async mode => {
      const { box, admit } = await portHolder("succeeded", "idle");
      process.kill(box.runner.pid, "SIGKILL");
      await vi.waitFor(() => expect(alive(box.runner.pid)).toBe(false));
      if (mode === "batch") await recordRunner({ pid: process.pid, fingerprint: `linux:${otherBoot(await currentBoot())}:1` });
      const calls: string[] = [];
      expect(await admit({ execute: async input => {
        calls.push(input.args?.[2] ?? input.command);
        return sandboxRunner.execute(input);
      } })).toEqual([]);
      expect(calls).toEqual(["paperclip-runner-port-holders", mode === "batch"
        ? "paperclip-runner-port-holder-batch" : "paperclip-runner-port-holder-check"]);
    });

    it.each(["single", "batch", "in-process"])("a concurrent stop after inventory cannot hide a writing tool: %s", async mode => {
      const { box, runId, admit } = await portHolder("failed", "tool");
      if (mode === "batch") await recordRunner({ pid: 4_000_001, fingerprint: `linux:${await currentBoot()}:1` });
      const notes = path.join(root, "notes.txt");
      await vi.waitFor(async () => expect((await fs.stat(notes)).size).toBeGreaterThan(0));
      const interrupt = () => expect(admit({ execute: async input => {
        if (input.args?.[2] === "paperclip-runner-lineage-reap") throw new Error("transport closed");
        return sandboxRunner.execute(input);
      } })).rejects.toThrow("runner_port_holder_owner_not_settled");
      let lists = 0;
      const start = admit({ execute: async input => {
        const reply = await sandboxRunner.execute(input);
        if (input.args?.[2] === "paperclip-runner-port-holders" && ++lists === 1 && mode !== "in-process") await interrupt();
        return reply;
      } }, async () => {
        if (mode !== "in-process") return false;
        await interrupt();
        return true;
      });
      await expect(start).rejects.toThrow("runner_port_holder_reap_pending");
      expect(lists).toBe(1);
      expect(alive(box.runner.pid)).toBe(false);
      const before = (await fs.stat(notes)).size;
      await vi.waitFor(async () => expect((await fs.stat(notes)).size).toBeGreaterThan(before));
      expect(await admit()).toEqual([runId]);
      expect(alive(box.tool!.pid)).toBe(false);
    });

    it.each(["first try", "interrupted reap"])("stops a detached writer before admission: %s", async scenario => {
      const { box, runId, admit } = await portHolder("failed", "tool");
      const notes = path.join(root, "notes.txt");
      await vi.waitFor(async () => expect((await fs.stat(notes)).size).toBeGreaterThan(0));
      if (scenario === "interrupted reap") {
        const unavailable: CommandManagedRuntimeRunner = { execute: async input => {
          if (input.args?.[2] === "paperclip-runner-lineage-reap") throw new Error("transport closed");
          return sandboxRunner.execute(input);
        } };
        await expect(admit(unavailable)).rejects.toThrow("runner_port_holder_owner_not_settled");
        expect(alive(box.runner.pid)).toBe(false);
        const before = (await fs.stat(notes)).size;
        await expect(admit(unavailable)).rejects.toThrow("runner_port_holder_owner_not_settled");
        await vi.waitFor(async () => expect((await fs.stat(notes)).size).toBeGreaterThan(before));
      }
      expect(await admit()).toEqual([runId]);
      expect(alive(box.runner.pid)).toBe(false);
      expect(alive(box.tool!.pid)).toBe(false);
    });

    it.each(["succeeded", "cancelled"] as const)("still retires a %s turn's idle Runner without a journal", async status => {
      const { box, runId, admit } = await portHolder(status, "idle");
      expect(await admit()).toEqual([runId]);
      expect(alive(box.runner.pid)).toBe(false);
    });

    it("stops an ended run's idle Runner that the resume brought back, and nothing it did not record", async () => {
      const box = await sandbox("idle");
      const { companyId, runId } = await run("succeeded");
      await recordRunnerWithJournal(box, runId);
      // A process started after the Runner that is not in its lineage: the sandbox's own, or the host's.
      const unrecorded = spawn("sleep", ["60"], { stdio: "ignore" });
      writers.push(unrecorded);
      expect(await lineageEnded(companyId)).toBe(true);
      expect(alive(box.runner.pid)).toBe(false);
      expect(alive(box.init)).toBe(true);
      expect(alive(unrecorded.pid!)).toBe(true);
    });

    it.each([
      ["while its Runner still runs", "tool", "cancelled"],
      ["after its Runner exited and the sandbox's init adopted it", "tool_then_exit", "failed"],
    ] as const)("stops a detached tool that keeps writing the files, %s", async (_label, mode, status) => {
      const box = await sandbox(mode);
      const { companyId, runId } = await run(status);
      await recordRunnerWithJournal(box, runId);
      expect(alive(box.tool!.pid)).toBe(true);
      expect(await lineageEnded(companyId)).toBe(true);
      expect(alive(box.tool!.pid)).toBe(false);
      expect(alive(box.runner.pid)).toBe(false);
    });

    it("passes a second proof on the same boot on the first reap's receipt, once that reap removed the journal", async () => {
      const box = await sandbox("tool");
      const { companyId, runId } = await run("succeeded");
      await recordRunnerWithJournal(box, runId);
      expect(await lineageEnded(companyId)).toBe(true);
      expect(alive(box.tool!.pid)).toBe(false);
      // The verified reap consumed the journal; the receipt names this Runner exactly.
      const receipts = await db.select({ details: activityLog.details }).from(activityLog).where(and(
        eq(activityLog.companyId, companyId), eq(activityLog.action, "native.runner_lineage_reaped"), eq(activityLog.entityId, runId)));
      expect(receipts).toHaveLength(1);
      expect(receipts[0]!.details).toMatchObject({ runnerPid: String(box.runner.pid),
        runnerInstanceId: box.runnerInstanceId, runnerStartFingerprint: `linux:${await currentBoot()}:${box.runner.started}` });
      // A later recovery of the same run reopens the sandbox and asks again.
      expect(await lineageEnded(companyId)).toBe(true);
    });

    it("shows the proof again when a verified reap's reply was lost: the reap runs once more on the journal's kept copy", async () => {
      const box = await sandbox("tool");
      const { companyId, runId } = await run("succeeded");
      await recordRunnerWithJournal(box, runId);
      // The reap runs to its end in the sandbox, but its reply never comes back.
      let lost = 0;
      const lossy: CommandManagedRuntimeRunner = { execute: async input => {
        const result = await sandboxRunner.execute(input);
        if (input.args?.[2] === "paperclip-runner-lineage-reap" && lost++ === 0) throw new Error("transport closed");
        return result;
      } };
      expect(await sandboxRunnerLineageEnded({ db, companyId, runner: lossy, runtimeRoot })).toBe(false);
      expect(lost).toBe(1);
      // That reap stopped the tool and removed the journal; no receipt was kept, so nothing was proven yet.
      expect(alive(box.tool!.pid)).toBe(false);
      const receipts = () => db.select({ details: activityLog.details }).from(activityLog).where(and(
        eq(activityLog.companyId, companyId), eq(activityLog.action, "native.runner_lineage_reaped"), eq(activityLog.entityId, runId)));
      expect(await receipts()).toEqual([]);

      // A later recovery of the same run asks again on the same boot.
      expect(await sandboxRunnerLineageEnded({ db, companyId, runner: lossy, runtimeRoot })).toBe(true);
      expect((await receipts()).map(row => row.details)).toEqual([expect.objectContaining({ runnerPid: String(box.runner.pid),
        runnerInstanceId: box.runnerInstanceId, replayed: true })]);
      // The kept copy is evidence: it still names the Runner's lineage after the proof.
      const kept = readdirSync(path.join(runtimeRoot, "sessions"), { recursive: true, encoding: "utf8" })
        .filter(entry => /process-lineage-reaped\/[0-9a-f]{32}\/process-lineage\/writer-[0-9]+\.json$/.test(entry));
      expect(kept).toEqual([expect.stringMatching(new RegExp(`/writer-${box.runner.pid}\\.json$`))]);
    });

    it("keeps the hold when the receipt names another Runner identity", async () => {
      const box = await sandbox("idle");
      const { companyId, runId } = await run("succeeded");
      await recordRunnerWithJournal(box, runId);
      expect(await lineageEnded(companyId)).toBe(true);
      // The same pid and start, recorded under another Runner instance, has no receipt of its own.
      await fs.rm(path.join(runtimeRoot, "sessions"), { recursive: true });
      await recordRunner({ pid: box.runner.pid, fingerprint: `linux:${await currentBoot()}:${box.runner.started}`, runId });
      expect(await lineageEnded(companyId)).toBe(false);
    });

    it("keeps the hold when the Runner kept no lineage journal: its tools cannot be accounted for", async () => {
      const box = await sandbox("tool");
      const { companyId, runId } = await run("succeeded");
      await recordRunnerWithJournal(box, runId, false);
      expect(await lineageEnded(companyId)).toBe(false);
      expect(alive(box.tool!.pid)).toBe(true);
    });

    it("logs only runnerd's known reasons and process ids from the sandbox's reap report", async () => {
      const box = await sandbox("idle");
      const { companyId, runId } = await run("succeeded");
      await recordRunnerWithJournal(box, runId, false);
      // The reap's report comes from the sandbox, where a replaced binary can print any text.
      const marker = `sandbox-text-${randomUUID()}`;
      await fs.writeFile(path.join(runtimeRoot, "bin", "paperclip-runnerd"), "#!/bin/sh\n"
        + `echo '{"verified":false,"reason":"token=${marker}","remaining":["${marker}",4242,-3,1.5]}'\nexit 1\n`, { mode: 0o755 });
      const warn = vi.spyOn(logger, "warn");
      try {
        expect(await lineageEnded(companyId)).toBe(false);
        expect(JSON.stringify(warn.mock.calls)).not.toContain(marker);
        expect(warn.mock.calls.map(call => call[0])).toContainEqual(expect.objectContaining({
          step: "reap_refused", runnerPid: box.runner.pid, runId, reason: "unrecognized", remaining: [4242] }));
      } finally { warn.mockRestore(); }
    });

    it("returns the refusal for an orphan of the sandbox itself on the first reap, and never samples again", async () => {
      const box = await sandbox("idle");
      const { companyId, runId } = await run("succeeded");
      await recordRunnerWithJournal(box, runId);
      // The sandbox starts a process after the Runner's last sample and leaves it orphaned: one its journal cannot
      // account for, so the reap refuses it, and the refusal is the sandbox's own.
      const started = await runner.execute({ command: "sh", args: ["-c", "sleep 30 >/dev/null 2>&1 & echo $!"] });
      const orphan = Number(started.stdout.trim());
      const journal = readdirSync(path.join(runtimeRoot, "sessions"), { recursive: true, encoding: "utf8" })
        .find(entry => /process-lineage\/lineage-1\.json$/.test(entry))!;
      const sampled = () => JSON.parse(readFileSync(path.join(runtimeRoot, "sessions", journal), "utf8")).sampled_through;
      const before = sampled();
      reapAttempts = 0;
      const warn = vi.spyOn(logger, "warn");
      try {
        expect(await lineageEnded(companyId)).toBe(false);
        expect(reapAttempts).toBe(1);
        expect(sampled()).toBe(before);
        expect(warn.mock.calls.map(call => call[0])).toContainEqual(expect.objectContaining({
          step: "reap_refused", runId, reason: "unattributed_orphan", remaining: expect.arrayContaining([orphan]) }));
        // A process the journal cannot account for is never signalled.
        expect(alive(orphan)).toBe(true);
      } finally {
        warn.mockRestore();
        try { process.kill(orphan, "SIGKILL"); } catch { /* already gone */ }
      }
    });

    it("returns the refusal for a sandbox writer working from another directory on the first reap, while it writes", async () => {
      const box = await sandbox("idle");
      const { companyId, runId } = await run("succeeded");
      await recordRunnerWithJournal(box, runId);
      // The sandbox starts a writer after the Runner's last sample, which moves to a directory outside the sandbox's,
      // leaves the sandbox's command orphaned, and keeps changing a file there.
      const elsewhere = await fs.mkdtemp(path.join(os.tmpdir(), "boot-proof-elsewhere-"));
      const file = path.join(elsewhere, "notes.txt");
      const started = await runner.execute({ command: "sh", args: ["-c",
        `cd "$1" && { "$2" -e "setInterval(()=>require('fs').appendFileSync(process.argv[1],'line\\n'),20)" "$3" >/dev/null 2>&1 & echo $!; }`,
        "sh", elsewhere, process.execPath, file] });
      const writer = Number(started.stdout.trim());
      const journal = readdirSync(path.join(runtimeRoot, "sessions"), { recursive: true, encoding: "utf8" })
        .find(entry => /process-lineage\/lineage-1\.json$/.test(entry))!;
      const sampled = () => JSON.parse(readFileSync(path.join(runtimeRoot, "sessions", journal), "utf8")).sampled_through;
      const before = sampled();
      reapAttempts = 0;
      const warn = vi.spyOn(logger, "warn");
      try {
        expect(readlinkSync(`/proc/${writer}/cwd`)).toBe(realpathSync(elsewhere));
        expect(await lineageEnded(companyId)).toBe(false);
        expect(reapAttempts).toBe(1);
        expect(sampled()).toBe(before);
        expect(warn.mock.calls.map(call => call[0])).toContainEqual(expect.objectContaining({
          step: "reap_refused", runId, reason: "unattributed_orphan", remaining: expect.arrayContaining([writer]) }));
        // The writer is never signalled, and it is still changing its file.
        expect(alive(writer)).toBe(true);
        const size = (await fs.stat(file)).size;
        await new Promise(done => setTimeout(done, 200));
        expect((await fs.stat(file)).size).toBeGreaterThan(size);
      } finally {
        warn.mockRestore();
        try { process.kill(writer, "SIGKILL"); } catch { /* already gone */ }
        await fs.rm(elsewhere, { recursive: true, force: true });
      }
    });

    it.each(["running", "queued"])("stops nothing when the Runner's run is %s", async status => {
      const box = await sandbox("tool");
      const { companyId, runId } = await run(status);
      await recordRunnerWithJournal(box, runId);
      expect(await lineageEnded(companyId)).toBe(false);
      expect(alive(box.runner.pid)).toBe(true);
      expect(alive(box.tool!.pid)).toBe(true);
    });

    it("stops nothing when the Runner's run belongs to another company", async () => {
      const box = await sandbox("idle");
      const { runId } = await run("succeeded");
      const other = await run("succeeded");
      await recordRunnerWithJournal(box, runId);
      expect(await lineageEnded(other.companyId)).toBe(false);
      expect(alive(box.runner.pid)).toBe(true);
    });

    it("stops nothing when every Runner started on an earlier boot", async () => {
      const box = await sandbox("idle");
      const { companyId, runId } = await run("running");
      await recordRunner({ pid: box.runner.pid, fingerprint: `linux:${otherBoot(await currentBoot())}:${box.runner.started}`, runId });
      expect(await lineageEnded(companyId)).toBe(true);
      expect(alive(box.runner.pid)).toBe(true);
    });
  });
});
