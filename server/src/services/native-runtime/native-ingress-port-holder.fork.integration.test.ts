// Fork suite. A same-run Runner restart on a reused sandbox must not fail forever because an
// ended earlier run's Runner still holds the ingress port. Real PostgreSQL, real files, and a real
// process holding a real TCP port. The run events must name the holder (pid, program, run and lease,
// never a command line or environment), the restart attempt must be charged and bounded, and a live
// other run's Runner must never be touched: the run takes a named hold instead.
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases,
  environments,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { currentProcessSpaceHash } from "../controller-process-identity.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import {
  claimNativeRestartRecoveries,
  currentNativeControllerIdentity,
  nextNativeProviderAttempt,
} from "./native-restart-recovery.js";
import { retireSandboxRunnerPortHolders } from "./sandbox-runner-port-holders.js";
import { remotePreparedWorkspace } from "../../__tests__/helpers/native-restart-fixture.js";

const processes: ChildProcess[] = [];
const directories: string[] = [];

async function freePort(): Promise<number> {
  return await new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address ? address.port : 0;
      server.close(error => error ? reject(error) : resolve(port));
    });
  });
}

async function waitsForFile(path: string, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try { await readFile(path); return; } catch {}
    if (Date.now() >= deadline) throw new Error(`timed out waiting for ${path}`);
    await new Promise(done => setTimeout(done, 20));
  }
}

async function portAccepts(port: number): Promise<boolean> {
  return await new Promise(resolve => {
    void import("node:net").then(({ connect }) => {
      const client = connect(port, "127.0.0.1");
      client.once("connect", () => { client.destroy(); resolve(true); });
      client.once("error", () => resolve(false));
    });
  });
}

async function waitPortAccepts(port: number, expected: boolean, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await portAccepts(port) === expected) return;
    if (Date.now() >= deadline) throw new Error(`port ${port} did not become ${expected ? "reachable" : "free"}`);
    await new Promise(done => setTimeout(done, 25));
  }
}

async function processAlive(pid: number): Promise<boolean> {
  try { process.kill(pid, 0); return true; } catch { return false; }
}

async function waitGone(pid: number, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (!await processAlive(pid)) return;
    await new Promise(done => setTimeout(done, 25));
  }
  throw new Error(`process ${pid} stayed alive`);
}

async function procFingerprint(pid: number): Promise<string> {
  const stat = await readFile(`/proc/${pid}/stat`, "utf8");
  const boot = (await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim();
  return `linux:${boot}:${stat.slice(stat.lastIndexOf(") ") + 2).trim().split(/\s+/)[19]}`;
}

describe("a same-run restart stops an ended run's ingress port holder before binding (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  const runner: CommandManagedRuntimeRunner = {
    execute: async input => {
      const { execFile } = await import("node:child_process");
      return await new Promise(resolve => {
        execFile(input.command, input.args ?? [], {
          cwd: input.cwd, env: { ...process.env, ...input.env }, timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024,
        }, (error, stdout, stderr) => resolve({
          exitCode: error ? (typeof error.code === "number" ? error.code : 1) : 0,
          stdout: stdout ?? "", stderr: stderr ?? "", timedOut: Boolean(error?.killed),
          signal: null, pid: process.pid, startedAt: new Date().toISOString(),
        }));
      });
    },
  };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("native-ingress-port-holder-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterEach(async () => {
    for (const child of processes.splice(0)) {
      if (child.pid && await processAlive(child.pid)) {
        try { process.kill(child.pid, "SIGKILL"); } catch {}
        await new Promise(done => child.once("exit", done));
      }
    }
    for (const path of directories.splice(0)) await rm(path, { recursive: true, force: true });
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies cascade`);
    });
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function startBox(options: { holderStatus: "succeeded" | "failed" | "running"; leaseStatus: "active" | "released";
    ignoreTerm?: boolean }) {
    const root = await mkdtemp(join(tmpdir(), "ingress-holder-box-"));
    directories.push(root);
    const runtimeRoot = join(root, ".paperclip-runtime", "paperclip-runner");
    await mkdir(join(runtimeRoot, "sessions"), { recursive: true });
    const companyId = randomUUID(), holderAgentId = randomUUID(), currentAgentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Fork port holder", issuePrefix: `P${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values([
      { id: holderAgentId, companyId, name: "Earlier agent", adapterType: "paperclip_runner", status: "idle" },
      { id: currentAgentId, companyId, name: "Current agent", adapterType: "paperclip_runner", status: "idle" },
    ]);
    const [environment] = await db.insert(environments).values({ name: `box-${companyId}`, driver: "sandbox" }).returning();
    const holderRunId = randomUUID();
    const currentRunId = randomUUID();
    const holderLeaseId = randomUUID();
    const providerLeaseId = `bx_${randomUUID().slice(0, 8)}`;
    const holderFinishedAt = options.holderStatus === "running" ? null : new Date(Date.now() - 60_000);
    await db.insert(heartbeatRuns).values([
      { id: holderRunId, companyId, agentId: holderAgentId, status: options.holderStatus, runtimeMode: "native",
        invocationSource: "assignment", contextSnapshot: {}, createdAt: new Date(Date.now() - 120_000),
        startedAt: new Date(Date.now() - 119_000), finishedAt: holderFinishedAt },
      { id: currentRunId, companyId, agentId: currentAgentId, status: "running", runtimeMode: "native",
        invocationSource: "assignment", contextSnapshot: {}, createdAt: new Date() },
    ]);
    await db.insert(environmentLeases).values({
      id: holderLeaseId, companyId, environmentId: environment!.id, heartbeatRunId: holderRunId,
      status: options.leaseStatus, provider: "sandbox", providerLeaseId,
      acquiredAt: new Date(Date.now() - 120_000),
      releasedAt: options.leaseStatus === "released" ? new Date(Date.now() - 60_000) : null,
      metadata: { folio: "holder" },
    });
    const port = await freePort();
    const holderInstanceId = randomUUID();
    const sessionDirectory = createHash("sha256").update(`holder-session-${holderRunId}`).digest("hex");
    const runnerDirectory = join(runtimeRoot, "sessions", sessionDirectory, "runner");
    await mkdir(runnerDirectory, { recursive: true });
    const readyFile = join(root, "holder.ready"), signalFile = join(root, "holder.signal");
    const ignoreTerm = options.ignoreTerm ?? options.holderStatus === "running";
    const holder = spawn(process.execPath, ["-e", `
      const net=require("net"),fs=require("fs");
      process.on("SIGTERM",()=>{try{fs.writeFileSync(process.env.SIGNAL_FILE,String(Date.now()))}catch{} if(!${ignoreTerm}) process.exit(0)});
      const server=net.createServer(socket=>socket.end());
      server.listen(Number(process.env.PORT),"127.0.0.1",()=>fs.writeFileSync(process.env.READY_FILE,"ready"));
      setInterval(()=>{},1000);
    `, "--", "--runner-id", holderInstanceId, "--api-token", "top-secret-arg-value-never-print"], {
      argv0: join(root, "bin", "paperclip-runnerd"),
      cwd: root,
      env: { ...process.env, PORT: String(port), READY_FILE: readyFile, SIGNAL_FILE: signalFile,
        HOLDER_ENV_SECRET: "top-secret-env-value-never-print" },
      stdio: ["ignore", "ignore", "ignore"],
    });
    processes.push(holder);
    await waitsForFile(readyFile);
    await waitPortAccepts(port, true);
    const fingerprint = await procFingerprint(holder.pid!);
    await writeFile(join(runnerDirectory, "runner-process.identity"),
      `nonce${randomUUID().replaceAll("-", "")}\n${holder.pid}\n${new Date().toISOString()}\n${holderInstanceId}\n${fingerprint}\n`);
    await writeFile(join(runnerDirectory, "runner-state.json"), JSON.stringify({
      runId: holderRunId, runnerInstanceId: holderInstanceId, environmentLeaseId: holderLeaseId,
      normalizedSessionId: sessionDirectory, outbox: [], pendingTerminalDelivery: null,
      pendingProviderCleanup: null, warmTransition: null,
    }));
    const ownSessionHash = createHash("sha256").update(`current-session-${currentRunId}`).digest("hex");
    const ownSessionRoot = join(runtimeRoot, "sessions", ownSessionHash);
    await mkdir(join(ownSessionRoot, "runner"), { recursive: true });
    return { root, runtimeRoot, ownSessionRoot, providerLeaseId, port, holder, holderPid: holder.pid!, holderInstanceId,
      holderRunId, holderLeaseId, currentRunId, companyId, currentAgentId, holderAgentId, signalFile };
  }

  async function runEvents(runId: string) {
    return await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
  }

  async function activities(runId: string) {
    return await db.select().from(activityLog).where(eq(activityLog.runId, runId));
  }

  it("stops the ended run's Runner with TERM then KILL after grace and names the holder without its command line or environment", async () => {
    const box = await startBox({ holderStatus: "succeeded", leaseStatus: "released", ignoreTerm: true });
    const started = Date.now();
    const retired = await retireSandboxRunnerPortHolders({
      db, companyId: box.companyId, agentId: box.currentAgentId, runId: box.currentRunId,
      runner, runtimeRoot: box.runtimeRoot, ownSessionRoot: box.ownSessionRoot,
      providerLeaseId: box.providerLeaseId, retireInProcess: async () => false,
      waitMs: 150, pollMs: 20,
    });
    expect(retired).toEqual([box.holderRunId]);
    expect(Date.now() - started).toBeGreaterThanOrEqual(140);
    await waitGone(box.holderPid);
    await waitPortAccepts(box.port, false);
    expect(await readFile(box.signalFile, "utf8")).toMatch(/^\d+$/);

    const named = JSON.stringify({ events: await runEvents(box.currentRunId), activities: await activities(box.currentRunId) });
    expect(named).toContain('"outcome":"killed"');
    expect(named).toContain(String(box.holderPid));
    expect(named).toContain("paperclip-runnerd");
    expect(named).toContain(box.holderRunId);
    expect(named).toContain(box.holderLeaseId);
    expect(named).not.toContain("top-secret-arg-value-never-print");
    expect(named).not.toContain("top-secret-env-value-never-print");
  }, 30_000);

  it("never touches a live other run's Runner and records a named hold instead", async () => {
    const box = await startBox({ holderStatus: "running", leaseStatus: "active" });
    const error = await retireSandboxRunnerPortHolders({
      db, companyId: box.companyId, agentId: box.currentAgentId, runId: box.currentRunId,
      runner, runtimeRoot: box.runtimeRoot, ownSessionRoot: box.ownSessionRoot,
      providerLeaseId: box.providerLeaseId, retireInProcess: async () => false,
      waitMs: 150, pollMs: 20,
    }).then(() => null, caught => caught as Error);
    expect(error).toBeInstanceOf(Error);
    expect(await processAlive(box.holderPid)).toBe(true);
    await waitPortAccepts(box.port, true);
    const named = JSON.stringify({ events: await runEvents(box.currentRunId), activities: await activities(box.currentRunId) });
    expect(named).toContain(String(box.holderPid));
    expect(named).toContain("paperclip-runnerd");
    expect(named).toContain(box.holderRunId);
    expect(named).toContain(box.holderLeaseId);
    expect(named).not.toContain("top-secret-arg-value-never-print");
    expect(named).not.toContain("top-secret-env-value-never-print");
  }, 30_000);

  it("charges each ingress bind-conflict bootstrap retry and ends in a named bound", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Fork retry bound", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Retry agent", adapterType: "paperclip_runner", status: "idle" });
    await db.insert(issues).values({ id: issueId, companyId, identifier: "RBC-1", title: "Retry a bind conflict", status: "in_progress", assigneeAgentId: agentId });
    const [run] = await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running", runtimeMode: "native",
      invocationSource: "assignment", contextSnapshot: { issueId },
    }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await prepareNativeHeartbeatRun({
      db, run: run!, issue: { id: issueId, title: "Retry a bind conflict", description: null, reviewPolicy: null },
      environmentLeaseId: `lease-${runId}`,
    });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const [prepared] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await db.update(heartbeatRuns).set({
      runnerProfileJson: { ...prepared!.runnerProfileJson, nativeWorkspaceSync: remotePreparedWorkspace() },
      status: "failed", finishedAt: new Date(), errorCode: "runner_ingress_bind_conflict",
    }).where(eq(heartbeatRuns.id, runId));
    const controller = await currentNativeControllerIdentity();
    const failureDetail = {
      message: "runner_ingress_bind_conflict: failed to bind listener: EADDRINUSE",
      recoverable: true, recoveryMode: "bootstrap_retry", checkpointExists: false,
      providerEventsExist: false, providerSessionEstablished: false,
      originalFailureCode: "runner_ingress_bind_conflict",
    };
    await db.update(nativeRunFinalizations).set({
      attempt: 1, controllerGeneration: 1, controllerBootId: randomUUID(), controllerHostHash: currentProcessSpaceHash(),
      controllerPid: 2_000_000_001, controllerProcessStartedAt: new Date(Date.now() - 60_000),
      phase: "retryable_failure", leaseOwner: null, leaseExpiresAt: null,
      nextAttemptAt: new Date(Date.now() - 1_000), failureCode: "runner_ingress_bind_conflict", failureDetail,
    }).where(eq(nativeRunFinalizations.runId, runId));

    const attempts: number[] = [];
    let terminal: Awaited<ReturnType<typeof claimNativeRestartRecoveries>>[number] | undefined;
    for (let cycle = 0; cycle < 5; cycle += 1) {
      const [claim] = await claimNativeRestartRecoveries({ db, controller, restartKind: "hard", runIds: [runId] });
      if (claim?.kind !== "bootstrap_incomplete") { terminal = claim; break; }
      expect(claim.chargesProviderAttempt).toBe(true);
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      const attempt = nextNativeProviderAttempt(coordinator!.attempt, claim.kind, claim.chargesProviderAttempt !== false);
      expect(attempt).toBeGreaterThan(coordinator!.attempt);
      attempts.push(attempt);
      await db.update(nativeRunFinalizations).set({
        attempt, phase: "retryable_failure", leaseOwner: null, leaseExpiresAt: null,
        nextAttemptAt: new Date(Date.now() - 1_000), failureCode: "runner_ingress_bind_conflict", failureDetail,
      }).where(eq(nativeRunFinalizations.runId, runId));
      await db.update(heartbeatRuns).set({
        status: "failed", finishedAt: new Date(), errorCode: "runner_ingress_bind_conflict",
      }).where(eq(heartbeatRuns.id, runId));
    }
    expect(attempts.length).toBeGreaterThanOrEqual(2);
    expect(terminal).toMatchObject({ kind: "blocked", runId });
    expect(JSON.stringify(terminal)).toMatch(/budget|exhaust/i);
  }, 30_000);
});
