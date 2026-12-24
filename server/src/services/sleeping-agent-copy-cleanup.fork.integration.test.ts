import { execFile as execFileCallback } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { agentInstructionWorkingCopies as copies, agents, authUsers, closeFileStorageDb, companies, companyMemberships, createDb,
  environmentLeases, environments, heartbeatRuns, principalPermissionGrants, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { agentInstructionWorkingCopyService } from "./agent-instruction-working-copies.js";
import { resolveManagedInstructionsRoot } from "./agent-instructions.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";

// A warm session closes after its run ended, when the run's lease is already retained, replaced or stopped. The sandbox
// here is a folder and a real shell. The tests look at the database, that folder and the commands the sandbox received.
const execFile = promisify(execFileCallback);
const ENTRY = "AGENTS.md";
const WAIT = { timeout: 15_000, interval: 50 };
type Lease = typeof environmentLeases.$inferSelect;

describe("cleanup of an agent-file copy whose sandbox may sleep", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string, box: string, companyId: string, agentId: string, environmentId: string, providerLeaseId: string;
  let commands: string[];
  let refuseRemoval: boolean;

  const runner: CommandManagedRuntimeRunner = {
    execute: async input => {
      const startedAt = new Date().toISOString();
      const args = [...(input.args ?? [])], env = { ...process.env, ...input.env };
      commands.push([input.command, ...args].join(" "));
      const done = { signal: null, timedOut: false, pid: null, startedAt };
      if (refuseRemoval && args.some(arg => arg.startsWith("rm -rf"))) return { ...done, exitCode: 1, stdout: "", stderr: "refused" };
      if (input.stdin != null && (args[0] === "-c" || args[0] === "-lc")) {
        env.PAPERCLIP_TEST_STDIN = input.stdin;
        args[1] = `printf '%s' "$PAPERCLIP_TEST_STDIN" | (${args[1]})`;
      }
      try {
        const result = await execFile(input.command, args, { cwd: input.cwd, env, timeout: input.timeoutMs, maxBuffer: 32 * 1024 * 1024 });
        return { ...done, exitCode: 0, stdout: result.stdout, stderr: result.stderr };
      } catch (error) {
        const failure = error as { code?: number; stdout?: string; stderr?: string };
        return { ...done, exitCode: typeof failure.code === "number" ? failure.code : 1, stdout: failure.stdout ?? "", stderr: failure.stderr ?? "" };
      }
    },
  };

  /** A run in the sandbox with a warm copy of the agent's files, under its own lease. */
  async function warmRun() {
    const runId = randomUUID(), leaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", status: "succeeded",
      responsibleUserId: "editor" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, provider: "daytona",
      providerLeaseId, leasePolicy: "reuse_by_environment" });
    const target = { kind: "remote" as const, transport: "sandbox" as const, environmentId, leaseId, remoteCwd: box, runner };
    const service = agentInstructionWorkingCopyService(db);
    const copy = (await service.prepare({ companyId, agentId, runId, cwd: home, target, warm: true }))!;
    expect(copy, JSON.stringify(copy)).toMatchObject({ state: "prepared" });
    return { runId, leaseId, folder: copy.executionRoot, hostFolder: copy.localRoot,
      close: () => service.collectStopped({ companyId, runId, target }) };
  }
  type Run = Awaited<ReturnType<typeof warmRun>>;

  const setLease = (run: Run, values: Partial<typeof environmentLeases.$inferInsert>) =>
    db.update(environmentLeases).set(values).where(eq(environmentLeases.id, run.leaseId));
  /** The provider confirmed that the sandbox stopped, or that it is gone. */
  async function end(run: Run, state: "stopped" | "destroyed") {
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, run.leaseId));
    await setLease(run, { status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { ...lease!.metadata, remoteExecutionTermination: remoteTerminationReceipt(lease as Lease, { providerLeaseId, state }) } });
  }
  const row = async (run: Run) =>
    (await db.select().from(copies).where(and(eq(copies.companyId, companyId), eq(copies.runId, run.runId))))[0]!;
  const exists = (folder: string) => fs.stat(folder).then(() => true, () => false);
  const waiting = async (run: Run) => {
    const { receipt, nextAttemptAt } = await row(run);
    return receipt?.cleanupPending !== false || nextAttemptAt !== null;
  };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("sleeping-agent-copy-cleanup-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: "editor", name: "Editor", email: "editor@example.test", createdAt: new Date(), updatedAt: new Date() });
  }, 90_000);
  afterAll(async () => {
    if (db) { await closeFileStorageDb(db, 1); await db.$client.end({ timeout: 1 }); }
    await database?.cleanup();
  });
  beforeEach(async () => {
    home = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "sleeping-agent-copy-cleanup-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    commands = []; refuseRemoval = false;
    companyId = randomUUID(); agentId = randomUUID(); environmentId = randomUUID(); providerLeaseId = `box-${randomUUID()}`;
    box = path.join(home, "box");
    await fs.mkdir(box);
    const root = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "Owner", adapterConfig: {} });
    await db.delete(copies);
    await db.insert(companies).values({ id: companyId, name: "Sleeping copies", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(environments).values({ id: environmentId, name: `Box ${environmentId}`, driver: "sandbox" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner",
      adapterConfig: { instructionsBundleMode: "managed", instructionsRootPath: root, instructionsEntryFile: ENTRY } });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: "editor", membershipRole: "operator" },
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member" },
    ]);
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: "editor",
      permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
    await fs.mkdir(root, { recursive: true });
    await fs.writeFile(path.join(root, ENTRY), "# Policy\n");
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    await fs.rm(home, { recursive: true, force: true });
  });

  it("removes the folder when the session closes while the sandbox is kept for the next turn", async () => {
    const run = await warmRun();
    await setLease(run, { status: "retained", cleanupStatus: "success" });
    await run.close();
    expect((await row(run)).state).toBe("unchanged");
    expect(await exists(run.folder)).toBe(false);
    expect(await waiting(run)).toBe(false);
  });

  it("removes the folder when the next run already holds the same sandbox", async () => {
    const run = await warmRun(), next = await warmRun();
    await setLease(run, { status: "expired", releasedAt: new Date(), cleanupStatus: "success" });
    await run.close();
    expect(await exists(run.folder)).toBe(false);
    expect(await exists(next.folder)).toBe(true);
    expect(await waiting(run)).toBe(false);
  });

  it("does not wait for a stopped sandbox, sends it nothing, and removes the folder when the sandbox runs again", async () => {
    const first = await warmRun(), second = await warmRun();
    for (const run of [first, second]) { refuseRemoval = true; await setLease(run, { status: "retained" }); await run.close(); }
    refuseRemoval = false;
    for (const run of [first, second]) {
      await end(run, "stopped");
      expect(await exists(run.folder)).toBe(true);
    }
    // Both rows as the previous release saved them, due now.
    commands = [];
    await db.update(copies).set({ nextAttemptAt: new Date(),
      receipt: sql`(${copies.receipt} - 'sandboxCopyLeft') || '{"cleanupPending":true}'::jsonb` }).where(eq(copies.companyId, companyId));
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      const worker = agentInstructionWorkingCopyService(db).registerDirectoryCleanupWork(coordinator, () => true, async () => true);
      await worker.ready;
      // The queue has read every row, no pass is running, and nothing will wake it.
      await vi.waitFor(() => expect({ reconciled: worker.reconciliationSnapshot().reconciled, wake: coordinator.nextWakeAt() })
        .toEqual({ reconciled: true, wake: null }), WAIT);
    } finally { await coordinator.stop(); }
    expect([await waiting(first), await waiting(second)]).toEqual([false, false]);
    expect(commands).toEqual([]);
    expect(errors).toEqual([]);

    const later = await warmRun();
    await setLease(later, { status: "retained" });
    await later.close();
    expect(await Promise.all([first, second, later].map(run => exists(run.folder)))).toEqual([false, false, false]);
  });

  it("leaves a copy alone when its run also held the sandbox that is cleaned, but the copy is in another one", async () => {
    const moved = await warmRun();
    refuseRemoval = true;
    await setLease(moved, { status: "retained" });
    await moved.close();
    refuseRemoval = false;
    expect((await row(moved)).receipt).toMatchObject({ sandboxCopyLeft: true, cleanup: { leaseId: moved.leaseId } });
    // The run went on in a replacement sandbox, which a later run then used. Both sandboxes use the same paths.
    providerLeaseId = `box-${randomUUID()}`;
    await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: moved.runId, provider: "daytona",
      providerLeaseId, leasePolicy: "reuse_by_environment", status: "expired", releasedAt: new Date(), cleanupStatus: "success" });
    const later = await warmRun();
    await setLease(later, { status: "retained" });
    await later.close();
    expect(await exists(later.folder)).toBe(false);
    expect(await exists(moved.folder)).toBe(true);
    expect((await row(moved)).receipt).toMatchObject({ sandboxCopyLeft: true });
  });

  it("leaves a copy alone when the environment of its lease was deleted", async () => {
    const old = await warmRun();
    refuseRemoval = true;
    await setLease(old, { status: "retained" });
    await old.close();
    refuseRemoval = false;
    await db.delete(environments).where(eq(environments.id, environmentId));
    environmentId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: `Box ${environmentId}`, driver: "sandbox" });
    const later = await warmRun();
    await setLease(later, { status: "retained" });
    await later.close();
    expect(await exists(later.folder)).toBe(false);
    expect(await exists(old.folder)).toBe(true);
    expect((await row(old)).receipt).toMatchObject({ sandboxCopyLeft: true });
  });

  it("sends no removal when the closing session is not in the sandbox that the copy recorded", async () => {
    const run = await warmRun();
    const [replacement] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: run.runId, provider: "daytona",
      providerLeaseId: `box-${randomUUID()}`, leasePolicy: "reuse_by_environment", status: "retained" }).returning();
    await setLease(run, { status: "expired", releasedAt: new Date(), cleanupStatus: "success" });
    await db.update(copies).set({ receipt: sql`${copies.receipt} || ${JSON.stringify({ cleanup: { leaseId: replacement!.id, remoteCwd: box } })}::jsonb` })
      .where(eq(copies.runId, run.runId));
    await run.close();
    expect(commands.filter(command => command.includes(`rm -rf -- '${run.folder}'`))).toEqual([]);
    expect(await exists(run.folder)).toBe(true);
    expect(await waiting(run)).toBe(false);
  });

  it("ends the copy of a destroyed sandbox without a command", async () => {
    const run = await warmRun();
    refuseRemoval = true;
    await run.close();
    expect(await waiting(run)).toBe(true);
    await end(run, "destroyed");
    commands = [];
    await agentInstructionWorkingCopyService(db).release(companyId, run.runId);
    expect(await waiting(run)).toBe(false);
    expect(commands).toEqual([]);
  });

  it("sends no removal to a sandbox that is about to stop", async () => {
    const run = await warmRun();
    await setLease(run, { status: "pending_cleanup", cleanupStatus: "failed", releasedAt: new Date() });
    await run.close();
    expect(commands.filter(command => command.includes(`rm -rf -- '${run.folder}'`))).toEqual([]);
    expect(await exists(run.folder)).toBe(true);
    expect(await waiting(run)).toBe(false);
  });

  it("keeps the only copy of a failed save, also when later runs clean the same sandbox", async () => {
    const failed = await warmRun();
    await fs.rm(path.join(failed.folder, ENTRY));
    await fs.writeFile(path.join(failed.folder, "notes.txt"), "only here\n");
    await setLease(failed, { status: "retained" });
    await failed.close();
    expect(await row(failed)).toMatchObject({ state: "unavailable", errorCode: "AGENT_FILES_SAVE_FAILED" });
    const later = await warmRun();
    await setLease(later, { status: "retained" });
    await later.close();
    expect(await exists(later.folder)).toBe(false);
    expect(await fs.readFile(path.join(failed.folder, "notes.txt"), "utf8")).toBe("only here\n");
  });
});
