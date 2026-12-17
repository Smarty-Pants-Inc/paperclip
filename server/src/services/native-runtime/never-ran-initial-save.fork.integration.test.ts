// Fork suite: a native run cut off before the controller ever sent its Runner a command (a controller restart right
// after preparation) changed nothing after its own initial save. Where the restore hold would first be created, its
// workspace is handed on at that saved version instead, so the task does not queue behind a pointless save. Real
// Postgres, real files in an independent sandbox directory; the entry is the one the failed-run path calls
// (preserveNativeFailedWorkspace).
import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { activityLog, agents, applyPendingMigrations, closeRegisteredClients, companies, createDb, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations, nativeRunnerCheckpoints, workspaceOperations } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { EnvironmentLease } from "@paperclipai/shared";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import type { StorageService } from "../../storage/types.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace } from "../remote-workspaces.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { preserveNativeFailedWorkspace } from "./native-failed-workspace-recovery.js";

const exec = promisify(execFile);
const suite = recoveryPostgresSupport.supported ? describe : describe.skip;

suite("a native run cut off before any Runner command hands its initial save on (fork)", () => {
  let db: ReturnType<typeof createDb>, root: string, storage: StorageService, databaseUrl: string;
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | undefined;
  let ids: { company: string; agent: string; issue: string; run: string; environment: string; lease: string };
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("never-ran-initial-save-");
    databaseUrl = temporary.connectionString;
    await applyPendingMigrations(databaseUrl); db = createDb(databaseUrl);
  }, 120_000);
  afterAll(async () => {
    try { if (databaseUrl) await closeRegisteredClients(databaseUrl); }
    finally { await temporary?.cleanup(); }
  });
  beforeEach(async () => {
    vi.stubEnv("DATABASE_URL", databaseUrl); vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-never-ran-initial-save-")));
    storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" };
    ids = Object.fromEntries(["company", "agent", "issue", "run", "environment", "lease"].map(key => [key, randomUUID()])) as typeof ids;
    await db.insert(companies).values({ id: ids.company, name: "Cancelled follower proof", issuePrefix: "CFP" });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "Native worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `Sandbox ${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Use a remote workspace", status: "in_progress", assigneeAgentId: ids.agent });
    await db.insert(heartbeatRuns).values({ id: ids.run, companyId: ids.company, agentId: ids.agent, nativeIssueId: ids.issue,
      runtimeMode: "native", status: "running" });
    await db.insert(environmentLeases).values({ id: ids.lease, companyId: ids.company, environmentId: ids.environment,
      heartbeatRunId: ids.run, issueId: ids.issue, provider: "daytona", providerLeaseId: `allocation-${ids.lease}`, status: "active" });
  });
  afterEach(async () => {
    for (const row of await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company))) {
      if (row.objectKey) await storage.deleteObject(ids.company, row.objectKey).catch(() => undefined);
    }
    await db.delete(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company));
    await db.delete(workspaceOperations).where(eq(workspaceOperations.companyId, ids.company));
    await db.delete(activityLog).where(eq(activityLog.companyId, ids.company));
    await db.delete(environmentLeases).where(eq(environmentLeases.companyId, ids.company));
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.companyId, ids.company));
    await db.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.companyId, ids.company));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, ids.company));
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, ids.company));
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.companyId, ids.company));
    await db.update(issues).set({ executionWorkspaceId: null }).where(eq(issues.companyId, ids.company));
    await db.delete(executionWorkspaces).where(eq(executionWorkspaces.companyId, ids.company));
    await db.delete(issues).where(eq(issues.companyId, ids.company));
    await db.delete(agents).where(eq(agents.companyId, ids.company));
    await db.delete(companies).where(eq(companies.id, ids.company));
    await db.delete(environments).where(eq(environments.id, ids.environment));
    await fs.rm(root, { recursive: true, force: true }); vi.unstubAllEnvs();
  });

  async function transfer(operations: Parameters<NonNullable<CommandManagedRuntimeRunner["syncIn"]>>[0]) {
    const results = [];
    for (const operation of operations) {
      let bytes = 0;
      for (const file of operation.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
        if (file.kind === "file") bytes += (await fs.stat(file.targetPath)).size;
      }
      results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
    }
    return { operations: results };
  }
  /** An independent sandbox directory with a command runner, as a remote sandbox target. */
  async function target(name: string, leaseId = ids.lease): Promise<Extract<AdapterExecutionTarget, { transport: "sandbox" }>> {
    const remoteCwd = path.join(root, name); await fs.mkdir(remoteCwd);
    const runner: CommandManagedRuntimeRunner = {
      execute: async input => {
        try {
          const result = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd,
            env: { ...process.env, ...input.env }, timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024 });
          return { exitCode: 0, stdout: result.stdout, stderr: result.stderr, timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
        } catch (error) {
          const failed = error as { code?: number; stdout?: string; stderr?: string };
          return { exitCode: typeof failed.code === "number" ? failed.code : 1, stdout: failed.stdout ?? "", stderr: failed.stderr ?? "",
            timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
        }
      },
      syncIn: async operations => transfer(operations), syncOut: async operations => transfer(operations),
    };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: "daytona", leaseId,
      sandboxId: `allocation-${leaseId}`, timeoutMs: 300_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }
  const lease = async (id = ids.lease) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]! as EnvironmentLease;
  const workspace = async (id: string) => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)))[0]!;

  /** The first run of a new remote workspace: its preparation committed the initial save, then a controller
   * restart cut it off. commanded: the controller had already sent the Runner a command. listener: the older
   * failure where the local runtime API listener was unavailable (files can change with no Runner command). */
  async function firstRunCutOff(options: { commanded?: boolean; listener?: boolean; provisioned?: boolean;
    cancelledObserved?: boolean; cause?: string } = {}) {
    const cause = options.cause ?? "native_session_interrupted";
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId: ids.run,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId: null,
      source: { kind: "empty" } });
    const box = await target("first-run-box");
    await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId: ids.run, lease: await lease(), target: box });
    const authority = readRemoteWorkspaceAuthority((await workspace(reserved.id)).metadata)!;
    expect(authority).toMatchObject({ epoch: 1, dirty: true, writerRunId: ids.run });
    if (options.commanded) {
      const identity = { runId: ids.run, runnerInstanceId: "runner-1", environmentLeaseId: "environment-lease-1",
        normalizedSessionId: "session-1", turnId: `turn-${ids.run}`, itemId: `item-${ids.run}` };
      const commands = [{ schema: "paperclip.prp.command.v1", commandId: "command_prp_1", controllerSeq: 1, type: "run.prepare",
        issuedAt: new Date().toISOString(), payload: {}, status: "completed", result: null }];
      const state = { schema: "paperclip.runner.durable.control-plane-state.v2", identity, tickets: {}, leases: {},
        connectionCount: 1, commandDeliveryCounts: {}, duplicateCommandResults: 0, freshBootstraps: 0, malformedFrames: 0,
        lastLeaseId: null, lastLeaseExpiresAt: null, checkpointEventPolicy: "control-v1" };
      const records = new Map<string, string>([
        ["header", JSON.stringify({ schema: "paperclip.runner.controller-checkpoint.v2", runnerVersion: "0.1.0",
          runnerDigest: `sha256:${"a".repeat(64)}`, state })],
        ["cursor", JSON.stringify({ ackedSourceSeq: 0, replayDeliveries: 0, commandCount: commands.length, eventCount: 0 })],
        ...commands.map(command => [`command:${command.controllerSeq}`, JSON.stringify(command)] as [string, string]),
      ]);
      const { decodeDurablePrpCheckpoint } = await import("../../vendor/paperclip-runner/index.js");
      const { insertMigratedNativeRunnerCheckpoint } = await import("./native-runner-checkpoint.js");
      await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId: ids.company, issueId: ids.issue, runId: ids.run },
        decodeDurablePrpCheckpoint(records)));
    }
    if (options.provisioned) await db.insert(workspaceOperations).values({ companyId: ids.company, heartbeatRunId: ids.run,
      executionWorkspaceId: reserved.id, phase: "remote_workspace_provision", status: "succeeded", startedAt: new Date() } as never);
    const [failed] = await db.update(heartbeatRuns).set({ status: options.cancelledObserved ? "cancelled" : "failed", finishedAt: new Date(),
      errorCode: cause,
      error: options.listener ? "local_runtime_api_listener_unavailable" : cause, nativePhase: "terminal_failure",
    }).where(eq(heartbeatRuns.id, ids.run)).returning();
    expect(failed!.runnerProfileJson?.remoteWorkspace).toMatchObject({ state: "prepared", epoch: 1, snapshotId: authority.snapshotId });
    await db.insert(nativeRunFinalizations).values({ companyId: ids.company, runId: ids.run, issueId: ids.issue,
      phase: options.cancelledObserved ? "observed" : "terminal_failure",
      recoveryState: "blocked", failureCode: cause,
      ...(options.listener ? { failureDetail: { originalFailureCode: "native_session_interrupted",
        message: "local_runtime_api_listener_unavailable", recoveryMode: "ambiguous_state", providerSessionEstablished: false,
        providerEventsExist: false, checkpointExists: false } } : {}) } as never);
    return { run: failed!, workspaceId: reserved.id, snapshotId: authority.snapshotId! };
  }

  const held = async () => {
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ids.run));
    return { result: after!.resultJson, blocker: await getExecutionBlocker(db, ids.company, ids.issue) };
  };

  it.each(["native_session_interrupted", "native_restart_recovery_blocked"])(
    "hands on the initial save of a run cut off before any Runner command (%s): no restore hold, nothing blocks", async cause => {
    const f = await firstRunCutOff({ cause });
    await preserveNativeFailedWorkspace(db, f.run);
    const after = await held();
    expect(after.result?.workspaceRestoreFailure).toBeUndefined();
    expect(after.blocker).toBeNull();
    expect(readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata))
      .toMatchObject({ dirty: false, writerRunId: null, snapshotId: f.snapshotId });
    const [released] = await db.select().from(activityLog).where(eq(activityLog.action, "workspace.snapshot_skipped_unchanged"));
    expect(released?.details).toMatchObject({ reason: "never_ran_initial_save", snapshotId: f.snapshotId });
  }, 60_000);

  it.each([["the same sandbox allocation reuses the old folder in place", true],
    ["a new sandbox allocation restores the initial save", false]] as const)(
    "the next run prepares after the release: %s", async (_label, sameAllocation) => {
    const f = await firstRunCutOff();
    await preserveNativeFailedWorkspace(db, f.run);
    const old = readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata)!.location!;
    // A process left in the old sandbox could still write there after the cut-off.
    await fs.writeFile(path.join(old.remoteCwd, "late-write.txt"), "after the cut-off");
    const next = randomUUID(), nextLease = randomUUID();
    await db.insert(heartbeatRuns).values({ id: next, companyId: ids.company, agentId: ids.agent, nativeIssueId: ids.issue,
      runtimeMode: "native", status: "running" });
    await db.insert(environmentLeases).values({ id: nextLease, companyId: ids.company, environmentId: ids.environment,
      heartbeatRunId: next, issueId: ids.issue, provider: "daytona", status: "active",
      providerLeaseId: sameAllocation ? `allocation-${ids.lease}` : `allocation-${nextLease}` });
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId: next,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null,
      existingWorkspaceId: f.workspaceId, source: { kind: "empty" } });
    const box = sameAllocation ? { ...(await target("next-box", nextLease)), remoteCwd: path.dirname(old.remoteCwd) }
      : await target("next-box", nextLease);
    await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId: next, lease: await lease(nextLease), target: box });
    const now = readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata)!;
    expect(now).toMatchObject({ epoch: 2, writerRunId: next });
    if (sameAllocation) {
      expect(now.location!.remoteCwd).toBe(old.remoteCwd);
      expect(await fs.readFile(path.join(now.location!.remoteCwd, "late-write.txt"), "utf8")).toBe("after the cut-off");
    } else {
      expect(now.location!.remoteCwd).not.toBe(old.remoteCwd);
      await expect(fs.stat(path.join(now.location!.remoteCwd, "late-write.txt"))).rejects.toMatchObject({ code: "ENOENT" });
    }
    expect(await getExecutionBlocker(db, ids.company, ids.issue)).toBeNull();
  }, 60_000);

  it("the task's continuation starts at once instead of waiting on a save for that run", async () => {
    const { ensureFreshContinuation } = await import("../fresh-continuation-fallback.js");
    const f = await firstRunCutOff();
    await preserveNativeFailedWorkspace(db, f.run);
    const result = await ensureFreshContinuation(db, { companyId: ids.company, runId: f.run.id, trigger: "held_recovery" });
    // It continues at once (a recorded continuation the worker delivers), instead of waiting on the queued save
    // until the 600 s bound (exact_recovery_pending / workspace_recovery_owns_restore before this change).
    expect(result).toMatchObject({ kind: "continued", delivery: "recorded" });
  }, 60_000);

  it.each([
    ["the controller had sent the Runner a command", { commanded: true }],
    ["the run failed on the unavailable local runtime listener", { listener: true }],
    ["its preparation ran a provision command", { provisioned: true }],
    ["it failed for another cause", { cause: "adapter_failed" }],
    ["it was cancelled while its coordinator still reads observed (the cancel path is unchanged)", { cancelledObserved: true }],
  ] as const)("keeps the restore hold when %s", async (_label, options) => {
    const f = await firstRunCutOff(options);
    await preserveNativeFailedWorkspace(db, f.run, "cancelledObserved" in options ? { allowPreterminal: true } : undefined);
    const after = await held();
    expect(after.result).toMatchObject({ workspaceRestoreFailure: "restore_failed" });
    expect(after.blocker).not.toBeNull();
    expect(readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata)).toMatchObject({ dirty: true, writerRunId: ids.run });
  }, 60_000);
});
