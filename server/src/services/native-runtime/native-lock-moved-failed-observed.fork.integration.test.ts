// Fork suite: restart recovery of a FAILED native run whose finalization still reads `observed`
// while the task's execution lock names another run (or none). The run has no result, no provider evidence and
// no live owner, so nothing else ever settles it: its workspace writer hold never ends and every new run on the
// task fails setup. Real Postgres, real files in an independent sandbox directory (same harness as
// cancelled-follower-workspace.fork.integration.test.ts).
import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { createSystemRecovery, failSystemRecovery, readSystemRecovery, SystemRecoveryFailure } from "../system-recovery-state.js";
import { continueFromLastSavedWorkspace } from "../workspace-recovery-fallback.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { activityLog, agents, applyPendingMigrations, closeRegisteredClients, companies, createDb, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations, nativeRunnerCheckpoints, workspaceOperations, controllerInstances } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { EnvironmentLease } from "@paperclipai/shared";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import type { StorageService } from "../../storage/types.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "../remote-workspaces.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { registerControllerInstanceDb, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { readRemoteWorkspaceWriterHold, remoteWorkspaceHoldRefusesStart } from "../remote-workspace-writer-hold.js";
import { WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS } from "../../modules/run-dispatch/index.js";
import { preserveOrphanedNativeWorkspace } from "./native-failed-workspace-recovery.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";

const exec = promisify(execFile);
const suite = recoveryPostgresSupport.supported ? describe : describe.skip;

suite("a failed native run whose finalization is still observed while the task's lock moved on (fork)", () => {
  let db: ReturnType<typeof createDb>, root: string, storage: StorageService, databaseUrl: string;
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | undefined;
  let ids: { company: string; agent: string; issue: string; run: string; environment: string; lease: string };
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("lock-moved-failed-observed-");
    databaseUrl = temporary.connectionString;
    await applyPendingMigrations(databaseUrl); db = createDb(databaseUrl);
  }, 120_000);
  afterAll(async () => {
    try { if (databaseUrl) await closeRegisteredClients(databaseUrl); }
    finally { await temporary?.cleanup(); }
  });
  beforeEach(async () => {
    registerControllerInstanceDb(db);
    vi.stubEnv("DATABASE_URL", databaseUrl); vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-lock-moved-")));
    storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" };
    ids = Object.fromEntries(["company", "agent", "issue", "run", "environment", "lease"].map(key => [key, randomUUID()])) as typeof ids;
    await db.insert(companies).values({ id: ids.company, name: "Lock moved proof", issuePrefix: "LMP" });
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
    await db.update(issues).set({ executionRunId: null, executionWorkspaceId: null }).where(eq(issues.companyId, ids.company));
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.companyId, ids.company));
    await db.delete(executionWorkspaces).where(eq(executionWorkspaces.companyId, ids.company));
    await db.delete(issues).where(eq(issues.companyId, ids.company));
    await db.delete(agents).where(eq(agents.companyId, ids.company));
    await db.delete(companies).where(eq(companies.id, ids.company));
    await db.delete(environments).where(eq(environments.id, ids.environment));
    await db.delete(controllerInstances);
    resetControllerInstanceLeaseForTests();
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
  async function target(name: string): Promise<Extract<AdapterExecutionTarget, { transport: "sandbox" }>> {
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
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: "daytona", leaseId: ids.lease,
      sandboxId: `allocation-${ids.lease}`, timeoutMs: 300_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }
  const lease = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, ids.lease)))[0]! as EnvironmentLease;
  const workspace = async (id: string) => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)))[0]!;

  /** `stopped_boot_expired` is the live shape: the owner ran in another container (its own process space and PID 7),
   * its boot is recorded stopped, and its lease lapsed. `live_boot_expired` is the same with a boot still renewing. */
  type Owner = "dead_expired" | "dead_unexpired" | "live_expired" | "live_unexpired" | "none"
    | "stopped_boot_expired" | "live_boot_expired";
  /** The first run edits and saves the workspace; a follow-up on the same box becomes the writer, then fails
   * during setup (its predecessor's session could not be retired), leaving its finalization `observed`. The
   * task's execution lock names another run, or no run. */
  async function failedObservedRun(options: {
    owner?: Owner | "dead_no_expiry"; lockHeldBy?: "other_run" | "none"; status?: "failed" | "running"; providerEvent?: boolean;
    checkpointProvider?: boolean; sessionIdAfter?: string; startedProcess?: boolean; result?: boolean;
    /** A save of the workspace was recorded for this run: its files may have changed. */
    snapshotOperation?: boolean;
    /** The setup refreshed the workspace configuration (an operation that is not file-neutral), as on the live row. */
    configRefresh?: boolean;
    /** Other run events: a warm attachment can submit a turn with no session event, and a turn is accepted before it starts. */
    events?: readonly string[];
    /** The run's own record says provider work started, or its checkpoint holds an active turn. */
    providerWorkStarted?: boolean; activeTurn?: boolean;
    /** How long ago the run failed (the workspace-busy cutoff is an hour). */
    endedAgoMs?: number;
    /** Other facts the run's own record holds: a person's Stop, a startup cancellation. */
    resultExtra?: Record<string, unknown>;
    /** The run holds a remote workspace claim that cannot be read (present, incomplete). */
    badRemoteClaim?: boolean;
    /** The workspace preservation cannot bind the run's lease to the prepared directory. */
    leaseCwdMismatch?: boolean;
    /** What the run's own record says it failed on. The live row failed on its predecessor's unproven retirement. */
    cause?: "native_predecessor_retirement_unproven" | "adapter_failed";
  } = {}) {
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId: ids.run,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId: null,
      source: { kind: "empty" } });
    const box = await target("warm-box");
    const first = await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId: ids.run, lease: await lease(), target: box });
    await fs.writeFile(path.join(first.remoteRoot, "notes.txt"), "step 1\n");
    const saved = await saveRemoteWorkspace({ db, storage, workspace: await workspace(reserved.id),
      runId: ids.run, lease: await lease(), target: box, assertOwned: async () => undefined });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), sessionIdAfter: "pi-session-1" })
      .where(eq(heartbeatRuns.id, ids.run));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, ids.lease));
    const runId = randomUUID(), leaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
      nativeIssueId: ids.issue, nativeSessionId: randomUUID(), status: "running", runtimeMode: "native",
      contextSnapshot: { issueId: ids.issue } });
    const [followUpLease] = await db.insert(environmentLeases).values({ id: leaseId, companyId: ids.company,
      environmentId: ids.environment, heartbeatRunId: runId, issueId: ids.issue, provider: "daytona",
      providerLeaseId: `allocation-${ids.lease}`, leasePolicy: "reuse_by_environment", status: "active" }).returning();
    const claimed = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null,
      existingWorkspaceId: reserved.id, source: { kind: "empty" } });
    const prepared = await prepareRemoteWorkspace({ db, storage, workspace: claimed, runId,
      lease: followUpLease as EnvironmentLease, target: { ...box, leaseId } });
    expect(prepared.remoteRoot).toBe(first.remoteRoot);
    if (options.badRemoteClaim) await db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{remoteWorkspace}', '{"state":"prepared"}'::jsonb)` })
      .where(eq(heartbeatRuns.id, runId));
    if (options.leaseCwdMismatch) await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || '{"remoteCwd":"/another/directory"}'::jsonb` })
      .where(eq(environmentLeases.id, leaseId));
    for (const eventType of options.events ?? []) await appendHeartbeatRunEvent(db, { companyId: ids.company, runId, agentId: ids.agent,
      eventType, stream: "system" });
    if (options.providerEvent) await appendHeartbeatRunEvent(db, { companyId: ids.company, runId, agentId: ids.agent,
      eventType: "session.started", stream: "system" });
    const [running] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const profile = { ...running!.runnerProfileJson,
      ...(options.activeTurn ? { sessionCheckpoint: { identity: { runId, companyId: ids.company, issueId: ids.issue,
        agentId: ids.agent, sessionId: running!.nativeSessionId }, activeTurnId: "turn-1", pendingRuntimeRequests: [] } } : {}),
      ...(options.checkpointProvider ? { sessionCheckpoint: { identity: { runId, companyId: ids.company, issueId: ids.issue,
        agentId: ids.agent, sessionId: running!.nativeSessionId }, providerSessionId: "pi-session-own", activeTurnId: null,
        pendingRuntimeRequests: [], terminalTurns: [], terminal: null, semanticResult: null } } : {}) };
    const hostHash = (await currentControllerProcess()).hostHash;
    const ownerStart = new Date((await readProcessStartedAt(process.pid)) ?? Date.now());
    const owner = options.owner ?? "dead_expired";
    const bootId = randomUUID();
    const otherSpace = owner === "stopped_boot_expired" || owner === "live_boot_expired";
    if (otherSpace) await db.insert(controllerInstances).values({ bootId, processSpace: "another-container-space", pid: 7,
      startedAt: new Date(Date.now() - 3 * 3_600_000), renewedAt: new Date(Date.now() - (owner === "live_boot_expired" ? 1_000 : 600_000)),
      leaseExpiresAt: new Date(Date.now() + (owner === "live_boot_expired" ? 60_000 : -300_000)),
      stoppedAt: owner === "stopped_boot_expired" ? new Date(Date.now() - 400_000) : null });
    const ownerColumns = owner === "none" ? {} : {
      leaseOwner: `${randomUUID()}:${randomUUID()}`, controllerBootId: otherSpace ? bootId : randomUUID(),
      controllerHostHash: otherSpace ? "another-container-space" : hostHash, controllerGeneration: 1,
      leaseExpiresAt: owner === "dead_no_expiry" ? null : new Date(Date.now() + (owner.endsWith("_unexpired") ? 10 * 60_000 : -5 * 60_000)),
      controllerPid: otherSpace ? 7 : owner.startsWith("live") ? process.pid : 2_000_000_004,
      controllerProcessStartedAt: owner.startsWith("live") ? ownerStart : new Date("2026-09-04T10:00:00.000Z"),
    };
    const [failed] = await db.update(heartbeatRuns).set({ status: options.status ?? "failed", finishedAt: new Date(Date.now() - (options.endedAgoMs ?? 0)),
      stderrExcerpt: "setup output: cloning client-acme-private-repo", errorCode: "adapter_failed", error: "The previous run's session on this sandbox could not be retired (runner_port_holder_owner_not_settled).",
      ...(options.sessionIdAfter ? { sessionIdAfter: options.sessionIdAfter } : {}),
      ...(options.startedProcess ? { processPid: 4242, processStartedAt: new Date() } : {}),
      // The live row shape: the setup failure's cause is kept in the result.
      resultJson: { failureCause: options.cause ?? "adapter_failed", stopReason: "adapter_failed",
        ...(options.providerWorkStarted ? { executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } : {}),
        ...(options.resultExtra ?? {}) },
      runnerProfileJson: profile,
    }).where(eq(heartbeatRuns.id, runId)).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: ids.company, runId, issueId: ids.issue, phase: "observed",
      recoveryState: "pending", ...ownerColumns } as never);
    // Its workspace finalization failed before any save: a receipt that wraps a save, not a file change.
    await db.insert(workspaceOperations).values({ companyId: ids.company, heartbeatRunId: runId, executionWorkspaceId: reserved.id,
      phase: "workspace_finalize", status: "failed", startedAt: new Date(), finishedAt: new Date() } as never);
    if (options.configRefresh) await db.insert(workspaceOperations).values({ companyId: ids.company, heartbeatRunId: runId,
      executionWorkspaceId: reserved.id, phase: "workspace_config_freshness", status: "succeeded", startedAt: new Date(),
      finishedAt: new Date() } as never);
    if (options.snapshotOperation) await db.insert(workspaceOperations).values({ companyId: ids.company, heartbeatRunId: runId,
      executionWorkspaceId: reserved.id, phase: "remote_workspace_snapshot", status: "running", startedAt: new Date() } as never);
    let otherRunId: string | null = null;
    if ((options.lockHeldBy ?? "other_run") === "other_run") {
      otherRunId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: otherRunId, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
        nativeIssueId: ids.issue, status: "failed", runtimeMode: "native", finishedAt: new Date(), contextSnapshot: { issueId: ids.issue } });
    }
    await db.update(issues).set({ executionRunId: otherRunId, executionWorkspaceId: reserved.id, status: "blocked" }).where(eq(issues.id, ids.issue));
    return { runId, run: failed!, workspaceId: reserved.id, saved, remoteRoot: prepared.remoteRoot, otherRunId, box, leaseId };
  }

  /** A later run on the task takes the workspace the failed run held. Throws the setup refusal when a writer still holds it. */
  async function nextRunReserves(workspaceId: string) {
    const nextRunId = randomUUID(), nextLeaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: nextRunId, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
      nativeIssueId: ids.issue, status: "running", runtimeMode: "native", contextSnapshot: { issueId: ids.issue } });
    const [nextLease] = await db.insert(environmentLeases).values({ id: nextLeaseId, companyId: ids.company,
      environmentId: ids.environment, heartbeatRunId: nextRunId, issueId: ids.issue, provider: "daytona",
      providerLeaseId: `allocation-${ids.lease}`, leasePolicy: "reuse_by_environment", status: "active" }).returning();
    const claimed = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId: nextRunId,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null,
      existingWorkspaceId: workspaceId, source: { kind: "empty" } });
    return prepareRemoteWorkspace({ db, storage, workspace: claimed, runId: nextRunId,
      lease: nextLease as EnvironmentLease, target: { ...(await target("next-box")), leaseId: nextLeaseId } });
  }

  const recover = async (runId: string) => {
    const successor = { bootId: randomUUID(), pid: process.pid,
      processStartedAt: new Date((await readProcessStartedAt(process.pid)) ?? Date.now()) };
    return (await claimNativeRestartRecoveries({ db, controller: successor, restartKind: "hard", now: new Date(), runIds: [runId] }))[0];
  };
  const finalization = async (runId: string) =>
    (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
  const run = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
  /** What workspace reservation reads for the task's next run: whether the writer's hold refuses it outright. */
  const nextRunRefused = async (workspaceId: string) => remoteWorkspaceHoldRefusesStart(await readRemoteWorkspaceWriterHold(db, {
    companyId: ids.company, authority: (await writer(workspaceId))!, runId: randomUUID() }));
  const writer = async (workspaceId: string) => readRemoteWorkspaceAuthority((await workspace(workspaceId)).metadata);

  it.each([
    ["other_run", "stopped_boot_expired"], ["none", "stopped_boot_expired"], ["other_run", "dead_expired"], ["other_run", "none"],
  ] as const)("settles it to terminal_failure and hands an unchanged workspace on when the lock names %s and the owner is %s, and the next run can prepare", async (lockHeldBy, owner) => {
    const f = await failedObservedRun({ lockHeldBy, owner });
    // Before: the writer hold is held by the failed run and a new run is refused.
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: true, writerRunId: f.runId });
    await recover(f.runId);
    expect(await finalization(f.runId)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null, resultId: null });
    expect(await run(f.runId)).toMatchObject({ status: "failed", nativePhase: "terminal_failure", errorCode: "adapter_failed" });
    // The workspace is handed on at the saved version it started from; nothing in it was deleted.
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: false, writerRunId: null, snapshotId: f.saved!.snapshotId });
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId))).length).toBe(1);
    // The task's lock is left exactly as it was (it never named this run).
    expect((await db.select().from(issues).where(eq(issues.id, ids.issue)))[0]!.executionRunId).toBe(f.otherRunId);
    // A new run on the task is no longer refused for an unfinished writer.
    expect((await nextRunReserves(f.workspaceId)).remoteRoot).toBeTruthy();
  }, 90_000);

  // The live shape: the failed run's setup refreshed the workspace configuration, so its files cannot be proven
  // unchanged. The run settles, the system records its own save of the files (nothing handed on, nothing dropped),
  // and the task's next run waits for that save instead of failing setup.
  it.each(["other_run", "none"] as const)("settles it and records the system-owned save of its files when the lock names %s (the live shape)", async lockHeldBy => {
    const f = await failedObservedRun({ lockHeldBy, owner: "stopped_boot_expired", configRefresh: true,
      cause: "native_predecessor_retirement_unproven", endedAgoMs: WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000 });
    expect(await nextRunRefused(f.workspaceId)).toBe(true);
    await recover(f.runId);
    expect(await finalization(f.runId)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null, resultId: null });
    expect(await run(f.runId)).toMatchObject({ status: "failed", nativePhase: "terminal_failure",
      resultJson: expect.objectContaining({ workspaceRestoreFailure: "restore_failed" }) });
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issue));
    expect(holds).toHaveLength(1);
    expect(holds[0]).toMatchObject({ ownerType: "system", fingerprint: `native-workspace:${f.runId}` });
    // The files are kept: the writer still holds its dirty epoch until its save runs.
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: true, writerRunId: f.runId });
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");
    expect(await nextRunRefused(f.workspaceId)).toBe(false);
    // The orphan lease sweep's save entry finds the save already recorded and records nothing twice. The files are
    // unsaved, so the sandbox lease is released when the system's save has run, not at the settle.
    const [failedLease] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, f.runId));
    expect(await preserveOrphanedNativeWorkspace(db, failedLease!)).toBe(false);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issue))).toHaveLength(1);
    await recover(f.runId);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issue))).toHaveLength(1);
  }, 90_000);

  // The clean-baseline shortcut hands the workspace on at the saved version. When the run failed on an unproven
  // predecessor retirement, that Runner may still write: nothing is handed on as unchanged. The system-owned save is
  // recorded (and its capture waits for the allocation fence), the writer keeps its dirty hold.
  // The recovery history is kept with the coordinator and read by people: the run's stderr (private setup output) stays in the run.
  it("records no stderr of the run in the settled coordinator history", async () => {
    const f = await failedObservedRun({ owner: "stopped_boot_expired" });
    await recover(f.runId);
    expect(JSON.stringify((await finalization(f.runId)).recoveryHistory)).not.toContain("client-acme-private-repo");
    expect((await run(f.runId)).stderrExcerpt).toContain("client-acme-private-repo");
  }, 60_000);

  // The final save of a recovery can certify "unchanged" from the failed follower's own rows: it never saw what an earlier
  // Runner wrote before it exited. For that class the caller asks for a real capture and gets one.
  it("a final save that may not release as unchanged captures the files instead of certifying them", async () => {
    const f = await failedObservedRun({ owner: "stopped_boot_expired", cause: "native_predecessor_retirement_unproven" });
    const saved = await saveRemoteWorkspace({ db, storage, workspace: await workspace(f.workspaceId), runId: f.runId,
      lease: (await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId)))[0]! as EnvironmentLease,
      target: { ...f.box, leaseId: f.leaseId }, assertOwned: async () => undefined, allowUnchangedRelease: false } as Parameters<typeof saveRemoteWorkspace>[0]);
    // A real capture ran (equal bytes may still reuse the saved snapshot); the release shortcut records no snapshot operation.
    const operations = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, f.runId),
      eq(workspaceOperations.phase, "remote_workspace_snapshot")));
    expect(operations.length).toBeGreaterThan(0);
    expect(saved.sha256).toBe(f.saved.sha256);
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: false, writerRunId: null });
  }, 90_000);

  // A hold whose source can never be verified is settled by the fallback: it reads the live box into an unverified archive,
  // stops it and abandons the epoch. For a run that failed on an unproven predecessor retirement nothing is read, stopped or
  // abandoned until no earlier Runner is proven to remain: the hold stays.
  it("the fallback of an unverifiable hold reads nothing while an earlier Runner is not proven gone", async () => {
    const f = await failedObservedRun({ owner: "stopped_boot_expired", cause: "native_predecessor_retirement_unproven" });
    await recover(f.runId);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issue));
    const current = readSystemRecovery(hold!.evidence) ?? createSystemRecovery(f.runId);
    const exhausted = failSystemRecovery(current, new SystemRecoveryFailure("allocation_ownership_ambiguous", "service_required"), {});
    await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, systemRecovery: exhausted } }).where(eq(issueRecoveryActions.id, hold!.id));
    expect(readSystemRecovery((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id)))[0]!.evidence)?.state).toBe("exhausted");
    const stopped: string[] = [];
    const result = await continueFromLastSavedWorkspace({ db, companyId: ids.company, issueId: ids.issue, runId: f.runId, actionId: hold!.id,
      ownership: { token: randomUUID(), assertHeld: async () => undefined } as never,
      environmentRuntime: { retryPendingSandboxTeardown: async () => { stopped.push("stop"); throw new Error("must not stop"); } } as never });
    expect(result).toEqual({ kind: "ineligible", reason: "predecessor_runner_unproven" });
    expect(stopped).toEqual([]);
    expect(await db.select().from(workspaceOperations).where(eq(workspaceOperations.phase, "workspace_recovery_quarantine"))).toEqual([]);
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: true, writerRunId: f.runId });
  }, 90_000);

  // The same hold is also picked up by the fresh continuation, which abandons the dirty epoch (the next turn would get the
  // older snapshot) and marks the hold restored. After its wait bound, with the predecessor's bytes changed on the box and
  // no recorded Runner exit, it must not abandon.
  it("a fresh continuation past its wait bound does not abandon the epoch while the predecessor's exit is not recorded", async () => {
    const f = await failedObservedRun({ lockHeldBy: "none", owner: "stopped_boot_expired", cause: "native_predecessor_retirement_unproven" });
    await recover(f.runId);
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, ids.issue));
    await fs.writeFile(path.join(f.remoteRoot, "notes.txt"), "step 1\nlate edit of the earlier Runner\n");
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issue));
    const exhausted = failSystemRecovery(readSystemRecovery(hold!.evidence) ?? createSystemRecovery(f.runId),
      new SystemRecoveryFailure("allocation_ownership_ambiguous", "service_required"), {});
    await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, systemRecovery: exhausted } }).where(eq(issueRecoveryActions.id, hold!.id));
    await db.update(issueRecoveryActions).set({ createdAt: new Date(Date.now() - 3 * 3_600_000) }).where(eq(issueRecoveryActions.id, hold!.id));
    const result = await ensureFreshContinuation(db, { companyId: ids.company, runId: f.runId, trigger: "held_recovery", now: new Date(Date.now() + 3 * 3_600_000) });
    expect(result.kind).not.toBe("continued");
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: true, writerRunId: f.runId });
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toContain("late edit");
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id)))[0]!.outcome).not.toBe("restored");
    expect((await workspace(f.workspaceId)).metadata?.remoteWorkspaceAbandonedEpochs ?? []).toEqual([]);
  }, 90_000);

  // After a successful recovery (the files saved, the writer released) nothing is left to protect: the continuation restores
  // from that save and runs. The wait for a predecessor Runner stop applies only while the epoch is dirty and unsaved.
  it("a fresh continuation proceeds once workspace recovery has saved the files", async () => {
    const f = await failedObservedRun({ lockHeldBy: "none", owner: "stopped_boot_expired", cause: "native_predecessor_retirement_unproven" });
    await recover(f.runId);
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, ids.issue));
    await fs.writeFile(path.join(f.remoteRoot, "notes.txt"), "step 1\nedit saved by the recovery\n");
    await saveRemoteWorkspace({ db, storage, workspace: await workspace(f.workspaceId), runId: f.runId,
      lease: (await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId)))[0]! as EnvironmentLease,
      target: { ...f.box, leaseId: f.leaseId }, assertOwned: async () => undefined, allowUnchangedRelease: false } as Parameters<typeof saveRemoteWorkspace>[0]);
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: false, writerRunId: null });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issue));
    const state = readSystemRecovery(hold!.evidence) ?? createSystemRecovery(f.runId);
    await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, systemRecovery: { ...state, state: "complete" } }, createdAt: new Date(Date.now() - 3 * 3_600_000) })
      .where(eq(issueRecoveryActions.id, hold!.id));
    const result = await ensureFreshContinuation(db, { companyId: ids.company, runId: f.runId, trigger: "held_recovery", now: new Date(Date.now() + 3 * 3_600_000) });
    expect(result).not.toMatchObject({ reason: "predecessor_runner_unproven" });
    expect(result.kind).toBe("continued");
  }, 90_000);

  it("does not hand the workspace on as unchanged when the run failed on an unproven predecessor retirement", async () => {
    const f = await failedObservedRun({ owner: "stopped_boot_expired", cause: "native_predecessor_retirement_unproven" });
    await recover(f.runId);
    expect(await finalization(f.runId)).toMatchObject({ phase: "terminal_failure", leaseOwner: null });
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: true, writerRunId: f.runId });
    expect(await run(f.runId)).toMatchObject({ resultJson: expect.objectContaining({ workspaceRestoreFailure: "restore_failed" }) });
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issue));
    expect(holds).toHaveLength(1);
    expect(holds[0]).toMatchObject({ ownerType: "system", fingerprint: `native-workspace:${f.runId}` });
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");
  }, 90_000);

  // NEVER OK: files that may have changed are never handed on as unchanged and never deleted: the run settles, its
  // workspace keeps the full-save hold (restore_failed) and the sandbox files stay where they are.
  it("settles the run but keeps the workspace held with its files when a save was recorded", async () => {
    const f = await failedObservedRun({ snapshotOperation: true });
    await fs.writeFile(path.join(f.remoteRoot, "unsaved.txt"), "edited after the baseline\n");
    await recover(f.runId);
    expect(await finalization(f.runId)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, resultId: null });
    expect(await run(f.runId)).toMatchObject({ nativePhase: "terminal_failure", resultJson: expect.objectContaining({ workspaceRestoreFailure: "restore_failed" }) });
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: true, writerRunId: f.runId });
    expect(await fs.readFile(path.join(f.remoteRoot, "unsaved.txt"), "utf8")).toBe("edited after the baseline\n");
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");
  }, 90_000);

  // NEVER OK: each of these keeps today's answer (blocked, no write): the run is not provably a never-started,
  // ownerless failure.
  it.each([
    ["a provider event was recorded", { providerEvent: true }],
    ["a checkpoint names a provider session", { checkpointProvider: true }],
    ["the run recorded a provider session", { sessionIdAfter: "pi-session-own" }],
    ["the run recorded a process", { startedProcess: true }],
    ["a warm attachment and an accepted turn were recorded, with no turn.started", { events: ["run.attached", "turn.accepted"] }],
    ["a tool event was recorded", { events: ["tool.execution.completed"] }],
    ["a semantic tool event was recorded", { events: ["semantic_tool.requested"] }],
    ["a session reconciliation was recorded", { events: ["session.reconciled"] }],
    ["the run's own record says provider work started", { providerWorkStarted: true }],
    ["its checkpoint holds an active turn", { activeTurn: true }],
    ["the controller that ran it is alive and its lease expired", { owner: "live_expired" }],
    ["the controller that ran it is alive and its lease holds", { owner: "live_unexpired" }],
    ["the lease holds although its controller is gone", { owner: "dead_unexpired" }],
    ["its boot in another process space still renews and its lease lapsed", { owner: "live_boot_expired" }],
    ["the run is still running", { status: "running" }],
    ["a person pressed Stop", { resultExtra: { personStop: { pressedAt: "2026-12-18T08:00:00.000Z", userId: "u" } } }],
    ["a person's Stop is held", { resultExtra: { personStopHeld: { pressedAt: "2026-12-18T08:00:00.000Z", userId: "u" } } }],
    ["a startup cancellation was requested", { resultExtra: { startupCancellation: { requestedAt: "2026-12-18T08:00:00.000Z" } } }],
    ["its owner holds a lease with no expiry", { owner: "dead_no_expiry" }],
    ["it holds a remote workspace claim that cannot be read", { badRemoteClaim: true }],
    ["the preservation cannot bind the lease to the prepared directory and records nothing", { leaseCwdMismatch: true }],
  ] as const)("stays blocked, with no write, when %s", async (_label, options) => {
    const f = await failedObservedRun(options as Parameters<typeof failedObservedRun>[0]);
    const before = { finalization: await finalization(f.runId), run: await run(f.runId), writer: await writer(f.workspaceId) };
    const disposition = await recover(f.runId);
    expect(disposition).toEqual({ kind: "blocked", runId: f.runId, reason: "issue_execution_lock_changed" });
    const after = await finalization(f.runId);
    expect(after.phase).toBe("observed");
    expect(after.leaseOwner).toBe(before.finalization.leaseOwner);
    expect((await run(f.runId)).nativePhase).toBe(before.run.nativePhase);
    expect(await writer(f.workspaceId)).toMatchObject({ dirty: true, writerRunId: f.runId });
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");
  }, 90_000);
});
