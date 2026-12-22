// Fork suite: a warm follow-up stopped while it was starting (a Board pause before its first turn) hands its
// workspace on at the saved version instead of recording a file-restore hold, and only when the existing
// fail-closed proof (remote-workspace-unchanged-proof.ts) clears it. Real Postgres, real files in an
// independent sandbox directory, a real controller journal; the cancel-path entry is the one run control calls
// for a cancelled native run with a prepared workspace (preserveNativeFailedWorkspace, allowPreterminal).
import { createHash, randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { activityLog, agents, applyPendingMigrations, closeRegisteredClients, companies, createDb, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations, nativeRunnerCheckpoints, workspaceOperations } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { EnvironmentLease } from "@paperclipai/shared";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import type { StorageService } from "../../storage/types.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "../remote-workspaces.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { buildEffectiveRunWorkspaceConfigMetadata, recordWorkspaceConfigFreshnessOperation, resolveExecutionWorkspaceConfigFreshness } from "../heartbeat/workspaces.js";
import { workspaceOperationService } from "../workspace-operations.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { preserveNativeFailedWorkspace } from "./native-failed-workspace-recovery.js";
import { UNRESTORED_FILES_NEXT_ACTION } from "../legacy-execution-recovery.js";

const exec = promisify(execFile);
const suite = recoveryPostgresSupport.supported ? describe : describe.skip;

suite("a warm follow-up stopped while starting hands its unchanged workspace on (fork)", () => {
  let db: ReturnType<typeof createDb>, root: string, storage: StorageService, databaseUrl: string;
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | undefined;
  let ids: { company: string; agent: string; issue: string; run: string; environment: string; lease: string };
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("cancelled-follower-workspace-");
    databaseUrl = temporary.connectionString;
    await applyPendingMigrations(databaseUrl); db = createDb(databaseUrl);
  }, 120_000);
  afterAll(async () => {
    try { if (databaseUrl) await closeRegisteredClients(databaseUrl); }
    finally { await temporary?.cleanup(); }
  });
  beforeEach(async () => {
    vi.stubEnv("DATABASE_URL", databaseUrl); vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-cancelled-follower-")));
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

  /** The follow-up's own controller journal: the completed run.attach that handed the live Runner over from the
   * inherited run, then the given commands of its own (a Stop's completed runner.suspend by default). */
  async function insertWarmHandoverJournal(input: { runId: string; inheritedRunId: string; commands: readonly string[] }) {
    const canonical = (value: unknown): string => value === null || typeof value !== "object" ? JSON.stringify(value)
      : Array.isArray(value) ? `[${value.map(canonical).join(",")}]`
      : `{${Object.keys(value).sort().map(key => `${JSON.stringify(key)}:${canonical((value as Record<string, unknown>)[key])}`).join(",")}}`;
    const digest = (value: unknown) => createHash("sha256").update(canonical(value)).digest("hex");
    const shared = { runnerInstanceId: "runner-1", environmentLeaseId: "environment-lease-1", normalizedSessionId: "session-1" };
    const identity = (runId: string) => ({ ...shared, runId, turnId: `turn-${runId}`, itemId: `item-${runId}` });
    const runnerVersion = "0.1.0", runnerDigest = `sha256:${"a".repeat(64)}`, connection = { mode: "fixture" };
    const attach = { schema: "paperclip.prp.command.v1", commandId: "command_attach_1", controllerSeq: 9, type: "run.attach",
      issuedAt: new Date().toISOString(), payload: { paperclipNextAuthority: { identity: identity(input.runId), connection } } };
    const result = { status: "completed", commandId: attach.commandId, commandType: "run.attach", controllerSeq: attach.controllerSeq };
    const body = { schema: "paperclip.runner.warm-transition.v1", oldIdentity: identity(input.inheritedRunId),
      newIdentity: identity(input.runId), commandId: attach.commandId, controllerSeq: attach.controllerSeq,
      commandFingerprint: digest({ ...attach, deadlineAt: null, precondition: null }), resultDigest: digest(result),
      oldAckedSourceSeq: 12, connection, runnerVersion, runnerDigest, leaseId: "credential-lease-1",
      leaseExpiresAtUnixMs: Date.now() + 60_000, leaseRevocationEpoch: 0 };
    const commands = input.commands.map((type, index) => ({ schema: "paperclip.prp.command.v1", commandId: `command_own_${index + 1}`,
      controllerSeq: index + 1, type, issuedAt: new Date().toISOString(), payload: {}, status: "completed", result: null }));
    const state = { schema: "paperclip.runner.durable.control-plane-state.v2", identity: identity(input.runId),
      completedWarmTransition: { receipt: { ...body, transitionId: digest(body) }, command: { ...attach, status: "completed", result } },
      tickets: {}, leases: {}, connectionCount: 1, commandDeliveryCounts: {}, duplicateCommandResults: 0, freshBootstraps: 0,
      malformedFrames: 0, lastLeaseId: null, lastLeaseExpiresAt: null, checkpointEventPolicy: "control-v1" };
    const records = new Map<string, string>([
      ["header", JSON.stringify({ schema: "paperclip.runner.controller-checkpoint.v2", runnerVersion, runnerDigest, state })],
      ["cursor", JSON.stringify({ ackedSourceSeq: 0, replayDeliveries: 0, commandCount: commands.length, eventCount: 0 })],
      ...commands.map(command => [`command:${command.controllerSeq}`, JSON.stringify(command)] as [string, string]),
    ]);
    const { decodeDurablePrpCheckpoint } = await import("../../vendor/paperclip-runner/index.js");
    const { insertMigratedNativeRunnerCheckpoint } = await import("./native-runner-checkpoint.js");
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId: ids.company, issueId: ids.issue, runId: input.runId },
      decodeDurablePrpCheckpoint(records)));
  }

  /** The first run edits the workspace and (unless previousSaved is false) saves it; a warm follow-up takes the same
   * sandbox and live Runner over, and a pause's acknowledged Stop cancels it before its first turn. */
  async function warmFollowUpStoppedWhileStarting(options: {
    previousSaved?: boolean; turnEvent?: boolean; workspaceOperation?: boolean; by?: "pause" | "person";
    /** The session a checkpoint recorded on the run before the Stop landed (Road's shape: the inherited one). */
    sessionIdAfter?: "inherited" | "own"; commands?: readonly string[]; phase?: "observed" | "terminal_failure";
    /** False when the Stop never reached the Runner. */
    dispatched?: boolean;
    /** The row that run preparation records when the run's configuration changed since the last run. */
    configurationRow?: "succeeded" | "running";
    /** Preparation also ran a provision command that wrote a file. */
    provisioned?: boolean;
    /** Cancelled at the hand-off, before any Runner or Stop was involved. */
    beforeHandOff?: boolean;
  } = {}) {
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId: ids.run,
      agentId: ids.agent, environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId: null,
      source: { kind: "empty" } });
    const box = await target("warm-box");
    const first = await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId: ids.run, lease: await lease(), target: box });
    await fs.writeFile(path.join(first.remoteRoot, "notes.txt"), "step 1\n");
    const saved = options.previousSaved === false ? null : await saveRemoteWorkspace({ db, storage, workspace: await workspace(reserved.id),
      runId: ids.run, lease: await lease(), target: box, assertOwned: async () => undefined });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), sessionIdAfter: "pi-session-1" })
      .where(eq(heartbeatRuns.id, ids.run));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, ids.lease));
    const runId = randomUUID(), leaseId = randomUUID(), sessionId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: ids.company, agentId: ids.agent, issueId: ids.issue,
      nativeIssueId: ids.issue, nativeSessionId: sessionId, status: "running", runtimeMode: "native",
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
    if (!options.beforeHandOff) await insertWarmHandoverJournal({ runId, inheritedRunId: ids.run, commands: options.commands ?? ["runner.suspend"] });
    if (options.turnEvent) await appendHeartbeatRunEvent(db, { companyId: ids.company, runId, agentId: ids.agent,
      eventType: "turn.started", stream: "system" });
    if (options.workspaceOperation) await db.insert(workspaceOperations).values({ companyId: ids.company, heartbeatRunId: runId,
      executionWorkspaceId: reserved.id, phase: "remote_workspace_save", status: "running", startedAt: new Date() } as never);
    const recorder = workspaceOperationService(db).createRecorder({ companyId: ids.company, heartbeatRunId: runId,
      executionWorkspaceId: reserved.id, issueId: ids.issue });
    if (options.configurationRow === "succeeded") {
      // The server's own decision about a changed environment. A remote workspace stays in use, also when it says "replace".
      const settings = (environment: string) => buildEffectiveRunWorkspaceConfigMetadata({ mode: "isolated_workspace", projectId: null,
        projectWorkspaceId: null, strategyType: "project_primary", workspaceStrategy: null, repoUrl: null, repoRef: null,
        configSnapshot: null, environment, realization: null });
      const decision = resolveExecutionWorkspaceConfigFreshness({ hasExistingWorkspace: true, existingWorkspaceMetadata: null,
        inferredMetadata: settings("before"), nextMetadata: settings("after") });
      expect(decision.changedCategories).toEqual(["environment"]);
      await recordWorkspaceConfigFreshnessOperation({ recorder, runId, decision, hasExistingWorkspace: true, reuseRequested: true, workspaceReused: true,
        configSnapshotRefreshed: decision.shouldRefreshConfigSnapshot, previousWorkspaceId: reserved.id, activeWorkspaceId: reserved.id });
    }
    // A controller that stopped while it recorded the row leaves it running.
    if (options.configurationRow === "running") await db.insert(workspaceOperations).values({ companyId: ids.company, heartbeatRunId: runId,
      executionWorkspaceId: reserved.id, phase: "workspace_config_freshness", status: "running", startedAt: new Date() });
    if (options.provisioned) await recorder.recordOperation({ phase: "workspace_provision", run: async () => {
      await fs.writeFile(path.join(prepared.remoteRoot, "provisioned.txt"), "made by the provision command\n");
      return { status: "succeeded" };
    } });
    // The recorder logs its own errors and goes on, so show that the row exists.
    if (options.configurationRow) expect(await db.select({ status: workspaceOperations.status, workspaceId: workspaceOperations.executionWorkspaceId })
      .from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "workspace_config_freshness"))))
      .toEqual([{ status: options.configurationRow, workspaceId: reserved.id }]);
    if (options.beforeHandOff) {
      const [cancelled] = await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(), errorCode: "issue_terminal_status" })
        .where(eq(heartbeatRuns.id, runId)).returning();
      await db.insert(nativeRunFinalizations).values({ companyId: ids.company, runId, issueId: ids.issue, phase: "observed" });
      return { runId, run: cancelled!, workspaceId: reserved.id, saved, remoteRoot: prepared.remoteRoot };
    }
    const [running] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    // The Stop (a pause's, or a person's), acknowledged by the Runner: the run is cancelled before its first turn.
    const [cancelled] = await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(),
      ...(options.sessionIdAfter ? { sessionIdAfter: options.sessionIdAfter === "inherited" ? "pi-session-1" : "pi-session-own" } : {}),
      resultJson: { ...(options.by === "person" ? { cancelledByActorType: "user", cancelledByUserId: "owner-user" } : {}),
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId: ids.company,
        issueId: ids.issue, scope: "run", reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: options.dispatched ?? true,
        intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() } },
      runnerProfileJson: { ...running!.runnerProfileJson, inheritedProcessIdentityRunId: ids.run,
        sessionCheckpoint: { identity: { runId, companyId: ids.company, issueId: ids.issue, agentId: ids.agent, sessionId },
          providerSessionId: "pi-session-1", activeTurnId: null, pendingRuntimeRequests: [], terminalTurns: [], terminal: null,
          semanticResult: null } },
    }).where(eq(heartbeatRuns.id, runId)).returning();
    // Run control reaches the workspace while the coordinator still reads observed, with no result.
    await db.insert(nativeRunFinalizations).values({ companyId: ids.company, runId, issueId: ids.issue,
      phase: options.phase ?? "observed", recoveryState: options.phase === "terminal_failure" ? "blocked" : "pending" } as never);
    return { runId, run: cancelled!, workspaceId: reserved.id, saved, remoteRoot: prepared.remoteRoot };
  }

  const holds = async (runId: string) => {
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issue));
    return { result: after!.resultJson, actions, blocker: await getExecutionBlocker(db, ids.company, ids.issue) };
  };

  it.each(["pause", "person"] as const)("a %s Stop of a warm follow-up before its first turn hands its workspace on: no hold, no banner, nothing blocks", async by => {
    const f = await warmFollowUpStoppedWhileStarting({ by });
    await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true });
    const after = await holds(f.runId);
    expect(after.result).not.toHaveProperty("workspaceRestoreFailure");
    expect(after.actions).toHaveLength(0);
    expect(after.actions.some(action => action.nextAction === UNRESTORED_FILES_NEXT_ACTION)).toBe(false);
    expect(after.blocker).toBeNull();
    // Handed on at the saved version it started from; the files are unchanged.
    expect(readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata)).toMatchObject({
      dirty: false, writerRunId: null, snapshotId: f.saved!.snapshotId });
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");
  }, 60_000);

  // Road's shape: a checkpoint saved before the Stop wrote the inherited warm session on the run, and the coordinator
  // already reads terminal_failure when the workspace is retained.
  it("a stopped warm follow-up whose run carries the inherited session hands its workspace on", async () => {
    const f = await warmFollowUpStoppedWhileStarting({ sessionIdAfter: "inherited", phase: "terminal_failure" });
    await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true });
    const after = await holds(f.runId);
    expect(after.result).not.toHaveProperty("workspaceRestoreFailure");
    expect(after.actions).toHaveLength(0);
    expect(after.blocker).toBeNull();
    expect(readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata)).toMatchObject({
      dirty: false, writerRunId: null, snapshotId: f.saved!.snapshotId });
  }, 60_000);

  it("a configuration that changed before the Stop does not hold the workspace of a run that wrote no file", async () => {
    const f = await warmFollowUpStoppedWhileStarting({ configurationRow: "succeeded" });
    await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true });
    const after = await holds(f.runId);
    expect(after.result).not.toHaveProperty("workspaceRestoreFailure");
    expect(after.actions).toHaveLength(0);
    expect(after.blocker).toBeNull();
    expect(readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata)).toMatchObject({
      dirty: false, writerRunId: null, snapshotId: f.saved!.snapshotId });
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");
  }, 60_000);

  // The task's next run takes the workspace over by itself: nothing saves the files of a run cancelled at the hand-off.
  it.each([
    ["starts after a changed configuration", { configurationRow: "succeeded" }, true],
    ["waits while the configuration row is still running", { configurationRow: "running" }, false],
    ["waits after a changed configuration when a provision command wrote a file", { configurationRow: "succeeded", provisioned: true }, false],
  ] as const)("the run after one that was cancelled at the hand-off %s", async (_label, options, starts) => {
    const f = await warmFollowUpStoppedWhileStarting({ ...options, beforeHandOff: true });
    const next = randomUUID();
    await db.insert(heartbeatRuns).values({ id: next, companyId: ids.company, agentId: ids.agent, issueId: ids.issue, nativeIssueId: ids.issue,
      status: "running", runtimeMode: "native", contextSnapshot: { issueId: ids.issue } });
    const taken = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId: next, agentId: ids.agent,
      environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId: f.workspaceId, source: { kind: "empty" } })
      .then(() => "taken", (error: unknown) => String(error));
    const authority = readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata)!;
    if (starts) {
      expect(taken).toBe("taken");
      expect(authority).toMatchObject({ writerRunId: next, snapshotId: f.saved!.snapshotId });
    } else {
      expect(taken).not.toBe("taken");
      expect(authority).toMatchObject({ dirty: true, writerRunId: f.runId });
    }
    expect(await fs.readFile(path.join(f.remoteRoot, "notes.txt"), "utf8")).toBe("step 1\n");
    if ("provisioned" in options) expect(await fs.readFile(path.join(f.remoteRoot, "provisioned.txt"), "utf8")).toBe("made by the provision command\n");
  }, 60_000);

  it.each([
    ["its run carries a session of its own", { sessionIdAfter: "own", phase: "terminal_failure" }],
    ["it inherited the warm session but its journal holds a work command",
      { sessionIdAfter: "inherited", phase: "terminal_failure", commands: ["turn.start", "runner.suspend"] }],
    ["it inherited the warm session but its Stop never reached the Runner",
      { sessionIdAfter: "inherited", phase: "terminal_failure", dispatched: false }],
    ["it had a turn", { turnEvent: true }],
    ["it recorded a workspace operation", { workspaceOperation: true }],
    ["its configuration changed and a provision command wrote a file", { configurationRow: "succeeded", provisioned: true }],
    ["its configuration changed and it had a turn", { configurationRow: "succeeded", turnEvent: true }],
    ["its configuration row is still running", { configurationRow: "running" }],
  ] as const)("keeps the hold when %s", async (_label, options) => {
    const f = await warmFollowUpStoppedWhileStarting(options);
    await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true });
    const after = await holds(f.runId);
    expect(after.result).toMatchObject({ workspaceRestoreFailure: "restore_failed" });
    expect(after.blocker).not.toBeNull();
    expect(readRemoteWorkspaceAuthority((await workspace(f.workspaceId)).metadata)).toMatchObject({ dirty: true, writerRunId: f.runId });
  }, 60_000);

  it("keeps the previous run's unsaved changes held when its post-turn save did not complete", async () => {
    // The first run's post-turn save never completed: its changes exist only in the sandbox. A follow-up cannot
    // take the workspace over (the unfinished writer is refused before any preparation), so no follow-up of this
    // input can become the writer whose unchanged stop would hand the workspace on at the older saved version.
    const taken = await warmFollowUpStoppedWhileStarting({ previousSaved: false })
      .then(value => ({ value }), (error: unknown) => ({ error }));
    expect("error" in taken && String(taken.error)).toMatch(/unfinished writer or save operation/);
    const [only] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.companyId, ids.company));
    expect(readRemoteWorkspaceAuthority(only!.metadata)).toMatchObject({ dirty: true, writerRunId: ids.run });
    // The unsaved file is still where the first run left it.
    expect(await fs.readFile(await findNotes(path.join(root, "warm-box")), "utf8")).toBe("step 1\n");
  }, 60_000);

  async function findNotes(dir: string): Promise<string> {
    for (const entry of await fs.readdir(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isFile() && entry.name === "notes.txt") return full;
      if (entry.isDirectory()) { const found = await findNotes(full).catch(() => ""); if (found) return found; }
    }
    throw new Error("notes.txt not found");
  }
});
