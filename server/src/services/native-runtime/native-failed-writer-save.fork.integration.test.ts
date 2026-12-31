// Fork suite. A native run on a reused sandbox fails before any provider work because the previous run's
// Runner there could not be retired. Its setup recorded a workspace operation, so its workspace cannot be
// proven unchanged and its files must be saved by the system. When that save is not recorded on the failure
// path, the ended writer must not hold the task's workspace with no save until setup refuses every later run:
// the system still records the save, drops no file and releases nothing.
// Real PostgreSQL. The entries are the ones the failure path, Retry and a person's message, the orphan lease
// sweep, workspace reservation and the durable preservation work call.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceAuthoritySchema, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS } from "../../modules/run-dispatch/index.js";
import { createPostgresWakeQueueAdapter } from "../../modules/wake-queue/adapters/postgres.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { preparePredecessorRetirementFallback, releaseUnchangedFallbackWorkspace } from "../heartbeat/predecessor-retirement-fallback.js";
import { proveRemoteWorkspaceUnchanged, UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA } from "../remote-workspace-unchanged-proof.js";
import { readRemoteWorkspaceWriterHold, remoteWorkspaceHoldRefusesStart } from "../remote-workspace-writer-hold.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "../workspace-restore-recovery-state.js";
import { endUnstartedNativeCoordinator, preserveNativeFailedWorkspace, preserveOrphanedNativeWorkspace,
  preserveTaskRemoteWorkspaceWriter, registerCancelledWorkspacePreservationWork } from "./native-failed-workspace-recovery.js";
import { NativeWorkspaceFinalizationBusyError } from "./native-workspace-finalization-ownership.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";

const RETIREMENT_FAILURE = "The previous run's session on this sandbox could not be retired (runner_port_holder_owner_not_settled).";
const AUTHORITY_SCHEMA = remoteWorkspaceAuthoritySchema.shape.schema.value;
const RUN_REFERENCE_SCHEMA = remoteWorkspaceRunReferenceSchema.shape.schema.value;
/** failRun's terminal record (run-completion.ts): every run gets its failure cause; only a run promoted to
 * native at selection also gets `executionRecovery`. Both shapes are on servers today. */
const PROMOTED_RECORD = { stopReason: "adapter_failed", failureCause: "native_predecessor_retirement_unproven",
  executionRecovery: { kind: "bootstrap", providerWorkStarted: false }, continuationScheduling: "refused" };
const NATIVE_RECORD = { stopReason: "adapter_failed", failureCause: "native_predecessor_retirement_unproven",
  continuationScheduling: "refused" };
const TERMINAL_RECORDS = [["promoted to native at selection", PROMOTED_RECORD], ["native from the start", NATIVE_RECORD]] as const;

describe("an ended native writer whose save was not recorded still gets a system-owned save (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("native-failed-writer-save-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => { await db.transaction(async tx => {
    await tx.execute(sql`set local client_min_messages = warning`);
    await tx.execute(sql`truncate companies cascade`);
  }); });
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  /**
   * A native run that resumed a reused warm sandbox, as the executor leaves it when it throws before any
   * provider work: its coordinator claim keeps its owner (renewal stopped), its prepared epoch is the
   * workspace's dirty one, and its setup refreshed the workspace configuration.
   */
  async function resumedWriter(options: { endedAgoMs: number; claim: "spent" | "live"; lockHeldBy?: "none" | "other_run" }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), predecessorRunId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-1-${leaseId}`;
    const finishedAt = new Date(Date.now() - options.endedAgoMs);
    const startedAt = new Date(finishedAt.getTime() - 9_000);
    await db.insert(companies).values({ id: companyId, name: "Reviews", issuePrefix: `W${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle" });
    const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the change", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: { remoteWorkspace: { schema: AUTHORITY_SCHEMA, epoch: 45, dirty: true, source: { kind: "empty" },
        location: { environmentId: environment!.id, leaseId, providerLeaseId, remoteCwd }, snapshotId, writerRunId: runId },
        [UNCHANGED_BASELINE_KEY]: { schema: UNCHANGED_BASELINE_SCHEMA, epoch: 45, runId, snapshotId } } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId },
      createdAt: startedAt, startedAt,
      runnerProfileJson: { mode: "native", remoteWorkspace: { schema: RUN_REFERENCE_SCHEMA, workspaceId, leaseId,
        providerLeaseId, remoteCwd, epoch: 45, state: "prepared", snapshotId } } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", attempt: 1, controllerGeneration: 1,
      leaseOwner: `runner-instance:${randomUUID()}`,
      leaseExpiresAt: options.claim === "spent" ? new Date(finishedAt.getTime() + 60_000) : new Date(Date.now() + 60_000) });
    // The run's own error event, as the failure path writes it.
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "error", stream: "system",
      level: "error", message: RETIREMENT_FAILURE });
    if (options.lockHeldBy === "other_run") {
      // The task's lock moved to the queued run that waits behind this writer.
      const [waiting] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "queued", runtimeMode: "native",
        invocationSource: "assignment", contextSnapshot: { issueId } }).returning();
      await db.update(issues).set({ executionRunId: waiting!.id }).where(eq(issues.id, issueId));
    }
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      executionWorkspaceId: workspaceId, environmentId: environment!.id, provider: "sandbox-test", providerLeaseId,
      status: "active", leasePolicy: "reuse_by_environment", metadata: { remoteCwd, agentId } }).returning();
    await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId, heartbeatRunId: runId, issueId,
      phase: "workspace_config_freshness", status: "succeeded", startedAt, finishedAt: startedAt });
    return { companyId, issueId, runId, workspaceId, leaseId, providerLeaseId, predecessorRunId, finishedAt, run: run!, lease: lease! };
  }
  type Writer = Awaited<ReturnType<typeof resumedWriter>>;

  /** The failure path up to its save: the heartbeat's fallback, failRun's terminal write, and the refused release. */
  async function failBeforeProviderWork(f: Writer, resultJson: Record<string, unknown> = PROMOTED_RECORD) {
    const error = new NativePredecessorRetirementUnprovenError(f.predecessorRunId, f.providerLeaseId,
      new Error("runner_port_holder_owner_not_settled"));
    expect(await preparePredecessorRetirementFallback(db, f.run, error))
      .toMatchObject({ providerWorkStarted: false, replacedProviderLeaseIds: [f.providerLeaseId] });
    const [failed] = await db.update(heartbeatRuns).set({ status: "failed", finishedAt: f.finishedAt, errorCode: "adapter_failed",
      error: RETIREMENT_FAILURE, resultJson }).where(eq(heartbeatRuns.id, f.runId)).returning();
    // The workspace cannot be handed on unchanged: the setup's configuration refresh is not file-neutral.
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(await proveRemoteWorkspaceUnchanged(db, { workspace: workspace!, authority: readRemoteWorkspaceAuthority(workspace!.metadata)!,
      callerOwnsWriter: true, isSavedRepository: () => true })).toEqual({ proven: false, reason: "workspace_operation_recorded" });
    expect(await releaseUnchangedFallbackWorkspace(db, failed!)).toBe(false);
    return failed!;
  }

  const readRun = async (f: Writer) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
  const coordinatorOf = async (f: Writer) => (await db.select().from(nativeRunFinalizations)
    .where(eq(nativeRunFinalizations.runId, f.runId)))[0]!;
  const holdsOf = (f: Writer) => db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId)));
  const authorityOf = async (f: Writer) => readRemoteWorkspaceAuthority((await db.select().from(executionWorkspaces)
    .where(eq(executionWorkspaces.id, f.workspaceId)))[0]!.metadata)!;
  /** What workspace reservation reads for the task's next run. */
  const holdForNextRun = async (f: Writer) =>
    readRemoteWorkspaceWriterHold(db, { companyId: f.companyId, authority: await authorityOf(f), runId: randomUUID() });
  /** One pass of the durable preservation work, as the server registers it. */
  async function preservationPass() {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); } });
    const work = registerCancelledWorkspacePreservationWork(db, coordinator, () => true, async () => true);
    try { await work.ready; } finally { await work.stop(); await coordinator.stop(); }
    expect(errors).toEqual([]);
  }
  async function expectSystemSave(f: Writer) {
    expect((await readRun(f)).resultJson).toMatchObject({ workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [f.leaseId] } });
    const holds = await holdsOf(f);
    expect(holds).toHaveLength(1);
    expect(holds[0]).toMatchObject({ ownerType: "system", fingerprint: `native-workspace:${f.runId}` });
    expect(readSystemRecovery(holds[0]!.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
    expect(await coordinatorOf(f)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, resultId: null });
    const recorded = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.workspace_recovery_required")));
    expect(recorded.map(row => row.runId)).toEqual([f.runId]);
  }
  /** The files are kept: the writer still holds its dirty epoch, nothing was handed on. */
  async function expectFilesKept(f: Writer) {
    expect(await authorityOf(f)).toMatchObject({ epoch: 45, dirty: true, writerRunId: f.runId });
  }
  /** The run's own record only gains the save's keys: what happened, its error and its events are as written. */
  async function expectRecordKept(f: Writer, before: typeof heartbeatRuns.$inferSelect) {
    const after = await readRun(f);
    expect(after).toMatchObject({ status: before.status, errorCode: before.errorCode, error: before.error,
      startedAt: before.startedAt, finishedAt: before.finishedAt, runnerProfileJson: before.runnerProfileJson });
    expect(after.resultJson).toMatchObject(before.resultJson!);
    expect(Object.keys(after.resultJson!).filter(key => !(key in before.resultJson!)).sort())
      .toEqual(["workspaceRestoreFailure", "workspaceRestoreRecovery"]);
    expect((await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId))).map(event => event.message))
      .toEqual([RETIREMENT_FAILURE]);
  }

  // The setup compares the environment's settings and notes the result; the fixture carries that note. A start that failed
  // before it was handed to a Runner did no work on the files, so its folder goes on to the next start at once.
  it.each([["was never handed to a Runner", "legacy", { proven: true }],
    ["was handed to a Runner", "native", { proven: false, reason: "workspace_operation_recorded" }]] as const)(
  "a start that failed and %s: the note about changed settings alone (%s)", async (_shape, runtimeMode, expected) => {
    const f = await resumedWriter({ claim: "spent", endedAgoMs: 60_000 });
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode, finishedAt: f.finishedAt }).where(eq(heartbeatRuns.id, f.runId));
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(await proveRemoteWorkspaceUnchanged(db, { workspace: workspace!, authority: readRemoteWorkspaceAuthority(workspace!.metadata)!,
      callerOwnsWriter: true, isSavedRepository: () => true })).toMatchObject(expected);
  });

  it.each(TERMINAL_RECORDS)("a writer the failure path left without a save gets it from the durable preservation work (run %s)", async (_shape, record) => {
    // An hour after the failure, past the workspace-busy cutoff.
    const f = await resumedWriter({ endedAgoMs: WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000, claim: "spent" });
    const failed = await failBeforeProviderWork(f, record);
    // The failure path's own save (heartbeat.ts, allowPreterminal) meets the executor's spent claim.
    await expect(preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true }))
      .rejects.toBeInstanceOf(NativeWorkspaceFinalizationBusyError);
    // Retry, explicit continuation and a person's message, then the orphan lease sweep: none records it either.
    await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);
    expect(await preserveOrphanedNativeWorkspace(db, f.lease)).toBe(false);
    expect(await holdsOf(f)).toEqual([]);
    const before = await holdForNextRun(f);
    expect(before).toMatchObject({ kind: "held", writer: { runId: f.runId, ended: true } });
    // Reservation refuses the task's next run: setup_failed, "The workspace still has an unfinished writer or save operation."
    expect(remoteWorkspaceHoldRefusesStart(before)).toBe(true);
    const recordBefore = await readRun(f);

    await preservationPass();

    await expectSystemSave(f);
    await expectFilesKept(f);
    await expectRecordKept(f, recordBefore);
    // The writer now holds the workspace only while its save runs: the next run waits for the save instead of failing setup.
    const after = await holdForNextRun(f);
    expect(after).toMatchObject({ kind: "held", writer: { runId: f.runId, ended: true } });
    expect(remoteWorkspaceHoldRefusesStart(after)).toBe(false);
    // Another pass, or a later Retry, records nothing twice.
    await preservationPass();
    await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);
    expect(await holdsOf(f)).toHaveLength(1);
  });

  // #2657's live-shape cell, read from this change: the same writer as restart recovery meets it.
  it.each(["other_run", "none"] as const)("restart recovery gives the same writer up and writes nothing; the durable preservation work saves it (the lock names %s)", async lockHeldBy => {
    const f = await resumedWriter({ endedAgoMs: WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000, claim: "spent", lockHeldBy });
    const failed = await failBeforeProviderWork(f, NATIVE_RECORD);
    await expect(preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true }))
      .rejects.toBeInstanceOf(NativeWorkspaceFinalizationBusyError);
    // Restart recovery reads the failed run with its observed coordinator. The task's execution lock is no
    // longer this run's, so it returns at once and records nothing: no save, no terminal coordinator.
    expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] }))
      .toEqual([{ kind: "blocked", runId: f.runId, reason: "issue_execution_lock_changed" }]);
    expect(await holdsOf(f)).toEqual([]);
    expect(await coordinatorOf(f)).toMatchObject({ phase: "observed" });
    expect(remoteWorkspaceHoldRefusesStart(await holdForNextRun(f))).toBe(true);

    await preservationPass();

    await expectSystemSave(f);
    await expectFilesKept(f);
    // The ended coordinator is no longer a restart-recovery candidate.
    expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([]);
    expect(remoteWorkspaceHoldRefusesStart(await holdForNextRun(f))).toBe(false);
  });

  it("the fallback's refusal ends the spent claim, so the failure path records the save at once", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    // settlePredecessorRetirementFallback (run-completion.ts) on a refused release: nothing ran under this coordinator.
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    expect(await preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true })).toBeTruthy();
    await expectSystemSave(f);
    await expectFilesKept(f);
    expect(remoteWorkspaceHoldRefusesStart(await holdForNextRun(f))).toBe(false);
  });

  /** The run's release: the wake queue's task lock and incident decision. Its drain is not reached when it records the incident. */
  async function release(f: Writer) {
    let drained = false;
    await createPostgresWakeQueueAdapter(db, { resolveResponsibleUserId: async () => null, getRoutineEnv: async () => ({}),
      resolveSessionBeforeForWakeup: async () => null } as never)
      .withIssueExecutionLock({ companyId: f.companyId, runId: f.runId, now: new Date() },
        async () => { drained = true; return { outcome: { kind: "released" }, postCommitEffects: [] }; });
    return drained;
  }

  // Seen on a test server: with the coordinator ended at once, the failure path's save can land before the run's release.
  it("the failed run gets the same continuation whichever lands first, the release or the save", async () => {
    async function failAndSettle(order: "release_first" | "save_first") {
      const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
      const failed = await failBeforeProviderWork(f);
      expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
      if (order === "release_first") expect(await release(f)).toBe(false);
      expect(await preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true })).toBeTruthy();
      if (order === "save_first") expect(await release(f)).toBe(false);

      const holds = await holdsOf(f);
      expect(holds.map(hold => hold.fingerprint).sort()).toEqual([`native-continuation:${f.runId}`, `native-workspace:${f.runId}`]);
      // The continuation taken up once the save is done: the run continues from its saved work.
      const continuation = holds.find(hold => hold.fingerprint === `native-continuation:${f.runId}`)!;
      expect(continuation).toMatchObject({ status: "active", returnOwnerAgentId: f.run.agentId,
        cause: "native_continuation_requires_reconciliation", evidence: { runId: f.runId, nativeFailureBlock: { runId: f.runId } } });
      const save = holds.find(hold => hold.fingerprint === `native-workspace:${f.runId}`)!;
      expect(save).toMatchObject({ status: "resolved", ownerType: "system" });
      expect(save.evidence.nativeFailureBlock).toBeUndefined();
      expect(readSystemRecovery(save.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked" });
      expect(await coordinatorOf(f)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, resultId: null });
      await expectFilesKept(f);
      return { continuation: { status: continuation.status, kind: continuation.kind, ownerType: continuation.ownerType,
        cause: continuation.cause }, save: { status: save.status, kind: save.kind, ownerType: save.ownerType, cause: save.cause } };
    }
    // Who owns the continuation (the board, or the system until its hand-off) is the terminal hold's own rule.
    // Whichever lands first, the run gets the same continuation and the same save hold.
    const releaseFirst = await failAndSettle("release_first");
    const saveFirst = await failAndSettle("save_first");
    expect(saveFirst).toEqual(releaseFirst);
  });

  it("a save that lands while the run is still running still leaves the same continuation", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const error = new NativePredecessorRetirementUnprovenError(f.predecessorRunId, f.providerLeaseId,
      new Error("runner_port_holder_owner_not_settled"));
    expect(await preparePredecessorRetirementFallback(db, f.run, error))
      .toMatchObject({ providerWorkStarted: false, replacedProviderLeaseIds: [f.providerLeaseId] });
    expect(await endUnstartedNativeCoordinator(db, f.run)).toBe(true);
    // The failure path's save (heartbeat.ts, allowPreterminal) lands before failRun writes the failed status.
    const retained = await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true });
    expect(retained).toBeTruthy();
    const running = await readRun(f);
    expect(running.status).toBe("running");
    expect(running.resultJson).toMatchObject({ workspaceRestoreFailure: "restore_failed" });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: f.finishedAt, errorCode: "adapter_failed",
      error: RETIREMENT_FAILURE, resultJson: { ...PROMOTED_RECORD, ...running.resultJson } }).where(eq(heartbeatRuns.id, f.runId));

    expect(await release(f)).toBe(false);

    const holds = await holdsOf(f);
    expect(holds.map(hold => hold.fingerprint).sort()).toEqual([`native-continuation:${f.runId}`, `native-workspace:${f.runId}`]);
    const continuation = holds.find(hold => hold.fingerprint === `native-continuation:${f.runId}`)!;
    expect(continuation).toMatchObject({ status: "active", returnOwnerAgentId: f.run.agentId,
      cause: "native_continuation_requires_reconciliation", evidence: { runId: f.runId, nativeFailureBlock: { runId: f.runId } } });
    const save = holds.find(hold => hold.fingerprint === `native-workspace:${f.runId}`)!;
    expect(save).toMatchObject({ status: "resolved", ownerType: "system" });
    expect(readSystemRecovery(save.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked" });
  });

  // A person's message can begin a start before the server has closed the record of the one that fell before it.
  it.each([["the release lands first", "release_first", "the failure"], ["the save lands first", "save_first", "the failure"],
    ["a person has set the task to Blocked since", "save_first", "a person"]] as const)(
    "goes on after a second failed start while the record of the first one is still open: %s", async (_label, order, blockedBy) => {
      const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
      // A turn of this task was accepted once. Since then only a proof says who set a Blocked, not its hour.
      await db.update(issues).set({ lastStatusDecisionId: randomUUID() }).where(eq(issues.id, f.issueId));
      const at = new Date(f.finishedAt.getTime() - 60_000);
      const [first] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.run.agentId, issueId: f.issueId, nativeIssueId: f.issueId, status: "failed",
        runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId: f.issueId }, createdAt: at, startedAt: at, finishedAt: at,
        errorCode: "native_continuation_requires_reconciliation" }).returning();
      const [open] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", status: "active", ownerType: "agent",
        ownerAgentId: f.run.agentId, returnOwnerAgentId: f.run.agentId, cause: "native_session_interrupted", fingerprint: `earlier:${first!.id}`, evidence: { runId: first!.id },
        nextAction: "Resume the exact persisted native session on the same heartbeat run." }).returning();
      const failed = await failBeforeProviderWork(f);
      await db.update(heartbeatRuns).set({ errorCode: "native_continuation_requires_reconciliation" }).where(eq(heartbeatRuns.id, f.runId));
      expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
      if (order === "release_first") expect(await release(f)).toBe(false);
      expect(await preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true })).toBeTruthy();
      if (order === "save_first") expect(await release(f)).toBe(false);
      // The saving of its files is over.
      const save = (await holdsOf(f)).find(hold => hold.fingerprint === `native-workspace:${f.runId}`)!;
      await db.update(issueRecoveryActions).set({ evidence: { ...save.evidence, systemRecovery: { ...save.evidence.systemRecovery as object, state: "complete" } } }).where(eq(issueRecoveryActions.id, save.id));
      if (blockedBy === "a person") await db.update(issues).set({ statusVersion: sql`${issues.statusVersion} + 1` }).where(eq(issues.id, f.issueId));
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked" });

      const decided = await ensureFreshContinuation(db, { companyId: f.companyId, runId: f.runId, trigger: "held_recovery" });
      if (blockedBy === "a person") return expect(decided).toEqual({ kind: "person_owned", reason: "blocked_by_another_decision" });
      expect(decided).toMatchObject({ kind: "continued", delivery: "recorded" });
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).not.toBe("blocked");
      // The first start's record says as little of this as before.
      expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, open!.id)))[0]!.evidence).toMatchObject({ runId: first!.id });
    });

  it("control: a save already continued is still the run's incident, so a later release writes no second continuation", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    expect(await preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true })).toBeTruthy();
    const [save] = await holdsOf(f);
    await db.update(issueRecoveryActions).set({ evidence: { ...save!.evidence, coalescedIntoRecoveryActionId: randomUUID(),
      continuationDelivery: "delivered" } }).where(eq(issueRecoveryActions.id, save!.id));

    expect(await release(f)).toBe(false);

    expect((await holdsOf(f)).map(hold => hold.fingerprint)).toEqual([`native-workspace:${f.runId}`]);
  });

  // NEVER OK: a run that may have done provider work, or whose owner may still be live, is never ended here.
  it.each([
    ["its claim's lease is still live", "live_claim"],
    ["its failure cause is not one raised before provider work", "other_cause"],
    ["its own record says provider work started", "provider_work_started"],
    ["it recorded a process", "process"],
    ["a runner event was recorded for it", "runner_event"],
  ] as const)("the durable work leaves the coordinator and writes no save when %s", async (_label, guard) => {
    const f = await resumedWriter({ endedAgoMs: guard === "live_claim" ? 1_000 : WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000,
      claim: guard === "live_claim" ? "live" : "spent" });
    await failBeforeProviderWork(f, guard === "other_cause" ? { stopReason: "adapter_failed", failureCause: "adapter_failed" }
      : guard === "provider_work_started" ? { ...NATIVE_RECORD, executionRecovery: { kind: "bootstrap", providerWorkStarted: true } }
        : NATIVE_RECORD);
    if (guard === "process") await db.update(heartbeatRuns).set({ processPid: 4242, processStartedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    if (guard === "runner_event") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId,
      agentId: f.run.agentId, seq: 2, eventType: "turn.accepted", sourceEventId: `runner-${f.runId}` });
    const owner = (await coordinatorOf(f)).leaseOwner;

    await preservationPass();

    expect(await coordinatorOf(f)).toMatchObject({ phase: "observed", leaseOwner: owner });
    expect(await holdsOf(f)).toEqual([]);
    expect((await readRun(f)).resultJson?.workspaceRestoreFailure).toBeUndefined();
    await expectFilesKept(f);
  });
});
