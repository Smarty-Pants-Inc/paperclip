// Fork suite. A run that stopped while its sandbox still held the task's files leaves a conservative hold:
// the files are retained, which says nothing about whether they could be put back. The hold must
//  - name what stopped, and keep the files sentence only where the files really were not put back;
//  - belong to the system from the moment it is written when a failed run's files are saved automatically,
//    and stay the board's for a Stop (its repair proof needs a board owner);
//  - reach the board, with the hold's words, when the automatic recovery is spent.
// Real Postgres; the entry is the one the lease release calls (preserveNativeFailedWorkspace).
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, applyPendingMigrations, authUsers, companies, companyMemberships, completionContracts, createDb, environmentLeases, environments, executionWorkspaces,
  heartbeatRuns, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations, nativeRunResults, workspaceOperations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { attentionRoutes } from "../../routes/attention.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { heartbeatService } from "../heartbeat.js";
import { recoveryActionSweepCondition, wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../recovery/blocker-stall-wakeups.js";
import { adoptHistoricalWorkspaceRecoveries } from "../workspace-recovery-backfill.js";
import { workspaceOperationService } from "../workspace-operations.js";
import { markAdapterCopyBackFailure, recordRequiredWorkspaceRestoreFailure, terminalizeLegacyExecution,
  UNRESTORED_FILES_NEXT_ACTION } from "../legacy-execution-recovery.js";
import { failSystemRecovery, readSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "../system-recovery-state.js";
import { loadSystemRecovery, updateSystemRecovery } from "../system-recovery.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { retainedWorkspaceCandidates } from "../workspace-recovery.js";
import { nativeSha256 } from "./canonical.js";
import { NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND } from "./native-turn-budget.js";
import { preserveNativeFailedWorkspace } from "./native-failed-workspace-recovery.js";
import { assertNativeHarnessBackupOwner } from "./native-harness-backup-storage.js";

const SAVE_SPENT = "native_workspace_sync_out_retry_exhausted";
const SESSION_NOT_RECOVERED = "The agent's run failed. This attempt did not finish. Your message is saved. Press Retry to start it again.";

describe("a stopped run's retained files are held for the right owner with the right words (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  beforeAll(async () => {
    const external = resolveExternalTestDatabaseUrl("PAPERCLIP_WORKSPACE_RECOVERY_TEST_DATABASE_URL");
    if (external) { await applyPendingMigrations(external); temporary = { connectionString: external, cleanup: async () => {} } as never; }
    else temporary = await startEmbeddedPostgresTestDatabase("native-failed-hold-");
    db = createDb(temporary!.connectionString);
  }, 30_000);
  afterEach(async () => { await db.transaction(async tx => {
    await tx.execute(sql`set local client_min_messages = warning`);
    await tx.execute(sql`truncate companies cascade`);
  }); });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A native run with a prepared remote workspace and an active sandbox lease, in the state the lease release finds it. */
  async function stoppedNativeRun(options: { status?: "failed" | "cancelled"; errorCode?: string; error?: string;
    resultJson?: Record<string, unknown>; failureCode?: string } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(),
      leaseId = randomUUID(), providerLeaseId = randomUUID();
    const status = options.status ?? "failed";
    await db.insert(companies).values({ id: companyId, name: "Stopped run", issuePrefix: `STP${companyId.replaceAll("-", "").slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Edit the notes", status: "in_progress", assigneeAgentId: agentId });
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status, runtimeMode: "native",
      nativeIssueId: issueId, nativePhase: status === "failed" ? "terminal_failure" : "observed",
      errorCode: options.errorCode ?? (status === "failed" ? "native_session_interrupted" : null),
      error: options.error ?? (status === "failed"
        ? "native_session_recovery_failed: Error: runner_local_connect_failed: runnerd exited unexpectedly" : null),
      createdAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId },
      resultJson: status === "cancelled" ? { cancelledByActorType: "user", cancelledByUserId: randomUUID(),
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run",
          reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true,
          intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() }, ...options.resultJson } : options.resultJson ?? null,
      runnerProfileJson: { nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared",
        descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: randomUUID(),
        leaseId, providerLeaseId, remoteCwd: "/work", resourceDisposition: "destroy" } } }).returning();
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      failureCode: options.failureCode ?? (status === "failed" ? "native_session_interrupted" : "native_retry_cancelled") });
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, provider: "daytona",
      providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } }).returning();
    return { companyId, issueId, runId, run: run!, lease: lease! };
  }
  const holdOf = async (issueId: string) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))[0]!;

  it("a failed run: names what stopped, and the hold is the system's from the first read", async () => {
    const f = await stoppedNativeRun();
    expect(await preserveNativeFailedWorkspace(db, f.run)).toBeTruthy();
    const hold = await holdOf(f.issueId);
    // The files are still retained: the guard is unchanged.
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.resultJson)
      .toMatchObject({ workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { leaseIds: [f.lease.id] } });
    expect(hold.nextAction).toBe(SESSION_NOT_RECOVERED);
    expect(hold).toMatchObject({ ownerType: "system", ownerUserId: null, status: "resolved", outcome: "blocked" });
    expect(readSystemRecovery(hold.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    expect(blocker).toMatchObject({ workspaceRepairRequired: true, workspaceRecovery: { status: "queued", message: "Recovering saved work…" } });
    expect(blocker?.nextAction).toBe("Recovering saved work…");
  });

  it("a person's Stop: the hold says the run was stopped and stays the board's, so the repair proof still works", async () => {
    const f = await stoppedNativeRun({ status: "cancelled" });
    expect(await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true })).toBeTruthy();
    const hold = await holdOf(f.issueId);
    expect(hold.nextAction).toBe("The run was stopped before it finished. Press Retry to start it again.");
    expect(hold).toMatchObject({ ownerType: "board", status: "resolved", outcome: "blocked" });
    expect(hold.evidence.systemRecovery).toBeUndefined();
  });

  /** How many sessions of this test's database wait for a lock. */
  const waiting = async () => Number((await db.execute<{ n: number }>(sql`select count(*) as n from pg_stat_activity
    where datname = current_database() and wait_event_type = 'Lock'`))[0]!.n);

  it("a Stop's record of the files and the save of the conversation meet: both go through at once", async () => {
    const f = await stoppedNativeRun({ status: "cancelled" });
    const { companyId, issueId, runId } = f, bootId = randomUUID();
    await db.update(nativeRunFinalizations).set({ controllerBootId: bootId, controllerGeneration: 1 }).where(eq(nativeRunFinalizations.runId, runId));
    // While somebody else holds the task, the Stop waits for it first. Behind it waits the conversation's save, which has the coordinator.
    let both!: Promise<PromiseSettledResult<unknown>[]>;
    await db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
      const stop = preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true });
      both = Promise.allSettled([stop]);
      await expect.poll(waiting, { interval: 5 }).toBe(1);
      both = Promise.allSettled([stop, assertNativeHarnessBackupOwner(db, { companyId, issueId, runId, authorityRunId: runId, bootId,
        generation: 1, leaseOwner: randomUUID() })]);
      await expect.poll(waiting, { interval: 5 }).toBe(2);
    });
    expect(await both).toEqual([{ status: "fulfilled", value: expect.objectContaining({ id: runId }) }, { status: "fulfilled", value: undefined }]);
    expect(await holdOf(issueId)).toMatchObject({ ownerType: "board", outcome: "blocked" });
  });

  it("a Stop's record of the files leaves the task free while another transaction keeps the coordinator, and asks for a later try", async () => {
    const f = await stoppedNativeRun({ status: "cancelled" });
    await db.transaction(async tx => {
      await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId)).for("update");
      const stop = Promise.allSettled([preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true })]);
      await expect.poll(waiting, { interval: 5 }).toBe(1);
      expect(await db.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update", { noWait: true })).toHaveLength(1);
      // The callers put off the release of the sandbox by this code.
      const [refused] = await stop;
      expect(refused).toMatchObject({ status: "rejected", reason: { cause: { code: "55P03" } } });
    });
    expect(await holdOf(f.issueId)).toBeUndefined();
    expect(await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true })).toBeTruthy();
  });

  it.each([
    ["before adoption", 0], ["after adoption", 0], ["not blocked", 0], ["failed run", 0],
    ["missing policy", 2], ["invalid run ID", 2], ["sibling", 2], ["copy-back failed", 2], ["exhausted", 2],
  ] as const)("stall sweep for a retained workspace: %s", async (phase, expected) => {
    const failed = phase === "failed run" || phase === "exhausted";
    const f = phase === "copy-back failed" ? await stoppedDuringCopyBackRetry({ transfer: "inline_failed" })
      : await stoppedNativeRun({ status: failed ? "failed" : "cancelled" });
    const { companyId, issueId, runId } = f;
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const [parent, dependent] = await db.insert(agents).values(["Parent", "Dependent"].map(name => ({
      companyId, name, status: "idle" as const, adapterType: "process" as const, adapterConfig: { command: "true" },
    }))).returning();
    const [parentTask, dependentTask] = await db.insert(issues).values([parent!, dependent!].map(agent => ({
      companyId, title: agent.name, assigneeAgentId: agent.id, createdByUserId: userId, responsibleUserId: userId, status: "blocked" as const,
    }))).returning();
    await db.update(issues).set({ parentId: parentTask!.id, status: phase === "not blocked" ? "in_progress" : "blocked" })
      .where(eq(issues.id, issueId));
    await db.insert(issueRelations).values({ companyId, issueId, type: "blocks", relatedIssueId: dependentTask!.id });
    expect(await preserveNativeFailedWorkspace(db, f.run, failed ? {} : { allowPreterminal: true, requireCancelledStop: true })).toBeTruthy();
    const hold = await holdOf(issueId);
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: failed ? "system" : "board" });
    if (phase === "missing policy" || phase === "invalid run ID" || phase === "sibling") {
      const evidence = phase === "missing policy" ? sql`${issueRecoveryActions.evidence} #- '{automaticRecovery,policy}'`
        : phase === "sibling" ? sql`${issueRecoveryActions.evidence} || '{"siblingWorkspaceRecovery":{}}'::jsonb`
        : sql`jsonb_set(${issueRecoveryActions.evidence}, '{automaticRecovery,runId}', '"invalid"') || '{"runId":"invalid"}'::jsonb`;
      await db.update(issueRecoveryActions).set({ evidence }).where(eq(issueRecoveryActions.id, hold.id));
    }
    if (phase === "copy-back failed") expect(hold.evidence.filesNotPutBack).toBe(true);
    if (phase === "exhausted") {
      const previous = readSystemRecovery(hold.evidence)!;
      const spent = failSystemRecovery(previous, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
      expect(await updateSystemRecovery(db, { companyId, issueId, runId, actionId: hold.id }, previous, spent)).toBe(true);
    }
    if (phase === "after adoption") await adoptHistoricalWorkspaceRecoveries(db);
    if (!expected) {
      const app = express();
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true };
        next();
      });
      app.use("/api", attentionRoutes(db));
      const feed = await request(app).get(`/api/companies/${companyId}/attention?view=company&all=true`).expect(200);
      expect(feed.body.items).not.toContainEqual(expect.objectContaining({ sourceKind: "recovery_action", sourceId: hold.id }));
    }
    const selected = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.id, hold.id), recoveryActionSweepCondition()));
    const heartbeat = heartbeatService(db);
    try {
      const wake = heartbeat.wakeup as unknown as BlockerStallWakeup;
      const errors: unknown[] = [];
      const sweep = await wakeWaitersOfStalledIssues(db, async (id, input) => {
        try { return await wake(id, input); } catch (error) { errors.push(error); throw error; }
      }, { companyId });
      expect(errors).toEqual([]);
      const wakes = await db.select({ agentId: agentWakeupRequests.agentId }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
      expect.soft(sweep).toMatchObject({ woken: expected, failed: 0, deferred: 0 });
      expect.soft(wakes.map(w => w.agentId).sort()).toEqual(expected ? [parent!.id, dependent!.id].sort() : []);
      expect.soft(selected).toEqual(expected ? [{ id: hold.id }] : []);
      if (phase === "before adoption") {
        expect((await holdOf(issueId)).ownerType).toBe("board");
        await adoptHistoricalWorkspaceRecoveries(db);
      }
      if (phase === "before adoption" || phase === "after adoption" || phase === "failed run") {
        expect(await holdOf(issueId)).toMatchObject({ ownerType: "system", evidence: { systemRecovery: { sourceRunId: runId } } });
      }
    } finally { await heartbeat.drainActiveRunExecutions(); }
  }, 60_000);

  it("an exhausted automatic recovery hands the hold to the board with the words that say what to do", async () => {
    const f = await stoppedNativeRun();
    await preserveNativeFailedWorkspace(db, f.run);
    const source = { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: (await holdOf(f.issueId)).id };
    const first = readSystemRecovery((await holdOf(f.issueId)).evidence)!;
    // A failure that no retry can cure spends the budget at once.
    const spent = failSystemRecovery(first, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
    expect(spent.state).toBe("exhausted");
    expect(await updateSystemRecovery(db, source, first, spent)).toBe(true);
    const hold = await holdOf(f.issueId);
    expect(hold).toMatchObject({ ownerType: "board" });
    expect(hold.nextAction).toMatch(/^Paperclip (cannot|could not|refused to) recover/);
    // The task still shows the hold and says why; it is never calm again and never silent.
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    expect(blocker).toMatchObject({ workspaceRepairRequired: true, workspaceRecovery: { status: "blocked" } });
    expect(blocker?.nextAction).toMatch(/Paperclip (cannot|could not|refused to) recover/);
    expect(blocker?.nextAction).not.toBe("Recovering saved work…");
  });

  it("a classified copy-back failure, or one the caller proved, keeps the saved-files sentence and the board's hold", async () => {
    for (const code of ["restore_unsafe_archive", "restore_permission_denied", "restore_lock_timeout", "restore_invalid_metadata"]) {
      const f = await stoppedNativeRun();
      await recordRequiredWorkspaceRestoreFailure(db, f.run, { workspaceRestoreFailure: code }, f.lease, { ownedBySystem: true });
      const hold = await holdOf(f.issueId);
      expect(hold.nextAction, code).toBe(UNRESTORED_FILES_NEXT_ACTION);
      expect(hold, code).toMatchObject({ ownerType: "board" });
    }
    const f = await stoppedNativeRun();
    await recordRequiredWorkspaceRestoreFailure(db, f.run, { workspaceRestoreFailure: "restore_failed" }, f.lease,
      { filesNotPutBack: true, ownedBySystem: true });
    expect((await holdOf(f.issueId)).nextAction).toBe(UNRESTORED_FILES_NEXT_ACTION);
    expect((await holdOf(f.issueId)).evidence.systemRecovery).toBeUndefined();
  });

  it("an adapter's failed copy-back keeps the files sentence when its receipt could not be written and the run then failed", async () => {
    // runtime-execution.ts records the copy-back failure; if that write throws, the run fails through the ordinary
    // terminal write, which carries the evidence the adapter reported (heartbeat.ts keeps it through
    // markAdapterCopyBackFailure) in the run's result. The terminalization must still know the files were not put back.
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Copy-back", issuePrefix: `CPB${companyId.replaceAll("-", "").slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Edit the notes", status: "in_progress", assigneeAgentId: agentId });
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId, mode: "isolated",
      strategyType: "git_worktree", name: "Task workspace", cwd: "/work/remote-task" }).returning();
    await db.update(issues).set({ executionWorkspaceId: workspace!.id }).where(eq(issues.id, issueId));
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      runtimeMode: "legacy", status: "running", startedAt: new Date(Date.now() - 120_000), createdAt: new Date(Date.now() - 180_000),
      contextSnapshot: { issueId, executionWorkspaceId: workspace!.id, wakeReason: "issue_assigned" } }).returning();
    const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
    await db.insert(environmentLeases).values({ companyId, issueId, executionWorkspaceId: workspace!.id, heartbeatRunId: runId,
      environmentId: environment!.id, status: "active", leasePolicy: "ephemeral", provider: "daytona", providerLeaseId: `sandbox-${runId}`,
      metadata: { remoteCwd: "/work/remote-task", driver: "sandbox", workspaceRealization: { authoritativeRoot: "/work/remote-task" } } });
    const evidence = markAdapterCopyBackFailure({ workspaceRestoreFailure: "restore_failed" });
    await terminalizeLegacyExecution({ db, run: run!, status: "failed", patch: { errorCode: "adapter_failed",
      error: "restore receipt write failed", finishedAt: new Date(), resultJson: { ...evidence } } });
    const hold = await holdOf(issueId);
    expect(hold.nextAction).toBe(UNRESTORED_FILES_NEXT_ACTION);
    expect(hold.evidence).toMatchObject({ workspaceRestoreFailure: "restore_failed", filesNotPutBack: true });
  });

  /** A person's Stop that lands while an accepted result's copy-back is retrying: the run is cancelled, and the
   * coordinator reads native_retry_cancelled with the accepted result still on it. */
  async function stoppedDuringCopyBackRetry(options: { transfer: "retry_failed" | "inline_failed" | "inline_failed_with_code" | "none" | "succeeded" | "other_run" }) {
    const f = await stoppedNativeRun({ status: "cancelled" });
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId: f.companyId, issueId: f.issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { objective: "Finish" }, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted", resultJson: { work: "Edited notes.txt" },
      canonicalSha256: resultId });
    await db.update(nativeRunFinalizations).set({ resultId, failureDetail: { originalFailureCode: "native_workspace_sync_out_failed",
      message: "native_workspace_sync_out_failed", recoveryOwner: { kind: "agent" } } }).where(eq(nativeRunFinalizations.runId, f.runId));
    const finalize = async (runId: string, outcome: { status: "failed" | "succeeded"; metadata?: Record<string, unknown> }) =>
      // The real writer the finalizer uses: the live row shape (owner stamp, observation, stderr) is its own.
      workspaceOperationService(db).createRecorder({ companyId: f.companyId, heartbeatRunId: runId, issueId: f.issueId })
        .recordOperation({ phase: "workspace_finalize", cwd: "/work",
          metadata: { resumedFromOperationId: null, owningService: "native_workspace_finalizer", observation: "workspace_directory" },
          run: async () => outcome.status === "failed"
            ? { status: "failed", exitCode: 1, stderr: "Native workspace finalization target is unavailable.\n", metadata: outcome.metadata }
            : { status: "succeeded", exitCode: 0, system: "Native workspace files were saved to durable storage.\n" } });
    if (options.transfer === "retry_failed") await db.insert(workspaceOperations).values({ companyId: f.companyId, heartbeatRunId: f.runId,
      phase: "workspace_finalize", status: "failed", metadata: { workspaceSync: { code: "workspace_sync_out_failed" } } } as never);
    if (options.transfer === "inline_failed") await finalize(f.runId, { status: "failed" });
    if (options.transfer === "inline_failed_with_code") await finalize(f.runId,
      { status: "failed", metadata: { workspaceSync: { code: "workspace_sync_out_failed", cause: "remote_capture_failed" } } });
    if (options.transfer === "succeeded") await finalize(f.runId, { status: "succeeded" });
    if (options.transfer === "other_run") await finalize((await stoppedNativeRun()).runId, { status: "failed" });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    return { ...f, run: run! };
  }

  it.each(["retry_failed", "inline_failed", "inline_failed_with_code"] as const)(
    "a Stop during a real failed copy-back keeps the saved-files sentence, and the Stop's board hold (%s)", async transfer => {
    const f = await stoppedDuringCopyBackRetry({ transfer });
    expect(await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true, requireCancelledStop: true })).toBeTruthy();
    const hold = await holdOf(f.issueId);
    expect(hold.nextAction).toBe(UNRESTORED_FILES_NEXT_ACTION);
    expect(hold).toMatchObject({ ownerType: "board", evidence: { filesNotPutBack: true } });
    expect(hold.evidence.systemRecovery).toBeUndefined();
  });

  it.each(["none", "succeeded", "other_run"] as const)("a Stop alone is not a failed copy-back (transfer: %s)", async transfer => {
    const f = await stoppedDuringCopyBackRetry({ transfer });
    await preserveNativeFailedWorkspace(db, f.run, { allowPreterminal: true, requireCancelledStop: true });
    const hold = await holdOf(f.issueId);
    expect(hold.nextAction).toBe("The run was stopped before it finished. Press Retry to start it again.");
    expect(hold.evidence.filesNotPutBack).toBeUndefined();
  });

  it("a prompt the agent refused as too large reads its stored cause and offers no Retry", async () => {
    const cause = { kind: "task_description", bytes: 200_000, remedies: ["edit_task_description"] };
    const f = await stoppedNativeRun({ errorCode: NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND,
      resultJson: { nativeTurnPromptRefusalCause: cause } });
    await recordRequiredWorkspaceRestoreFailure(db, f.run, { workspaceRestoreFailure: "restore_failed" }, f.lease);
    const { nextAction } = await holdOf(f.issueId);
    expect(nextAction).toMatch(/^Task description is too large\. The task description is 196 KB\./);
    expect(nextAction).not.toMatch(/no readable explanation|Press Retry/);
  });

  /** An answered run whose files could not be saved after every try: its box is stopped and kept, and the hold which that failure left
   * is with the file worker, by the worker's own adoption. */
  async function answeredRunWithSpentCopyBack() {
    const f = await stoppedNativeRun({ failureCode: SAVE_SPENT, errorCode: SAVE_SPENT });
    const { companyId, issueId, runId } = f, contractId = randomUUID(), resultId = randomUUID(), workspaceId = randomUUID(), pluginId = randomUUID();
    const providerLeaseId = f.lease.providerLeaseId!, at = { leaseId: f.lease.id, providerLeaseId, remoteCwd: "/work" };
    const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { objective: "Finish" }, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: { work: "Edited notes.txt" }, canonicalSha256: resultId });
    await db.update(nativeRunFinalizations).set({ resultId }).where(eq(nativeRunFinalizations.runId, runId));
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "shared_workspace",
      strategyType: "task_directory", name: "Task directory", providerType: "cloud_sandbox", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 1, dirty: true, source: { kind: "empty" }, snapshotId: null, writerRunId: runId,
        location: { environmentId: environment!.id, ...at } } } });
    const stop = remoteTerminationReceipt(f.lease, { providerLeaseId, state: "stopped" });
    await db.update(environmentLeases).set({ environmentId: environment!.id, executionWorkspaceId: workspaceId, status: "released",
      leasePolicy: "reuse_by_environment", acquiredAt: new Date(Date.now() - 100_000), releasedAt: new Date(Date.now() + 1_000), cleanupStatus: "success",
      metadata: { ...f.lease.metadata, pluginId, remoteExecutionTermination: stop, sandboxStopAndRetainReceipt: { ...stop,
        schema: "paperclip.sandbox-stop-and-retain-receipt.v1", pluginId, method: "environmentStopLease", requestId: randomUUID() } },
    }).where(eq(environmentLeases.id, f.lease.id));
    const [run] = await db.update(heartbeatRuns).set({ runnerProfileJson: { remoteWorkspace: {
      schema: "paperclip.remote-workspace-run.v1", workspaceId, ...at, state: "prepared", epoch: 1, snapshotId: null } },
    }).where(eq(heartbeatRuns.id, runId)).returning();
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", ownerType: "board",
      cause: SAVE_SPENT, fingerprint: nativeSha256({ runId, failureCode: SAVE_SPENT }), status: "active", nextAction: UNRESTORED_FILES_NEXT_ACTION, evidence: { runId } }).returning();
    return { ...f, run: run!, holdId: hold!.id };
  }

  // The worker's own candidates and its own reading of the hold are the measure, not a list kept here.
  it.each([
    ["is in order", null, true],
    ["waits for its next try", { systemRecovery: { attempts: 1, nextAttemptAt: Date.now() + 1_800_000, deadlineAt: Date.now() + 7_200_000 } }, true],
    ["is not made yet", "not adopted", true],
    ["is empty, so the worker cannot adopt the hold", { systemRecovery: null }, false],
    ["names another run", { systemRecovery: { sourceRunId: randomUUID() } }, false],
    ["names another run for its files", { workspaceRecovery: { runId: randomUUID() } }, false],
    ["has a state nobody knows", { systemRecovery: { state: "resting" } }, false],
    ["says finished while the files are still in the box", { systemRecovery: { state: "complete" } }, false],
    ["says scheduled with every try used", { systemRecovery: { attempts: 6, retriesUsed: 5 } }, false],
    ["cannot be read", { systemRecovery: { retriesUsed: 99 } }, false],
  ] as const)("an answered run's files are left to the first hold only if the file worker saves them: its record %s", async (_label, wrong, saves) => {
    const f = await answeredRunWithSpentCopyBack();
    const source = { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.holdId };
    if (wrong !== "not adopted") await adoptHistoricalWorkspaceRecoveries(db);
    if (wrong && wrong !== "not adopted") {
      const { evidence } = await holdOf(f.issueId) as { evidence: Record<string, object> };
      const patched = Object.fromEntries(Object.entries(wrong).map(([part, patch]) => [part, patch && { ...evidence[part], ...patch }]));
      await db.update(issueRecoveryActions).set({ evidence: { ...evidence, ...patched } }).where(eq(issueRecoveryActions.id, f.holdId));
    }

    const kept = await preserveNativeFailedWorkspace(db, f.run);

    // What the worker does with the first hold once its next try is due: adopt it, find it, read it, take a try.
    await adoptHistoricalWorkspaceRecoveries(db);
    await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', 'null')` })
      .where(and(eq(issueRecoveryActions.id, f.holdId), sql`jsonb_typeof(${issueRecoveryActions.evidence}#>'{systemRecovery,nextAttemptAt}') = 'number'`));
    const found = (await retainedWorkspaceCandidates(db, undefined, true)).some(row => row.action.id === f.holdId);
    const state = await loadSystemRecovery(db, source);
    const taken = found && state !== null && reserveSystemRecoveryAttempt(state) !== null;
    expect(taken, "the file worker takes the first hold").toBe(saves);
    expect(Boolean(kept), "the files got a hold of their own").toBe(!saves);
    const others = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).filter(hold => hold.id !== f.holdId);
    expect(others).toHaveLength(saves ? 0 : 1);
    if (!saves) expect(kept!.resultJson).toMatchObject({ workspaceRestoreRecovery: { leaseIds: [f.lease.id] } });
  });
});
