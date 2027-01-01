// Fork suite. A system save that exhausts after a newer same-run continuation,
// and the restart writer's own hold written before its save, both stay
// system-owned only while the save and continuation can act, then reach the
// board once with one card.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import {
  activityLog, agents, approvals, authUsers, companies, companyMemberships, createDb, environmentLeases, environments,
  heartbeatRuns, issueApprovals, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { attentionService } from "../services/attention.js";
import { handOffAgedNativeTerminalHolds, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import {
  claimNativeRestartRecoveries, currentNativeControllerIdentity, NATIVE_NO_PROGRESS_RESTART_LIMIT,
  NATIVE_PROGRESS_CREDIT_GENERATION_LIMIT,
} from "../services/native-runtime/native-restart-recovery.js";
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";
import { NATIVE_TERMINAL_HOLD_CAUSE, NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "../services/native-runtime/native-terminal-hold.js";
import { failSystemRecovery, readSystemRecovery, SystemRecoveryFailure } from "../services/system-recovery-state.js";
import { updateSystemRecovery } from "../services/system-recovery.js";

describeEmbeddedPostgres("system-owned holds beside a run's save", () => {
  const fixture = nativeRestartFixture();

  async function seed(issuePrefix: string) {
    const db = createDb(fixture.current.temporary.connectionString);
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const leaseId = randomUUID(), providerLeaseId = randomUUID(), workspaceId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: issuePrefix, issuePrefix: `${issuePrefix}${companyId.slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" }, runtimeConfig: {}, permissions: {} });
    const [parent] = await db.insert(issues).values({ companyId, title: "Wait for the notes", status: "todo",
      assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId }).returning();
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Prepare the notes", status: "in_progress",
      workMode: "standard", parentId: parent!.id, assigneeAgentId: agentId, createdByUserId: userId,
      responsibleUserId: userId }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", startedAt: new Date(), responsibleUserId: userId,
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId, taskId: issueId } }).returning();
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: leaseId });
    const [environment] = await db.insert(environments).values({ name: `Prepared workspace ${runId}`, driver: "sandbox" }).returning();
    await db.insert(environmentLeases).values({ id: leaseId, environmentId: environment!.id, companyId, issueId, heartbeatRunId: runId,
      provider: "daytona", providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: {
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "a".repeat(64),
        baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId, leaseId, providerLeaseId,
        remoteCwd: "/work", resourceDisposition: "destroy" },
    } }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const cards = async () => {
      const found: Array<{ view: string; kind: string; key: string }> = [];
      for (const view of ["mine", "company"] as const) {
        const res = await attentionService(db).list(companyId, { userId, view });
        for (const item of res.items) {
          const subjectId = item.subject?.id ?? null, relatedId = item.relatedIssue?.id ?? null;
          if (subjectId !== issueId && relatedId !== issueId) continue;
          found.push({ view, kind: item.sourceKind, key: `${view}:${item.sourceKind}:${subjectId ?? relatedId}` });
        }
      }
      return found;
    };
    return { db, companyId, userId, agentId, issueId, runId, leaseId, providerLeaseId, workspaceId, native, holds, cards };
  }

  it("hands the newest same-run continuation to the board once when its save exhausts, with one card", async () => {
    const f = await seed("EXH");
    await f.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null,
      nextAttemptAt: null, failureCode: "adapter_failed" }).where(eq(nativeRunFinalizations.runId, f.runId));
    const [failed] = await f.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(),
      errorCode: "adapter_failed" }).where(eq(heartbeatRuns.id, f.runId)).returning();
    expect(await preserveNativeFailedWorkspace(f.db, failed!)).toBeTruthy();
    const [save] = await f.holds();
    expect(save).toMatchObject({ fingerprint: `native-workspace:${f.runId}`, ownerType: "system", status: "resolved" });
    await f.db.update(issueRecoveryActions).set({ createdAt: new Date(Date.now() - 1_000) }).where(eq(issueRecoveryActions.id, save!.id));

    // The wake queue's release makes a newer continuation hold, the one the task
    // waits on. It is the system's while the save can still act.
    await createPostgresWakeQueueAdapter(f.db, { resolveResponsibleUserId: async () => f.userId,
      getRoutineEnv: async () => ({}), resolveSessionBeforeForWakeup: async () => null } as never)
      .withIssueExecutionLock({ companyId: f.companyId, runId: f.runId, now: new Date() },
        async () => ({ outcome: { kind: "released" }, postCommitEffects: [] }));
    const continuation = (await f.holds()).find(row => row.fingerprint === `native-continuation:${f.runId}`)!;
    expect(continuation, "the wake queue's newer continuation hold").toMatchObject({ status: "active", ownerType: "system",
      cause: NATIVE_TERMINAL_HOLD_CAUSE });
    expect(await f.cards()).toEqual([]);

    const previous = readSystemRecovery(save!.evidence)!;
    const exhausted = failSystemRecovery(previous, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
    expect(await updateSystemRecovery(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: save!.id },
      previous, exhausted)).toBe(true);

    // The newest same-run hold is handed to the board once: the task is
    // board-owned and exactly one card tells its person.
    expect((await f.holds()).find(row => row.id === continuation.id)).toMatchObject({
      status: "active", ownerType: "board", evidence: { runId: f.runId } });
    const handed = await f.db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off")));
    expect(handed).toMatchObject([{ details: { recoveryActionId: continuation.id, reason: "recovery_exhausted" } }]);
    const cards = await f.cards();
    expect(new Set(cards.map(card => card.key)).size).toBe(1);
    expect(cards).toContainEqual(expect.objectContaining({ kind: "recovery_action" }));

    // A replay of the same exhaustion hands off and tells nobody again.
    expect(await updateSystemRecovery(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: save!.id },
      previous, exhausted)).toBe(false);
    expect(await f.db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off")))).toHaveLength(1);
    expect((await f.holds()).find(row => row.id === continuation.id)).toMatchObject({ ownerType: "board" });
  }, 60_000);

  it("a save that exhausts never deadlocks with the pass that is deciding the same task", async () => {
    const f = await seed("LCK");
    await f.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null,
      nextAttemptAt: null, failureCode: "adapter_failed" }).where(eq(nativeRunFinalizations.runId, f.runId));
    const [failed] = await f.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(),
      errorCode: "adapter_failed" }).where(eq(heartbeatRuns.id, f.runId)).returning();
    expect(await preserveNativeFailedWorkspace(f.db, failed!)).toBeTruthy();
    const [save] = await f.holds();
    const previous = readSystemRecovery(save!.evidence)!;
    const exhausted = failSystemRecovery(previous, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
    const blockedWriters = async () => Number((await f.db.execute<{ count: string }>(sql`select count(*) as count from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and not granted`))[0]!.count);
    let exhausting!: Promise<unknown>;
    // The pass locks the task first and then every hold of the run (continueFreshInTransaction).
    const pass = f.db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
      exhausting = updateSystemRecovery(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: save!.id },
        previous, exhausted).catch(error => error);
      await vi.waitFor(async () => expect(await blockedWriters()).toBeGreaterThan(0), { timeout: 10_000, interval: 20 });
      await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId)).for("update");
    });
    const outcomes = [await pass.then(() => "decided", error => String(error.cause ?? error)), await exhausting];
    expect(outcomes).toEqual(["decided", true]);
    expect(readSystemRecovery((await f.holds()).find(row => row.id === save!.id)!.evidence)?.state).toBe("exhausted");
  }, 60_000);

  it("writes the restart writer's hold system-owned beside its save, quiet until one board hand-off", async () => {
    const f = await seed("RST");
    await f.db.update(nativeRunFinalizations).set({
      attempt: 0, controllerGeneration: NATIVE_PROGRESS_CREDIT_GENERATION_LIMIT,
      controllerBootId: randomUUID(), controllerHostHash: currentProcessSpaceHash(),
      controllerPid: 2_000_000_001, controllerProcessStartedAt: new Date(Date.now() - 60_000),
      leaseOwner: `previous:${randomUUID()}`, leaseExpiresAt: new Date(Date.now() - 1_000),
      recoveryHistory: [{ at: new Date().toISOString(), disposition: "bootstrap_incomplete",
        progressWatermarkSeq: 0, progressAttempt: 0, noProgressRestarts: NATIVE_NO_PROGRESS_RESTART_LIMIT - 1 }],
    }).where(eq(nativeRunFinalizations.runId, f.runId));
    const dispositions = await claimNativeRestartRecoveries({ db: f.db, controller: await currentNativeControllerIdentity(),
      restartKind: "hard", runIds: [f.runId] });
    expect(dispositions).toEqual([expect.objectContaining({ kind: "blocked", runId: f.runId,
      reason: "execution_recovery_budget_exhausted" })]);
    const [restart, save] = await Promise.all([
      f.holds().then(rows => rows.find(row => row.cause === "native_restart_recovery_blocked")),
      f.holds().then(rows => rows.find(row => row.fingerprint === `native-workspace:${f.runId}`)),
    ]);
    expect(restart, "the restart writer's own hold").toMatchObject({ status: "active", ownerType: "system",
      fingerprint: `native-restart:${f.runId}` });
    expect(save, "the save the writer records after its hold").toMatchObject({ status: "resolved", ownerType: "system" });
    expect(readSystemRecovery(save!.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
    // While the save and the continuation can act, no person is asked.
    expect(await f.cards()).toEqual([]);

    const previous = readSystemRecovery(save!.evidence)!;
    expect(await updateSystemRecovery(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: save!.id },
      previous, { ...previous, state: "complete", phase: "reconcile_effects", nextAttemptAt: null,
        revision: previous.revision + 1 })).toBe(true);
    const [approval] = await f.db.insert(approvals).values({ companyId: f.companyId, type: "request_board_approval",
      status: "pending", payload: {} }).returning();
    await f.db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval!.id });
    await settleUnrecoverableExecutions(f.db);
    await settleUnrecoverableExecutions(f.db);
    expect((await f.holds()).find(row => row.id === restart!.id)).toMatchObject({ status: "resolved", outcome: "blocked",
      ownerType: "board" });
    const cards = await f.cards();
    expect(new Set(cards.map(card => card.key)).size).toBe(1);
    expect(await f.db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off")))).toHaveLength(1);
  }, 60_000);

  it("writes the restart writer's hold board-owned when the same transaction recorded no save", async () => {
    const f = await seed("NOS");
    await f.db.update(heartbeatRuns).set({ runnerProfileJson: {} }).where(eq(heartbeatRuns.id, f.runId));
    await f.db.update(nativeRunFinalizations).set({
      attempt: 0, controllerGeneration: NATIVE_PROGRESS_CREDIT_GENERATION_LIMIT,
      controllerBootId: randomUUID(), controllerHostHash: currentProcessSpaceHash(),
      controllerPid: 2_000_000_001, controllerProcessStartedAt: new Date(Date.now() - 60_000),
      leaseOwner: `previous:${randomUUID()}`, leaseExpiresAt: new Date(Date.now() - 1_000),
      recoveryHistory: [{ at: new Date().toISOString(), disposition: "bootstrap_incomplete",
        progressWatermarkSeq: 0, progressAttempt: 0, noProgressRestarts: NATIVE_NO_PROGRESS_RESTART_LIMIT - 1 }],
    }).where(eq(nativeRunFinalizations.runId, f.runId));
    const dispositions = await claimNativeRestartRecoveries({ db: f.db, controller: await currentNativeControllerIdentity(),
      restartKind: "hard", runIds: [f.runId] });
    expect(dispositions).toEqual([expect.objectContaining({ kind: "blocked", runId: f.runId,
      reason: "execution_recovery_budget_exhausted" })]);
    const holds = await f.holds();
    expect(holds.find(row => row.cause === "native_restart_recovery_blocked"), "no save beside this hold").toMatchObject({
      status: "active", ownerType: "board", fingerprint: `native-restart:${f.runId}` });
    expect(holds.find(row => row.fingerprint === `native-workspace:${f.runId}`)).toBeUndefined();
  }, 60_000);

  it("leaves a stale same-run continuation with the task when its save exhausts", async () => {
    const f = await seed("STL");
    await f.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null,
      nextAttemptAt: null, failureCode: "adapter_failed" }).where(eq(nativeRunFinalizations.runId, f.runId));
    const [failed] = await f.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(),
      errorCode: "adapter_failed" }).where(eq(heartbeatRuns.id, f.runId)).returning();
    expect(await preserveNativeFailedWorkspace(f.db, failed!)).toBeTruthy();
    const [save] = await f.holds();
    await f.db.update(issueRecoveryActions).set({ createdAt: new Date(Date.now() - 1_000) }).where(eq(issueRecoveryActions.id, save!.id));
    await createPostgresWakeQueueAdapter(f.db, { resolveResponsibleUserId: async () => f.userId,
      getRoutineEnv: async () => ({}), resolveSessionBeforeForWakeup: async () => null } as never)
      .withIssueExecutionLock({ companyId: f.companyId, runId: f.runId, now: new Date() },
        async () => ({ outcome: { kind: "released" }, postCommitEffects: [] }));
    const continuation = (await f.holds()).find(row => row.fingerprint === `native-continuation:${f.runId}`)!;
    // The task was reassigned before the save exhausted: that hold is stale.
    const [other] = await f.db.insert(agents).values({ companyId: f.companyId, name: "Other", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model" },
      runtimeConfig: {}, permissions: {} }).returning();
    await f.db.update(issues).set({ assigneeAgentId: other!.id }).where(eq(issues.id, f.issueId));
    const previous = readSystemRecovery(save!.evidence)!;
    const exhausted = failSystemRecovery(previous, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
    expect(await updateSystemRecovery(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: save!.id },
      previous, exhausted)).toBe(true);
    expect((await f.holds()).find(row => row.id === continuation.id)).toMatchObject({ ownerType: "system" });
    expect(await f.db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off")))).toEqual([]);
  }, 60_000);

  it("leaves a provider-crash hold with the system when its save exhausts, and hands it over at its own bound", async () => {
    const f = await seed("CRH");
    await f.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null,
      nextAttemptAt: null, failureCode: "native_provider_process_crashed" }).where(eq(nativeRunFinalizations.runId, f.runId));
    const [failed] = await f.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(),
      errorCode: "native_provider_process_crashed" }).where(eq(heartbeatRuns.id, f.runId)).returning();
    expect(await preserveNativeFailedWorkspace(f.db, failed!)).toBeTruthy();
    await f.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
    const [issue] = await f.db.select().from(issues).where(eq(issues.id, f.issueId));
    const [save] = await f.holds();
    expect(save).toMatchObject({ fingerprint: `native-workspace:${f.runId}`, ownerType: "system" });
    await f.db.insert(issueRecoveryActions).values({
      companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      ownerType: "system", returnOwnerAgentId: f.agentId, cause: "native_provider_process_crashed",
      fingerprint: randomUUID(), status: "active",
      evidence: { runId: f.runId, crashStatusVersion: issue!.statusVersion,
        crashStatusDecisionId: issue!.lastStatusDecisionId, recoveryMode: "ambiguous_state" },
      nextAction: "Review the crash.",
    });
    const previous = readSystemRecovery(save!.evidence)!;
    const exhausted = failSystemRecovery(previous, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
    expect(await updateSystemRecovery(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: save!.id },
      previous, exhausted)).toBe(true);
    const crash = async () => (await f.holds()).find(row => row.cause === "native_provider_process_crashed");
    const task = async () => (await f.db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status;
    // The task goes on by itself without those files. A hold with the board would keep the waiting message for good.
    expect(await crash()).toMatchObject({ ownerType: "system", status: "active" });
    expect(await task()).toBe(issue!.status);
    // When nothing has gone on by then, a person is told, once.
    const late = new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 60_000);
    for (let pass = 0; pass < 2; pass++) await handOffAgedNativeTerminalHolds(f.db, late);
    expect(await crash()).toMatchObject({ ownerType: "board", status: "active", evidence: { nativeFailureBlock: { runId: f.runId } } });
    expect(await task()).toBe("blocked");
  }, 60_000);
});
