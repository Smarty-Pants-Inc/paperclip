import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  completionContracts, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, statusDecisionEffects,
  statusDecisions, workAssessments,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";

// A task owner's own native run fails. While it is finishing, the status arbiter's
// failed-turn retry is dispatched and deferred behind the run's execution lock
// (no hold exists yet). The run's release then records a reconciliation hold
// instead of promoting the retry. The rows below are a live task's, field for
// field: the retry wake (`native-status-wake-dispatch:`, no execution wait), the
// failed run, and the hold created about five seconds after the wake.
// Real PostgreSQL and the production deferred-receipt and stranded-work passes.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a failed-turn retry saved behind its run's lock when the run's hold settles", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("settled-hold-native-retry-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const userId = `user-${randomUUID()}`, intentId = randomUUID(), decisionId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Settled hold", issuePrefix: `S${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the weekly report", status: "blocked",
      assigneeAgentId: agentId, responsibleUserId: userId });
    const wakeAt = new Date(Date.now() - 60 * 60_000);
    const finishedAt = new Date(wakeAt.getTime() + 870), holdAt = new Date(wakeAt.getTime() + 5_140);
    const assessmentId = randomUUID(), contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: 1, objective: "Write the weekly report",
        criteria: [{ id: "objective", requirement: "Write the weekly report" }] },
      canonicalSha256: "contract", createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", errorCode: "adapter_failed",
      completionContractId: contractId,
      error: "The history store could not verify the turn", invocationSource: "assignment", runtimeMode: "native",
      runtimeModeResolvedAt: new Date(wakeAt.getTime() - 120_000), nativeIssueId: issueId, issueId, responsibleUserId: userId,
      contextSnapshot: { issueId }, createdAt: new Date(wakeAt.getTime() - 120_000), startedAt: new Date(wakeAt.getTime() - 119_000),
      finishedAt });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure",
      failureCode: "native_continuation_requires_reconciliation", recoveryState: "blocked" });
    // The status arbiter's decision for that run scheduled the retry (its delivered effect names the retry's intent).
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      schemaStatus: "accepted", serverFingerprint: "result", canonicalSha256: "result", resultJson: {} });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId,
      triggerKind: "native_result", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 0,
      policyVersion: "test", assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId, assessmentId, decisionVersion: 1,
      policyVersion: "test", fromStatus: "in_progress", toStatus: "in_progress", reasonCode: "native_run_failed", decisionJson: {},
      decisionDigest: decisionId, applicationState: "applied", appliedAt: wakeAt });
    await db.insert(statusDecisionEffects).values({ companyId, issueId, decisionId, ordinal: 0, effectKind: "schedule_retry",
      targetType: "agent_wakeup_request", targetId: intentId, idempotencyKey: `effect:${decisionId}:0`,
      payload: { cause: "native_run_failed" }, deliveryState: "delivered", deliveredAt: wakeAt });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      requestedByActorId: `native-status-wake-dispatch:${intentId}`, idempotencyKey: `native-status:${decisionId}:retry`,
      requestedAt: wakeAt, createdAt: wakeAt, updatedAt: wakeAt,
      payload: { issueId, taskId: issueId, nativeDecisionId: decisionId, retryCause: "native_run_failed",
        retrySummary: "The run failed before it finished.", interactionOrigin: "system",
        _paperclipWakeContext: { issueId, taskId: issueId, source: "native_status_decision", wakeReason: "issue_status_changed" } },
    }).returning();
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, nextAction: "The run stopped before it finished.", maxAttempts: 3,
      evidence: { runId, originalFailureCode: "adapter_failed", nativeFailureBlock: { runId, statusVersion: 1 } },
      createdAt: holdAt, updatedAt: holdAt }).returning();
    return { companyId, agentId, issueId, runId, userId, wake: wake!, hold: hold! };
  }

  /** The recovery worker, then the deferred-receipt and stranded-work passes, a few times. */
  const passes = async (companyId: string) => {
    for (let i = 0; i < 3; i++) {
      await settleUnrecoverableExecutions(db);
      await heartbeat.resumeDeferredExecutionReceipts({});
      await heartbeat.reconcileStrandedAssignedIssues({ companyId });
    }
  };
  const ownerRuns = (f: Awaited<ReturnType<typeof seed>>) => db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId))).orderBy(asc(heartbeatRuns.createdAt));
  const cancelHold = (f: Awaited<ReturnType<typeof seed>>) => db.update(issueRecoveryActions).set({ status: "cancelled",
    outcome: "cancelled", resolvedAt: new Date(), updatedAt: new Date() }).where(eq(issueRecoveryActions.id, f.hold.id));

  it.each([["done"], ["cancelled"]])("on a task the board closed (%s) while the hold was cancelled, the retry is closed out, not run", async closed => {
    const f = await seed();
    // The board closes the task; its hold is cancelled with it.
    await db.update(issues).set({ status: closed }).where(eq(issues.id, f.issueId));
    await cancelHold(f);
    await passes(f.companyId);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    expect(wake, "recorded as closed out").toMatchObject({ status: "cancelled", runId: null,
      error: "Deferred execution wake no longer applies to a terminal task" });
    expect(wake!.finishedAt).not.toBeNull();
    expect((await ownerRuns(f)).map(run => run.id), "no run").toEqual([f.runId]);
  }, 60_000);

  it.each([["done", "resolved"], ["done", "cancelled"], ["cancelled", "resolved"], ["cancelled", "cancelled"]] as const)(
    "a stale native-status retry on a %s task whose hold is %s is closed out: no run, and the task is not reopened",
    async (closed, holdEnd) => {
    const f = await seed();
    // A system wake, not a person's saved input: the hand-over's reopen rule for an owed person's message never applies.
    expect(f.wake).toMatchObject({ requestedByActorType: "system" });
    const at = new Date();
    await db.update(issues).set({ status: closed, ...(closed === "done" ? { completedAt: at } : { cancelledAt: at }) })
      .where(eq(issues.id, f.issueId));
    await db.update(issueRecoveryActions).set({ status: holdEnd, outcome: holdEnd === "resolved" ? "restored" : "cancelled",
      resolvedAt: at, updatedAt: at }).where(eq(issueRecoveryActions.id, f.hold.id));
    await passes(f.companyId);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    expect(wake, "recorded as closed out").toMatchObject({ status: "cancelled", runId: null,
      error: "Deferred execution wake no longer applies to a terminal task" });
    expect((await ownerRuns(f)).map(run => run.id), "no run").toEqual([f.runId]);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status, "not reopened").toBe(closed);
  }, 60_000);

  /** The production deferred-receipt worker, registered as the server registers it, until EXPECTATION holds. */
  async function withRegisteredWorker(expectation: () => Promise<void>) {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true,
      onError: error => { errors.push(error); } });
    try {
      await heartbeat.registerDeferredReceiptWork(coordinator, () => true).ready;
      await expect.poll(expectation, { timeout: 15_000, interval: 200 }).toBeUndefined();
    } finally { await coordinator.stop(); }
    expect(errors).toEqual([]);
  }

  it.each([["closed (done)", "done"], ["open", "todo"]] as const)("the registered deferred-receipt worker reaches the retry once its hold is cancelled, on a task %s", async (_kind, status) => {
    const f = await seed();
    await db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
    await cancelHold(f);
    await withRegisteredWorker(async () => {
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
      expect(wake!.status, "the worker settled the saved retry").not.toBe("deferred_issue_execution");
    });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    if (status === "done") expect(wake).toMatchObject({ status: "cancelled", error: "Deferred execution wake no longer applies to a terminal task" });
    else expect((await ownerRuns(f)).filter(run => run.id !== f.runId).map(run => run.wakeupRequestId)).toEqual([f.wake.id]);
  }, 60_000);

  it("a retry that carries a person's message is never closed out on a done task: the drain's rule reopens it", async () => {
    const f = await seed();
    // A person's message was coalesced into the saved retry while it waited.
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Include the sales numbers too.", createdAt: new Date() });
    const context = (f.wake.payload?._paperclipWakeContext ?? {}) as Record<string, unknown>;
    await db.update(agentWakeupRequests).set({ payload: { ...f.wake.payload, _paperclipWakeContext: { ...context,
      wakeCommentIds: [messageId], wakeCommentId: messageId } } }).where(eq(agentWakeupRequests.id, f.wake.id));
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.issueId));
    await cancelHold(f);
    await passes(f.companyId);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    expect(wake!.error, "the person's message is not discarded").not.toBe("Deferred execution wake no longer applies to a terminal task");
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status, "the task reopens").not.toBe("done");
    expect((await ownerRuns(f)).filter(run => run.id !== f.runId).map(run => run.wakeupRequestId), "one run").toEqual([f.wake.id]);
  }, 60_000);

  it("while the hold is open, the retry keeps waiting", async () => {
    const f = await seed();
    await passes(f.companyId);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect((await ownerRuns(f)).map(run => run.id)).toEqual([f.runId]);
  }, 60_000);

  it("a newer settled hold of another run, or one that names no run, neither shadows nor releases the retry", async () => {
    const f = await seed();
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    await cancelHold(f);
    // A newer settled hold on the same task that names no run, and one of another run.
    for (const evidence of [{}, { runId: randomUUID() }])
      await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
        status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_continuation_requires_reconciliation",
        fingerprint: `unrelated:${randomUUID()}`, nextAction: "Settled.", evidence, createdAt: new Date(), updatedAt: new Date(),
        resolvedAt: new Date() });
    await passes(f.companyId);
    const started = (await ownerRuns(f)).filter(run => run.id !== f.runId);
    expect(started.map(run => run.wakeupRequestId), "released once, by its own run's hold").toEqual([f.wake.id]);
  }, 60_000);

  it("a retry of one run is not released by another run's settled hold", async () => {
    const f = await seed();
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    // The hold that settles is a later run's; the retry belongs to the failed run, whose own hold stays open.
    const [later] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed",
      errorCode: "adapter_failed", runtimeMode: "native", nativeIssueId: f.issueId, issueId: f.issueId, contextSnapshot: { issueId: f.issueId },
      createdAt: new Date(), finishedAt: new Date() }).returning();
    await db.update(issueRecoveryActions).set({ evidence: { runId: later!.id, originalFailureCode: "adapter_failed" } })
      .where(eq(issueRecoveryActions.id, f.hold.id));
    await cancelHold(f);
    await passes(f.companyId);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    expect(wake!.status, "left for its own run").toBe("deferred_issue_execution");
    expect((await ownerRuns(f)).filter(run => ![f.runId, later!.id].includes(run.id))).toEqual([]);
  }, 60_000);

  it("on an open task whose hold is cancelled, the retry is released once", async () => {
    const f = await seed();
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    await cancelHold(f);
    await passes(f.companyId);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    expect(wake!.status, "not left deferred once its hold settled").not.toBe("deferred_issue_execution");
    const started = (await ownerRuns(f)).filter(run => run.id !== f.runId);
    expect(started.map(run => ({ status: run.status, wake: run.wakeupRequestId })), "one run, from the saved retry")
      .toEqual([{ status: "queued", wake: f.wake.id }]);
    await passes(f.companyId);
    expect((await ownerRuns(f)).filter(run => run.id !== f.runId), "and only one").toHaveLength(1);
  }, 60_000);
});
