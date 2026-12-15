import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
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
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", errorCode: "adapter_failed",
      error: "The history store could not verify the turn", invocationSource: "assignment", runtimeMode: "native",
      runtimeModeResolvedAt: new Date(wakeAt.getTime() - 120_000), nativeIssueId: issueId, issueId, responsibleUserId: userId,
      contextSnapshot: { issueId }, createdAt: new Date(wakeAt.getTime() - 120_000), startedAt: new Date(wakeAt.getTime() - 119_000),
      finishedAt });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure",
      failureCode: "native_continuation_requires_reconciliation", recoveryState: "blocked" });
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

  it("while the hold is open, the retry keeps waiting", async () => {
    const f = await seed();
    await passes(f.companyId);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect((await ownerRuns(f)).map(run => run.id)).toEqual([f.runId]);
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
