import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  completionContracts,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { executionControlSchedule } from "../services/execution-control-work.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { NATIVE_TERMINAL_HOLD_CHECK_GRACE_MS } from "../services/native-runtime/native-terminal-hold.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/continuation-ledger.js";
import { wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../services/recovery/blocker-stall-wakeups.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * When a native run stops before it finishes on its assignee's open task,
 * Paperclip holds the task for reconciliation. While the system's own recovery
 * can still act on that hold, nothing about the task belongs in a person's
 * Inbox; the person is told only once the system has given up.
 */
suite("a native run's terminal hold while the system can still recover it", () => {
  const PERSON = "native-hold-person";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-hold-owner-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@native-hold.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);

  afterAll(async () => {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  let seq = 0;
  async function company() {
    seq += 1;
    const companyId = randomUUID(), workerId = randomUUID(), leadId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Native hold ${seq}`, issuePrefix: `NH${seq}`,
      requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values([
      // The stall sweep really dispatches the parent. Keep its work local and finite.
      { id: leadId, companyId, name: "Lead", role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: { command: "true" }, runtimeConfig: {}, permissions: {} },
      { id: workerId, companyId, name: "Worker", role: "engineer", status: "running", adapterType: "codex_local",
        adapterConfig: {}, runtimeConfig: {}, permissions: {}, reportsTo: leadId },
    ]);
    return { companyId, workerId, leadId };
  }

  /** The person's task; the worker's native run on it is cut off. */
  async function cutOffRun(companyId: string, workerId: string, task: Partial<typeof issues.$inferInsert> = {},
    errorCode = "cancelled") {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the quarterly summary", status: "in_progress",
      assigneeAgentId: workerId, createdByUserId: PERSON, originKind: "manual", ...task });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "assignment",
      triggerDetail: "system", status: "running", runtimeMode: "native", nativeIssueId: issueId, driverKind: "codex",
      startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId, executionLockedAt: new Date() })
      .where(eq(issues.id, issueId));
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode,
      suppressImmediateRecovery: true });
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(holds, "Paperclip holds the task for reconciliation").toEqual([expect.objectContaining({
      cause: "native_continuation_requires_reconciliation", status: "active" })]);
    const [row] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
    expect(row?.status).toBe("blocked");
    return { issueId, runId, hold: holds[0]! };
  }

  function boardApp(companyId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: false };
      next();
    });
    app.use("/api", attentionRoutes(db));
    app.use(errorHandler);
    return app;
  }

  /** Every Inbox item, in both views, that is about the task, whatever kind of card carries it. */
  async function inboxItemsAbout(companyId: string, issueId: string) {
    const found: Array<{ view: string; kind: string; id: string }> = [];
    for (const view of ["mine", "company"]) {
      const res = await request(boardApp(companyId)).get(`/api/companies/${companyId}/attention?view=${view}&all=true`);
      expect(res.status).toBe(200);
      for (const item of res.body.items as Array<Record<string, unknown>>) {
        if (JSON.stringify(item).includes(issueId)) found.push({ view, kind: String(item.sourceKind), id: String(item.id) });
      }
    }
    return found;
  }

  it("puts nothing about the task in the person's Inbox while the system can still recover it", async () => {
    const { companyId, workerId } = await company();
    const cut = await cutOffRun(companyId, workerId);

    expect(await inboxItemsAbout(companyId, cut.issueId)).toEqual([]);
    // The task list probes a bare root directly, without the Inbox's preloaded recovery facts.
    const [task] = await db.select().from(issues).where(eq(issues.id, cut.issueId));
    const attention = await issueService(db).listBlockerAttention(companyId, [task!]);
    expect(attention.get(cut.issueId)).toMatchObject({ state: "covered", blockingTreeLive: true });
  }, 60_000);

  /** The lead waits on the person's task as its parent. */
  async function waitingParent(companyId: string, leadId: string) {
    const [parent] = await db.insert(issues).values({ companyId, title: "Ship the quarter", status: "blocked",
      assigneeAgentId: leadId, createdByUserId: PERSON, originKind: "manual" }).returning();
    return parent!;
  }

  async function holdOf(issueId: string) {
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    return hold!;
  }

  /** The stall sweep as the recovery pass runs it, then the lead's wakes about its waiting parent. */
  async function stallSweepWakesOf(companyId: string, leadId: string, parentId: string) {
    await wakeWaitersOfStalledIssues(db, heartbeatService(db).wakeup as unknown as BlockerStallWakeup, { companyId });
    return db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, leadId),
      eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
  }

  it("hands the hold to the board when the system refuses to continue; the person is told and the parent woken", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const cut = await cutOffRun(companyId, workerId, { parentId: parent.id });
    expect(await stallSweepWakesOf(companyId, leadId, parent.id), "nobody is woken while the system holds it").toEqual([]);

    // A person's stop is never continued automatically: the system's answer is final.
    await settleUnrecoverableExecutions(db, new Date());

    expect(await holdOf(cut.issueId)).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });
    expect(await inboxItemsAbout(companyId, cut.issueId)).toContainEqual(expect.objectContaining({
      view: "mine", kind: "blocker_attention" }));
    expect(await stallSweepWakesOf(companyId, leadId, parent.id)).toHaveLength(1);
  }, 60_000);

  it("hands the hold to the board once the system's own check, set by the back-off, cannot continue the task", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const cut = await cutOffRun(companyId, workerId, { parentId: parent.id }, "process_lost");
    // The task was already continued as often as this hour and the next one allow, so the system's next try is not yet
    // due, and will not continue it.
    await db.insert(activityLog).values(Array.from({ length: 12 }, (_, index) => ({ companyId, actorType: "system",
      actorId: "execution-recovery", action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: cut.issueId,
      details: { outcome: "queued" }, createdAt: new Date(Date.now() + (index < 6 ? -5 : 50) * 60_000) })));
    await settleUnrecoverableExecutions(db, new Date());
    const held = await holdOf(cut.issueId);
    expect(held).toMatchObject({ status: "active", ownerType: "system",
      evidence: expect.objectContaining({ freshContinuationCheck: expect.objectContaining({ kind: "backoff" }) }) });
    // The recovery window ends first. The system's own check still comes after it, so nobody is asked before that.
    const { nextCheckAt } = held.evidence.freshContinuationCheck as { nextCheckAt: number };
    expect(nextCheckAt).toBeGreaterThan(held.createdAt.getTime() + 30 * 60_000);
    const handOffAt = nextCheckAt + NATIVE_TERMINAL_HOLD_CHECK_GRACE_MS;
    expect(await executionControlSchedule(db).disposition(), "the pass is due for the check").toBe(nextCheckAt);

    await settleUnrecoverableExecutions(db, new Date(nextCheckAt - 1_000));
    expect(await holdOf(cut.issueId)).toMatchObject({ status: "active", ownerType: "system" });
    expect(await inboxItemsAbout(companyId, cut.issueId)).toEqual([]);
    expect(await stallSweepWakesOf(companyId, leadId, parent.id)).toEqual([]);

    await settleUnrecoverableExecutions(db, new Date(handOffAt));
    expect(await holdOf(cut.issueId)).toMatchObject({ status: "active", ownerType: "board", updatedAt: new Date(handOffAt) });
    expect(await db.select({ action: activityLog.action }).from(activityLog).where(and(
      eq(activityLog.entityId, cut.issueId), eq(activityLog.action, "issue.execution_recovery_handed_off"))))
      .toHaveLength(1);
    const told = await inboxItemsAbout(companyId, cut.issueId);
    expect(told).toEqual([expect.objectContaining({ view: "company", kind: "recovery_action" })]);
    expect(await stallSweepWakesOf(companyId, leadId, parent.id)).toHaveLength(1);
  }, 60_000);

  it.each([
    // Refused, a native terminal hold still goes to the board; any other hold keeps its owner.
    ["another system recovery", { cause: "native_restart_recovery_blocked" }, "system"],
    ["an escalated hold", { status: "escalated" as const }, "board"],
    ["another kind of hold", { kind: "run_recovery" }, "system"],
  ])("keeps today's bare-block card for %s", async (_label, change, ownerAfterRefusal) => {
    const { companyId, workerId } = await company();
    const cut = await cutOffRun(companyId, workerId);
    await db.update(issueRecoveryActions).set(change).where(eq(issueRecoveryActions.id, cut.hold.id));

    expect(await inboxItemsAbout(companyId, cut.issueId))
      .toContainEqual(expect.objectContaining({ view: "mine", kind: "blocker_attention" }));
    await settleUnrecoverableExecutions(db, new Date());
    expect((await holdOf(cut.issueId)).ownerType).toBe(ownerAfterRefusal);
  }, 60_000);

  it("leaves a hold that workspace recovery took over to that recovery", async () => {
    const { companyId, workerId } = await company();
    const cut = await cutOffRun(companyId, workerId);
    await db.update(issueRecoveryActions).set({ evidence: { ...cut.hold.evidence, systemRecovery: { state: "running" } } })
      .where(eq(issueRecoveryActions.id, cut.hold.id));

    await settleUnrecoverableExecutions(db, new Date(cut.hold.createdAt.getTime() + 31 * 60_000));

    expect(await holdOf(cut.issueId)).toMatchObject({ status: "active", ownerType: "system" });
    expect(await inboxItemsAbout(companyId, cut.issueId), "its bare block shows as today")
      .toContainEqual(expect.objectContaining({ view: "mine", kind: "blocker_attention" }));
  }, 60_000);

  /** The run's result as the coordinator store accepts it, with the finalization moved to `phase`. */
  async function commitResult(companyId: string, issueId: string, runId: string, phase: string,
    resultJson: Record<string, unknown> = { summary: "Done for now" }) {
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(), createdByActorType: "system",
      createdByActorId: "test" }).returning({ id: completionContracts.id });
    await db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(eq(heartbeatRuns.id, runId));
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: contract!.id,
      serverFingerprint: "native-hold-test", schemaStatus: "accepted", resultJson,
      canonicalSha256: randomUUID().replace(/-/g, "") }).returning({ id: nativeRunResults.id });
    await db.update(nativeRunFinalizations).set({ phase, resultId: result!.id })
      .where(eq(nativeRunFinalizations.runId, runId));
  }

  /** A running native run on the person's task, not yet stopped. */
  async function runningRun(companyId: string, workerId: string) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the quarterly summary", status: "in_progress",
      assigneeAgentId: workerId, createdByUserId: PERSON, originKind: "manual" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "assignment",
      triggerDetail: "system", status: "running", runtimeMode: "native", nativeIssueId: issueId, driverKind: "codex",
      startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId, executionLockedAt: new Date() })
      .where(eq(issues.id, issueId));
    return { issueId, runId };
  }

  const stop = (runId: string) => heartbeatService(db).cancelRun(runId, "The controller stopped",
    { errorCode: "cancelled", suppressImmediateRecovery: true });

  async function openHolds(issueId: string) {
    return db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.sourceIssueId, issueId), inArray(issueRecoveryActions.status, ["active", "escalated"])));
  }

  it("holds nothing when the stopped run's result and status decision were already committed", async () => {
    const { companyId, workerId } = await company();
    const run = await runningRun(companyId, workerId);
    await commitResult(companyId, run.issueId, run.runId, "committed");

    await stop(run.runId);
    await settleUnrecoverableExecutions(db, new Date());

    expect(await openHolds(run.issueId)).toEqual([]);
    const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, run.issueId));
    expect(task?.status, "the committed decision keeps the task where it was").toBe("in_progress");
    expect(await inboxItemsAbout(companyId, run.issueId)).toEqual([]);
  }, 60_000);

  it("keeps the board hold through settlement when the committed terminal only records a cancellation", async () => {
    const { companyId, workerId } = await company();
    const run = await runningRun(companyId, workerId);
    await commitResult(companyId, run.issueId, run.runId, "committed", {
      terminal: { runTerminalState: "cancelled", turnTerminalState: "cancelled" },
    });
    await stop(run.runId);
    expect.soft(await holdOf(run.issueId)).toMatchObject({ status: "active", ownerType: "board" });
    await settleUnrecoverableExecutions(db, new Date());
    expect(await holdOf(run.issueId)).toMatchObject({ status: "active", ownerType: "board" });
    const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, run.issueId));
    expect(task?.status).toBe("blocked");
  }, 60_000);

  it("settles the hold and releases the task once the stopped run's result is committed after it", async () => {
    const { companyId, workerId } = await company();
    const run = await runningRun(companyId, workerId);
    await commitResult(companyId, run.issueId, run.runId, "workspace_finalizing");
    await stop(run.runId);
    expect(await openHolds(run.issueId), "the result was not final yet").toHaveLength(1);

    await settleUnrecoverableExecutions(db, new Date());
    expect(await openHolds(run.issueId), "the finalizer still decides").toHaveLength(1);

    // The finalizer then commits the result's status decision, and lets go of the run once its effects are delivered.
    await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: "native-finalizer:delivering" })
      .where(eq(nativeRunFinalizations.runId, run.runId));
    await settleUnrecoverableExecutions(db, new Date());
    expect(await openHolds(run.issueId), "the finalizer still delivers its effects").toHaveLength(1);
    await db.update(nativeRunFinalizations).set({ leaseOwner: null }).where(eq(nativeRunFinalizations.runId, run.runId));
    await settleUnrecoverableExecutions(db, new Date());

    expect(await openHolds(run.issueId)).toEqual([]);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, run.issueId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "false_positive" });
    expect(await db.select({ action: activityLog.action }).from(activityLog).where(and(eq(activityLog.entityId, run.issueId),
      sql`${activityLog.details}->>'reason' = 'native_result_committed'`)).orderBy(activityLog.action))
      .toEqual([{ action: "issue.execution_recovery_settled" }, { action: "issue.updated" }]);
    const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, run.issueId));
    expect(task?.status).toBe("todo");
    expect(await inboxItemsAbout(companyId, run.issueId)).toEqual([]);
  }, 60_000);

  it("settles the hold but keeps a block that the run's own decision gave a person", async () => {
    const { companyId, workerId } = await company();
    const run = await runningRun(companyId, workerId);
    await commitResult(companyId, run.issueId, run.runId, "workspace_finalizing");
    // The run's failed continuation was its last one: its decision hands the task to a person.
    await db.update(issues).set({ status: "blocked", unblockDescriptor: { owner: "board", action: "Retry the task" } })
      .where(eq(issues.id, run.issueId));
    await stop(run.runId);
    await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, run.runId));

    await settleUnrecoverableExecutions(db, new Date());

    expect(await openHolds(run.issueId)).toEqual([]);
    const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, run.issueId));
    expect(task?.status).toBe("blocked");
  }, 60_000);

  it("wakes the waiting parent at the age hand-off with no sweep of its own, as on a quiet server", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const cut = await cutOffRun(companyId, workerId, { parentId: parent.id }, "process_lost");
    await db.insert(activityLog).values(Array.from({ length: 12 }, (_, index) => ({ companyId, actorType: "system",
      actorId: "execution-recovery", action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: cut.issueId,
      details: { outcome: "queued" }, createdAt: new Date(Date.now() + (index < 6 ? -5 : 50) * 60_000) })));
    await settleUnrecoverableExecutions(db, new Date());
    const held = await holdOf(cut.issueId);
    expect(held).toMatchObject({ status: "active", ownerType: "system" });

    // The server's own recovery work, driven only by work signals: its backstop never comes in this test.
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: () => undefined });
    const recovery = heartbeatService(db).registerIssueStateRecoveryWork(coordinator, () => true,
      { backstopMs: 24 * 3_600_000, fullBackstopMs: 24 * 3_600_000 });
    try {
      await recovery.ready;
      const parentWakes = () => db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, leadId),
        eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
      expect(await parentWakes(), "nobody is woken while the system holds the task").toEqual([]);

      const { nextCheckAt } = held.evidence.freshContinuationCheck as { nextCheckAt: number };
      await settleUnrecoverableExecutions(db, new Date(nextCheckAt + NATIVE_TERMINAL_HOLD_CHECK_GRACE_MS));

      expect(await holdOf(cut.issueId)).toMatchObject({ status: "active", ownerType: "board" });
      await vi.waitFor(async () => expect(await parentWakes()).toHaveLength(1), { timeout: 15_000, interval: 100 });
    } finally {
      await recovery.stop();
      await coordinator.stop();
    }
  }, 60_000);
});
