import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  completionContracts,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issueRelations,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  workAssessments,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { INTERACTION_DELIVERY_DENIED } from "../services/agent-interaction-delivery.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { ensureFreshContinuation, FRESH_CONTINUATION_SCHEMA, FRESH_CONTINUATIONS_PER_HOUR, recordFreshContinuationCheck } from "../services/fresh-continuation-fallback.js";
import { arbitrateNativeStatus } from "../services/native-runtime/status-arbiter.js";
import { commitNativeStatusDecision } from "../services/native-runtime/status-decision-committer.js";
import { nextNativeTerminalHoldHandOffAt } from "../services/native-runtime/native-terminal-hold.js";
import { readmitAgentContinuations } from "../services/recovery/continuation-delivery-attempt.js";
import { wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../services/recovery/blocker-stall-wakeups.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A held task whose only open wait is a dependency blocker is the system's
 * dependency_wait, not a person's decision. Its hold stays with the system and
 * wakes nobody; once the blocker finishes the same hold continues the task.
 */
suite("a held native task waits for an open dependency blocker", () => {
  const PERSON = "dependency-wait-person";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-held-dependency-wait-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@held-dependency.example.invalid",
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
    await db.insert(companies).values({ id: companyId, name: `Dependency wait ${seq}`, issuePrefix: `DW${seq}`,
      requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values([
      { id: leadId, companyId, name: "Lead", role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: { command: "true" }, runtimeConfig: {}, permissions: {} },
      { id: workerId, companyId, name: "Worker", role: "engineer", status: "running", adapterType: "codex_local",
        adapterConfig: {}, runtimeConfig: {}, permissions: {}, reportsTo: leadId },
    ]);
    return { companyId, workerId, leadId };
  }

  async function waitingParent(companyId: string, leadId: string) {
    const [parent] = await db.insert(issues).values({ companyId, title: "Ship the dependent work", status: "blocked",
      assigneeAgentId: leadId, createdByUserId: PERSON, originKind: "manual" }).returning();
    return parent!;
  }

  async function openBlocker(companyId: string, blockedIssueId: string) {
    const [blocker] = await db.insert(issues).values({ companyId, title: "Open prerequisite", status: "in_progress",
      createdByUserId: PERSON, originKind: "manual" }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: blocker!.id, relatedIssueId: blockedIssueId, type: "blocks" });
    return blocker!;
  }

  /** The worker's native run on the task stops before it finishes and releases its hold. */
  async function cutOffRun(companyId: string, workerId: string, task: Partial<typeof issues.$inferInsert>,
    errorCode = "native_session_interrupted") {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the dependent summary", status: "in_progress",
      assigneeAgentId: workerId, createdByUserId: PERSON, originKind: "manual", ...task });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "assignment",
      triggerDetail: "system", status: "running", runtimeMode: "native", nativeIssueId: issueId, driverKind: "codex",
      startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId, executionLockedAt: new Date() })
      .where(eq(issues.id, issueId));
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode, suppressImmediateRecovery: true });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold, "Paperclip holds the task for reconciliation").toMatchObject({
      cause: "native_continuation_requires_reconciliation", status: "active",
    });
    return { issueId, runId, hold: hold! };
  }

  async function blockedTask(companyId: string, workerId: string, task: Partial<typeof issues.$inferInsert>) {
    const [created] = await db.insert(issues).values({ companyId, title: "Write the dependent summary", status: "blocked",
      assigneeAgentId: workerId, createdByUserId: PERSON, originKind: "manual", ...task }).returning();
    return created!;
  }

  async function cutOffRunOn(companyId: string, workerId: string, issueId: string,
    errorCode = "native_session_interrupted") {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "assignment",
      triggerDetail: "system", status: "running", runtimeMode: "native", nativeIssueId: issueId, driverKind: "codex",
      startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId, executionLockedAt: new Date() })
      .where(eq(issues.id, issueId));
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode, suppressImmediateRecovery: true });
    const hold = await holdOf(issueId);
    expect(hold, "Paperclip holds the task for reconciliation").toMatchObject({
      cause: "native_continuation_requires_reconciliation", status: "active",
    });
    return { issueId, runId, hold };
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

  async function stallSweepWakesOf(companyId: string, leadId: string) {
    await wakeWaitersOfStalledIssues(db, heartbeatService(db).wakeup as unknown as BlockerStallWakeup, { companyId });
    return db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, leadId),
      eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
  }

  async function holdOf(issueId: string) {
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    return hold!;
  }

  function boardActor(companyId: string, userId: string, role = "owner") {
    return { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
      memberships: [{ companyId, membershipRole: role, status: "active" }] };
  }

  async function agentActingOn(companyId: string, agentId: string, issueId: string) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment",
      triggerDetail: "system", status: "running", nativeIssueId: issueId,
      contextSnapshot: { issueId, taskId: issueId } });
    return { type: "agent", source: "agent_jwt", companyId, agentId, runId };
  }

  function issueRouteApp(companyId: string, actor: Record<string, unknown>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as any).actor = actor; next(); });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    return app;
  }

  async function waitForDependencyWakeOutcome(companyId: string, issueId: string) {
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline) {
      const [issue] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
      const hold = await holdOf(issueId);
      const wakes = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(
        eq(agentWakeupRequests.companyId, companyId));
      if (issue?.status !== "blocked" || hold.evidence.freshContinuation || wakes.length > 0) return;
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    throw new Error("the dependency wake did not settle");
  }

  /** The awaited task is done, and the server sends the wake for it. */
  async function finish(blockerId: string, issueId: string, workerId: string, by = { requestedByActorType: "system" as "system" | "user", requestedByActorId: "issue_update" }) {
    await issueService(db).update(blockerId, { status: "done" });
    await heartbeatService(db).wakeup(workerId, {
      source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved", allowRunCoalescing: false,
      payload: { issueId, resolvedBlockerIssueId: blockerId, blockerIssueIds: [blockerId], mutation: "blocker_done" }, ...by,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_blockers_resolved", source: "issue.update",
        resolvedBlockerIssueId: blockerId, blockerIssueIds: [blockerId] },
    });
  }

  /** A person moves the held task to blocked on a carrier task, the way the board route does. */
  async function personBlocksOnCarrier(companyId: string, taskId: string, carrierId: string) {
    const updated = await issueService(db).update(taskId, { status: "blocked", blockedByIssueIds: [carrierId],
      actorUserId: PERSON }) as typeof import("@paperclipai/db").issues.$inferSelect & { changes?: unknown };
    expect(updated.status).toBe("blocked");
    await db.insert(activityLog).values({ companyId, actorType: "user", actorId: PERSON, action: "issue.updated",
      entityType: "issue", entityId: taskId,
      details: { status: "blocked", blockedByIssueIds: [carrierId], changes: updated.changes ?? {} } });
    return updated;
  }

  it("keeps a task blocked before its failed run on dependency_wait, not another decision", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const blockedAt = new Date(Date.now() - 120_000);
    const task = await cutOffRun(companyId, workerId, { status: "blocked", blockedTransitionAt: blockedAt, statusVersion: 5,
      parentId: parent.id });
    const blocker = await openBlocker(companyId, task.issueId);
    expect(task.hold.evidence.nativeFailureBlock, "the release recorded no failure-block receipt on the already-blocked task").toBeUndefined();

    expect(await ensureFreshContinuation(db, { companyId, runId: task.runId, trigger: "recovery_refused" }))
      .toEqual({ kind: "dependency_wait" });

    await settleUnrecoverableExecutions(db, new Date());
    const kept = await holdOf(task.issueId);
    expect(kept).toMatchObject({ status: "active", ownerType: "system",
      evidence: { freshContinuationCheck: { kind: "dependency_wait" } } });
    expect(await inboxItemsAbout(companyId, task.issueId)).toEqual([]);
    expect(await stallSweepWakesOf(companyId, leadId), "nobody waiting on the task is woken").toEqual([]);
    expect(blocker.id).toBeDefined();
  }, 60_000);

  it("keeps a failure-owned block with an open blocker on dependency_wait, then continues once the blocker finishes", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const task = await cutOffRun(companyId, workerId, { parentId: parent.id });
    const blocker = await openBlocker(companyId, task.issueId);
    expect(task.hold.evidence.nativeFailureBlock, "the release owns the block it set").toMatchObject({ runId: task.runId });

    const direct = await ensureFreshContinuation(db, { companyId, runId: task.runId, trigger: "recovery_refused" });
    expect(direct).toEqual({ kind: "dependency_wait" });

    await settleUnrecoverableExecutions(db, new Date());
    const kept = await holdOf(task.issueId);
    expect(kept).toMatchObject({ status: "active", ownerType: "system",
      evidence: { freshContinuationCheck: { kind: "dependency_wait" } } });
    expect(await inboxItemsAbout(companyId, task.issueId)).toEqual([]);
    expect(await stallSweepWakesOf(companyId, leadId), "nobody waiting on the task is woken").toEqual([]);

    // The blocker finishes: the same system hold continues the task in a fresh run, with no person.
    await issueService(db).update(blocker.id, { status: "done" });
    const heartbeat = heartbeatService(db);
    await heartbeat.wakeup(workerId, {
      source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved", allowRunCoalescing: false,
      payload: { issueId: task.issueId, resolvedBlockerIssueId: blocker.id, blockerIssueIds: [blocker.id], mutation: "blocker_done" },
      requestedByActorType: "system", requestedByActorId: "issue_update",
      contextSnapshot: { issueId: task.issueId, taskId: task.issueId, wakeReason: "issue_blockers_resolved",
        source: "issue.update", resolvedBlockerIssueId: blocker.id, blockerIssueIds: [blocker.id] },
    });
    // Keep the worker's slot busy so the delivered continuation stays observable as a queued run.
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress",
      assigneeAgentId: workerId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId: workerId, issueId: other!.id, status: "running",
      contextSnapshot: { issueId: other!.id } });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const successors = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, task.runId));
    expect(successors).toHaveLength(1);
    expect(successors[0]!.contextSnapshot).toMatchObject({ issueId: task.issueId, previousRunId: task.runId,
      forceFreshSession: true, wakeReason: "issue_recovery_action_restored" });
    expect(await issueService(db).getDependencyReadiness(task.issueId)).toMatchObject({ isDependencyReady: true });
  }, 60_000);

  it("keeps the hold with the system for longer than the half hour after which it hands others to a person", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const task = await cutOffRun(companyId, workerId, { parentId: parent.id });
    await openBlocker(companyId, task.issueId);
    for (const minutes of [0, 31, 95]) {
      await settleUnrecoverableExecutions(db, new Date(Date.now() + minutes * 60_000));
      expect(await holdOf(task.issueId), `after ${minutes} minutes`).toMatchObject({ status: "active", ownerType: "system",
        evidence: { freshContinuationCheck: { kind: "dependency_wait" } } });
    }
    expect(await inboxItemsAbout(companyId, task.issueId)).toEqual([]);
  }, 60_000);

  it.each([["was stopped", "native_session_interrupted"], ["crashed", "native_provider_process_crashed"]])(
    "asks a person after the half hour when the awaited task is cancelled, for that wait can't end: the run %s", async (_, code) => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000), statusVersion: 5 });
    const blocker = await openBlocker(companyId, issue.id);
    await openBlocker(companyId, issue.id); // Another one is still worked on.
    await cutOffRunOn(companyId, workerId, issue.id, code);
    await settleUnrecoverableExecutions(db, new Date());
    expect(await holdOf(issue.id)).toMatchObject({ ownerType: "system", evidence: { freshContinuationCheck: { kind: "dependency_wait" } } });

    const personApp = issueRouteApp(companyId, boardActor(companyId, PERSON));
    expect((await request(personApp).patch(`/api/issues/${blocker.id}`).send({ status: "cancelled" })).status).toBe(200);
    await settleUnrecoverableExecutions(db, new Date(Date.now() + 29 * 60_000));
    expect(await holdOf(issue.id)).toMatchObject({ ownerType: "system" });
    expect(await inboxItemsAbout(companyId, issue.id)).toEqual([]);
    await settleUnrecoverableExecutions(db, new Date(Date.now() + 31 * 60_000));
    expect(await inboxItemsAbout(companyId, issue.id), "a person is asked").not.toEqual([]);
    expect(await holdOf(issue.id)).toMatchObject({ ownerType: "board" });
  }, 60_000);

  it("leaves the task of a crashed run to the system while the task it waits for is open, then continues once", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000), statusVersion: 5 });
    const carrier = await openBlocker(companyId, issue.id);
    const personApp = issueRouteApp(companyId, boardActor(companyId, PERSON));
    expect((await request(personApp).patch(`/api/issues/${issue.id}`).send({ status: "blocked", blockedByIssueIds: [carrier.id] })).status).toBe(200);

    const task = await cutOffRunOn(companyId, workerId, issue.id, "native_provider_process_crashed");
    // The second look comes after the half hour in which the server hands other held tasks to a person.
    for (const minutes of [0, 31]) await settleUnrecoverableExecutions(db, new Date(Date.now() + minutes * 60_000));
    expect(await holdOf(task.issueId)).toMatchObject({ status: "active", ownerType: "system",
      evidence: { freshContinuationCheck: { kind: "dependency_wait" } } });
    expect(await inboxItemsAbout(companyId, task.issueId)).toEqual([]);
    expect(await stallSweepWakesOf(companyId, leadId), "nobody waiting on the task is woken").toEqual([]);

    expect((await request(personApp).patch(`/api/issues/${carrier.id}`).send({ status: "done" })).status).toBe(200);
    await waitForDependencyWakeOutcome(companyId, task.issueId);
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, task.runId))).toHaveLength(1);
  }, 60_000);

  it("counts the half hour from the end of the wait when the first look after it says to try again later", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const task = await cutOffRun(companyId, workerId, { parentId: parent.id });
    const blocker = await openBlocker(companyId, task.issueId);
    // The hold is two days old, and the task waited all that time. The last look at it is most of an hour ago.
    await settleUnrecoverableExecutions(db, new Date(Date.now() - 50 * 60_000));
    await db.update(issueRecoveryActions).set({ createdAt: new Date(Date.now() - 48 * 60 * 60_000) }).where(eq(issueRecoveryActions.id, task.hold.id));
    expect((await holdOf(task.issueId)).evidence.freshContinuationCheck).toMatchObject({ kind: "dependency_wait" });
    // The task has used its continuations of this hour, so the system's own next look comes later.
    for (let index = 0; index < FRESH_CONTINUATIONS_PER_HOUR; index++) {
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: task.issueId, kind: "active_run_watchdog", status: "resolved",
        outcome: "restored", ownerType: "system", cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`, nextAction: "continued",
        evidence: { runId: randomUUID(), continuationDelivery: "delivered", freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA,
          sourceRunId: randomUUID(), recordedAt: new Date(Date.now() - 5 * 60_000).toISOString() } } });
    }
    const hold = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, task.hold.id)))[0]!;
    const before = Date.now();
    await finish(blocker.id, task.issueId, workerId);
    await settleUnrecoverableExecutions(db, new Date());
    expect((await hold()).evidence.freshContinuationCheck).toMatchObject({ kind: "backoff" });
    const ended = Date.now();
    for (const minutes of [1, 29]) {
      await settleUnrecoverableExecutions(db, new Date(ended + minutes * 60_000));
      expect(await hold(), `${minutes} minutes after the wait`).toMatchObject({ status: "active", ownerType: "system" });
    }
    expect(await nextNativeTerminalHoldHandOffAt(db)).toBeGreaterThanOrEqual(before + 30 * 60_000);
    // The system's own next look is booked, and it comes before a person is asked (#3486). The bound is over by then.
    const booked = (await hold()).evidence.freshContinuationCheck as { nextCheckAt: number };
    expect(booked.nextCheckAt).toBeGreaterThan(ended + 31 * 60_000);
    expect(await nextNativeTerminalHoldHandOffAt(db)).toBeGreaterThan(booked.nextCheckAt);
    await settleUnrecoverableExecutions(db, new Date(ended + 31 * 60_000));
    expect(await hold(), "it still looks by itself first").toMatchObject({ ownerType: "system" });
  }, 60_000);

  it.each([
    ["the system", { requestedByActorType: "system", requestedByActorId: "issue_update" }], ["a person", { requestedByActorType: "user", requestedByActorId: PERSON }],
  ] as const)("starts the run for the awaited task's end also when the refused run brought no message: ended by %s", async (_, by) => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000), statusVersion: 5 });
    const blocker = await openBlocker(companyId, issue.id);
    const task = await cutOffRunOn(companyId, workerId, issue.id, INTERACTION_DELIVERY_DENIED);
    await settleUnrecoverableExecutions(db, new Date());
    expect(await holdOf(issue.id)).toMatchObject({ status: "active", ownerType: "system", evidence: { freshContinuationCheck: { kind: "dependency_wait" } } });
    const heartbeat = heartbeatService(db), wake = () => heartbeat.wakeup(workerId, { source: "automation", triggerDetail: "system", reason: "issue_assignment_recovery",
      requestedByActorType: "system", requestedByActorId: "recovery", payload: { issueId: issue.id }, contextSnapshot: { issueId: issue.id, taskId: issue.id } });
    expect(await wake(), "the refused delivery isn't tried again by itself").toBeNull();

    await finish(blocker.id, issue.id, workerId, by);
    await settleUnrecoverableExecutions(db, new Date());
    const successors = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, task.runId));
    closeProcessRunAdmission(); // The run is made and stays in the queue: what it would do doesn't matter here.
    try { for (let look = 0; look < 2; look++) await deliverReconciledExecutions(db, heartbeat.wakeup); }
    finally { resetProcessRunAdmissionForTests(); }
    expect(await successors()).toMatchObject([{ status: "queued", contextSnapshot: { issueId: issue.id, wakeReason: "issue_recovery_action_restored" } }]);

    // A later run is refused as well: the same record doesn't start one more.
    const [second] = await successors();
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, second!.id));
    await db.insert(heartbeatRuns).values({ companyId, agentId: workerId, nativeIssueId: issue.id, invocationSource: "assignment", triggerDetail: "system", status: "cancelled",
      errorCode: INTERACTION_DELIVERY_DENIED, finishedAt: new Date(), createdAt: new Date(Date.now() + 60_000), contextSnapshot: { issueId: issue.id, taskId: issue.id } });
    const { recoveryActionId } = second!.contextSnapshot as { recoveryActionId: string };
    expect(await heartbeat.wakeup(workerId, { source: "automation", triggerDetail: "system", reason: "issue_recovery_action_restored", requestedByActorType: "system",
      requestedByActorId: "execution-recovery", payload: { issueId: issue.id, recoveryActionId }, contextSnapshot: { issueId: issue.id, taskId: issue.id, recoveryActionId } })).toBeNull();
  }, 60_000);

  it.each([
    ["Pi crashed", "native_provider_process_crashed", true], ["the delivery was refused", INTERACTION_DELIVERY_DENIED, true],
    ["the run was cut off", "native_session_interrupted", true], ["the run was cut off, and nobody decides anything", "native_session_interrupted", false],
    ["Pi crashed, and nobody decides anything", "native_provider_process_crashed", false],
  ] as const)("a person's Blocked counts that is set while the paused agent can't start yet: %s", async (_, code, blocks) => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000), statusVersion: 5 });
    const blocker = await openBlocker(companyId, issue.id);
    const task = await cutOffRunOn(companyId, workerId, issue.id, code);
    await settleUnrecoverableExecutions(db, new Date());
    await finish(blocker.id, issue.id, workerId, { requestedByActorType: "user", requestedByActorId: PERSON });
    await db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, workerId));
    const heartbeat = heartbeatService(db);
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const record = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, task.hold.id)))[0]!;
    expect((await record()).evidence).toMatchObject({ continuationDelivery: "pending",
      freshContinuation: code === "native_session_interrupted" ? { delivery: "recorded" } : { awaitedTasksDone: true } });
    if (blocks) {
      // Written the way the route does it. The wake that the route sends when the awaited tasks are all done comes below.
      const unblockDescriptor = { owner: { userId: PERSON }, action: "Wait for my answer." };
      await issueService(db).update(issue.id, { status: "blocked", unblockDescriptor, actorUserId: PERSON });
      await db.insert(activityLog).values({ companyId, actorType: "user", actorId: PERSON, action: "issue.updated", entityType: "issue", entityId: issue.id,
        details: { status: "blocked", unblockDescriptor, _previous: { status: "todo" } } });
    }

    await db.update(agents).set({ status: "idle", pauseReason: null, pausedAt: null }).where(eq(agents.id, workerId));
    await db.transaction(tx => readmitAgentContinuations(tx as unknown as typeof db, { companyId, agentId: workerId }));
    closeProcessRunAdmission();
    try {
      if (blocks) {
        const context = { issueId: issue.id, resolvedBlockerIssueId: blocker.id, blockerIssueIds: [blocker.id] };
        expect(await heartbeat.wakeup(workerId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
          requestedByActorType: "user", requestedByActorId: PERSON, payload: { ...context, mutation: "blocked_dependency_restored" },
          contextSnapshot: { ...context, taskId: issue.id, wakeReason: "issue_blockers_resolved", source: "issue.blockers_restored" } }), "the Blocked itself").toBeNull();
      }
      for (const minutes of [0, 65]) {
        await settleUnrecoverableExecutions(db, new Date(Date.now() + minutes * 60_000));
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        if (blocks) await heartbeat.reconcileResolvedDependencyWakes();
      }
    } finally { resetProcessRunAdmissionForTests(); }
    if (blocks) expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, workerId))).map(run => run.id)).toEqual([task.runId]);
    const started = await db.select({ status: heartbeatRuns.status, at: heartbeatRuns.createdAt, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, task.runId));
    if (blocks) expect(started).toEqual([]);
    else expect(started).toHaveLength(1);
    const [after] = await db.select().from(issues).where(eq(issues.id, issue.id));
    if (blocks) {
      expect(after!.status).toBe("blocked");
      expect((await record()).evidence).toMatchObject({ continuationDelivery: "invalidated", continuationInvalidatedReason: "task_changed" });
    }
  }, 60_000);

  it("releases a held task whose person-declared dependency block is done and has no person unblock owner", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const task = await cutOffRun(companyId, workerId, { parentId: parent.id });
    const carrier = await openBlocker(companyId, task.issueId);
    const blocked = await personBlocksOnCarrier(companyId, task.issueId, carrier.id);
    expect(blocked.unblockDescriptor, "the person declared only the carrier dependency").toBeNull();

    // The open carrier is the wait, not another decision, even though the person set the block.
    expect(await ensureFreshContinuation(db, { companyId, runId: task.runId, trigger: "recovery_refused" }))
      .toEqual({ kind: "dependency_wait" });

    await issueService(db).update(carrier.id, { status: "done" });
    expect(await issueService(db).getDependencyReadiness(task.issueId)).toMatchObject({ isDependencyReady: true });

    // Every blocker is done and no person is the unblock owner: the held task continues.
    expect(await ensureFreshContinuation(db, { companyId, runId: task.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
    const [released] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, task.issueId));
    expect(released?.status).toBe("todo");
  }, 60_000);

  it("keeps a person's re-block of the held task after its dependency is done", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const task = await cutOffRun(companyId, workerId, { parentId: parent.id });
    const carrier = await openBlocker(companyId, task.issueId);
    const blocked = await personBlocksOnCarrier(companyId, task.issueId, carrier.id);
    await issueService(db).update(carrier.id, { status: "done" });

    // A new status version asserting Blocked again is the person's decision, not the old dependency wait.
    const reblocked = await issueService(db).update(task.issueId, { status: "blocked", actorUserId: PERSON });
    expect(reblocked?.statusVersion).toBeGreaterThan(blocked.statusVersion);
    expect(await ensureFreshContinuation(db, { companyId, runId: task.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "blocked_by_another_decision" });
    const [kept] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, task.issueId));
    expect(kept?.status).toBe("blocked");
  }, 60_000);

  it("stays with the person who entered another action on the held task, when the task it waited for is done", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000),
      statusVersion: 5 });
    const carrier = await openBlocker(companyId, issue.id);
    const task = await cutOffRunOn(companyId, workerId, issue.id);
    const personApp = issueRouteApp(companyId, boardActor(companyId, PERSON));
    const entered = await request(personApp).patch(`/api/issues/${issue.id}`)
      .send({ unblockDescriptor: { owner: { userId: PERSON }, action: "Wait for the bank." } });
    expect(entered.status, JSON.stringify(entered.body)).toBe(200);
    expect((await request(personApp).patch(`/api/issues/${carrier.id}`).send({ status: "done" })).status).toBe(200);

    expect(await ensureFreshContinuation(db, { companyId, runId: task.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "blocked_by_another_decision" });
    const [kept] = await db.select({ status: issues.status, unblockDescriptor: issues.unblockDescriptor }).from(issues).where(eq(issues.id, issue.id));
    expect(kept).toMatchObject({ status: "blocked", unblockDescriptor: { action: "Wait for the bank." } });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, task.runId))).toEqual([]);
  }, 60_000);

  it.each([["was cut off", "native_session_interrupted"], ["crashed", "native_provider_process_crashed"]])(
    "stays with the person whose action already stood on the task when its run %s", async (_, code) => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000), statusVersion: 5 });
    const carrier = await openBlocker(companyId, issue.id);
    const entered = await request(issueRouteApp(companyId, boardActor(companyId, PERSON))).patch(`/api/issues/${issue.id}`)
      .send({ unblockDescriptor: { owner: { userId: PERSON }, action: "Wait for the bank." } });
    expect(entered.status, JSON.stringify(entered.body)).toBe(200);
    const task = await cutOffRunOn(companyId, workerId, issue.id, code);
    await settleUnrecoverableExecutions(db, new Date());

    await finish(carrier.id, issue.id, workerId, { requestedByActorType: "user", requestedByActorId: PERSON });
    const heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
    try {
      for (const minutes of [0, 65]) {
        await settleUnrecoverableExecutions(db, new Date(Date.now() + minutes * 60_000));
        await deliverReconciledExecutions(db, heartbeat.wakeup);
      }
    } finally { resetProcessRunAdmissionForTests(); }
    const [kept] = await db.select({ status: issues.status, unblockDescriptor: issues.unblockDescriptor }).from(issues).where(eq(issues.id, issue.id));
    expect(kept).toMatchObject({ status: "blocked", unblockDescriptor: { action: "Wait for the bank." } });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, task.runId))).toEqual([]);
  }, 60_000);

  it("continues at once when a person finishes the carrier of a held task", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000),
      statusVersion: 5 });
    const carrier = await openBlocker(companyId, issue.id);

    const leadApp = issueRouteApp(companyId, await agentActingOn(companyId, leadId, parent.id));
    const blocked = await request(leadApp).patch(`/api/issues/${issue.id}`)
      .send({ status: "blocked", blockedByIssueIds: [carrier.id] });
    expect(blocked.status, JSON.stringify(blocked.body)).toBe(200);
    expect(blocked.body.status).toBe("blocked");

    const task = await cutOffRunOn(companyId, workerId, issue.id);
    expect(task.hold.evidence.nativeFailureBlock).toBeUndefined();
    await settleUnrecoverableExecutions(db, new Date());
    expect(await holdOf(task.issueId)).toMatchObject({ status: "active", ownerType: "system",
      evidence: { freshContinuationCheck: { kind: "dependency_wait" } } });

    const personApp = issueRouteApp(companyId, boardActor(companyId, PERSON));
    const finished = await request(personApp).patch(`/api/issues/${carrier.id}`).send({ status: "done" });
    expect(finished.status, JSON.stringify(finished.body)).toBe(200);
    expect(finished.body.status).toBe("done");
    await waitForDependencyWakeOutcome(companyId, task.issueId);

    const [after] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, task.issueId));
    expect(after?.status, "the held task continues as soon as the person finishes its carrier").toBe("todo");
    expect((await holdOf(task.issueId)).evidence.freshContinuation).toMatchObject({ sourceRunId: task.runId });

    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const successors = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, task.runId));
    expect(successors).toHaveLength(1);
    expect(successors[0]!.contextSnapshot).toMatchObject({ issueId: task.issueId, previousRunId: task.runId });
  }, 60_000);

  it("keeps the held task blocked while a second open blocker remains, then continues when the person finishes it", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000),
      statusVersion: 5 });
    const first = await openBlocker(companyId, issue.id);
    const second = await openBlocker(companyId, issue.id);

    const leadApp = issueRouteApp(companyId, await agentActingOn(companyId, leadId, parent.id));
    const blocked = await request(leadApp).patch(`/api/issues/${issue.id}`)
      .send({ status: "blocked", blockedByIssueIds: [first.id, second.id] });
    expect(blocked.status, JSON.stringify(blocked.body)).toBe(200);
    expect(blocked.body.status).toBe("blocked");

    const task = await cutOffRunOn(companyId, workerId, issue.id);
    await settleUnrecoverableExecutions(db, new Date());
    const personApp = issueRouteApp(companyId, boardActor(companyId, PERSON));
    expect((await request(personApp).patch(`/api/issues/${first.id}`).send({ status: "done" })).status).toBe(200);

    const [stillHeld] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, task.issueId));
    expect(stillHeld?.status).toBe("blocked");
    expect((await holdOf(task.issueId)).evidence.freshContinuation).toBeUndefined();

    expect((await request(personApp).patch(`/api/issues/${second.id}`).send({ status: "done" })).status).toBe(200);
    await waitForDependencyWakeOutcome(companyId, task.issueId);
    const [released] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, task.issueId));
    expect(released?.status, "the held task continues when the person finishes the last open blocker").toBe("todo");
  }, 60_000);

  it("continues under the held task's own responsible person when a person without write access finishes the carrier", async () => {
    const finisher = `dependency-wait-finisher-${randomUUID()}`;
    await db.insert(authUsers).values({ id: finisher, name: "Finisher", email: "finisher@held-dependency.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    const { companyId, workerId, leadId } = await company();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: finisher,
      status: "active", membershipRole: "member" });
    const parent = await waitingParent(companyId, leadId);
    const issue = await blockedTask(companyId, workerId, { parentId: parent.id, blockedTransitionAt: new Date(Date.now() - 120_000),
      statusVersion: 5, visibility: "private", responsibleUserId: PERSON });
    const carrier = await openBlocker(companyId, issue.id);

    const ownerApp = issueRouteApp(companyId, boardActor(companyId, PERSON));
    const blocked = await request(ownerApp).patch(`/api/issues/${issue.id}`)
      .send({ status: "blocked", blockedByIssueIds: [carrier.id] });
    expect(blocked.status, JSON.stringify(blocked.body)).toBe(200);
    expect(blocked.body.status).toBe("blocked");

    const task = await cutOffRunOn(companyId, workerId, issue.id);
    expect(task.hold.evidence.nativeFailureBlock).toBeUndefined();
    await settleUnrecoverableExecutions(db, new Date());
    const finisherApp = issueRouteApp(companyId, boardActor(companyId, finisher, "member"));
    expect((await request(finisherApp).patch(`/api/issues/${task.issueId}`).send({ status: "blocked" })).status).toBe(404);

    const finished = await request(finisherApp).patch(`/api/issues/${carrier.id}`).send({ status: "done" });
    expect(finished.status, JSON.stringify(finished.body)).toBe(200);
    await waitForDependencyWakeOutcome(companyId, task.issueId);

    const [after] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, task.issueId));
    expect(after?.status).toBe("todo");
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const successors = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, task.runId));
    expect(successors).toHaveLength(1);
    expect(successors[0]!.responsibleUserId).toBe(PERSON);
    expect(successors[0]!.responsibleUserId).not.toBe(finisher);
  }, 60_000);

  it("keeps the no-blocker person-owned control on the board and wakes its waiter once", async () => {
    const { companyId, workerId, leadId } = await company();
    const parent = await waitingParent(companyId, leadId);
    const task = await cutOffRun(companyId, workerId, { parentId: parent.id }, "cancelled");

    expect(await ensureFreshContinuation(db, { companyId, runId: task.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "person_owned" });

    await settleUnrecoverableExecutions(db, new Date());
    expect(await holdOf(task.issueId)).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });
    expect(await inboxItemsAbout(companyId, task.issueId)).toContainEqual(expect.objectContaining({
      view: "mine", kind: "blocker_attention" }));
    expect(await stallSweepWakesOf(companyId, leadId)).toHaveLength(1);
  }, 60_000);

  /** The agent's own native run on the task has succeeded, and the server puts the task where the run's result says. */
  async function nativeRunDecides(companyId: string, issueId: string, agentId: string, disposition: "blocked" | "done") {
    const done = disposition === "done", summary = done ? "All twelve checks passed." : "Waiting for the prerequisite.";
    const [task] = await db.select({ statusVersion: issues.statusVersion }).from(issues).where(eq(issues.id, issueId));
    const runId = randomUUID(), contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, issueId, runtimeMode: "native", status: "succeeded",
      completionContractId: contractId, startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId, serverFingerprint: resultId,
      schemaStatus: "accepted", resultJson: { result: { summary } }, canonicalSha256: resultId });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId, triggerKind: "turn_finished",
      triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: task!.statusVersion, policyVersion: "test",
      assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "assessing", resultId, assessmentId });
    const decision = arbitrateNativeStatus({ agentId, priorIssueStatus: "in_progress", terminalState: "succeeded", workspaceFinalizeStatus: "succeeded",
      hasUnresolvedIssueBlockers: !done, assessment: { objectiveClaimSatisfied: done, objectiveSatisfied: done, allCriteriaSatisfied: done,
        verificationPassed: done, hasFailedVerification: false, hasBlockingRemainingWork: !done, reportedDisposition: disposition, summary,
        contractRevisionMatches: true, criterionAssessments: [], verificationAssessments: [], verificationCaveats: [], acceptedEvidenceRefs: [],
        missingRequirements: [], rejectedEvidence: [], unverifiableEvidence: [], blocker: null, continuation: null, attentionRequests: [],
        ignoredAttentionRequests: [] } });
    await commitNativeStatusDecision({ db, companyId, issueId, runId, assessmentId, priorStatus: "in_progress",
      priorStatusVersion: task!.statusVersion, priorDecisionId: null, decision });
  }

  // Both tasks are the agents' own work: the waiting one's run blocked it, a notice about the stalled other one started the run that
  // failed, and the other one's run finishes that. Such an end saves its wake with the decision, and the server tries it until it is settled.
  it.each(["before the held run's continuation starts", "while the continuation works", "after the continuation has ended",
    "for the first time after the continuation has started"])(
    "starts one run when an agent's own run finishes the awaited task, and its wake is tried %s", async tried => {
    const { companyId, workerId, leadId } = await company();
    const [issue] = await db.insert(issues).values({ companyId, title: "Write the dependent summary", status: "in_progress",
      assigneeAgentId: workerId, createdByUserId: PERSON, originKind: "manual" }).returning();
    const [carrier] = await db.insert(issues).values({ companyId, title: "Open prerequisite", status: "in_progress",
      assigneeAgentId: leadId, createdByUserId: PERSON, originKind: "manual" }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: carrier!.id, relatedIssueId: issue!.id, type: "blocks" });
    await nativeRunDecides(companyId, issue!.id, workerId, "blocked");
    const statusOf = async (id: string) => (await db.select({ status: issues.status }).from(issues).where(eq(issues.id, id)))[0]!.status;
    expect(await statusOf(issue!.id)).toBe("blocked");
    const task = await cutOffRunOn(companyId, workerId, issue!.id);
    await settleUnrecoverableExecutions(db, new Date());
    expect((await holdOf(task.issueId)).evidence).toMatchObject({ freshContinuationCheck: { kind: "dependency_wait" } });

    const heartbeat = heartbeatService(db);
    const wake = () => heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    const later = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, workerId))))
      .filter(run => (run.contextSnapshot as { issueId?: string }).issueId === task.issueId && run.createdAt > task.hold.createdAt);
    // Nothing is taken from the queue: the continuation starts, works and ends when the case says so.
    closeProcessRunAdmission();
    try {
      await nativeRunDecides(companyId, carrier!.id, leadId, "done");
      expect(await statusOf(carrier!.id)).toBe("done");
      if (!tried.startsWith("for the first time")) await wake();
      // Without the wake's first try the server finds out at its next hourly look.
      await settleUnrecoverableExecutions(db, new Date(Date.now() + (tried.startsWith("for the first time") ? 65 * 60_000 : 0)));
      expect(await statusOf(task.issueId), "the end of the awaited task sets it free").toBe("todo");
      if (tried.startsWith("before")) await wake();
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      const [continuation] = await later();
      expect(continuation, "the held run goes on").toMatchObject({ status: "queued" });
      if (!tried.startsWith("before")) {
        await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, continuation!.id));
        await db.update(issues).set({ status: "in_progress", executionRunId: continuation!.id, checkoutRunId: continuation!.id }).where(eq(issues.id, task.issueId));
      }
      if (tried.startsWith("while")) await wake();
      if (!tried.startsWith("before")) {
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, continuation!.id));
        await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, task.issueId));
      }
      for (let look = 0; look < 2; look++) {
        await wake();
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        await settleUnrecoverableExecutions(db, new Date());
        await deliverReconciledExecutions(db, heartbeat.wakeup);
      }
      expect((await later()).map(run => run.id), "one start").toEqual([continuation!.id]);
      const waiting = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.agentId, workerId)))).filter(row => ["claimed", "deferred_issue_execution"].includes(row.status) || row.status === "queued" && !row.runId);
      expect(waiting, "no wake is left").toEqual([]);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);
});
