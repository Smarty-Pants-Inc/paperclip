import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";

// A person's message whose queued run reaches the dispatch gate while the previous run's cleanup still owns the
// task (its environment lease is pending cleanup): the gate's blocker is execution_owner_active, with no recovery
// hold. Real PostgreSQL, the production dispatch gate, deferred-receipt resumer and stranded-work sweep.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a person's message refused at the gate while the previous run's cleanup owns the task", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("person-wake-cleanup-");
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
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    const sourceId = randomUUID(), runId = randomUUID(), wakeId = randomUUID(), commentId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Cleanup", issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "CodexCoder", role: "engineer", status: "idle",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Cleanup fixture", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: userId });
    const finishedAt = new Date(Date.now() - 60_000);
    // The previous run failed; its environment lease is still pending cleanup.
    await db.insert(heartbeatRuns).values({ id: sourceId, companyId, agentId, invocationSource: "on_demand", status: "failed",
      contextSnapshot: { issueId }, createdAt: new Date(finishedAt.getTime() - 60_000), startedAt: new Date(finishedAt.getTime() - 60_000),
      finishedAt, resultJson: { conversationContinuation: "continue_conversation_v1" } });
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: sourceId,
      status: "pending_cleanup", cleanupStatus: "failed" }).returning();
    // The person's message, admitted before the cleanup was seen: its wake and queued run.
    const sentAt = new Date(Date.now() - 20_000);
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Please also update the summary.", createdAt: sentAt });
    const context = { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId,
      wakeCommentId: commentId, wakeCommentIds: [commentId] };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "queued", requestedByActorType: "user", requestedByActorId: userId,
      requestedAt: sentAt, payload: { issueId, commentId } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", status: "queued",
      wakeupRequestId: wakeId, responsibleUserId: userId, contextSnapshot: context, createdAt: sentAt, updatedAt: sentAt });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    expect(await getExecutionBlocker(db, companyId, issueId)).toMatchObject({ cause: "execution_owner_active", recoveryActionId: null });
    return { companyId, agentId, issueId, userId, sourceId, leaseId: lease!.id, runId, wakeId, commentId };
  }

  it("keeps the message waiting behind the cleanup and runs it once the cleanup ends, without a reconciliation hold", async () => {
    const f = await seed();
    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: f.runId, companyId: f.companyId,
      now: new Date(), expectedStatus: "queued" });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId));
    expect(wake?.status, "the person's message must not be dropped").toBe("deferred_issue_execution");

    // The cleanup ends; the saved-receipt resumer and the stranded-work sweep pass.
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() })
      .where(eq(environmentLeases.id, f.leaseId));
    for (let pass = 0; pass < 2; pass++) {
      await heartbeat.resumeDeferredExecutionReceipts({});
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    }
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, f.companyId));
    expect(holds.filter(hold => hold.cause === "legacy_execution_requires_reconciliation"),
      "a run that never started is not escalated as uncertain work").toEqual([]);
    const runs = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.agentId, f.agentId))).orderBy(asc(heartbeatRuns.createdAt)))
      .filter(run => run.id !== f.sourceId && run.id !== f.runId);
    expect(runs.filter(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(f.commentId)),
      "the message runs once").toHaveLength(1);
  }, 60_000);

  it("control: a refused run with contradictory evidence of a start is not kept as never started", async () => {
    const f = await seed();
    await db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() - 5_000) }).where(eq(heartbeatRuns.id, f.runId));
    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: f.runId, companyId: f.companyId,
      now: new Date(), expectedStatus: "queued" });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId));
    expect(wake?.status).not.toBe("deferred_issue_execution");
    const { isPreDispatchExecutionWaitVerified } = await import("../services/pre-dispatch-execution-wait.js");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(await isPreDispatchExecutionWaitVerified(db, run!)).toBe(false);
  }, 60_000);

  it("control: only a wait naming the task's own previous run, with an explicit null recovery action, is verified", async () => {
    const f = await seed();
    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: f.runId, companyId: f.companyId,
      now: new Date(), expectedStatus: "queued" });
    const { isPreDispatchExecutionWaitVerified } = await import("../services/pre-dispatch-execution-wait.js");
    const [refused] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(await isPreDispatchExecutionWaitVerified(db, refused!)).toBe(true);
    const [other] = await db.insert(issues).values({ companyId: f.companyId, title: "Another task", status: "todo", priority: "medium" }).returning();
    const [foreign] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, invocationSource: "on_demand",
      status: "failed", finishedAt: new Date(), contextSnapshot: { issueId: other!.id } }).returning();
    const wait = refused!.resultJson!.executionWait as Record<string, unknown>;
    const withWait = (executionWait: Record<string, unknown>) => db.update(heartbeatRuns)
      .set({ resultJson: { ...refused!.resultJson, executionWait } }).where(eq(heartbeatRuns.id, f.runId));
    await withWait({ ...wait, ownerRunId: foreign!.id });
    expect(await isPreDispatchExecutionWaitVerified(db, refused!), "owner of another task").toBe(false);
    const { recoveryActionId: _absent, ...withoutAction } = wait;
    await withWait(withoutAction);
    expect(await isPreDispatchExecutionWaitVerified(db, refused!), "no explicit null recovery action").toBe(false);
    await withWait({ ...wait, ownerRunId: f.runId });
    expect(await isPreDispatchExecutionWaitVerified(db, refused!), "names itself").toBe(false);
    await withWait(wait);
    expect(await isPreDispatchExecutionWaitVerified(db, refused!)).toBe(true);
  }, 60_000);

  it("a system wake refused the same way keeps today's skip, and the sweep retries it instead of escalating it", async () => {
    const f = await seed();
    await db.update(agentWakeupRequests).set({ requestedByActorType: "system", requestedByActorId: null, source: "automation",
      reason: "issue_continuation_needed", payload: { issueId: f.issueId } }).where(eq(agentWakeupRequests.id, f.wakeId));
    await db.update(heartbeatRuns).set({ invocationSource: "automation", contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
      source: "automation", wakeReason: "issue_continuation_needed" } }).where(eq(heartbeatRuns.id, f.runId));
    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: f.runId, companyId: f.companyId,
      now: new Date(), expectedStatus: "queued" });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId));
    expect(wake?.status).toBe("skipped");
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() })
      .where(eq(environmentLeases.id, f.leaseId));
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, f.companyId));
    expect(holds.filter(hold => hold.cause === "legacy_execution_requires_reconciliation"),
      "a run that never started is not escalated as uncertain work").toEqual([]);
    const retries = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.retryOfRunId, f.runId)));
    expect(retries, "the sweep's bounded retry brings it back").toHaveLength(1);
  }, 60_000);
});
