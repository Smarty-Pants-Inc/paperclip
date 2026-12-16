import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork-only. A Retry pressed under a Pause is accepted and parked (Paperclip's contract). When a pause
// then cancels that runless receipt, Paperclip's cancel mechanics stay, but the person must be told and
// the record must say cancelled, never "deferred". Real server routes, real services, real PostgreSQL.
// Also here: the default Resume (Wake agents on) starts the parked Retry once instead of retiring it as
// superseded, and a parent's hold reason stays out of the child's Retry answer and the task.
const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;
const NOTICE = "Retry cancelled by the pause; press Retry after Resume.";


suite("a Retry parked under a pause: what the person sees", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const userId = "pause-cancel-user";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("held-retry-pause-cancel-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  const app = () => {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId }; next(); });
    server.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    server.use("/api", issueTreeControlRoutes(db));
    server.use(errorHandler);
    return server;
  };

  async function company() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pause cancel", issuePrefix: `PC${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Worker", adapterType: "process", status: "idle",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('x')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
    return { companyId, agent: agent! };
  }
  async function task(c: Awaited<ReturnType<typeof company>>, input: { parentId?: string; run?: "failed" | "running" } = {}) {
    const [issue] = await db.insert(issues).values({ companyId: c.companyId, title: "Task", status: input.run ? "in_progress" : "todo",
      assigneeAgentId: input.run ? c.agent.id : null, parentId: input.parentId ?? null }).returning();
    if (!input.run) return { issue: issue! };
    const [run] = await db.insert(heartbeatRuns).values({ companyId: c.companyId, agentId: c.agent.id, issueId: issue!.id,
      status: input.run, startedAt: new Date(), finishedAt: input.run === "failed" ? new Date() : null, responsibleUserId: userId,
      errorCode: input.run === "failed" ? "process_failed" : null, contextSnapshot: { issueId: issue!.id },
      resultJson: input.run === "failed" ? { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } : null }).returning();
    return { issue: issue!, run: run! };
  }
  const retryReceipt = async (issueId: string, runId: string) => {
    const res = await request(app()).post(`/api/issues/${issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: runId });
    expect(res.status, JSON.stringify(res.body)).toBe(202);
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, res.body.requestId));
    return receipt!;
  };
  const wake = async (id: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
  const notices = async (companyId: string, issueId: string) => (await db.select({ body: issueComments.body, authorType: issueComments.authorType })
    .from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId)))).filter(row => row.body.includes(NOTICE));
  const diagnosis = async (issueId: string) =>
    (await request(app()).get(`/api/issues/${issueId}/diagnostics/wakes`).expect(200)).body as { diagnosis: string };
  const wakesOf = async (issueId: string) => (await db.select({ id: agentWakeupRequests.id, reason: agentWakeupRequests.reason, status: agentWakeupRequests.status })
    .from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  const pauseRecords = async (companyId: string, wakeId: string) => (await db.select({ action: activityLog.action }).from(activityLog)
    .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, wakeId)))).map(row => row.action);

  it("tells the person when the failed run's own queue drain cancels the parked Retry", async () => {
    const c = await company(), tree = issueTreeControlService(db);
    // The failure is recorded (the run reads failed), but the run has not released its task yet.
    const { issue, run } = await task(c, { run: "failed" });
    await db.update(issues).set({ executionRunId: run!.id, executionLockedAt: new Date() }).where(eq(issues.id, issue.id));
    const actor = { actorType: "user" as const, actorId: userId, userId };
    await tree.createHold(c.companyId, issue.id, { mode: "pause", reason: "Hold", actor });
    const receipt = await retryReceipt(issue.id, run!.id);
    expect(receipt).toMatchObject({ reason: "task_retry", status: "deferred_issue_execution", runId: null });
    // The failed run releases its task: its own queue drain reads the parked Retry under the active pause.
    const releaseIssueExecution = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => userId,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    });
    await releaseIssueExecution({ companyId: c.companyId, runId: run!.id, now: new Date(), suppressImmediateRecovery: true });
    expect(await wake(receipt.id)).toMatchObject({ status: "cancelled", error: "Deferred wake suppressed by active subtree pause hold" });
    expect(await notices(c.companyId, issue.id)).toEqual([expect.objectContaining({ authorType: "system" })]);
    expect((await diagnosis(issue.id)).diagnosis).not.toMatch(/deferred/i);
    // The record says cancelled, never deferred.
    expect(await pauseRecords(c.companyId, receipt.id)).toEqual(["issue.tree_hold_wakeup_cancelled"]);
    // The notice is visibility only: it starts no wake.
    expect(await wakesOf(issue.id)).toEqual([expect.objectContaining({ id: receipt.id, status: "cancelled" })]);
  }, 90_000);

  it("tells the person when a Pause on the parent cancels the child's parked Retry", async () => {
    const c = await company(), tree = issueTreeControlService(db);
    const { issue: parent } = await task(c);
    const { issue: child, run } = await task(c, { parentId: parent.id, run: "failed" });
    const actor = { actorType: "user" as const, actorId: userId, userId };
    const childHold = await tree.createHold(c.companyId, child.id, { mode: "pause", reason: "Hold the child", actor });
    const receipt = await retryReceipt(child.id, run!.id);
    expect(receipt).toMatchObject({ reason: "task_retry", status: "deferred_issue_execution", runId: null });
    // Another parked wake of the task, which is not a Retry: it keeps the record it always had.
    const [other] = await db.insert(agentWakeupRequests).values({ companyId: c.companyId, agentId: c.agent.id, source: "automation",
      reason: "issue_blockers_resolved", status: "deferred_issue_execution", payload: { issueId: child.id } }).returning();
    // A second Pause, on the parent: its sweep cancels every unclaimed wake in the tree.
    const parentHold = await request(app()).post(`/api/issues/${parent.id}/tree-holds`).send({ mode: "pause", reason: "Hold the parent" }).expect(201);
    expect(await wake(receipt.id)).toMatchObject({ status: "cancelled", error: "Cancelled because an active subtree pause hold was created" });
    expect(await notices(c.companyId, child.id)).toEqual([expect.objectContaining({ authorType: "system" })]);
    expect((await diagnosis(child.id)).diagnosis).not.toMatch(/deferred/i);
    // The record says cancelled, never deferred.
    expect(await pauseRecords(c.companyId, receipt.id)).toEqual(["issue.tree_hold_wakeup_cancelled"]);
    expect(await pauseRecords(c.companyId, other!.id)).toEqual(["issue.tree_hold_wakeup_deferred"]);
    expect(await wakesOf(child.id)).toHaveLength(2);
    // After Resume the person presses Retry again, and it is accepted.
    await tree.releaseHold(c.companyId, parent.id, parentHold.body.hold.id, { actor, reason: "Resume", metadata: { wakeAgents: false } });
    await tree.releaseHold(c.companyId, child.id, childHold.hold.id, { actor, reason: "Resume", metadata: { wakeAgents: false } });
    const again = await retryReceipt(child.id, run!.id);
    expect(again.id).not.toBe(receipt.id);
    expect(again.status).not.toBe("cancelled");
    await heartbeatService(db).drainActiveRunExecutions();
  }, 90_000);

  it("does not call a subtree Cancel a pause", async () => {
    const c = await company(), tree = issueTreeControlService(db);
    const { issue: parent } = await task(c);
    const { issue: child, run } = await task(c, { parentId: parent.id, run: "failed" });
    const actor = { actorType: "user" as const, actorId: userId, userId };
    await tree.createHold(c.companyId, child.id, { mode: "pause", reason: "Hold the child", actor });
    const receipt = await retryReceipt(child.id, run!.id);
    await request(app()).post(`/api/issues/${parent.id}/tree-holds`).send({ mode: "cancel", reason: "Cancel the tree" }).expect(201);
    expect(await wake(receipt.id)).toMatchObject({ status: "cancelled", error: "Cancelled because a subtree cancel operation was applied" });
    expect(await notices(c.companyId, child.id)).toEqual([]);
    expect(await pauseRecords(c.companyId, receipt.id)).toEqual(["issue.tree_hold_wakeup_deferred"]);
  }, 90_000);

  // The default Resume has "Wake agents" on. Paperclip's own two held-Retry cases release with it off.
  async function withWorkers<T>(body: () => Promise<T>) {
    const heartbeat = heartbeatService(db), errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: error => { errors.push(error); } });
    await heartbeat.registerDeferredReceiptWork(coordinator, () => true).ready;
    await heartbeat.registerRunDispatchWork(coordinator, () => true).ready;
    await heartbeat.registerScheduledRetryCancellationWork(coordinator, () => true).ready;
    try { return await body(); } finally { await coordinator.stop(); await heartbeat.drainActiveRunExecutions(); expect(errors).toEqual([]); }
  }
  const runsOf = async (companyId: string, issueId: string) => (await db.select({ status: heartbeatRuns.status, ctx: heartbeatRuns.contextSnapshot })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)));
  const settled = async (companyId: string) => expect.poll(async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.status} in ('queued', 'running')`))).length, { timeout: 40_000, interval: 100 }).toBe(0);

  it("runs the person's parked Retry once when the default Resume (Wake agents on) releases the hold", async () => {
    const c = await company(), tree = issueTreeControlService(db);
    const { issue, run } = await task(c, { run: "failed" });
    const actor = { actorType: "user" as const, actorId: userId, userId };
    const hold = await tree.createHold(c.companyId, issue.id, { mode: "pause", reason: "Hold", actor });
    await withWorkers(async () => {
      const receipt = await retryReceipt(issue.id, run!.id);
      expect(receipt).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await request(app()).post(`/api/issues/${issue.id}/tree-holds/${hold.hold.id}/release`)
        .send({ reason: "Resume", metadata: { wakeAgents: true } }).expect(200);
      await expect.poll(async () => (await runsOf(c.companyId, issue.id)).filter(r => (r.ctx as Record<string, unknown>).taskRetryRequestId === receipt.id).length,
        { timeout: 40_000, interval: 100 }).toBe(1);
      await settled(c.companyId);
      // The Retry is the run that Resume starts: it is not retired, and no second, ordinary run starts beside it.
      expect(await wake(receipt.id)).toMatchObject({ error: null });
      expect((await wake(receipt.id)).status).not.toBe("skipped");
      expect((await runsOf(c.companyId, issue.id)).filter(r => (r.ctx as Record<string, unknown>).wakeReason === "issue_tree_resumed")).toEqual([]);
    });
  }, 120_000);

  it("still wakes a task with no parked Retry when the default Resume releases the hold", async () => {
    const c = await company(), tree = issueTreeControlService(db);
    const { issue } = await task(c, { run: "failed" });
    const actor = { actorType: "user" as const, actorId: userId, userId };
    const hold = await tree.createHold(c.companyId, issue.id, { mode: "pause", reason: "Hold", actor });
    await withWorkers(async () => {
      await request(app()).post(`/api/issues/${issue.id}/tree-holds/${hold.hold.id}/release`)
        .send({ reason: "Resume", metadata: { wakeAgents: true } }).expect(200);
      await expect.poll(async () => (await runsOf(c.companyId, issue.id)).filter(r => (r.ctx as Record<string, unknown>).wakeReason === "issue_tree_resumed").length,
        { timeout: 40_000, interval: 100 }).toBe(1);
      await settled(c.companyId);
    });
  }, 120_000);

  it("names a parent's hold to the child's person only generically: its reason stays out of the Retry answer and the task", async () => {
    const c = await company(), tree = issueTreeControlService(db);
    const { issue: parent } = await task(c);
    const reason = "Custody hold for the review";
    await tree.createHold(c.companyId, parent.id, { mode: "pause", reason, actor: { actorType: "user" as const, actorId: userId, userId } });
    // The hold is placed before the child exists, so the child is not one of its members.
    const { issue: child, run } = await task(c, { parentId: parent.id, run: "failed" });
    const answer = await request(app()).post(`/api/issues/${child.id}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: run!.id });
    expect(answer.status, JSON.stringify(answer.body)).toBe(202);
    expect(JSON.stringify(answer.body)).not.toContain(reason);
    const view = await request(app()).get(`/api/issues/${child.id}`).expect(200);
    expect(JSON.stringify(view.body)).not.toContain(reason);
    const wait = await request(app()).get(`/api/issues/${child.id}/diagnostics/wakes`).expect(200);
    expect(JSON.stringify(wait.body)).not.toContain(reason);
  }, 90_000);
});
