// Fork: a task's save is there, but the older one that it builds on is gone. The agent who gave the task away hears of it, on the task that he did it from, and a
// person only when no agent can take it. Real database, recovery sweep, wake queue, prompt, attention feed and HTTP route; the failed start is a row.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { approvalService } from "../approvals.js";
import { attentionService } from "../attention.js";
import { heartbeatService } from "../heartbeat.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { issueApprovalService } from "../issue-approvals.js";
import { issueService } from "../issues.js";
import { escalateRemoteWorkspaceRestoreFailure } from "../remote-workspace-restore-recovery.js";
import { preparedContextSnapshot } from "../withheld-answers.js";
import { recoveryService } from "./service.js";

const LOST = "remote_workspace_restore_failed: step=open_snapshot; remote_workspace_snapshot_base_invalid";
const HOUR = 60 * 60_000;

describe("saved files that can't be opened, because the save they build on is gone", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>, db: ReturnType<typeof createDb>, heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("unreadable-save-maker-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
  }, 60_000);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** A task whose start has just failed. `by`: who gave it to its agent. */
  async function failedStart(by: "agent" | "person", status = "in_progress") {
    const companyId = randomUUID(), makerId = randomUUID(), workerId = randomUUID(), userId = randomUUID();
    const originId = randomUUID(), originRunId = randomUUID(), issueId = randomUUID(), now = new Date(), earlier = new Date(Date.now() - 20 * 60_000);
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    await db.insert(companies).values({ id: companyId, name: "Saves", issuePrefix: `S${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    const memberships = await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" }).returning();
    const runtimeConfig = { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } };
    await db.insert(agents).values([{ id: makerId, companyId, name: "Manager", role: "ceo", status: "running", adapterType: "paperclip_runner", runtimeConfig },
      { id: workerId, companyId, name: "Worker", role: "engineer", status: "running", adapterType: "paperclip_runner", runtimeConfig }]);
    await db.insert(issues).values([{ id: originId, companyId, title: "Coordinate", status: "in_progress", assigneeAgentId: makerId, responsibleUserId: userId },
      { id: issueId, companyId, title: "Count the pages", identifier: `S${companyId.slice(0, 7)}-2`, issueNumber: 2, status, assigneeAgentId: workerId, responsibleUserId: userId,
        ...(by === "agent" ? { createdByAgentId: makerId, originRunId } : { createdByUserId: userId }), createdAt: earlier, updatedAt: earlier }]);
    await db.insert(heartbeatRuns).values([{ id: originRunId, companyId, agentId: makerId, issueId: originId, status: "succeeded", responsibleUserId: userId,
      contextSnapshot: { issueId: originId }, createdAt: earlier, finishedAt: earlier },
      // Both agents are busy, so a wake stays in the queue, where it can be read.
      { companyId, agentId: makerId, status: "running", startedAt: now }, { companyId, agentId: workerId, status: "running", startedAt: now }]);
    const fail = async (error: string, at = earlier) => (await db.insert(heartbeatRuns).values({ companyId, agentId: workerId, issueId, status: "failed", responsibleUserId: userId,
      runtimeMode: "legacy", invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, errorCode: "remote_workspace_restore_failed", error,
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } }, startedAt: at, createdAt: at, updatedAt: at, finishedAt: at }).returning())[0]!;
    const run = await fail(LOST);
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const wakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
    const cards = async () => (await attentionService(db).list(companyId, { userId, view: "company" })).items.filter(item => JSON.stringify(item).includes(issueId)).map(item => item.sourceKind);
    const sweep = () => heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    return { companyId, makerId, workerId, userId, memberships, originId, issueId, run, fail, task, holds, wakes, cards, sweep };
  }
  /** What the agent reads when that wake reaches him. */
  async function prompt(f: Awaited<ReturnType<typeof failedStart>>) {
    const [wake] = await f.wakes(), [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wake!.id));
    return renderPaperclipWakePrompt(await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: wake!.agentId, runId: run!.id, contextSnapshot: run!.contextSnapshot! }));
  }

  it("tells the agent who gave the task away, once and on his own task, and no person", async () => {
    const f = await failedStart("agent");
    await f.sweep(); await f.sweep();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "agent", ownerAgentId: f.makerId, returnOwnerAgentId: f.workerId })]);
    expect(await f.task()).toMatchObject({ status: "blocked", assigneeAgentId: f.workerId });
    expect(await f.wakes()).toEqual([expect.objectContaining({ agentId: f.makerId, status: "queued", payload: expect.objectContaining({ issueId: f.originId, stalledIssueId: f.issueId }) })]);
    expect(await f.cards()).toEqual([]);
    const text = await prompt(f);
    expect(text).toContain(`You assigned ${f.issueId} from this task, and it can't start. A part of this task's saved files is missing or damaged`);
    expect(text).not.toMatch(/press retry|its Retry|needs user input/i);
    expect((await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).map(comment => comment.body).join("\n")).not.toMatch(/press retry/i);
    // Whoever may read the agent's own task learns nothing of the other one there, except which one it is.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, (await f.wakes())[0]!.id)), scope = { companyId: f.companyId, agentId: f.makerId, issueId: f.originId, runId: run!.id };
    const kept = await preparedContextSnapshot(db, { ...run!.contextSnapshot, paperclipWake: await buildPaperclipWakePayload({ db, ...scope, contextSnapshot: run!.contextSnapshot! }) }, scope);
    expect(JSON.stringify([kept, await f.wakes(), await db.select().from(activityLog).where(eq(activityLog.entityId, f.originId))])).not.toMatch(/Count the pages|saved files/);
    expect((await issueService(db).listBlockerAttention(f.companyId, [await f.task()])).get(f.issueId)?.state).toBe("covered");
  });

  it("does the same for a task that was blocked already when a message started it", async () => {
    const f = await failedStart("agent", "blocked");
    expect(await escalateRemoteWorkspaceRestoreFailure(db, f.run)).toBe(true);
    await f.sweep(); await f.sweep();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "agent", ownerAgentId: f.makerId })]);
    expect((await f.wakes()).map(wake => wake.agentId)).toEqual([f.makerId]); expect(await f.cards()).toEqual([]);
    expect(await prompt(f)).toContain("it can't start. A part of this task's saved files");
  });

  it.each(["a person gave the task away", "the agent's own task is over", "the agent has stopped work"] as const)("tells a person when %s", async why => {
    const f = await failedStart(why === "a person gave the task away" ? "person" : "agent");
    if (why === "the agent's own task is over") await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.originId));
    if (why === "the agent has stopped work") await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, f.makerId));
    await f.sweep(); await f.sweep();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "board", ownerAgentId: null, nextAction: expect.stringContaining("Trying again doesn't help") })]);
    expect(await f.wakes()).toEqual([]); expect(await f.cards()).toEqual(["recovery_action"]);
  });

  it("tells a person after all when the agent hasn't settled it within a day, and comes back for that by itself", async () => {
    const f = await failedStart("agent");
    await f.sweep();
    // Neither an open request on the task nor a message that waits there brings the files back, so neither ends the hold.
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.workerId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution",
      payload: { issueId: f.issueId } });
    const approval = await approvalService(db).create(f.companyId, { type: "hire_agent", status: "pending", requestedByUserId: f.userId, payload: {} });
    await issueApprovalService(db).link(f.issueId, approval!.id, { userId: f.userId });
    const [hold] = await f.holds(), recovery = recoveryService(db, { enqueueWakeup: heartbeat.wakeup }), pass = () => recovery.reconcileActiveRecoveryActions({ companyId: f.companyId });
    expect((await pass()).blockerStallRetryAt).toBe(hold!.createdAt.getTime() + 24 * HOUR);
    await db.update(issueRecoveryActions).set({ createdAt: sql`${issueRecoveryActions.createdAt} - interval '23 hours'` }).where(eq(issueRecoveryActions.id, hold!.id));
    await pass(); expect((await f.holds())[0]).toMatchObject({ ownerType: "agent" });
    await db.update(issueRecoveryActions).set({ createdAt: sql`${issueRecoveryActions.createdAt} - interval '1 hour'` }).where(eq(issueRecoveryActions.id, hold!.id));
    await pass(); await pass();
    expect(await f.holds()).toEqual([expect.objectContaining({ id: hold!.id, status: "active", ownerType: "board", ownerAgentId: null, nextAction: hold!.nextAction })]);
    expect(await f.cards()).toEqual(["recovery_action"]);
  });

  it("tells a person when the files open again and the next start fails for another reason", async () => {
    const f = await failedStart("agent");
    await f.sweep();
    await f.fail("remote_workspace_restore_failed: step=open_snapshot; remote_workspace_snapshot_unavailable", new Date(Date.now() - 60_000));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await f.sweep(); await f.sweep();
    expect(await f.holds()).toEqual([expect.objectContaining({ ownerType: "board", nextAction: expect.stringContaining("Press Retry") })]);
    expect(await f.cards()).toEqual(["recovery_action"]);
  });

  it("is over once the task has gone on, also when nobody looks before the day has passed", async () => {
    const f = await failedStart("agent");
    await f.sweep();
    await db.update(issueRecoveryActions).set({ createdAt: sql`${issueRecoveryActions.createdAt} - interval '25 hours'` }).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.workerId, issueId: f.issueId, status: "succeeded", responsibleUserId: f.userId, contextSnapshot: { issueId: f.issueId },
      startedAt: new Date(), finishedAt: new Date() });
    await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    await f.sweep();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "resolved", outcome: "restored", ownerType: "agent" })]);
    expect(await f.cards()).not.toContain("recovery_action");
  });

  it("tells a person when the task has gone to another agent since", async () => {
    const f = await failedStart("agent");
    await f.sweep();
    const [other] = await db.insert(agents).values({ companyId: f.companyId, name: "Another worker", role: "engineer", status: "paused", adapterType: "paperclip_runner" }).returning();
    await db.update(issues).set({ assigneeAgentId: other!.id }).where(eq(issues.id, f.issueId));
    await f.sweep();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "board", ownerAgentId: null })]);
  });

  it("goes on when that agent writes on the task after the repair", async () => {
    const f = await failedStart("agent");
    await f.sweep();
    const [wake] = await f.wakes(), [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wake!.id)), app = express();
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "agent", source: "agent_jwt", companyId: f.companyId, agentId: f.makerId, runId: run!.id, onBehalfOfUserId: f.userId, onBehalfOfMemberships: f.memberships }; next(); });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), randomUUID())))));
    app.use(errorHandler);
    const said = await request(app).post(`/api/issues/${f.issueId}/comments`).send({ body: "The storage is repaired. Please go on.", resume: true });
    expect(said.status, JSON.stringify(said.body)).toBe(201);
    await expect.poll(async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, f.workerId), eq(agentWakeupRequests.companyId, f.companyId))))
      .map(row => row.payload?.issueId)).toEqual([f.issueId]);
    expect((await f.task()).status).toBe("todo");
  });
});
