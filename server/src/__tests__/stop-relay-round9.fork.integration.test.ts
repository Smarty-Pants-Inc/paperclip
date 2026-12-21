import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  heartbeatRuns,
  issueComments,
  issues,
  type Db,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { agentIssueApp } from "./helpers/stop-relay.fork.js";

const opaqueNoticeKey = /^dependency-stop:[0-9a-f]{64}$/;

function waitForCondition(assertion: () => Promise<void>, timeoutMs = 5_000) {
  return vi.waitFor(assertion, { timeout: timeoutMs, interval: 50 });
}

async function seedStopRelay(db: Db, options: { children?: number; parentStatus?: "in_progress" | "blocked" } = {}) {
  const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Stop relay round 9");
  await db.insert(authUsers).values({
    id: userId, name: "Reviewer", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date(),
  });
  await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
    .where(eq(companies.id, companyId));
  const [company] = await db.select({ issuePrefix: companies.issuePrefix }).from(companies).where(eq(companies.id, companyId));
  const prefix = company!.issuePrefix;
  const [parentAgent] = await db.insert(agents).values({
    companyId, name: "Parent owner", role: "engineer", adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] },
    status: "active", permissions: {},
  }).returning();
  const [parent] = await db.insert(issues).values({
    companyId, title: "Parent task", identifier: `${prefix}-1`, issueNumber: 1,
    status: options.parentStatus ?? "in_progress", assigneeAgentId: parentAgent!.id, responsibleUserId: userId,
    monitorNextCheckAt: new Date(Date.now() + 3_600_000),
  }).returning();
  const children: Array<{ id: string; agentId: string; identifier: string }> = [];
  for (let index = 0; index < (options.children ?? 1); index++) {
    const [childAgent] = await db.insert(agents).values({
      companyId, name: `Contained child ${index + 1}`, role: "engineer", adapterType: "process",
      adapterConfig: {}, status: "active", permissions: {},
    }).returning();
    const [child] = await db.insert(issues).values({
      companyId, parentId: parent!.id, title: `Contained child task ${index + 1}`,
      identifier: `${prefix}-${index + 2}`, issueNumber: index + 2,
      status: "in_progress", assigneeAgentId: childAgent!.id, responsibleUserId: userId,
    }).returning();
    await db.update(agents).set({
      permissions: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        authorizationPolicy: { trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId, rootIssueId: child!.id } },
      },
    }).where(eq(agents.id, childAgent!.id));
    children.push({ id: child!.id, agentId: childAgent!.id, identifier: child!.identifier ?? child!.id });
  }
  const app = routeApp(db, actor, issueRoutes);
  return { companyId, actor, userId, prefix, parentId: parent!.id, parentAgentId: parentAgent!.id, children, app };
}

async function stopChild(app: ReturnType<typeof routeApp>, childId: string) {
  await request(app).patch(`/api/issues/${childId}`).send({
    status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect the contained child" },
  }).expect(200);
}

async function queuedNoticeRuns(db: Db, companyId: string, parentId: string) {
  return db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, parentId), eq(heartbeatRuns.status, "queued"),
  )).orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
}

async function markNoticeRunning(db: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
  await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native",
    nativeIssueId: issueId, contextSnapshot: run.contextSnapshot ?? { issueId } }).where(eq(heartbeatRuns.id, run.id));
  if (run.wakeupRequestId) {
    await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() })
      .where(eq(agentWakeupRequests.id, run.wakeupRequestId));
  }
}

describe("stop relay round 9", () => {
  const ctx = useEmbeddedPostgres("stop-relay-round9");
  beforeEach(() => { closeProcessRunAdmission(); });
  afterEach(() => { resetProcessRunAdmissionForTests(); });

  it("RED: a second independent prerequisite notice does not supersede an unanswered Retry", async () => {
    const db = ctx.db;
    const f = await seedStopRelay(db, { children: 2 });
    const worker = heartbeatService(db);

    await stopChild(f.app, f.children[0]!.id);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const [firstNotice] = await queuedNoticeRuns(db, f.companyId, f.parentId);
    expect(firstNotice, "first prerequisite notice run").toBeTruthy();
    expect(firstNotice!.contextSnapshot).toMatchObject({ stopRelay: true });

    const retry = await request(f.app).post(`/api/issues/${f.parentId}/retry`).send({
      observedRunId: firstNotice!.id, idempotencyKey: randomUUID(),
    });
    expect(retry.status, JSON.stringify(retry.body)).toBeLessThan(300);
    expect(retry.body.requestId, JSON.stringify(retry.body)).toBeTruthy();
    const requestId = retry.body.requestId as string;
    const [held] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId));
    expect(held, "Retry receipt").toMatchObject({ reason: "task_retry", status: "deferred_issue_execution" });

    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, firstNotice!.id));
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.parentId));

    await stopChild(f.app, f.children[1]!.id);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const notices = await queuedNoticeRuns(db, f.companyId, f.parentId);
    expect(notices.length, "second prerequisite notice run").toBe(1);
    expect(notices[0]!.id).not.toBe(firstNotice!.id);

    await worker.resumeTaskRetry(f.companyId, requestId);
    const [after] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId));
    expect(after).toMatchObject({ reason: "task_retry", status: "deferred_issue_execution", error: null });
  }, 60_000);

  it("RED: a notice-only turn cannot release an in-progress task", async () => {
    const db = ctx.db;
    const f = await seedStopRelay(db);
    const worker = heartbeatService(db);
    await stopChild(f.app, f.children[0]!.id);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const [notice] = await queuedNoticeRuns(db, f.companyId, f.parentId);
    expect(notice, "notice run").toBeTruthy();
    await markNoticeRunning(db, notice!, f.parentId);

    const noticeApp = agentIssueApp(db, f.companyId, f.parentAgentId, notice!.id);
    const response = await request(noticeApp).post(`/api/issues/${f.parentId}/release`).send({});
    expect(response.status, JSON.stringify(response.body)).toBe(409);
    const [after] = await db.select().from(issues).where(eq(issues.id, f.parentId));
    expect(after).toMatchObject({ status: "in_progress", assigneeAgentId: f.parentAgentId });
  }, 60_000);

  it("RED: a notice-only turn cannot release a blocked task's assignment", async () => {
    const db = ctx.db;
    const f = await seedStopRelay(db, { parentStatus: "blocked" });
    await db.update(issues).set({
      unblockDescriptor: { owner: "board", action: "Wait for the signed form" }, blockedTransitionAt: new Date(),
    }).where(eq(issues.id, f.parentId));
    const worker = heartbeatService(db);
    await stopChild(f.app, f.children[0]!.id);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const [notice] = await queuedNoticeRuns(db, f.companyId, f.parentId);
    expect(notice, "notice run").toBeTruthy();
    await markNoticeRunning(db, notice!, f.parentId);

    const noticeApp = agentIssueApp(db, f.companyId, f.parentAgentId, notice!.id);
    const response = await request(noticeApp).post(`/api/issues/${f.parentId}/release`).send({});
    expect(response.status, JSON.stringify(response.body)).toBe(409);
    const [after] = await db.select().from(issues).where(eq(issues.id, f.parentId));
    expect(after).toMatchObject({ status: "blocked", assigneeAgentId: f.parentAgentId });
  }, 60_000);

  it("RED: a notice-only turn cannot implicitly adopt checkout ownership", async () => {
    const db = ctx.db;
    const f = await seedStopRelay(db);
    const worker = heartbeatService(db);
    await stopChild(f.app, f.children[0]!.id);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const [notice] = await queuedNoticeRuns(db, f.companyId, f.parentId);
    expect(notice, "notice run").toBeTruthy();
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.parentId));
    await markNoticeRunning(db, notice!, f.parentId);

    const noticeApp = agentIssueApp(db, f.companyId, f.parentAgentId, notice!.id);
    const response = await request(noticeApp).patch(`/api/issues/${f.parentId}`).send({ title: "Cleanup by notice" });
    expect(response.status, JSON.stringify(response.body)).toBe(409);
    const [after] = await db.select().from(issues).where(eq(issues.id, f.parentId));
    expect(after).toMatchObject({ title: "Parent task", checkoutRunId: null, executionRunId: null });
  }, 60_000);

  it("RED: a parent relay comment does not expose the raw child id or status in clientRequestId", async () => {
    const db = ctx.db;
    const f = await seedStopRelay(db);
    const child = f.children[0]!;
    await stopChild(f.app, child.id);

    const stored = await db.select().from(issueComments).where(and(
      eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.parentId),
      eq(issueComments.authorType, "system"),
    ));
    expect(stored).toHaveLength(1);
    const relay = stored[0]!;
    expect(relay.body).toContain(`transitioned to \`blocked\``);
    expect(relay.body).toContain(child.identifier);
    expect(relay.clientRequestId === null || opaqueNoticeKey.test(relay.clientRequestId)).toBe(true);
    expect(relay.clientRequestId ?? "").not.toContain(child.id);
    expect(relay.clientRequestId ?? "").not.toContain("blocked");

    await db.update(issues).set({ visibility: "private", privacyRootIssueId: child.id }).where(eq(issues.id, child.id));
    const page = await request(f.app).get(`/api/issues/${f.parentId}/comments`).expect(200);
    expect(JSON.stringify(page.body)).not.toContain(child.id);
    const apiRelay = (page.body as Array<{ authorType: string; clientRequestId?: string | null }>)
      .find(comment => comment.authorType === "system");
    expect(apiRelay).toBeTruthy();
    expect(apiRelay!.clientRequestId == null || opaqueNoticeKey.test(apiRelay!.clientRequestId)).toBe(true);
  }, 60_000);

  it("PROOF: restricted child delivery still reaches its parent without child metadata", async () => {
    const db = ctx.db;
    const f = await seedStopRelay(db);
    const child = f.children[0]!;
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: child.id }).where(eq(issues.id, child.id));
    await stopChild(f.app, child.id);
    await waitForCondition(async () => {
      const comments = await db.select().from(issueComments).where(and(
        eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.parentId),
        eq(issueComments.authorType, "system"),
      ));
      expect(comments).toHaveLength(1);
    });
    const comments = await db.select().from(issueComments).where(and(
      eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.parentId),
      eq(issueComments.authorType, "system"),
    ));
    expect(comments[0]!.body).toBe("A child task needs attention. Check this task's children.");
    expect(comments[0]!.clientRequestId).toMatch(opaqueNoticeKey);
    const visible = JSON.stringify(comments);
    for (const field of [child.id, child.identifier, child.agentId, "blocked"]) expect(visible).not.toContain(field);
  }, 60_000);
});
