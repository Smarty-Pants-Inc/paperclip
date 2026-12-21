import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, heartbeatRuns, issueComments, issueRelations, issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { assignedWorkSweep, ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/assigned-work-sweep.js";
import { CONTINUATION_CAP } from "../services/recovery/assigned-work-invariant.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const HOUR = 60 * 60_000;
const raw = "Untrusted blocker text @reader [open](https://example.invalid)";

describe("blocker stop relay for dependents", () => {
  const ctx = useEmbeddedPostgres("blocker-stop-relay");
  // Keep real admissions observable in the queue, without launching a provider.
  beforeEach(() => { closeProcessRunAdmission(); });
  afterEach(() => { resetProcessRunAdmissionForTests(); });

  async function seed(options: {
    parent?: boolean;
    lowTrust?: boolean;
    withRefusalRun?: boolean;
    dependents?: Array<{ status?: string; assigned?: boolean }>;
  } = {}) {
    const db = ctx.db;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Blocker stop relay");
    await db.insert(authUsers).values({
      id: userId, name: "Reviewer", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date(),
    });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    const [company] = await db.select({ issuePrefix: companies.issuePrefix }).from(companies).where(eq(companies.id, companyId));
    const prefix = company!.issuePrefix;

    const wId = randomUUID();
    const wAgentId = randomUUID();
    const cAgentId = randomUUID();
    const parentAgentId = randomUUID();
    const parentId = options.parent ? randomUUID() : null;
    const at = new Date(Date.now() - 3 * HOUR);
    const trustBoundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId, rootIssueId: wId, issueIds: [wId] };
    await db.insert(agents).values([
      {
        id: wAgentId, companyId, name: "Blocker", adapterType: "paperclip_runner", status: "idle",
        ...(options.lowTrust
          ? { permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET,
            authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary } } }
          : {}),
        runtimeConfig: { heartbeat: { wakeOnDemand: false } },
      },
      { id: cAgentId, companyId, name: "Lead", adapterType: "process", status: "idle", adapterConfig: { command: "true" } },
      { id: parentAgentId, companyId, name: "Parent", adapterType: "process", status: "idle", adapterConfig: { command: "true" } },
    ]);
    if (parentId) {
      await db.insert(issues).values({
        id: parentId, companyId, title: "Parent", identifier: `${prefix}-1`,
        status: "in_progress", assigneeAgentId: parentAgentId, responsibleUserId: userId,
      });
    }
    await db.insert(issues).values({
      id: wId, parentId, companyId, title: raw, description: raw, identifier: `${prefix}-2`,
      status: "in_progress", assigneeAgentId: wAgentId, responsibleUserId: userId, createdAt: at, updatedAt: at,
    });
    await db.insert(issueComments).values({
      companyId, issueId: wId, authorType: "agent", authorAgentId: wAgentId, body: raw, createdAt: at,
    });
    if (options.withRefusalRun) {
      await db.insert(heartbeatRuns).values({
        companyId, agentId: wAgentId, issueId: wId,
        invocationSource: "on_demand", status: "failed", error: raw, errorCode: "controller_lease_lost", livenessState: "failed",
        startedAt: at, finishedAt: at, contextSnapshot: { issueId: wId, taskId: wId }, createdAt: at,
      });
    }

    const dependents = options.dependents ?? [{ status: "blocked" }];
    const cIds: string[] = [];
    for (const [index, dependent] of dependents.entries()) {
      const cId = randomUUID();
      cIds.push(cId);
      await db.insert(issues).values({
        id: cId, companyId, title: `Dependent ${index + 1}`, identifier: `${prefix}-${10 + index}`,
        status: dependent.status ?? "blocked",
        assigneeAgentId: dependent.assigned === false ? null : cAgentId,
        responsibleUserId: userId,
        ...(dependent.status === undefined || dependent.status === "blocked"
          ? { blockedTransitionAt: at }
          : {}),
      });
      await db.insert(issueRelations).values({
        companyId, issueId: wId, relatedIssueId: cId, type: "blocks",
      });
    }
    const heartbeat = heartbeatService(db);
    return {
      companyId, prefix, actor, userId, wId, wAgentId, cAgentId, parentId, parentAgentId,
      cId: cIds[0]!, cIds,
      wIdentifier: `${prefix}-2`,
      comments: (issueId: string) => db.select().from(issueComments).where(and(
        eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system"))),
      allWakes: () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)),
      wakes: (agentId: string, reason?: string) => db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
        ...(reason ? [eq(agentWakeupRequests.reason, reason)] : []))),
      issue: (issueId: string) => db.select().from(issues).where(and(
        eq(issues.companyId, companyId), eq(issues.id, issueId))).then(rows => rows[0] ?? null),
      priorAttempts: async (count: number, age: number) => {
        for (let index = 0; index < count; index++) {
          const createdAt = new Date(Date.now() - age - index * 60_000);
          await db.insert(activityLog).values({
            companyId, actorType: "system", actorId: "system", agentId: wAgentId,
            action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: wId, createdAt,
            details: { outcome: "not_started", stateKey: `prior-${index}`, refusedAt: createdAt.toISOString() },
          });
        }
      },
      check: (now = new Date()) => assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup, now: () => now })
        .checkIssue({ companyId, issueId: wId }),
    };
  }

  it("notifies a dependent once when its blocker is cancelled and keeps it blocked", async () => {
    const f = await seed({ lowTrust: true });
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled", comment: raw }).expect(200);

    const comments = await f.comments(f.cId);
    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({
      authorType: "system",
      clientRequestId: `issue-stop-relay:${f.wId}:cancelled`,
      body: `System relay: [${f.wIdentifier}](/${f.prefix}/issues/${f.wIdentifier}) transitioned to \`cancelled\`.`,
    });
    const wakes = await f.wakes(f.cAgentId);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ reason: "issue_commented", status: "queued", source: "automation" });
    expect(wakes[0]!.payload).toMatchObject({ issueId: f.cId, commentId: comments[0]!.id });
    expect(await f.wakes(f.cAgentId, "issue_blockers_resolved")).toEqual([]);
    expect(JSON.stringify([comments, wakes])).not.toContain(raw);
    expect(await f.issue(f.cId)).toMatchObject({ status: "blocked" });

    // A second stop in the same episode changes nothing.
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    expect(await f.comments(f.cId)).toHaveLength(1);
    expect(await f.wakes(f.cAgentId)).toHaveLength(1);
  });

  it("notifies a dependent once when the board blocks its blocker", async () => {
    const f = await seed({ lowTrust: true });
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({
      status: "blocked", comment: raw, unblockDescriptor: { owner: "board", action: "Check the stop" },
    }).expect(200);

    const comments = await f.comments(f.cId);
    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({
      authorType: "system",
      clientRequestId: `issue-stop-relay:${f.wId}:blocked`,
      body: `System relay: [${f.wIdentifier}](/${f.prefix}/issues/${f.wIdentifier}) transitioned to \`blocked\`.`,
    });
    const wakes = await f.wakes(f.cAgentId);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ reason: "issue_commented", status: "queued" });
    expect(wakes[0]!.payload).toMatchObject({ issueId: f.cId, commentId: comments[0]!.id });
    expect(JSON.stringify([comments, wakes])).not.toContain(raw);
    expect(await f.issue(f.cId)).toMatchObject({ status: "blocked" });
  });

  it("notifies a dependent once when its blocker is blocked at the refusal cap", async () => {
    const f = await seed({ lowTrust: true, withRefusalRun: true });
    await f.priorAttempts(CONTINUATION_CAP - 1, 20 * 60_000);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    await f.check(new Date(Date.now() + 6 * 60_000));
    expect(await f.issue(f.wId)).toMatchObject({ status: "blocked" });

    const comments = await f.comments(f.cId);
    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({ authorType: "system" });
    expect(comments[0]!.clientRequestId).toMatch(
      new RegExp(`^issue-stop-relay:${f.wId}:refusal:${f.wAgentId}:`),
    );
    expect(comments[0]!.body).toContain(f.wIdentifier);
    expect(comments[0]!.body).not.toContain(raw);
    const wakes = await f.wakes(f.cAgentId);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ reason: "issue_commented", status: "queued" });
    expect(wakes[0]!.payload).toMatchObject({ issueId: f.cId, commentId: comments[0]!.id });
    expect(JSON.stringify([comments, wakes])).not.toContain(raw);
    expect(await f.issue(f.cId)).toMatchObject({ status: "blocked" });
  });

  it("still releases a dependent on done with issue_blockers_resolved and no stop notice", async () => {
    const f = await seed();
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "done" }).expect(200);
    await vi.waitFor(async () => {
      expect(await f.wakes(f.cAgentId, "issue_blockers_resolved")).toHaveLength(1);
    }, { timeout: 5_000 });
    expect(await f.comments(f.cId)).toEqual([]);
    const wakes = await f.wakes(f.cAgentId);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ reason: "issue_blockers_resolved" });
  });

  it("skips a dependent that is done, cancelled or unassigned", async () => {
    const f = await seed({
      lowTrust: true,
      dependents: [
        { status: "blocked" },
        { status: "done" },
        { status: "cancelled" },
        { status: "blocked", assigned: false },
      ],
    });
    const [activeId, doneId, cancelledId, unassignedId] = f.cIds;
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);

    expect(await f.comments(activeId!)).toHaveLength(1);
    expect(await f.comments(doneId!)).toEqual([]);
    expect(await f.comments(cancelledId!)).toEqual([]);
    expect(await f.comments(unassignedId!)).toEqual([]);
    const wakes = await f.allWakes();
    expect(wakes.filter(wake => wake.agentId === f.cAgentId)).toHaveLength(1);
    expect(wakes.filter(wake => (wake.payload as { issueId?: string } | null)?.issueId === activeId)).toHaveLength(1);
    expect(wakes.filter(wake => (wake.payload as { issueId?: string } | null)?.issueId === doneId)).toEqual([]);
    expect(wakes.filter(wake => (wake.payload as { issueId?: string } | null)?.issueId === cancelledId)).toEqual([]);
    expect(wakes.filter(wake => (wake.payload as { issueId?: string } | null)?.issueId === unassignedId)).toEqual([]);
  });

  it("relays a capped refusal even when the blocker was already blocked", async () => {
    const f = await seed({ withRefusalRun: true });
    await ctx.db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(Date.now() - 3 * HOUR) })
      .where(eq(issues.id, f.wId));
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    await f.check(new Date(Date.now() + 6 * 60_000));
    expect(await f.comments(f.cId)).toHaveLength(1);
    expect(await f.wakes(f.cAgentId)).toHaveLength(1);
    expect(await f.issue(f.wId)).toMatchObject({ status: "blocked" });
  });

  it("does not tell dependents that a retryable second refusal stopped the blocker", async () => {
    const f = await seed({ parent: true, withRefusalRun: true });
    await f.priorAttempts(1, 20 * 60_000);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.comments(f.parentId!)).toHaveLength(1);
    expect(await f.comments(f.cId)).toHaveLength(0);
    expect(await f.wakes(f.cAgentId)).toHaveLength(0);
  });

  it("sends one report to a parent even when it also depends on the child", async () => {
    const f = await seed({ lowTrust: true, parent: true });
    await ctx.db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.wId, relatedIssueId: f.parentId!, type: "blocks" });
    await request(routeApp(ctx.db, f.actor, issueRoutes)).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    await vi.waitFor(async () => expect(await f.wakes(f.parentAgentId)).toHaveLength(1));
    expect(await f.comments(f.parentId!)).toHaveLength(1);
    expect(await f.comments(f.cId)).toHaveLength(1);
    expect(await f.wakes(f.cAgentId)).toHaveLength(1);
  });

  it.each(["blocked", "cancelled"])("dispatches one notice per dependent without resolving the %s blocker", async status => {
    const f = await seed({ dependents: [{}, {}] });
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status,
      ...(status === "blocked" && { unblockDescriptor: { owner: "board", action: "Investigate" } }) }).expect(200);
    const heartbeat = heartbeatService(ctx.db);
    for (let i = 0; i < 2; i++) await heartbeat.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.cAgentId);
    await heartbeat.drainActiveRunExecutions();
    const pending = await f.wakes(f.cAgentId);
    for (const issueId of f.cIds) {
      const comments = await f.comments(issueId);
      expect(comments).toHaveLength(1);
      const links = pending.filter(w => w.runId && w.payload?.issueId === issueId && w.payload?.commentId === comments[0]!.id);
      // The outbox and its delivery both point to the same run.
      expect(new Set(links.map(w => w.runId)).size).toBe(1);
      expect(links.filter(w => w.requestedByActorId !== "native-status-committer")).toHaveLength(1);
      const turns = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      expect(turns).toMatchObject([{ id: links[0]!.runId, status: "succeeded", contextSnapshot: { wakeCommentId: comments[0]!.id } }]);
      expect((await f.issue(issueId))?.status).toBe("blocked");
    }
    expect(await f.wakes(f.cAgentId, "issue_blockers_resolved")).toEqual([]);
  });

  it("keeps the blocker's parent relay unchanged", async () => {
    const f = await seed({ lowTrust: true, parent: true });
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Check the stop" },
    }).expect(200);

    const parentComments = await f.comments(f.parentId!);
    expect(parentComments).toHaveLength(1);
    expect(parentComments[0]).toMatchObject({
      authorType: "system",
      clientRequestId: `issue-stop-relay:${f.wId}:blocked`,
      body: `System relay: [${f.wIdentifier}](/${f.prefix}/issues/${f.wIdentifier}) transitioned to \`blocked\`.`,
    });
    const dependentComments = await f.comments(f.cId);
    expect(dependentComments).toHaveLength(1);
    await vi.waitFor(async () => {
      const parentWakes = await f.wakes(f.parentAgentId);
      expect(parentWakes).toHaveLength(1);
      expect(parentWakes[0]).toMatchObject({
        reason: "issue_commented", requestedByActorId: "issue_stop_relay",
      });
      expect(parentWakes[0]!.payload).toMatchObject({ issueId: f.parentId, commentId: parentComments[0]!.id });
    }, { timeout: 5_000 });
    expect(await f.wakes(f.cAgentId)).toHaveLength(1);
  });
});
