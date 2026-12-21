import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { authorizationService } from "../services/authorization.js";
import { wakeWaitersOfStalledIssues } from "../services/recovery/blocker-stall-wakeups.js";
import { issueService } from "../services/issues.js";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issueRelations, issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { assignedWorkSweep, ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/assigned-work-sweep.js";
import { CONTINUATION_CAP } from "../services/recovery/assigned-work-invariant.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { acknowledgeBlockedNotice, agentIssueApp, scheduleNoticeRetry } from "./helpers/stop-relay.fork.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";

const HOUR = 60 * 60_000;
const opaqueKey = /^dependency-stop:[0-9a-f]{64}$/;
const lockedNotice = "A prerequisite needs attention. Check this task's dependencies.";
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
      clientRequestId: expect.stringMatching(opaqueKey),
      body: lockedNotice,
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
      clientRequestId: expect.stringMatching(opaqueKey),
      body: lockedNotice,
    });
    const wakes = await f.wakes(f.cAgentId);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ reason: "issue_commented", status: "queued" });
    expect(wakes[0]!.payload).toMatchObject({ issueId: f.cId, commentId: comments[0]!.id });
    expect(JSON.stringify([comments, wakes])).not.toContain(raw);
    expect(await f.issue(f.cId)).toMatchObject({ status: "blocked" });
  });

  it.each(["blocked", "cancelled"])("reopening and stopping again records both %s transitions, not a reassertion", async status => {
    const f = await seed();
    const patch = (body: object) => request(routeApp(ctx.db, f.actor, issueRoutes)).patch(`/api/issues/${f.wId}`).send(body).expect(200);
    const stop = { status, ...(status === "blocked" && { unblockDescriptor: { owner: "board", action: "Inspect" } }) };
    await patch(stop);
    const first = await f.issue(f.wId);
    await patch(stop);
    await issueService(ctx.db).update(f.wId, { status: "todo", actorUserId: f.userId });
    await patch(stop);
    const last = await f.issue(f.wId);
    expect(last!.statusVersion).toBeGreaterThan(first!.statusVersion);
    const comments = await f.comments(f.cId);
    expect(comments).toHaveLength(2);
    const keys = comments.map(c => c.clientRequestId).sort();
    expect(new Set(keys).size).toBe(2);
    for (const key of keys) expect(key).toMatch(opaqueKey);
    expect((await f.wakes(f.cAgentId)).map(w => w.idempotencyKey).sort()).toEqual(keys);
  });

  it("restarts the stop transaction when a concurrent dependency edit holds the recipient first", async () => {
    const f = await seed();
    const db = ctx.db;
    const extra = randomUUID();
    await db.insert(issues).values({ companyId: f.companyId, id: extra, title: "Another prerequisite", status: "todo" });
    // Sequence changes survive rollback. Let the blocker write reach the relay
    // before the caller-owned dependency edit asks for that blocker's lock.
    await db.execute(sql`create sequence blocker_write_seen`);
    await db.execute(sql.raw(`create function signal_blocker_write() returns trigger language plpgsql as $$begin
      if new.id = '${f.wId}' and new.status = 'blocked' then perform nextval('blocker_write_seen'); end if;
      return new; end$$`));
    await db.execute(sql`create trigger signal_blocker_write after update on issues for each row execute function signal_blocker_write()`);
    let stop!: Promise<number>;
    try {
      await db.transaction(async tx => {
        await tx.select().from(issues).where(eq(issues.id, f.cId)).for("update");
        stop = request(routeApp(db, f.actor, issueRoutes)).patch(`/api/issues/${f.wId}`).send({
          status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect" },
        }).then(response => response.status);
        await vi.waitFor(async () => expect((await tx.execute(sql`select is_called from blocker_write_seen`))[0]?.is_called).toBe(true));
        await tx.execute(sql`set local lock_timeout = '500ms'`);
        await issueService(db).update(f.cId, { blockedByIssueIds: [f.wId, extra], actorUserId: f.userId }, tx);
      });
    } finally {
      if (stop) expect(await stop).toBe(200);
      await db.execute(sql`drop trigger signal_blocker_write on issues`);
      await db.execute(sql`drop function signal_blocker_write()`);
      await db.execute(sql`drop sequence blocker_write_seen`);
    }
    expect(await f.comments(f.cId)).toHaveLength(1);
    expect(await f.wakes(f.cAgentId)).toHaveLength(1);
    expect(await db.select().from(issueRelations).where(eq(issueRelations.relatedIssueId, f.cId))).toHaveLength(2);
  });

  it("delivers both stop comments to the same dependent in one native batch", async () => {
    const f = await seed();
    const other = randomUUID();
    await ctx.db.insert(issues).values({ companyId: f.companyId, id: other, identifier: `${f.prefix}-3`,
      title: "Another prerequisite", status: "in_progress", assigneeAgentId: f.wAgentId, responsibleUserId: f.userId });
    await ctx.db.insert(issueRelations).values({ companyId: f.companyId, issueId: other, relatedIssueId: f.cId, type: "blocks" });
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    for (const id of [f.wId, other]) await request(app).patch(`/api/issues/${id}`).send({ status: "cancelled" }).expect(200);
    const heartbeat = heartbeatService(ctx.db);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.cAgentId);
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    await heartbeat.drainActiveRunExecutions();
    const comments = await f.comments(f.cId);
    expect(comments).toHaveLength(2);
    const runs = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId));
    expect(runs.map(r => r.contextSnapshot?.wakeCommentId).sort()).toEqual(comments.map(c => c.id).sort());
    expect(runs.map(r => r.status)).toEqual(["succeeded", "succeeded"]);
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
    expect(comments[0]!.clientRequestId).toMatch(opaqueKey);
    expect(comments[0]!.body).toBe(lockedNotice);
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

  async function drain(f: Awaited<ReturnType<typeof seed>>, agentId: string) {
    const heartbeat = heartbeatService(ctx.db);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
  }

  it("keeps both the second refusal and the cap private on a dual-role parent", async () => {
    const f = await seed({ parent: true, lowTrust: true, withRefusalRun: true });
    const parentId = f.parentId!;
    await ctx.db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.wId, relatedIssueId: parentId, type: "blocks" });
    const [source] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.wId));
    await f.priorAttempts(1, 20 * 60_000);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.comments(f.cId)).toEqual([]);
    await drain(f, f.parentAgentId);
    await f.priorAttempts(CONTINUATION_CAP - 2, 30 * 60_000);
    await f.check(new Date(Date.now() + 6 * 60_000));
    await drain(f, f.parentAgentId);
    const comments = await f.comments(parentId);
    const runs = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, parentId));
    expect(comments).toHaveLength(2);
    expect(runs.map(r => r.contextSnapshot?.wakeCommentId).sort()).toEqual(comments.map(c => c.id).sort());
    for (const comment of comments) expect(comment).toMatchObject({ body: lockedNotice, clientRequestId: expect.stringMatching(opaqueKey) });
    const activities = await ctx.db.select().from(activityLog).where(eq(activityLog.entityId, parentId));
    const visible = JSON.stringify([comments, activities, await f.wakes(f.parentAgentId), runs]);
    for (const secret of [f.wIdentifier, f.wId, f.wAgentId, source!.id, raw, "band ", "attempt "]) expect(visible).not.toContain(secret);
  });

  it("keeps a newer manual block when the stop notice arrives after the edge is gone", async () => {
    const f = await seed();
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    const unblockDescriptor = { owner: "board", action: "Wait for signature" };
    await request(app).patch(`/api/issues/${f.cId}`).send({ blockedByIssueIds: [], unblockDescriptor }).expect(200);
    const before = await f.issue(f.cId);
    expect(before).toMatchObject({ status: "blocked", unblockDescriptor });
    await drain(f, f.cAgentId);
    expect(await f.issue(f.cId)).toMatchObject({ status: "blocked", unblockDescriptor,
      statusVersion: before!.statusVersion, blockedTransitionAt: before!.blockedTransitionAt });
    const [comment] = await f.comments(f.cId);
    expect(await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId)))
      .toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentId: comment!.id } }]);
  });

  it.each(["workspace_busy", "agent_directory_busy", "ai_connection_busy", "ai_connection_pool_wait", "runner_revision_wait", "storage_unavailable_wait", "successive waits", "ready todo", "person", "wrong source"])("checks the stop's receipt chain: %s", async path => {
    const f = await seed();
    const db = ctx.db;
    const app = routeApp(db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    const unblockDescriptor = { owner: "board", action: "Wait for signature" };
    await request(app).patch(`/api/issues/${f.cId}`).send({ blockedByIssueIds: [], unblockDescriptor }).expect(200);
    await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + HOUR),
      ...(path === "ready todo" && { status: "todo", unblockDescriptor: null }) }).where(eq(issues.id, f.cId));
    await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const before = await f.issue(f.cId);
    if (path !== "ready todo") {
      const retry = await scheduleNoticeRetry(db, f.companyId, f.cId,
        path.endsWith("_busy") || path.endsWith("_wait") ? path : "workspace_busy");
      if (path === "successive waits") await scheduleNoticeRetry(db, f.companyId, f.cId, "agent_directory_busy");
      if (path === "person") await db.update(agentWakeupRequests).set({ requestedByActorType: "user",
        requestedByActorId: f.userId, reason: "task_retry" }).where(eq(agentWakeupRequests.id, retry.wakeupRequestId!));
      if (path === "wrong source") await db.update(agentWakeupRequests).set({ requestedByActorId: "independent" })
        .where(eq(agentWakeupRequests.runId, retry.retryOfRunId!));
    }
    await drain(f, f.cAgentId);
    const [comment] = await f.comments(f.cId);
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId));
    expect(runs.filter(r => r.status === "succeeded").map(r => r.contextSnapshot?.wakeCommentId)).toEqual([comment!.id]);
    expect(await f.issue(f.cId)).toMatchObject(["person", "wrong source"].includes(path)
      ? { status: "in_progress" } : path === "ready todo" ? { status: "todo" }
        : { status: "blocked", unblockDescriptor, blockedTransitionAt: before!.blockedTransitionAt });
  });

  it.each(["passed over", "refused", "immediate repair", "new work"])("binds a system continuation without a scheduled retry: %s", async path => {
    const f = await seed();
    const db = ctx.db, worker = heartbeatService(db), app = routeApp(db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    const unblockDescriptor = { owner: "board", action: "Wait for signature" };
    await request(app).patch(`/api/issues/${f.cId}`).send({ blockedByIssueIds: [], unblockDescriptor }).expect(200);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const status = path === "new work" ? "succeeded" : path === "passed over" ? "cancelled" : "failed";
    const [source] = await db.update(heartbeatRuns).set({ status, finishedAt: new Date() })
      .where(eq(heartbeatRuns.issueId, f.cId)).returning();
    await db.update(agentWakeupRequests).set({ status: status === "succeeded" ? "completed" : status, finishedAt: new Date() })
      .where(eq(agentWakeupRequests.id, source!.wakeupRequestId!));
    await db.update(issues).set({ executionRunId: null, monitorNextCheckAt: new Date(Date.now() + HOUR) }).where(eq(issues.id, f.cId));
    // These are the two direct system admission shapes. Neither used to
    // persist a retry link. A later independent check is not a redelivery.
    const repair = path === "immediate repair";
    const reason = repair ? "issue_disposition_repair" : "issue_continuation_needed";
    const next = await worker.wakeup(f.cAgentId, { source: "automation", triggerDetail: "system", reason,
      requestedByActorType: "system", requestedByActorId: null,
      payload: { issueId: f.cId, ...(repair ? { retryOfRunId: source!.id } : { mutation: "assigned_work_invariant" }) },
      contextSnapshot: { issueId: f.cId, taskId: f.cId, wakeReason: reason,
        ...(repair ? { source: "issue.deliberate_wait_disposition_repair", retryOfRunId: source!.id, retryReason: reason }
          : { source: "issue.assigned_work_invariant", previousRunId: source!.id,
            ...(path === "passed over" ? { replacesStalledRunId: source!.id } : {}) }) } });
    expect(next).toBeTruthy();
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, next!.id));
    if (path === "new work") {
      expect(receipt?.payload?.deliveryMode).toBeUndefined();
      return;
    }
    expect(receipt?.payload?.deliveryMode).toBe("notice_only");
    expect(next!.retryOfRunId).toBe(source!.id);
    await expect(issueService(db).checkout(f.cId, f.cAgentId, ["blocked"], next!.id)).rejects.toThrow("checkout conflict");
    expect(await f.issue(f.cId)).toMatchObject({ status: "blocked", unblockDescriptor });
  });

  it.each(["workspace_busy", "ai_connection_busy", "ai then workspace"])("keeps a person's Retry separate from a waiting notice: %s", async path => {
    const f = await seed();
    const db = ctx.db, worker = heartbeatService(db), app = routeApp(db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    if (path === "workspace_busy") await request(app).patch(`/api/issues/${f.cId}`).send({ blockedByIssueIds: [],
      unblockDescriptor: { owner: "board", action: "Wait for signature" } }).expect(200);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const retry = await scheduleNoticeRetry(db, f.companyId, f.cId, path === "workspace_busy" ? path : "ai_connection_busy", false);
    // The process adapter exits without a disposition. A monitor owns that
    // separate repair so the only two turns here are the notice and the click.
    await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + HOUR) }).where(eq(issues.id, f.cId));
    const click = { idempotencyKey: randomUUID(), observedRunId: retry.id };
    const response = await request(app).post(`/api/issues/${f.cId}/retry`).send(click).expect(202);
    expect(response.body.accepted).toBe(true);
    const requestId = response.body.requestId;
    const receipt = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))[0]!;
    expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", reason: "task_retry", runId: null,
      requestedByActorType: "user", requestedByActorId: f.userId });
    expect(await createRunDispatch(db).promoteScheduledRetry({ companyId: f.companyId, runId: retry.id,
      now: retry.scheduledRetryAt! })).toMatchObject({ outcome: "promoted" });
    if (path === "ai then workspace") await scheduleNoticeRetry(db, f.companyId, f.cId, "workspace_busy");
    await drain(f, f.cAgentId);
    if (path !== "workspace_busy") {
      await worker.resumeTaskRetry(f.companyId, requestId);
      expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      // Clear only the dependency gate, without manufacturing a competing status wake.
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.wId));
    }
    await worker.resumeTaskRetry(f.companyId, requestId);
    await drain(f, f.cAgentId);
    const turns = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.cId), eq(heartbeatRuns.status, "succeeded")));
    expect(turns).toHaveLength(2);
    const [notice] = turns.filter(r => r.contextSnapshot?.stopRelay === true);
    expect(notice).toBeDefined();
    const [noticeWake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, notice!.wakeupRequestId!));
    expect(noticeWake?.payload?.deliveryMode).toBe("notice_only");
    const person = await receipt();
    expect(person.runId).toBeTruthy();
    expect(person.runId).not.toBe(notice!.id);
    expect(turns.find(r => r.id === person.runId)?.contextSnapshot?.taskRetryRequestId).toBe(requestId);
  });

  it.each(["PATCH", "board cap", "parent cap", "pool then workspace", "revision then storage"])("delivers through AI contention with the edge still open: %s", async path => {
    const db = ctx.db;
    const f = await seed({ withRefusalRun: true, parent: path === "parent cap" });
    const chained = path.includes(" then ");
    if (path === "PATCH" || chained) await request(routeApp(db, f.actor, issueRoutes)).patch(`/api/issues/${f.wId}`)
      .send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Check the stop" } }).expect(200);
    else {
      await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
      await f.check();
    }
    const worker = heartbeatService(db);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const [notice] = await f.comments(f.cId);
    const first = await scheduleNoticeRetry(db, f.companyId, f.cId, path === "pool then workspace" ? "ai_connection_pool_wait"
      : path === "revision then storage" ? "runner_revision_wait" : "ai_connection_busy");
    const retry = chained ? await scheduleNoticeRetry(db, f.companyId, f.cId,
      path === "pool then workspace" ? "workspace_busy" : "storage_unavailable_wait") : first;
    await drain(f, f.cAgentId);
    await db.update(agentWakeupRequests).set({ requestedAt: new Date(Date.now() - HOUR) }).where(eq(agentWakeupRequests.agentId, f.cAgentId));
    await wakeWaitersOfStalledIssues(db, worker.wakeup, { companyId: f.companyId });
    await drain(f, f.cAgentId);
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId));
    expect(runs.filter(run => run.status === "succeeded")).toMatchObject([{ id: retry.id, contextSnapshot: {
      wakeCommentId: notice!.id, dependencyBlockedInteraction: true } }]);
    expect(runs).toHaveLength(chained ? 3 : 2);
    expect((await f.issue(f.cId))?.status).toBe("blocked");
    expect(JSON.stringify(runs)).not.toContain(f.wId);
  });

  it.each(["checkout", "response_wake", "retry checkout", "retry response_wake", "PATCH status", "retry PATCH descriptor", "PATCH edge"])("preserves the board's replacement instruction through %s", async path => {
    const f = await seed();
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    await request(app).patch(`/api/issues/${f.cId}`).send({ blockedByIssueIds: [],
      unblockDescriptor: { owner: "board", action: "Wait for signature" } }).expect(200);
    await acknowledgeBlockedNotice(ctx.db, f.companyId, f.cId, path.replace("retry ", ""), path.startsWith("retry ") ? "workspace_busy" : undefined);
  });

  it.each(["person", "independent agent"])("allows an independent instruction update: %s", async actor => {
    const f = await seed();
    const db = ctx.db, board = routeApp(db, f.actor, issueRoutes);
    await request(board).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    await request(board).patch(`/api/issues/${f.cId}`).send({ blockedByIssueIds: [],
      unblockDescriptor: { owner: "board", action: "Wait for signature" } }).expect(200);
    await acknowledgeBlockedNotice(db, f.companyId, f.cId, "PATCH status");
    const ownRun = randomUUID();
    if (actor !== "person") await db.insert(heartbeatRuns).values({ id: ownRun, companyId: f.companyId,
      agentId: f.parentAgentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    const app = actor === "person" ? board : agentIssueApp(db, f.companyId, f.parentAgentId, ownRun);
    const unblockDescriptor = { owner: actor === "person" ? "board" : { agentId: f.parentAgentId }, action: "Check signature" };
    const response = await request(app).patch(`/api/issues/${f.cId}`).send({ unblockDescriptor });
    expect(response.status, response.body.error).toBe(200);
    expect(await f.issue(f.cId)).toMatchObject({ status: "blocked", unblockDescriptor });
  });

  it("keeps the parent-only second refusal private even if a dependency is added before the cap", async () => {
    const f = await seed({ parent: true, withRefusalRun: true });
    await ctx.db.update(issues).set({ visibility: "private", privacyRootIssueId: f.wId }).where(eq(issues.id, f.wId));
    await ctx.db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + HOUR) }).where(eq(issues.id, f.parentId!));
    await f.priorAttempts(1, 20 * 60_000);
    await f.check();
    await drain(f, f.parentAgentId);
    await ctx.db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.wId, relatedIssueId: f.parentId!, type: "blocks" });
    await f.priorAttempts(CONTINUATION_CAP - 2, 30 * 60_000);
    await f.check(new Date(Date.now() + 6 * 60_000));
    await drain(f, f.parentAgentId);
    const comments = await f.comments(f.parentId!);
    const turns = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId!));
    expect(comments).toHaveLength(2);
    expect(turns.map(r => r.contextSnapshot?.wakeCommentId).sort()).toEqual(comments.map(c => c.id).sort());
    const visible = JSON.stringify([comments, await f.wakes(f.parentAgentId), turns,
      await ctx.db.select().from(activityLog).where(eq(activityLog.entityId, f.parentId!))]);
    for (const field of [f.wIdentifier, f.wId, f.wAgentId, raw, "childStatus", "band "]) expect(visible.includes(field), field).toBe(false);
  });

  it.each(["unassigned", "denied", "parent unassigned", "parent denied"])("creates the first generic cap notice when a waiter becomes eligible: %s", async path => {
    const parent = path.startsWith("parent");
    const f = await seed({ parent, withRefusalRun: true, dependents: [{ assigned: !path.endsWith("unassigned") }] });
    const membership = and(eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, f.userId));
    if (path.endsWith("denied")) await ctx.db.update(companyMemberships).set({ status: "suspended" }).where(membership);
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    expect(await f.wakes(f.cAgentId)).toEqual([]);
    await ctx.db.update(issues).set({ assigneeAgentId: f.cAgentId }).where(eq(issues.id, f.cId));
    await ctx.db.update(companyMemberships).set({ status: "active" }).where(membership);
    if (parent) await f.check(new Date(Date.now() + 2 * HOUR)); // a seventh refusal is not another cap
    const sweep = () => wakeWaitersOfStalledIssues(ctx.db, heartbeatService(ctx.db).wakeup, { companyId: f.companyId });
    await Promise.all([sweep(), sweep()]);
    await drain(f, f.cAgentId);
    const comments = await f.comments(f.cId);
    const turns = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId));
    expect(comments).toMatchObject([{ body: lockedNotice, clientRequestId: expect.stringMatching(opaqueKey) }]);
    expect(turns.map(r => r.contextSnapshot?.wakeCommentId)).toEqual([comments[0]!.id]);
    const visible = JSON.stringify([turns, await f.wakes(f.cAgentId), await ctx.db.select().from(activityLog).where(eq(activityLog.entityId, f.cId))]);
    for (const field of [f.wId, f.wAgentId, f.wIdentifier, raw]) expect(visible).not.toContain(field);
  });

  it("parks a paused subtree's cap notice until release without creating more skipped receipts", async () => {
    const f = await seed({ withRefusalRun: true });
    const trees = issueTreeControlService(ctx.db);
    const actor = { actorType: "user" as const, actorId: f.userId, userId: f.userId };
    const { hold } = await trees.createHold(f.companyId, f.cId, { mode: "pause", reason: "Wait", actor });
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    const sweep = () => wakeWaitersOfStalledIssues(ctx.db, heartbeatService(ctx.db).wakeup, { companyId: f.companyId });
    await drain(f, f.cAgentId);
    const attempts = (await f.wakes(f.cAgentId)).length;
    for (let index = 0; index < 3; index++) {
      await ctx.db.update(agentWakeupRequests).set({ requestedAt: new Date(Date.now() - HOUR) }).where(eq(agentWakeupRequests.agentId, f.cAgentId));
      await sweep();
      await drain(f, f.cAgentId);
    }
    expect((await f.wakes(f.cAgentId)).length).toBe(attempts);
    await trees.releaseHold(f.companyId, f.cId, hold.id, { actor });
    await sweep();
    await drain(f, f.cAgentId);
    const [comment] = await f.comments(f.cId);
    expect(await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId)))
      .toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentId: comment!.id } }]);
  });

  it.each(["timed_out", "failed", "cancelled"])("bounds and reports %s cap deliveries once", async status => {
    const f = await seed({ withRefusalRun: true });
    const db = ctx.db, worker = heartbeatService(db);
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    const sweep = () => wakeWaitersOfStalledIssues(db, worker.wakeup, { companyId: f.companyId });
    for (let attempt = 0; attempt < 3; attempt++) {
      await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
      const past = new Date(Date.now() - HOUR);
      const [turn] = await db.update(heartbeatRuns).set({ status, startedAt: past, finishedAt: past }).where(and(
        eq(heartbeatRuns.issueId, f.cId), eq(heartbeatRuns.status, "queued"))).returning();
      expect(turn?.contextSnapshot?.stopRelay).toBe(true);
      await db.update(agentWakeupRequests).set({ status, finishedAt: past }).where(eq(agentWakeupRequests.id, turn!.wakeupRequestId!));
      await db.update(agentWakeupRequests).set({ requestedAt: past }).where(eq(agentWakeupRequests.agentId, f.cAgentId));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.cId));
      await Promise.all([sweep(), sweep()]);
    }
    expect((await sweep()).failed).toBe(0);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId))).toHaveLength(3);
    const reports = await db.select().from(activityLog).where(and(eq(activityLog.entityId, f.cId),
      eq(activityLog.action, "issue.stop_notice_delivery_exhausted")));
    expect(reports).toHaveLength(1);
    expect(JSON.stringify(reports)).not.toContain(f.wId);
  });

  it("delivers the sixth notice to a late waiter after the hourly window and parent handoff", async () => {
    const f = await seed({ parent: true, withRefusalRun: true, dependents: [{ assigned: false }] });
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    expect(await f.comments(f.cId)).toEqual([]);
    await ctx.db.update(issues).set({ assigneeAgentId: f.cAgentId }).where(eq(issues.id, f.cId));
    await ctx.db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, f.parentId!));
    await f.check(new Date(Date.now() + 2 * HOUR));
    await drain(f, f.cAgentId);
    await f.check(new Date(Date.now() + 4 * HOUR));
    await drain(f, f.cAgentId);
    expect(await f.comments(f.cId)).toMatchObject([{ body: lockedNotice }]);
    expect(await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId))).toMatchObject([{ status: "succeeded" }]);
  });

  it("does not send a second notice when the same cap passes from the parent to the board", async () => {
    const f = await seed({ parent: true, withRefusalRun: true });
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    await drain(f, f.cAgentId);
    await ctx.db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, f.parentId!));
    await f.check(new Date(Date.now() + 6 * 60_000));
    await wakeWaitersOfStalledIssues(ctx.db, heartbeatService(ctx.db).wakeup, { companyId: f.companyId });
    await drain(f, f.cAgentId);
    expect(await f.comments(f.cId)).toHaveLength(1);
    expect(await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId))).toHaveLength(1);
  });

  it("a completed resource retry stays delivered across reassignment", async () => {
    const db = ctx.db;
    const f = await seed({ withRefusalRun: true });
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    const worker = heartbeatService(db);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    await scheduleNoticeRetry(db, f.companyId, f.cId, "agent_directory_busy");
    await drain(f, f.cAgentId);
    await db.update(issues).set({ assigneeAgentId: f.parentAgentId }).where(eq(issues.id, f.cId));
    await db.update(agentWakeupRequests).set({ requestedAt: new Date(Date.now() - HOUR) }).where(eq(agentWakeupRequests.agentId, f.cAgentId));
    await wakeWaitersOfStalledIssues(db, worker.wakeup, { companyId: f.companyId });
    await drain(f, f.parentAgentId);
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId));
    expect(runs.map(r => r.status).sort()).toEqual(["cancelled", "succeeded"]);
  });

  it.each(["failed setup", "skipped", "parent failed setup", "parent skipped"])("retries only the generic cap comment after %s", async failure => {
    const parent = failure.startsWith("parent");
    const f = await seed({ parent, withRefusalRun: true });
    const db = ctx.db;
    const agent = eq(agents.id, f.cAgentId);
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId));
    const sweep = async () => {
      if (parent) await f.check(new Date(Date.now() + 6 * 60_000));
      return wakeWaitersOfStalledIssues(db, heartbeatService(db).wakeup, { companyId: f.companyId });
    };
    await db.update(agents).set(failure.endsWith("skipped") ? { runtimeConfig: { heartbeat: { wakeOnDemand: false } } }
      : { adapterConfig: { command: `missing-${randomUUID()}` } }).where(agent);
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    await drain(f, f.cAgentId);
    const [comment] = await f.comments(f.cId);
    expect(comment!.body).toBe(lockedNotice);
    expect((await runs()).map(r => r.status)).toEqual(failure.endsWith("skipped") ? [] : ["failed"]);
    expect((await f.wakes(f.cAgentId)).find(w => w.requestedByActorId === "native-status-committer")?.status)
      .toBe(failure.endsWith("skipped") ? "skipped" : "coalesced");
    await db.update(agents).set({ adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(agent);
    expect((await sweep()).woken).toBe(0);
    const past = new Date(Date.now() - 11 * 60_000);
    await db.update(agentWakeupRequests).set({ requestedAt: past }).where(eq(agentWakeupRequests.agentId, f.cAgentId));
    await db.update(heartbeatRuns).set({ finishedAt: past }).where(eq(heartbeatRuns.issueId, f.cId));
    await Promise.all([sweep(), sweep()]);
    await drain(f, f.cAgentId);
    await sweep();
    await drain(f, f.cAgentId);
    expect((await runs()).filter(r => r.status === "succeeded").map(r => [r.contextSnapshot?.wakeCommentId,
      r.contextSnapshot?.stopRelay, r.contextSnapshot?.dependencyStop])).toEqual([[comment!.id, true, true]]);
    expect(await f.comments(f.cId)).toHaveLength(1);
    expect(await f.wakes(f.cAgentId, "issue_blocker_stalled")).toHaveLength(0);
    const visible = JSON.stringify([await runs(), await f.wakes(f.cAgentId), await db.select().from(activityLog).where(eq(activityLog.entityId, f.cId))]);
    for (const secret of [f.wIdentifier, f.wId, f.wAgentId, raw]) expect(visible).not.toContain(secret);
  });

  it.each(["stall first", "dispatch first"])("the cap and board stall share one notice and turn (%s)", async order => {
    const f = await seed({ withRefusalRun: true });
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    const sweep = () => wakeWaitersOfStalledIssues(ctx.db, heartbeatService(ctx.db).wakeup, { companyId: f.companyId });
    if (order === "stall first") await sweep();
    await drain(f, f.cAgentId);
    await sweep();
    await drain(f, f.cAgentId);
    const comments = await f.comments(f.cId);
    expect(comments).toHaveLength(1);
    const runs = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId));
    expect(runs.map(r => [r.status, r.contextSnapshot?.wakeCommentId])).toEqual([["succeeded", comments[0]!.id]]);
    expect(JSON.stringify(runs)).not.toContain(raw);
    expect(await f.wakes(f.cAgentId, "issue_blocker_stalled")).toEqual([]);
  });

  it.each(["private", "made private before dispatch"])("does not disclose the %s prerequisite through a wider thread", async order => {
    const f = await seed({ withRefusalRun: true });
    const [source] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.wId));
    const restrict = () => ctx.db.update(issues).set({ visibility: "private" }).where(eq(issues.id, f.wId));
    if (order === "private") await restrict();
    await f.priorAttempts(CONTINUATION_CAP, 20 * 60_000);
    await f.check();
    if (order !== "private") await restrict();
    const access = await authorizationService(ctx.db).decide({
      actor: { type: "agent", agentId: f.cAgentId, companyId: f.companyId, onBehalfOfUserId: f.userId },
      action: "issue:read", resource: { type: "issue", companyId: f.companyId, issueId: f.wId, projectId: null,
        parentIssueId: null, assigneeAgentId: f.wAgentId, assigneeUserId: null, status: "blocked" },
    });
    expect(access.allowed).toBe(false);
    await drain(f, f.cAgentId);
    const [comment] = await f.comments(f.cId);
    const activities = await ctx.db.select().from(activityLog).where(eq(activityLog.entityId, f.cId));
    const runs = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId));
    expect(runs).toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentId: comment!.id } }]);
    const visible = JSON.stringify([comment, activities, await f.wakes(f.cAgentId), runs]);
    for (const secret of [f.wIdentifier, f.wId, f.wAgentId, source!.id, raw, "blockerStatus", "band ", "attempt "])
      expect(visible).not.toContain(secret);
  });

  it.each(["reassigned", "lost access"])("rechecks a recipient that %s before the stop was dispatched", async change => {
    const f = await seed();
    await request(routeApp(ctx.db, f.actor, issueRoutes)).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    expect(await f.wakes(f.cAgentId)).toMatchObject([{ status: "queued" }]);
    if (change === "reassigned") await ctx.db.update(issues).set({ assigneeAgentId: f.parentAgentId }).where(eq(issues.id, f.cId));
    else await ctx.db.update(companyMemberships).set({ status: "suspended" }).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, f.userId)));
    await drain(f, f.cAgentId);
    await drain(f, f.cAgentId);
    expect(await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.cId))).toEqual([]);
    expect((await f.wakes(f.cAgentId)).filter(w => w.status === "queued")).toHaveLength(0);
  });

  it("sends one report to a parent even when it also depends on the child", async () => {
    const f = await seed({ lowTrust: true, parent: true });
    await ctx.db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.wId, relatedIssueId: f.parentId!, type: "blocks" });
    await request(routeApp(ctx.db, f.actor, issueRoutes)).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
    await drain(f, f.parentAgentId);
    await drain(f, f.parentAgentId);
    const comments = await f.comments(f.parentId!);
    expect(comments).toHaveLength(1);
    const runs = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId!));
    expect(runs.map(r => [r.status, r.contextSnapshot?.wakeCommentId])).toEqual([["succeeded", comments[0]!.id]]);
    expect(await f.comments(f.cId)).toHaveLength(1);
    expect((await f.wakes(f.cAgentId)).filter(w => w.requestedByActorId === "native-status-committer")).toHaveLength(1);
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
      const context = turns[0]!.contextSnapshot!;
      const prompt = renderPaperclipWakePrompt(context.paperclipWake);
      expect(prompt).toContain(lockedNotice);
      expect(prompt).not.toContain(f.wIdentifier);
      expect(prompt).not.toContain(raw);
      expect(JSON.stringify(context)).not.toContain(raw);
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
      clientRequestId: expect.stringMatching(opaqueKey),
      body: `System relay: [${f.wIdentifier}](/${f.prefix}/issues/${f.wIdentifier}) transitioned to \`blocked\`.`,
    });
    expect(parentComments[0]!.clientRequestId).not.toContain(f.wId);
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
