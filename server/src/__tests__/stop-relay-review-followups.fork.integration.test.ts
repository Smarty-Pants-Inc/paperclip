import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships,
  heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { assignedWorkSweep, ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/assigned-work-sweep.js";
import { CONTINUATION_CAP } from "../services/recovery/assigned-work-invariant.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const HOUR = 60 * 60_000;
const childNotice = "A child task needs attention. Check this task's children.";
const raw = "Untrusted task text @reader [open](https://example.invalid)";

describe("stop relay review follow-ups", () => {
  const ctx = useEmbeddedPostgres("stop-relay-review-followups");
  // Keep real admissions observable in the queue, without launching a provider.
  beforeEach(() => { closeProcessRunAdmission(); });
  afterEach(() => { resetProcessRunAdmissionForTests(); });

  async function seedRefusal(options: { parent?: boolean; neverStarted?: boolean } = {}) {
    const db = ctx.db;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Refusal follow-up");
    await db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    const childAgentId = randomUUID(), parentAgentId = randomUUID(), childId = randomUUID();
    const parentId = options.parent ? randomUUID() : null;
    const identifier = `T${companyId.slice(0, 7).toUpperCase()}-2`;
    const at = new Date(Date.now() - 3 * HOUR);
    const trustBoundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId, rootIssueId: childId, issueIds: [childId] };
    await db.insert(agents).values([
      { id: childAgentId, companyId, name: "Builder", adapterType: "paperclip_runner", status: "idle",
        permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary } },
        runtimeConfig: { heartbeat: { wakeOnDemand: false } } },
      { id: parentAgentId, companyId, name: "Lead", adapterType: "process", status: "idle", adapterConfig: { command: "true" } },
    ]);
    if (parentId) await db.insert(issues).values({ id: parentId, companyId, title: "Parent",
      status: "in_progress", assigneeAgentId: parentAgentId, responsibleUserId: userId });
    await db.insert(issues).values({ id: childId, parentId, companyId, title: raw, description: raw, identifier,
      status: "in_progress", assigneeAgentId: childAgentId, responsibleUserId: userId, createdAt: at, updatedAt: at });
    if (!options.neverStarted) await db.insert(heartbeatRuns).values({ companyId, agentId: childAgentId, issueId: childId,
      invocationSource: "on_demand", status: "failed", error: raw, errorCode: "controller_lease_lost", livenessState: "failed",
      startedAt: at, finishedAt: at, contextSnapshot: { issueId: childId, taskId: childId }, createdAt: at });
    await db.insert(issueComments).values({ companyId, issueId: childId, authorType: "agent", authorAgentId: childAgentId,
      body: raw, createdAt: at });
    const priorAttempts = async (count: number, age: number, episode?: string) => {
      for (let index = 0; index < count; index++) {
        const createdAt = new Date(Date.now() - age - index * 60_000);
        await db.insert(activityLog).values({ companyId, actorType: "system", actorId: "system", agentId: childAgentId,
          action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: childId, createdAt,
          details: { outcome: "not_started", stateKey: `prior-${index}`, refusedAt: createdAt.toISOString(),
            ...(episode ? { refusalEpisode: episode } : {}) } });
      }
    };
    const heartbeat = heartbeatService(db);
    const check = (now = new Date()) => assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup, now: () => now })
      .checkIssue({ companyId, issueId: childId });
    const dispatches = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, parentAgentId)));
    const commentsFor = (recipientId: string) => db.select().from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, recipientId), eq(issueComments.authorType, "system")));
    const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, childId), eq(issueRecoveryActions.status, "active")));
    const allHolds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, childId))).orderBy(asc(issueRecoveryActions.createdAt), asc(issueRecoveryActions.id));
    return { companyId, actor, userId, childId, parentId, parentAgentId, childAgentId, priorAttempts, check,
      dispatches, commentsFor, holds, allHolds };
  }

  it("gives a new parent its own refusal replay key after a reparent", async () => {
    const f = await seedRefusal({ parent: true });
    const db = ctx.db;
    const secondParentId = randomUUID();
    const secondParentAgentId = randomUUID();
    await db.insert(agents).values({ id: secondParentAgentId, companyId: f.companyId, name: "Next lead",
      adapterType: "process", status: "idle", adapterConfig: { command: "true" } });
    await db.insert(issues).values({ id: secondParentId, companyId: f.companyId, title: "Next parent",
      status: "in_progress", assigneeAgentId: secondParentAgentId, responsibleUserId: f.userId });
    await f.priorAttempts(CONTINUATION_CAP - 1, 20 * 60_000);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    const [firstNotice] = await f.commentsFor(f.parentId!);
    expect(firstNotice!.body).toBe(childNotice);
    const firstKey = firstNotice!.clientRequestId;
    expect(firstKey).toBeTruthy();
    const firstWake = (await f.dispatches()).find(row => row.idempotencyKey === firstKey);
    expect(firstWake).toMatchObject({ status: "queued" });

    const app = routeApp(db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.childId}`).send({ parentId: secondParentId }).expect(200);
    expect(await f.check(new Date(Date.now() + 3 * 60_000))).toMatchObject({ outcome: "deferred_cap" });

    const secondNotices = await f.commentsFor(secondParentId);
    expect(secondNotices).toHaveLength(1);
    expect(secondNotices[0]!.body).toBe(childNotice);
    expect(secondNotices[0]!.clientRequestId).toBeTruthy();
    expect(secondNotices[0]!.clientRequestId).not.toBe(firstKey);
    const secondWakes = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, secondParentAgentId),
      eq(agentWakeupRequests.reason, "issue_commented")));
    expect(secondWakes).toHaveLength(1);
    expect(secondWakes[0]).toMatchObject({ status: "queued", idempotencyKey: secondNotices[0]!.clientRequestId });
  });

  it.each(["restored", "legacy refusals", "reassigned", "new run"])("counts a never-started handoff across a board restore: %s", async path => {
    const f = await seedRefusal({ parent: true, neverStarted: true });
    const db = ctx.db;
    const initialEpisode = `${f.childAgentId}:unstarted:0`;
    await f.priorAttempts(CONTINUATION_CAP - 1, 20 * 60_000, path === "legacy refusals" ? undefined : initialEpisode);
    const t0 = Date.now();
    expect(await f.check(new Date(t0))).toMatchObject({ outcome: "enqueue_refused" });
    const parentNotices = await f.commentsFor(f.parentId!);
    expect(parentNotices).toHaveLength(1);
    expect(parentNotices[0]!.body).toBe(childNotice);
    expect(await f.holds()).toEqual([]);

    await db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, f.parentId!));
    const tHandoff = t0 + 3 * 60_000;
    expect(await f.check(new Date(tHandoff))).toMatchObject({ outcome: "deferred_cap" });
    const [firstHold] = await f.holds();
    expect(firstHold).toMatchObject({ ownerType: "board", kind: "stranded_assigned_issue", cause: "automatic_continuation_refused" });
    expect(firstHold!.evidence).toMatchObject({ band: 1, attempt: CONTINUATION_CAP });

    // The restore route admits To do, not a direct write to In progress.
    const response = await request(routeApp(db, f.actor, issueRoutes))
      .post(`/api/issues/${f.childId}/recovery-actions/resolve`)
      .send({ actionId: firstHold!.id, outcome: "restored", sourceIssueStatus: "todo" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await f.holds()).toEqual([]);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.childId))).toEqual([]);

    expect((await f.allHolds())[0]).toMatchObject({ status: "resolved", outcome: "handed_back" });
    if (path === "reassigned") {
      // Even if the same agent gets the task back, this is a new assignment.
      await db.update(issues).set({ assigneeAgentId: f.parentAgentId }).where(eq(issues.id, f.childId));
      await db.update(issues).set({ assigneeAgentId: f.childAgentId }).where(eq(issues.id, f.childId));
    } else if (path === "new run") {
      const at = new Date();
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.childAgentId, issueId: f.childId,
        invocationSource: "on_demand", status: "failed", errorCode: "controller_lease_lost", livenessState: "failed",
        startedAt: at, finishedAt: at, contextSnapshot: { issueId: f.childId, taskId: f.childId } });
    }

    // The count survives only this hand-off, not a new assignment or run.
    let at = new Date(t0 + 90 * 60_000);
    expect(await f.check(at)).toMatchObject({ outcome: "enqueue_refused" });
    for (let index = 1; index < CONTINUATION_CAP; index++) {
      expect(await f.holds()).toEqual([]);
      at = new Date(at.getTime() + 2 * HOUR);
      expect(await f.check(at)).toMatchObject({ outcome: "enqueue_refused" });
    }
    const holds = await f.allHolds();
    const fresh = path === "reassigned" || path === "new run";
    expect(holds.map(row => (row.evidence as { band?: number } | null)?.band)).toEqual([1, fresh ? 1 : 2]);
  });

  it("settles the PATCH stop intent and delivers no notice when recipient access is revoked", async () => {
    const db = ctx.db;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Dependency stop denial");
    await db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    const [company] = await db.select({ issuePrefix: companies.issuePrefix }).from(companies).where(eq(companies.id, companyId));
    const blockerId = randomUUID(), blockerAgentId = randomUUID();
    const dependentId = randomUUID(), dependentAgentId = randomUUID();
    const at = new Date(Date.now() - 3 * HOUR);
    const trustBoundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId, rootIssueId: blockerId, issueIds: [blockerId] };
    await db.insert(agents).values([
      { id: blockerAgentId, companyId, name: "Blocker", adapterType: "paperclip_runner", status: "idle",
        permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary } },
        runtimeConfig: { heartbeat: { wakeOnDemand: false } } },
      { id: dependentAgentId, companyId, name: "Dependent", adapterType: "process", status: "idle", adapterConfig: { command: "true" } },
    ]);
    await db.insert(issues).values({ id: blockerId, companyId, title: raw, description: raw,
      identifier: `${company!.issuePrefix}-2`, status: "in_progress", assigneeAgentId: blockerAgentId, responsibleUserId: userId,
      createdAt: at, updatedAt: at });
    await db.insert(issues).values({ id: dependentId, companyId, title: "Dependent", identifier: `${company!.issuePrefix}-10`,
      status: "blocked", assigneeAgentId: dependentAgentId, responsibleUserId: userId, blockedTransitionAt: at });
    await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: dependentId, type: "blocks" });

    const app = routeApp(db, actor, issueRoutes);
    await request(app).patch(`/api/issues/${blockerId}`).send({ status: "cancelled" }).expect(200);
    const [comment] = await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, dependentId), eq(issueComments.authorType, "system")));
    expect(comment).toMatchObject({ clientRequestId: expect.stringMatching(/^dependency-stop:[0-9a-f]{64}$/) });
    const stopKey = comment!.clientRequestId!;
    expect(await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, stopKey)))).toMatchObject([
      { status: "queued", reason: "issue_commented", requestedByActorId: "native-status-committer" },
    ]);

    await db.update(companyMemberships).set({ status: "suspended" }).where(and(
      eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
    const heartbeat = heartbeatService(db);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });

    const stopIntents = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, stopKey)));
    expect(stopIntents.length).toBeGreaterThanOrEqual(1);
    expect(stopIntents.every(row => row.status === "skipped" && row.finishedAt instanceof Date)).toBe(true);
    expect(stopIntents.some(row => ["queued", "claimed", "deferred_issue_execution"].includes(row.status))).toBe(false);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, dependentId))).toEqual([]);
  });
});
