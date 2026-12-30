import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { assignedWorkSweep, ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/assigned-work-sweep.js";
import { CONTINUATION_CAP } from "../services/recovery/assigned-work-invariant.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const HOUR = 60 * 60_000;
const raw = "Untrusted child text @reader [open](https://example.invalid)";

describe("automatic continuation refusal relay", () => {
  const ctx = useEmbeddedPostgres("continuation-refusal-relay");
  // Keep real admissions observable in the queue, without launching a provider.
  beforeEach(() => { closeProcessRunAdmission(); });
  afterEach(() => { resetProcessRunAdmissionForTests(); });

  async function seed(options: { parent?: boolean; admit?: boolean; neverStarted?: boolean } = {}) {
    const db = ctx.db;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Refusal relay");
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
        runtimeConfig: { heartbeat: { wakeOnDemand: options.admit === true } } },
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
    const priorAttempts = async (count: number, age: number, outcome = "not_started") => {
      for (let index = 0; index < count; index++) {
        const createdAt = new Date(Date.now() - age - index * 60_000);
        await db.insert(activityLog).values({ companyId, actorType: "system", actorId: "system", agentId: childAgentId,
          action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: childId, createdAt,
          details: { outcome, ...(outcome === "not_started" ? { stateKey: `prior-${index}`, refusedAt: createdAt.toISOString() } : {}) } });
      }
    };
    const heartbeat = heartbeatService(db);
    const check = (now = new Date()) => assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup, now: () => now })
      .checkIssue({ companyId, issueId: childId });
    const comments = () => db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, parentId!), eq(issueComments.authorType, "system")));
    const parentWakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, parentAgentId), eq(agentWakeupRequests.reason, "issue_commented")));
    const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, childId), eq(issueRecoveryActions.status, "active")));
    const dispatch = async () => {
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await heartbeat.drainActiveRunExecutions();
    };
    return { companyId, childId, parentId, parentAgentId, childAgentId, actor, identifier, priorAttempts, check, dispatch, comments, parentWakes, holds };
  }

  it("relays a refused child once across repeated checks and keeps a later route stop separate", async () => {
    const f = await seed({ parent: true });
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    const [skipped] = await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.childAgentId));
    expect(skipped).toMatchObject({ status: "skipped", reason: "heartbeat.wakeOnDemand.disabled" });
    expect(await f.comments()).toEqual([]);
    expect(await f.parentWakes()).toEqual([]);
    const second = new Date(Date.now() + 3 * 60_000);
    expect(await f.check(second)).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.check(second)).toMatchObject({ outcome: "waiting_unchanged" });
    const attempts = await ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.entityId, f.childId), eq(activityLog.action, ASSIGNED_WORK_CONTINUED_ACTION)));
    expect(attempts).toHaveLength(2);
    expect(attempts.every(row => row.details?.outcome === "not_started")).toBe(true);
    expect(await f.comments()).toHaveLength(1);
    expect(await f.parentWakes()).toMatchObject([{ source: "automation", status: "queued", payload: { issueId: f.parentId } }]);
    await f.dispatch();
    await f.dispatch();
    const linked = (await f.parentWakes()).filter(row => row.runId && row.requestedByActorId !== "native-status-committer");
    expect(linked).toHaveLength(1);
    // Let the parent's local process finish. A later stop is its own episode,
    // not a comment coalesced with the first queued run.
    const heartbeat = heartbeatService(ctx.db);
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.parentAgentId);
    await heartbeat.drainActiveRunExecutions();
    closeProcessRunAdmission();
    const [delivered] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, linked[0]!.runId!));
    expect(delivered?.startedAt).toBeInstanceOf(Date);
    expect(delivered?.status).toBe("succeeded");
    expect(JSON.stringify(delivered?.contextSnapshot)).not.toContain(raw);
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.childId}`).send({ status: "blocked", comment: raw,
      unblockDescriptor: { owner: "board", action: "Check the stop" } }).expect(200);
    const comments = await f.comments();
    expect(comments).toHaveLength(2);
    const stops = comments.filter(row => row.body.includes("transitioned to `blocked`"));
    expect(stops).toHaveLength(1);
    expect(comments.every(row => row.body.includes(f.identifier))).toBe(true);
    // The route can coalesce a stop with a queued run. Count deliveries by
    // their comment IDs, not by the possibly coalesced reason or outbox row.
    await vi.waitFor(async () => {
      const wakes = await ctx.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.parentAgentId)));
      const deliveries = wakes.filter(wake => wake.requestedByActorId !== "native-status-committer" && wake.payload?.commentId);
      expect(deliveries).toHaveLength(2);
      expect(deliveries.find(wake => wake.requestedByActorId === "issue_stop_relay")?.payload?.commentId).toBe(stops[0]!.id);
      expect(deliveries.map(wake => wake.payload?.commentId).sort()).toEqual(comments.map(row => row.id).sort());
      expect(JSON.stringify([comments, wakes])).not.toContain(raw);
    }, { timeout: 5_000 });
  });

  it.each(["agent", "board"] as const)("follows two assignee changes before dispatch to the current %s, once", async target => {
    const f = await seed({ parent: true });
    await f.priorAttempts(CONTINUATION_CAP - 1, 20 * 60_000);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    const [comment] = await f.comments();
    expect(comment).toBeDefined();
    const reassign = async (name: string | null) => {
      const assigneeAgentId = name ? randomUUID() : null;
      if (assigneeAgentId) await ctx.db.insert(agents).values({ id: assigneeAgentId, companyId: f.companyId,
        name: name!, adapterType: "process", status: "idle", adapterConfig: { command: "true" } });
      await ctx.db.update(issues).set({ assigneeAgentId }).where(eq(issues.id, f.parentId!));
      return assigneeAgentId;
    };
    const race = async () => {
      const other = heartbeatService(ctx.db);
      await Promise.all([f.dispatch(), other.dispatchPendingNativeStatusWakeups({ companyId: f.companyId })]);
      await other.drainActiveRunExecutions();
    };
    const second = await reassign("Second");
    await f.dispatch();
    const pending = await ctx.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "queued"),
      eq(agentWakeupRequests.reason, "issue_commented")));
    expect(pending.map(wake => wake.agentId)).toEqual([second]);
    const last = await reassign(target === "agent" ? "Third" : null);
    await race();
    await race();
    await f.check(new Date(Date.now() + 6 * 60_000));
    await f.dispatch();
    expect((await f.comments()).map(row => row.id)).toEqual([comment!.id]);
    const runs = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId!));
    expect(runs.map(run => run.agentId)).toEqual(last ? [last] : []);
    if (last) {
      expect(runs[0]!.contextSnapshot?.wakeCommentId).toBe(comment!.id);
      expect(await f.holds()).toEqual([]);
    } else {
      expect(await f.holds()).toMatchObject([{ ownerType: "board", kind: "stranded_assigned_issue" }]);
    }
  });

  it("relays at the cap once and waits for the next band's second refusal", async () => {
    const f = await seed({ parent: true });
    await f.priorAttempts(CONTINUATION_CAP - 1, 20 * 60_000);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.check(new Date(Date.now() + 3 * 60_000))).toMatchObject({ outcome: "deferred_cap" });
    expect(await f.holds()).toEqual([]);
    expect(await f.comments()).toHaveLength(1);
    expect(await f.parentWakes()).toHaveLength(1);
    expect(await f.check(new Date(Date.now() + 2 * HOUR))).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.comments()).toHaveLength(1);
    expect(await f.check(new Date(Date.now() + 2 * HOUR + 5 * 60_000))).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.comments()).toHaveLength(2);
    expect(await f.parentWakes()).toHaveLength(2);
    expect(new Set((await f.parentWakes()).map(wake => wake.idempotencyKey)).size).toBe(2);
  });

  it("excludes refusals before the latest run when counting the current episode", async () => {
    const f = await seed({ parent: true });
    await f.priorAttempts(1, 4 * HOUR);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.comments()).toEqual([]);
    expect(await f.parentWakes()).toEqual([]);
  });

  it("hands exhausted refusals without a parent to the board once", async () => {
    const f = await seed();
    await f.priorAttempts(CONTINUATION_CAP - 1, 20 * 60_000);
    expect(await f.holds()).toEqual([]);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.holds()).toHaveLength(1);
    await f.check(new Date(Date.now() + 6 * 60_000));
    expect(await ctx.db.select().from(issues).where(eq(issues.id, f.childId))).toMatchObject([{ status: "blocked" }]);
    expect(await f.holds()).toMatchObject([{ ownerType: "board", kind: "stranded_assigned_issue" }]);
    const feed = await attentionService(ctx.db).list(f.companyId, { all: true, allowUnscopedAll: true });
    expect(feed.items.some(item => item.sourceKind === "recovery_action" && item.subject.metadata?.sourceIssueId === f.childId)).toBe(true);
    expect(await f.parentWakes()).toHaveLength(0);
    // A resolution must survive a later pass over the very same cap.
    await ctx.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() })
      .where(eq(issueRecoveryActions.sourceIssueId, f.childId));
    await ctx.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.childId));
    await f.check(new Date(Date.now() + 10 * 60_000));
    expect(await f.holds()).toEqual([]);
  });

  it.each([
    ["done", { status: "done" }],
    ["cancelled", { status: "cancelled" }],
    ["without an agent", { assigneeAgentId: null }],
  ] as const)("hands exhaustion to the board once when the parent is %s", async (_name, change) => {
    const f = await seed({ parent: true });
    await ctx.db.update(issues).set(change).where(eq(issues.id, f.parentId!));
    await f.priorAttempts(CONTINUATION_CAP - 1, 20 * 60_000);
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    await f.check(new Date(Date.now() + 6 * 60_000));
    expect(await f.comments()).toEqual([]);
    expect(await f.parentWakes()).toEqual([]);
    expect(await f.holds()).toMatchObject([{ ownerType: "board", kind: "stranded_assigned_issue" }]);
    expect(await ctx.db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.childId)))
      .toEqual([{ status: "blocked" }]);
  });

  it.each([false, true])("relays after the sweep restores a block with no hold (never started: %s)", async neverStarted => {
    const f = await seed({ parent: true, neverStarted });
    await ctx.db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(Date.now() - HOUR) })
      .where(eq(issues.id, f.childId));
    expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
    expect(await f.comments()).toEqual([]);
    expect(await f.check(new Date(Date.now() + 5 * 60_000))).toMatchObject({ outcome: "enqueue_refused" });
    expect(await ctx.db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.childId)))
      .toEqual([{ status: "blocked" }]);
    expect(await f.holds()).toEqual([]);
    expect(await f.comments()).toHaveLength(1);
    expect(await f.parentWakes()).toHaveLength(1);
  });

  it("does not count admitted runs as a band of refusals", async () => {
    const f = await seed();
    await f.priorAttempts(1, 2 * HOUR);
    await f.priorAttempts(CONTINUATION_CAP, 5 * 60_000, "queued");
    expect(await f.check()).toMatchObject({ outcome: "deferred_cap" });
    expect(await f.holds()).toEqual([]);
  });

  it("does not relay when the continuation starts normally", async () => {
    const f = await seed({ parent: true, admit: true });
    expect(await f.check()).toMatchObject({ outcome: "repaired" });
    expect(await f.comments()).toHaveLength(0);
    expect(await f.holds()).toEqual([]);
  });
});
