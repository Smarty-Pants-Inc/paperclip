import { randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { readdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq, inArray, like } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { assignedWorkSweep, ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/assigned-work-sweep.js";
import { CONTINUATION_CAP } from "../services/recovery/assigned-work-invariant.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const HOUR = 60 * 60_000;
/** The workers hand a wake over within half a minute. */
const WAIT = { timeout: 90_000, interval: 100 };
const RELAY_QUEUES: string[] = [DELIVERY_QUEUES.assignedWorkInvariant, DELIVERY_QUEUES.nativeStatusWakeIntents, DELIVERY_QUEUES.deferredExecutionReceipts];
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

// The same relay after its wake was handed over. The child is stopped and the parent moved by the real route, and two
// servers' own workers do the rest on one database, so nothing here calls a worker or moves a task by hand.
describe("a refusal relay whose parent moves after the handover", () => {
  const ctx = useEmbeddedPostgres("continuation-refusal-relay-moved");
  // Nested, so its workers stop before the database does.
  describe("with two servers at work", () => {
    const servers: Array<{ stop: () => Promise<unknown>; looks: Array<{ began: number; ended?: number }> }> = [];
    const errors: unknown[] = [];
    const gates = mkdtempSync(path.join(tmpdir(), "refusal-relay-gate-"));

    beforeAll(async () => {
      for (let index = 0; index < 2; index++) {
        const heartbeat = heartbeatService(ctx.db);
        const work = createDeliveryWorkCoordinator({ owner: ctx.db, canRun: () => true,
          onError: (error, queue) => { if (RELAY_QUEUES.includes(queue)) errors.push(error); } });
        const looks: (typeof servers)[number]["looks"] = [];
        const register = work.register.bind(work);
        work.register = (queue, task) => register(queue, queue !== DELIVERY_QUEUES.assignedWorkInvariant ? task : { ...task,
          run: async signal => {
            const look: (typeof looks)[number] = { began: Date.now() };
            looks.push(look);
            try { return await task.run(signal); } finally { look.ended = Date.now(); }
          } });
        const passes = [heartbeat.registerResidualRecoveryWork(work, () => true), heartbeat.registerIssueStateRecoveryWork(work, () => true),
          heartbeat.registerDeferredReceiptWork(work, () => true), heartbeat.registerRunDispatchWork(work, () => true),
          heartbeat.registerScheduledRetryCancellationWork(work, () => true)];
        servers.push({ looks, stop: async () => { await work.stop(); await heartbeat.drainActiveRunExecutions(); } });
        await Promise.all(passes.map(pass => pass.ready));
      }
    }, 60_000);
    // Every turn ends before the workers stop, also after a red case.
    afterAll(async () => {
      for (const name of await readdir(gates)) writeFileSync(path.join(gates, name, "open"), "");
      await vi.waitFor(async () => {
        expect(await ctx.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(inArray(heartbeatRuns.status, ["queued", "running"]))).toEqual([]);
      }, WAIT);
      await Promise.all(servers.map(server => server.stop()));
      rmSync(gates, { recursive: true, force: true });
      expect(errors).toEqual([]);
    }, 120_000);

    async function seed() {
      const { companyId, actor, userId } = await seedCompanyWithBoardAccess(ctx.db, "Moved parent");
      await ctx.db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.invalid`,
        createdAt: new Date(), updatedAt: new Date() });
      await ctx.db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
        .where(eq(companies.id, companyId));
      const [lead, next, builder, parentId, childId, otherId] = Array.from({ length: 6 }, () => randomUUID()) as [string, string, string, string, string, string];
      const prefix = `T${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`;
      const at = new Date(Date.now() - 3 * HOUR);
      // Each lead's turn lasts until its gate opens.
      const agent = (id: string, name: string) => ({ id, companyId, name, adapterType: "process", status: "idle",
        adapterConfig: { command: "sh", args: ["-c", `while [ ! -e ${path.join(gates, id, "open")} ]; do sleep 0.05; done`] },
        runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
      for (const id of [lead, next]) mkdirSync(path.join(gates, id));
      await ctx.db.insert(agents).values([agent(lead, "Lead"), agent(next, "Next lead"),
        { ...agent(builder, "Builder"), runtimeConfig: { heartbeat: { wakeOnDemand: false } } }]);
      await ctx.db.insert(issues).values([
        { id: parentId, companyId, title: "Parent", identifier: `${prefix}-1`, status: "in_progress", assigneeAgentId: lead, responsibleUserId: userId },
        { id: otherId, companyId, title: "Other", identifier: `${prefix}-3`, status: "in_progress", assigneeAgentId: lead, responsibleUserId: userId }]);
      // Nobody has the child yet, so no worker can find its stop before the test wants it. It never ran, or the
      // stranded sweep would take its failed run to the board by itself.
      await ctx.db.insert(issues).values({ id: childId, parentId, companyId, title: raw, description: raw, identifier: `${prefix}-2`,
        status: "in_progress", responsibleUserId: userId, createdAt: at, updatedAt: at });
      await ctx.db.insert(issueComments).values({ companyId, issueId: childId, authorType: "agent", authorAgentId: builder, body: raw, createdAt: at });
      // It was refused once before, so the sweep's next refusal is the one the parent hears of.
      const before = new Date(Date.now() - 20 * 60_000);
      await ctx.db.insert(activityLog).values({ companyId, actorType: "system", actorId: "system", agentId: builder,
        action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: childId, createdAt: before,
        details: { outcome: "not_started", stateKey: "before", refusedAt: before.toISOString() } });

      const app = routeApp(ctx.db, actor, issueRoutes);
      const patch = (id: string, body: Record<string, unknown>) => request(app).patch(`/api/issues/${id}`).send(body).expect(200);
      const comments = () => ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, parentId), eq(issueComments.authorType, "system"),
        like(issueComments.clientRequestId, "issue-stop-relay:%")));
      const wakes = () => ctx.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        like(agentWakeupRequests.idempotencyKey, "issue-stop-relay:%:refusal:%")));
      const runs = (issueId = parentId) => ctx.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)));
      const began = async () => new Set((await ctx.db.select({ runId: heartbeatRunEvents.runId }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "adapter.invoke")))).map(row => row.runId));
      /** Whose run on the parent really began with the relay's comment in what it was given. */
      const told = async () => {
        const [relay, all, started] = await Promise.all([comments(), runs(), began()]);
        return all.filter(run => started.has(run.id) && relay.some(row => JSON.stringify(run.contextSnapshot).includes(row.id))).map(run => run.agentId);
      };
      const board = () => ctx.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
        eq(issueRecoveryActions.sourceIssueId, childId), eq(issueRecoveryActions.cause, "automatic_continuation_refused")));
      const liveTurn = async (issueId: string) => {
        await request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Please go on." }).expect(201);
        await vi.waitFor(async () => {
          const started = await began();
          expect((await runs(issueId)).some(run => run.agentId === lead && run.status === "running" && started.has(run.id))).toBe(true);
        }, WAIT);
      };
      const stopChild = async () => {
        await patch(childId, { assigneeAgentId: builder });
        await vi.waitFor(async () => { expect(await comments()).toHaveLength(1); }, WAIT);
      };
      const handedOver = (status: string) => vi.waitFor(async () => {
        expect((await wakes()).some(wake => wake.requestedByActorId?.startsWith("native-status-wake-dispatch:") && wake.status === status)).toBe(true);
      }, WAIT);
      /** Both servers have looked at the stopped tasks once more. */
      const lookedAgain = async () => {
        const since = Date.now();
        await patch(parentId, { executionState: null });
        await vi.waitFor(() => { expect(servers.every(server => server.looks.some(look => look.began >= since && look.ended))).toBe(true); }, WAIT);
      };
      const openGates = () => { for (const id of [lead, next]) writeFileSync(path.join(gates, id, "open"), ""); };
      const quietEnd = async () => {
        openGates();
        await vi.waitFor(async () => {
          expect((await ctx.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, lead))))
            .every(run => !["queued", "running"].includes(run.status))).toBe(true);
        }, WAIT);
        await lookedAgain();
      };
      /** All that the relay and the board's action wrote. An older path tells the waiter of any stalled task its title. */
      const relayText = async () => {
        const told = (await runs()).filter(run => run.contextSnapshot?.wakeReason !== "issue_blocker_stalled");
        const events = await ctx.db.select().from(heartbeatRunEvents).where(inArray(heartbeatRunEvents.runId, told.map(run => run.id)));
        const onParent = await ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, parentId)));
        return JSON.stringify([await comments(), await wakes(), told, events, onParent, await board()]);
      };
      return { companyId, userId, lead, next, builder, parentId, childId, otherId, prefix, patch, comments, wakes, runs, told, board, liveTurn, stopChild,
        handedOver, lookedAgain, openGates, quietEnd, relayText };
    }
    type Fixture = Awaited<ReturnType<typeof seed>>;
    const saidOnce = async (f: Fixture) => {
      expect((await f.comments()).map(row => row.body)).toEqual([
        `System relay: [${f.prefix}-2](/${f.prefix}/issues/${f.prefix}-2) could not continue automatically (attempt 2, band 1).`]);
      expect(await f.relayText()).not.toContain(raw);
    };

    /** Hold a task's row as a slow writer would, until the returned function is called. */
    const holdTask = async (id: string) => {
      const held = Promise.withResolvers<void>(), locked = Promise.withResolvers<void>();
      const holder = ctx.db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, id)).for("update");
        locked.resolve();
        await held.promise;
      });
      await locked.promise;
      return async () => { held.resolve(); await holder; };
    };
    const movedInLiveTurn = (move: (f: Fixture) => Record<string, unknown>, target: "board" | "new agent") => async () => {
      const f = await seed();
      await f.liveTurn(f.parentId);
      await f.stopChild();
      await f.handedOver("deferred_issue_execution");
      await f.patch(f.parentId, move(f));
      const outcome = async () => ({ board: (await f.board()).length, told: [...new Set(await f.told())] });
      const expected = target === "board" ? { board: 1, told: [] } : { board: 0, told: [f.next] };
      await vi.waitFor(async () => { expect(await outcome()).toEqual(expected); }, WAIT);
      await f.quietEnd();
      expect(await outcome()).toEqual(expected);
      expect((await f.wakes()).filter(wake => ["queued", "claimed", "deferred_issue_execution"].includes(wake.status) && !wake.runId)).toEqual([]);
      await saidOnce(f);
    };
    const cases: Record<string, () => Promise<void>> = {
      "tells the board once when the parent goes to a person during the lead's live turn":
        movedInLiveTurn(f => ({ assigneeAgentId: null, assigneeUserId: f.userId }), "board"),
      "tells the board once when the parent goes to nobody during the lead's live turn":
        movedInLiveTurn(() => ({ assigneeAgentId: null }), "board"),
      "tells the board once when the parent is done during the lead's live turn":
        movedInLiveTurn(() => ({ status: "done" }), "board"),
      "tells only the new agent when the parent goes to one during the lead's live turn":
        movedInLiveTurn(f => ({ assigneeAgentId: f.next }), "new agent"),

      "takes back a start that still waits in line at a busy lead": async () => {
        const f = await seed();
        await f.liveTurn(f.otherId);
        await f.stopChild();
        await f.handedOver("queued");
        await f.patch(f.parentId, { assigneeAgentId: null, assigneeUserId: f.userId });
        await vi.waitFor(async () => { expect(await f.board()).toHaveLength(1); }, WAIT);
        // The parent comes back to the lead, who has room now. The board already has the stop.
        await f.patch(f.parentId, { assigneeAgentId: f.lead, assigneeUserId: null });
        await f.quietEnd();
        expect(await f.board()).toHaveLength(1);
        expect((await f.runs()).filter(run => run.contextSnapshot?.childIssueId === f.childId).map(run => run.status)).toEqual(["cancelled"]);
        await saidOnce(f);
      },

      "keeps the former lead's start from beginning when its turn comes before the next look": async () => {
        const f = await seed();
        await f.liveTurn(f.otherId);
        await f.stopChild();
        await f.handedOver("queued");
        // No server can look at the stopped child, while the lead gets room for his next start.
        const release = await holdTask(f.childId);
        try {
          await f.patch(f.parentId, { assigneeAgentId: null, assigneeUserId: f.userId });
          f.openGates();
          await vi.waitFor(async () => {
            expect((await f.runs()).filter(run => run.contextSnapshot?.childIssueId === f.childId).map(run => run.status)).toEqual(["cancelled"]);
          }, WAIT);
        } finally { await release(); }
        await vi.waitFor(async () => { expect(await f.board()).toHaveLength(1); }, WAIT);
        await f.quietEnd();
        expect(await f.board()).toHaveLength(1);
        expect(await f.told()).toEqual([]);
        await saidOnce(f);
      },

      "tells the board once when the parent moves while the wake is being handed over": async () => {
        const f = await seed();
        await f.liveTurn(f.parentId);
        await f.stopChild();
        const release = await holdTask(f.parentId);
        let move: Promise<unknown> | undefined;
        try {
          await vi.waitFor(async () => { expect((await f.wakes()).map(wake => wake.status)).toContain("claimed"); }, WAIT);
          // The dispatcher and then the route both wait for the parent.
          move = f.patch(f.parentId, { assigneeAgentId: null, assigneeUserId: f.userId }).then(response => response);
        } finally { await release(); }
        await move;
        await vi.waitFor(async () => { expect(await f.board()).toHaveLength(1); }, WAIT);
        await f.quietEnd();
        expect(await f.board()).toHaveLength(1);
        expect(await f.told()).toEqual([]);
        await saidOnce(f);
      },

      "tells nobody else when the parent moves just after the lead's start began": async () => {
        const f = await seed();
        await f.stopChild();
        await vi.waitFor(async () => { expect(await f.told()).toEqual([f.lead]); }, WAIT);
        await f.patch(f.parentId, { assigneeAgentId: null, assigneeUserId: f.userId });
        await f.quietEnd();
        expect(await f.board()).toEqual([]);
        expect(await f.told()).toEqual([f.lead]);
        await saidOnce(f);
      },
    };
    // All at once, each in its own company: one handover alone takes the workers up to half a minute.
    const ended = new Map<string, Promise<{ error: unknown } | null>>();
    beforeAll(() => { for (const [name, run] of Object.entries(cases)) ended.set(name, run().then(() => null, error => ({ error }))); });
    it.each(Object.keys(cases))("%s", async name => {
      const failed = await ended.get(name);
      if (failed) throw failed.error;
    }, 240_000);
  });
});
