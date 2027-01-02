import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { runningProcesses } from "../adapters/index.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { attentionService } from "../services/attention.js";
import { currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { LEGACY_LIVE_OWNER_SETTLE_GRACE_MS, legacyControllerBootId, legacyControllerClaim,
  provenGoneLegacyControllerBootId, renewLegacyControllerLease } from "../services/legacy-controller-lease.js";
import { issueService } from "../services/issues.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { LEGACY_RECOVERY_CAUSE, terminalizeLegacyExecution } from "../services/legacy-execution-recovery.js";
import { type BlockerStallWakeup, wakeWaitersOfStalledIssues } from "../services/recovery/blocker-stall-wakeups.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a board Stop while a parent waits for its child", () => {
  const h = createAttentionServiceHarness();

  async function child(dispatched: boolean) {
    const { db } = h;
    const { companyId, workerId, reviewerId } = await h.seedCompany();
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: "true" } }).where(eq(agents.id, reviewerId));
    await db.update(agents).set(dispatched
      ? { adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "require('node:net').createServer().listen(0,'127.0.0.1')"], graceSec: 1 } }
      : { adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } }
    ).where(eq(agents.id, workerId));
    const [parent] = await db.insert(issues).values({ companyId, title: "Wait for the report", status: "blocked",
      createdByUserId: userId, responsibleUserId: userId, assigneeAgentId: reviewerId }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Write the report", status: "in_progress",
      createdByUserId: userId, responsibleUserId: userId, parentId: parent!.id, assigneeAgentId: workerId }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true };
      next();
    });
    app.use("/api", agentRoutes(db, {}));
    app.use(errorHandler);
    const issueId = task!.id;
    const holds = () => db.select({ cause: issueRecoveryActions.cause, status: issueRecoveryActions.status, owner: issueRecoveryActions.ownerType,
      outcome: issueRecoveryActions.outcome }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    const wakes = () => db.select({ agent: agentWakeupRequests.agentId, reason: agentWakeupRequests.reason }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
    return { companyId, workerId, reviewerId, issueId, userId, holds, wakes, app };
  }

  it.each(["Retry", "message"] as const)("saves a %s while Stop unwinds and starts it once after cleanup", async input => {
    const { companyId, workerId, issueId, userId, holds, wakes, app } = await child(false);
    const ready = Promise.withResolvers<string>();
    const release = Promise.withResolvers<void>();
    const starts: string[] = [];
    const stop = (id: string) => request(app).post(`/api/heartbeat-runs/${id}/cancel`).send({}).expect(200);
    const heartbeat = heartbeatService(h.db, { beforeNativeRuntimeSelection: async id => {
      starts.push(id);
      if (starts.length === 1) {
        ready.resolve(id);
        await release.promise;
      } else {
        // The successor reached execution. Stop it here too, before any provider call.
        await stop(id);
      }
    } });
    const runs = () => h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, workerId))).orderBy(heartbeatRuns.createdAt);
    const reason = input === "Retry" ? "task_retry" : "issue_commented";
    let receiptId: string | undefined;
    const receipt = () => h.db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status,
      runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, workerId), eq(agentWakeupRequests.reason, reason),
      receiptId ? eq(agentWakeupRequests.id, receiptId) : undefined)).then(rows => rows[0]!);
    const source = await heartbeat.wakeup(workerId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    let commentId: string | undefined;
    try {
      expect(await Promise.race([ready.promise, heartbeat.drainActiveRunExecutions()])).toBe(source!.id);
      await stop(source!.id);
      if (input === "Retry") {
        const retry = await requestTaskRetry({ db: h.db, companyId, issueId, actorId: userId, actorSource: "session",
          observedRunId: source!.id, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        receiptId = retry.requestId!;
        await heartbeat.resumeTaskRetry(companyId, receiptId);
      } else {
        commentId = (await issueService(h.db).addComment(issueId, "Please check the figures.", { userId })).id;
        await heartbeat.wakeup(workerId, { source: "automation", triggerDetail: "system", reason,
          requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId, mutation: "comment" },
          contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, source: "issue.comment", wakeReason: reason } });
        receiptId = (await receipt()).id;
      }
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      await wakeWaitersOfStalledIssues(h.db, heartbeat.wakeup as unknown as BlockerStallWakeup, { companyId });
      expect.soft((await runs()).map(r => r.status)).toEqual(["cancelled"]);
      expect.soft(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null,
        payload: { executionWait: { reason: "execution_settling" } } });
      expect.soft(await holds()).toEqual([{ cause: LEGACY_RECOVERY_CAUSE, status: "active", owner: "system", outcome: null }]);
      expect.soft(await wakes()).toEqual([]);
    } finally {
      release.resolve();
      await heartbeat.drainActiveRunExecutions();
    }
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const [stopped, next, ...extra] = await runs();
    expect(stopped!.resultJson?.executionCancellation).toMatchObject({ state: "acknowledged", proof: "preparation_settled" });
    expect(extra).toHaveLength(0);
    expect(next?.contextSnapshot).toMatchObject(input === "Retry" ? { previousRunId: source!.id } : { wakeCommentId: commentId });
    expect(starts).toEqual([source!.id, next!.id]);
    expect((await receipt()).runId).toBe(next!.id);
    expect(await wakes()).toEqual([]);
  }, 60_000);

  it.each(["settles", "hangs", "hangs without an instigator", "hangs with only a responsible person"] as const)("keeps a live preparer's Stop off the board until it %s", async outcome => {
    const { companyId, workerId, issueId, userId, holds, app } = await child(false);
    const hangs = outcome !== "settles";
    const escalation = outcome === "hangs without an instigator";
    // An agent's own task asks the person responsible for it first, and the company's decision owner only without one.
    const agentsOwn = escalation || outcome === "hangs with only a responsible person";
    const recipient = escalation ? randomUUID() : userId;
    if (escalation) {
      await h.db.insert(authUsers).values({ id: recipient, name: "Decision owner", email: `${recipient}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: recipient, status: "active", membershipRole: "owner" });
      await h.db.update(companies).set({ defaultDecisionOwnerUserId: recipient }).where(eq(companies.id, companyId));
    }
    await h.db.update(issues).set({ parentId: null, ...(agentsOwn ? { createdByUserId: null, createdByAgentId: workerId } : {}) })
      .where(eq(issues.id, issueId));
    const ready = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const heartbeat = heartbeatService(h.db, { beforeNativeRuntimeSelection: async () => {
      ready.resolve();
      await release.promise;
    } });
    const run = await heartbeat.wakeup(workerId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    const scope = eq(heartbeatRuns.id, run!.id);
    const read = () => h.db.select().from(heartbeatRuns).where(scope).then(rows => rows[0]!);
    const task = () => h.db.select({ status: issues.status, blockedTransitionAt: issues.blockedTransitionAt,
      blockedOwnerNotifiedAt: issues.blockedOwnerNotifiedAt }).from(issues).where(eq(issues.id, issueId)).then(rows => rows[0]!);
    const cards = async (viewer = recipient) => (await attentionService(h.db).list(companyId, { userId: viewer, view: "mine" })).items
      .filter(item => item.subject.id === issueId || item.relatedIssue?.id === issueId);
    try {
      await Promise.race([ready.promise, heartbeat.drainActiveRunExecutions()]);
      await request(app).post(`/api/heartbeat-runs/${run!.id}/cancel`).send({}).expect(200);
      // The start names a responsible person by itself, so the case without one takes that away afterwards.
      if (escalation) await h.db.update(issues).set({ responsibleUserId: null }).where(eq(issues.id, issueId));
      const stopped = await read();
      expect(stopped).toMatchObject({ status: "cancelled", executionStage: "preparing", controllerBootId: legacyControllerBootId,
        resultJson: { executionCancellation: { state: "requested" } } });
      // A responsible member who is no longer an active company member is not a routing target,
      // so an unaddressed card falls through to the company decision owner.
      if (escalation) await h.db.update(companyMemberships).set({ status: "suspended" })
        .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
      // Exercise the real watcher's next renewal. In the hung case, move the
      // Stop and its lease into the last minute of the live owner's grace.
      const limit = new Date(Date.now() + 40_000);
      const first = hangs ? new Date(limit.getTime() - 10_000) : stopped.controllerLeaseExpiresAt!;
      if (hangs) await h.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: first,
        finishedAt: new Date(limit.getTime() - LEGACY_LIVE_OWNER_SETTLE_GRACE_MS) }).where(scope);
      await vi.waitFor(async () => expect((await read()).controllerLeaseExpiresAt!.getTime()).toBeGreaterThan(first.getTime()),
        { timeout: 25_000, interval: 250 });
      expect(await renewLegacyControllerLease(h.db, stopped, "dispatching")).toBe(false);
      await settleUnrecoverableExecutions(h.db, new Date(hangs ? limit.getTime() - 1 : first.getTime() + 1));
      expect(await holds()).toMatchObject([{ status: "active", owner: "system" }]);
      expect(await task()).toMatchObject({ status: "in_progress", blockedTransitionAt: null });
      expect(await cards()).toEqual([]);
      if (hangs) {
        expect((await read()).controllerLeaseExpiresAt).toEqual(limit);
        await settleUnrecoverableExecutions(h.db, limit);
        await settleUnrecoverableExecutions(h.db, new Date(limit.getTime() + 1));
        expect(await holds()).toMatchObject([{ status: "resolved", owner: "board", outcome: "blocked" }]);
        expect(await h.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, companyId),
          eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.execution_recovery_handed_off")))).toHaveLength(1);
        expect.soft(await task()).toMatchObject({ status: "blocked", blockedTransitionAt: limit, blockedOwnerNotifiedAt: null });
        expect(await cards()).toMatchObject([{ sourceKind: "blocker_attention",
          audience: { kind: "user", userId: recipient, reason: escalation ? "escalation_owner" : agentsOwn ? "responsible" : "instigator" } }]);
        if (escalation) expect(await cards(userId)).toEqual([]);
        expect((await read()).resultJson?.executionCancellation).toMatchObject({ state: "requested" });
      }
    } finally {
      release.resolve();
      await heartbeat.drainActiveRunExecutions();
    }
    expect(await holds()).toMatchObject([{ status: "resolved", outcome: "false_positive" }]);
    expect(await task()).toMatchObject({ status: "in_progress", blockedTransitionAt: null });
    expect(await cards()).toEqual([]);
    expect(await read()).toMatchObject({ controllerLeaseExpiresAt: null, executionStage: "settled",
      resultJson: { executionCancellation: { state: "acknowledged" } } });
  }, 60_000);

  it.each(["process exit", "lease expiry", "lease expiry after another block"] as const)("hands an abandoned Stop to the board once on %s", async boundary => {
    const { companyId, workerId, reviewerId, issueId, holds, wakes, app } = await child(false);
    const heartbeat = heartbeatService(h.db);
    const bootId = randomUUID();
    // The other boot owns the claim. Its process can exit without running the
    // preparer's finally block; an older claim has only its lease, not a PID.
    const owner = boundary === "process exit" ? spawn(process.execPath, ["-e", "process.stdin.resume()"]) : null;
    const exited = owner && once(owner, "exit");
    try {
      const [run] = await h.db.insert(heartbeatRuns).values({ companyId, agentId: workerId, issueId,
        status: "running", startedAt: new Date(), runtimeMode: "legacy", ...legacyControllerClaim("legacy"),
        controllerBootId: bootId, controllerProcess: owner && { bootId, pid: owner.pid, hostHash: currentProcessSpaceHash(), processStartedAt: null },
        contextSnapshot: { issueId, taskId: issueId }, runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } } }).returning();
      await h.db.update(issues).set({ executionRunId: run!.id, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
      await request(app).post(`/api/heartbeat-runs/${run!.id}/cancel`).send({}).expect(200);
      const sweep = () => wakeWaitersOfStalledIssues(h.db, heartbeat.wakeup as unknown as BlockerStallWakeup, { companyId });
      const due = run!.controllerLeaseExpiresAt!;
      await settleUnrecoverableExecutions(h.db, new Date(due.getTime() - 1));
      expect(await holds()).toEqual([{ cause: LEGACY_RECOVERY_CAUSE, status: "active", owner: "system", outcome: null }]);
      expect((await sweep()).woken).toBe(0);
      if (owner) {
        owner.stdin.end();
        await exited;
        expect(await provenGoneLegacyControllerBootId(h.db, companyId, run!.id)).toBe(bootId);
      }
      const now = owner ? new Date() : due;
      const priorBlock = boundary === "lease expiry after another block" ? { blockedTransitionAt: new Date(), blockedOwnerNotifiedAt: new Date() } : null;
      if (priorBlock) await h.db.update(issues).set({ status: "blocked", ...priorBlock }).where(eq(issues.id, issueId));
      await settleUnrecoverableExecutions(h.db, now);
      const [task] = await h.db.select({ blockedTransitionAt: issues.blockedTransitionAt, blockedOwnerNotifiedAt: issues.blockedOwnerNotifiedAt })
        .from(issues).where(eq(issues.id, issueId));
      expect.soft(task).toEqual(priorBlock ?? { blockedTransitionAt: now, blockedOwnerNotifiedAt: null });
      expect.soft(await holds()).toEqual([{ cause: LEGACY_RECOVERY_CAUSE, status: "resolved", owner: "board", outcome: "blocked" }]);
      expect.soft((await sweep()).woken).toBe(1);
      await settleUnrecoverableExecutions(h.db, now);
      expect((await sweep()).woken).toBe(0);
      expect.soft(await wakes()).toEqual([{ agent: reviewerId, reason: "issue_blocker_stalled" }]);
      const [source] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      expect(source?.resultJson?.executionCancellation).not.toMatchObject({ state: "acknowledged" });
      expect(await h.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, companyId),
        eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.execution_recovery_handed_off")))).toHaveLength(1);
    } finally {
      if (owner && !owner.stdin.writableEnded) owner.stdin.end();
      await exited;
      await heartbeat.drainActiveRunExecutions();
    }
  }, 60_000);

  it.each([false, true])("asks the parent to intervene only after dispatch (dispatched: %s)", async dispatched => {
    const { companyId, workerId, reviewerId, issueId, holds, wakes, app } = await child(dispatched);
    const ready = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const heartbeat = heartbeatService(h.db, { beforeNativeRuntimeSelection: async () => {
      ready.resolve();
      await release.promise;
    } });
    const run = await heartbeat.wakeup(workerId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    expect(run).toBeTruthy();
    const runId = run!.id;
    const read = () => h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
    try {
      if (dispatched) {
        await vi.waitFor(() => expect(runningProcesses.has(runId)).toBe(true), { timeout: 10_000 });
        expect((await read()).usageJson?.budgetDispatch).toMatchObject({ handedOffAt: expect.any(String) });
      } else {
        await Promise.race([ready.promise, heartbeat.drainActiveRunExecutions()]);
        expect(await read()).toMatchObject({ status: "running", executionStage: "preparing", runtimeModeResolvedAt: null });
      }
      await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
      const stopped = await read();
      expect(stopped).toMatchObject({ status: "cancelled", resultJson: { cancellation: { source: "operator", expected: true } } });
      if (!dispatched) {
        expect(stopped.resultJson?.startupCancellation).toMatchObject({ beforeNativeSelection: true });
        expect(stopped.resultJson?.executionRecovery).toBeUndefined();
        expect(stopped.resultJson?.executionCancellation).toMatchObject({ state: "requested" });
        expect(stopped.usageJson?.budgetDispatch ?? {}).not.toHaveProperty("handedOffAt");
        // Revisiting this terminal run is not another failed attempt. An escalated
        // action wakes the parent even if it still belongs to the system.
        const attempts = () => h.db.select({ id: issueRecoveryActions.id, count: issueRecoveryActions.attemptCount,
          last: issueRecoveryActions.lastAttemptAt }).from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
        const first = await attempts();
        expect.soft(first).toMatchObject([{ count: 1 }]);
        for (let pass = 0; pass < 2; pass++) {
          await terminalizeLegacyExecution({ db: h.db, run: stopped, status: stopped.status, reconcileIfNeeded: true });
        }
        expect.soft(await attempts()).toEqual(first);
      }
      // The recovery worker can see the commit before the preparer has unwound.
      const sweep = await wakeWaitersOfStalledIssues(h.db, heartbeat.wakeup as unknown as BlockerStallWakeup, { companyId });
      expect.soft(await holds()).toEqual([{ cause: LEGACY_RECOVERY_CAUSE, status: "active", owner: dispatched ? "board" : "system", outcome: null }]);
      expect.soft(sweep).toMatchObject({ woken: Number(dispatched), failed: 0, deferred: 0 });
      expect.soft(await wakes()).toEqual(dispatched ? [{ agent: reviewerId, reason: "issue_blocker_stalled" }] : []);
    } finally {
      try {
        if ((await read()).status === "running") await heartbeat.cancelRun(runId);
      } finally {
        release.resolve();
        await heartbeat.drainActiveRunExecutions();
      }
    }
    if (!dispatched) {
      expect((await read()).resultJson).toMatchObject({ startupPreparationSettledAt: expect.any(String),
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
        executionCancellation: { state: "acknowledged", proof: "preparation_settled" } });
      expect(await holds()).toEqual([{ cause: LEGACY_RECOVERY_CAUSE, status: "resolved", owner: "system", outcome: "false_positive" }]);
    }
  }, 60_000);
});
