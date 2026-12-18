import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, issueRelations, issues, nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import { runningProcesses } from "../adapters/index.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { mutateTaskDependencies } from "../services/headless-task-dependencies.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey, ISSUE_BLOCKERS_RESOLVED_WAKE_REASON } from "../services/issue-dependency-wakeups.js";
import { issueService } from "../services/issues.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { recoveryService } from "../services/recovery/service.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("removing the last dependency of a blocked task", () => {
  const h = createAttentionServiceHarness();
  const userId = "decision-owner";
  const reason = ISSUE_BLOCKERS_RESOLVED_WAKE_REASON;

  async function fixture() {
    const { companyId, workerId: agentId } = await h.seedCompany("DEP");
    await h.db.insert(authUsers).values({ id: userId, name: "Decision owner", email: "owner@example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await h.db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "owner" });
    await h.db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    await h.db.update(agents).set({ adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('dependency-ready')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } } }).where(eq(agents.id, agentId));
    const issueId = await h.insertIssue({ companyId, identifier: "DEP-1", title: "Waiting task", status: "blocked",
      assigneeAgentId: agentId, blockedTransitionAt: new Date() });
    const blockerId = await h.insertIssue({ companyId, identifier: "DEP-2", title: "Prerequisite", status: "todo" });
    await h.db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: issueId, type: "blocks" });
    const heartbeat = heartbeatService(h.db);
    const wakes = () => h.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.reason, reason)));
    const blockerCards = async () => (await attentionService(h.db).list(companyId, { userId, view: "mine" }))
      .items.filter(item => item.sourceKind === "blocker_attention");
    const completeBlocker = async () => {
      await issueService(h.db).update(blockerId, { status: "done" });
      return heartbeat.reconcileResolvedDependencyWakes({ companyId, blockerIssueId: blockerId });
    };
    const patch = async (body: Record<string, unknown>) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
      app.use(errorHandler);
      const response = await request(app).patch(`/api/issues/${issueId}`).send(body);
      expect(response.status, response.body.error).toBe(200);
      return response.body;
    };
    return { companyId, agentId, issueId, blockerId, heartbeat, wakes, blockerCards, completeBlocker, patch };
  }

  it("delivers one continuation after set_dependencies clears the edge during the waiting task's own run", async () => {
    const { companyId, agentId, issueId, blockerId, heartbeat, wakes, blockerCards, completeBlocker } = await fixture();
    const runId = randomUUID();
    await h.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", startedAt: new Date(), responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } });
    await h.db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await initializeRunIdentity(h.db, { companyId, runId, issueId, responsibleUserId: userId, cause: "instruction" });
    const authority = new PaperclipRunnerToolAuthority(h.db, { companyId, agentId, issueId, runId });
    const call = { tool: "set_dependencies", callId: randomUUID(), arguments: { idempotencyKey: randomUUID(), blockedByTaskIds: [] } };
    await expect(authority.execute(call)).resolves.toMatchObject({ disposition: "applied" });
    await authority.execute(call);
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy).toEqual([]);
    expect.soft(await wakes()).toMatchObject([{ status: "queued", payload: { issueId, resolvedBlockerIssueId: blockerId } }]);
    // Keep a real process registered until admission. An untracked run takes the zombie path instead.
    const child = spawn(process.execPath, ["-e", "process.stdin.resume()"]);
    const closed = once(child, "close");
    runningProcesses.set(runId, { child, graceSec: 1, processGroupId: null });
    try {
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      const deferred = await h.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      ));
      expect.soft(deferred).toMatchObject([{ runId: null, payload: { issueId, _paperclipWakeContext: { wakeReason: reason } } }]);
      await completeBlocker();
    } finally {
      runningProcesses.delete(runId);
      child.stdin.end();
      await closed;
    }

    // The source finishes still blocked. Resume the saved follow-up through the release drain.
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await h.db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "committed" });
    await h.db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await heartbeat.reconcileResolvedDependencyWakes({ companyId, issueId });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    expect.soft((await blockerCards()).map(item => [item.subject.id, item.audience.reason])).toEqual([]);
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect.soft(runs.filter(run => run.contextSnapshot?.wakeReason === reason)).toMatchObject([
      { agentId, status: "succeeded", stdoutExcerpt: expect.stringContaining("dependency-ready") },
    ]);
    expect.soft((await issueService(h.db).getById(issueId))?.status).not.toBe("blocked");
    expect((await blockerCards()).map(item => [item.subject.id, item.audience.reason])).toEqual([]);
  });

  it("does not wake after removing just one of two open blockers", async () => {
    const { companyId, issueId, patch, wakes, completeBlocker } = await fixture();
    const other = await h.insertIssue({ companyId, identifier: "DEP-3", title: "Remaining work", status: "todo" });
    await h.db.insert(issueRelations).values({ companyId, issueId: other, relatedIssueId: issueId, type: "blocks" });
    await patch({ blockedByIssueIds: [other] });
    await completeBlocker();
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy.map(row => row.id)).toEqual([other]);
    expect(await wakes()).toEqual([]);
  });

  it("does not add a dependency wake to an explicit manual unblock", async () => {
    const { companyId, patch, heartbeat, wakes } = await fixture();
    const queued = Promise.withResolvers<void>();
    const unsubscribe = subscribeCompanyLiveEvents(companyId, event => {
      if (event.type === "heartbeat.run.queued") queued.resolve();
    });
    try {
      expect((await patch({ status: "todo", blockedByIssueIds: [] })).status).toBe("todo");
      await queued.promise;
      await heartbeat.drainActiveRunExecutions();
      expect(await wakes()).toEqual([]);
      const rows = await h.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_status_changed"),
      ));
      expect(rows).toHaveLength(1);
    } finally {
      unsubscribe();
    }
  });

  it("does not duplicate the completion wake when the relation is removed afterward", async () => {
    const { issueId, heartbeat, completeBlocker, wakes } = await fixture();
    expect((await completeBlocker()).healed).toBe(1);
    await heartbeat.drainActiveRunExecutions();
    const delivered = await wakes();
    expect(delivered).toHaveLength(1);
    await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId });
    expect((await wakes()).map(row => row.id)).toEqual([delivered[0]!.id]);
  });

  it("keeps the native completion's in-flight edge wake when removal follows its commit", async () => {
    const { companyId, issueId, blockerId, agentId, patch, wakes } = await fixture();
    const wakeId = await h.db.transaction(async tx => {
      await issueService(h.db).update(blockerId, { status: "done" }, tx);
      return enqueueWake({ tx: tx as unknown as Db, companyId, issueId, agentId, reason,
        idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId: blockerId }),
        payload: { resolvedBlockerIssueId: blockerId, blockerIssueIds: [blockerId] } });
    });
    await patch({ blockedByIssueIds: [] });
    expect((await wakes()).map(row => row.id)).toEqual([wakeId]);
  });

  it("rolls back the wake with the removed relation", async () => {
    const { issueId, blockerId, wakes } = await fixture();
    await expect(h.db.transaction(async tx => {
      await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId }, tx);
      throw new Error("abort edit");
    })).rejects.toThrow("abort edit");
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy.map(row => row.id)).toEqual([blockerId]);
    expect(await wakes()).toEqual([]);
  });

  it("delivers once when the edit commits between completion's readiness check and wake admission", async () => {
    const { companyId, issueId, blockerId, heartbeat } = await fixture();
    await issueService(h.db).update(blockerId, { status: "done" });
    const recovery = recoveryService(h.db, {
      enqueueWakeup: async (agentId, options) => {
        // Completion read the edge. The edit commits before the heartbeat takes the task lock.
        await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId });
        return heartbeat.wakeup(agentId, options);
      },
    });
    await recovery.reconcileResolvedDependencyWakeBackstop({ companyId, blockerIssueId: blockerId });
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy).toEqual([]);
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(runs.filter(run => run.contextSnapshot?.wakeReason === reason).map(run => run.status)).toEqual(["succeeded"]);
  });

  it.each([false, true])("a recent failed run does not hide a real change; partial removal: %s", async (partial) => {
    const { companyId, agentId, issueId, blockerId, patch, wakes } = await fixture();
    if (partial) {
      const extra = await h.insertIssue({ companyId, identifier: "DEP-3", title: "Extra prerequisite", status: "todo" });
      await h.db.insert(issueRelations).values({ companyId, issueId: extra, relatedIssueId: issueId, type: "blocks" });
    }
    const finishedAt = new Date();
    await h.db.update(issueRelations).set({ createdAt: new Date(finishedAt.getTime() - 120_000) })
      .where(eq(issueRelations.relatedIssueId, issueId));
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "failed", finishedAt,
      contextSnapshot: { issueId, wakeReason: reason } });
    await patch({ blockedByIssueIds: partial ? [blockerId] : [] });
    expect((await wakes()).map(wake => wake.status)).toEqual(partial ? [] : ["queued"]);
  });

  it("still backs off on failures with an unchanged, already completed blocker", async () => {
    const { companyId, agentId, issueId, blockerId, heartbeat, wakes } = await fixture();
    const earlier = new Date(Date.now() - 120_000);
    await h.db.update(issues).set({ status: "done", completedAt: earlier }).where(eq(issues.id, blockerId));
    await h.db.update(issueRelations).set({ createdAt: earlier }).where(eq(issueRelations.relatedIssueId, issueId));
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "failed", finishedAt: new Date(),
      contextSnapshot: { issueId, wakeReason: reason } });
    const result = await heartbeat.reconcileResolvedDependencyWakes({ companyId, issueId });
    expect(result.failedWakeBackoffSkipped).toBe(1);
    expect(await wakes()).toEqual([]);
  });

  it("queues on the headless dependency writer only when it really removes the final edge", async () => {
    const { companyId, issueId, blockerId, wakes } = await fixture();
    const remove = () => mutateTaskDependencies(h.db, issueId, {
      companyId, companyName: "DEP Co", companyPrefix: "DEP", agentIdentityPolicy: "strict_agent_keys",
      principalType: "user", userId, agentId: null, agentName: null, agentRole: null, actorProfile: null,
      scopes: null, isInstanceAdmin: false, responsibleUserId: userId,
    }, { remove: [blockerId] });
    await remove();
    await remove();
    expect(await wakes()).toMatchObject([{ status: "queued", payload: { issueId } }]);
  });

  it("queues once on a board PATCH, not on a repeated empty edit or later completion", async () => {
    const { patch, wakes, blockerCards, issueId, completeBlocker } = await fixture();
    await patch({ blockedByIssueIds: [] });
    await patch({ blockedByIssueIds: [] });
    await completeBlocker();
    expect.soft(await wakes()).toMatchObject([{ status: "queued", payload: { issueId } }]);
    expect((await blockerCards()).map(item => [item.subject.id, item.audience.reason])).toEqual([]);
  });
});
