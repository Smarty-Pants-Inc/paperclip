import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, completionContracts, heartbeatRuns,
  documents, issueApprovals, issueComments, issueRecoveryActions, issueRelations, issueRequirementLinks, issues, nativeRunFinalizations,
  nativeRunResults, recordDatabases, recordRequirements, records, requirements, workAssessments, type Db,
} from "@paperclipai/db";
import { runningProcesses } from "../adapters/index.js";
import { errorHandler } from "../middleware/index.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { decisionService } from "../services/decisions.js";
import { createDecisionWakeOriginAgent } from "../services/decision-wakeup.js";
import { heartbeatService } from "../services/heartbeat.js";
import { confirmOnIssue } from "../services/headless-events-schedules-interactions.js";
import { issueApprovalService } from "../services/issue-approvals.js";
import { mutateTaskDependencies } from "../services/headless-task-dependencies.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey, ISSUE_BLOCKERS_RESOLVED_WAKE_REASON } from "../services/issue-dependency-wakeups.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { recoveryService } from "../services/recovery/service.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { commitNativeStatusDecision, enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { arbitrateNativeStatus } from "../services/native-runtime/status-arbiter.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { describeLastBlockerRemoval } from "./last-blocker-removal-fixture.js";

describeLastBlockerRemoval(({ h, userId, reason, childReport, fixture, nativeDecision, waitForRowWaiter, queuedRemoval }) => {
  it.each(["continue", "park", "comment first", "comment last"])("handles the deferred set_dependencies wake after the editing run ends: %s", async action => {
    const { companyId, agentId, issueId, blockerId, heartbeat, wakes, blockerCards, completeBlocker } = await fixture("native");
    const commentId = randomUUID();
    let removalReceiptId: string;
    const runId = randomUUID();
    await h.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", startedAt: new Date(), responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } });
    const lease = { checkoutRunId: runId, executionRunId: runId, executionLockedAt: new Date(), executionAgentNameKey: "editor" };
    await h.db.update(issues).set(lease).where(eq(issues.id, issueId));
    await initializeRunIdentity(h.db, { companyId, runId, issueId, responsibleUserId: userId, cause: "instruction" });
    const authority = new PaperclipRunnerToolAuthority(h.db, { companyId, agentId, issueId, runId });
    const call = { tool: "set_dependencies", callId: randomUUID(), arguments: { idempotencyKey: randomUUID(), blockedByTaskIds: [] } };
    await expect(authority.execute(call)).resolves.toMatchObject({ disposition: "applied" });
    await authority.execute(call);
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy).toEqual([]);
    const [released] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(released).toMatchObject({ ...lease, status: "todo", unblockDescriptor: null,
      blockedTransitionAt: null, blockedOwnerNotifiedAt: null });
    expect.soft(await wakes()).toMatchObject([{ status: "queued", payload: { issueId, resolvedBlockerIssueId: blockerId } }]);
    // Keep a real process registered until admission. An untracked run takes the zombie path instead.
    const child = spawn(process.execPath, ["-e", "process.stdin.resume()"]);
    const closed = once(child, "close");
    runningProcesses.set(runId, { child, graceSec: 1, processGroupId: null });
    const saveComment = async () => {
      await h.db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user",
        authorUserId: userId, body: "Please review my new instructions." });
      await heartbeat.wakeup(agentId, {
        source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, manualUserWake: true,
        payload: { issueId, commentId }, contextSnapshot: { issueId, wakeCommentId: commentId },
      });
      const saved = await h.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorId, userId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"),
      ));
      expect.soft(saved.map(row => row.payload?.commentId)).toEqual([commentId]);
    };
    try {
      if (action === "comment first") await saveComment();
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      const deferred = await h.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        eq(agentWakeupRequests.requestedByActorType, "system"),
      ));
      expect.soft(deferred).toMatchObject([{ runId: null, payload: { issueId, _paperclipWakeContext: { wakeReason: reason } } }]);
      removalReceiptId = deferred[0]!.id;
      if (action === "comment last") await saveComment();
      await completeBlocker();
    } finally {
      runningProcesses.delete(runId);
      child.stdin.end();
      await closed;
    }

    // The editing run retains its lease until it ends. Resume the saved follow-up through the release drain.
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await h.db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "committed" });
    await h.db.update(issues).set({ checkoutRunId: null, executionRunId: null, executionAgentNameKey: null,
      executionLockedAt: null }).where(eq(issues.id, issueId));
    if (action !== "continue") await issueService(h.db).update(issueId, { status: "backlog", actorUserId: userId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await heartbeat.reconcileResolvedDependencyWakes({ companyId, issueId });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    expect.soft((await blockerCards()).map(item => [item.subject.id, item.audience.reason])).toEqual([]);
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    if (action !== "continue") {
      const [receipt] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, removalReceiptId));
      expect.soft(receipt).toMatchObject({ status: "cancelled", requestedByActorType: "system", runId: null,
        finishedAt: expect.any(Date), error: "The task no longer has this dependency wait" });
      const followUps = runs.filter(run => run.id !== runId && run.contextSnapshot?.wakeReason);
      if (action !== "park") {
        // A manual comment itself checks out a backlog task on the base. It
        // must carry only the person's input, never a coalesced removal.
        expect.soft((await issueService(h.db).getById(issueId))?.status).toBe("in_progress");
        expect.soft(followUps.filter(run => run.contextSnapshot?.wakeReason === reason)).toHaveLength(0);
        expect(followUps.filter(run => run.contextSnapshot?.wakeReason === "issue_commented").map(run => ({
          agentId: run.agentId, status: run.status, commentId: run.contextSnapshot?.wakeCommentId,
          reasons: run.contextSnapshot?.wakeReasons, intentId: run.contextSnapshot?.nativeStatusWakeIntentId,
          blockerIds: run.contextSnapshot?.blockerIssueIds, resolvedBlockerId: run.contextSnapshot?.resolvedBlockerIssueId,
        }))).toStrictEqual([{ agentId, status: "succeeded", commentId, reasons: undefined, intentId: undefined,
          blockerIds: undefined, resolvedBlockerId: undefined }]);
      } else {
        expect.soft(followUps.map(run => run.status)).toEqual([]);
        expect((await issueService(h.db).getById(issueId))?.status).toBe("backlog");
      }
      return;
    }
    expect.soft(runs.filter(run => run.contextSnapshot?.wakeReason === reason)).toMatchObject([
      { agentId, status: "succeeded", stdoutExcerpt: expect.stringContaining("dependency-ready") },
    ]);
    expect.soft((await issueService(h.db).getById(issueId))?.status).not.toBe("blocked");
    expect((await blockerCards()).map(item => [item.subject.id, item.audience.reason])).toEqual([]);
  });

  it.each(["removal", "completion"])("commits concurrent completion and removal without a lock cycle (%s first)", async first => {
    const { issueId, blockerId, childCompletion } = await fixture();
    const completion = await childCompletion();
    const parentLocked = Promise.withResolvers<void>();
    const childLocked = Promise.withResolvers<void>();
    // Enter both production transactions at the point each already owns its task.
    const results = await Promise.allSettled([
      h.db.transaction(async tx => {
        if (first === "removal") await parentLocked.promise;
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, blockerId)).for("update");
        childLocked.resolve();
        await parentLocked.promise;
        await commitNativeStatusDecision({ ...completion, db: tx as unknown as Db });
      }),
      h.db.transaction(async tx => {
        if (first === "completion") await childLocked.promise;
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
        parentLocked.resolve();
        await childLocked.promise;
        await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId }, tx);
      }),
    ]);
    for (const result of results) if (result.status === "rejected") throw result.reason;
    expect((await issueService(h.db).getById(blockerId))?.status).toBe("done");
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy).toEqual([]);
  });

  it("delivers only the assignment when one edit clears and reassigns", async () => {
    const { companyId, issueId, reviewerId, patch, heartbeat } = await fixture();
    const assigned = Promise.withResolvers<void>();
    const unsubscribe = subscribeCompanyLiveEvents(companyId, event => {
      if (event.type === "heartbeat.run.queued" && event.payload.agentId === reviewerId) assigned.resolve();
    });
    try {
      await patch({ blockedByIssueIds: [], assigneeAgentId: reviewerId });
      await assigned.promise;
      await heartbeat.drainActiveRunExecutions();
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await heartbeat.drainActiveRunExecutions();
      const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
      const deliveries = runs.filter(run => [reason, "issue_assigned"].includes(String(run.contextSnapshot?.wakeReason)));
      expect(deliveries).toMatchObject([{ agentId: reviewerId, status: "succeeded",
        contextSnapshot: { wakeReason: "issue_assigned" }, stdoutExcerpt: expect.stringContaining("dependency-ready") }]);
      expect(await issueService(h.db).getById(issueId)).toMatchObject({ assigneeAgentId: reviewerId, status: "in_progress" });
    } finally {
      unsubscribe();
    }
  });

  it.each(["one batch", "individual requests", "report at claim"])("delivers the child's summary when its report follows the removal: %s", async mode => {
    const { companyId, issueId, blockerId, patch, childCompletion } = await fixture();
    const completion = await childCompletion();
    await patch({ blockedByIssueIds: [] });
    let decisionId: string | undefined;
    const report = async () => { decisionId = (await commitNativeStatusDecision(completion)).decision.id; };
    const heartbeat = heartbeatService(h.db, { beforeChatControlRecoveryCheck: async ({ stage }) => {
      if (stage === "claim" && !decisionId) await report();
    } });
    if (mode !== "report at claim") await report();
    const intents = () => h.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
    )).orderBy(agentWakeupRequests.requestedAt);
    if (mode === "one batch") {
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    } else {
      // The scheduler dispatches one request ID at a time. Close the parent
      // after its first successful checkout, before the next scheduler pass.
      const [removal] = await intents();
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId, requestId: removal!.id });
      await heartbeat.drainActiveRunExecutions();
      if ((await issueService(h.db).getById(issueId))?.status === "in_progress") await patch({ status: "done" });
      const [, child] = await intents();
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId, requestId: child!.id });
    }
    await heartbeat.drainActiveRunExecutions();
    expect((await intents()).map(row => row.reason)).toEqual([reason, "issue_children_completed"]);
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const deliveries = runs.filter(run => run.contextSnapshot?.issueId === issueId &&
      [reason, "issue_children_completed"].includes(String(run.contextSnapshot.wakeReason)) &&
      !(mode === "report at claim" && run.status === "cancelled" && !run.startedAt));
    expect.soft(deliveries.map(run => run.status)).toEqual(["succeeded"]);
    expect(deliveries.map(run => run.contextSnapshot)).toMatchObject([{
      wakeReason: "issue_children_completed", nativeChildCompletionDecisionId: decisionId,
      childIssueSummaries: [{ id: blockerId, summary: childReport }],
    }]);
  });

  it.each(["crashed editor", "stale at checkout", "live successor"])("respects execution ownership: %s", async state => {
    const { companyId, issueId, agentId, patch } = await fixture();
    const ownerId = randomUUID();
    const lease = { executionRunId: ownerId, checkoutRunId: ownerId, executionLockedAt: new Date() };
    const setOwner = async () => {
      const live = state === "live successor";
      await h.db.insert(heartbeatRuns).values({ id: ownerId, companyId, agentId, status: live ? "running" : "failed",
        startedAt: new Date(), finishedAt: live ? null : new Date(), contextSnapshot: { issueId } });
      await h.db.update(issues).set(lease).where(eq(issues.id, issueId));
    };
    if (state === "crashed editor") await setOwner();
    await patch({ blockedByIssueIds: [] });
    let entry: { execution: string | null; checkout: string | null } | undefined;
    const heartbeat = heartbeatService(h.db, { beforeRunAttempt: async () => {
      if (entry) return;
      if (state !== "crashed editor") await setOwner();
      [entry] = await h.db.select({ execution: issues.executionRunId, checkout: issues.checkoutRunId })
        .from(issues).where(eq(issues.id, issueId));
    } });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const resumes = runs.filter(run => run.contextSnapshot?.wakeReason === reason);
    expect(entry).toEqual({ execution: state === "crashed editor" ? resumes[0]!.id : ownerId, checkout: ownerId });
    const [task] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    if (state === "live successor") {
      expect(resumes.map(run => run.status)).toEqual(["cancelled"]);
      expect(task).toMatchObject(lease);
    } else {
      expect.soft(resumes.map(run => run.status)).toEqual(["succeeded"]);
      expect.soft(resumes[0]?.stdoutExcerpt ?? "").toContain("dependency-ready");
      expect(task?.status).toBe("in_progress");
    }
  });

  it.each(["claim", "checkout", "dispatch"])("honors a board park before %s after admitting the removal", async boundary => {
    const { companyId, issueId, patch } = await fixture("native");
    await patch({ blockedByIssueIds: [] });
    let parkedRun: string | undefined;
    const park = async (id: string) => {
      if (parkedRun) return;
      parkedRun = id;
      await patch({ status: "backlog" });
    };
    const heartbeat = heartbeatService(h.db, {
      beforeChatControlRecoveryCheck: async ({ runId, stage }) => { if (stage === boundary) await park(runId); },
      beforeRunAttempt: async runId => { if (boundary === "checkout") await park(runId); },
    });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(parkedRun).toBeDefined();
    const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, parkedRun!));
    const [receipt] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, run!.wakeupRequestId!));
    expect.soft(receipt?.status).toBe("skipped");
    expect.soft(receipt?.finishedAt).not.toBeNull();
    expect.soft(run?.stdoutExcerpt ?? "").not.toContain("dependency-ready");
    expect.soft(run?.status).toBe("cancelled");
    if (boundary === "claim") expect.soft(run?.startedAt).toBeNull();
    expect((await issueService(h.db).getById(issueId))?.status).toBe("backlog");
  });

  it.each(["todo", "after checkout", "parked before claim", "parked at checkout", "parked twice", "workspace busy", "reblocked"])(
    "keeps the removal guard across preparation retry: %s", async mode => {
    const { companyId, issueId, agentId, patch, targetId, busy } = await queuedRemoval(mode);
    const shouldRun = mode === "todo" || mode === "after checkout";
    const latePark = mode === "parked at checkout";
    if (mode === "reblocked") await patch({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for sign-off." } });
    else if (!shouldRun && !latePark) await patch({ status: "backlog" });
    const worker = heartbeatService(h.db, { beforeRunAttempt: async id => {
      if (latePark && id === targetId) await patch({ status: "backlog" });
    } });
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    const [retried] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, targetId));
    expect.soft(retried?.status).toBe(shouldRun ? "succeeded" : "cancelled");
    if (!shouldRun && !latePark) expect.soft(retried?.startedAt).toBeNull();
    expect.soft(retried?.stdoutExcerpt?.includes("dependency-ready") ?? false).toBe(shouldRun);
    expect((await issueService(h.db).getById(issueId))?.status).toBe(shouldRun ? "in_progress" : mode === "reblocked" ? "blocked" : "backlog");
  });

  it("rejects a descriptor-only PATCH that validated before the removal committed", async () => {
    const { companyId, issueId, patch, heartbeat } = await fixture();
    let edit: Promise<unknown> | undefined;
    await h.db.transaction(async tx => {
      await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId }, tx);
      edit = patch({ unblockDescriptor: { owner: "board", action: "Wait for sign-off" } }, h.db, 422);
      await waitForRowWaiter(tx as unknown as Db);
    });
    await edit;
    expect(await issueService(h.db).getById(issueId)).toMatchObject({ status: "todo", unblockDescriptor: null });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    expect(runs.filter(r => r.contextSnapshot?.wakeReason === reason).map(r => r.status)).toEqual(["succeeded"]);
  });

  it.each(["pending", "dispatch"])("refuses delivery over an already stored board action at %s", async boundary => {
    const { companyId, issueId, patch } = await fixture();
    await patch({ blockedByIssueIds: [] });
    const unblockDescriptor = { owner: "board" as const, action: "Wait for sign-off" };
    const save = () => h.db.update(issues).set({ unblockDescriptor }).where(eq(issues.id, issueId));
    if (boundary === "pending") await save();
    const heartbeat = heartbeatService(h.db, { beforeChatControlRecoveryCheck: async ({ stage }) => {
      if (boundary === "dispatch" && stage === "dispatch") await save();
    } });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    expect.soft(runs.filter(r => r.stdoutExcerpt?.includes("dependency-ready"))).toHaveLength(0);
    expect(await issueService(h.db).getById(issueId)).toMatchObject({ unblockDescriptor });
  });

  it.each(["outbox", "claim", "checkout"])("preserves an approval linked before %s through assignment recovery", async phase => {
    const { companyId, issueId, agentId, patch, boardApp } = await fixture();
    await patch({ blockedByIssueIds: [] });
    const [approval] = await h.db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
      requestedByAgentId: agentId, payload: { title: "Proceed?" } }).returning();
    let linked = false;
    const link = async () => {
      if (linked) return;
      await issueApprovalService(h.db).link(issueId, approval!.id, { userId });
      linked = true;
    };
    const heartbeat = heartbeatService(h.db, {
      beforeChatControlRecoveryCheck: async ({ stage }) => { if (phase === "claim" && stage === "claim") await link(); },
      beforeRunAttempt: async () => { if (phase === "checkout") await link(); },
    });
    if (phase === "outbox") await link();
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(linked).toBe(true);
    expect.soft((await issueService(h.db).getById(issueId))?.status).toBe("blocked");
    const sweep = await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.drainActiveRunExecutions();
    expect.soft(sweep.assignmentDispatched).toBe(0);
    expect.soft(sweep.escalated).toBe(0);
    const starts = async () => (await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)))
      .filter(r => r.stdoutExcerpt?.includes("dependency-ready") && r.contextSnapshot?.wakeReason !== "issue_disposition_repair");
    expect.soft((await starts()).map(r => r.contextSnapshot?.wakeReason)).toEqual([]);
    const approved = await request(boardApp()).post(`/api/approvals/${approval!.id}/approve`).send({});
    expect(approved.status, approved.body.error).toBe(200);
    await heartbeat.drainActiveRunExecutions();
    expect((await starts()).map(r => r.contextSnapshot?.wakeReason)).toEqual(["approval_approved"]);
  });

  it.each([true, false])("rechecks an assignment selected from a stale todo before the wait was restored: %s", async restore => {
    const { companyId, issueId, agentId, patch, heartbeat } = await fixture("manual");
    await patch({ blockedByIssueIds: [] });
    let reached = false;
    const recovery = recoveryService(h.db, { enqueueWakeup: async (agent, options) => {
      expect(options?.reason).toBe("issue_assigned");
      reached = true;
      if (restore) {
        const [approval] = await h.db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
          requestedByAgentId: agentId, payload: { title: "Proceed?" } }).returning();
        await issueApprovalService(h.db).link(issueId, approval!.id, { userId });
        await patch({ status: "blocked" });
      }
      return heartbeat.wakeup(agent, options);
    } });
    const sweep = await recovery.reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true });
    await heartbeat.drainActiveRunExecutions();
    expect(reached).toBe(true);
    expect.soft(sweep.assignmentDispatched).toBe(restore ? 0 : 1);
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    expect(runs.filter(r => r.contextSnapshot?.wakeReason === "issue_assigned")).toHaveLength(restore ? 0 : 1);
  });
});
