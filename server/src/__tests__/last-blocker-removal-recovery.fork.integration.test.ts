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
  it.each(["no retry", "after checkout"])("keeps a prerequisite added before queued claim: %s", async mode => {
    const { companyId, issueId, agentId, blockerId, patch, targetId, heartbeat, busy } = await queuedRemoval(mode);
    await patch({ blockedByIssueIds: [blockerId] });
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
    const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, targetId));
    expect.soft(run).toMatchObject({ status: "cancelled", startedAt: null });
    expect.soft(await issueService(h.db).getById(issueId)).toMatchObject({ status: "blocked", executionRunId: null });
    expect.soft((await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId })).escalated).toBe(0);
    await patch({ blockedByIssueIds: [] });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    expect(runs.filter(r => r.contextSnapshot?.wakeReason === reason && r.stdoutExcerpt?.includes("dependency-ready"))).toHaveLength(1);
  });

  it.each(["accounting", "handoff"])("restores a prerequisite on an interrupted_preparation retry at %s", async gate => {
    const { companyId, issueId, agentId, blockerId, patch, targetId, busy } = await queuedRemoval("after checkout");
    const worker = heartbeatService(h.db, { beforeChatControlRecoveryCheck: async ({ runId, stage }) => {
      if (runId !== targetId || stage !== "dispatch") return;
      expect(await issueService(h.db).getById(issueId)).toMatchObject({ status: "in_progress", checkoutRunId: targetId, executionRunId: targetId });
      if (gate === "accounting") await patch({ blockedByIssueIds: [blockerId] });
    } });
    if (gate === "handoff") {
      // Add the edge at the first gate's commit, before the ownership gate takes the lock again.
      await h.db.execute(sql`create function late_retry_edge() returns trigger language plpgsql as $$begin
        insert into issue_relations(company_id, issue_id, related_issue_id, type)
          values(new.company_id, tg_argv[0]::uuid, new.issue_id, 'blocks'); return new; end$$`);
      await h.db.execute(sql.raw(`create trigger late_retry_edge after update of usage_json on heartbeat_runs for each row
        when (new.id = '${targetId}' and old.usage_json->'budgetDispatch' is null and new.usage_json->'budgetDispatch' is not null)
        execute function late_retry_edge('${blockerId}')`));
    }
    try {
      await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
    } finally {
      if (gate === "handoff") {
        await h.db.execute(sql`drop trigger late_retry_edge on heartbeat_runs`);
        await h.db.execute(sql`drop function late_retry_edge()`);
      }
    }
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy.map(b => b.id)).toEqual([blockerId]);
    const [retried] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, targetId));
    expect.soft(retried).toMatchObject({ status: "cancelled", resultJson: { cancellation: { expected: true } } });
    expect.soft(retried?.stdoutExcerpt ?? "").not.toContain("dependency-ready");
    const [task] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(task).toMatchObject({ status: "blocked", checkoutRunId: null, executionRunId: null });
    expect.soft((await taskInterruptionPresentation(h.db, task!))?.canRetry).not.toBe(true);
    await patch({ blockedByIssueIds: [] });
    await worker.dispatchPendingNativeStatusWakeups({ companyId });
    await worker.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    expect(runs.filter(r => r.contextSnapshot?.wakeReason === reason && r.stdoutExcerpt?.includes("dependency-ready"))).toHaveLength(1);
  });

  it.each(["workspace busy", "after checkout", "no retry", "scheduled workspace busy", "scheduled preparation"])(
    "preserves a real board PATCH comment beside queued removal: %s", async mode => {
    const scheduled = mode.startsWith("scheduled ");
    const { companyId, issueId, agentId, patch, heartbeat, targetId, busy } = await queuedRemoval(
      scheduled ? mode === "scheduled workspace busy" ? "workspace busy" : "after checkout" : mode,
      scheduled ? "comment" : undefined);
    if (!scheduled) await patch({ comment: "Please use the revised instructions." });
    await heartbeat.drainActiveRunExecutions();
    const [comment] = await h.db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorUserId, userId)));
    expect(comment).toBeDefined();
    const receipts = await h.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.requestedByActorId, userId)));
    expect.soft(receipts.map(r => [r.status, r.runId])).toEqual([["deferred_issue_execution", null]]);
    if (scheduled) {
      const [retry] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, targetId));
      expect((await heartbeat.promoteDueScheduledRetries(retry!.scheduledRetryAt!)).runIds).toContain(targetId);
    }
    await patch({ status: "backlog" });
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    const [saved] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipts[0]!.id));
    expect.soft(saved?.status).toBe("completed");
    expect.soft(runs.find(r => r.id === targetId)?.stdoutExcerpt ?? "").not.toContain("dependency-ready");
    const delivered = runs.filter(r => r.stdoutExcerpt?.includes("dependency-ready") && r.contextSnapshot?.wakeReason !== "issue_disposition_repair");
    expect(delivered.map(r => [r.contextSnapshot?.wakeReason, r.contextSnapshot?.wakeCommentId, r.contextSnapshot?.nativeStatusWakeIntentId]))
      .toEqual([["issue_commented", comment!.id, undefined]]);
  });

  it.each(["confirmation", "approval"])("restores the %s arriving before preparation retry promotion", async kind => {
    const { companyId, issueId, agentId, heartbeat, targetId, busy, boardApp } = await queuedRemoval("after checkout", "edge");
    let path: string;
    if (kind === "confirmation") {
      const card = await issueThreadInteractionService(h.db).create({ id: issueId, companyId }, {
        kind: "request_confirmation", continuationPolicy: "wake_assignee_on_accept", payload: { version: 1, prompt: "Release?" },
      }, { agentId });
      path = `/api/issues/${issueId}/interactions/${card.id}/accept`;
    } else {
      const [approval] = await h.db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
        requestedByAgentId: agentId, payload: { title: "Release?" } }).returning();
      await issueApprovalService(h.db).link(issueId, approval!.id, { userId });
      path = `/api/approvals/${approval!.id}/approve`;
    }
    const retry = () => h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, targetId));
    const [scheduled] = await retry();
    expect((await heartbeat.promoteDueScheduledRetries(scheduled!.scheduledRetryAt!)).runIds).not.toContain(targetId);
    expect.soft(await retry()).toMatchObject([{ status: "cancelled", error: null, errorCode: "issue_dependencies_blocked",
      resultJson: { cancellation: { expected: true, initiator: { type: "system" } } } }]);
    const [task] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(task).toMatchObject({ status: "blocked", executionRunId: null, checkoutRunId: null });
    expect.soft((await taskInterruptionPresentation(h.db, task!))?.canRetry).not.toBe(true);
    expect.soft((await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId })).escalated).toBe(0);
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    await request(boardApp()).post(path).send({}).expect(200);
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    expect(runs.filter(r => r.stdoutExcerpt?.includes("dependency-ready") && r.contextSnapshot?.wakeReason !== "issue_disposition_repair")
      .map(r => r.contextSnapshot?.wakeReason)).toEqual([kind === "approval" ? "approval_approved" : "issue_commented"]);
  });

  it.each(["REST", "native"])("does not replay a %s completion over a scheduled removal retry's independent block", async source => {
    const { companyId, issueId, agentId, reviewerId, patch, heartbeat, targetId, busy, boardApp } = await queuedRemoval(
      source === "REST" ? "after checkout" : "workspace busy", "edge");
    const next = await h.insertIssue({ companyId, identifier: "DEP-3", title: "New prerequisite", status: "in_progress", assigneeAgentId: reviewerId });
    await patch({ blockedByIssueIds: [next] });
    if (source === "REST") await request(boardApp()).patch(`/api/issues/${next}`).send({ status: "done" }).expect(200);
    else {
      await commitNativeStatusDecision(await nativeDecision(companyId, next, reviewerId, "done"));
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    }
    const receipts = () => h.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'resolvedBlockerIssueId' = ${next}`));
    // The REST route publishes after responding. Observe its receipt, never repeat the edit.
    await expect.poll(async () => (await receipts()).length).toBeGreaterThan(0);
    expect.soft((await receipts()).map(row => [row.status, row.runId])).toEqual(
      Array(source === "REST" ? 1 : 2).fill(["coalesced", targetId]));
    const [retry] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, targetId));
    expect((await heartbeat.promoteDueScheduledRetries(retry!.scheduledRetryAt!)).runIds).toContain(targetId);
    // The retry itself records a separate wait. Unlike a board status edit,
    // this is not a request to wake the assignee on already-complete dependencies.
    const unblockDescriptor = { owner: { agentId }, action: "Check the release after sign-off." };
    const server = boardApp(h.db, targetId).listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
      const address = server.address();
      if (!address || typeof address === "string") throw new Error("No test listener");
      const taskUrl = `http://127.0.0.1:${address.port}/api/issues/${issueId}`;
      const script = `if (process.env.PAPERCLIP_RUN_ID === '${targetId}') {
        const response = await fetch('${taskUrl}', { method: 'PATCH', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(${JSON.stringify({ status: "blocked", unblockDescriptor })}) });
        if (!response.ok) throw new Error(String(response.status) + ': ' + (await response.json()).error);
      } console.log('dependency-ready')`;
      await h.db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", script], cwd: process.cwd() } })
        .where(eq(agents.id, agentId));
      await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
      await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      await heartbeat.drainActiveRunExecutions();
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      await heartbeat.drainActiveRunExecutions();
    } finally { server.close(); }
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    const retried = runs.find(r => r.id === targetId);
    expect(retried, retried?.stderrExcerpt ?? undefined).toMatchObject({ status: "succeeded", stdoutExcerpt: expect.stringContaining("dependency-ready") });
    expect.soft(runs.filter(r => r.stdoutExcerpt?.includes("dependency-ready") && r.contextSnapshot?.wakeReason !== "issue_disposition_repair")
      .map(r => [r.id, r.contextSnapshot?.source])).toEqual([[targetId, retry!.contextSnapshot?.source]]);
    expect(await issueService(h.db).getById(issueId)).toMatchObject({ status: "blocked", unblockDescriptor });
  });

  it.each(["checkout", "retry checkout", "workspace promotion", "preparation promotion", "admission"])(
    "settles a prerequisite introduced before removal %s", async phase => {
    const promotion = phase.endsWith("promotion");
    const queued = phase === "admission" ? null : await queuedRemoval(
      phase === "checkout" ? "no retry" : phase === "workspace promotion" ? "workspace busy" : "after checkout",
      promotion ? "edge" : undefined);
    const { companyId, issueId, agentId, blockerId, patch, heartbeat, wakes } = queued ?? await fixture();
    const add = () => patch({ blockedByIssueIds: [blockerId] });
    if (queued) {
      const { targetId, busy } = queued;
      const worker = heartbeatService(h.db, { beforeRunAttempt: async id => {
        if (id === targetId && !promotion) await add();
      } });
      if (promotion) {
        await add();
        const [retry] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, targetId));
        expect((await worker.promoteDueScheduledRetries(retry!.scheduledRetryAt!)).runIds).not.toContain(targetId);
      }
      await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
      const [cancelled] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, targetId));
      expect.soft(cancelled).toMatchObject({ status: "cancelled", errorCode: "issue_dependencies_blocked",
        resultJson: { cancellation: { expected: true, initiator: { type: "system" } } } });
      expect.soft(cancelled?.stdoutExcerpt ?? "").not.toContain("dependency-ready");
    } else {
      await patch({ blockedByIssueIds: [] });
      let dispatch: Promise<unknown> | undefined, edit: Promise<unknown> | undefined;
      await h.db.transaction(async tx => {
        // Queue the outbox precheck, then the new edge. The latter owns the
        // next task lock, before enqueueWakeup can admit the original intent.
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
        dispatch = heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
        const first = await waitForRowWaiter(tx as unknown as Db);
        edit = add();
        await waitForRowWaiter(tx as unknown as Db, first);
      });
      await Promise.all([dispatch, edit]);
      await heartbeat.drainActiveRunExecutions();
      expect.soft((await wakes()).map(w => w.status)).toEqual(["skipped"]);
    }
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy.map(b => b.id)).toEqual([blockerId]);
    const [held] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(held).toMatchObject({ status: "blocked", executionRunId: null, checkoutRunId: null });
    expect.soft((await taskInterruptionPresentation(h.db, held!))?.canRetry).not.toBe(true);
    expect.soft((await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId })).escalated).toBe(0);
    await patch({ blockedByIssueIds: [] });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    expect(runs.filter(r => r.contextSnapshot?.wakeReason === reason && r.stdoutExcerpt?.includes("dependency-ready"))).toHaveLength(1);
  });

  it.each(["before", "after (board)", "after (assignee)"])("respects an independent action %s release", async when => {
    const { companyId, agentId, issueId, heartbeat, patch, wakes } = await fixture("native");
    const unblockDescriptor = { owner: when === "after (board)" ? "board" : { agentId }, action: "Wait for the signed release." };
    if (when === "before") await patch({ unblockDescriptor });
    await patch({ blockedByIssueIds: [] });
    if (when !== "before") {
      // Once the task is todo, only a fresh blocked decision can set an action.
      await patch({ unblockDescriptor }, h.db, 422);
      expect((await issueService(h.db).getById(issueId))?.status).toBe("todo");
      await patch({ status: "blocked", unblockDescriptor });
    } else {
      expect.soft(await wakes()).toHaveLength(0);
    }
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect.soft((await wakes()).some(wake => wake.runId)).toBe(false);
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const deliveries = runs.filter(run => run.contextSnapshot?.wakeReason);
    expect.soft(deliveries.filter(run => run.contextSnapshot?.wakeReason === reason)).toHaveLength(0);
    if (when === "after (assignee)") {
      // On the base, naming the assignee as unblock owner explicitly asks
      // that agent to act. The older removal must not deliver a second turn.
      const requests = deliveries.filter(run => run.contextSnapshot?.wakeReason === "issue_unblock_requested");
      expect(requests.map(run => [run.agentId, run.status])).toEqual([[agentId, "succeeded"]]);
      expect(requests[0]!.contextSnapshot?.nativeStatusWakeIntentId).toBeUndefined();
      expect(requests[0]!.contextSnapshot?.wakeReasons ?? []).not.toContain(reason);
      const [wake] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requests[0]!.wakeupRequestId!));
      expect(wake?.payload?.mutation).not.toBe("blocker_removed");
      expect((await issueService(h.db).getById(issueId))?.status).toBe("in_progress");
    } else {
      expect(deliveries).toHaveLength(0);
      expect(await issueService(h.db).getById(issueId)).toMatchObject({ status: "blocked", unblockDescriptor });
    }
  });

  it.each(["missing", "mismatched"])("refuses a removal whose block activity ID is %s", async kind => {
    const { companyId, issueId, patch, heartbeat, wakes } = await fixture();
    await patch({ blockedByIssueIds: [] });
    const [intent] = await wakes();
    const payload = { ...intent!.payload };
    if (kind === "missing") delete payload.blockActivityId;
    else payload.blockActivityId = randomUUID();
    await h.db.update(agentWakeupRequests).set({ payload }).where(eq(agentWakeupRequests.id, intent!.id));
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect.soft((await wakes()).map(wake => wake.status)).toEqual(["skipped"]);
    expect((await issueService(h.db).getById(issueId))?.status).toBe("todo");
  });

  it.each(["wake_assignee", "wake_assignee_on_accept", "accepted"] as const)("respects a human confirmation: %s", async policy => {
    const { companyId, issueId, agentId, heartbeat, patch, wakes } = await fixture("native");
    const interactions = issueThreadInteractionService(h.db);
    const task = { id: issueId, companyId, goalId: null, projectId: null };
    const question = await interactions.create(task, {
      kind: "request_confirmation", continuationPolicy: policy === "accepted" ? "wake_assignee_on_accept" : policy,
      payload: { version: 1, prompt: "Proceed with the release?" },
    }, { agentId });
    expect(question.status).toBe("pending");
    if (policy === "accepted") await interactions.acceptInteraction(task, question.id, {}, { userId });
    await patch({ blockedByIssueIds: [] });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    if (policy === "accepted") {
      const runs = await h.db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      ));
      const deliveries = runs.filter(run => run.contextSnapshot?.issueId === issueId && run.contextSnapshot.wakeReason === reason);
      expect(deliveries.map(run => run.status)).toEqual(["succeeded"]);
      expect(new Set((await wakes()).flatMap(wake => wake.runId ? [wake.runId] : []))).toEqual(new Set([deliveries[0]!.id]));
    } else {
      expect.soft(await wakes()).toHaveLength(0);
      expect((await issueService(h.db).getById(issueId))?.status).toBe("blocked");
    }
  });

  it.each(["queued", "claimed"])("delivers the human answer rather than a bare removal wake: %s", async stage => {
    const { companyId, issueId, agentId, patch, wakes } = await fixture("native");
    const interactions = issueThreadInteractionService(h.db);
    const task = { id: issueId, companyId, goalId: null, projectId: null };
    const question = await interactions.create(task, {
      kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "region", prompt: "Which region?", selectionMode: "single",
        options: [{ id: "west", label: "West" }, { id: "east", label: "East" }] }] },
    }, { agentId });
    await interactions.answerQuestions(task, question.id, { answers: [{ questionId: "region", optionIds: ["west"] }] }, { userId });
    // The task has already run. Remove the edge either before claim or at the executor's entry.
    await h.db.update(issues).set({ startedAt: new Date() }).where(eq(issues.id, issueId));
    await h.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, agentId));
    const [busy] = await h.db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    const remove = () => patch({ blockedByIssueIds: [] });
    const heartbeat = heartbeatService(h.db, { beforeRunAttempt: async () => {
      if (stage === "claimed") await remove();
    } });
    const context = { issueId, mutation: "interaction", interactionId: question.id, interactionKind: question.kind,
      interactionStatus: "answered", wakeReason: "issue_commented" };
    const answer = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: userId, payload: context, contextSnapshot: context });
    expect(answer).toMatchObject({ status: "queued", contextSnapshot: { ...context, dependencyBlockedInteraction: true } });
    if (stage === "queued") await remove();
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy).toEqual([]);
    expect.soft(runs.filter(run => run.contextSnapshot?.interactionId === question.id)).toMatchObject([{
      id: answer!.id, status: "succeeded", contextSnapshot: context, stdoutExcerpt: expect.stringContaining("dependency-ready"),
    }]);
    expect(await wakes()).toHaveLength(0);
  });

  it.each(["pending", "revision_requested", "approved"])("respects a linked approval on final removal: %s", async status => {
    const { companyId, issueId, heartbeat, patch, wakes } = await fixture("native");
    const [approval] = await h.db.insert(approvals).values({ companyId, type: "hire_agent", status, payload: {} }).returning();
    await h.db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id });
    await patch({ blockedByIssueIds: [] });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const task = await issueService(h.db).getById(issueId);
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const deliveries = runs.filter(run => run.contextSnapshot?.wakeReason === reason);
    if (status === "approved") {
      expect(deliveries.map(run => run.status)).toEqual(["succeeded"]);
    } else {
      expect.soft(task?.status).toBe("blocked");
      expect.soft(deliveries).toHaveLength(0);
      expect(await wakes()).toHaveLength(0);
    }
  });

  it.each(["none", "requeue_on_resolve", "dismissed"])("checks an active headless confirmation: %s", async policy => {
    const { companyId, issueId, patch, wakes } = await fixture();
    const confirmation = await confirmOnIssue(h.db, issueId, {
      companyId, companyName: "DEP Co", companyPrefix: "DEP", agentIdentityPolicy: "strict_agent_keys",
      principalType: "user", userId, agentId: null, agentName: null, agentRole: null, actorProfile: null,
      scopes: null, isInstanceAdmin: false, responsibleUserId: userId,
    }, { prompt: "Proceed with the release?", humanOnly: true,
      continuationPolicy: policy === "dismissed" ? "wake_assignee" : policy });
    if (policy === "dismissed") {
      await issueThreadInteractionService(h.db).dismissInteraction({ companyId, id: issueId }, confirmation.id, { userId });
    }
    const edited = await patch({ blockedByIssueIds: [] });
    expect.soft(edited.status).toBe(policy === "dismissed" ? "todo" : "blocked");
    expect(await wakes()).toHaveLength(policy === "dismissed" ? 1 : 0);
  });
});
