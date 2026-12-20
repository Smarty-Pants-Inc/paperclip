import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, executionWorkspaces, heartbeatRuns, issueApprovals,
  issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { attentionService } from "../services/attention.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("new work behind a settled no-replay decision", () => {
  const h = createAttentionServiceHarness();
  async function fixture(errorCode = "controller_lease_lost") {
    resetBacklogContinuationPacingForTests(h.db);
    const { companyId, workerId: agentId, reviewerId: sender } = await h.seedCompany("RPL");
    const db = h.db, userId = randomUUID(), runId = randomUUID(), commentId = randomUUID();
    const ago = (hours: number) => new Date(Date.now() - hours * 3_600_000);
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: ago(5), updatedAt: ago(5) });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued')"], cwd: process.cwd() }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, agentId));
    const issueId = await h.insertIssue({ companyId, identifier: "RPL-1", title: "Finish from saved work", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId, createdAt: ago(5), updatedAt: ago(4) });
    const cancelled = errorCode === "cancelled" || errorCode === "operator_cancelled";
    await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, nativeIssueId: issueId, agentId, responsibleUserId: userId,
      runtimeMode: "native", nativePhase: "terminal_failure", status: cancelled ? "cancelled" : "failed", errorCode, invocationSource: "assignment",
      resultJson: errorCode === "operator_cancelled" ? { cancelledByActorType: "user", operatorInterrupted: true } : cancelled ? {
        cancellation: { source: "unknown", expected: false, initiator: { type: "system" }, reason: "Native session cancelled",
          recordedAt: ago(3).toISOString() },
      } : null,
      contextSnapshot: { issueId }, createdAt: ago(4), startedAt: ago(4), finishedAt: ago(3) });
    const cause = "native_continuation_requires_reconciliation";
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", recoveryState: "blocked", failureCode: cause });
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause, fingerprint: `native-continuation:${runId}`, status: "active", ownerType: "system", returnOwnerAgentId: agentId,
      nextAction: "Preserve the last save", createdAt: ago(3), evidence: { runId, originalFailureCode: errorCode,
        systemRecovery: { ...createSystemRecovery(runId), state: "complete", phase: "reconcile_effects" } } }).returning();
    const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending", payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id });
    const actionId = action!.id;
    const readAction = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)))[0]!;
    // The save finishes before either input exists. A separate approval prevents immediate continuation.
    await settleUnrecoverableExecutions(db, ago(2));
    expect(await readAction()).toMatchObject({ status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { runId, replay: "blocked" } } });
    await db.update(issues).set({ status: "in_progress", blockedTransitionAt: null, updatedAt: ago(1) }).where(eq(issues.id, issueId));
    expect(await getExecutionBlocker(db, companyId, issueId)).toMatchObject({ recoveryActionId: actionId });
    const heartbeat = heartbeatService(db);
    const scope = { companyId, issueId };
    async function intent() {
      const resolvedBlockerIssueId = await h.insertIssue({ companyId, identifier: "RPL-3", title: "Finished", status: "done" });
      await db.insert(issueRelations).values({ companyId, issueId: resolvedBlockerIssueId, relatedIssueId: issueId, type: "blocks" });
      const requestId = await db.transaction(tx => enqueueWake({ tx: tx as unknown as typeof db, ...scope, agentId,
        reason: "issue_blockers_resolved", payload: { resolvedBlockerIssueId, blockerIssueIds: [resolvedBlockerIssueId] },
        idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId }) }));
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId, requestId });
    }
    async function peer() {
      await db.insert(issueComments).values({ id: commentId, ...scope, authorType: "agent", authorAgentId: sender, body: "The prerequisite passed." });
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "agent", requestedByActorId: sender, payload: { issueId, commentId, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId], source: "issue.comment" } });
    }
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    // The process adapter doesn't file a native disposition. Its own disposition-repair requests are not task starts by recovery.
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' is distinct from 'issue_disposition_repair'`));
    const approve = () => db.update(approvals).set({ status: "approved" }).where(eq(approvals.id, approval!.id));
    async function sweep(drainFirst = false) {
      const worker = heartbeatService(db);
      await worker.checkAssignedWorkInvariant(scope);
      await continueHeldExecutions(db);
      if (drainFirst) await worker.resumeDeferredExecutionReceipts({ companyId });
      await deliverReconciledExecutions(db, worker.wakeup);
      if (!drainFirst) await worker.resumeDeferredExecutionReceipts({ companyId });
      await worker.drainActiveRunExecutions();
    }
    const cards = async () => (await attentionService(db).list(companyId, { userId, view: "all" })).items
      .filter(item => item.sourceKind === "recovery_action" && item.relatedIssue?.id === issueId);
    return { ...scope, actionId, agentId, userId, sender, commentId, runId, readAction, heartbeat, intent, peer, wakes, runs, approve, sweep, cards };
  }

  it.each([["intent", false], ["peer", false], ["intent", true], ["peer", true]] as const)(
    "%s first, drain first %s: after a restart one turn receives the peer's exact message", async (first, drainFirst) => {
    const f = await fixture("native_continuation_requires_reconciliation");
    await f[first]();
    await f[first === "intent" ? "peer" : "intent"]();
    const saved = (await f.wakes()).filter(w => w.status === "deferred_issue_execution");
    expect(saved.map(w => w.reason).sort()).toEqual(["issue_blockers_resolved", "issue_commented"]);
    const peer = saved.find(w => w.reason === "issue_commented")!;
    await f.approve();
    await f.sweep(drainFirst);
    await f.sweep();
    const turns = await f.runs();
    expect(turns.map(r => r.status)).toEqual(["succeeded"]);
    expect(turns[0]).toMatchObject({ retryOfRunId: f.runId, contextSnapshot: { forceFreshSession: true, previousRunId: f.runId } });
    expect((await f.wakes()).find(w => w.id === peer.id)).toMatchObject({ requestedByActorType: "agent", requestedByActorId: f.sender, runId: turns[0]!.id });
    expect(await deliveredQueuedCommentIds(h.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      commentIds: [f.commentId] })).toEqual(new Set([f.commentId]));
    expect(await f.readAction()).toMatchObject({ evidence: { automaticRecoveryHistory: { replay: "blocked" },
      freshContinuationSettlement: { sourceRunId: f.runId, replay: "none" }, continuationDelivery: "delivered" } });
    expect(await f.cards()).toHaveLength(0);
  });

  it.each(["intent", "skip", "peer"])("the %s write notifies the disposition owner after commit", async kind => {
    const f = await fixture();
    let notifications = 0;
    const stop = subscribeDeliveryWork(h.db, DELIVERY_QUEUES.executionDisposition, () => { notifications++; });
    try {
      if (kind === "skip") await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system",
        reason: "issue_continuation_needed", requestedByActorType: "system", payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
      else if (kind === "intent") await f.intent();
      else await f.peer();
    } finally { stop(); }
    expect(notifications).toBe(1);
    expect(await f.runs()).toHaveLength(0);
  });

  it.each(["before", "after"])("a diagnostic skipped %s two admission refusals isn't replayed as input", async order => {
    const f = await fixture();
    const { companyId, agentId, issueId } = f;
    const attempt = () => f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      requestedByActorType: "system", payload: { issueId }, contextSnapshot: { issueId } });
    if (order === "before") await attempt();
    const gate = createPostgresRunDispatchAdapter(h.db);
    for (let n = 0; n < 2; n++) {
      const [attempt] = await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "automation",
        status: "queued", contextSnapshot: { issueId, wakeReason: "issue_continuation_needed" } }).returning();
      expect(await gate.cancelStaleQueuedRun({ companyId, runId: attempt!.id, expectedStatus: "queued", now: new Date() }))
        .toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    }
    if (order === "after") await attempt();
    const [diagnostic] = await f.wakes();
    expect(diagnostic).toMatchObject({ status: "skipped", reason: "execution_reconciliation_required" });
    await f.approve();
    await f.sweep();
    await f.sweep();
    expect((await f.runs()).filter(r => r.status !== "cancelled").map(r => r.status)).toEqual(["succeeded"]);
    expect((await f.wakes()).find(w => w.id === diagnostic!.id)).toMatchObject({ status: "skipped", runId: null });
  });

  it.each(["approval", "stop", "later work", "new owner", "board", "closed", "dependency", "cleanup", "other hold", "wrong source", "new epoch", "no proof"])("does not bypass %s", async guard => {
    const f = await fixture(guard === "stop" ? "operator_cancelled" : undefined);
    await f.peer();
    if (guard === "later work") await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: f.issueId } });
    if (guard === "new owner") await h.db.update(issues).set({ assigneeAgentId: f.sender }).where(eq(issues.id, f.issueId));
    if (guard === "board") await h.db.update(issues).set({ status: "blocked", statusVersion: 2, blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: "board", action: "Decide whether to proceed" } }).where(eq(issues.id, f.issueId));
    if (guard === "closed") await h.db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));
    if (guard === "dependency") {
      const id = await h.insertIssue({ companyId: f.companyId, identifier: "RPL-2", title: "Open", status: "todo" });
      await h.db.insert(issueRelations).values({ companyId: f.companyId, issueId: id, relatedIssueId: f.issueId, type: "blocks" });
    }
    if (guard === "cleanup") await h.db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceFinalizationOwner: randomUUID() } })
      .where(eq(heartbeatRuns.id, f.runId));
    if (guard === "new epoch") {
      const workspaceId = randomUUID(), snapshotId = randomUUID();
      await h.db.insert(executionWorkspaces).values({ id: workspaceId, companyId: f.companyId, sourceIssueId: f.issueId, mode: "isolated_workspace",
        strategyType: "git_worktree", name: "Task files", providerType: "cloud_sandbox", metadata: { remoteWorkspace: {
          schema: "paperclip.remote-workspace.v1", epoch: 2, dirty: false, source: { kind: "empty" }, location: null, snapshotId, writerRunId: null } } });
      await h.db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, f.issueId));
      await h.db.update(heartbeatRuns).set({ runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1",
        workspaceId, leaseId: randomUUID(), providerLeaseId: randomUUID(), remoteCwd: "/workspace", epoch: 1, state: "saved", snapshotId } } })
        .where(eq(heartbeatRuns.id, f.runId));
    }
    if (guard === "no proof") await h.db.update(issueRecoveryActions).set({
      evidence: sql`${issueRecoveryActions.evidence} #- '{automaticRecovery,runId}'`,
    }).where(eq(issueRecoveryActions.id, f.actionId));
    if (guard === "other hold") await h.db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "stranded_assigned_issue", status: "active", ownerType: "board", cause: "stranded_assigned_issue",
      fingerprint: randomUUID(), nextAction: "Decide what to do next." });
    if (guard === "wrong source") await h.db.update(issueRecoveryActions).set({
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{automaticRecovery,runId}', to_jsonb(${randomUUID()}::text))`,
    }).where(eq(issueRecoveryActions.id, f.actionId));
    if (guard !== "approval") await f.approve();
    const before = (await f.runs()).map(r => r.id);
    await f.sweep();
    await f.sweep();
    expect((await f.runs()).map(r => r.id)).toEqual(before);
    expect((await f.readAction()).evidence.freshContinuation).toBeUndefined();
  });

  it("does not convert a wait on an active action into a fresh turn", async () => {
    const f = await fixture();
    await h.db.update(issueRecoveryActions).set({ status: "active", resolvedAt: null, outcome: null,
      evidence: { runId: f.runId, systemRecovery: createSystemRecovery(f.runId) } }).where(eq(issueRecoveryActions.id, f.actionId));
    await f.approve();
    await f.peer();
    await heartbeatService(h.db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await f.wakes()).toMatchObject([{ status: "deferred_issue_execution", payload: { executionWait: { recoveryActionId: f.actionId } } }]);
    expect(await f.runs()).toHaveLength(0);
  });

  it.each(["configuration_incomplete", "cancelled", "provider_tool_definition_invalid"])("%s: a person-only refusal has one actionable decision after restart", async code => {
    const f = await fixture(code);
    const prior = await f.readAction();
    await f.approve();
    await f.peer();
    await f.sweep();
    await f.sweep();
    expect(await f.runs()).toHaveLength(0);
    expect(await f.cards()).toMatchObject([{ subject: { status: "active", metadata: { ownerType: "board" } },
      decisionVerbs: [{ id: "open_recovery" }] }]);
    if (code === "configuration_incomplete") return; // Its existing configuration decision wins.
    await settleUnrecoverableExecutions(h.db, new Date(Date.now() + 2 * 3_600_000));
    const handoff = await f.readAction();
    expect(handoff).toMatchObject({ status: "active", ownerType: "board", nextAction: expect.stringContaining("continue the task or keep it on hold"),
      evidence: { automaticRecovery: prior.evidence.automaticRecovery, freshContinuationCheck: { nextCheckAt: null },
        replayDisposition: { outcome: "blocked", resolvedAt: prior.resolvedAt!.toISOString(), resolutionNote: prior.resolutionNote } } });
    expect(await h.db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.execution_recovery_handed_off"), sql`${activityLog.details}->>'reason' = ${code}`))).toHaveLength(1);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: f.userId, companyIds: [f.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), f.companyId)))));
    app.use(errorHandler);
    await request(app).post(`/api/issues/${f.issueId}/recovery-actions/resolve`).send({ actionId: f.actionId,
      outcome: "restored", sourceIssueStatus: "todo", executionReconciliation: { runId: f.runId, providerStopped: true,
        actionOutcome: "not_performed", outcomeEvidence: "The original provider stopped before submitting the action." } }).expect(200);
    await f.sweep();
    expect(await f.cards()).toHaveLength(0);
    expect(await getExecutionBlocker(h.db, f.companyId, f.issueId)).toBeNull();
  });
});
