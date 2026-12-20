import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, environmentLeases,
  heartbeatRuns, issueApprovals, issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations,
  personStopReceipts, workspaceOperations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { attentionService } from "../services/attention.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("board review of terminal refusals after recovery", () => {
  const h = createAttentionServiceHarness();
  async function retainedHold(companyId: string, issueId: string, runId: string, state: "complete" | "exhausted") {
    const db = h.db, providerLeaseId = randomUUID();
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, provider: "daytona",
      providerLeaseId, status: "active", leasePolicy: "ephemeral", metadata: { driver: "sandbox", remoteCwd: "/work" } }).returning();
    const [run] = await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceSync: {
      schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64),
      finalHostSha256: null, workspaceId: randomUUID(), leaseId: lease!.id, providerLeaseId, remoteCwd: "/work", resourceDisposition: "destroy",
    } } }).where(eq(heartbeatRuns.id, runId)).returning();
    expect(await preserveNativeFailedWorkspace(db, run!)).toBeTruthy();
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "blocked", returnOwnerAgentId: null });
    const saved = readSystemRecovery(hold!.evidence)!;
    const source = { companyId, issueId, runId, actionId: hold!.id };
    const preservationOperationIds: string[] = [];
    if (state === "complete") {
      const [op] = await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId,
        phase: "workspace_recovery", status: "succeeded", finishedAt: new Date(), metadata: { recoveryActionId: hold!.id, leaseId: lease!.id } }).returning();
      preservationOperationIds.push(op!.id);
      await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize",
        status: "succeeded", finishedAt: new Date(), metadata: { owningService: "workspace_recovery", preservationOperationIds } });
    }
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, lease!.id));
    expect(await updateSystemRecovery(db, source, saved, { ...saved, state, revision: saved.revision + 1, preservationOperationIds,
      phase: state === "complete" ? "reconcile_effects" : "preserve_files", attempts: 1,
      failure: state === "complete" ? null : { code: "source_binding_invalid", retryClass: "service_required", evidenceFingerprint: "changed" },
    })).toBe(true);
    if (state === "exhausted") await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      retainedSourceFallbackCheck: { generationId: saved.generationId, reason: "workspace_authority_changed", nextCheckAt: null },
    })}::jsonb` }).where(eq(issueRecoveryActions.id, hold!.id));
  }

  type Shape = "dependency and peer" | "retained files" | "child diagnostic" | "bare cancellation";
  async function fixture(shape: Shape) {
    const files = shape === "retained files";
    const ageHours = shape === "dependency and peer" ? 25 : 0;
    resetBacklogContinuationPacingForTests(h.db);
    const { companyId, workerId: agentId, reviewerId: sender } = await h.seedCompany("RPL");
    const db = h.db, userId = randomUUID(), runId = randomUUID(), commentId = randomUUID();
    const ago = (hours: number) => new Date(Date.now() - (ageHours + hours) * 3_600_000);
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: ago(5), updatedAt: ago(5) });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued')"], cwd: process.cwd() }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, agentId));
    const issueId = await h.insertIssue({ companyId, identifier: "RPL-1", title: "Finish from saved work", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId, createdAt: ago(5), updatedAt: ago(4) });
    const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending", payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id });
    const cause = "native_continuation_requires_reconciliation";
    await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, nativeIssueId: issueId, agentId, responsibleUserId: userId,
      runtimeMode: "native", nativePhase: "terminal_failure", status: "failed", errorCode: "native_restart_recovery_blocked",
      error: "native_retry_source_superseded", invocationSource: "assignment", contextSnapshot: { issueId },
      createdAt: ago(4), startedAt: ago(4), finishedAt: ago(3) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", recoveryState: "blocked", failureCode: cause });
    if (files) await retainedHold(companyId, issueId, runId, "exhausted");
    else await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause, fingerprint: `native-continuation:${runId}`, status: "active", ownerType: "system", returnOwnerAgentId: agentId,
      nextAction: "Preserve the last save", createdAt: ago(3), evidence: { runId, originalFailureCode: "native_restart_recovery_blocked",
        systemRecovery: { ...createSystemRecovery(runId), state: "complete", phase: "reconcile_effects" } } });
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const actionId = action!.id;
    const readAction = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)))[0]!;
    // The save finishes before either input exists. A separate approval prevents immediate continuation.
    if (!files) await settleUnrecoverableExecutions(db, ago(2));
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
    async function peer(commentId = sourceCommentId) {
      await db.insert(issueComments).values({ id: commentId, ...scope, authorType: "agent", authorAgentId: sender, body: "The prerequisite passed." });
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "agent", requestedByActorId: sender, payload: { issueId, commentId, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId], source: "issue.comment" } });
    }
    const sourceCommentId = commentId;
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
    // A resource ledger can exist before dispatch. Without an affirmative
    // no-work receipt the stopped attempt needs a decision, not a replay.
    const bare = shape === "bare cancellation";
    const attemptId = randomUUID();
    if (!files) await db.insert(heartbeatRuns).values({ id: attemptId, companyId, agentId, issueId, runtimeMode: "legacy",
      invocationSource: "automation", status: "cancelled", errorCode: bare ? "cancelled" : "workspace_busy",
      createdAt: ago(2.6), startedAt: ago(2.55), finishedAt: ago(2.5), usageJson: { ledgerScope: { issueId } },
      contextSnapshot: { issueId, wakeReason: shape === "child diagnostic" ? "issue_children_completed" : "issue_blockers_resolved" } });
    if (!bare) for (const [i, wakeReason] of [files ? "issue_assigned" : "workspace_busy_retry", "transient_failure_retry", "transient_failure_retry"].entries()) {
      await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "automation", status: "cancelled",
        errorCode: "execution_reconciliation_required", createdAt: ago(1.5 - i / 10), finishedAt: ago(1.5 - i / 10), contextSnapshot: { issueId, wakeReason } });
    }
    async function submit() {
      if (shape === "dependency and peer") await intent();
      if (shape === "dependency and peer" || files) await peer();
      else await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
        requestedByActorType: "system", payload: { issueId }, contextSnapshot: { issueId } });
    }
    return { ...scope, actionId, agentId, userId, sender, commentId, runId, attemptId, readAction, heartbeat, submit, wakes, runs, approve, sweep, cards };
  }

  function board(f: Awaited<ReturnType<typeof fixture>>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: f.userId, companyIds: [f.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), f.companyId)))));
    app.use(errorHandler);
    return request(app);
  }

  const cases: Shape[] = ["dependency and peer", "retained files", "child diagnostic", "bare cancellation"];
  it.each(cases)("%s: one board decision, no automatic turn or input transfer", async shape => {
    const f = await fixture(shape);
    const prior = await f.readAction();
    await f.submit();
    const waiting = async () => (await f.wakes()).filter(w => (w.payload?.executionWait as { recoveryActionId?: string })?.recoveryActionId === f.actionId);
    const saved = await waiting();
    const diagnostic = shape === "child diagnostic" || shape === "bare cancellation";
    expect(saved.map(w => w.reason).sort()).toEqual(diagnostic ? ["execution_reconciliation_required"]
      : shape === "retained files" ? ["issue_commented"] : ["issue_blockers_resolved", "issue_commented"]);
    expect(saved.every(w => w.status === (diagnostic ? "skipped" : "deferred_issue_execution") && !w.runId)).toBe(true);
    await f.approve();
    await f.sweep();
    resetBacklogContinuationPacingForTests(h.db);
    await f.sweep(true);
    expect((await f.runs()).filter(r => r.status !== "cancelled")).toHaveLength(0);
    for (const row of saved) expect((await waiting()).find(w => w.id === row.id)).toMatchObject({ status: row.status, runId: null,
      requestedByActorId: row.requestedByActorId, requestedByActorType: row.requestedByActorType, payload: row.payload });
    expect(await f.cards()).toMatchObject([{ subject: { id: f.actionId, status: "active", metadata: { ownerType: "board" } },
      decisionVerbs: [{ id: "open_recovery" }] }]);
    const action = await f.readAction();
    expect(action).toMatchObject({ status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
      evidence: { automaticRecovery: prior.evidence.automaticRecovery, priorDisposition: { outcome: "blocked", automaticRecovery: prior.evidence.automaticRecovery },
        freshContinuationCheck: { nextCheckAt: null } } });
    expect(action.evidence.freshContinuation).toBeUndefined();
    expect(action.evidence.continuationDelivery).toBeUndefined();
    expect(action.nextAction).toMatch(diagnostic ? /stopped/i : /message/i);
    if (shape === "dependency and peer") expect(action.nextAction).toMatch(/dependenc/i);
    if (diagnostic) expect(action.nextAction).not.toMatch(/message waiting/i);
    const { body } = await board(f).get(`/api/issues/${f.issueId}`).expect(200);
    expect(body).toMatchObject({ activeRecoveryAction: { id: f.actionId }, executionBlocker: { recoveryActionId: f.actionId, runId: f.runId } });
    expect(await h.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.entityId, f.issueId), eq(activityLog.action, "issue.execution_recovery_handed_off")))).toHaveLength(1);
  });

  it.each(["approval", "Stop", "real successor", "changed owner", "board", "dependency", "cleanup", "foreign source"])(
    "does not take over a different wait: %s", async guard => {
      const f = await fixture("child diagnostic");
      await f.submit();
      if (guard === "Stop") await h.db.insert(personStopReceipts).values({ runId: f.attemptId });
      if (guard === "real successor") await h.db.update(heartbeatRuns).set({ status: "succeeded", errorCode: null }).where(eq(heartbeatRuns.id, f.attemptId));
      if (guard === "changed owner") await h.db.update(issues).set({ assigneeAgentId: f.sender }).where(eq(issues.id, f.issueId));
      if (guard === "board") await h.db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(), unblockDescriptor: { owner: "board", action: "Check first" } }).where(eq(issues.id, f.issueId));
      if (guard === "dependency") {
        const id = await h.insertIssue({ companyId: f.companyId, identifier: "RPL-9", title: "Check", status: "todo" });
        await h.db.insert(issueRelations).values({ companyId: f.companyId, issueId: id, relatedIssueId: f.issueId, type: "blocks" });
      }
      if (guard === "cleanup") await h.db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceFinalizationOwner: randomUUID() } }).where(eq(heartbeatRuns.id, f.runId));
      if (guard === "foreign source") await h.db.update(issueRecoveryActions).set({ returnOwnerAgentId: f.sender }).where(eq(issueRecoveryActions.id, f.actionId));
      if (guard !== "approval") await f.approve();
      await continueHeldExecutions(h.db);
      await continueHeldExecutions(h.db);
      expect((await f.readAction()).status).toBe("resolved");
      expect(await f.cards()).toHaveLength(0);
    });
});
