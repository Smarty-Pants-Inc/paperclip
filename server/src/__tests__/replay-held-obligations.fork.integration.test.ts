import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, environmentLeases, environments,
  executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueApprovals,
  issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations, nativeRunResults, personStopReceipts,
  completionContracts, workAssessments, workspaceOperations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { createQueuedCommentSteeringAdapter, findAutomaticSteeringHead, lockBoardQueuedComments } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { attentionService } from "../services/attention.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { acceptedFirstTurnCommentIdsSql, deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { commitNativeStatusDecision } from "../services/native-runtime/status-decision-committer.js";
import { NATIVE_STATUS_ARBITER_POLICY_VERSION } from "../services/native-runtime/status-arbiter.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("new work behind a settled no-replay decision", () => {
  const h = createAttentionServiceHarness();
  // A queued attempt no longer steals the running task's lock during the
  // sweep. It can still supersede an exact remote retry if that run fails.
  async function superseded(companyId: string, agentId: string, issueId: string, runId: string) {
    const db = h.db, queuedId = randomUUID(), sessionId = randomUUID();
    await db.update(agents).set({ adapterType: "paperclip_runner" }).where(eq(agents.id, agentId));
    const earlier = new Date(Date.now() - 600_000);
    const shared = { companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native" as const, contextSnapshot: { issueId } };
    await db.insert(heartbeatRuns).values([
      { ...shared, id: queuedId, status: "queued", createdAt: new Date(earlier.getTime() + 100) },
      { ...shared, id: runId, status: "running", createdAt: earlier, startedAt: earlier, nativeSessionId: sessionId },
    ]);
    await db.update(issues).set({ status: "blocked", blockedTransitionAt: earlier, executionRunId: runId, checkoutRunId: runId,
      executionLockedAt: earlier }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db);
    expect(await heartbeat.checkAssignedWorkInvariant({ companyId, issueId })).toMatchObject({
      outcome: "repaired", verdict: { reason: "blocked_with_live_run" } });
    expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]).toMatchObject({ status: "in_progress", executionRunId: runId });
    const [environment] = await db.insert(environments).values({ name: `Remote ${runId}`, driver: "sandbox" }).returning();
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, environmentId: environment!.id,
      provider: "daytona", providerLeaseId: randomUUID(), status: "active", leasePolicy: "ephemeral", metadata: { driver: "sandbox", remoteCwd: "/work" } }).returning();
    await db.update(heartbeatRuns).set({ status: "failed", nativePhase: "retryable_failure", finishedAt: new Date(),
      errorCode: "native_session_interrupted", runnerProfileJson: { nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3",
        state: "prepared", descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: runId,
        leaseId: lease!.id, providerLeaseId: lease!.providerLeaseId, remoteCwd: "/work", resourceDisposition: "destroy" },
        sessionCheckpoint: { sessionId: "driver", providerSessionId: "provider", identity: { runId, companyId, agentId, issueId, sessionId } } } })
      .where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "retryable_failure", attempt: 1,
      nextAttemptAt: earlier, recoveryState: "resuming_session", failureCode: "native_session_interrupted",
      failureDetail: { recoveryMode: "exact_checkpoint_resume", checkpointExists: true, providerSessionEstablished: true, providerEventsExist: false } });
    expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [runId] })).toMatchObject([
      { kind: "blocked", reason: "native_retry_source_superseded" },
    ]);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId!, state: "stopped" }) } })
      .where(eq(environmentLeases.id, lease!.id));
    return queuedId;
  }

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

  async function fixture(errorCode = "controller_lease_lost", ageHours = 0, files?: "complete" | "exhausted") {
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
    const queuedId = errorCode === "superseded" ? await superseded(companyId, agentId, issueId, runId) : null;
    await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id });
    if (queuedId) {
      const outcome = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: queuedId,
        expectedStatus: "queued", now: new Date() });
      expect(outcome).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      await db.update(agents).set({ adapterType: "process" }).where(eq(agents.id, agentId));
    } else {
      const cancelled = errorCode === "cancelled" || errorCode === "operator_cancelled";
      await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, nativeIssueId: issueId, agentId, responsibleUserId: userId,
        runtimeMode: "native", nativePhase: "terminal_failure", status: cancelled ? "cancelled" : "failed", errorCode, invocationSource: "assignment",
        error: errorCode === "native_restart_recovery_blocked" ? "native_retry_source_superseded" : null,
        resultJson: errorCode === "operator_cancelled" ? { cancelledByActorType: "user", operatorInterrupted: true } : cancelled ? {
          cancellation: { source: "unknown", expected: false, initiator: { type: "system" }, reason: "Native session cancelled",
            recordedAt: ago(3).toISOString() },
        } : null,
        contextSnapshot: { issueId }, createdAt: ago(4), startedAt: ago(4), finishedAt: ago(3) });
      const cause = "native_continuation_requires_reconciliation";
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", recoveryState: "blocked", failureCode: cause });
      if (files) await retainedHold(companyId, issueId, runId, files);
      else await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        cause, fingerprint: `native-continuation:${runId}`, status: "active", ownerType: "system", returnOwnerAgentId: agentId,
        nextAction: "Preserve the last save", createdAt: ago(3), evidence: { runId, originalFailureCode: errorCode,
          systemRecovery: { ...createSystemRecovery(runId), state: "complete", phase: "reconcile_effects" } } });
    }
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const actionId = action!.id;
    const readAction = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)))[0]!;
    // The save finishes before either input exists. A separate approval prevents immediate continuation.
    if (!files) await settleUnrecoverableExecutions(db, errorCode === "superseded" ? new Date() : ago(2));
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
    return { ...scope, actionId, agentId, userId, sender, commentId, runId, readAction, heartbeat, intent, peer, wakes, runs, approve, sweep, cards };
  }

  it.each(["before decision", "after decision", "queued", "before checkout", "before dispatch"])(
    "a Stop %s wins over a saved obligation and its fresh turn", async stage => {
    const f = await fixture();
    const { db } = h;
    await f.peer();
    await f.approve();
    const [saved] = await f.wakes();
    let stopped = false;
    const stop = async () => {
      if (stopped) return;
      stopped = true;
      if (stage === "before decision") {
        await db.insert(personStopReceipts).values({ runId: f.runId });
        return;
      }
      const [other] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
        status: "queued", contextSnapshot: { issueId: f.issueId } }).returning();
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: f.userId }; next(); });
      app.use("/api", agentRoutes(db));
      app.use(errorHandler);
      await request(app).post(`/api/heartbeat-runs/${other!.id}/cancel`).send({}).expect(200);
    };
    closeProcessRunAdmission();
    try {
      if (stage === "before decision") await stop();
      await continueHeldExecutions(db);
      if (stage === "after decision") await stop();
      await deliverReconciledExecutions(db, f.heartbeat.wakeup);
      if (stage === "queued") await stop();
      const worker = heartbeatService(db, {
        beforeRunAttempt: async () => { if (stage === "before checkout") await stop(); },
        beforeResolvedInteractionContinuationDispatchCheck: async () => { if (stage === "before dispatch") await stop(); },
      });
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await worker.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    expect(stopped).toBe(true);
    await f.sweep(true);
    await f.sweep();
    expect((await f.runs()).filter(r => r.status !== "cancelled").map(r => r.status)).toEqual([]);
    expect(await f.cards()).toHaveLength(0);
    expect((await f.wakes()).find(row => row.id === saved!.id)).toMatchObject({
      requestedByActorId: f.sender, payload: { commentId: f.commentId },
    });
    expect(await deliveredQueuedCommentIds(db, { companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, commentIds: [f.commentId] })).toEqual(new Set());
  });

  function board(f: Awaited<ReturnType<typeof fixture>>, actor?: "peer" | "run", peerRunId?: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = actor === "peer" ? { type: "agent", source: "agent_key", agentId: f.sender, companyId: f.companyId, runId: peerRunId }
        : { type: "board", source: "session", userId: f.userId, companyIds: [f.companyId], isInstanceAdmin: false,
        ...(actor === "run" ? { runId: peerRunId ?? f.runId } : {}),
        memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), f.companyId)))));
    app.use(errorHandler);
    return request(app);
  }

  async function checkFenced(f: Awaited<ReturnType<typeof fixture>>, drainFirst: boolean, descriptor?: Record<string, unknown>) {
    const saved = (await f.wakes()).filter(w => w.status === "deferred_issue_execution");
    expect(saved.map(row => row.reason).sort()).toEqual(descriptor ? ["issue_commented"] : ["issue_blockers_resolved", "issue_commented"]);
    await f.sweep(drainFirst);
    await f.sweep(!drainFirst);
    expect.soft(await f.runs()).toHaveLength(0);
    const receipts = await f.wakes();
    for (const row of saved) expect.soft(receipts.find(w => w.id === row.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      requestedByActorId: row.requestedByActorId, requestedByActorType: row.requestedByActorType, payload: row.payload });
    expect(receipts.find(w => w.requestedByActorId === f.sender)).toMatchObject({ payload: { commentId: f.commentId } });
    const [issue] = await h.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue).toMatchObject(descriptor ? { status: "blocked", unblockDescriptor: descriptor } : { status: "in_progress" });
  }

  async function resume(f: Awaited<ReturnType<typeof fixture>>, grant: "message" | "retry" | "continue") {
    const api = board(f), path = `/api/issues/${f.issueId}`;
    const waiting = (await f.wakes()).filter(w => w.status === "deferred_issue_execution");
    const ids = [f.commentId];
    if (grant === "message") {
      const result = await api.post(`${path}/comments`).send({ body: "The review is complete. Continue the task." }).expect(201);
      ids.push(result.body.id);
    } else if (grant === "continue") {
      await api.patch(path).send({ status: "todo" }).expect(200);
    } else {
      await api.post(`${path}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
    }
    const starts = async () => (await f.runs()).filter(r => r.status !== "cancelled");
    await waitForReal(async () => expect((await starts()).map(r => r.status)).toEqual(["succeeded"]), { timeout: 10_000 });
    await f.sweep();
    const runs = await starts();
    expect(runs).toHaveLength(1);
    const receipts = await f.wakes();
    for (const row of waiting) expect(receipts.find(w => w.id === row.id)).toMatchObject({ runId: runs[0]!.id,
      requestedByActorId: row.requestedByActorId, requestedByActorType: row.requestedByActorType });
    expect(await deliveredQueuedCommentIds(h.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: ids })).toEqual(new Set(ids));
  }

  async function repaired() {
    const f = await fixture("native_session_interrupted", 0, "exhausted");
    await f.peer();
    await f.intent();
    await f.approve();
    await f.sweep();
    await h.db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - 600_000) })
      .where(eq(agentWakeupRequests.companyId, f.companyId));
    await board(f).post(`/api/issues/${f.issueId}/recovery-actions/resolve`).send({ actionId: f.actionId, outcome: "restored",
      sourceIssueStatus: "in_progress", executionReconciliation: { runId: f.runId, providerStopped: true,
        actionOutcome: "not_performed", outcomeEvidence: "No external writes were submitted.",
        workspaceRepairEvidence: "Copied the retained files and checked the staged changes." } }).expect(200);
    expect((await f.readAction()).evidence.continuationDelivery).toBe("not_requested");
    return f;
  }

  it.each(["sweep", "automatic admission"])("aged input after repair waits for a real request: %s", async path => {
    const f = await repaired();
    if (path === "automatic admission") await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system",
      reason: "issue_continuation_needed", requestedByActorType: "system", payload: { issueId: f.issueId },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_continuation_needed" } });
    await checkFenced(f, path === "sweep");
    await resume(f, path === "sweep" ? "message" : "retry");
  });

  it("an unrelated task with only an aged wake still gets its ordinary assigned-work turn", async () => {
    const f = await repaired();
    const { companyId, agentId } = f;
    const createdAt = new Date(Date.now() - 600_000);
    const issueId = await h.insertIssue({ companyId, identifier: "RPL-4", title: "Other work", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: f.userId, createdAt, updatedAt: createdAt });
    await h.db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_execution_deferred",
      status: "deferred_issue_execution", payload: { issueId }, createdAt });
    closeProcessRunAdmission();
    try {
      expect(await f.heartbeat.checkAssignedWorkInvariant({ companyId, issueId })).toMatchObject({ outcome: "repaired" });
      expect(await f.runs()).toMatchObject([{ status: "queued", contextSnapshot: { issueId, source: "issue.assigned_work_invariant" } }]);
    } finally { resetProcessRunAdmissionForTests(); }
  });

  it("a native non-person turn cannot automatically steer a peer saved behind repair", async () => {
    const f = await repaired();
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      nativeIssueId: f.issueId, runtimeMode: "native", status: "running", startedAt: new Date(), invocationSource: "automation",
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_continuation_needed" } }).returning();
    const [issue] = await h.db.update(issues).set({ executionRunId: run!.id, checkoutRunId: run!.id })
      .where(eq(issues.id, f.issueId)).returning();
    await h.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: run!.id, agentId: f.agentId, seq: 1,
      eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
    const head = () => findAutomaticSteeringHead(h.db, issue!, run!, true);
    const locked = (queueId: string, commentId: string) => createQueuedCommentSteeringAdapter(h.db, { requireQueueHead: true })
      .withLockedTarget({ issue: issue!, queueId, commentId, targetRunId: run!.id, revision: "", automatic: true,
        actor: { actorType: "agent", actorId: f.sender, agentId: f.sender, runId: null, agentApiKeyId: null } },
      target => target.readPendingQueue());
    const peer = (await f.wakes()).find(row => row.requestedByActorId === f.sender)!;
    expect.soft(await head()).toBeNull();
    // Force the second read as if selection ran just before the repair.
    await expect.soft(locked(peer.id, f.commentId)).rejects.toMatchObject({ code: "queued_comment_order_mismatch" });
    expect((await f.wakes()).find(row => row.id === peer.id)).toMatchObject({ status: "deferred_issue_execution",
      runId: null, requestedByActorId: f.sender, payload: { commentId: f.commentId, preDispatchInputOnly: true } });
    const commentId = randomUUID();
    await h.db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId,
      authorType: "agent", authorAgentId: f.sender, body: "New information for this turn." });
    const [ordinary] = await h.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId,
      source: "automation", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: f.sender,
      status: "deferred_issue_execution", payload: { issueId: f.issueId, commentId, preDispatchInputOnly: true,
        _paperclipWakeContext: { wakeCommentIds: [commentId] } } }).returning();
    expect(await head()).toMatchObject({ queueId: ordinary!.id, commentId });
    expect(await locked(ordinary!.id, commentId)).toMatchObject({ state: "deferred", queueId: ordinary!.id });
  });

  it("a new peer message does not grant permission after repair but reaches the requested turn", async () => {
    const f = await repaired();
    const comments = async () => (await board(f).get(`/api/issues/${f.issueId}/comments`).expect(200)).body as (typeof issueComments.$inferSelect)[];
    const notices = async () => (await comments()).filter(row => row.presentation?.title === "Task waiting after file repair");
    expect.soft(await notices()).toMatchObject([{ authorType: "system", body: expect.stringContaining("Send a new message"),
      presentation: { kind: "system_notice", detailsDefaultOpen: true } }]);
    const commentId = randomUUID();
    const [peer] = await h.db.insert(agents).values({ companyId: f.companyId, name: "Second reviewer", adapterType: "process" }).returning();
    await h.db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId,
      authorType: "agent", authorAgentId: peer!.id, body: "Further information." });
    await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "agent", requestedByActorId: peer!.id, payload: { issueId: f.issueId, commentId },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: commentId, source: "issue.comment" } });
    await f.sweep();
    expect.soft((await f.runs()).map(row => row.status)).toEqual([]);
    expect((await f.wakes()).find(row => row.payload?.commentId === commentId)).toMatchObject({
      requestedByActorId: peer!.id, status: "deferred_issue_execution", runId: null });
    expect.soft(await notices()).toMatchObject([{ body: expect.stringMatching(/waiting.*Second reviewer/i) }]);
    await resume(f, "retry");
    expect(await notices()).toHaveLength(0);
    expect((await comments()).find(row => row.id === commentId)).toMatchObject({ authorType: "agent", authorAgentId: peer!.id,
      body: "Further information." });
    expect((await f.runs()).flatMap(r => r.contextSnapshot?.wakeCommentIds ?? []).filter(id => id === commentId)).toHaveLength(1);
    expect(await deliveredQueuedCommentIds(h.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      commentIds: [commentId] })).toEqual(new Set([commentId]));
  });

  it("a user-labelled wake naming the peer's comment cannot release a repair", async () => {
    const f = await repaired();
    await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: f.issueId, commentId: f.commentId },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: f.commentId, source: "issue.comment" } });
    await checkFenced(f, false);
    await resume(f, "message");
  });

  it.each(["pending", "repaired"])("a blocking PATCH with a reason is not consent to continue (%s)", async stage => {
    const f = stage === "pending" ? await fixture() : await repaired();
    if (stage === "pending") {
      await f.peer();
      await f.approve();
      await continueHeldExecutions(h.db);
      expect((await f.readAction()).evidence.continuationDelivery).toBe("pending");
    }
    const peer = (await f.wakes()).find(w => w.requestedByActorId === f.sender)!;
    const unblockDescriptor = { owner: "board", action: "Wait for sign-off" };
    await board(f).patch(`/api/issues/${f.issueId}`).send({ status: "blocked", unblockDescriptor,
      comment: "Keep this task blocked until I sign off." }).expect(200);
    await f.sweep();
    await f.sweep(true);
    expect.soft((await f.runs()).map(r => r.status)).toEqual([]);
    expect.soft((await h.db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor });
    expect((await f.wakes()).find(w => w.id === peer.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      requestedByActorId: f.sender, payload: { commentId: f.commentId } });
    await resume(f, "continue");
  });

  it.each(["message", "retry", "pending message", "pending retry", "continue"].flatMap(carrier =>
    ["queued", "pre-provider"].map(stage => ({ carrier, stage }))))(
    "a board block after admission wins over the $carrier carrier before dispatch ($stage)", async ({ carrier, stage }) => {
    const pending = carrier.startsWith("pending");
    const f = pending ? await fixture() : await repaired();
    if (pending) {
      await f.peer();
      await f.approve();
      await continueHeldExecutions(h.db);
      expect((await f.readAction()).evidence.continuationDelivery).toBe("pending");
    }
    const peer = (await f.wakes()).find(w => w.requestedByActorId === f.sender)!;
    const api = board(f), path = `/api/issues/${f.issueId}`;
    const unblockDescriptor = { owner: "board", action: "Wait for the second review" };
    let messageId: string | undefined, primaryId: string | undefined;
    let attempted = false;
    closeProcessRunAdmission();
    try {
      if (carrier === "continue") {
        await api.patch(path).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for review" } }).expect(200);
        await api.patch(path).send({ status: "todo" }).expect(200);
      } else if (carrier.endsWith("retry")) {
        await api.post(`${path}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
      } else {
        const posted = await api.post(`${path}/comments`).send({ body: "Resume now and use the revised requirements." }).expect(201);
        messageId = posted.body.id;
        expect(messageId).toBeTruthy();
      }
      await waitForReal(async () => expect((await f.runs()).map(r => r.status)).toEqual(["queued"]));
      if (messageId) {
        primaryId = (await f.runs())[0]!.wakeupRequestId!;
        expect((await f.wakes()).find(w => w.id === primaryId)).toMatchObject({
          requestedByActorType: "user", requestedByActorId: f.userId, payload: { commentId: messageId } });
      }
      const block = async () => {
        attempted = true;
        await api.patch(path).send({ status: "blocked", unblockDescriptor }).expect(200);
      };
      if (stage === "queued") await block();
      const worker = heartbeatService(h.db, { beforeResolvedInteractionContinuationDispatchCheck: async () => {
        if (stage === "pre-provider") await block();
      } });
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await worker.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    expect(attempted).toBe(true);
    await f.sweep(true);
    await f.sweep();
    expect.soft((await f.runs()).map(r => r.status)).toEqual(["cancelled"]);
    expect((await h.db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor });
    expect((await f.wakes()).find(w => w.id === peer.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      requestedByActorId: f.sender, payload: { commentId: f.commentId } });
    if (messageId) expect.soft((await f.wakes()).find(w => w.id === primaryId)).toMatchObject({ status: "deferred_issue_execution",
      runId: null, requestedByActorType: "user", requestedByActorId: f.userId, payload: { commentId: messageId, preDispatchInputOnly: true } });
    await resume(f, "continue");
    if (messageId) {
      const turn = (await f.runs()).find(r => r.status === "succeeded")!;
      const receipts = await f.wakes();
      for (const [id, actor, actorId, commentId] of [[primaryId, "user", f.userId, messageId], [peer.id, "agent", f.sender, f.commentId]]) {
        expect.soft(receipts.find(row => row.id === id)).toMatchObject({ runId: turn.id, requestedByActorType: actor,
          requestedByActorId: actorId, payload: { commentId, _paperclipWakeContext: { wakeCommentIds: [commentId] } } });
      }
      expect.soft(turn.contextSnapshot?.wakeCommentIds).toHaveLength(2);
      expect(await deliveredQueuedCommentIds(h.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
        commentIds: [messageId, f.commentId] })).toEqual(new Set([messageId, f.commentId]));
    }
  });

  it.each(["open", "blocked", "blocked with another user message"])("a queued carrier's later peer message respects the board: %s", async order => {
    const blocked = order !== "open";
    const mixed = order === "blocked with another user message";
    const f = await repaired();
    const api = board(f), path = `/api/issues/${f.issueId}`;
    const unblockDescriptor = { owner: "board", action: "Wait for the second review" };
    const commentId = randomUUID();
    let followupId: string;
    const personIds: string[] = [];
    closeProcessRunAdmission();
    try {
      if (mixed) personIds.push((await api.post(`${path}/comments`).send({ body: "Prepare the revised plan." }).expect(201)).body.id);
      else await api.post(`${path}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
      await waitForReal(async () => expect((await f.runs()).map(r => r.status)).toEqual(["queued"]));
      await h.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, id: commentId, authorType: "agent",
        authorAgentId: f.sender, body: "The follow-up review is ready." });
      await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "agent", requestedByActorId: f.sender, payload: { issueId: f.issueId, commentId, mutation: "comment" },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId, wakeCommentId: commentId,
          wakeCommentIds: [commentId], source: "issue.comment" } });
      const later = (await f.wakes()).find(row => row.payload?.commentId === commentId)!;
      expect(later).toMatchObject({ status: "deferred_issue_execution", runId: null, requestedByActorId: f.sender });
      followupId = later.id;
      if (mixed) {
        const note = await api.post(`${path}/comments`).send({ body: "Include the updated estimates too." }).expect(201);
        personIds.push(note.body.id);
        await waitForReal(async () => expect((await f.wakes()).find(w => w.payload?.commentId === note.body.id))
          .toMatchObject({ requestedByActorId: f.userId, status: "deferred_issue_execution", runId: null }));
      }
      if (blocked) await api.patch(path).send({ status: "blocked", unblockDescriptor }).expect(200);
      resetProcessRunAdmissionForTests();
      await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await f.heartbeat.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    await f.sweep(true);
    await f.sweep();
    if (blocked) {
      expect.soft((await f.runs()).map(r => r.status)).toEqual(["cancelled"]);
      expect.soft((await h.db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor });
      expect((await f.wakes()).find(w => w.id === followupId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        requestedByActorId: f.sender, payload: { commentId, preDispatchInputOnly: true } });
      await resume(f, "continue");
    }
    const readers = (await f.runs()).filter(r => r.status === "succeeded" && (r.contextSnapshot?.wakeCommentIds as string[])?.includes(commentId));
    expect(readers).toHaveLength(1);
    expect((await f.wakes()).find(w => w.id === followupId)).toMatchObject({ runId: readers[0]!.id, requestedByActorId: f.sender });
    const ids = [commentId, f.commentId, ...personIds];
    if (mixed) {
      expect((readers[0]!.contextSnapshot?.wakeCommentIds as string[]).slice().sort()).toEqual([...ids].sort());
      for (const id of personIds) expect((await f.wakes()).filter(w => w.payload?.commentId === id && w.status === "coalesced"))
        .toMatchObject([{ runId: readers[0]!.id, requestedByActorType: "user", requestedByActorId: f.userId }]);
    }
    expect(await deliveredQueuedCommentIds(h.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      commentIds: ids })).toEqual(new Set(ids));
  });

  it.each(["issue_status_changed", "issue_children_completed"].flatMap(reason =>
    [{ peer: true, block: true }, { peer: false, block: true }, { peer: true, block: false },
      ...(reason === "issue_status_changed" ? [{ peer: true, block: "after promotion" }] : [])].map(row => ({ reason, ...row }))))(
    "a later $reason behind queued Retry respects the latest decision (peer: $peer, block: $block)", async ({ reason, peer, block }) => {
    const f = await repaired();
    const api = board(f), path = `/api/issues/${f.issueId}`;
    const unblockDescriptor = { owner: "board", action: "Wait for the final approval" };
    const commentId = randomUUID(), ids = peer ? [f.commentId, commentId] : [f.commentId];
    const ledger = () => deliveredQueuedCommentIds(h.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: ids });
    let peerWakeId: string | undefined, childId: string | undefined, signalId: string;
    closeProcessRunAdmission();
    try {
      await api.post(`${path}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
      await waitForReal(async () => expect((await f.runs()).map(r => r.status)).toEqual(["queued"]));
      const [carrier] = await f.runs();
      if (peer) {
        await h.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, id: commentId,
          authorType: "agent", authorAgentId: f.sender, body: "The follow-up report is ready." });
        await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "agent", requestedByActorId: f.sender, payload: { issueId: f.issueId, commentId, mutation: "comment" },
          contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: commentId, source: "issue.comment" } });
        const later = (await f.wakes()).find(w => w.payload?.commentId === commentId)!;
        expect(later).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { replayCarrierRunId: carrier!.id } });
        peerWakeId = later.id;
      }
      if (reason === "issue_status_changed") {
        await api.patch(path).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "First review" } }).expect(200);
        await api.patch(path).send({ status: "todo" }).expect(200);
      } else {
        childId = await h.insertIssue({ companyId: f.companyId, parentId: f.issueId, identifier: "RPL-5",
          title: "Nonblocking child", status: "todo", responsibleUserId: f.userId });
        await api.patch(`/api/issues/${childId}`).send({ status: "done", comment: "The nonblocking report is ready." }).expect(200);
      }
      // The PATCH queues work after commit. Observe the exact later signal before the next decision.
      const signal = () => f.wakes().then(rows => rows.find(w => w.status === "deferred_issue_execution" &&
        (w.payload?._paperclipWakeContext as { wakeReason?: string })?.wakeReason === reason));
      await waitForReal(async () => expect(await signal()).toBeDefined());
      signalId = (await signal())!.id;
      if (peer) expect.soft(signalId).not.toBe(peerWakeId);
      expect((await f.runs()).map(r => r.status)).toEqual(["queued"]);
      const reblock = () => api.patch(path).send({ status: "blocked", unblockDescriptor }).expect(200);
      if (block === true) await reblock();
      const worker = heartbeatService(h.db, { beforeResolvedInteractionContinuationDispatchCheck: async ({ runId }) => {
        if (block === "after promotion" && carrier!.id !== runId) await reblock();
      } });
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await worker.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    await f.sweep(true);
    await f.sweep();
    if (block) {
      expect.soft((await f.runs()).map(r => r.status)).toEqual(block === "after promotion" ? ["cancelled", "cancelled"] : ["cancelled"]);
      expect.soft((await h.db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor });
      expect.soft(await ledger()).toEqual(new Set());
      if (peer) expect((await f.wakes()).find(w => w.id === peerWakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        requestedByActorType: "agent", requestedByActorId: f.sender, payload: { commentId, preDispatchInputOnly: true } });
      await resume(f, "continue");
    }
    const turns = (await f.runs()).filter(r => r.status === "succeeded");
    if (block || !childId) expect.soft(turns).toHaveLength(1);
    if (peer) expect.soft((await f.wakes()).find(w => w.id === peerWakeId)).toMatchObject({
      runId: turns.find(t => (t.contextSnapshot?.wakeCommentIds as string[])?.includes(commentId))?.id, requestedByActorId: f.sender });
    const delivered = (await f.wakes()).find(w => w.id === signalId)!;
    if (block === true && !childId) expect(delivered).toMatchObject({ status: "cancelled", runId: null });
    if (childId || !block) expect(turns.map(t => t.id)).toContain(delivered.runId);
    if (!childId) expect(delivered.payload?.commentId).toBeUndefined();
    if (childId) expect.soft(turns.filter(t => t.contextSnapshot?.completedChildIssueId === childId)).toMatchObject([
      { contextSnapshot: { childIssueSummaries: [{ id: childId, summary: "The nonblocking report is ready." }] } },
    ]);
    expect.soft(turns.flatMap(t => t.contextSnapshot?.wakeCommentIds ?? []).sort()).toEqual([...ids].sort());
    expect(await ledger()).toEqual(new Set(ids));
  });

  it.each(["person", "child", "reopening comment"].flatMap(input =>
    ["current", "blocked", "after promotion"].map(order => ({ input, order }))))(
    "a queued recovery with $input honors the board move: $order", async ({ input, order }) => {
    const reopen = input === "reopening comment";
    const f = reopen ? await repaired() : await fixture();
    const { issueId, companyId, agentId } = f, path = `/api/issues/${issueId}`, api = board(f);
    const unblockDescriptor = { owner: "board", action: "Wait for final approval" };
    let messageId: string | undefined, childId: string | undefined, receiptId: string;
    const ids = () => [...(reopen ? [f.commentId] : []), ...(messageId ? [messageId] : [])];
    const ledger = () => deliveredQueuedCommentIds(h.db, { companyId, issueId, agentId, commentIds: ids() });
    const signal = async (reason: string) => (await f.wakes()).find(w => w.status === "deferred_issue_execution" &&
      (w.payload?._paperclipWakeContext as { wakeReason?: string })?.wakeReason === reason);
    closeProcessRunAdmission();
    try {
      if (reopen) await api.post(`${path}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
      else {
        await f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
          requestedByActorType: "system", payload: { issueId }, contextSnapshot: { issueId } });
        expect(await f.wakes()).toMatchObject([{ status: "skipped", reason: "execution_reconciliation_required", runId: null }]);
        await f.approve();
        await continueHeldExecutions(h.db);
        await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
        expect((await f.readAction()).evidence.continuationDelivery).toBe("delivered");
        expect((await f.wakes()).filter(w => w.status !== "skipped").map(w => w.status)).toEqual(["queued"]);
      }
      await waitForReal(async () => expect((await f.runs()).map(r => r.status)).toEqual(["queued"]));
      const [carrier] = await f.runs();
      if (!reopen) expect(carrier!.contextSnapshot?.queuedCommentSourceWakeIds).toBeUndefined();
      const firstBlock = () => api.patch(path).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "First review" } }).expect(200);
      if (reopen) await firstBlock();
      if (input === "child") {
        childId = await h.insertIssue({ companyId, parentId: issueId, identifier: "RPL-6", title: "Independent child",
          status: "todo", responsibleUserId: f.userId });
        await api.patch(`/api/issues/${childId}`).send({ status: "done", comment: "The report is complete." }).expect(200);
      } else {
        const posted = await api.post(`${path}/comments`).send({ body: "Use the revised figures and finish the report." }).expect(201);
        messageId = posted.body.id;
        expect(messageId).toBeTruthy();
      }
      const reason = reopen ? "issue_reopened_via_comment" : childId ? "issue_children_completed" : "issue_commented";
      await waitForReal(async () => expect(await signal(reason)).toBeDefined());
      receiptId = (await signal(reason))!.id;
      if (!reopen) {
        await firstBlock();
        await api.patch(path).send({ status: "todo" }).expect(200);
        await waitForReal(async () => expect(await signal("issue_status_changed")).toBeDefined());
      }
      expect((await h.db.select().from(issues).where(eq(issues.id, issueId)))[0]?.status).toBe("todo");
      expect((await f.runs()).map(r => r.status)).toEqual(["queued"]);
      const block = () => api.patch(path).send({ status: "blocked", unblockDescriptor }).expect(200);
      if (order === "blocked") await block();
      const worker = heartbeatService(h.db, { beforeResolvedInteractionContinuationDispatchCheck: async ({ runId }) => {
        if (order === "after promotion" && carrier!.id !== runId) await block();
      } });
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    await f.sweep(true);
    await f.sweep();
    if (order !== "current") {
      expect.soft((await f.runs()).map(r => r.status)).toEqual(order === "blocked" ? ["cancelled"] : ["cancelled", "cancelled"]);
      expect.soft((await h.db.select().from(issues).where(eq(issues.id, issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor });
      expect.soft(await ledger()).toEqual(new Set());
      expect((await f.wakes()).find(w => w.id === receiptId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        payload: { preDispatchInputOnly: true } });
      await api.patch(path).send({ status: "todo" }).expect(200);
      await waitForReal(async () => expect((await f.runs()).some(r => r.status === "succeeded")).toBe(true), { timeout: 10_000 });
      await f.sweep();
    }
    const starts = (await f.runs()).filter(r => r.status !== "cancelled");
    expect(starts.map(r => r.status)).toEqual(["succeeded"]);
    const receipt = (await f.wakes()).find(w => w.id === receiptId);
    expect(receipt?.runId).toBe(starts[0]!.id);
    if (messageId) expect(receipt).toMatchObject({ requestedByActorType: "user", requestedByActorId: f.userId, payload: { commentId: messageId } });
    if (childId) expect(starts[0]!.contextSnapshot).toMatchObject({ completedChildIssueId: childId,
      childIssueSummaries: [{ id: childId, summary: "The report is complete." }] });
    expect(starts.flatMap(t => t.contextSnapshot?.wakeCommentIds ?? []).sort()).toEqual(ids().sort());
    expect(await ledger()).toEqual(new Set(ids()));
  });

  it("a comment with run provenance cannot grant a person turn after repair", async () => {
    const f = await repaired();
    const note = await board(f, "run").post(`/api/issues/${f.issueId}/comments`).send({ body: "Report from this run." }).expect(201);
    expect(note.body).toMatchObject({ authorType: "user", authorUserId: f.userId, createdByRunId: f.runId });
    await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: f.issueId, commentId: note.body.id },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: note.body.id, source: "issue.comment" } });
    await f.sweep();
    expect(await f.runs()).toHaveLength(0);
    await resume(f, "message");
  });

  type Fixture = Awaited<ReturnType<typeof fixture>>;
  // Record the *particular* primary admitted by each grant while dispatch is
  // closed. A later block revokes outstanding grants, not past deliveries.
  function authority(f: Fixture) {
    const allowed = new Set<string>(), completed = new Set<string>();
    return {
      async queued(source: "recovery" | "person" = "person") {
        const turns = (await f.runs()).filter(r => r.agentId === f.agentId && r.status === "queued");
        expect(turns).toHaveLength(1);
        const turn = turns[0]!;
        const primary = (await f.wakes()).find(w => w.id === turn.wakeupRequestId);
        expect(primary).toMatchObject({ runId: turn.id, agentId: f.agentId, payload: { issueId: f.issueId } });
        if (source === "recovery") {
          expect((await f.readAction()).evidence.continuationRunId).toBe(turn.id);
        } else {
          expect(primary).toMatchObject({ requestedByActorType: "user", requestedByActorId: f.userId });
          expect(["issue_status_changed", "task_retry", "issue_commented", "issue_reopened_via_comment"]).toContain(primary!.reason);
        }
        allowed.add(primary!.id);
      },
      async report(childId: string) {
        // Stock work on a running task, not a grant to deliver anything held
        // across a block. A subsequent block also revokes this exact receipt.
        if (!allowed.size) return;
        const [task] = await h.db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId));
        const report = (await f.wakes()).find(w => w.payload?.completedChildIssueId === childId);
        if (task?.status === "in_progress" && report && !report.payload?.preDispatchInputOnly) allowed.add(report.id);
      },
      async message(commentId: string) {
        const rows = (await f.wakes()).filter(w => w.requestedByActorType === "user" && w.requestedByActorId === f.userId &&
          w.payload?.commentId === commentId);
        expect(rows).toHaveLength(1);
        allowed.add(rows[0]!.id);
      },
      async continued() {
        const rows = (await f.wakes()).filter(w => w.requestedByActorType === "user" && w.requestedByActorId === f.userId &&
          (w.reason === "issue_status_changed" || (w.payload?._paperclipWakeContext as { wakeReason?: string })?.wakeReason === "issue_status_changed"));
        expect(rows).toHaveLength(1);
        allowed.add(rows[0]!.id);
      },
      block() { allowed.clear(); },
      check(runId: string, wakeId: string | null, reason: unknown) {
        const granted = completed.has(runId) || (wakeId !== null && allowed.delete(wakeId));
        expect.soft(granted, `run ${runId} has no grant after the last block (primary ${wakeId}, ${reason})`).toBe(true);
        if (granted) completed.add(runId);
      },
    };
  }

  // Count consumers and still-pending owners independently. A reservation
  // alone is not acceptance; even a failed run can own accepted first input.
  async function conserved(f: Fixture, grants: ReturnType<typeof authority>, ids: string[], childId?: string, discarded: string[] = []) {
    const runs = (await f.runs()).filter(r => r.agentId === f.agentId && r.contextSnapshot?.issueId === f.issueId);
    const receipts = await f.wakes();
    const pending = receipts.filter(w => w.status === "deferred_issue_execution" && !w.runId && w.agentId === f.agentId && w.payload?.issueId === f.issueId);
    const ledger = await deliveredQueuedCommentIds(h.db, { ...f, commentIds: ids });
    const returned = new Set([...discarded, ...runs.flatMap(r => (r.resultJson?.personStop as { returned?: string[] })?.returned ?? [])]);
    const accepted = new Map((await h.db.select({ id: heartbeatRuns.id, ids: acceptedFirstTurnCommentIdsSql(heartbeatRuns) })
      .from(heartbeatRuns).innerJoin(issues, and(eq(issues.id, f.issueId), eq(issues.companyId, heartbeatRuns.companyId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issues.id}::text`))
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId))))
      .map(r => [r.id, r.ids ?? []]));
    const consumers = runs.filter(r => r.status === "succeeded" || accepted.get(r.id)?.length ||
      (r.usageJson?.budgetDispatch as { handedOffAt?: string })?.handedOffAt);
    for (const run of consumers) grants.check(run.id, run.wakeupRequestId, run.contextSnapshot?.wakeReason);
    const thread = (await board(f).get(`/api/issues/${f.issueId}/comments`).expect(200)).body as (typeof issueComments.$inferSelect)[];
    for (const id of ids) {
      const parked = pending.filter(w => (w.payload?._paperclipWakeContext as { wakeCommentIds?: string[] })?.wakeCommentIds?.includes(id));
      const delivered = consumers.filter(run => {
        if (accepted.get(run.id)?.includes(id)) return true;
        const ctx = run.contextSnapshot;
        return (ctx?.wakeCommentIds as string[])?.includes(id) ||
          (ctx?.paperclipWake as { comments?: { id: string }[] })?.comments?.some(c => c.id === id) ||
          (run.retryOfRunId && (ctx?.executionContinuation as { messages?: { id: string }[] })?.messages?.some(m => m.id === id));
      });
      expect.soft(ledger.has(id), `delivery ledger for ${id}`).toBe(delivered.length === 1);
      expect.soft({ delivered: delivered.length, parked: parked.length }, `ownership of ${id}`).toEqual(returned.has(id)
        ? { delivered: 0, parked: 0 } : ledger.has(id) ? { delivered: 1, parked: 0 } : { delivered: 0, parked: 1 });
      if (parked.length) {
        const queue = (await board(f).get(`/api/issues/${f.issueId}/queued-comments`).expect(200)).body;
        // GET projects the first receipt. Read the board's locked snapshot
        // for this particular receipt too, not just an unrelated queue head.
        expect.soft(queue.state).toBe("deferred");
        const exact = await h.db.transaction(tx => lockBoardQueuedComments({ tx, issue: { companyId: f.companyId, id: f.issueId },
          actor: { actorType: "user", actorId: f.userId, agentId: null, runId: null, agentApiKeyId: null }, queueId: parked[0]!.id }));
        expect.soft(exact.queue.entries.map(e => e.comment.id)).toContain(id);
        const comment = thread.find(c => c.id === id);
        expect.soft(comment?.body).toBeTruthy();
        expect.soft(comment?.authorAgentId ?? comment?.authorUserId).toBe(parked[0]!.requestedByActorId);
      }
    }
    if (childId) {
      const parked = pending.filter(w => w.payload?.completedChildIssueId === childId);
      const delivered = consumers.filter(r => r.contextSnapshot?.completedChildIssueId === childId);
      expect.soft(parked.length + delivered.length, "child report owners").toBe(1);
      if (parked.length) {
        expect.soft(thread.some(c => c.authorType === "system" && /child report/i.test(c.body) && /waiting/i.test(c.body)),
          "the board can see the waiting report").toBe(true);
      }
    }
  }

  async function stopTurn(f: Fixture, runId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: f.userId }; next(); });
    app.use("/api", agentRoutes(h.db));
    app.use(errorHandler);
    await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
  }

  async function reviewRun(f: Fixture) {
    const { companyId } = f;
    const taskId = await h.insertIssue({ companyId, identifier: "RPL-9", title: "Review this task", status: "in_progress",
      assigneeAgentId: f.sender, responsibleUserId: f.userId });
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId, issueId: taskId, agentId: f.sender,
      status: "running", startedAt: new Date(), contextSnapshot: { issueId: taskId }, responsibleUserId: f.userId }).returning();
    return run!.id;
  }

  // One instance of each event, plus a second block to supersede either kind of move.
  // Only Blocked can be reopened or continued. When Retry isn't first it addresses
  // the already queued recovery; no order relies on a pre-inserted input receipt.
  const events = ["block", "child", "person", "peer", "retry", "continue", "stop", "block after promotion", "handoff"] as const;
  type Step = typeof events[number];
  function* orders(steps: Step[] = [], blocked = false): Generator<{ order: string; steps: Step[] }> {
    if (steps.length) yield { order: steps.join("/"), steps };
    if (steps.length === 4 || steps.includes("stop") || steps.includes("block after promotion")) return;
    for (const step of events) {
      if (step === "block" ? steps.filter(s => s === step).length === 2 : steps.includes(step)) continue;
      if ((step === "peer" || step === "continue") && !blocked) continue;
      if (step === "block after promotion" && (blocked || steps.indexOf("continue") <= steps.lastIndexOf("block"))) continue;
      // A handed-off turn owns earlier inputs. Test only new arrivals during its cancellation.
      if (step === "handoff" && steps.length) continue;
      if (steps.includes("handoff") && !(steps.length === 1 ? step === "block" : ["person", "child"].includes(step))) continue;
      yield* orders([...steps, step], step === "block" || (blocked && step !== "peer" && step !== "continue"));
    }
  }
  // All short prefixes and all promotion/hand-off edges. Sample the other
  // four-step permutations reproducibly to keep the embedded database run bounded.
  let seed = 2954;
  const matrix = [...orders()].filter(({ steps }) => {
    if (steps.includes("handoff")) return steps.length >= 3;
    if (steps.length < 4 || steps.includes("block after promotion") || steps.includes("peer") && steps[0] === "retry") return true;
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed % 5 === 0;
  });
  it.each(matrix)("replay order $order (seed 2954)", async ({ steps }) => {
    const retryFirst = steps[0] === "retry";
    const f = retryFirst ? await repaired() : await fixture();
    const grants = authority(f);
    const { issueId, companyId, agentId } = f, path = `/api/issues/${issueId}`, api = board(f);
    const task = async () => (await h.db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const messages = new Map<string, string>();
    if (retryFirst) messages.set(f.commentId, f.sender);
    let block: { owner: string; action: string } | null = null, childId: string | undefined;
    const observe = async (match: (w: typeof agentWakeupRequests.$inferSelect) => boolean) =>
      waitForReal(async () => expect((await f.wakes()).some(match)).toBe(true));
    closeProcessRunAdmission();
    try {
      if (!retryFirst) {
        await f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
          requestedByActorType: "system", payload: { issueId }, contextSnapshot: { issueId } });
        await f.approve();
        await continueHeldExecutions(h.db);
        await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
        expect(await f.runs()).toMatchObject([{ status: "queued" }]);
        await grants.queued("recovery");
      }
      for (const [i, step] of steps.entries()) {
        if (step === "stop") {
          const [turn] = (await f.runs()).filter(r => r.agentId === agentId);
          await stopTurn(f, turn!.id);
        } else if (step === "handoff") {
          const [turn] = await f.runs();
          grants.check(turn!.id, turn!.wakeupRequestId, turn!.contextSnapshot?.wakeReason);
          await h.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(),
            usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, turn!.id));
        } else if (step === "block after promotion") {
          break; // Inject at the dispatch boundary below.
        } else if (step === "retry") {
          const observedRunId = retryFirst ? f.runId : (await f.runs()).find(r => r.agentId === agentId)!.id;
          await api.post(`${path}/retry`).send({ observedRunId, idempotencyKey: randomUUID() }).expect(202);
          await waitForReal(async () => expect((await f.runs()).filter(r => r.agentId === agentId)).toMatchObject([{ status: "queued" }]));
          if (retryFirst) await grants.queued();
        } else if (step === "block") {
          grants.block();
          block = { owner: "board", action: `Wait for approval ${i}` };
          await api.patch(path).send({ status: "blocked", unblockDescriptor: block }).expect(200);
        } else if (step === "continue") {
          await api.patch(path).send({ status: "todo" }).expect(200);
          await observe(w => (w.payload?._paperclipWakeContext as { wakeReason?: string })?.wakeReason === "issue_status_changed");
          await grants.continued();
          block = null;
        } else if (step === "child") {
          childId = await h.insertIssue({ companyId, parentId: issueId, identifier: "RPL-7", title: "Independent report",
            status: "todo", responsibleUserId: f.userId });
          await api.patch(`/api/issues/${childId}`).send({ status: "done", comment: "The findings are ready." }).expect(200);
          await observe(w => w.payload?.completedChildIssueId === childId);
          await grants.report(childId);
        } else {
          // A real prerequisite keeps a person's POST from implicitly reopening.
          const dependency = block && step === "person" ? await h.insertIssue({ companyId, identifier: "RPL-8",
            title: "Review", status: "todo", responsibleUserId: f.userId }) : null;
          if (dependency) await h.db.insert(issueRelations).values({ companyId, issueId: dependency, relatedIssueId: issueId, type: "blocks" });
          const peer = step === "peer";
          const peerRunId = peer ? await reviewRun(f) : undefined;
          const note = await (peer ? board(f, "peer", peerRunId) : api).post(`${path}/comments`)
            .send({ body: `Update from ${step}.`, ...(peer ? { resume: true } : {}) });
          expect(note.status, JSON.stringify(note.body)).toBe(201);
          if (peerRunId) await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, peerRunId));
          messages.set(note.body.id, peer ? f.sender : f.userId);
          await observe(w => w.payload?.commentId === note.body.id);
          if (!peer && !block) await grants.message(note.body.id);
          if (dependency) await h.db.update(issues).set({ status: "done" }).where(eq(issues.id, dependency));
          if (peer) block = null;
        }
        if (block) expect(await task()).toMatchObject({ status: "blocked", unblockDescriptor: block });
      }
      const [carrier] = (await f.runs()).filter(r => r.agentId === agentId);
      if (steps.includes("handoff")) expect(await createPostgresRunDispatchAdapter(h.db).cancelStaleQueuedRun({ companyId,
        runId: carrier!.id, expectedStatus: "running", now: new Date() })).toMatchObject({ outcome: "cancelled" });
      const worker = heartbeatService(h.db, { beforeResolvedInteractionContinuationDispatchCheck: async ({ runId }) => {
        if (steps.includes("block after promotion") && carrier!.id !== runId) {
          grants.block();
          block = { owner: "board", action: "A new decision during promotion" };
          await api.patch(path).send({ status: "blocked", unblockDescriptor: block }).expect(200);
        }
      } });
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    await f.sweep(true);
    if (steps.includes("block after promotion")) expect(block).not.toBeNull();
    const successes = async () => (await f.runs()).filter(r => r.agentId === agentId && r.status === "succeeded");
    const ids = [...messages.keys()];
    const ledger = () => deliveredQueuedCommentIds(h.db, { companyId, issueId, agentId, commentIds: ids });
    await conserved(f, grants, ids, childId);
    if (block || steps.includes("stop") || steps.indexOf("peer") > steps.indexOf("continue")) {
      expect((await f.runs()).filter(r => r.agentId === agentId && r.status !== "cancelled")).toHaveLength(0);
      if (block) expect(await task()).toMatchObject({ status: "blocked", unblockDescriptor: block });
      expect(await ledger()).toEqual(new Set());
      const receipts = await f.wakes();
      const parked = { status: "deferred_issue_execution", runId: null, payload: { preDispatchInputOnly: true,
        executionWait: { reason: "execution_recovery", recoveryActionId: f.actionId } } };
      const thread = (await api.get(`${path}/comments`).expect(200)).body as (typeof issueComments.$inferSelect)[];
      for (const [id, actor] of messages) {
        expect(receipts.filter(w => w.payload?.commentId === id && w.requestedByActorId === actor)).toMatchObject([parked]);
        expect(thread.find(c => c.id === id && (c.authorAgentId ?? c.authorUserId) === actor)?.body).toBeTruthy();
      }
      // The queue API projects the head receipt only. The original authors and
      // messages above remain visible in the thread for every queued receipt.
      if (messages.size) {
        const queue = (await api.get(`${path}/queued-comments`).expect(200)).body;
        expect(queue.state).toBe("deferred");
        expect(ids).toContain(queue.entries[0]?.comment.id);
      }
      if (childId) expect(receipts.filter(w => w.payload?.completedChildIssueId === childId)).toMatchObject([parked]);
      if (!messages.size && !childId) return;
      closeProcessRunAdmission();
      try {
        if (!block) await api.patch(path).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Check first" } }).expect(200);
        await api.patch(path).send({ status: "todo" }).expect(200);
        await waitForReal(async () => expect((await f.runs()).filter(r => r.status === "queued")).toHaveLength(1));
      } finally { resetProcessRunAdmissionForTests(); }
      await grants.queued();
      await f.heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      await f.heartbeat.drainActiveRunExecutions();
      expect(await successes()).toHaveLength(1);
      await conserved(f, grants, ids, childId);
    }
    const turns = await successes();
    if (childId) expect(turns.filter(r => r.contextSnapshot?.completedChildIssueId === childId)).toMatchObject([
      { contextSnapshot: { childIssueSummaries: [{ id: childId, summary: "The findings are ready." }] } }]);
    expect(await ledger()).toEqual(new Set(ids));
  });

  async function operatorTurn() {
    const f = await fixture("cancelled");
    await f.peer();
    await f.approve();
    await f.sweep();
    expect(await f.cards()).toHaveLength(1);
    await board(f).post(`/api/issues/${f.issueId}/recovery-actions/resolve`).send({ actionId: f.actionId,
      outcome: "restored", sourceIssueStatus: "todo", executionReconciliation: { runId: f.runId, providerStopped: true,
        actionOutcome: "not_performed", outcomeEvidence: "The original provider stopped before submitting the action." } }).expect(200);
    expect((await f.readAction()).evidence.continuationDelivery).toBe("pending");
    return f;
  }

  async function drain(f: Fixture) {
    resetProcessRunAdmissionForTests();
    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await f.heartbeat.drainActiveRunExecutions();
    await f.sweep(true);
  }

  const ownTurns = async (f: Fixture) => (await f.runs()).filter(r => r.agentId === f.agentId && r.status !== "cancelled");
  const hold = { owner: "board", action: "Wait for my new approval" };

  // Generate only transitions the board can actually perform: Reorder needs
  // two queued messages; final Discard needs one; Stop targets the new run.
  type Event = "operator" | "pending" | "repair" | "deliver" | "opening" | "board opening" | "child" | "late peer" |
    "discard" | "discard opening" | "discard rider" | "reorder" | "block" | "peer reopen" | "person" | "continue" | "stop" |
    "aged sweep" | "sweep admission" | "discard all";
  function* crossings(prefix: Event[] = []): Generator<{ order: string; steps: Event[] }> {
    const last = prefix.at(-1);
    const next: Event[] = [];
    if (!last) next.push("operator", "pending", "repair");
    if (last === "operator") next.push("deliver", "block");
    if (last === "deliver") next.push("late peer", "child", "block");
    if (last === "late peer" && !prefix.includes("child")) next.push("child");
    if (last === "child" && !prefix.includes("late peer")) next.push("discard", "late peer");
    if (last === "pending") next.push("opening", "board opening");
    if (last === "opening" || last === "board opening") next.push("reorder", "block");
    if (last === "reorder") next.push("block", "discard opening", "discard rider");
    if (last === "discard opening" || last === "discard rider" || last === "repair") next.push("block");
    if (last === "block" && prefix.includes("operator")) next.push("peer reopen");
    if (last === "block" && prefix.includes("repair")) next.push("person");
    if (last === "person") next.push("continue");
    if (last === "continue") next.push("stop");
    if (last === "peer reopen") next.push("discard all");
    if (last === "peer reopen" || last === "discard" || last === "discard all") next.push("aged sweep", "sweep admission");
    if (!next.length || last && ["child", "late peer", "discard", "reorder", "peer reopen", "continue"].includes(last)) {
      yield { order: prefix.map(s => s.replace("operator", "op").replace("deliver", "run").replace("peer reopen", "reopen")
        .replace("aged sweep", "age").replace("sweep admission", "admit").replace("discard all", "empty")).join("/"), steps: prefix };
    }
    for (const step of next) yield* crossings([...prefix, step]);
  }

  it.each([...crossings()])("replay crossing $order", async ({ steps }) => {
    const f = steps[0] === "operator" ? await operatorTurn() : steps[0] === "repair" ? await repaired() : await fixture();
    const { companyId, issueId } = f, path = `/api/issues/${issueId}`, api = board(f), grants = authority(f);
    const ids = [f.commentId], discarded: string[] = [];
    let blocked = false, childId: string | undefined;
    const queued = async (source: "recovery" | "person" = "recovery") => {
      await waitForReal(async () => expect(await ownTurns(f)).toMatchObject([{ status: "queued" }]));
      await grants.queued(source);
    };
    closeProcessRunAdmission();
    try {
      for (const step of steps) {
        if (step === "pending") {
          await f.peer();
          await f.approve();
          await continueHeldExecutions(h.db);
          expect((await f.readAction()).evidence.continuationDelivery).toBe("pending");
        } else if (step === "deliver") {
          await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
          await queued();
        } else if (step === "opening" || step === "board opening" || step === "late peer") {
          if (step === "board opening") {
            const note = await board(f, "run", await reviewRun(f)).post(`${path}/comments`).send({ body: "Assessment B" }).expect(201);
            ids.push(note.body.id);
          } else {
            ids.push(randomUUID());
            await f.peer(ids[1]);
          }
          if (step !== "late peer") await queued();
        } else if (step === "child") {
          childId = await h.insertIssue({ companyId, parentId: issueId, identifier: "RPL-7", title: "Last report",
            status: "todo", responsibleUserId: f.userId });
          await api.patch(`/api/issues/${childId}`).send({ status: "done", comment: "Ready." }).expect(200);
          await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.completedChildIssueId === childId)).toBe(true));
        } else if (step === "discard" || step === "discard opening" || step === "discard rider" || step === "reorder") {
          const { body } = await api.get(`${path}/queued-comments`).expect(200);
          const { queueId, revision } = body;
          expect(body.state).toBe("queued");
          const partial = step === "discard opening" || step === "discard rider";
          expect(body.entries.map((entry: { comment: { id: string } }) => entry.comment.id)).toEqual(partial ? [...ids].reverse() : ids);
          if (step !== "reorder") {
            const id = step === "discard opening" ? ids[1]! : f.commentId;
            await api.delete(`${path}/queued-comments/${id}`).send({ queueId, revision }).expect(200);
            discarded.push(id);
          } else {
            const orderedCommentIds = [...ids].reverse();
            const response = await api.put(`${path}/queued-comments/order`).send({ queueId, revision, orderedCommentIds }).expect(200);
            expect(response.body.entries.map((entry: { comment: { id: string } }) => entry.comment.id)).toEqual(orderedCommentIds);
          }
        } else if (step === "block") {
          await api.patch(path).send({ status: "blocked", unblockDescriptor: hold }).expect(200);
          blocked = true;
          grants.block();
        } else if (step === "peer reopen") {
          const note = await board(f, "peer", await reviewRun(f)).post(`${path}/comments`).send({ body: "Update.", resume: true }).expect(201);
          ids.push(note.body.id);
          await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.commentId === note.body.id)).toBe(true));
          await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
          if (!steps.includes("deliver")) expect((await f.readAction()).evidence.continuationDelivery).toBe("invalidated");
          blocked = false;
        } else if (step === "discard all") {
          // Removing the last passive message is not permission to work.
          if (steps.includes("deliver")) {
            await drain(f);
            closeProcessRunAdmission();
          }
          for (const _ of ids) {
            const { body } = await api.get(`${path}/queued-comments`).expect(200);
            expect(body.state).toBe("deferred");
            const id = body.entries[0].comment.id;
            await api.delete(`${path}/queued-comments/${id}`).send({ queueId: body.queueId, revision: body.revision }).expect(200);
            discarded.push(id);
          }
          expect(new Set(discarded)).toEqual(new Set(ids));
        } else if (step === "aged sweep" || step === "sweep admission") {
          if (steps.includes("deliver")) {
            await drain(f);
            closeProcessRunAdmission();
            const past = new Date(Date.now() - 600_000);
            await h.db.update(heartbeatRuns).set({ createdAt: past, finishedAt: past, updatedAt: past }).where(and(
              eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, f.agentId), ne(heartbeatRuns.id, f.runId),
              eq(heartbeatRuns.status, "cancelled")));
          }
          await h.db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - 600_000) })
            .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
          if (step === "sweep admission") {
            // A sweep can have selected the task before the newer decision.
            await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
              requestedByActorType: "system", payload: { issueId, mutation: "assigned_work_invariant" },
              contextSnapshot: { issueId, taskId: issueId, source: "issue.assigned_work_invariant", wakeReason: "issue_continuation_needed" } });
          } else await f.heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
        } else if (step === "person") {
          const dep = await h.insertIssue({ companyId, identifier: "RPL-8", title: "Check", status: "todo" });
          await h.db.insert(issueRelations).values({ companyId, issueId: dep, relatedIssueId: issueId, type: "blocks" });
          const note = await api.post(`${path}/comments`).send({ body: "Send only if approved." }).expect(201);
          ids.push(note.body.id);
          await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.commentId === note.body.id)).toBe(true));
          await h.db.update(issues).set({ status: "done" }).where(eq(issues.id, dep));
        } else if (step === "continue") {
          await api.patch(path).send({ status: "todo" }).expect(200);
          blocked = false;
          await queued("person");
        } else if (step === "stop") {
          const [turn] = await ownTurns(f);
          await stopTurn(f, turn!.id);
          expect((await f.runs()).find(r => r.id === turn!.id)?.resultJson?.personStop).toMatchObject({ returned: [ids[1]] });
          grants.block();
        }
      }
      await drain(f);
      await conserved(f, grants, ids, childId, discarded);
      if (blocked) expect((await api.get(path).expect(200)).body).toMatchObject({ status: "blocked", unblockDescriptor: hold });
      if (blocked || steps.includes("peer reopen") || steps.includes("stop") || steps.includes("discard")) {
        expect(await ownTurns(f)).toHaveLength(0);
        if (steps.includes("stop")) return;
        const directions = async () => ((await api.get(`${path}/comments`).expect(200)).body as (typeof issueComments.$inferSelect)[])
          .filter(row => row.authorType === "system" && /Send a new message/.test(row.body));
        if (!blocked) {
          const notices = await directions();
          expect.soft(notices, "tell the board why work is waiting").toHaveLength(1);
          if (steps.includes("discard all")) expect.soft(notices[0]?.body ?? "").not.toContain("waiting from");
        }
        closeProcessRunAdmission();
        if (!blocked) await api.patch(path).send({ status: "blocked", unblockDescriptor: hold }).expect(200);
        await api.patch(path).send({ status: "todo" }).expect(200);
        await queued("person");
        await drain(f);
        await conserved(f, grants, ids, childId, discarded);
        expect(await ownTurns(f)).toMatchObject([{ status: "succeeded" }]);
        expect(await directions(), "remove old instructions on release").toHaveLength(0);
        const live = ids.filter(id => !discarded.includes(id));
        expect(await deliveredQueuedCommentIds(h.db, { ...f, commentIds: ids })).toEqual(new Set(live));
        if (childId) expect((await ownTurns(f))[0]!.contextSnapshot?.completedChildIssueId).toBe(childId);
      }
    } finally { resetProcessRunAdmissionForTests(); }
  });

  it.each(["peer", "child", "both"])('replay conservation: current To do recovery, then %s, then Send', async input => {
    const f = await operatorTurn();
    const { companyId, issueId } = f, api = board(f), path = `/api/issues/${issueId}`;
    const ids = [f.commentId], grants = authority(f);
    let childId: string | undefined;
    closeProcessRunAdmission();
    try {
      await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
      expect(await ownTurns(f)).toMatchObject([{ status: "queued", retryOfRunId: f.runId }]);
      await grants.queued("recovery");
      if (input !== "child") {
        const later = randomUUID();
        await f.peer(later);
        ids.push(later);
      }
      if (input !== "peer") {
        childId = await h.insertIssue({ companyId, parentId: issueId, identifier: "RPL-7", title: "Last report",
          status: "todo", responsibleUserId: f.userId });
        await api.patch(`/api/issues/${childId}`).send({ status: "done", comment: "Review complete." }).expect(200);
        await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.completedChildIssueId === childId)).toBe(true));
      }
      await drain(f);
      expect(await ownTurns(f)).toMatchObject([{ status: "succeeded" }]);
      await conserved(f, grants, ids, childId);
      if (childId) expect.soft((await ownTurns(f))[0]?.contextSnapshot?.completedChildIssueId).toBe(childId);
      closeProcessRunAdmission();
      const followup = await api.post(`${path}/comments`).send({ body: "Now send the revision." }).expect(201);
      await waitForReal(async () => expect((await ownTurns(f)).some(r => r.status === "queued")).toBe(true));
      await grants.queued();
      await drain(f);
      await conserved(f, grants, [...ids, followup.body.id], childId);
    } finally { resetProcessRunAdmissionForTests(); }
  });

  it.each(["peer", "run-bound board"])('replay conservation: pending delivery opened by %s, then re-block', async author => {
    const f = await fixture();
    await f.intent();
    await f.approve();
    await continueHeldExecutions(h.db);
    expect((await f.readAction()).evidence.continuationDelivery).toBe("pending");
    const path = `/api/issues/${f.issueId}`, api = board(f);
    closeProcessRunAdmission();
    try {
      let id: string = f.commentId;
      const agent = author === "peer";
      if (agent) await f.peer();
      else {
        const runId = await reviewRun(f);
        const note = await board(f, "run", runId).post(`${path}/comments`).send({ body: "Include this assessment." }).expect(201);
        expect(note.body).toMatchObject({ authorType: "user", createdByRunId: runId });
        id = note.body.id;
      }
      await waitForReal(async () => expect(await ownTurns(f)).toMatchObject([{ status: "queued" }]));
      const wakeId = (await ownTurns(f))[0]!.wakeupRequestId;
      expect((await f.wakes()).find(w => w.id === wakeId)).toMatchObject({ requestedByActorId: agent ? f.sender : f.userId,
        payload: { commentId: id } });
      await api.patch(path).send({ status: "blocked", unblockDescriptor: hold }).expect(200);
      await drain(f);
      expect(await ownTurns(f)).toHaveLength(0);
      const grants = authority(f);
      await conserved(f, grants, [id]);
      expect.soft((await f.wakes()).find(w => w.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      closeProcessRunAdmission();
      await api.patch(path).send({ status: "todo" }).expect(200);
      await waitForReal(async () => expect(await ownTurns(f)).toMatchObject([{ status: "queued" }]));
      await grants.queued();
      await drain(f);
      await conserved(f, grants, [id]);
      expect((await f.wakes()).find(w => w.id === wakeId)).toMatchObject({ requestedByActorId: agent ? f.sender : f.userId,
        runId: (await ownTurns(f))[0]!.id });
    } finally { resetProcessRunAdmissionForTests(); }
  });

  it('replay conservation: operator grant then newer block then peer reopen cannot borrow the grant', async () => {
    const f = await operatorTurn();
    const api = board(f), path = `/api/issues/${f.issueId}`;
    closeProcessRunAdmission();
    try {
      await api.patch(path).send({ status: "blocked", unblockDescriptor: hold }).expect(200);
      const note = await board(f, "peer", await reviewRun(f)).post(`${path}/comments`)
        .send({ body: "This is the revised report.", resume: true }).expect(201);
      await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.commentId === note.body.id)).toBe(true));
      await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
      await drain(f);
      expect.soft((await ownTurns(f)).map(r => r.status)).toEqual([]);
      expect.soft((await f.readAction()).evidence.continuationDelivery).toBe("invalidated");
      await conserved(f, authority(f), [f.commentId, note.body.id]);
    } finally { resetProcessRunAdmissionForTests(); }
  });

  it('replay conservation: stop after a later Continue returns the note only to its author', async () => {
    const f = await repaired();
    const api = board(f), path = `/api/issues/${f.issueId}`;
    closeProcessRunAdmission();
    try {
      await api.patch(path).send({ status: "blocked", unblockDescriptor: hold }).expect(200);
      const dependency = await h.insertIssue({ companyId: f.companyId, identifier: "RPL-8", title: "Review", status: "todo" });
      await h.db.insert(issueRelations).values({ companyId: f.companyId, issueId: dependency, relatedIssueId: f.issueId, type: "blocks" });
      const note = await api.post(`${path}/comments`).send({ body: "An instruction I will withdraw." }).expect(201);
      await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.commentId === note.body.id)).toBe(true));
      await h.db.update(issues).set({ status: "done" }).where(eq(issues.id, dependency));
      await api.patch(path).send({ status: "todo" }).expect(200);
      await waitForReal(async () => expect(await ownTurns(f)).toMatchObject([{ status: "queued" }]));
      const [turn] = await ownTurns(f);
      expect(turn!.contextSnapshot?.wakeCommentIds).toContain(note.body.id);
      await stopTurn(f, turn!.id);
      await drain(f);
      expect((await f.runs()).find(r => r.id === turn!.id)?.resultJson?.personStop).toMatchObject({ returned: [note.body.id] });
      const grants = authority(f);
      await conserved(f, grants, [f.commentId, note.body.id]);
      closeProcessRunAdmission();
      await api.patch(path).send({ status: "blocked", unblockDescriptor: hold }).expect(200);
      await api.patch(path).send({ status: "todo" }).expect(200);
      await waitForReal(async () => expect(await ownTurns(f)).toMatchObject([{ status: "queued" }]));
      await grants.queued();
      await drain(f);
      expect((await ownTurns(f))[0]?.contextSnapshot?.wakeCommentIds).toEqual([f.commentId]);
      await conserved(f, grants, [f.commentId, note.body.id]);
    } finally { resetProcessRunAdmissionForTests(); }
  });

  it.each(["before repair", "pending delivery"])("a child report is input, not authority: %s", async stage => {
    const repair = stage === "before repair";
    const f = repair ? await fixture("native_session_interrupted", 0, "exhausted") : await fixture();
    const { companyId, issueId, agentId } = f;
    await f.peer();
    await f.approve();
    await continueHeldExecutions(h.db);
    const api = board(f), path = `/api/issues/${issueId}`;
    const turns = async () => (await f.runs()).filter(r => r.contextSnapshot?.issueId === issueId);
    let childId: string;
    if (repair) {
      expect((await f.readAction()).status).toBe("active");
      childId = await h.insertIssue({ companyId, parentId: issueId, identifier: "RPL-7", title: "Last report",
        status: "todo", responsibleUserId: f.userId });
      await api.patch(`/api/issues/${childId}`).send({ status: "done", comment: "The report is ready." }).expect(200);
      await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.completedChildIssueId === childId)).toBe(true));
      await api.post(`${path}/recovery-actions/resolve`).send({ actionId: f.actionId, outcome: "restored",
        sourceIssueStatus: "in_progress", executionReconciliation: { runId: f.runId, providerStopped: true,
          actionOutcome: "not_performed", outcomeEvidence: "No external writes were submitted.",
          workspaceRepairEvidence: "Copied the retained files and checked the staged changes." } }).expect(200);
      await f.sweep(true);
    } else {
      expect((await f.readAction()).evidence.continuationDelivery).toBe("pending");
      childId = (await completeNativeChild(f)).childId;
      await f.heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    }
    expect(await turns()).toHaveLength(0);
    const receipt = (await f.wakes()).find(w => w.payload?.completedChildIssueId === childId && w.status === "deferred_issue_execution");
    expect(receipt).toMatchObject({ agentId, runId: null, payload: { preDispatchInputOnly: true,
      executionWait: { reason: "execution_recovery", recoveryActionId: f.actionId } } });
    if (repair) await api.post(`${path}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
    else await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
    await waitForReal(async () => expect(await turns()).toMatchObject([{ status: "succeeded" }]), { timeout: 10_000 });
    await f.sweep();
    expect(await turns()).toMatchObject([{ contextSnapshot: { completedChildIssueId: childId } }]);
    expect((await f.wakes()).find(w => w.id === receipt!.id)?.runId).toBe((await turns())[0]!.id);
  });

  it.each([false, true])("a board block after the continuation decision survives release, drain first: %s", async drainFirst => {
    const f = await fixture();
    await f.peer();
    await f.approve();
    await continueHeldExecutions(h.db);
    expect((await f.readAction()).evidence.continuationDelivery).toBe("pending");
    const unblockDescriptor = { owner: "board", action: "Wait for board sign-off" };
    await board(f).patch(`/api/issues/${f.issueId}`).send({ status: "blocked", unblockDescriptor }).expect(200);
    await checkFenced(f, drainFirst, unblockDescriptor);
    expect((await f.readAction()).evidence.continuationDelivery).toBe("invalidated");
    await resume(f, "continue");
  });

  it.each(["queued", "before dispatch"])("a board block on the admitted turn (%s) keeps its peer input for a later continue", async stage => {
    const f = await fixture();
    await f.peer();
    const [peer] = await f.wakes();
    await f.approve();
    const unblockDescriptor = { owner: "board", action: "Wait for sign-off" };
    const block = () => board(f).patch(`/api/issues/${f.issueId}`).send({ status: "blocked", unblockDescriptor }).expect(200);
    closeProcessRunAdmission();
    try {
      await continueHeldExecutions(h.db);
      await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
      expect(await f.runs()).toMatchObject([{ status: "queued" }]);
      if (stage === "queued") await block();
      const worker = heartbeatService(h.db, { beforeResolvedInteractionContinuationDispatchCheck: async () => {
        if (stage === "before dispatch") await block();
      } });
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await worker.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    await f.sweep(true);
    await f.sweep();
    expect(await f.runs()).toMatchObject([{ status: "cancelled" }]);
    expect((await h.db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor });
    expect((await f.wakes()).find(w => w.id === peer!.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      requestedByActorId: f.sender, payload: { commentId: f.commentId } });
    await resume(f, "continue");
  });

  it.each(["provider handoff", "first turn reservation"])("a stale check after %s never hands input back", async stage => {
    const f = await fixture();
    await f.peer();
    const [peer] = await f.wakes();
    await f.approve();
    closeProcessRunAdmission();
    try {
      await continueHeldExecutions(h.db);
      await deliverReconciledExecutions(h.db, f.heartbeat.wakeup);
      const [turn] = await f.runs();
      expect(turn).toMatchObject({ status: "queued", contextSnapshot: { recoveryActionId: f.actionId } });
      // An old staleness check arrives after the successful handoff. Exercise
      // the same cancellation writer with each durable point of no return.
      await h.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), ...(stage === "provider handoff"
        ? { usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } } }
        : { resultJson: { firstTurnDispatchCommitted: true } }) }).where(eq(heartbeatRuns.id, turn!.id));
      await board(f).patch(`/api/issues/${f.issueId}`).send({ status: "blocked",
        unblockDescriptor: { owner: "board", action: "Wait for sign-off" } }).expect(200);
      expect(await createPostgresRunDispatchAdapter(h.db).cancelStaleQueuedRun({ companyId: f.companyId,
        runId: turn!.id, expectedStatus: "running", now: new Date() })).toMatchObject({ outcome: "cancelled" });
      await f.sweep(true);
      expect((await f.wakes()).find(w => w.id === peer!.id)).toMatchObject({ status: "coalesced", runId: turn!.id });
      expect(await f.runs()).toMatchObject([{ id: turn!.id, status: "cancelled" }]);
    } finally { resetProcessRunAdmissionForTests(); }
  });

  it.each([["complete", false], ["exhausted", false], ["exhausted", true]] as const)(
    "the retained-file writer leaves the return owner empty: %s, peer and drain first: %s", async (state, peerFirst) => {
    const f = await fixture("native_session_interrupted", 0, state);
    expect((await f.readAction()).returnOwnerAgentId).toBeNull();
    if (peerFirst) await f.peer();
    await f.intent();
    if (!peerFirst) await f.peer();
    await f.approve();
    await f.sweep();
    await f.sweep(true);
    if (state === "complete") {
      expect(await f.runs()).toMatchObject([{ status: "succeeded", agentId: f.agentId, retryOfRunId: f.runId,
        contextSnapshot: { wakeCommentIds: [f.commentId] } }]);
      expect(await f.cards()).toHaveLength(0);
    } else {
      expect(await f.runs()).toHaveLength(0);
      expect(await f.cards()).toMatchObject([{ subject: { id: f.actionId, status: "active" } }]);
      const api = board(f);
      const { body } = await api.get(`/api/issues/${f.issueId}`).expect(200);
      expect(body).toMatchObject({ status: "in_progress", activeRecoveryAction: { id: f.actionId, evidence: { replayDisposition: { outcome: "blocked" } } },
        executionBlocker: { recoveryActionId: f.actionId, runId: f.runId, canRecordWorkspaceRepair: true } });
      await api.post(`/api/issues/${f.issueId}/recovery-actions/resolve`).send({ actionId: f.actionId, outcome: "restored",
        sourceIssueStatus: body.status, executionReconciliation: { runId: f.runId, providerStopped: true,
          actionOutcome: "not_performed", outcomeEvidence: "No external writes were submitted.",
          workspaceRepairEvidence: "Copied the retained files and checked the staged changes." } }).expect(200);
      expect(await f.readAction()).toMatchObject({ status: "resolved", evidence: { continuationDelivery: "not_requested" } });
      expect(await f.runs()).toHaveLength(0);
      await checkFenced(f, peerFirst);
      await resume(f, peerFirst ? "retry" : "message");
    }
    expect((await f.readAction()).returnOwnerAgentId).toBe(f.agentId);
  });

  it.each([["AI", true], ["directory", true], ["two workspace", true], ["AI", false], ["directory", false], ["two workspace", false]] as const)(
    "a late peer after %s waits (typed pre-provider proof: %s)", async (shape, typed) => {
    const f = await fixture("native_restart_recovery_blocked");
    const [errorCode, kind] = shape === "AI" ? ["ai_connection_busy", "ai_connection_wait"] : shape === "directory"
      ? ["agent_directory_busy", "agent_directory_wait"] : ["workspace_busy", "workspace_wait"];
    for (let i = 0; i < (shape === "two workspace" ? 2 : 1); i++) {
      const at = new Date(Date.now() - (150 - i) * 60_000);
      await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runtimeMode: "legacy",
        invocationSource: "automation", status: "cancelled", errorCode, createdAt: at, startedAt: at, finishedAt: new Date(at.getTime() + 500),
        usageJson: { ledgerScope: { issueId: f.issueId } }, contextSnapshot: { issueId: f.issueId, wakeReason: "issue_commented" },
        resultJson: { ...(typed ? { executionRecovery: { kind, providerWorkStarted: false } } : {}), cancellation: { source: "control_plane", expected: true,
          initiator: { type: "system" }, reason: "Waiting for the shared resource", recordedAt: at.toISOString() } } });
    }
    await f.peer();
    await f.approve();
    await f.sweep();
    await f.sweep(true);
    const started = (await f.runs()).filter(r => r.status !== "cancelled");
    if (typed) {
      expect(started).toMatchObject([{ status: "succeeded", retryOfRunId: f.runId, contextSnapshot: { wakeCommentIds: [f.commentId] } }]);
      expect(await f.cards()).toHaveLength(0);
    } else {
      expect(started).toHaveLength(0);
      expect(await f.cards()).toMatchObject([{ subject: { id: f.actionId, status: "active" } }]);
    }
  });

  it("a newer queued wake supersedes a remote retry despite the retained lock; later work still runs once", async () => {
    const f = await fixture("superseded");
    await f.intent();
    await f.peer();
    await f.approve();
    // This owner recorded its approval recheck. Exercise that deadline, without a real-time sleep.
    const check = (await f.readAction()).evidence.freshContinuationCheck as { nextCheckAt: number };
    await continueHeldExecutions(h.db, new Date(check.nextCheckAt + 1));
    await f.sweep();
    await f.sweep();
    const started = (await f.runs()).filter(r => r.startedAt);
    expect(started.map(r => r.status)).toEqual(["succeeded"]);
    expect(started[0]).toMatchObject({ retryOfRunId: f.runId, contextSnapshot: { wakeCommentIds: [f.commentId] } });
  });

  it.each(["workspace_busy", "busy with usage", "old busy", "busy diagnostic", "busy at admission", "busy without proof", "busy missing legacy proof", "cancelled", "unverified", "later Stop", "exhausted"])("late work after %s", async shape => {
    const age = shape === "old busy" ? 25 : 0;
    const f = await fixture("native_restart_recovery_blocked", age);
    const { companyId, agentId, issueId, runId } = f;
    const at = (minutes: number) => new Date(Date.now() - (age * 60 + minutes) * 60_000);
    if (shape === "exhausted") {
      const action = await f.readAction();
      const recovery = createSystemRecovery(runId);
      await h.db.update(issueRecoveryActions).set({ evidence: { ...action.evidence,
        retainedSourceFallbackCheck: { generationId: recovery.generationId, reason: "workspace_authority_changed", nextCheckAt: null },
        systemRecovery: { ...recovery, state: "exhausted", phase: "preserve_files", attempts: 3,
          failure: { code: "source_binding_invalid", retryClass: "service_required", evidenceFingerprint: "workspace_authority_changed" } } } })
        .where(eq(issueRecoveryActions.id, f.actionId));
    } else {
      const busy = shape.includes("busy");
      await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, runtimeMode: "legacy", invocationSource: "automation",
        status: "cancelled", errorCode: busy ? "workspace_busy" : "cancelled", createdAt: at(155), startedAt: at(154), finishedAt: at(153),
        usageJson: shape === "workspace_busy" || shape === "busy missing legacy proof" ? null : { ledgerScope: { issueId } },
        resultJson: shape === "unverified" ? null : {
          ...(["workspace_busy", "busy with usage"].includes(shape) ? { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false } } : {}),
          ...(shape === "later Stop" ? { cancelledByActorType: "user", cancelledByUserId: f.userId } : {}),
          cancellation: { source: busy ? "control_plane" : "unknown", expected: busy, initiator: { type: "system" },
            reason: busy ? "Workspace busy" : "Native session cancelled", recordedAt: at(153).toISOString() },
        }, contextSnapshot: { issueId, wakeReason: shape === "busy diagnostic" ? "issue_children_completed" : "issue_blockers_resolved" } });
    }
    if (shape.includes("busy") || shape === "exhausted") for (const [i, wakeReason] of [shape === "exhausted" ? "issue_assigned" : "workspace_busy_retry",
      "transient_failure_retry", "transient_failure_retry"].entries()) {
      await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "automation", status: "cancelled",
        errorCode: "execution_reconciliation_required", createdAt: at(140 - i), finishedAt: at(140 - i), contextSnapshot: { issueId, wakeReason } });
    }
    if (shape === "busy at admission") await f.approve();
    if (shape === "workspace_busy" || shape === "busy with usage" || shape === "old busy" || shape === "busy at admission") await f.intent();
    if (["cancelled", "unverified", "later Stop", "busy diagnostic", "busy without proof", "busy missing legacy proof"].includes(shape)) await f.heartbeat.wakeup(agentId, { source: "automation",
      triggerDetail: "system", reason: "issue_continuation_needed", requestedByActorType: "system", payload: { issueId }, contextSnapshot: { issueId } });
    else await f.peer();
    if (shape !== "busy at admission") await f.approve();
    await f.sweep();
    await f.sweep();
    const started = (await f.runs()).filter(r => r.status !== "cancelled");
    if (shape === "workspace_busy" || shape === "busy with usage") {
      expect(started.map(r => r.status)).toEqual(["succeeded"]);
      expect(started[0]).toMatchObject({ retryOfRunId: runId, contextSnapshot: { wakeCommentIds: [f.commentId] } });
    } else {
      expect(started).toHaveLength(0);
      if (shape === "later Stop") expect(await f.cards()).toHaveLength(0);
      else expect(await f.cards()).toMatchObject([{ subject: { id: f.actionId, status: "active", metadata: { ownerType: "board" } },
        decisionVerbs: [{ id: "open_recovery" }] }]);
      expect((await f.readAction()).evidence.automaticRecovery).toMatchObject({ runId, replay: "blocked" });
    }
  });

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

  it.each(["approval", "stop", "later work", "provider started", "conflicting return owner", "new owner", "board", "closed", "dependency", "cleanup", "other hold", "wrong source", "new epoch", "no proof"])("does not bypass %s", async guard => {
    const f = await fixture(guard === "stop" ? "operator_cancelled" : undefined, 0, guard === "conflicting return owner" ? "complete" : undefined);
    await f.peer();
    if (guard === "later work") await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: f.issueId } });
    if (guard === "provider started") await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      status: "cancelled", runtimeMode: "legacy", errorCode: "ai_connection_busy", startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId: f.issueId }, resultJson: { executionRecovery: { kind: "ai_connection_wait", providerWorkStarted: true } } });
    if (guard === "conflicting return owner") await h.db.update(issueRecoveryActions).set({ returnOwnerAgentId: f.sender })
      .where(eq(issueRecoveryActions.id, f.actionId));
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
    if (guard === "provider started" || guard === "conflicting return owner") expect(await f.cards()).toHaveLength(0);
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
    if (code === "cancelled") await f.peer();
    if (code !== "configuration_incomplete") await f.intent();
    await f.approve();
    if (code !== "cancelled") await f.peer();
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
    const api = board(f);
    const { body } = await api.get(`/api/issues/${f.issueId}`).expect(200);
    expect(body).toMatchObject({ status: "in_progress", activeRecoveryAction: { id: f.actionId, evidence: { replayDisposition: { outcome: "blocked" } } },
      executionBlocker: { recoveryActionId: f.actionId, runId: f.runId, agentId: f.agentId } });
    await api.post(`/api/issues/${f.issueId}/recovery-actions/resolve`).send({ actionId: f.actionId,
      outcome: "restored", sourceIssueStatus: "todo", executionReconciliation: { runId: f.runId, providerStopped: true,
        actionOutcome: "not_performed", outcomeEvidence: "The original provider stopped before submitting the action." } }).expect(200);
    await f.sweep(code === "cancelled");
    await f.sweep();
    expect(await f.cards()).toHaveLength(0);
    expect(await getExecutionBlocker(h.db, f.companyId, f.issueId)).toBeNull();
    expect.soft((await f.readAction()).evidence.replayDisposition).toMatchObject({ automaticRecovery: prior.evidence.automaticRecovery });
    expect(await f.runs()).toMatchObject([{ status: "succeeded", retryOfRunId: f.runId, contextSnapshot: { wakeCommentIds: [f.commentId] } }]);
  });
  async function completeNativeChild(f: { companyId: string; issueId: string; agentId: string; userId: string }) {
    const { db } = h;
    const childId = randomUUID(), contractId = randomUUID(), runId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
    await h.insertIssue({ companyId: f.companyId, id: childId, identifier: "RPL-8", title: "Native child", status: "in_progress",
      parentId: f.issueId, assigneeAgentId: f.agentId, responsibleUserId: f.userId });
    await db.insert(completionContracts).values({ id: contractId, companyId: f.companyId, issueId: childId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "replay-test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "1", objective: "Finish", criteria: [] }, canonicalSha256: `contract-${contractId}`,
      createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running",
      runtimeMode: "native", nativeIssueId: childId, completionContractId: contractId,
      completionContractSha256: `contract-${contractId}`, contextSnapshot: { issueId: childId } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId: f.companyId, issueId: childId, runId,
      completionContractId: contractId, serverFingerprint: `fp-${resultId}`, schemaStatus: "accepted", resultJson: {},
      canonicalSha256: `sha-${resultId}` });
    await db.insert(workAssessments).values({ id: assessmentId, companyId: f.companyId, issueId: childId, runId, contractId,
      resultId, triggerKind: "native_result", triggerActorCompanyId: f.companyId, priorIssueStatus: "in_progress",
      priorStatusVersion: 0, policyVersion: "replay-test", assessmentJson: {}, inputDigest: `assessment-${assessmentId}` });
    await db.insert(nativeRunFinalizations).values({ runId, companyId: f.companyId, issueId: childId, phase: "arbitrating", resultId });
    const committed = await commitNativeStatusDecision({ db, companyId: f.companyId, issueId: childId, runId, assessmentId,
      priorStatus: "in_progress", priorStatusVersion: 0, priorDecisionId: null,
      decision: { policyVersion: NATIVE_STATUS_ARBITER_POLICY_VERSION, statusAction: "done", toStatus: "done",
        reasonCode: "completion_contract_satisfied", unblockDescriptor: null, effects: [{ kind: "release_checkout" }] } });
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    return { ...committed, childId, childRunId: runId };
  }

  it.each(["control", "repaired"] as const)("a native child's completion after an evidence-only repair: %s", async kind => {
    if (kind === "control") {
      const db = h.db;
      const { companyId, workerId: agentId } = await h.seedCompany("CTL");
      const userId = randomUUID();
      await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
      await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
      await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
        args: ["-e", "console.log('continued')"], cwd: process.cwd() }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, agentId));
      const issueId = await h.insertIssue({ companyId, identifier: "CTL-1", title: "Ordinary runnable parent", status: "in_progress",
        assigneeAgentId: agentId, responsibleUserId: userId });
      const completed = await completeNativeChild({ companyId, issueId, agentId, userId });
      expect(completed.issue.status).toBe("done");
      const childId = completed.childId;
      expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
        .find(w => w.reason === "issue_children_completed")).toMatchObject({
          requestedByActorType: "system", requestedByActorId: "native-status-committer", status: "queued", runId: null });
      const heartbeat = heartbeatService(db);
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await heartbeat.drainActiveRunExecutions();
      const parentChildRuns = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
        .filter(r => r.issueId === issueId && r.contextSnapshot?.completedChildIssueId === childId);
      await waitForReal(async () => expect((await parentChildRuns()).map(r => r.status)).toEqual(["succeeded"]), { timeout: 10_000 });
      const turns = await parentChildRuns();
      expect(turns).toHaveLength(1);
      expect(turns[0]).toMatchObject({ issueId, status: "succeeded", contextSnapshot: { completedChildIssueId: childId } });
      return;
    }
    const f = await fixture("native_session_interrupted", 0, "exhausted");
    await f.peer();
    await f.intent();
    await f.approve();
    await f.sweep();
    const completed = await completeNativeChild(f);
    expect(completed.issue.status).toBe("done");
    const childId = completed.childId;
    expect((await f.wakes()).find(w => w.reason === "issue_children_completed")).toMatchObject({
      requestedByActorType: "system", requestedByActorId: "native-status-committer", status: "queued", runId: null });
    await f.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    await f.heartbeat.drainActiveRunExecutions();
    await h.db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - 600_000) })
      .where(eq(agentWakeupRequests.companyId, f.companyId));
    await board(f).post(`/api/issues/${f.issueId}/recovery-actions/resolve`).send({ actionId: f.actionId, outcome: "restored",
      sourceIssueStatus: "in_progress", executionReconciliation: { runId: f.runId, providerStopped: true,
        actionOutcome: "not_performed", outcomeEvidence: "No external writes were submitted.",
        workspaceRepairEvidence: "Copied the retained files and checked the staged changes." } }).expect(200);
    expect((await f.readAction()).evidence.continuationDelivery).toBe("not_requested");
    await f.sweep(true);
    await f.sweep();
    await f.heartbeat.drainActiveRunExecutions();
    const parentRuns = async () => (await f.runs()).filter(r =>
      r.issueId === f.issueId || r.nativeIssueId === f.issueId || r.contextSnapshot?.issueId === f.issueId);
    expect(await parentRuns()).toEqual([]);
    const childWake = (await f.wakes()).find(w => w.status === "deferred_issue_execution" &&
      (w.payload?._paperclipWakeContext as { completedChildIssueId?: string } | undefined)?.completedChildIssueId === childId);
    expect(childWake).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { preDispatchInputOnly: true, replayInputOnlyAt: expect.any(Number) } });
    await board(f).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
    await waitForReal(async () => expect((await parentRuns()).filter(r => r.status !== "cancelled").map(r => r.status))
      .toEqual(["succeeded"]), { timeout: 10_000 });
    await f.sweep();
    await f.heartbeat.drainActiveRunExecutions();
    const turns = (await parentRuns()).filter(r => r.status !== "cancelled");
    expect(turns).toHaveLength(1);
    expect(turns[0]!.contextSnapshot).toMatchObject({ completedChildIssueId: childId });
    expect(turns.filter(r => r.contextSnapshot?.completedChildIssueId === childId)).toHaveLength(1);
    expect(turns.flatMap(r => (r.contextSnapshot?.childIssueIds as string[] | undefined) ?? []).filter(id => id === childId))
      .toHaveLength(1);
    expect((await f.wakes()).find(w => w.id === childWake!.id)).toMatchObject({ runId: turns[0]!.id });
  });

});
