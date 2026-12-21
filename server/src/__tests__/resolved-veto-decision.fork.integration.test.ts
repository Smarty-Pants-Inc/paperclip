import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, environmentLeases,
  executionWorkspaces, heartbeatRuns, issueApprovals, issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations,
  personStopReceipts,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { attentionService } from "../services/attention.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { queuedCommentIdsFromWakePayload } from "../services/issue-queued-comment-queue.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { recordRetainedSourceFallbackDeferral } from "../services/workspace-recovery-fallback.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("board review of terminal refusals after recovery", () => {
  const h = createAttentionServiceHarness();
  async function retainedHold(companyId: string, issueId: string, runId: string) {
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
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, lease!.id));
    expect(await updateSystemRecovery(db, source, saved, { ...saved, state: "exhausted", revision: saved.revision + 1,
      phase: "preserve_files", attempts: 1,
      failure: { code: "source_binding_invalid", retryClass: "service_required", evidenceFingerprint: "changed" },
    })).toBe(true);
    await recordRetainedSourceFallbackDeferral(db, source, "workspace_authority_changed");
  }

  type Shape = "dependency and peer" | "retained files" | "child diagnostic" | "bare cancellation";
  async function fixture(shape: Shape | "no later attempt") {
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
    if (files) await retainedHold(companyId, issueId, runId);
    else await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause, fingerprint: `native-continuation:${runId}`, status: "active", ownerType: "system", returnOwnerAgentId: agentId,
      nextAction: "Preserve the last save", createdAt: ago(3), evidence: { runId, originalFailureCode: "native_restart_recovery_blocked",
        systemRecovery: { ...createSystemRecovery(runId), state: "complete", phase: "reconcile_effects" } } });
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const actionId = action!.id;
    const readAction = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)))[0]!;
    // The save finishes before either input exists. A separate approval prevents immediate continuation.
    if (!files) {
      await settleUnrecoverableExecutions(db, ago(2));
      // Also cover a watchdog written before the backlog worker kept check times.
      if (shape !== "child diagnostic") await db.update(issueRecoveryActions).set({
        evidence: sql`${issueRecoveryActions.evidence} - 'freshContinuationCheck'`,
      }).where(eq(issueRecoveryActions.id, actionId));
    }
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
    async function sweep(drainFirst = false, checkAssignedWork = true) {
      const worker = heartbeatService(db);
      if (checkAssignedWork) await worker.checkAssignedWorkInvariant(scope);
      await settleUnrecoverableExecutions(db);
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
    if (!files && shape !== "no later attempt") await db.insert(heartbeatRuns).values({ id: attemptId, companyId, agentId, issueId, runtimeMode: "legacy",
      invocationSource: "automation", status: "cancelled", errorCode: bare ? "cancelled" : "workspace_busy",
      createdAt: ago(2.6), startedAt: ago(2.55), finishedAt: ago(2.5), usageJson: { ledgerScope: { issueId } },
      contextSnapshot: { issueId, wakeReason: shape === "child diagnostic" ? "issue_children_completed" : "issue_blockers_resolved" } });
    if (!bare && shape !== "no later attempt") for (const [i, wakeReason] of [files ? "issue_assigned" : "workspace_busy_retry", "transient_failure_retry", "transient_failure_retry"].entries()) {
      await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "automation", status: "cancelled",
        errorCode: "execution_reconciliation_required", createdAt: ago(1.5 - i / 10), finishedAt: ago(1.5 - i / 10), contextSnapshot: { issueId, wakeReason } });
    }
    async function submit() {
      if (shape === "dependency and peer") await intent();
      if (shape === "dependency and peer" || files) await peer();
      else await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
        requestedByActorType: "system", payload: { issueId }, contextSnapshot: { issueId } });
    }
    return { ...scope, actionId, agentId, userId, sender, commentId, runId, attemptId, readAction, heartbeat, submit, intent, peer, wakes, runs, approve, sweep, cards };
  }

  function board(f: { companyId: string; userId: string }) {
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
  // A turn awaiting its provider is still an owner, not a delivery. Count
  // the saved receipt and the consuming turn separately, even on a restart.
  async function conserved(f: Awaited<ReturnType<typeof fixture>>, ids: string[], personCommentId?: string) {
    const receipts = await f.wakes();
    const turns = await f.runs();
    const delivered = await deliveredQueuedCommentIds(h.db, { ...f, commentIds: ids });
    const thread = (await board(f).get(`/api/issues/${f.issueId}/comments`).expect(200)).body as (typeof issueComments.$inferSelect)[];
    for (const id of ids) {
      const parked = receipts.filter(w => w.status === "deferred_issue_execution" && !w.runId && queuedCommentIdsFromWakePayload(w.payload).includes(id));
      const owners = turns.filter(t => t.status === "queued" && ((t.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(id)
        || receipts.some(w => w.runId === t.id && w.status === "coalesced" && queuedCommentIdsFromWakePayload(w.payload).includes(id))));
      expect(parked.length + owners.length).toBe(1);
      expect(delivered.has(id)).toBe(false);
      const original = thread.find(c => c.id === id)!;
      expect(original.body).toBeTruthy();
      expect(original.authorAgentId ?? original.authorUserId).toBe(id === personCommentId ? f.userId : f.sender);
      if (owners.length) {
        const [turn] = owners;
        expect(turn!.status).toBe("queued");
        // Retry may bind a receipt before preparing the run. Assert its
        // dispatch envelope, not just the historical thread row.
        const opening = await buildExecutionContinuation({ db: h.db, companyId: f.companyId, agentId: f.agentId,
          issueId: f.issueId, runId: turn!.id, context: turn!.contextSnapshot!, summary: null, exposeLowTrustRaw: false });
        expect(opening.messages.filter(m => m.id === id)).toMatchObject([{ body: original.body,
          authorType: original.authorType, authorId: original.authorAgentId ?? original.authorUserId }]);
      }
      const source = receipts.filter(w => w.payload?.commentId === id && w.status !== "cancelled");
      expect(source).toMatchObject([{ requestedByActorId: original.authorAgentId ?? original.authorUserId,
        runId: owners[0]?.id ?? null, status: parked.length ? "deferred_issue_execution" : id === personCommentId ? "queued" : "coalesced" }]);
    }
  }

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
    expect(await f.runs()).toHaveLength(shape === "retained files" ? 3 : shape === "bare cancellation" ? 1 : 4);
    if (!diagnostic) await conserved(f, [f.commentId]);
    for (const row of saved) expect((await waiting()).find(w => w.id === row.id)).toMatchObject({ status: row.status, runId: null,
      requestedByActorId: row.requestedByActorId, requestedByActorType: row.requestedByActorType, payload: row.payload });
    expect(await f.cards()).toMatchObject([{ subject: { id: f.actionId, status: "active", metadata: { ownerType: "board" } },
      decisionVerbs: [{ id: "open_recovery" }] }]);
    const action = await f.readAction();
    expect(action).toMatchObject({ status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
      evidence: { automaticRecovery: prior.evidence.automaticRecovery, priorDisposition: { outcome: "blocked", automaticRecovery: prior.evidence.automaticRecovery },
        freshContinuationCheck: { nextCheckAt: null } } });
    expect(action.evidence.freshContinuation).toBeUndefined();
    // The retained-file writer recorded 'invalidated' when refusing the save.
    expect(action.evidence.continuationDelivery).toBe(prior.evidence.continuationDelivery);
    expect(action.nextAction).toMatch(diagnostic ? /stopped/i : /message/i);
    if (shape === "dependency and peer") expect(action.nextAction).toMatch(/dependenc/i);
    if (diagnostic) expect(action.nextAction).not.toMatch(/message waiting/i);
    expect((await f.cards())[0]?.subject.title).toBe(action.nextAction);
    const { body } = await board(f).get(`/api/issues/${f.issueId}`).expect(200);
    expect(body).toMatchObject({ activeRecoveryAction: { id: f.actionId }, executionBlocker: { recoveryActionId: f.actionId, runId: f.runId } });
    expect(await h.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.entityId, f.issueId), eq(activityLog.action, "issue.execution_recovery_handed_off"),
      sql`${activityLog.details}->>'reason' = ${shape === "retained files" ? "workspace_authority_changed" : "later_run_cancelled"}`))).toHaveLength(1);
  });

  it.each(cases)("%s: a person's message clears the veto only after the files are safe", async shape => {
    const f = await fixture(shape);
    await h.db.update(agents).set({ adapterType: "paperclip_runner" }).where(eq(agents.id, f.agentId));
    // A confirmed dead local Runner, including a terminal cancellation with
    // neither a Retry offer nor any person's Stop. No new provider is run.
    if (shape !== "retained files") await h.db.update(heartbeatRuns).set({ processPid: 999999999,
      ...(shape === "bare cancellation" ? { status: "cancelled", errorCode: "cancelled" } : {}),
    }).where(eq(heartbeatRuns.id, f.runId));
    await f.submit();
    await f.approve();
    await f.sweep();
    expect(await f.cards()).toHaveLength(1);
    const api = board(f);
    const task = (await api.get(`/api/issues/${f.issueId}`).expect(200)).body;
    closeProcessRunAdmission();
    try {
      const { body } = await api.post(`/api/issues/${f.issueId}/comments`).send({ body: "I verified the changes. Finish the remaining work." }).expect(201);
      await waitForReal(async () => expect((await f.wakes()).some(w => w.requestedByActorId === f.userId)).toBe(true));
      const action = await f.readAction();
      const turns = (await f.runs()).filter(r => r.status === "queued");
      await conserved(f, shape === "retained files" || shape === "dependency and peer" ? [f.commentId, body.id] : [body.id], body.id);
      if (shape === "retained files") {
        expect(task.interruption?.canRetry).toBe(true);
        expect(action.status).toBe("active");
        expect((await f.wakes()).find(w => w.payload?.commentId === body.id)?.payload?.executionWait)
          .toMatchObject({ reason: "workspace_repair_required", recoveryActionId: f.actionId });
        expect(turns).toHaveLength(0);
      } else {
        if (shape === "bare cancellation") {
          expect(task.executionBlocker.canRetry).toBe(false);
        }
        expect(action.evidence.automaticRecovery).toMatchObject({ replay: "explicit_user_continuation" });
        expect(action.status).toBe("resolved");
        expect(turns).toMatchObject([{ contextSnapshot: { wakeCommentId: body.id } }]);
        expect(await f.cards()).toHaveLength(0);
      }
    } finally { resetProcessRunAdmissionForTests(); }
  });

  it.each(["linked", "unlinked", "unverified"])("the board's Retry respects retained-save ancestry: %s", async kind => {
    const f = await fixture("retained files");
    await h.db.update(agents).set({ adapterType: "paperclip_runner" }).where(eq(agents.id, f.agentId));
    // The dispatcher separately proves that a later refused attempt did
    // not run. Only a committed retry edge gives the click a save owner.
    const latest = (await f.runs()).sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())[0]!;
    if (kind !== "unverified") await h.db.update(heartbeatRuns).set({ retryOfRunId: kind === "linked" ? f.runId : null, resultJson: {
      stopReason: "execution_reconciliation_required", timeoutSource: "stale_queued_run_gate",
      executionWait: { issueId: f.issueId, recoveryActionId: f.actionId },
    } }).where(eq(heartbeatRuns.id, latest.id));
    await f.submit();
    await f.approve();
    await f.sweep();
    const previous = await f.readAction();
    expect(previous.status).toBe("active");
    const api = board(f), path = `/api/issues/${f.issueId}`;
    const task = (await api.get(path).expect(200)).body;
    expect(task.interruption.canRetry).toBe(true);
    closeProcessRunAdmission();
    try {
      const clicked = await api.post(`${path}/retry`).send({ observedRunId: task.interruption.observedRunId, idempotencyKey: randomUUID() });
      expect(clicked.body).toMatchObject({ accepted: kind !== "unverified", stale: false });
      const action = await f.readAction();
      const save = readSystemRecovery(action.evidence)!;
      await conserved(f, [f.commentId]);
      if (kind === "linked") {
        expect(save.generationId).not.toBe(readSystemRecovery(previous.evidence)!.generationId);
        expect(save.intentId).toBe(clicked.body.requestId);
        expect(action.evidence.freshContinuationCheck).toBeUndefined();
        expect((await f.runs()).filter(r => r.status === "queued")).toHaveLength(1);
      } else {
        expect(save.generationId).toBe(readSystemRecovery(previous.evidence)!.generationId);
        expect(await f.runs()).toHaveLength(3);
        if (kind === "unverified") expect(clicked.body.refused.reason).toBe("previous_execution_unverified");
        else expect(clicked.body.presentation.retryWait.reason).toBe("workspace_repair_required");
      }
    } finally { resetProcessRunAdmissionForTests(); }
  });

  function stopRun(userId: string, runId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId }; next(); });
    app.use("/api", agentRoutes(h.db));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
  }

  it.each(["preselected Resume", "later drain", "ordinary Resume"])(
    "a paused message needs a new Send if another person adopted it and pressed Stop: %s", async order => {
      const { companyId, workerId: agentId } = await h.seedCompany();
      const a = randomUUID(), b = randomUUID(), now = new Date();
      for (const id of [a, b]) {
        await h.db.insert(authUsers).values({ id, name: "Board", email: `${id}@example.test`, createdAt: now, updatedAt: now });
        await h.db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
      }
      await h.db.update(agents).set({ status: "paused", adapterType: "process", adapterConfig: { command: process.execPath,
        args: ["-e", "console.log('continued')"], cwd: process.cwd() }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, agentId));
      const issueId = await h.insertIssue({ companyId, assigneeAgentId: agentId, responsibleUserId: b,
        identifier: "ATN-1", title: "Finish the task", status: "in_progress" });
      // Pause saves new input for a task with an existing execution history.
      const previous = randomUUID();
      await h.db.insert(heartbeatRuns).values({ id: previous, companyId, agentId, issueId, invocationSource: "assignment",
        status: "succeeded", startedAt: now, finishedAt: now, contextSnapshot: { issueId } });
      const heartbeat = heartbeatService(h.db);
      const send = async (userId: string, body: string): Promise<string> => (await board({ companyId, userId })
        .post(`/api/issues/${issueId}/comments`).send({ body }).expect(201)).body.id;
      const receipt = async () => (await h.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorId, a))))[0]!;
      const runs = () => h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, previous)));
      closeProcessRunAdmission();
      try {
        const first = await send(a, "Please check the figures.");
        await waitForReal(async () => expect(await receipt()).toMatchObject({ status: "deferred_issue_execution",
          payload: { commentId: first, executionWait: { trigger: "pause_lifted" } } }));
        await h.db.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
        // Resume selects before admission takes the issue lock. Keep that snapshot across the intervening Send and Stop.
        const saved = await receipt();
        const drain = () => heartbeat.resumeDeferredExecutionReceipts({ companyId, onError: e => { throw e; } });
        if (order === "ordinary Resume") {
          await drain();
          expect(await runs()).toMatchObject([{ status: "queued", contextSnapshot: { wakeCommentIds: [first] } }]);
          return;
        }
        const withdrawn = await send(b, "Hold on.");
        await waitForReal(async () => expect(await receipt()).toMatchObject({ status: "coalesced" }));
        const [turn] = await runs();
        expect(turn!.contextSnapshot?.wakeCommentIds).toEqual([first, withdrawn]);
        await stopRun(b, turn!.id);
        expect(await receipt()).toMatchObject({ id: saved.id, status: "deferred_issue_execution", runId: null,
          payload: { preDispatchInputOnly: true, preDispatchSourceRunId: turn!.id } });
        if (order === "preselected Resume") {
          const { executionWait: _wait, _paperclipWakeContext: context, ...payload } = saved.payload!;
          await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
            payload, contextSnapshot: context as Record<string, unknown>, requestedByActorType: "user", requestedByActorId: a,
            executionWaitRequestId: saved.id });
          expect(await runs()).toHaveLength(1);
        }
        await drain();
        expect(await runs()).toMatchObject([{ status: "cancelled", resultJson: { personStop: { returned: [withdrawn] } } }]);
        expect(await receipt()).toMatchObject({ id: saved.id, requestedByActorId: a, status: "deferred_issue_execution", runId: null });
        const next = await send(b, "Go ahead now.");
        await waitForReal(async () => expect(await receipt()).toMatchObject({ status: "coalesced" }));
        const fresh = (await runs()).find(r => r.id !== turn!.id)!;
        expect(fresh.contextSnapshot?.wakeCommentIds).toEqual([first, next]);
        resetProcessRunAdmissionForTests();
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
        await drain();
        expect(await deliveredQueuedCommentIds(h.db, { companyId, issueId, agentId, commentIds: [first, withdrawn, next] })).toEqual(new Set([first, next]));
        const openings = (await runs()).flatMap(t => (t.contextSnapshot?.paperclipWake as { comments?: { id: string }[] })?.comments ?? []);
        expect(openings.filter(c => c.id === first)).toHaveLength(1);
      } finally { resetProcessRunAdmissionForTests(); }
    });

  it.each(["message", "Retry", "file evidence then Continue", "person only", "already received", "system cancellation", "two peers", "repeat Stop", "peer joins queued run"])(
    "Stop before the first turn preserves each other author's input once: %s", async route => {
      const files = route === "Retry" || route === "file evidence then Continue";
      const f = await fixture(files ? "retained files" : "child diagnostic");
      const path = `/api/issues/${f.issueId}`, api = board(f);
      if (route !== "file evidence then Continue") await h.db.update(agents).set({ adapterType: "paperclip_runner" }).where(eq(agents.id, f.agentId));
      if (!files) await h.db.update(heartbeatRuns).set({ processPid: 999999999 }).where(eq(heartbeatRuns.id, f.runId));
      if (route === "Retry") {
        const latest = (await f.runs()).sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())[0]!;
        await h.db.update(heartbeatRuns).set({ retryOfRunId: f.runId, resultJson: {
          stopReason: "execution_reconciliation_required", timeoutSource: "stale_queued_run_gate",
          executionWait: { issueId: f.issueId, recoveryActionId: f.actionId },
        } }).where(eq(heartbeatRuns.id, latest.id));
      }
      await f.submit();
      const other = route === "two peers" ? randomUUID() : null;
      if (!files && route !== "person only" && route !== "peer joins queued run") await f.peer();
      if (other) await f.peer(other);
      if (route === "file evidence then Continue") await f.intent();
      await f.approve();
      await f.sweep();
      let peer = (await f.wakes()).find(w => w.payload?.commentId === f.commentId);
      if (route !== "person only" && route !== "peer joins queued run") expect(peer).toMatchObject({ status: "deferred_issue_execution", runId: null });
      closeProcessRunAdmission();
      try {
        let dependency: string | undefined;
        if (route === "file evidence then Continue") {
          await api.post(`${path}/recovery-actions/resolve`).send({ actionId: f.actionId, outcome: "restored",
            sourceIssueStatus: "in_progress", executionReconciliation: { runId: f.runId, providerStopped: true,
              actionOutcome: "not_performed", outcomeEvidence: "No external writes were submitted.",
              workspaceRepairEvidence: "Copied the retained files and checked the staged changes." } }).expect(200);
          expect((await f.readAction()).evidence.continuationDelivery).toBe("not_requested");
          await api.patch(path).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for approval" } }).expect(200);
          dependency = await h.insertIssue({ companyId: f.companyId, identifier: "RPL-8", title: "Check", status: "todo" });
          await h.db.insert(issueRelations).values({ companyId: f.companyId, issueId: dependency, relatedIssueId: f.issueId, type: "blocks" });
        }
        let own: string | undefined;
        if (route === "Retry") {
          const task = (await api.get(path).expect(200)).body;
          await api.post(`${path}/retry`).send({ observedRunId: task.interruption.observedRunId, idempotencyKey: randomUUID() }).expect(202);
        } else {
          own = (await api.post(`${path}/comments`).send({ body: "Only if approved." }).expect(201)).body.id;
          await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.commentId === own)).toBe(true));
        }
        if (dependency) {
          await h.db.update(issues).set({ status: "done" }).where(eq(issues.id, dependency));
          await api.patch(path).send({ status: "todo" }).expect(200);
        }
        const turns = async () => (await f.runs()).filter(r => r.status === "queued");
        await waitForReal(async () => expect(await turns()).toHaveLength(1));
        const [turn] = await turns();
        if (route === "peer joins queued run") {
          await f.peer();
          peer = (await f.wakes()).find(w => w.payload?.commentId === f.commentId);
          expect(peer).toBeDefined();
        }
        const peerId = peer?.id;
        if (peer) expect((await f.wakes()).find(w => w.id === peerId)).toMatchObject({ status: "coalesced", runId: turn!.id });
        if (route === "system cancellation") {
          await f.heartbeat.cancelRun(turn!.id, "Replaced by the controller", { suppressImmediateRecovery: true });
          expect((await f.wakes()).find(w => w.id === peer!.id)).toMatchObject({ runId: turn!.id, status: "coalesced" });
          return;
        }
        if (route === "already received") {
          await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
            status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: f.issueId,
              wakeCommentIds: [f.commentId] }, invocationSource: "assignment" });
          expect(await deliveredQueuedCommentIds(h.db, { ...f, commentIds: [f.commentId] })).toEqual(new Set([f.commentId]));
        }
        const stop = () => stopRun(f.userId, turn!.id);
        await stop();
        if (route === "repeat Stop") await stop();
        await f.sweep(true);
        await f.sweep();
        const stopped = (await f.runs()).find(r => r.id === turn!.id)!;
        expect(stopped.status).toBe("cancelled");
        expect((stopped.resultJson?.personStop as { returned?: string[] })?.returned ?? []).toEqual(own ? [own] : []);
        expect(await turns()).toHaveLength(0);
        if (route === "already received") {
          expect((await f.wakes()).find(w => w.id === peer!.id)).toMatchObject({ runId: turn!.id, status: "coalesced" });
        } else if (peer) {
          expect((await f.wakes()).find(w => w.id === peerId)).toMatchObject({ runId: null, status: "deferred_issue_execution",
            payload: { preDispatchInputOnly: true },
            requestedByActorType: "agent", requestedByActorId: f.sender });
          const held = other ? [f.commentId, other] : [f.commentId];
          await conserved(f, held);
          expect((await api.get(`${path}/queued-comments`).expect(200)).body.state).toBe("deferred");
          // The same assignee's next Send runs through the local process
          // adapter so we can check the completed opening and delivery ledger.
          await h.db.update(agents).set({ adapterType: "process" }).where(eq(agents.id, f.agentId));
          const next = (await api.post(`${path}/comments`).send({ body: "Please continue now." }).expect(201)).body.id;
          await waitForReal(async () => expect(await turns()).toHaveLength(1));
          const [fresh] = await turns();
          expect(fresh!.contextSnapshot?.wakeCommentIds).toEqual([...held, next]);
          await conserved(f, [...held, next], next);
          expect((await f.wakes()).find(w => w.id === peerId)).toMatchObject({ runId: fresh!.id, status: "coalesced" });
          resetProcessRunAdmissionForTests();
          await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
          await f.heartbeat.drainActiveRunExecutions();
          await f.sweep();
          await f.sweep(true);
          const sent = [...held, next];
          expect(await deliveredQueuedCommentIds(h.db, { ...f, commentIds: own ? [...sent, own] : sent })).toEqual(new Set(sent));
          const openings = (await f.runs()).flatMap(t => (t.contextSnapshot?.paperclipWake as { comments?: { id: string }[] })?.comments ?? []);
          for (const id of sent) expect(openings.filter(c => c.id === id)).toHaveLength(1);
          expect((await f.wakes()).some(w => !w.runId && w.status === "deferred_issue_execution"
            && queuedCommentIdsFromWakePayload(w.payload).some(id => sent.includes(id)))).toBe(false);
        }
      } finally { resetProcessRunAdmissionForTests(); }
    });

  // Cross the arrival orders and both sides of the drain. These receipts
  // stay with their own queues; there is no operator turn to adopt them.
  it.each(["peer first", "dependency first"].flatMap(order => [true, false].map(drainFirst => ({ order, drainFirst }))))(
    "$order, drain before disposition: $drainFirst — admission after aging still needs a person", async ({ order, drainFirst }) => {
      const f = await fixture("dependency and peer");
      for (const send of order === "peer first" ? [f.peer, f.intent] : [f.intent, f.peer]) await send();
      await f.approve();
      await f.sweep(drainFirst);
      const ids = [f.commentId, randomUUID()];
      await f.peer(ids[1]);
      const before = (await f.wakes()).filter(w => w.status === "deferred_issue_execution");
      const earlier = new Date(Date.now() - 3_600_000);
      await h.db.update(agentWakeupRequests).set({ createdAt: earlier, requestedAt: earlier, updatedAt: earlier })
        .where(eq(agentWakeupRequests.companyId, f.companyId));
      await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
        requestedByActorType: "system", payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
      await f.sweep(!drainFirst);
      await f.sweep(drainFirst);
      expect((await f.readAction()).evidence.continuationDelivery).toBeUndefined();
      expect(await f.cards()).toHaveLength(1);
      expect(await f.runs()).toHaveLength(4);
      for (const row of before) expect((await f.wakes()).find(w => w.id === row.id)).toMatchObject({ status: row.status, runId: null, payload: row.payload });
      await conserved(f, ids);
    });

  it.each(["child diagnostic", "retained files"] as const)("%s: two completed children stay distinct while the board decides", async shape => {
    const f = await fixture(shape);
    await f.submit();
    await f.approve();
    await f.sweep();
    const api = board(f);
    const reports = new Map<string, string>();
    for (const n of [1, 2]) {
      const summary = `Report from child ${n}: checks passed.`;
      const id = await h.insertIssue({ companyId: f.companyId, parentId: f.issueId, identifier: `RPL-${n + 10}`,
        title: `Child ${n}`, status: "todo", responsibleUserId: f.userId });
      await api.patch(`/api/issues/${id}`).send({ status: "done", comment: summary }).expect(200);
      await waitForReal(async () => expect((await f.wakes()).some(w => w.payload?.completedChildIssueId === id)).toBe(true));
      reports.set(id, summary);
      if (n === 1) await api.patch(`/api/issues/${id}`).send({ parentId: null }).expect(200);
    }
    await f.sweep(true);
    await f.sweep();
    expect((await f.cards()).map(c => c.subject.title)).toEqual([expect.stringContaining("completed child reports")]);
    expect((await f.runs()).some(r => r.status !== "cancelled")).toBe(false);
    for (const [id, summary] of reports) {
      // HTTP completion writes a wait diagnostic, not a delivery receipt.
      expect((await f.wakes()).filter(w => w.payload?.completedChildIssueId === id)).toMatchObject([{
        status: "skipped", runId: null, reason: "execution_reconciliation_required", payload: {
          executionWait: { recoveryActionId: f.actionId }, childIssueSummaries: expect.arrayContaining([expect.objectContaining({ id, summary })]),
        },
      }]);
      const comments = (await api.get(`/api/issues/${id}/comments`).expect(200)).body as { body: string }[];
      expect(comments.filter(c => c.body === summary)).toHaveLength(1);
    }
  });

  it.each(["peer first", "decision before dependency", "dependency before peer"])("provider crash: one updated decision with both saved reasons (%s)", async order => {
    const f = await fixture("no later attempt");
    const crash = "native_provider_process_crashed";
    await h.db.update(heartbeatRuns).set({ errorCode: crash })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    await f.approve();
    const peerFirst = order !== "dependency before peer";
    if (peerFirst) await f.peer(); else await f.intent();
    if (order !== "peer first") {
      await f.sweep();
      const first = await f.readAction();
      expect(first.nextAction).toContain(peerFirst ? "An agent message is waiting." : "A dependency was resolved.");
      expect(first.nextAction).not.toContain(peerFirst ? "A dependency was resolved." : "An agent message is waiting.");
    }
    if (peerFirst) await f.intent(); else await f.peer();
    await f.sweep();
    await f.sweep(true);
    expect(await f.runs()).toHaveLength(0);
    expect((await f.wakes()).filter(w => w.status === "deferred_issue_execution" && !w.runId).map(w => w.reason).sort())
      .toEqual(["issue_blockers_resolved", "issue_commented"]);
    const action = await f.readAction();
    expect(await f.cards()).toMatchObject([{ subject: { id: f.actionId, title: action.nextAction, status: "active" } }]);
    expect(action.nextAction).toContain("The provider process crashed before the task finished. An agent message is waiting. A dependency was resolved.");
    const handoffs = await h.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.entityId, f.issueId), eq(activityLog.action, "issue.execution_recovery_handed_off"),
      sql`${activityLog.details}->>'recoveryActionId' = ${f.actionId}`, sql`${activityLog.details}->>'reason' = ${crash}`));
    expect(handoffs).toHaveLength(1);
  });

  it("does not replace a board instruction when a dependency finishes after the handoff", async () => {
    const f = await fixture("no later attempt");
    await h.db.update(heartbeatRuns).set({ errorCode: "native_provider_process_crashed" })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    await f.approve();
    await f.peer();
    await f.sweep();
    expect((await f.readAction()).nextAction).toContain("An agent message is waiting.");
    await h.db.update(issueRecoveryActions).set({ nextAction: "Check with the owner first." })
      .where(and(eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.id, f.actionId)));
    await f.intent();
    await f.sweep();
    expect(await f.cards()).toMatchObject([{ subject: { id: f.actionId, title: "Check with the owner first." } }]);
    expect(await f.runs()).toHaveLength(0);
  });

  it.each(["provider crash", "no crash", "no receipt", "Stop"])("completed save without a later attempt: %s", async scenario => {
    const f = await fixture("no later attempt");
    const crash = "native_provider_process_crashed";
    // The hold still names reconciliation, not the separate system-owned crash resume.
    // Only the source run's typed error distinguishes the no-crash control.
    const { evidence } = await f.readAction();
    await h.db.update(issueRecoveryActions).set({ evidence: { ...evidence, originalFailureCode: crash,
      continuationDelivery: "invalidated" } }).where(and(eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.id, f.actionId)));
    if (scenario !== "no crash") await h.db.update(heartbeatRuns).set({ errorCode: crash })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    await f.approve();
    if (scenario === "no receipt") {
      // The assigned-work sweep may itself create a skipped reconciliation
      // receipt when its process budget is free. Test the no-receipt boundary
      // before that independent writer, without relying on other tests' pacing.
      for (let pass = 0; pass < 2; pass++) {
        resetBacklogContinuationPacingForTests(h.db);
        await f.sweep(pass === 1, false);
        expect(await f.wakes()).toEqual([]);
        expect((await f.readAction()).status).toBe("resolved");
        expect(await f.cards()).toHaveLength(0);
        expect(await f.runs()).toHaveLength(0);
      }
      // Give the independent worker its own explicit diagnostic, irrespective
      // of process pacing. It can now surface a decision, never start a run.
      await f.submit();
      await f.sweep();
      await f.sweep(true);
      expect(await f.wakes()).toContainEqual(expect.objectContaining({ status: "skipped", reason: "execution_reconciliation_required",
        payload: expect.objectContaining({ executionWait: expect.objectContaining({ recoveryActionId: f.actionId }) }) }));
      expect(await f.cards()).toHaveLength(1);
      expect(await f.runs()).toHaveLength(0);
      return;
    }
    await f.intent();
    if (scenario === "Stop") await h.db.insert(personStopReceipts).values({ runId: f.runId });
    await f.sweep();
    resetBacklogContinuationPacingForTests(h.db);
    await f.sweep(true);
    const action = await f.readAction();
    if (scenario === "no crash") {
      expect(action.outcome).toBe("restored");
      expect(await f.runs()).toMatchObject([{ status: "succeeded", contextSnapshot: { wakeReason: "issue_recovery_action_restored" } }]);
      expect(await f.cards()).toHaveLength(0);
      return;
    }
    expect(await f.runs()).toHaveLength(0);
    if (scenario !== "provider crash") {
      expect(action.status).toBe("resolved");
      expect(await f.cards()).toHaveLength(0);
      return;
    }
    expect((await f.wakes()).filter(w => w.status === "deferred_issue_execution")).toMatchObject([{
      runId: null, reason: "issue_blockers_resolved", payload: { executionWait: { recoveryActionId: f.actionId } },
    }]);
    expect(await f.cards()).toMatchObject([{ subject: { id: f.actionId, status: "active", metadata: { ownerType: "board" } },
      decisionVerbs: [{ id: "open_recovery" }] }]);
    expect(action.nextAction).toMatch(/provider.*crash.*dependency was resolved/i);
    expect(action.nextAction).not.toMatch(/later attempt/i);
    expect(action.evidence).toMatchObject({ continuationDelivery: "invalidated", priorDisposition: { outcome: "blocked",
      automaticRecovery: evidence.automaticRecovery } });
    // The disposition worker already recorded recovery_refused when it resolved the save.
    const handoffs = await h.db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.entityId, f.issueId), eq(activityLog.action, "issue.execution_recovery_handed_off"),
      sql`${activityLog.details}->>'recoveryActionId' = ${f.actionId}`));
    expect(handoffs.map(row => row.details?.reason).sort()).toEqual([crash, "recovery_refused"]);
  });

  it("the backlog cannot preempt the final refusal or poll it while there is no new receipt", async () => {
    const f = await fixture("retained files");
    await f.approve();
    expect(await continueHeldExecutions(h.db)).toEqual({ checked: 0, continued: 0 });
    expect((await f.readAction()).status).toBe("resolved");
    expect(await f.cards()).toHaveLength(0);
    await f.peer();
    await f.sweep(true);
    expect(await f.cards()).toHaveLength(1);
    expect(await f.runs()).toHaveLength(3);
    await conserved(f, [f.commentId]);
  });

  it.each(["intent", "skip"])("%s first: an exhausted save cannot start work before the wait is written", async kind => {
    const f = await fixture("retained files");
    await f.approve();
    if (kind === "intent") await f.intent();
    else await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      requestedByActorType: "system", payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    expect((await f.readAction()).evidence.freshContinuation).toBeUndefined();
    await f.sweep();
    expect(await f.runs()).toHaveLength(3);
    expect(await f.cards()).toHaveLength(1);
  });

  it.each(["different refusal", "older check"])("%s keeps normal system admission", async variant => {
    const f = await fixture("retained files");
    const key = variant === "older check" ? "generationId" : "reason";
    const value = variant === "older check" ? randomUUID() : "not_remote_workspace_source";
    await h.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      array['retainedSourceFallbackCheck', ${key}::text], to_jsonb(${value}::text))` }).where(eq(issueRecoveryActions.id, f.actionId));
    await f.approve();
    await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      requestedByActorType: "system", payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    expect(await f.readAction()).toMatchObject({ evidence: { freshContinuation: { trigger: "continuation_wake", delivery: "recorded" } } });
    expect(await f.cards()).toHaveLength(0);
  });

  it.each(["intent", "skip", "peer"])("the %s receipt notifies the disposition owner", async kind => {
    const f = await fixture(kind === "intent" ? "dependency and peer" : kind === "skip" ? "child diagnostic" : "retained files");
    let notifications = 0;
    const stop = subscribeDeliveryWork(h.db, DELIVERY_QUEUES.executionDisposition, () => { notifications++; });
    try { await (kind === "intent" ? f.intent() : f.submit()); } finally { stop(); }
    expect(notifications).toBe(1);
  });

  async function moveEpoch(f: Awaited<ReturnType<typeof fixture>>) {
    const workspaceId = randomUUID(), snapshotId = randomUUID();
    const [workspace] = await h.db.insert(executionWorkspaces).values({ id: workspaceId, companyId: f.companyId, sourceIssueId: f.issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task files", providerType: "cloud_sandbox", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 2, dirty: false, source: { kind: "empty" }, location: null, snapshotId, writerRunId: null } } }).returning();
    await h.db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, f.issueId));
    const remoteWorkspace = { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId: randomUUID(),
      providerLeaseId: randomUUID(), remoteCwd: "/workspace", epoch: 1, state: "prepared", snapshotId };
    await h.db.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ remoteWorkspace })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    return workspace!;
  }

  it("a final workspace authority refusal surfaces the decision without touching the newer epoch", async () => {
    const f = await fixture("retained files");
    const workspace = await moveEpoch(f);
    await f.submit();
    await f.approve();
    await f.sweep();
    expect(await f.cards()).toHaveLength(1);
    expect(await f.runs()).toHaveLength(3);
    expect(await h.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id))).toEqual([workspace]);
    await conserved(f, [f.commentId]);
  });

  it.each(["approval", "Stop", "earlier Stop", "real successor", "changed owner", "board", "dependency", "cleanup", "foreign source",
    "other hold", "changed epoch", "provider work", "typed wait", "newer live run", "operator resolution"])(
    "does not take over a different wait: %s", async guard => {
      const f = await fixture("child diagnostic");
      await f.submit();
      if (guard === "Stop") await h.db.insert(personStopReceipts).values({ runId: f.attemptId });
      if (guard === "earlier Stop") await h.db.update(heartbeatRuns).set({ resultJson: { personStopHeld: true } }).where(eq(heartbeatRuns.id, f.runId));
      if (guard === "provider work" || guard === "typed wait") await h.db.update(heartbeatRuns).set({
        resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: guard === "provider work" } },
      }).where(eq(heartbeatRuns.id, f.attemptId));
      if (guard === "newer live run") await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
        issueId: f.issueId, invocationSource: "automation", status: "running", startedAt: new Date() });
      if (guard === "operator resolution") await h.db.update(issueRecoveryActions).set({ outcome: "restored",
        evidence: sql`${issueRecoveryActions.evidence} - 'automaticRecovery' || '{"executionReconciliation": {"actionOutcome":"completed"}}'::jsonb`,
      }).where(eq(issueRecoveryActions.id, f.actionId));
      if (guard === "other hold") await h.db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
        kind: "active_run_watchdog", cause: "execution_pending", fingerprint: randomUUID(), ownerType: "system", status: "active", nextAction: "Wait" });
      if (guard === "changed epoch") await moveEpoch(f);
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
