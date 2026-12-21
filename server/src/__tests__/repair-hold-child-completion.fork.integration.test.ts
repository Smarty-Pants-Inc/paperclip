import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, completionContracts,
  environmentLeases, heartbeatRuns, issueApprovals, issueComments, issueRecoveryActions, issueRelations, issues,
  nativeRunFinalizations, nativeRunResults, workAssessments, workspaceOperations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { commitNativeStatusDecision, enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { arbitrateNativeStatus } from "../services/native-runtime/status-arbiter.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a child report saved behind an open repair hold", () => {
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
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId, state: "stopped" }) } })
      .where(eq(environmentLeases.id, lease!.id));
    expect(await updateSystemRecovery(db, source, saved, { ...saved, state: "exhausted", revision: saved.revision + 1,
      preservationOperationIds: [], phase: "preserve_files", attempts: 1,
      failure: { code: "source_binding_invalid", retryClass: "service_required", evidenceFingerprint: "changed" },
    })).toBe(true);
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      retainedSourceFallbackCheck: { generationId: saved.generationId, reason: "workspace_authority_changed", nextCheckAt: null },
    })}::jsonb` }).where(eq(issueRecoveryActions.id, hold!.id));
  }

  async function fixture() {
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
    const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending", payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, nativeIssueId: issueId, agentId, responsibleUserId: userId,
      runtimeMode: "native", nativePhase: "terminal_failure", status: "failed", errorCode: "native_session_interrupted", invocationSource: "assignment",
      contextSnapshot: { issueId }, createdAt: ago(4), startedAt: ago(4), finishedAt: ago(3) });
    const cause = "native_continuation_requires_reconciliation";
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", recoveryState: "blocked", failureCode: cause });
    await retainedHold(companyId, issueId, runId);
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const actionId = action!.id;
    const readAction = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)))[0]!;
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
    // The process adapter's own disposition-repair attempts are not task turns.
    const parentTurns = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), ne(heartbeatRuns.id, runId),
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
    return { ...scope, actionId, agentId, userId, sender, commentId, runId, readAction, heartbeat, intent, peer, wakes, parentTurns, approve, sweep };
  }

  async function nativeDecision(companyId: string, issueId: string, agentId: string, disposition: "blocked" | "done") {
    const done = disposition === "done";
    const summary = done ? "The prerequisite passed all twelve checks." : "Waiting";
    const [task] = await h.db.select({ statusVersion: issues.statusVersion }).from(issues).where(eq(issues.id, issueId));
    const priorStatusVersion = task!.statusVersion;
    const runId = randomUUID(), contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
    await h.db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await h.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "succeeded", completionContractId: contractId, finishedAt: new Date(), contextSnapshot: { issueId } });
    await h.db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: { result: { summary } }, canonicalSha256: resultId });
    await h.db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId,
      triggerKind: "turn_finished", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion,
      policyVersion: "test", assessmentJson: {}, inputDigest: assessmentId });
    await h.db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "assessing", resultId, assessmentId });
    const decision = arbitrateNativeStatus({ agentId, priorIssueStatus: "in_progress", terminalState: "succeeded",
      workspaceFinalizeStatus: "succeeded", hasUnresolvedIssueBlockers: false, assessment: {
        objectiveClaimSatisfied: done, objectiveSatisfied: done, allCriteriaSatisfied: done, verificationPassed: done,
        hasFailedVerification: false, hasBlockingRemainingWork: !done, reportedDisposition: disposition, summary,
        contractRevisionMatches: true, criterionAssessments: [], verificationAssessments: [], verificationCaveats: [],
        acceptedEvidenceRefs: [], missingRequirements: [], rejectedEvidence: [], unverifiableEvidence: [],
        blocker: null, continuation: null, attentionRequests: [], ignoredAttentionRequests: [],
      } });
    return { db: h.db, companyId, issueId, runId, assessmentId, priorStatus: "in_progress",
      priorStatusVersion, priorDecisionId: null, decision };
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

  async function openHoldWithDeferredChild() {
    const f = await fixture();
    await f.peer();
    await f.intent();
    await f.approve();
    await f.sweep();
    expect(await f.readAction()).toMatchObject({ status: "active" });
    const childReport = "The prerequisite passed all twelve checks.";
    const childId = await h.insertIssue({ companyId: f.companyId, identifier: "RPL-9", title: "Last child",
      status: "in_progress", assigneeAgentId: f.sender, parentId: f.issueId });
    const completion = await nativeDecision(f.companyId, childId, f.sender, "done");
    await commitNativeStatusDecision(completion);
    await f.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const childWake = (await f.wakes()).find(row => row.reason === "issue_children_completed" &&
      row.requestedByActorId?.startsWith("native-status-wake-dispatch:"));
    expect(childWake).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { completedChildIssueId: childId, executionWait: { reason: "execution_recovery", recoveryActionId: f.actionId },
        childIssueSummaries: [{ id: childId, summary: childReport }] } });
    return { f, childId, childReport, childWake: childWake!, completion };
  }

  async function recordRepair(f: Awaited<ReturnType<typeof fixture>>) {
    await board(f).post(`/api/issues/${f.issueId}/recovery-actions/resolve`).send({ actionId: f.actionId, outcome: "restored",
      sourceIssueStatus: "in_progress", executionReconciliation: { runId: f.runId, providerStopped: true,
        actionOutcome: "not_performed", outcomeEvidence: "No external writes were submitted.",
        workspaceRepairEvidence: "Copied the retained files and checked the staged changes." } }).expect(200);
    expect(await f.readAction()).toMatchObject({ status: "resolved", outcome: "restored", evidence: { continuationDelivery: "not_requested" } });
  }

  it("record repair alone does not start the parent with the last child's report", async () => {
    const { f, childId, childReport, childWake } = await openHoldWithDeferredChild();
    await recordRepair(f);
    await f.sweep();
    await f.sweep(true);
    const started = (await f.parentTurns()).map(run => ({ status: run.status,
      wakeReason: run.contextSnapshot?.wakeReason ?? null }));
    expect(started).toEqual([]);
    expect((await f.wakes()).find(row => row.id === childWake.id)).toMatchObject({
      status: "deferred_issue_execution", runId: null,
      payload: { completedChildIssueId: childId, childIssueSummaries: [{ id: childId, summary: childReport }] },
    });
    await board(f).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
    await waitForReal(async () => {
      const runs = await f.parentTurns();
      expect(runs.filter(run => run.contextSnapshot?.wakeReason === "task_retry").map(run => run.status)).toEqual(["succeeded"]);
    }, { timeout: 10_000 });
    await f.sweep();
    await f.sweep(true);
    const turns = await f.parentTurns();
    expect(turns).toHaveLength(1);
    expect(turns[0]).toMatchObject({ status: "succeeded", contextSnapshot: { wakeReason: "task_retry" } });
    expect(JSON.stringify(turns[0]!.contextSnapshot)).toContain(childReport);
    expect((await f.wakes()).find(row => row.id === childWake.id)).toMatchObject({
      runId: turns[0]!.id,
      payload: { completedChildIssueId: childId, childIssueSummaries: [{ id: childId, summary: childReport }] },
    });
  });

  it("control: pressing Retry after record repair starts the authorized parent turn", async () => {
    const { f } = await openHoldWithDeferredChild();
    await recordRepair(f);
    await board(f).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202);
    await waitForReal(async () => {
      const runs = await f.parentTurns();
      expect(runs.filter(run => run.contextSnapshot?.wakeReason === "task_retry").map(run => run.status)).toEqual(["succeeded"]);
    }, { timeout: 10_000 });
    await f.sweep();
    await f.sweep(true);
    const retryTurns = (await f.parentTurns()).filter(run => run.contextSnapshot?.wakeReason === "task_retry");
    expect(retryTurns).toHaveLength(1);
    expect(retryTurns[0]).toMatchObject({ status: "succeeded" });
  });
});
