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
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { wakeWaitersOfStalledIssues } from "../services/recovery/blocker-stall-wakeups.js";
import { QUEUED_RECOVERY_RUNS_PER_AGENT } from "../services/recovery-queue-admission.js";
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
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("removing the last dependency of a blocked task", () => {
  const h = createAttentionServiceHarness();
  const userId = "decision-owner";
  const reason = ISSUE_BLOCKERS_RESOLVED_WAKE_REASON;

  const childReport = "The prerequisite passed all twelve checks.";

  async function nativeDecision(companyId: string, issueId: string, agentId: string, disposition: "blocked" | "done") {
    const done = disposition === "done";
    const summary = done ? childReport : "Waiting";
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
      workspaceFinalizeStatus: "succeeded", hasUnresolvedIssueBlockers: !done, assessment: {
        objectiveClaimSatisfied: done, objectiveSatisfied: done, allCriteriaSatisfied: done, verificationPassed: done,
        hasFailedVerification: false, hasBlockingRemainingWork: !done, reportedDisposition: disposition, summary,
        contractRevisionMatches: true, criterionAssessments: [], verificationAssessments: [], verificationCaveats: [],
        acceptedEvidenceRefs: [], missingRequirements: [], rejectedEvidence: [], unverifiableEvidence: [],
        blocker: null, continuation: null, attentionRequests: [], ignoredAttentionRequests: [],
      } });
    expect(decision.reasonCode).toBe(done ? "completion_contract_satisfied" : "durable_dependency_blocker_bound");
    return { db: h.db, companyId, issueId, runId, assessmentId, priorStatus: "in_progress",
      priorStatusVersion, priorDecisionId: null, decision };
  }

  async function fixture(origin: "rest" | "native" | "unknown" | "manual" = "rest") {
    const { companyId, workerId: agentId, reviewerId } = await h.seedCompany("DEP");
    await h.db.insert(authUsers).values({ id: userId, name: "Decision owner", email: "owner@example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await h.db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "owner" });
    await h.db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    await h.db.update(agents).set({ adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('dependency-ready')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } } }).where(inArray(agents.id, [agentId, reviewerId]));
    const issueId = await h.insertIssue({ companyId, identifier: "DEP-1", title: "Waiting task",
      status: origin === "native" ? "in_progress" : origin === "unknown" ? "blocked" : "todo", assigneeAgentId: agentId });
    const blockerId = await h.insertIssue({ companyId, identifier: "DEP-2", title: "Prerequisite", status: "todo" });
    if (origin !== "rest") {
      await h.db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: issueId, type: "blocks" });
    }
    const heartbeat = heartbeatService(h.db);
    const wakes = () => h.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.reason, reason)));
    const blockerCards = async () => (await attentionService(h.db).list(companyId, { userId, view: "mine" }))
      .items.filter(item => item.sourceKind === "blocker_attention");
    const completeBlocker = async () => {
      await issueService(h.db).update(blockerId, { status: "done" });
      return heartbeat.reconcileResolvedDependencyWakes({ companyId, blockerIssueId: blockerId });
    };
    const boardApp = (db = h.db, agentRunId?: string) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = agentRunId ? { type: "agent", source: "agent_jwt", companyId, agentId, runId: agentRunId }
          : { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
      app.use("/api", approvalRoutes(db));
      app.use(errorHandler);
      return app;
    };
    const patch = async (body: Record<string, unknown>, db = h.db, expected = 200) => {
      const response = await request(boardApp(db)).patch(`/api/issues/${issueId}`).send(body);
      expect(response.status, response.body.error).toBe(expected);
      return response.body;
    };
    if (origin === "rest") await patch({ status: "blocked", blockedByIssueIds: [blockerId] });
    if (origin === "native") await commitNativeStatusDecision(await nativeDecision(companyId, issueId, agentId, "blocked"));
    const childCompletion = async () => {
      await h.db.update(issues).set({ parentId: issueId, assigneeAgentId: reviewerId, status: "in_progress" })
        .where(eq(issues.id, blockerId));
      return nativeDecision(companyId, blockerId, reviewerId, "done");
    };
    return { companyId, agentId, reviewerId, issueId, blockerId, heartbeat, wakes, blockerCards, completeBlocker, childCompletion, patch, boardApp };
  }

  it.each(["native", "no check marker", "no hold", "reblocked", "failure owns block", "paced", "reblocked after queue",
    "reblocked while paced", "approval before claim", "approval before checkout", "approval before dispatch",
    "confirmation before claim", "claim takeover", "ordinary takeover", "approval while paced",
    "saved input reblocked", "approval on blocker done", "approval on child done", "paused comment then reblocked",
    "paused comment then approval"] as const)(
    "dispatches a last-blocker completion once (settled dependency wait: %s)", async scenario => {
    const { companyId, agentId, reviewerId, issueId, blockerId, heartbeat, blockerCards, boardApp, patch } = await fixture("native");
    const held = scenario !== "no hold" && scenario !== "ordinary takeover";
    // Leave the worker's slot occupied to see admission independently of provider turn follow-ups.
    await h.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    const other = await h.insertIssue({ companyId, title: "Other work", identifier: "DEP-3", status: "in_progress", assigneeAgentId: agentId });
    const [holder] = await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other, status: "running",
      contextSnapshot: { issueId: other } }).returning({ id: heartbeatRuns.id });
    let runId: string | undefined;
    const readTask = async () => (await request(boardApp()).get(`/api/issues/${issueId}`).expect(200)).body;
    const successors = () => h.db.select({ status: heartbeatRuns.status, id: heartbeatRuns.id, context: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId), runId ? sql`${heartbeatRuns.id} <> ${runId}` : undefined,
      eq(heartbeatRuns.invocationSource, "automation")));
    const holds = () => h.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId)));
    const receipts = () => h.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    await h.db.update(issues).set({ status: "in_progress", assigneeAgentId: reviewerId })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, blockerId)));
    const completion = await nativeDecision(companyId, blockerId, reviewerId, "done");
    await h.db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, completion.runId)));
    await h.db.update(issues).set({ executionRunId: completion.runId }).where(and(
      eq(issues.companyId, companyId), eq(issues.id, blockerId)));
    if (held) {
      const stall = await issueRecoveryActionService(h.db).upsertSourceScoped({ companyId, sourceIssueId: blockerId,
        kind: "active_run_watchdog", ownerType: "board", cause: "adapter_failed", fingerprint: randomUUID(), nextAction: "Check the prerequisite" });
      expect(await wakeWaitersOfStalledIssues(h.db, heartbeat.wakeup, { companyId, issueId })).toMatchObject({ woken: 1 });
      const [wake] = await receipts();
      expect(wake).toMatchObject({ reason: "issue_blocker_stalled", status: "queued" });
      runId = wake!.runId!;
      await h.db.update(heartbeatRuns).set({ status: "failed", nativeIssueId: issueId, runtimeMode: "native", nativePhase: "terminal_failure",
        errorCode: "native_session_interrupted", error: "runner_remote_process_identity_unavailable", startedAt: new Date(), finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      await h.db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wake!.id)));
      await issueRecoveryActionService(h.db).resolveActiveForIssue({ companyId, sourceIssueId: blockerId, actionId: stall.id,
        status: "resolved", outcome: "restored" });
      const cause = "native_continuation_requires_reconciliation";
      await h.db.insert(nativeRunFinalizations).values({ companyId, runId, issueId, phase: "terminal_failure", failureCode: cause,
        recoveryState: "blocked" });
      await issueRecoveryActionService(h.db).upsertSourceScoped({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        ownerType: "system", returnOwnerAgentId: agentId, cause, fingerprint: `native-continuation:${runId}`,
        nextAction: "Recover the interrupted run", evidence: { runId, originalFailureCode: "native_session_interrupted",
          ...(scenario === "failure owns block" ? { nativeFailureBlock: { runId, statusVersion: (await readTask()).statusVersion } } : {}) } });
      resetBacklogContinuationPacingForTests(h.db);
      await settleUnrecoverableExecutions(h.db);
      expect(await holds()).toMatchObject([{ status: "resolved", outcome: "blocked", evidence: {
        automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId } } }]);
      // The completion can also arrive before a disposition pass stamps its first check.
      if (scenario === "no check marker") await h.db.update(issueRecoveryActions).set({
        evidence: sql`${issueRecoveryActions.evidence} - 'freshContinuationCheck'`,
      }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    }
    expect(await readTask()).toMatchObject({ status: "blocked", blockerAttention: { state: "covered" } });
    expect(await successors()).toHaveLength(0);
    expect(await blockerCards()).toHaveLength(0);
    const boardBlock = { owner: "board", action: "Wait for approval." };
    if (scenario === "reblocked") await patch({ status: "blocked", unblockDescriptor: boardBlock });
    let approvalId: string | undefined;
    async function linkApproval() {
      const [approval] = await h.db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
        requestedByAgentId: agentId, payload: { title: "Proceed?" } }).returning();
      await issueApprovalService(h.db).link(issueId, approval!.id, { userId });
      approvalId = approval!.id;
    }
    const verifyBoardBlock = async () => {
      expect.soft(await readTask()).toMatchObject({ status: "blocked", unblockDescriptor: boardBlock });
      const sweep = await heartbeat.reconcileResolvedDependencyWakes({ companyId, issueId });
      await heartbeat.drainActiveRunExecutions();
      expect.soft(sweep.healed).toBe(0);
      expect(await readTask()).toMatchObject({ status: "blocked", unblockDescriptor: boardBlock });
    };
    const saveComment = async () => {
      const result = await request(boardApp()).post(`/api/issues/${issueId}/comments`).send({ body: "Please preserve my note." });
      expect(result.status, result.body.error).toBe(201);
      // Comment POST returns before its wake commits. Observe the actual saved receipt.
      await expect.poll(async () => (await receipts()).some(w => w.payload?.commentId === result.body.id)).toBe(true);
      await heartbeat.drainActiveRunExecutions();
      const saved = (await receipts()).find(w => w.payload?.commentId === result.body.id);
      expect(saved, JSON.stringify((await receipts()).map(w => [w.reason, w.status, w.runId]))).toMatchObject({
        requestedByActorType: "user", requestedByActorId: userId, status: "deferred_issue_execution", runId: null,
      });
      return saved!;
    };
    const verifySavedUntilRelease = async (input: Awaited<ReturnType<typeof saveComment>>) => {
      const check = async () => {
        await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: input.id });
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
      };
      await check();
      if (!approvalId) await verifyBoardBlock();
      expect((await receipts()).find(w => w.id === input.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        requestedByActorId: userId, payload: { commentId: input.payload!.commentId } });
      if (approvalId) await request(boardApp()).post(`/api/approvals/${approvalId}/approve`).send({}).expect(200);
      else await patch({ status: "todo" });
      await check();
      await check();
      const delivered = await h.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.agentId, agentId),
        eq(heartbeatRuns.status, "succeeded"), sql`${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${input.payload!.commentId}`));
      expect(delivered).toHaveLength(1);
      expect((await receipts()).find(w => w.id === input.id)?.runId).toBe(delivered[0]!.id);
    };
    const earlyInput = scenario === "saved input reblocked" ? await saveComment() : undefined;
    const paced = scenario === "paced" || scenario === "reblocked while paced" || scenario === "approval while paced"
      || scenario.startsWith("approval on ") || scenario.startsWith("paused comment then ");
    if (paced) await h.db.insert(heartbeatRuns).values(Array.from({ length: QUEUED_RECOVERY_RUNS_PER_AGENT },
      () => ({ companyId, agentId, issueId: other, status: "queued", contextSnapshot: { issueId: other, wakeReason: "issue_recovery_action_restored" } })));
    await commitNativeStatusDecision(completion);
    const dependencyReceipts = async () => (await receipts()).filter(r => r.reason === reason);
    expect(await dependencyReceipts()).toMatchObject([{ reason, status: "queued", payload: { resolvedBlockerIssueId: blockerId } }]);
    if (scenario === "claim takeover" || scenario === "ordinary takeover") {
      const [intent] = await dependencyReceipts();
      const scope = { companyId, requestId: intent!.id, onError: (e: unknown) => { throw e; } };
      let first: Promise<unknown> | undefined;
      // The slow dispatcher has committed its claim but is waiting for this task.
      // The lock holder ages the claim past the lease and performs the takeover.
      await h.db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
        first = heartbeat.dispatchPendingNativeStatusWakeups(scope);
        await waitForRowWaiter(tx as unknown as Db);
        const aged = await tx.update(agentWakeupRequests).set({ claimedAt: new Date(Date.now() - 61_000) }).where(and(
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, intent!.id), eq(agentWakeupRequests.status, "claimed"),
        )).returning({ id: agentWakeupRequests.id });
        expect(aged).toHaveLength(1);
        expect(await heartbeatService(tx as unknown as Db).dispatchPendingNativeStatusWakeups(scope)).toMatchObject({ dispatched: 1 });
      });
      await first;
      await heartbeat.drainActiveRunExecutions();
      const runs = await successors();
      expect.soft(runs).toHaveLength(1);
      const completed = await dependencyReceipts();
      expect.soft(completed.find(r => r.id === intent!.id)).toMatchObject({ status: "coalesced", runId: runs[0]!.id });
      expect(completed.filter(r => r.id !== intent!.id).map(r => [r.status, r.runId])).toEqual(held ? [] : [["queued", runs[0]!.id]]);
      expect((await receipts()).filter(r => r.status === "deferred_issue_execution")).toHaveLength(0);
      return;
    }
    const dispatch = await heartbeat.dispatchPendingNativeStatusWakeups({ companyId, onError: e => { throw e; } });
    await heartbeat.drainActiveRunExecutions();
    if (scenario === "reblocked") {
      expect(await readTask()).toMatchObject({ status: "blocked", unblockDescriptor: boardBlock });
      expect(await successors()).toHaveLength(0);
      return;
    }
    expect.soft((await readTask()).blockerAttention?.state).not.toBe("needs_attention");
    expect.soft(await blockerCards()).toHaveLength(0);
    if (earlyInput) {
      expect(await holds()).toMatchObject([{ evidence: { freshContinuation: { delivery: "saved_input" } } }]);
      expect(await readTask()).toMatchObject({ status: "todo" });
      await patch({ status: "blocked", unblockDescriptor: boardBlock });
      await heartbeat.drainActiveRunExecutions();
      await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, holder!.id)));
      await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      await heartbeat.drainActiveRunExecutions();
      await verifySavedUntilRelease(earlyInput);
      return;
    }
    let pausedInput: Awaited<ReturnType<typeof saveComment>> | undefined;
    if (scenario === "failure owns block" || paced) {
      expect(await successors()).toHaveLength(0);
      expect(await holds()).toMatchObject([{ outcome: "restored", evidence: { continuationDelivery: "pending" } }]);
      if (paced) {
        expect(await dependencyReceipts()).toMatchObject([{ status: "coalesced" }]);
        if (scenario === "approval while paced" || scenario.startsWith("approval on ")) await linkApproval();
        if (scenario.startsWith("approval on ")) {
          for (const status of ["todo", "done"]) {
            const response = await request(boardApp()).patch(`/api/issues/${blockerId}`).send({ status,
              ...(status === "todo" && scenario === "approval on child done" ? { parentId: issueId } : {}) });
            expect(response.status, response.body.error).toBe(200);
            await heartbeat.drainActiveRunExecutions();
          }
          expect.soft(await successors(), JSON.stringify((await receipts()).map(w => [w.reason, w.status, w.payload?.mutation]))).toHaveLength(0);
        }
        if (scenario.startsWith("paused comment then ")) {
          const assignee = and(eq(agents.companyId, companyId), eq(agents.id, agentId));
          await h.db.update(agents).set({ status: "paused", lifecycleState: "paused", lifecycleHolds: ["manual"] }).where(assignee);
          pausedInput = await saveComment();
          await h.db.update(agents).set({ status: "idle", lifecycleState: "ready", lifecycleHolds: [] }).where(assignee);
        }
        if (scenario === "reblocked while paced") {
          await patch({ status: "blocked", unblockDescriptor: boardBlock });
          await heartbeat.drainActiveRunExecutions();
        }
        await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(
          eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, other), eq(heartbeatRuns.status, "queued")));
      }
      await deliverReconciledExecutions(h.db, heartbeat.wakeup);
      if (scenario === "approval while paced" || scenario.startsWith("approval on ")) {
        expect(await successors()).toHaveLength(0);
        return;
      }
      if (scenario === "reblocked while paced") {
        expect.soft(await successors()).toHaveLength(0);
        expect.soft(await holds()).toMatchObject([{ evidence: { continuationDelivery: "invalidated" } }]);
        await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(
          eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, holder!.id)));
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
        await verifyBoardBlock();
        return;
      }
    } else expect.soft(dispatch).toMatchObject({ dispatched: 1, deferred: 0 });
    const runs = await successors();
    expect(runs).toMatchObject([{ status: "queued", context: held
      ? { previousRunId: runId, wakeReason: "issue_recovery_action_restored" } : { wakeReason: reason } }]);
    if (pausedInput) {
      expect((await receipts()).find(w => w.id === pausedInput!.id)).toMatchObject({ status: "coalesced", runId: runs[0]!.id });
      if (scenario === "paused comment then approval") await linkApproval();
      else await patch({ status: "blocked", unblockDescriptor: boardBlock });
      await heartbeat.drainActiveRunExecutions();
      await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, holder!.id)));
      await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      await heartbeat.drainActiveRunExecutions();
      expect(await successors()).toMatchObject([{ status: "cancelled" }]);
      await verifySavedUntilRelease(pausedInput);
      return;
    }
    if (scenario !== "failure owns block" && scenario !== "paced") {
      expect(await dependencyReceipts()).toContainEqual(expect.objectContaining({ status: "coalesced", runId: runs[0]!.id }));
      expect((await dependencyReceipts()).some(r => r.status !== "coalesced" && !r.runId)).toBe(false);
    }
    if (held) expect(await holds()).toMatchObject([{ evidence: { continuationDelivery: "delivered", continuationRunId: runs[0]!.id } }]);
    await settleUnrecoverableExecutions(h.db);
    await deliverReconciledExecutions(h.db, heartbeat.wakeup);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await heartbeat.reconcileResolvedDependencyWakes({ companyId, issueId });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(await successors()).toHaveLength(1);
    const lateWait = scenario.includes("before");
    if (scenario === "native" || scenario === "reblocked after queue" || lateWait) {
      if (scenario === "reblocked after queue") {
        await patch({ status: "blocked", unblockDescriptor: boardBlock });
        await heartbeat.drainActiveRunExecutions();
      }
      let linked = false;
      const link = async () => {
        if (linked) return;
        if (scenario === "confirmation before claim") {
          await confirmOnIssue(h.db, issueId, { companyId, companyName: "DEP Co", companyPrefix: "DEP", agentIdentityPolicy: "strict_agent_keys",
            principalType: "user", userId, agentId: null, agentName: null, agentRole: null, actorProfile: null,
            scopes: null, isInstanceAdmin: false, responsibleUserId: userId,
          }, { prompt: "Proceed?", humanOnly: true, continuationPolicy: "wake_assignee" });
        } else await linkApproval();
        linked = true;
      };
      if (scenario.endsWith("before claim")) await link();
      const worker = heartbeatService(h.db, {
        beforeRunAttempt: async id => { if (id === runs[0]!.id && scenario === "approval before checkout") await link(); },
        beforeChatControlRecoveryCheck: async ({ stage, runId: id }) => {
          if (id === runs[0]!.id && stage === "dispatch" && scenario === "approval before dispatch") await link();
        },
      });
      await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, holder!.id)));
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
      const delivered = await h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.retryOfRunId, runId!)));
      if (lateWait) {
        expect(linked).toBe(true);
        expect.soft(delivered).toMatchObject([{ id: runs[0]!.id, status: "cancelled" }]);
        expect(delivered[0]?.stdoutExcerpt ?? "").not.toContain("dependency-ready");
        if (approvalId) {
          await request(boardApp()).post(`/api/approvals/${approvalId}/approve`).send({}).expect(200);
          await worker.drainActiveRunExecutions();
          const starts = (await successors()).filter(r => r.context?.wakeReason === "approval_approved");
          expect(starts).toMatchObject([{ status: "succeeded" }]);
        }
      } else if (scenario === "reblocked after queue") {
        await verifyBoardBlock();
        expect(delivered).toMatchObject([{ id: runs[0]!.id, startedAt: null }]);
      } else expect(delivered).toMatchObject([{ id: runs[0]!.id, status: "succeeded", stdoutExcerpt: expect.stringContaining("dependency-ready") }]);
    }
  }, 60_000);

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

  // Wait for the competing transaction itself, not a guessed scheduling delay.
  async function waitForRowWaiter(db: Db, blocker?: number) {
    const deadline = Date.now() + 5000;
    do {
      const [waiting] = await db.execute(sql`select pid from pg_locks where not granted
        and coalesce(${blocker ?? null}::int, pg_backend_pid()) = any(pg_blocking_pids(pid)) limit 1`);
      if (waiting) return Number(waiting.pid);
    } while (Date.now() < deadline);
    throw new Error("writer did not reach the task lock");
  }

  async function queuedRemoval(mode: string, beforePromotion?: "comment" | "edge") {
    const task = await fixture();
    const { companyId, issueId, agentId, patch, heartbeat } = task;
    await h.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, agentId));
    const [busy] = await h.db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    await patch({ blockedByIssueIds: [] });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    const all = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const source = all.find(run => run.contextSnapshot?.wakeReason === reason);
    expect(source?.status).toBe("queued");
    if (mode === "no retry") return { ...task, targetId: source!.id, busy };
    if (["after checkout", "workspace busy", "reblocked"].includes(mode)) {
      await issueService(h.db).checkout(issueId, agentId, ["todo"], source!.id);
    }
    let targetId = source!.id;
    for (let attempt = 1; attempt <= (mode === "parked twice" ? 2 : 1); attempt++) {
      const now = new Date();
      const busyWorkspace = mode === "workspace busy";
      await h.db.update(heartbeatRuns).set({ startedAt: now, finishedAt: now, ...(busyWorkspace
        ? { status: "cancelled", errorCode: "workspace_busy", resultJson: {
          executionRecovery: { kind: "workspace_wait", providerWorkStarted: false },
          cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
            reason: "Waiting for the shared execution workspace", recordedAt: now.toISOString() },
        } }
        : { status: "failed", runtimeMode: "native" as const, errorCode: "adapter_failed",
          resultJson: { failureCause: "40001", nativePreDispatchFailure: { version: 1, providerWorkStarted: false } } }),
      }).where(eq(heartbeatRuns.id, targetId));
      const schedule = (service: typeof heartbeat) => service.scheduleBoundedRetry(targetId, { now,
        ...(busyWorkspace ? { retryReason: "workspace_busy", wakeReason: "workspace_busy_retry", delayMs: 60_000, maxAttempts: 1 }
          : { retryReason: "interrupted_preparation", preserveWakeContext: mode === "parked at checkout" }) });
      let comment: Promise<unknown> | undefined;
      const result = beforePromotion === "comment" ? await h.db.transaction(async tx => {
        // The route reads the previous in-progress state. Its task write must
        // wait behind the uncommitted scheduled retry, then enqueue normally.
        const saved = await schedule(heartbeatService(tx as unknown as Db));
        comment = patch({ comment: "Please use the revised instructions." });
        await waitForRowWaiter(tx as unknown as Db);
        return saved;
      }) : await schedule(heartbeat);
      await comment;
      expect(result, "reason" in result ? result.reason : undefined).toMatchObject({ outcome: "scheduled" });
      const [retry] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, targetId));
      targetId = retry!.id;
      if (beforePromotion) {
        expect(retry?.status).toBe("scheduled_retry");
        break;
      }
      expect((await heartbeat.promoteDueScheduledRetries(retry!.scheduledRetryAt!)).runIds).toContain(targetId);
    }
    return { ...task, targetId, busy };
  }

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

  async function boardHold({ companyId, issueId, reviewerId, heartbeat }: Awaited<ReturnType<typeof fixture>>) {
    const originIssueId = await h.insertIssue({ companyId, title: "Propose decision", status: "in_progress",
      identifier: "DEP-3", assigneeAgentId: reviewerId });
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId, agentId: reviewerId, status: "running",
      responsibleUserId: userId, contextSnapshot: { issueId: originIssueId } }).returning();
    const service = decisionService(h.db, { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeat.wakeup) });
    const memberships = [{ companyId, membershipRole: "owner", status: "active" }];
    const proposal = await service.create({ companyId, agentId: reviewerId, runId: run!.id,
      actor: { type: "agent", source: "agent_jwt", companyId, agentId: reviewerId, runId: run!.id,
        onBehalfOfUserId: userId, onBehalfOfMemberships: memberships },
      title: "Keep the release on hold?", body: "Wait for the review.", options: [{ id: "hold", label: "Hold",
        effects: [{ type: "update_issue_status", targetIssueId: issueId, status: "blocked", staleness: "lenient" }] }] });
    return () => service.decide({ id: proposal.id, optionId: "hold", decidedByUserId: userId,
      userActor: { type: "board", source: "session", userId, companyIds: [companyId], memberships } });
  }

  it("commits the original REST block and its authority together before a competing board decision", async () => {
    const task = await fixture("manual");
    const { issueId, blockerId, patch, wakes } = task;
    const decide = await boardHold(task);
    // Pause only the original REST activity INSERT. The board decision can
    // overtake it only if the route already committed its status write.
    await h.db.execute(sql`create function hold_block_activity() returns trigger language plpgsql as $$begin
      perform pg_advisory_xact_lock(27465702); return new; end$$`);
    await h.db.execute(sql`create trigger hold_block_activity before insert on activity_log for each row
      when (new.action = 'issue.updated' and new.details->>'status' = 'blocked' and new.details ? 'blockedByIssueIds')
      execute function hold_block_activity()`);
    let edit: Promise<unknown> | undefined;
    let decided = false;
    try {
      await h.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(27465702)`);
        edit = patch({ status: "blocked", blockedByIssueIds: [blockerId] });
        const deadline = Date.now() + 5000;
        do {
          const [waiting] = await tx.execute(sql`select 1 from pg_locks where locktype = 'advisory'
            and objid = 27465702 and not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`);
          if (!waiting) continue;
          const [visible] = await tx.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
          expect.soft(visible?.status).toBe("todo");
          if (visible?.status === "blocked") {
            expect((await decide()).executions).toMatchObject([{ status: "executed" }]);
            decided = true;
          }
          return;
        } while (Date.now() < deadline);
        throw new Error("REST block never reached its activity insert");
      });
    } finally {
      await edit;
      await h.db.execute(sql`drop trigger hold_block_activity on activity_log`);
      await h.db.execute(sql`drop function hold_block_activity()`);
    }
    if (!decided) expect((await decide()).executions).toMatchObject([{ status: "executed" }]);
    expect.soft((await patch({ blockedByIssueIds: [] })).status).toBe("blocked");
    expect(await wakes()).toEqual([]);
  });

  it.each(["rest", "native"] as const)("keeps a later board decision to block again after a %s dependency block", async origin => {
    const task = await fixture(origin);
    const { issueId, patch, wakes } = task;
    const decide = await boardHold(task);
    const blockedSince = async () => (await h.db.select({ at: issues.blockedTransitionAt }).from(issues)
      .where(eq(issues.id, issueId)))[0]!.at;
    const before = await blockedSince();
    const result = await decide();
    expect(result.executions).toMatchObject([{ status: "executed" }]);
    expect(await blockedSince()).toEqual(before);
    const markers = await h.db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "kept_task_blocked")));
    expect(markers).toMatchObject([{ actorType: "user", actorId: userId, details: { blockActivityId: expect.any(String) } }]);
    expect.soft((await patch({ blockedByIssueIds: [] })).status).toBe("blocked");
    expect(await wakes()).toEqual([]);
  });

  it("invalidates the earlier dependency wait before a plain block's route activity is published", async () => {
    const { issueId, patch, wakes } = await fixture();
    await issueService(h.db).update(issueId, { status: "blocked", actorUserId: userId });
    await issueService(h.db).update(issueId, { status: "blocked", actorUserId: userId });
    expect(await h.db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "kept_task_blocked")))).toHaveLength(1);
    expect.soft((await patch({ blockedByIssueIds: [] })).status).toBe("blocked");
    expect(await wakes()).toEqual([]);
  });

  it("keeps the original dependency decision through relation-only edits and releases on the last one", async () => {
    const { companyId, blockerId, patch, wakes } = await fixture();
    const other = await h.insertIssue({ companyId, identifier: "DEP-3", title: "Another requirement", status: "todo" });
    await patch({ blockedByIssueIds: [blockerId, other] });
    await patch({ blockedByIssueIds: [other] });
    expect(await wakes()).toEqual([]);
    expect((await patch({ blockedByIssueIds: [] })).status).toBe("todo");
    expect(await wakes()).toHaveLength(1);
  });

  async function linkRequirement(companyId: string, issueId: string, cachedOutcome: "unmet" | "met") {
    const [database] = await h.db.insert(recordDatabases).values({ companyId, path: "releases", name: "Releases",
      singularName: "Release", accessMode: "company_open", createdByUserId: userId }).returning();
    const [doc] = await h.db.insert(documents).values({ companyId, title: "Delivery", format: "markdown", latestBody: "" }).returning();
    const [record] = await h.db.insert(records).values({ companyId, databaseId: database!.id, documentId: doc!.id,
      title: "Delivery", position: 0, values: {} }).returning();
    const [requirement] = await h.db.insert(requirements).values({ companyId, key: "approved", title: "Approved",
      kind: "state", ownerDatabaseId: database!.id, predicate: { kind: "record", recordId: "self", cel: 'title == "Approved"' } }).returning();
    const [binding] = await h.db.insert(recordRequirements).values({ companyId, recordId: record!.id,
      requirementId: requirement!.id, cachedOutcome }).returning();
    await h.db.insert(issueRequirementLinks).values({ companyId, issueId, recordRequirementId: binding!.id, role: "blocked_by" });
  }

  it.each(["unmet", "met"] as const)("keeps record requirements in the release decision: %s", async cachedOutcome => {
    const { companyId, issueId, patch, wakes } = await fixture();
    await linkRequirement(companyId, issueId, cachedOutcome);
    const edited = await patch({ blockedByIssueIds: [] });
    const ready = (await issueService(h.db).listDependencyReadiness(companyId, [issueId])).get(issueId);
    expect(ready?.isDependencyReady).toBe(cachedOutcome === "met");
    expect.soft(edited.status).toBe(cachedOutcome === "met" ? "todo" : "blocked");
    expect(await wakes()).toHaveLength(cachedOutcome === "met" ? 1 : 0);
  });

  it.each(["prerequisite", "prerequisite removed again", "manual unblock", "approval", "confirmation", "confirmation with wake", "requirement"])(
    "withholds provider work when a new %s arrives after checkout", async kind => {
    const { companyId, issueId, agentId, blockerId, patch, boardApp } = await fixture();
    await patch({ blockedByIssueIds: [] });
    let checkedOut: string | undefined;
    let cardId: string | undefined;
    const heartbeat = heartbeatService(h.db, { beforeChatControlRecoveryCheck: async ({ runId, stage }) => {
      if (stage !== "dispatch" || checkedOut) return;
      const [task] = await h.db.select().from(issues).where(eq(issues.id, issueId));
      expect(task).toMatchObject({ status: "in_progress", checkoutRunId: runId, executionRunId: runId });
      if (kind === "requirement") await linkRequirement(companyId, issueId, "unmet");
      else if (kind.startsWith("confirmation")) {
        const card = await issueThreadInteractionService(h.db).create({ id: issueId, companyId }, {
          kind: "request_confirmation", continuationPolicy: kind === "confirmation" ? "none" : "wake_assignee_on_accept",
          payload: { version: 1, prompt: "Release?" },
        }, { agentId });
        cardId = card.id;
      } else if (kind === "approval") {
        const [approval] = await h.db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
          requestedByAgentId: agentId, payload: { title: "Release?" } }).returning();
        cardId = approval!.id;
        await issueApprovalService(h.db).link(issueId, cardId, { userId });
      } else await patch({ blockedByIssueIds: [blockerId] });
      checkedOut = runId;
    } });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(checkedOut).toBeDefined();
    const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, checkedOut!));
    expect.soft(run?.stdoutExcerpt ?? "").not.toContain("dependency-ready");
    expect(run?.status).toBe("cancelled");
    expect.soft(run?.resultJson?.cancellation).toMatchObject({ expected: true, initiator: { type: "system" } });
    const [waiting] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(waiting).toMatchObject({ status: "blocked", checkoutRunId: null, executionRunId: null });
    const presentation = await taskInterruptionPresentation(h.db, waiting!);
    expect.soft(presentation?.state).not.toBe("failed");
    expect.soft(presentation?.canRetry).not.toBe(true);
    const sweep = await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    expect.soft(sweep.escalated).toBe(0);
    expect.soft(await h.db.select({ status: issueRecoveryActions.status }).from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, issueId))).toEqual([]);
    expect.soft(await h.db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, issueId))).toEqual([]);
    expect(await h.db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "kept_task_blocked")))).toEqual([]);
    if (kind === "requirement") return;
    if (kind === "prerequisite") {
      await issueService(h.db).update(blockerId, { status: "done" });
      await heartbeat.reconcileResolvedDependencyWakes({ companyId, blockerIssueId: blockerId });
    } else if (kind === "prerequisite removed again") {
      await patch({ blockedByIssueIds: [] });
    } else if (kind === "manual unblock") {
      await patch({ status: "todo", blockedByIssueIds: [] });
    } else {
      const path = kind === "approval" ? `/api/approvals/${cardId}/approve` : `/api/issues/${issueId}/interactions/${cardId}/accept`;
      const response = await request(boardApp()).post(path).send({});
      expect(response.status, response.body.error).toBe(200);
    }
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    const starts = runs.filter(r => r.stdoutExcerpt?.includes("dependency-ready") && r.contextSnapshot?.wakeReason !== "issue_disposition_repair");
    const expected = kind === "approval" ? "approval_approved" : kind === "confirmation with wake" ? "issue_commented"
      : kind === "manual unblock" ? "issue_status_changed" : reason;
    expect(starts.map(r => r.contextSnapshot?.wakeReason)).toEqual(kind === "confirmation" ? [] : [expected]);
    if (kind === "confirmation with wake") expect(starts[0]?.contextSnapshot?.interactionId).toBe(cardId);
    if (kind === "approval") expect(starts[0]?.contextSnapshot?.approvalId).toBe(cardId);
  });

  it.each(["backlog", "replacement human block"])("does not restart work after a later %s", async change => {
    const { companyId, issueId, patch, heartbeat, wakes } = await fixture();
    await patch({ blockedByIssueIds: [] });
    expect(await wakes()).toMatchObject([{ status: "queued" }]);
    const parked = change === "backlog" ? { status: "backlog" } : {
      status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for signature" },
    };
    await patch(parked);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect.soft((await wakes()).map(wake => wake.status)).toEqual(["skipped"]);
    expect.soft(await h.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId))).toEqual([]);
    expect(await issueService(h.db).getById(issueId)).toMatchObject(parked);
  });

  it("dispatches only the current removal when the same task blocks on the same edge in a new cycle", async () => {
    const { companyId, blockerId, patch, heartbeat, wakes } = await fixture();
    await patch({ blockedByIssueIds: [] });
    const [first] = await wakes();
    await patch({ status: "backlog" });
    await patch({ status: "blocked", blockedByIssueIds: [blockerId] });
    await patch({ blockedByIssueIds: [] });
    const [second] = (await wakes()).filter(row => row.id !== first!.id);
    expect(second!.idempotencyKey).not.toBe(first!.idempotencyKey);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const rows = await wakes();
    expect(rows.find(row => row.id === first!.id)?.status).toBe("skipped");
    expect(rows.find(row => row.id === second!.id)?.runId).toBeTruthy();
  });

  it("preserves a replacement human unblock request in the removal itself", async () => {
    const { companyId, issueId, patch, heartbeat, wakes } = await fixture();
    const unblockDescriptor = { owner: "board", action: "Wait for signature" };
    await patch({ blockedByIssueIds: [], unblockDescriptor });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(await wakes()).toEqual([]);
    expect(await issueService(h.db).getById(issueId)).toMatchObject({ status: "blocked", unblockDescriptor });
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

  it.each(["bare", "unknown", "native", "rest"] as const)("does not infer dependency ownership after a bare or unrecorded block (%s)", async origin => {
    const { issueId, patch, wakes } = await fixture(origin === "bare" ? "manual" : origin);
    if (origin !== "unknown") await patch({ status: "blocked" });
    await patch({ blockedByIssueIds: [] });
    expect(await wakes()).toEqual([]);
    expect((await issueService(h.db).getById(issueId))?.status).toBe("blocked");
  });

  it("does not wake across a malformed cross-company edge or change the foreign task", async () => {
    const { companyId, issueId, blockerId, wakes } = await fixture();
    const other = await h.seedCompany("OTHER");
    const foreignId = await h.insertIssue({ companyId: other.companyId, identifier: "OTHER-1", title: "Foreign task",
      status: "blocked", assigneeAgentId: other.workerId });
    const foreign = () => h.db.select().from(issues).where(eq(issues.id, foreignId));
    const before = await foreign();
    // The relation table has single-column task references; a bad legacy row is representable.
    await h.db.update(issueRelations).set({ issueId: foreignId }).where(and(
      eq(issueRelations.companyId, companyId), eq(issueRelations.issueId, blockerId), eq(issueRelations.relatedIssueId, issueId),
    ));
    await issueService(h.db).update(issueId, { blockedByIssueIds: [], actorUserId: userId });
    expect(await foreign()).toEqual(before);
    expect(await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, other.companyId))).toEqual([]);
    expect(await wakes()).toEqual([]);
  });

  it.each(["board", "agent"])("keeps an independent %s block when its last dependency is removed", async actor => {
    const { companyId, issueId, agentId, patch, heartbeat, wakes } = await fixture("manual");
    const unblockDescriptor = { owner: actor === "board" ? "board" as const : { agentId }, action: "Wait for a signed release" };
    if (actor === "board") await patch({ status: "blocked", unblockDescriptor });
    else await issueService(h.db).update(issueId, { status: "blocked", unblockDescriptor, actorAgentId: agentId });
    expect(await wakes()).toEqual([]);
    await patch({ blockedByIssueIds: [] });
    expect.soft(await wakes()).toEqual([]);
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(await issueService(h.db).getById(issueId)).toMatchObject({ status: "blocked", unblockDescriptor });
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

  it.each([false, true])("delivers once when removal wins admission; racing empty PATCH: %s", async replay => {
    const { companyId, issueId, blockerId, heartbeat, patch, wakes } = await fixture();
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
    expect((await wakes()).map(w => w.status)).toEqual(["queued"]);
    if (replay) {
      // A todo replay is a no-op. Commit the real empty PATCH only once
      // admission is waiting on its row lock.
      let dispatch: Promise<unknown> | undefined;
      await h.db.transaction(async tx => {
        const before = await issueService(h.db).getById(issueId);
        const after = await patch({ blockedByIssueIds: [] }, tx as unknown as Db);
        expect.soft(after.statusVersion).toBe(before!.statusVersion);
        dispatch = heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
        const deadline = Date.now() + 5000;
        do {
          const [blocked] = await tx.execute(sql`select 1 from pg_stat_activity
            where datname = current_database() and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`);
          if (blocked) return;
        } while (Date.now() < deadline);
        throw new Error("dispatch did not reach the locked issue");
      });
      await dispatch;
    } else {
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    }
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
    // The fixture's REST block PATCH records issue.blockers_updated on the DB
    // clock. Backdate it with the completed blocker so no change sits between
    // the old blocker state and the failed run's process-clock finishedAt.
    await h.db.update(activityLog).set({ createdAt: earlier }).where(and(
      eq(activityLog.companyId, companyId),
      eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.blockers_updated"),
    ));
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "failed", finishedAt: new Date(),
      contextSnapshot: { issueId, wakeReason: reason } });
    const result = await heartbeat.reconcileResolvedDependencyWakes({ companyId, issueId });
    expect(result.failedWakeBackoffSkipped).toBe(1);
    expect(await wakes()).toEqual([]);
  });

  it.each([false, true])("counts overlapping headless add/remove only for a pre-existing edge: %s", async existed => {
    const { companyId, issueId, blockerId, patch, wakes } = await fixture();
    const actor = { companyId, companyName: "DEP Co", companyPrefix: "DEP", agentIdentityPolicy: "strict_agent_keys",
      principalType: "user", userId, agentId: null, agentName: null, agentRole: null, actorProfile: null,
      scopes: null, isInstanceAdmin: false, responsibleUserId: userId } as const;
    const card = await confirmOnIssue(h.db, issueId, actor, { prompt: "Release?", humanOnly: true, continuationPolicy: "wake_assignee" });
    if (!existed) expect((await patch({ blockedByIssueIds: [] })).status).toBe("blocked");
    await issueThreadInteractionService(h.db).dismissInteraction({ id: issueId, companyId }, card.id, { userId });
    const edited = await mutateTaskDependencies(h.db, issueId, actor, { add: [blockerId], remove: [blockerId] });
    expect((await issueService(h.db).getRelationSummaries(issueId)).blockedBy).toEqual([]);
    expect.soft(edited.status).toBe(existed ? "todo" : "blocked");
    expect(await wakes()).toHaveLength(existed ? 1 : 0);
  });

  it("queues on the headless dependency writer only when it really removes the final edge", async () => {
    const { companyId, issueId, blockerId, wakes } = await fixture();
    const remove = () => mutateTaskDependencies(h.db, issueId, {
      companyId, companyName: "DEP Co", companyPrefix: "DEP", agentIdentityPolicy: "strict_agent_keys",
      principalType: "user", userId, agentId: null, agentName: null, agentRole: null, actorProfile: null,
      scopes: null, isInstanceAdmin: false, responsibleUserId: userId,
    }, { remove: [blockerId] });
    expect.soft((await remove()).status).toBe("todo");
    expect.soft((await remove()).status).toBe("todo");
    expect(await wakes()).toMatchObject([{ status: "queued", payload: { issueId } }]);
  });

  it.each(["rest", "native", "manual", "omitted"] as const)("treats a null descriptor as a clear, not a new action: %s", async origin => {
    const { issueId, companyId, patch, heartbeat, wakes } = await fixture(origin === "omitted" ? "rest" : origin);
    if (origin === "manual") await patch({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for sign-off." } });
    const edited = await patch({ blockedByIssueIds: [], ...(origin === "omitted" ? {} : { unblockDescriptor: null }) });
    expect.soft(edited.status).toBe(origin === "manual" ? "blocked" : "todo");
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    if (origin === "manual") expect(await wakes()).toHaveLength(0);
    const runs = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    // The process stub prints output without a disposition, so the normal
    // disposition repair is separate from the dependency delivery.
    const started = runs.filter(r => r.stdoutExcerpt?.includes("dependency-ready") && r.contextSnapshot?.wakeReason !== "issue_disposition_repair");
    expect(started.map(r => r.contextSnapshot?.wakeReason)).toEqual(origin === "manual" ? [] : [reason]);
  });

  it("queues once on a board PATCH, not on a repeated empty edit or later completion", async () => {
    const { patch, wakes, blockerCards, issueId, completeBlocker } = await fixture();
    const first = await patch({ blockedByIssueIds: [] });
    expect.soft(first.status).toBe("todo");
    expect.soft(await patch({ blockedByIssueIds: [] })).toMatchObject({ status: "todo", statusVersion: first.statusVersion });
    await completeBlocker();
    expect.soft(await wakes()).toMatchObject([{ status: "queued", payload: { issueId } }]);
    expect((await blockerCards()).map(item => [item.subject.id, item.audience.reason])).toEqual([]);
  });
});
