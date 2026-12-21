import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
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
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

export function createLastBlockerContext(h: ReturnType<typeof createAttentionServiceHarness>) {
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
  return { h, userId, reason, childReport, nativeDecision, fixture, waitForRowWaiter, queuedRemoval };
}

export function describeLastBlockerRemoval(cases: (ctx: ReturnType<typeof createLastBlockerContext>) => void) {
  describeAttentionEmbeddedPostgres("removing the last dependency of a blocked task", () => {
    const h = createAttentionServiceHarness();
    cases(createLastBlockerContext(h));
  });
}
