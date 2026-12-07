import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import {
  agents, completionContracts, createDb, heartbeatRuns, issueThreadInteractions, issues, nativeRunFinalizations,
  nativeRunResults, statusDecisions, workAssessments,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";
import { claimNativeReviewExecutionLock, getNativeReviewAssignment } from "./native-review-participant.js";

// A completion review runs as the reviewer and holds the task's execution
// lock; the task stays assigned to the worker whose run asked for the review.
describeEmbeddedPostgres("native restart recovery of a completion review run", () => {
  const environment = nativeRestartFixture();
  const reviewerId = randomUUID();
  const otherWorkerId = randomUUID();
  beforeAll(async () => {
    const db = createDb(environment.current.temporary.connectionString);
    await db.insert(agents).values([reviewerId, otherWorkerId].map((id, index) => ({
      id, companyId: environment.current.companyId, name: index === 0 ? "Reviewer" : "Another worker", role: "engineer",
      status: "active", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {},
    })));
  });

  /** The worker's run moved the task in_progress -> in_review, which created
   * the reviewer's run; a server restart then cut that run mid-conversation. */
  async function cutReviewRun(label: string) {
    const { companyId, agentId: workerId } = environment.current;
    const fixture = await environment.seedRun(`REVIEW-${label}`, undefined, { agentId: reviewerId });
    const { db, issueId, runId } = fixture;
    const sourceRunId = randomUUID(), contractId = randomUUID(), resultId = randomUUID();
    const assessmentId = randomUUID(), decisionId = randomUUID(), interactionId = randomUUID();
    // The database advances the task's status version with the status move.
    const [{ statusVersion }] = await db.update(issues).set({ assigneeAgentId: workerId, status: "in_review", executionRunId: null })
      .where(eq(issues.id, issueId)).returning({ statusVersion: issues.statusVersion });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 90, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "fixture", risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "fixture" });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId: workerId, nativeIssueId: issueId, runtimeMode: "native",
      status: "succeeded", finishedAt: new Date(), completionContractId: contractId, completionContractSha256: contractId });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceRunId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId: sourceRunId, contractId, resultId,
      triggerKind: "native_result", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: statusVersion - 1,
      policyVersion: "fixture", assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId: sourceRunId, assessmentId, decisionVersion: 1,
      policyVersion: "fixture", fromStatus: "in_progress", toStatus: "in_review", reasonCode: "explicit_review",
      decisionJson: { projectedStatusVersion: statusVersion }, decisionDigest: decisionId, applicationState: "applied" });
    await db.update(issues).set({ lastStatusDecisionId: decisionId }).where(eq(issues.id, issueId));
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId, kind: "request_confirmation", sourceRunId,
      addresseeAgentId: reviewerId, createdByAgentId: workerId, effectiveResolverPolicy: "anyone", resolverPolicyProvenance: "explicit",
      payload: { version: 1, prompt: "Review the completed work.", target: { type: "custom", key: "native_completion_review", revisionId: decisionId } } });
    const contextSnapshot = { issueId, wakeReason: "native_completion_review", nativeReviewInteractionId: interactionId,
      nativeReviewDecisionId: decisionId };
    await db.update(heartbeatRuns).set({ contextSnapshot, invocationSource: "automation",
      // The conversation so far was kept.
      runnerProfileJson: { ...fixture.preparedProfile, sessionCheckpoint: { sessionId: fixture.native.normalizedSessionId,
        identity: { companyId, issueId, runId, agentId: reviewerId, sessionId: fixture.native.normalizedSessionId },
        providerSessionId: `provider-${label}`, providerIdentity: { kind: "codex", providerSessionId: `provider-${label}` } } },
    }).where(eq(heartbeatRuns.id, runId));
    // The reviewer's run took the task's lock the way the dispatcher does.
    expect(await claimNativeReviewExecutionLock(db, { companyId, issueId, agentId: reviewerId, runId, contextSnapshot,
      agentNameKey: "reviewer", claimedAt: new Date() })).toBe(true);
    expect(await getNativeReviewAssignment(db, { companyId, issueId, agentId: reviewerId, contextSnapshot,
      actingRunId: runId, issueExecutionRunId: runId })).not.toBeNull();
    // The server that ran it is gone.
    await db.update(nativeRunFinalizations).set({ leaseOwner: "dead-controller", leaseExpiresAt: new Date(Date.now() + 60_000),
      controllerBootId: "dead-controller-boot", controllerHostHash: (await currentControllerProcess()).hostHash,
      controllerPid: 2_000_000_004, controllerProcessStartedAt: new Date("2026-09-04T10:00:00.000Z"), controllerGeneration: 1,
    }).where(eq(nativeRunFinalizations.runId, runId));
    const recover = async () => (await claimNativeRestartRecoveries({ db, controller: environment.current.successor,
      restartKind: "hard", now: new Date(), runIds: [runId] }))[0];
    return { db, issueId, runId, decisionId, interactionId, recover };
  }

  it("resumes a review run cut by a restart, and still refuses one whose task changed after it started", async () => {
    const { agentId: workerId } = environment.current;
    const cut = await cutReviewRun("CUT");
    const recovered = await cut.recover();
    expect(recovered, JSON.stringify(recovered)).toMatchObject({ kind: "resume_dead_runner", runId: cut.runId });
    const [resumed] = await cut.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, cut.runId));
    expect(resumed).toMatchObject({ status: "running", errorCode: null });
    const [task] = await cut.db.select().from(issues).where(eq(issues.id, cut.issueId));
    expect(task).toMatchObject({ status: "in_review", assigneeAgentId: workerId, executionRunId: cut.runId });

    const refused = { kind: "blocked", reason: "task_ownership_or_status_changed" };
    const reassigned = await cutReviewRun("REASSIGNED");
    await reassigned.db.update(issues).set({ assigneeAgentId: otherWorkerId }).where(eq(issues.id, reassigned.issueId));
    expect(await reassigned.recover()).toEqual({ ...refused, runId: reassigned.runId });

    const closed = await cutReviewRun("CLOSED");
    await closed.db.update(issues).set({ status: "done" }).where(eq(issues.id, closed.issueId));
    expect(await closed.recover()).toEqual({ ...refused, runId: closed.runId });

    const movedOn = await cutReviewRun("MOVED-ON");
    await movedOn.db.update(issues).set({ status: "in_progress" })
      .where(eq(issues.id, movedOn.issueId));
    expect(await movedOn.recover()).toEqual({ ...refused, runId: movedOn.runId });

    const answered = await cutReviewRun("ANSWERED");
    await answered.db.update(issueThreadInteractions).set({ status: "rejected", resolvedAt: new Date() })
      .where(eq(issueThreadInteractions.id, answered.interactionId));
    expect(await answered.recover()).toEqual({ ...refused, runId: answered.runId });

    // A second review run for the same pending card now holds the task's lock: the stale first one does not recover.
    const stale = await cutReviewRun("STALE");
    const [staleRun] = await stale.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, stale.runId));
    const secondRunId = randomUUID();
    await stale.db.insert(heartbeatRuns).values({ id: secondRunId, companyId: staleRun!.companyId, agentId: reviewerId,
      nativeIssueId: stale.issueId, runtimeMode: "native", status: "running", contextSnapshot: staleRun!.contextSnapshot });
    await stale.db.update(issues).set({ executionRunId: secondRunId }).where(eq(issues.id, stale.issueId));
    const assignment = { companyId: staleRun!.companyId, issueId: stale.issueId, agentId: reviewerId, contextSnapshot: staleRun!.contextSnapshot };
    expect(await getNativeReviewAssignment(stale.db, { ...assignment, actingRunId: secondRunId, issueExecutionRunId: secondRunId })).not.toBeNull();
    expect(await getNativeReviewAssignment(stale.db, { ...assignment, actingRunId: stale.runId, issueExecutionRunId: secondRunId })).toBeNull();
    expect(await stale.recover()).toEqual({ kind: "blocked", reason: "issue_execution_lock_changed", runId: stale.runId });
    expect((await stale.db.select().from(issues).where(eq(issues.id, stale.issueId)))[0]).toMatchObject({ status: "in_review", executionRunId: secondRunId });
  }, 60_000);
});
