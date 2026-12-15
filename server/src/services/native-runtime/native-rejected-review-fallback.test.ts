import { randomUUID } from "node:crypto";
import { and, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, companyMemberships, completionContracts, createDb, heartbeatRuns, issueExecutionDecisions, issueThreadInteractions,
  issues, nativeRunFinalizations, statusDecisions, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { createRunDispatch } from "../../modules/run-dispatch/index.js";
import { attentionService } from "../attention.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { NativeRunCoordinatorStore } from "./native-run-coordinator-store.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";

/**
 * An agent reviewer sends the work back; the worker's next turn ends without
 * its finish call (the tool failed), so the runner proposes its own no-finish
 * result built only from the agent's last message. That result must not close
 * the task while the latest completion review is a send-back, and the worker
 * must be asked again to resubmit.
 */
const external = resolveExternalTestDatabaseUrl("PAPERCLIP_NATIVE_REJECTED_REVIEW_TEST_DATABASE_URL");
const support = external ? { supported: true } : await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a rejected completion review and a no-finish result", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    if (!external) database = await startEmbeddedPostgresTestDatabase("native-rejected-review-");
    db = createDb(external ?? database!.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  const REVISION = "3";
  const PERSON = "person-1";
  const issue = async (issueId: string) => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
  const decisionOf = async (runId: string) => {
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return (await db.select().from(statusDecisions).where(eq(statusDecisions.id, coordinator!.decisionId!)))[0]!;
  };
  const reviews = (issueId: string) => db.select().from(issueThreadInteractions)
    .where(eq(issueThreadInteractions.issueId, issueId)).orderBy(desc(issueThreadInteractions.createdAt), desc(issueThreadInteractions.id));
  const continuationsOf = (f: Fixture, runId: string) => db.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.retryOfRunId, runId)));

  async function fixture(options: { reviewStage?: boolean } = {}) {
    const companyId = randomUUID(), workerId = randomUUID(), reviewerId = randomUUID(), secondReviewerId = randomUUID();
    const stageReviewerId = randomUUID(), stageId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Rejected review fixture", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values([
      { id: workerId, companyId, name: "Worker", adapterType: "paperclip_runner" },
      { id: reviewerId, companyId, name: "Reviewer", adapterType: "paperclip_runner" },
      { id: secondReviewerId, companyId, name: "Second reviewer", adapterType: "paperclip_runner" },
      { id: stageReviewerId, companyId, name: "Stage reviewer", adapterType: "paperclip_runner" },
    ]);
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "member" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Draft one line for internal review", status: "in_progress",
      assigneeAgentId: workerId, createdByUserId: PERSON, responsibleUserId: PERSON,
      description: "Draft the line and request its completion review from the reviewer agent.",
      ...(options.reviewStage ? { executionPolicy: { mode: "normal", commentRequired: true,
        stages: [{ id: stageId, type: "review", approvalsNeeded: 1, participants: [{ id: randomUUID(), type: "agent", agentId: stageReviewerId }] }] } } : {}) });
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: REVISION, objective: "Draft the line", criteria: [{ id: "objective", requirement: "Complete the task" }] },
      canonicalSha256: `rejected-review-${issueId}`, createdByActorType: "system", createdByActorId: "test" }).returning();
    return { companyId, workerId, reviewerId, secondReviewerId, stageReviewerId, stageId, issueId, contract: contract! };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;
  type Turn = { runId?: string; agentId?: string; status?: "in_progress" | "in_review"; beforeComplete?: (runId: string) => Promise<void> };

  /** One agent turn: the run holds the task, reports its result, and the finalizer settles it. An existing run (a
   * continuation the server queued) is started in place. */
  async function workerTurn(f: Fixture, result: Record<string, unknown>, disposition: string, turn: Turn = {}) {
    const runId = turn.runId ?? randomUUID(), agentId = turn.agentId ?? f.workerId, sessionId = randomUUID(), runnerId = randomUUID();
    const native = { nativeIssueId: f.issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: f.contract.id,
      completionContractSha256: f.contract.canonicalSha256, status: "running", runtimeMode: "native" };
    if (turn.runId) await db.update(heartbeatRuns).set(native).where(eq(heartbeatRuns.id, runId));
    else await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId, ...native,
      contextSnapshot: { issueId: f.issueId, source: "issue.comment" } });
    await db.update(issues).set({ status: turn.status ?? "in_progress", executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, f.issueId));
    await turn.beforeComplete?.(runId);
    const port = new NativeRunCoordinatorStore(db, { companyId: f.companyId, issueId: f.issueId, runId, agentId,
      normalizedSessionId: sessionId, runnerSourceInstanceId: runnerId, completionContractId: f.contract.id,
      completionContractSha256: f.contract.canonicalSha256, completionContractRevision: REVISION, completionContractCriterionIds: ["objective"] });
    await port.completeRun({ result: result as never, turnId: `turn-${runId}`,
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed",
        reportedWorkDisposition: disposition as never } });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    return runId;
  }

  const finished = (f: Fixture) => ({ contractRevision: REVISION, objectiveSatisfied: true,
    criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [`task:${f.issueId}`] }], remainingWork: [] });

  /** The worker's finish call asking reviewer agents for the completion review. */
  const requestReview = (f: Fixture, line: string, reviewerIds = [f.reviewerId], turn: Turn = {}) => workerTurn(f, {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "needs_review", summary: line, completionClaim: finished(f),
    evidence: [{ ref: `task:${f.issueId}` }], verification: [], artifacts: [],
    attentionRequests: reviewerIds.map(targetAgentId => ({ kind: "review", ownerClass: "agent", targetAgentId,
      summary: "Accept only if the line contains the exact word REVISED. Otherwise reject: Add the word REVISED." })),
  }, "needs_review", turn);

  /** The worker's explicit finish call reporting done. */
  const explicitDone = (f: Fixture, line: string) => workerTurn(f, {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: line, completionClaim: finished(f),
    evidence: [{ ref: `task:${f.issueId}` }], verification: [], attentionRequests: [], artifacts: [],
  }, "done");

  /** The runner's own result for a turn that ended without any finish call (the shape of the incident run's proposal). */
  const noFinishTurn = (f: Fixture, turn: Turn = {}) => workerTurn(f, {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
    summary: "REVISED line. I couldn't resubmit the review: paperclip_finish failed. The updated line has not been submitted for review.",
    completionClaim: { contractRevision: REVISION, objectiveSatisfied: true,
      criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: ["provider:pi_rpc:agent-message"] }], remainingWork: [] },
    evidence: [{ ref: "provider:pi_rpc:agent-message" }], verification: [], attentionRequests: [], artifacts: [],
  }, "done", turn);

  async function pendingReviews(f: Fixture) {
    const pending = (await reviews(f.issueId)).filter(review => review.status === "pending");
    for (const review of pending) expect(review).toMatchObject({
      payload: expect.objectContaining({ target: expect.objectContaining({ key: "native_completion_review" }) }) });
    return pending;
  }

  const rejectCard = (f: Fixture, id: string) => issueThreadInteractionService(db).rejectInteraction(
    { id: f.issueId, companyId: f.companyId, status: "in_review" }, id, { reason: "Add the word REVISED to the line." }, { userId: PERSON });
  const acceptCard = (f: Fixture, id: string) => issueThreadInteractionService(db).acceptInteraction(
    { id: f.issueId, companyId: f.companyId, projectId: null, goalId: null, status: "in_review" }, id, {}, { userId: PERSON });

  async function reject(f: Fixture) {
    const [review] = await pendingReviews(f);
    expect(review).toMatchObject({ addresseeAgentId: f.reviewerId });
    await rejectCard(f, review!.id);
    expect((await reviews(f.issueId))[0]).toMatchObject({ id: review!.id, status: "rejected" });
  }

  /** A send-back, then a no-finish turn: the task stays open and the worker gets exactly one continuation. */
  async function sendBackThenNoFinish(f: Fixture) {
    await requestReview(f, "Preview copy updated.");
    expect((await issue(f.issueId)).status).toBe("in_review");
    await reject(f);
    const runId = await noFinishTurn(f);
    expect({ status: (await issue(f.issueId)).status, reasonCode: (await decisionOf(runId)).reasonCode })
      .toEqual({ status: "in_progress", reasonCode: "native_review_rejected_not_resubmitted" });
    return runId;
  }

  it("keeps the task open and wakes the worker once to resubmit; the resubmitted review then closes it", async () => {
    const f = await fixture();
    const runId = await sendBackThenNoFinish(f);
    // No second review was invented; the rejection stays the latest review.
    expect((await reviews(f.issueId)).map(review => review.status)).toEqual(["rejected"]);

    // The worker is woken: one continuation of this run, for the worker, carrying the resubmit instruction.
    const [continuation, ...extra] = await continuationsOf(f, runId);
    expect(extra).toEqual([]);
    expect(continuation).toMatchObject({ agentId: f.workerId, status: "scheduled_retry",
      scheduledRetryReason: "native_recovery_continuation", scheduledRetryAttempt: 1,
      contextSnapshot: expect.objectContaining({ issueId: f.issueId, retryOfRunId: runId,
        livenessContinuationInstruction: expect.stringContaining("request the same completion review again") }) });
    // Settling the same run again adds no second continuation.
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    expect(await continuationsOf(f, runId)).toHaveLength(1);
    // The dispatcher's own gate admits it to the queued run pool when it is due.
    const promoted = await createRunDispatch(db).promoteScheduledRetry({
      runId: continuation!.id, companyId: f.companyId, now: continuation!.scheduledRetryAt! });
    expect(promoted.outcome).toBe("promoted");
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, continuation!.id)))[0]!.status).toBe("queued");

    // That continuation resubmits; the reviewer accepts; the task closes.
    await requestReview(f, "REVISED Preview copy updated.", [f.reviewerId], { runId: continuation!.id });
    expect((await issue(f.issueId)).status).toBe("in_review");
    const [second] = await pendingReviews(f);
    await acceptCard(f, second!.id);
    expect((await issue(f.issueId)).status).toBe("done");
  });

  it("hands the task to a person when the continuation also ends without resubmitting", async () => {
    const f = await fixture();
    const runId = await sendBackThenNoFinish(f);
    const [continuation] = await continuationsOf(f, runId);
    await createRunDispatch(db).promoteScheduledRetry({ runId: continuation!.id, companyId: f.companyId, now: continuation!.scheduledRetryAt! });

    const again = await noFinishTurn(f, { runId: continuation!.id });

    expect(await continuationsOf(f, again)).toEqual([]);
    expect(await issue(f.issueId)).toMatchObject({ status: "blocked",
      unblockDescriptor: { owner: "board", action: expect.stringContaining("Ask the worker to request the same completion review again") } });
    expect((await decisionOf(again)).reasonCode).toBe("native_review_rejected_not_resubmitted");
    const mine = await attentionService(db).list(f.companyId, { userId: PERSON, view: "mine" });
    expect(mine.items).toEqual(expect.arrayContaining([expect.objectContaining({ subject: expect.objectContaining({ id: f.issueId }) })]));
  });

  it("keeps the task open when one of two reviewers of the same submission sent it back", async () => {
    const f = await fixture();
    await requestReview(f, "Preview copy updated.", [f.reviewerId, f.secondReviewerId]);
    // Both cards belong to one submission. The one that sorts first by (createdAt, id) accepts; the other rejects.
    const [first, second, ...rest] = await pendingReviews(f);
    expect(rest).toEqual([]);
    expect(first!.payload).toMatchObject({ target: { revisionId: (second!.payload as { target: { revisionId: string } }).target.revisionId } });
    await acceptCard(f, first!.id);
    await rejectCard(f, second!.id);
    expect((await reviews(f.issueId)).map(review => review.status)).toEqual(["accepted", "rejected"]);

    const runId = await noFinishTurn(f);

    expect({ status: (await issue(f.issueId)).status, reasonCode: (await decisionOf(runId)).reasonCode })
      .toEqual({ status: "in_progress", reasonCode: "native_review_rejected_not_resubmitted" });
  });

  it("closes the task on a final-stage approval whose own finish failed, after an earlier send-back", async () => {
    const f = await fixture({ reviewStage: true });
    // A review before the work is finished, sent back.
    await workerTurn(f, { schema: "paperclip.run_result.v1", reportedWorkDisposition: "needs_review", summary: "Layout drafted.",
      completionClaim: { contractRevision: REVISION, objectiveSatisfied: false,
        criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
        remainingWork: [{ description: "Write the line after the layout review", blocksCompletion: true }] },
      evidence: [], verification: [], artifacts: [],
      attentionRequests: [{ kind: "review", ownerClass: "agent", targetAgentId: f.reviewerId, summary: "Review the layout first." }] }, "needs_review");
    await reject(f);
    // The worker revises and finishes; the configured review stage starts with its own reviewer.
    await explicitDone(f, "REVISED Preview copy updated.");
    expect(await issue(f.issueId)).toMatchObject({ status: "in_review", assigneeAgentId: f.stageReviewerId,
      executionState: expect.objectContaining({ status: "pending", currentStageId: f.stageId }) });

    // The stage reviewer records its approval (the issue route's write for a deferred final-stage approval), then its
    // own finish fails, so the runner reports its no-finish result.
    const runId = await noFinishTurn(f, { agentId: f.stageReviewerId, status: "in_review", beforeComplete: async id => {
      const decisionId = randomUUID(), pending = (await issue(f.issueId)).executionState as Record<string, unknown>;
      await db.insert(issueExecutionDecisions).values({ id: decisionId, companyId: f.companyId, issueId: f.issueId, stageId: f.stageId,
        stageType: "review", actorAgentId: f.stageReviewerId, outcome: "approved", body: "Approved.", createdByRunId: id });
      await db.update(issues).set({ executionState: { ...pending, status: "completed", completedStageIds: [f.stageId],
        lastDecisionId: decisionId, lastDecisionOutcome: "approved" } }).where(eq(issues.id, f.issueId));
    } });

    expect({ status: (await issue(f.issueId)).status, reasonCode: (await decisionOf(runId)).reasonCode })
      .toEqual({ status: "done", reasonCode: "completion_claim_policy_accepted" });
    expect(await continuationsOf(f, runId)).toEqual([]);
  });

  it("still closes the task when the revision is resubmitted and the second review accepts it", async () => {
    const f = await fixture();
    await requestReview(f, "Preview copy updated.");
    await reject(f);
    await requestReview(f, "REVISED Preview copy updated.");
    expect((await issue(f.issueId)).status).toBe("in_review");
    const [second] = await pendingReviews(f);
    await acceptCard(f, second!.id);
    expect((await issue(f.issueId)).status).toBe("done");
  });

  it("still closes a task with no completion review on the runner's no-finish completion claim", async () => {
    const f = await fixture();
    const runId = await noFinishTurn(f);
    expect((await issue(f.issueId)).status).toBe("done");
    expect((await decisionOf(runId)).reasonCode).toBe("completion_claim_policy_accepted");
  });

  it("leaves the agent's own explicit done after a send-back to the completion claim policy", async () => {
    const f = await fixture();
    await requestReview(f, "Preview copy updated.");
    await reject(f);
    const runId = await explicitDone(f, "REVISED Preview copy updated.");
    expect((await issue(f.issueId)).status).toBe("done");
    expect((await decisionOf(runId)).reasonCode).toBe("completion_claim_policy_accepted");
  });
});
