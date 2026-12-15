import { randomUUID } from "node:crypto";
import { and, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issueRecoveryActions, issueThreadInteractions, issues,
  nativeRunFinalizations, statusDecisions, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { NativeRunCoordinatorStore } from "./native-run-coordinator-store.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";

/**
 * #26810: an agent reviewer sends the work back; the worker's next turn ends
 * without its finish call (the tool failed), so the runner proposes its own
 * no-finish result built only from the agent's last message. That result must
 * not close the task while the latest completion review is the rejection.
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
  const issue = async (issueId: string) => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
  const decisionOf = async (runId: string) => {
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return (await db.select().from(statusDecisions).where(eq(statusDecisions.id, coordinator!.decisionId!)))[0]!;
  };
  const reviews = (issueId: string) => db.select().from(issueThreadInteractions)
    .where(eq(issueThreadInteractions.issueId, issueId)).orderBy(desc(issueThreadInteractions.createdAt));

  async function fixture() {
    const companyId = randomUUID(), workerId = randomUUID(), reviewerId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Rejected review fixture", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values([
      { id: workerId, companyId, name: "Worker", adapterType: "paperclip_runner" },
      { id: reviewerId, companyId, name: "Reviewer", adapterType: "paperclip_runner" },
    ]);
    await db.insert(issues).values({ id: issueId, companyId, title: "Draft one line for internal review", status: "in_progress",
      assigneeAgentId: workerId, responsibleUserId: "person-1",
      description: "Draft the line and request its completion review from the reviewer agent." });
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: REVISION, objective: "Draft the line", criteria: [{ id: "objective", requirement: "Complete the task" }] },
      canonicalSha256: `rejected-review-${issueId}`, createdByActorType: "system", createdByActorId: "test" }).returning();
    return { companyId, workerId, reviewerId, issueId, contract: contract! };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;

  /** One worker turn: the run holds the task, reports its result, and the finalizer settles it. */
  async function workerTurn(f: Fixture, result: Record<string, unknown>, disposition: string) {
    const runId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.workerId, nativeIssueId: f.issueId,
      nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: f.contract.id,
      completionContractSha256: f.contract.canonicalSha256, status: "running", runtimeMode: "native",
      contextSnapshot: { issueId: f.issueId, source: "issue.comment" } });
    await db.update(issues).set({ status: "in_progress", executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, f.issueId));
    const port = new NativeRunCoordinatorStore(db, { companyId: f.companyId, issueId: f.issueId, runId, agentId: f.workerId,
      normalizedSessionId: sessionId, runnerSourceInstanceId: runnerId, completionContractId: f.contract.id,
      completionContractSha256: f.contract.canonicalSha256, completionContractRevision: REVISION, completionContractCriterionIds: ["objective"] });
    await port.completeRun({ result: result as never, turnId: `turn-${runId}`,
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed",
        reportedWorkDisposition: disposition as never } });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    return runId;
  }

  /** The worker's finish call asking the reviewer agent for its completion review (the record's first worker run). */
  const requestReview = (f: Fixture, line: string) => workerTurn(f, {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "needs_review", summary: line,
    completionClaim: { contractRevision: REVISION, objectiveSatisfied: true,
      criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [`task:${f.issueId}`] }], remainingWork: [] },
    evidence: [{ ref: `task:${f.issueId}` }], verification: [], artifacts: [],
    attentionRequests: [{ kind: "review", ownerClass: "agent", targetAgentId: f.reviewerId,
      summary: "Accept only if the line contains the exact word REVISED. Otherwise reject: Add the word REVISED." }],
  }, "needs_review");

  /** The runner's own result for a turn that ended without any finish call (shape of run d609a75a's proposal). */
  const noFinishTurn = (f: Fixture) => workerTurn(f, {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
    summary: "REVISED line. I couldn't resubmit the review: paperclip_finish failed. The updated line has not been submitted for review.",
    completionClaim: { contractRevision: REVISION, objectiveSatisfied: true,
      criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: ["provider:pi_rpc:agent-message"] }], remainingWork: [] },
    evidence: [{ ref: "provider:pi_rpc:agent-message" }], verification: [], attentionRequests: [], artifacts: [],
  }, "done");

  async function latestPendingReview(f: Fixture) {
    const [review] = await reviews(f.issueId);
    expect(review).toMatchObject({ status: "pending", addresseeAgentId: f.reviewerId,
      payload: expect.objectContaining({ target: expect.objectContaining({ key: "native_completion_review" }) }) });
    return review!;
  }

  async function reject(f: Fixture) {
    const review = await latestPendingReview(f);
    await issueThreadInteractionService(db).rejectInteraction({ id: f.issueId, companyId: f.companyId, status: "in_review" },
      review.id, { reason: "Add the word REVISED to the line." }, { userId: "person-1" });
    expect((await reviews(f.issueId))[0]).toMatchObject({ id: review.id, status: "rejected" });
  }

  it("keeps the task open when the turn after a send-back ends without resubmitting", async () => {
    const f = await fixture();
    await requestReview(f, "Preview copy updated.");
    expect((await issue(f.issueId)).status).toBe("in_review");
    await reject(f);

    const runId = await noFinishTurn(f);

    const decision = await decisionOf(runId);
    expect({ status: (await issue(f.issueId)).status, reasonCode: decision.reasonCode })
      .toEqual({ status: "in_progress", reasonCode: "native_review_rejected_not_resubmitted" });
    // No second review was invented; the rejection stays the latest review.
    expect((await reviews(f.issueId)).map(review => review.status)).toEqual(["rejected"]);
    // The worker is told, through a recovery the server owns, to request the review again.
    const [recovery] = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.cause, "native_review_rejected_not_resubmitted")));
    expect(recovery).toMatchObject({ ownerAgentId: f.workerId, nextAction: expect.stringContaining("request the same completion review again") });
  });

  it("still closes the task when the revision is resubmitted and the second review accepts it", async () => {
    const f = await fixture();
    await requestReview(f, "Preview copy updated.");
    await reject(f);
    await requestReview(f, "REVISED Preview copy updated.");
    expect((await issue(f.issueId)).status).toBe("in_review");
    const second = await latestPendingReview(f);

    await issueThreadInteractionService(db).acceptInteraction(
      { id: f.issueId, companyId: f.companyId, projectId: null, goalId: null, status: "in_review" },
      second.id, {}, { userId: "person-1" });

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
    const runId = await workerTurn(f, {
      schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "REVISED Preview copy updated.",
      completionClaim: { contractRevision: REVISION, objectiveSatisfied: true,
        criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [`task:${f.issueId}`] }], remainingWork: [] },
      evidence: [{ ref: `task:${f.issueId}` }], verification: [], attentionRequests: [], artifacts: [],
    }, "done");
    expect((await issue(f.issueId)).status).toBe("done");
    expect((await decisionOf(runId)).reasonCode).toBe("completion_claim_policy_accepted");
  });
});
