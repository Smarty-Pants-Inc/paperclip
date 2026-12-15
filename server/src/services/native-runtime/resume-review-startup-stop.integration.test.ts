import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issueThreadInteractions, issues,
  nativeRunResults, statusDecisions, workAssessments } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { nativeReviewResumeOffer } from "./resume-native-review.js";

const support = await getEmbeddedPostgresTestSupport();

// A person presses Stop on an agent reviewer's run. A Stop during a turn settles the run as succeeded with its
// personStop, and the card offers Resume review. A Stop before the reviewer's first turn cancels the run at
// startup; the card offered no Resume review then, so the person could only continue the work or approve it.
(support.supported ? describe : describe.skip)("Resume review after a person's Stop", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-resume-review-stop-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A task in review by an agent reviewer whose only run a stop ended in the given shape. */
  async function reviewStopped(stop: "startup_person" | "startup_system" | "turn_person") {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Resume review", issuePrefix: `R${companyId.slice(0, 6)}` });
    const [worker] = await db.insert(agents).values({ companyId, name: "Worker", role: "engineer", adapterType: "process",
      status: "active" }).returning();
    const [reviewer] = await db.insert(agents).values({ companyId, name: "Reviewer", role: "engineer", adapterType: "process",
      status: "active" }).returning();
    const issueId = randomUUID(), sourceRunId = randomUUID(), decisionId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the change", status: "in_progress",
      assigneeAgentId: worker!.id, statusVersion: 4 });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId: worker!.id, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "succeeded", invocationSource: "assignment", triggerDetail: "system",
      completionContractId: contractId, startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt,
      contextSnapshot: { issueId } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceRunId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId: sourceRunId,
      contractId, resultId, triggerKind: "turn_finished", triggerActorCompanyId: companyId,
      priorIssueStatus: "in_progress", priorStatusVersion: 4, policyVersion: "test", assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId: sourceRunId,
      assessmentId, decisionVersion: 1, policyVersion: "test", fromStatus: "in_progress", toStatus: "in_review",
      reasonCode: "completion_review_requested", decisionJson: { projectedStatusVersion: 5 }, decisionDigest: decisionId,
      applicationState: "applied", appliedAt: finishedAt });
    await db.update(issues).set({ status: "in_review", statusVersion: 5, lastStatusDecisionId: decisionId })
      .where((await import("drizzle-orm")).eq(issues.id, issueId));
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "request_confirmation",
      status: "pending", continuationPolicy: "wake_assignee", sourceRunId, addresseeAgentId: reviewer!.id,
      title: "Review the change",
      payload: { version: 1, prompt: "Review the change", target: { type: "custom", key: "native_completion_review", revisionId: decisionId } },
    }).returning();
    const reviewContext = { issueId, nativeReviewInteractionId: card!.id, nativeReviewDecisionId: decisionId };
    const stopped = new Date(finishedAt.getTime() + 20_000);
    const resultJson = stop === "turn_person"
      ? { personStop: { state: "settled", target: "turn" } }
      : {
          stopReason: "cancelled",
          startupCancellation: { errorCode: "cancelled", beforeNativeSelection: false },
          cancellation: requestedRunCancellation(stop === "startup_person" ? { cancelledByUserId: "person-1" } : {},
            stop === "startup_person" ? "Stopped by a person" : "Stopped by the control plane"),
        };
    await db.insert(heartbeatRuns).values({ companyId, agentId: reviewer!.id, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: stop === "turn_person" ? "succeeded" : "cancelled", errorCode: stop === "turn_person" ? null : "cancelled",
      invocationSource: "automation", triggerDetail: "system", startedAt: new Date(stopped.getTime() - 9_000), finishedAt: stopped,
      contextSnapshot: reviewContext, resultJson });
    return { companyId, issueId, interactionId: card!.id };
  }

  it("offers Resume review after a person's Stop before the reviewer's first turn", async () => {
    expect(await nativeReviewResumeOffer(db, await reviewStopped("startup_person"))).not.toBeNull();
  }, 60_000);

  it("still offers Resume review after a person's Stop during a turn (control)", async () => {
    expect(await nativeReviewResumeOffer(db, await reviewStopped("turn_person"))).not.toBeNull();
  }, 60_000);

  it("offers no Resume review for a cancellation the person did not make", async () => {
    expect(await nativeReviewResumeOffer(db, await reviewStopped("startup_system"))).toBeNull();
  }, 60_000);
});
