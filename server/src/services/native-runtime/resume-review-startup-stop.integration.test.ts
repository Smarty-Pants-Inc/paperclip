import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, companyMemberships, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueThreadInteractions, issues,
  nativeRunResults, statusDecisions, workAssessments } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { nativeReviewResumeOffer, resumeNativeReview } from "./resume-native-review.js";

const support = await getEmbeddedPostgresTestSupport();

// A person presses Stop on an agent reviewer's run. A Stop during a turn settles the run as succeeded with its
// personStop, and the card offers Resume review. A Stop before the reviewer's first turn cancels the run at
// startup; the card offered no Resume review then, so the person could only continue the work or approve it.
// Who may resume is not changed: the card's own permission check decides, as for a Stop during a turn.
// This proof runs on real Postgres; it fails rather than skips where Postgres is unavailable.
describe("Resume review after a person's Stop", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    if (!support.supported) throw new Error(`Embedded Postgres is required: ${support.reason ?? "unsupported"}`);
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-resume-review-stop-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A task in review by an agent reviewer whose only run a stop ended in the given shape. */
  async function reviewStopped(stop: "startup_person" | "startup_system" | "turn_person" | "pause" | "queued_message" | "after_dispatch"
    | "single_process_startup" | "single_process_unconfirmed" | "dispatched_startup" | "turn_recorded") {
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
    const press = (target: string, userId = "person-1", attemptId: string | null = null, at = stopped) => ({ pressId: randomUUID(),
      userId, pressedAt: at.toISOString(), requestId: null, target, attemptId });
    const startupCancelled = { stopReason: "cancelled", startupCancellation: { errorCode: "cancelled", beforeNativeSelection: false } };
    const resultJson = stop === "single_process_startup"
      // One process (routed Stop delivery off): the route's Stop mark beside the startup cancellation, no press.
      ? { ...{ stopReason: "cancelled", startupCancellation: { errorCode: "cancelled", beforeNativeSelection: false } },
          personStop: { requestedAt: stopped.toISOString(), userId: "person-1" },
          cancellation: requestedRunCancellation({ cancelledByUserId: "person-1" }, "Stopped by a person") }
      // One process, but the interrupt of a live turn was not confirmed and the run was cancelled instead: the mark has
      // released its claim (an empty pending) beside the startup cancellation. That is no Stop before the first turn.
      : stop === "single_process_unconfirmed" ? { ...startupCancelled,
          personStop: { requestedAt: stopped.toISOString(), userId: "person-1", pending: [] },
          cancellation: requestedRunCancellation({ cancelledByUserId: "person-1" }, "Stopped by a person") }
      // A startup press on a run whose first turn was already dispatched, and one that recorded a turn event.
      : stop === "dispatched_startup" ? { ...startupCancelled, firstTurnDispatchCommitted: true, personStopPresses: [press("startup")],
          cancellation: requestedRunCancellation({ cancelledByUserId: "person-1" }, "Stopped by a person") }
      : stop === "turn_recorded" ? { ...startupCancelled, personStopPresses: [press("startup")],
          cancellation: requestedRunCancellation({ cancelledByUserId: "person-1" }, "Stopped by a person") }
      : stop === "turn_person"
      // A Stop during a turn, as admitPersonStop records it: the mark and the person's turn press.
      ? { personStop: { state: "settled", requestedAt: stopped.toISOString(), userId: "person-1" }, personStopPresses: [press("turn")] }
      // The Stop path's own record of a press before the first turn (native-person-stop-delivery.ts settleStartupStop).
      : stop === "startup_person" ? { ...startupCancelled, personStopPresses: [press("startup")],
          cancellation: requestedRunCancellation({ cancelledByUserId: "person-1" }, "Stopped by a person") }
      // A subtree pause cancels as the user who paused, with no Stop press.
      : stop === "pause" ? { ...startupCancelled, cancellation: requestedRunCancellation({ cancelledByUserId: "person-1" }, "Paused") }
      : stop === "queued_message" ? { ...startupCancelled,
          cancellation: requestedRunCancellation({ cancelledByUserId: "person-1", queuedCommentInterruptQueueId: randomUUID() }, "Sent now") }
      // A Stop pressed after dispatch, against a turn, that ended in a cancellation.
      : stop === "after_dispatch" ? { stopReason: "cancelled", personStopPresses: [press("turn")],
          cancellation: requestedRunCancellation({ cancelledByUserId: "person-1" }, "Stopped by a person") }
      : { ...startupCancelled, cancellation: requestedRunCancellation({}, "Stopped by the control plane") };
    const reviewRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: reviewRunId, companyId, agentId: reviewer!.id, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: stop === "turn_person" ? "succeeded" : "cancelled",
      errorCode: stop === "turn_person" ? null : "cancelled",
      invocationSource: "automation", triggerDetail: "system", startedAt: new Date(stopped.getTime() - 9_000), finishedAt: stopped,
      contextSnapshot: reviewContext, resultJson });
    if (stop === "turn_recorded") await db.insert(heartbeatRunEvents).values({ companyId, runId: reviewRunId, agentId: reviewer!.id,
      seq: 1, eventType: "turn.started" });
    return { companyId, issueId, interactionId: card!.id };
  }

  const offerFor = async (stop: Parameters<typeof reviewStopped>[0]) => nativeReviewResumeOffer(db, await reviewStopped(stop));

  it("offers Resume review after a person's Stop before the reviewer's first turn", async () => {
    expect(await offerFor("startup_person")).not.toBeNull();
  }, 60_000);

  it("still offers Resume review after a person's Stop during a turn (control)", async () => {
    expect(await offerFor("turn_person")).not.toBeNull();
  }, 60_000);

  // Only the Stop path's own record of a Stop before the first turn counts; a cancellation with any other origin does not.
  it("offers Resume review after a single-process startup Stop, which records the Stop mark but no press", async () => {
    expect(await offerFor("single_process_startup")).not.toBeNull();
  }, 60_000);

  it.each(["startup_system", "pause", "queued_message", "after_dispatch", "single_process_unconfirmed", "dispatched_startup", "turn_recorded"] as const)(
    "offers no Resume review for a run that %s ended", async stop => {
      expect(await offerFor(stop)).toBeNull();
    }, 60_000);

  it("resumes a review stopped before the first turn once, and not again", async () => {
    const review = await reviewStopped("startup_person");
    const first = await resumeNativeReview(db, review);
    expect(first).toMatchObject({ wakeId: expect.any(String) });
    expect(await resumeNativeReview(db, review)).toEqual(first);
  }, 60_000);

  // The card as a signed-in board member sees it, and the Resume action, through the real issue routes. Who may resume
  // is the card's own permission check, as for a Stop during a turn: any member who may act on the card.
  it("shows and runs Resume review to a member who may act on the card, and not after their access is revoked", async () => {
    const review = await reviewStopped("startup_person");
    for (const userId of ["person-1", "person-2"]) await db.insert(companyMemberships).values({ companyId: review.companyId,
      principalType: "user", principalId: userId, status: "active", membershipRole: "member" });
    const app = (userId: string, companyIds: string[]) => {
      const server = express();
      server.use(express.json());
      server.use((req, _res, next) => {
        req.actor = { type: "board", userId, companyIds, isInstanceAdmin: false, source: "session" };
        next();
      });
      server.use("/api", issueRoutes(db, {} as any));
      server.use(errorHandler);
      return server;
    };
    const card = async (userId: string, companyIds = [review.companyId]) => {
      const response = await request(app(userId, companyIds)).get(`/api/issues/${review.issueId}/interactions`);
      return { status: response.status, card: Array.isArray(response.body)
        ? response.body.find((row: { id: string }) => row.id === review.interactionId) : undefined };
    };
    expect((await card("person-1")).card).toMatchObject({ canResumeReview: true });
    expect((await card("person-2")).card).toMatchObject({ canResumeReview: true });
    // Access revoked: the member neither sees the offer nor can resume.
    await db.delete(companyMemberships).where((await import("drizzle-orm")).eq(companyMemberships.principalId, "person-1"));
    const revoked = await card("person-1", []);
    expect(revoked.card?.canResumeReview ?? false).toBe(false);
    const action = await request(app("person-1", []))
      .post(`/api/issues/${review.issueId}/interactions/${review.interactionId}/resume_review`).send({});
    expect(action.status).toBeGreaterThanOrEqual(400);
    const allowed = await request(app("person-2", [review.companyId]))
      .post(`/api/issues/${review.issueId}/interactions/${review.interactionId}/resume_review`).send({});
    expect(allowed.status, JSON.stringify(allowed.body)).toBeLessThan(300);
  }, 60_000);
});
