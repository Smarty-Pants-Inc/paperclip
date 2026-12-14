import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { chatDeliveries, chatGitHubReviews, completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import type { PrpStructuredRunResult, PrpTerminalState } from "@paperclipai/paperclip-runner";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubAutomaticReviewEvent } from "../../services/chat-github-events.js";
import { finalizeNativeRun } from "../../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../../services/native-runtime/paperclip-control-plane-port.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A review run whose only deliverable is a verdict (submit_review) must not end
// "succeeded" while that verdict is still owed. GitHub is faked only at its
// network boundary; the review tools, the control-plane result write and the
// finalizer are the product's own code.
describeEmbeddedPostgres("chat channels: github review run with a verdict still owed", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const { toolReplyFixture } = createGitHubReviewHarness(h, gh);

  const requestedHead = "e".repeat(40);

  /** A run on PR 418 served by a GitHub that reports `currentHead` and
   * `state`. With `automatic`, it was woken by an automatic review request for
   * `requestedHead`; otherwise by a plain mention. */
  async function reviewRun(currentHead: string, state: "open" | "closed" = "open", automatic = true) {
    const f = await toolReplyFixture("github:paperclipai/paperclip:418");
    const [delivery] = await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    const context = githubAutomaticReviewEvent({ action: "synchronize", repository: { id: 97531, full_name: "paperclipai/paperclip" },
      sender: { id: 42, login: "octocat" }, pull_request: { number: 418, title: "Review", body: "", draft: false,
        base: { sha: "a".repeat(40), ref: "master" }, head: { sha: requestedHead }, user: { id: 42, login: "octocat" }, labels: [] } },
    randomUUID())!;
    if (automatic) await db.update(chatDeliveries).set({ normalizedEvent: { ...delivery.normalizedEvent, githubAutomatic: { context } } })
      .where(eq(chatDeliveries.id, delivery.id));
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/pulls/418")) return Response.json({ number: 418, title: "Review", body: null, state, merged: false,
        draft: false, head: { sha: currentHead }, base: { sha: "a".repeat(40), ref: "master" },
        user: { id: 42, login: "octocat", type: "User" }, labels: [] });
      if (url.includes("/pulls/418/files")) return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method) return Response.json({ id: 419, html_url: "https://github.com/checks/419" });
      return undefined;
    });
    const issueId = f.session.issueId!;
    const contractId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID(), contractSha256 = `contract-${f.run.id}`;
    await db.insert(completionContracts).values({ id: contractId, companyId: f.companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low",
      completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Review the pull request", criteria: [{ id: "objective", requirement: "Review the pull request" }] },
      canonicalSha256: contractSha256, createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ nativeIssueId: issueId, startedAt: new Date(), completionContractId: contractId,
      completionContractSha256: contractSha256, nativeSessionId: sessionId, runnerInstanceId: runnerId })
      .where(eq(heartbeatRuns.id, f.run.id));
    await db.update(issues).set({ status: "in_progress", executionRunId: f.run.id }).where(eq(issues.id, issueId));
    const review = githubChatReviewService(db, f.providerFetch);
    /** The provider turn ends: the runner reports a completed turn with this
     * result through the real control-plane port, then the run is finalized. */
    async function endTurn(result: PrpStructuredRunResult, terminal: PrpTerminalState) {
      const identity = { companyId: f.companyId, agentId: f.assignedAgentId, issueId, runId: f.run.id };
      const port = new PaperclipControlPlanePort(db, { ...identity, sessionId, completionContractId: contractId,
        completionContractSha256: contractSha256, sourceInstanceId: runnerId, controlPlaneSourceInstanceId: randomUUID() });
      await port.openRun({ identity: { ...identity, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
      await port.completeRun({ result, terminal, callerResultId: randomUUID() });
      await finalizeNativeRun({ db, runId: f.run.id, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
      return run!;
    }
    const reviews = () => db.select().from(chatGitHubReviews)
      .where(and(eq(chatGitHubReviews.endpointId, f.endpoint.id), eq(chatGitHubReviews.runId, f.run.id)));
    return { ...f, review, endTurn, reviews };
  }

  const doneWithoutVerdict: PrpStructuredRunResult = { ...CONTROL_PLANE_CONFORMANCE_RESULT,
    summary: "Saved the review as PR-418-review.md on the task." };
  const blockedWithoutVerdict: PrpStructuredRunResult = { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "blocked",
    summary: "Could not run the tests in this environment.",
    completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, objectiveSatisfied: false,
      criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
      remainingWork: [{ description: "Submit the review", blocksCompletion: true }] },
    evidence: [], verification: [],
    blocker: { owner: { kind: "system", name: "execution environment" }, scope: "task_wide", reasonCode: "environment_unavailable",
      unblockAction: "Provide an environment that can run the tests." } };

  it.each([
    ["done", doneWithoutVerdict, CONTROL_PLANE_CONFORMANCE_TERMINAL],
    ["blocked", blockedWithoutVerdict, { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "blocked" as const }],
  ] as const)("does not record a run that began the review of the current head and ended %s without submit_review as succeeded",
    async (_disposition, result, terminal) => {
      const f = await reviewRun(requestedHead);
      await f.review.execute(f.session, "begin_review", { reviewedCommit: requestedHead });
      expect(await f.reviews()).toEqual([expect.objectContaining({ headSha: requestedHead, assessment: null })]);
      const run = await f.endTurn(result, terminal as PrpTerminalState);
      // The verdict is still owed: the requested head is the open PR's head,
      // it has no assessment, and the server never refused the review.
      expect(run).toMatchObject({ status: "failed", errorCode: "github_review_verdict_missing",
        error: `The review of paperclipai/paperclip#418 at eeeeeee ended without a verdict: submit_review was not completed.` });
    }, 60_000);

  it("does not record a run that began a requested review from a mention and ended without submit_review as succeeded", async () => {
    const f = await reviewRun(requestedHead, "open", false);
    await f.review.execute(f.session, "begin_review", { reviewedCommit: requestedHead });
    expect(await f.endTurn(doneWithoutVerdict, CONTROL_PLANE_CONFORMANCE_TERMINAL))
      .toMatchObject({ status: "failed", errorCode: "github_review_verdict_missing" });
  }, 60_000);

  it.each([
    ["superseded_head", "f".repeat(40), "open"],
    ["pull_closed", requestedHead, "closed"],
  ] as const)("keeps a run the server stopped (%s) succeeded, with the reason it was stopped", async (reason, currentHead, state) => {
    const f = await reviewRun(currentHead, state);
    await expect(f.review.execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded" } });
    const run = await f.endTurn({ ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: "Stopped as asked." },
      CONTROL_PLANE_CONFORMANCE_TERMINAL);
    expect(run).toMatchObject({ status: "succeeded", errorCode: null });
    expect(run.resultJson?.githubReviewStop).toEqual({ reasonCode: "github_review_superseded", reason,
      requestedCommit: requestedHead, currentCommit: currentHead });
  }, 60_000);

  it("keeps a run that submitted its verdict succeeded", async () => {
    const f = await reviewRun(requestedHead);
    await f.review.execute(f.session, "begin_review", { reviewedCommit: requestedHead });
    await f.review.execute(f.session, "submit_review", { reviewedCommit: requestedHead, score: 3, complete: true,
      summary: "Advisory review", rationale: "Reviewed the file",
      coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] }, findings: [] }, "verdict");
    expect((await f.reviews())[0]?.assessment).toMatchObject({ score: 3 });
    expect(await f.endTurn(CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL))
      .toMatchObject({ status: "succeeded", errorCode: null });
  }, 90_000);

  it("keeps a mention reply that was never asked for a review succeeded", async () => {
    const f = await reviewRun(requestedHead, "open", false);
    expect(await f.endTurn(CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL))
      .toMatchObject({ status: "succeeded", errorCode: null });
  }, 60_000);
});
