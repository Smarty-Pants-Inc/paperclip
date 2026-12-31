import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agentWakeupRequests, heartbeatRuns } from "@paperclipai/db";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// The check of a pull request's review whose model refused it: open while another run goes on with it, and then in plain words.
describeEmbeddedPostgres("chat channels: github review check after a refused review", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const { reviewCheckWorkerFixture } = createGitHubReviewHarness(h, createGitHubHarness(h));
  const REFUSED = { finalizationReasonCode: "provider_policy_refusal" }, WENT_ON = { finalizationReasonCode: "run_failed_partial_evidence_preserved" };
  type Fixture = Awaited<ReturnType<typeof reviewCheckWorkerFixture>>;
  type Write = { status: string; output: { title: string; summary: string } };

  /** The check as the worker writes it, until the state is the asked one. */
  async function follow(f: Fixture, body: (reaches: (state: string) => Promise<void>) => Promise<void>) {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await githubReviewCheckService(db, f.providerFetch).registerCheckWork(coordinator, () => true).ready;
      await f.enqueue();
      await body(state => expect.poll(async () => (await f.action())?.result?.state, { timeout: 30_000 }).toBe(state));
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); }
  }
  const titles = (f: Fixture) => (f.writes as unknown as Write[]).map(write => [write.status, write.output.title]);
  const goingOn = (f: Fixture, status: "running" | "failed", source: string, resultJson: Record<string, unknown> = {}) => db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
    status, runtimeMode: "native", nativeIssueId: f.session.issueId, resultJson, contextSnapshot: { issueId: f.session.issueId, taskId: f.session.issueId, nativeStatusRetry: { cause: "native_run_failed", sourceRunId: source } } }).returning();

  /** The continuation as the status committer saves it with its decision about that run. */
  const owed = async (f: Fixture, sourceRunId: string) => (await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.assignedAgentId, source: "automation", triggerDetail: "system",
    reason: "issue_status_changed", status: "queued", requestedByActorType: "system", requestedByActorId: "native-status-committer", idempotencyKey: `native-status:${randomUUID()}:retry`,
    payload: { issueId: f.session.issueId, retryCause: "native_run_failed", _paperclipWakeContext: { nativeStatusRetry: { cause: "native_run_failed", sourceRunId } } } }).returning())[0];

  it("says that the model refused the review", async () => {
    const f = await reviewCheckWorkerFixture();
    await db.update(heartbeatRuns).set({ resultJson: REFUSED, nativeIssueId: f.session.issueId }).where(eq(heartbeatRuns.id, f.run.id));
    await follow(f, reaches => reaches("error"));
    expect(titles(f)).toEqual([["completed", "The model refused this review"]]);
    expect((f.writes as unknown as Write[])[0]!.output.summary).toMatch(/nothing was said about the pull request/);
  }, 60_000);

  it("another failure keeps its words", async () => {
    const f = await reviewCheckWorkerFixture();
    await follow(f, reaches => reaches("error"));
    expect(titles(f)).toEqual([["completed", "Review execution did not complete"]]);
  }, 60_000);

  it("stays open while the review goes on in another run, also through a second one, and closes with the last word", async () => {
    const f = await reviewCheckWorkerFixture();
    await db.update(heartbeatRuns).set({ resultJson: WENT_ON, nativeIssueId: f.session.issueId }).where(eq(heartbeatRuns.id, f.run.id));
    const [second] = await goingOn(f, "failed", f.run.id, WENT_ON);
    const [third] = await goingOn(f, "running", second!.id);
    await follow(f, async reaches => {
      await reaches("running");
      expect(titles(f)).toEqual([["in_progress", "Agent is reviewing this commit"]]);
      await db.update(heartbeatRuns).set({ status: "failed", resultJson: REFUSED }).where(eq(heartbeatRuns.id, third!.id));
      await reaches("error");
    });
    expect(titles(f).at(-1)).toEqual(["completed", "The model refused this review"]);
  }, 60_000);

  it("behind many newer runs of the task it still says that the model refused the review", async () => {
    const f = await reviewCheckWorkerFixture(), context = { issueId: f.session.issueId, taskId: f.session.issueId, wakeReason: "issue_commented" };
    await db.update(heartbeatRuns).set({ resultJson: WENT_ON, nativeIssueId: f.session.issueId }).where(eq(heartbeatRuns.id, f.run.id));
    await goingOn(f, "failed", f.run.id, REFUSED);
    await db.insert(heartbeatRuns).values(Array.from({ length: 300 }, (_, index) => ({ companyId: f.companyId, agentId: f.assignedAgentId, status: "failed", runtimeMode: "native" as const, nativeIssueId: f.session.issueId,
      resultJson: WENT_ON, createdAt: new Date(Date.now() + 60_000 + index), contextSnapshot: context })));
    await follow(f, reaches => reaches("error"));
    expect(titles(f)).toEqual([["completed", "The model refused this review"]]);
  }, 60_000);

  it("a review that began as a legacy run and was refused in its third one", async () => {
    const f = await reviewCheckWorkerFixture(), context = { issueId: f.session.issueId, taskId: f.session.issueId };
    const [second] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "failed", retryOfRunId: f.run.id, contextSnapshot: context }).returning();
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "failed", runtimeMode: "native", nativeIssueId: f.session.issueId, retryOfRunId: second!.id, resultJson: REFUSED, contextSnapshot: context });
    await follow(f, reaches => reaches("error"));
    expect(titles(f)).toEqual([["completed", "The model refused this review"]]);
  }, 60_000);

  it("other work on the same task is not the review: neither its refusal nor its failure changes what the check says", async () => {
    const later = (f: Fixture, reason: Record<string, unknown>, status: "failed" | "running" = "failed") => db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status, runtimeMode: "native",
      resultJson: reason, createdAt: new Date(Date.now() + 60_000), contextSnapshot: { issueId: f.session.issueId, taskId: f.session.issueId, wakeReason: "issue_commented" } });
    const failed = await reviewCheckWorkerFixture();
    await later(failed, REFUSED);
    await follow(failed, reaches => reaches("error"));
    expect(titles(failed)).toEqual([["completed", "Review execution did not complete"]]);
    const refused = await reviewCheckWorkerFixture();
    await db.update(heartbeatRuns).set({ resultJson: WENT_ON, nativeIssueId: refused.session.issueId }).where(eq(heartbeatRuns.id, refused.run.id));
    await goingOn(refused, "failed", refused.run.id, REFUSED);
    await later(refused, {});
    await follow(refused, reaches => reaches("error"));
    expect(titles(refused)).toEqual([["completed", "The model refused this review"]]);
  }, 60_000);

  it("a turn that is owed to other work on the task does not keep the check open", async () => {
    const f = await reviewCheckWorkerFixture();
    const [other] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "failed", runtimeMode: "native", resultJson: WENT_ON,
      contextSnapshot: { issueId: f.session.issueId, taskId: f.session.issueId, wakeReason: "issue_commented" } }).returning();
    await owed(f, other!.id);
    await follow(f, reaches => reaches("error"));
    expect(titles(f)).toEqual([["completed", "Review execution did not complete"]]);
  }, 60_000);

  it("stays open while the next run is owed and not yet made", async () => {
    const f = await reviewCheckWorkerFixture();
    await db.update(heartbeatRuns).set({ resultJson: WENT_ON, nativeIssueId: f.session.issueId }).where(eq(heartbeatRuns.id, f.run.id));
    const [second] = await goingOn(f, "failed", f.run.id, WENT_ON);
    const wake = await owed(f, second!.id);
    await follow(f, async reaches => {
      await reaches("queued");
      expect(titles(f)).toEqual([["in_progress", "Queued for agent"]]);
      await db.update(agentWakeupRequests).set({ status: "cancelled" }).where(eq(agentWakeupRequests.id, wake!.id));
      await reaches("error");
    });
  }, 60_000);
});
