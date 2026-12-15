import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agentWakeupRequests, chatActions, chatEndpointLeases, chatGitHubReviews, chatMessageLinks, heartbeatRuns,
  issueComments } from "@paperclipai/db";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { registerGitHubReviewProjectionWork, repairSupersededGitHubReviews } from "../../services/chat-channels/github/review-projection-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// An automatic review admitted while GitHub refuses the bot (an App credential outage). The run's GitHub calls are
// refused, so it never claims its review row, and the check action is the row's only writer. After its eighth refused
// attempt the check stops for good (the upstream budget). Before this fix the row then stayed queued forever: nothing
// wrote it again. Real admission, check worker, projection repair and Postgres; GitHub only at fetch.
describeEmbeddedPostgres("chat channels: github review check exhaustion settles its own review", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  async function admittedReview() {
    const f = await rev.reviewBotFixture();
    const pull = { number: 418, title: "Review", body: "", state: "open", merged: false, draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "b".repeat(40) },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    let outage: number | null = null;
    const calls: string[] = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      calls.push(url);
      if (outage) return Response.json({ message: "injected GitHub refusal" }, { status: outage });
      if (url.endsWith("/pulls/418")) return Response.json(pull);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method && init.method !== "GET")
        return Response.json({ id: 419, html_url: "https://github.com/checks/419" });
      return undefined;
    });
    const worker = githubReviewCheckService(db, f.providerFetch);
    const admit = async (delivery: string = randomUUID()) => {
      const admitted = await f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: "pull_request", delivery, webhookSecret: f.webhookSecret, payload: { action: "opened",
          installation: { id: 2468 }, sender: { id: 42, login: "octocat" }, pull_request: pull,
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }));
      expect(admitted.status).toBe(202);
      const own = async () => (await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id)))
        .find(row => row.event.deliveryId === delivery);
      await expect.poll(async () => !!(await own()), { timeout: 10_000 }).toBe(true);
      const review = (await own())!;
      await expect.poll(async () => (await db.select({ commentId: chatMessageLinks.commentId }).from(chatMessageLinks)
        .where(eq(chatMessageLinks.deliveryId, review.deliveryId))).some(link => link.commentId), { timeout: 10_000 }).toBe(true);
      await expect.poll(async () => (await db.select({ id: chatEndpointLeases.id }).from(chatEndpointLeases)
        .where(eq(chatEndpointLeases.endpointId, f.endpoint.id))).length, { timeout: 10_000 }).toBe(0);
      const action = async () => (await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_check"), eq(chatActions.providerActionId, `github-check:${delivery}`))))[0]!;
      // Stands in for the wait until the action's saved retry time; then the worker's own pending read runs it.
      const pass = async () => {
        const current = await action();
        await db.update(chatActions).set({ result: { ...current.result, retryAt: new Date(0).toISOString() } })
          .where(eq(chatActions.id, current.id));
        await worker.processPending();
      };
      // The run the scheduler starts for this delivery's wake: the wake's receipt is claimed by it, as heartbeat does.
      const startRun = async () => {
        const [receipt] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
          sql`${agentWakeupRequests.payload}->>'issueId' = ${review.issueId}`));
        const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
          status: "running", runtimeMode: "native", startedAt: new Date(), wakeupRequestId: receipt?.id ?? null,
          contextSnapshot: await h.chatWakeContext({ endpointId: f.endpoint.id, issueId: review.issueId, provider: "github",
            providerMessageId: `pr-event:${delivery}` }) }).returning();
        if (receipt) await db.update(agentWakeupRequests).set({ status: "claimed", runId: run!.id, claimedAt: new Date() })
          .where(eq(agentWakeupRequests.id, receipt.id));
        const end = async (status: "succeeded" | "failed" | "cancelled", errorCode: string | null = null) => {
          await db.update(heartbeatRuns).set({ status, errorCode, finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
          if (receipt) await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
            .where(eq(agentWakeupRequests.id, receipt.id));
        };
        return { run: run!, end };
      };
      const read = async () => (await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.id, review.id)))[0]!;
      const notices = async () => (await db.select().from(issueComments).where(eq(issueComments.issueId, review.issueId)))
        .filter(comment => comment.authorType === "system");
      return { review, action, pass, startRun, read, notices };
    };
    return { ...f, worker, calls, admit, setOutage: (status: number | null) => { outage = status; } };
  }

  async function exhaust(f: Awaited<ReturnType<typeof admittedReview>>, d: Awaited<ReturnType<typeof f.admit>>) {
    f.setOutage(401);
    for (let attempt = 1; attempt <= 7; attempt++) {
      await d.pass();
      expect(await d.action()).toMatchObject({ status: "failed", result: { attempts: attempt, retryable: true } });
    }
    await d.pass();
    // The eighth refused attempt is final: the upstream budget is unchanged.
    expect(await d.action()).toMatchObject({ status: "failed",
      result: { attempts: 8, retryable: false, code: "check_publication_failed" } });
  }

  it.each([
    ["succeeded", null, "incomplete"],
    ["failed", "adapter_failed", "error"],
  ] as const)("an exhausted check whose own run %s settles only its own review, locally, and tells the person", async (runStatus, code, state) => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    await exhaust(f, d);
    // The run is still live: nothing is settled yet.
    await repairSupersededGitHubReviews(db);
    expect((await d.read()).state).toBe("queued");
    await end(runStatus, code);
    const calls = f.calls.length;
    // The projection's own repair (what its worker and the publication maintenance run).
    await repairSupersededGitHubReviews(db);
    expect(await d.read()).toMatchObject({ state, assessment: null });
    const notices = await d.notices();
    expect(notices.map(n => n.body).join("\n")).toContain("after 8 attempts");
    // No GitHub write, no re-armed check, and no ninth attempt from a stale dequeue.
    await d.pass();
    await f.worker.processPending();
    expect(f.calls).toHaveLength(calls);
    expect(await d.action()).toMatchObject({ status: "failed", result: { attempts: 8, retryable: false } });
    // Repeating the repair settles nothing twice and writes no second notice.
    await repairSupersededGitHubReviews(db);
    expect(await d.notices()).toHaveLength(notices.length);
  });

  it("the eighth attempt wakes the real projection work, which settles the review whose run already ended", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    await end("succeeded");
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
      await exhaust(f, d);
      await expect.poll(async () => (await d.read()).state, { timeout: 10_000 }).toBe("incomplete");
      expect((await d.notices()).map(n => n.body).join("\n")).toContain("after 8 attempts");
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); }
  });

  it("leaves the review untouched while its own run, linked but unclaimed, is still live", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { run } = await d.startRun();
    await exhaust(f, d);
    await repairSupersededGitHubReviews(db);
    expect(await d.read()).toMatchObject({ state: "queued", runId: null });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!.status).toBe("running");
    expect(await d.notices()).toHaveLength(0);
  });

  it("leaves the review untouched when no run of its delivery can be found", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    await exhaust(f, d);
    await repairSupersededGitHubReviews(db);
    expect((await d.read()).state).toBe("queued");
    expect(await d.notices()).toHaveLength(0);
  });

  it("never settles a review whose check is still retrying", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    f.setOutage(401);
    await d.pass();
    await end("succeeded");
    await repairSupersededGitHubReviews(db);
    expect((await d.read()).state).toBe("queued");
    expect(await d.action()).toMatchObject({ status: "failed", result: { attempts: 1, retryable: true } });
  });
});
