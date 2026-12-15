import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { agents, chatActions, chatEndpointLeases, chatGitHubReviews, companies } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter } from "../../adapters/index.js";
import { HttpError } from "../../errors.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { registerGitHubReviewProjectionWork } from "../../services/chat-channels/github/review-projection-work.js";
import { settleEndedGitHubReview } from "../../services/chat-channels/github/review-run-settlement.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { idleWorkSnapshot } from "../../services/task-admission.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { createChatChannelHarness } from "./harness.js";
import { describeEmbeddedPostgres } from "./providers.js";

describeEmbeddedPostgres("GitHub review check exhaustion during heartbeat retry handoff", () => {
  const h = createChatChannelHarness();
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  async function start(firstStatus: 429 | 404, failAfterClaim = false) {
    const db = h.db;
    const f = await rev.reviewBotFixture();
    // Only use the harness for endpoint configuration. The webhook goes to the real heartbeat.
    await f.service.shutdown();
    vi.stubGlobal("fetch", f.providerFetch);
    const heartbeat = heartbeatService(db);
    const service = chatChannelService(db, { heartbeat, fetch: f.providerFetch, publicBaseUrl: "https://paperclip.example" });
    const pull = { number: 418, title: "Review", body: "", state: "open", merged: false, draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "b".repeat(40) },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    const delivery = randomUUID();
    let release!: () => void;
    const response = new Promise<void>(resolve => { release = resolve; });
    let attempts = 0;
    f.setSupplementalProviderFetch(async input => {
      const url = String(input);
      if (url.startsWith("https://api.github.com/users/")) return Response.json({ id: 51, login: f.endpoint.botUsername });
      if (url.endsWith("/pulls/418")) return Response.json(pull);
      if (url.includes("/files?")) return failAfterClaim
        ? Response.json({ message: "Files unavailable" }, { status: 404 })
        : Response.json([{ filename: "math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs")) return Response.json({ id: 419, html_url: "https://github.com/checks/419" });
      return undefined;
    });
    // The local adapter runs the review tools. Hold the first GitHub response until check exhaustion.
    const reviews = githubChatReviewService(db, async (input, init) => {
      if (String(input).endsWith("/pulls/418") && ++attempts === 1) {
        await response;
        return Response.json({ message: "PR unavailable" }, { status: firstStatus, headers: { "retry-after": "3600" } });
      }
      return f.providerFetch(input, init);
    });
    const adapterType = `github-review-${randomUUID()}`;
    registerServerAdapter({ type: adapterType, supportsLocalAgentJwt: false,
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
      async execute({ runId, context }) {
        const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId: String(context.issueId), runId };
        const reviewedCommit = pull.head.sha;
        try {
          await reviews.execute(session, "begin_review", { reviewedCommit });
          await reviews.execute(session, "submit_review", { reviewedCommit, score: 3, complete: true,
            summary: "Reviewed math.ts", rationale: "Reviewed the change", findings: [],
            coverage: { reviewedPaths: ["math.ts"], omittedPaths: [], limitations: [] } });
          return { exitCode: 0, signal: null, timedOut: false, summary: "Review submitted" };
        } catch (error) {
          if (!(error instanceof HttpError)) throw error;
          const details = error.details as { providerStatus?: number; retryable?: boolean; code?: string };
          if (!details?.providerStatus && !details?.code) throw error;
          // A permanent refusal while fetching review inputs ends setup before any model work.
          const githubFailure = details.providerStatus ? `github_${details.providerStatus}` : details.code;
          return { exitCode: 1, signal: null, timedOut: false, errorMessage: error.message,
            errorCode: details.retryable ? githubFailure : "setup_failed", resultJson: { githubFailure },
            errorFamily: details.retryable ? "transient_upstream" : undefined,
            executionRecovery: { kind: "bootstrap", providerWorkStarted: false } };
        }
      },
    });
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    onTestFinished(async () => {
      release();
      await heartbeat.drainActiveRunExecutions();
      await coordinator.stop();
      await service.shutdown();
      unregisterServerAdapter(adapterType);
      await db.delete(chatGitHubReviews).where(eq(chatGitHubReviews.companyId, f.companyId));
      vi.unstubAllEnvs();
      vi.unstubAllGlobals();
      expect(errors).toEqual([]);
    });
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
    await db.update(agents).set({ adapterType, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.assignedAgentId));
    const request = gh.signedGitHubWebhookRequest({ event: "pull_request", delivery, webhookSecret: f.webhookSecret,
      payload: { action: "opened", installation: { id: 2468 }, sender: { id: 42, login: "octocat" }, pull_request: pull,
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } });
    expect((await service.handleWebhook(f.endpoint.publicId, "github", request)).status).toBe(202);
    const runs = () => h.readHeartbeatRunsByCompanyId(f.companyId);
    await expect.poll(() => attempts, { timeout: 15_000 }).toBe(1);
    await expect.poll(async () => (await db.select().from(chatEndpointLeases)
      .where(eq(chatEndpointLeases.endpointId, f.endpoint.id))).length).toBe(0);
    const read = async () => (await h.readChatGitHubReviewsByEndpointId(f.endpoint.id))[0];
    const review = await read();
    const [run] = await runs();
    const receipt = async () => (await h.readAgentWakeupRequestsById(run.wakeupRequestId!))[0];
    expect(await receipt()).toMatchObject({ status: "claimed", runId: run.id });
    const notices = async () => (await h.readIssueCommentsByIssueId(review.issueId))
      .filter(c => c.authorType === "system" && c.body.includes("after 8 attempts"));
    const [check] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.providerActionId, `github-check:${delivery}`)));
    const worker = githubReviewCheckService(db, async () => Response.json({ message: "Refused" }, { status: 401 }));
    for (let i = 0; i < 8; i++) await worker.dispatch(check.id);
    expect((await h.readChatActionsById(check.id))[0]).toMatchObject({ status: "failed",
      result: { attempts: 8, retryable: false, code: "check_publication_failed" } });
    expect(await read()).toMatchObject({ runId: null, state: "queued" });
    const promote = async (id: string) => {
      expect(await heartbeat.retryScheduledRetryNow({ issueId: review.issueId })).toMatchObject({ outcome: "promoted" });
      await heartbeat.resumeQueuedRuns();
      await expect.poll(async () => (await heartbeat.getRun(id))?.status, { timeout: 10_000 }).not.toBe("queued");
      await heartbeat.drainActiveRunExecutions();
      return heartbeat.getRun(id);
    };
    const project = () => registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
    return { db, release, runs, run, receipt, review, read, notices, heartbeat, service, coordinator, promote, project };
  }

  it.each(["settlement first", "retry first", "retry fails after claim"] as const)("holds an unclaimed review: %s", async order => {
    const { db, release, runs, run, receipt, review, read, notices, heartbeat, promote, project } =
      await start(429, order === "retry fails after claim");
    if (order !== "retry first") {
      // KEY SHARE lets legacy terminalization take NO KEY UPDATE but queues both settlement and
      // retry (FOR UPDATE). Put settlement first; unlock only once the retry is waiting behind it.
      let pending!: Promise<number | null>;
      await db.transaction(async tx => {
        await tx.execute(sql`select id from issues where id = ${review.issueId} for key share`);
        pending = settleEndedGitHubReview(db, review.id);
        const blocked = async (pattern: string) => Number((await db.execute(sql`select count(*) n from pg_stat_activity
          where datname=current_database() and state='active' and wait_event_type='Lock' and query ilike ${pattern}`))[0].n);
        await expect.poll(() => blocked("%for update of i%"), { timeout: 8000 }).toBeGreaterThan(0);
        release();
        await expect.poll(() => blocked("%select id from issues where company_id%for update%"), { timeout: 10_000 }).toBeGreaterThan(0);
        expect(await runs()).toMatchObject([{ id: run.id, status: "failed", errorCode: "github_429" }]);
        expect.soft(await receipt()).toMatchObject({ runId: run.id, status: "claimed" });
      });
      expect.soft(await pending).not.toBeNull();
    } else release();
    await heartbeat.drainActiveRunExecutions();
    const retry = (await runs()).find(r => r.retryOfRunId === run.id);
    expect(retry).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "transient_failure" });
    expect(await receipt()).toMatchObject({ status: "failed", runId: run.id });
    await settleEndedGitHubReview(db, review.id);
    await project();
    expect.soft((await read()).state).toBe("queued");
    expect.soft(await notices()).toHaveLength(0);
    const after = await promote(retry!.id);
    if (order === "retry fails after claim") {
      expect(after).toMatchObject({ status: "failed", resultJson: { githubFailure: "github_404" } });
      await expect.poll(read, { timeout: 10_000 }).toMatchObject({ state: "error", runId: retry!.id });
      expect(await notices()).toHaveLength(1);
    } else {
      expect(after?.status).toBe("succeeded");
      expect(await read()).toMatchObject({ id: review.id, runId: retry!.id, assessment: { complete: true } });
      expect(await notices()).toHaveLength(0);
    }
  }, 60_000);

  it("does not reclaim an already settled delivery on a later retry", async () => {
    const { db, release, heartbeat, project, read, run, review, promote, notices } = await start(404, true);
    await project();
    release();
    await heartbeat.drainActiveRunExecutions();
    await expect.poll(read, { timeout: 10_000 }).toMatchObject({ state: "error", runId: null });
    expect(await notices()).toHaveLength(1);
    const retry = await heartbeat.scheduleBoundedRetry(run.id);
    expect(retry.outcome).toBe("scheduled");
    if (retry.outcome !== "scheduled") throw new Error("No retry admitted");
    const after = await promote(retry.run.id);
    await settleEndedGitHubReview(db, review.id);
    expect.soft(await notices()).toHaveLength(1);
    expect.soft(await read()).toMatchObject({ id: review.id, state: "error", runId: null });
    expect(after).toMatchObject({ status: "failed", resultJson: { githubFailure: "github_review_already_settled" } });
  }, 60_000);

  it("a terminal failure without a retry settles once and leaves no recurring SQL", async () => {
    const { db, release, runs, read, review, notices, heartbeat, service, coordinator, project } = await start(404);
    await project();
    release();
    await heartbeat.drainActiveRunExecutions();
    expect(await runs()).toMatchObject([{ status: "failed", resultJson: { githubFailure: "github_404" } }]);
    await expect.poll(async () => (await read()).state, { timeout: 10_000 }).toBe("error");
    await settleEndedGitHubReview(db, review.id);
    expect(await notices()).toHaveLength(1);
    await service.shutdown();
    await expect.poll(() => ({ active: idleWorkSnapshot().active, next: coordinator.nextWakeAt() })).toEqual({ active: 0, next: null });
    const debug = db.$client.options.debug;
    const queries: string[] = [];
    db.$client.options.debug = (_connection, query) => { queries.push(query); };
    vi.useFakeTimers({ toFake: ["Date", "setInterval", "clearInterval", "setTimeout", "clearTimeout"] });
    try {
      await vi.advanceTimersByTimeAsync(240_000);
      expect(queries).toEqual([]);
    } finally { vi.useRealTimers(); db.$client.options.debug = debug; }
  }, 60_000);
});
