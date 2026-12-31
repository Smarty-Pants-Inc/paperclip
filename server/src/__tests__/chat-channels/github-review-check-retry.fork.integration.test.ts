import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, chatActions, chatGitHubReviews, heartbeatRuns } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

type CheckWrite = { method: string; url: string; status?: string; conclusion?: string; title?: string };

// A review run lost at a server restart, with its automatic retry queued:
// the check must stay in progress while the retry is pending, and the retry's
// verdict must complete that same check. Before, the check completed as
// "Review execution did not complete" and the retry's verdict was written onto
// a check that was already completed, so GitHub sent no new completion.
describeEmbeddedPostgres("chat channels: github review check follows the retry of a lost review run", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const { publicationRetryFixture } = createGitHubReviewHarness(h, gh);

  const cases = ["retry already queued", "worker reads before enqueue", "no retry after restart"] as const;
  it.each(cases)("keeps the check open until recovery resolves: %s", async scenario => {
    const f = await publicationRetryFixture();
    const writes: CheckWrite[] = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.includes("/check-runs") && (init?.method === "POST" || init?.method === "PATCH")) {
        const body = JSON.parse(String(init.body));
        writes.push({ method: init.method, url, status: body.status, conclusion: body.conclusion, title: body.output?.title });
      }
      return f.provider(input, init);
    });
    const action = async () => (await db.select().from(chatActions).where(and(
      eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check"))))[0];
    const checks = githubReviewCheckService(db, f.providerFetch);
    const errors: unknown[] = [];
    const start = () => createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    let coordinator = start();
    try {
      await checks.registerCheckWork(coordinator, () => true).ready;
      // The first run is reviewing: the check shows it.
      await expect.poll(async () => (await action())?.result?.state, { timeout: 15_000 }).toBe("running");
      expect(writes.at(-1)).toMatchObject({ status: "in_progress", title: "Agent is reviewing this commit" });

      const heartbeat = heartbeatService(db);
      const retries = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.run.id));
      if (scenario === "retry already queued") {
        await db.update(heartbeatRuns).set({ status: "failed", errorCode: "process_lost",
          error: "Process lost -- server may have restarted; retrying once", finishedAt: new Date() })
          .where(eq(heartbeatRuns.id, f.run.id));
        expect(await heartbeat.scheduleBoundedRetry(f.run.id)).toMatchObject({ outcome: "scheduled" });
      } else {
        const [wake] = await db.insert(agentWakeupRequests).values({
          companyId: f.companyId, agentId: f.assignedAgentId, source: "assignment",
          status: "claimed", runId: f.run.id, payload: { issueId: f.session.issueId },
        }).returning();
        await db.update(heartbeatRuns).set({
          runtimeMode: "legacy", controllerBootId: randomUUID(), controllerLeaseExpiresAt: new Date(0),
          executionStage: "preparing", wakeupRequestId: wake!.id, startedAt: new Date(),
        }).where(eq(heartbeatRuns.id, f.run.id));

        // Recovery commits process_lost before settling the wake. Hold that row
        // until the worker has published its next state, not for a fixed delay.
        let recovery: ReturnType<typeof heartbeat.reapOrphanedRuns> | undefined;
        try {
          await db.transaction(async tx => {
            await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id)).for("no key update");
            recovery = heartbeat.reapOrphanedRuns();
            await expect.poll(async () => (await action())?.result?.state, { timeout: 15_000 }).not.toBe("running");
            const lost = await heartbeat.getRun(f.run.id);
            expect(lost).toMatchObject({ status: "failed", errorCode: "process_lost" });
            expect(await retries()).toHaveLength(0);
            expect(await action()).toMatchObject({ status: "received", result: { state: "queued" } });
            if (scenario === "worker reads before enqueue") {
              // Observe a real worker visit past the legacy grace period. A
              // timer alone would now publish an error despite active recovery.
              await expect.poll(async () => (await action())?.updatedAt.getTime(), { timeout: 45_000 })
                .toBeGreaterThanOrEqual(lost!.finishedAt!.getTime() + 10_000);
              expect(await action()).toMatchObject({ status: "received", result: { state: "queued" } });
            }
            expect(writes.filter(write => write.status === "completed")).toEqual([]);
            if (scenario === "no retry after restart") {
              await coordinator.stop();
              await tx.update(agents).set({ status: "paused" }).where(eq(agents.id, f.assignedAgentId));
            }
          });
        } finally {
          await recovery;
        }
        if (scenario === "no retry after restart") {
          expect(await retries()).toHaveLength(0);
          coordinator = start();
          await githubReviewCheckService(db, f.providerFetch).registerCheckWork(coordinator, () => true).ready;
          await expect.poll(async () => (await action())?.status, { timeout: 60_000 }).toBe("processed");
          expect((await action())?.result?.state).toBe("error");
          expect(writes.filter(write => write.status === "completed")).toEqual([
            expect.objectContaining({ method: "PATCH", title: "Review execution did not complete" }),
          ]);
          expect(errors).toEqual([]);
          return;
        }
      }
      const [retry] = await retries();
      expect(retry).toMatchObject({ status: "scheduled_retry" });

      // The check reads the lost run again: the review is not over while its retry waits.
      await expect.poll(async () => (await action())?.result?.state, { timeout: 15_000 }).not.toBe("running");
      expect(await action()).toMatchObject({ status: "received", result: expect.objectContaining({ state: "queued" }) });
      expect(writes.filter(write => write.status === "completed")).toEqual([]);
      expect(writes.at(-1)).toMatchObject({ status: "in_progress", title: "Queued for agent" });

      // Displaying the retry must not transfer the review tool's run binding.
      const [review] = await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
      expect(review?.runId).toBe(f.run.id);

      // The retry starts, reviews the same head and publishes its verdict.
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, retry!.id));
      const session = { ...f.session, runId: retry!.id };
      await f.service.execute(session, "begin_review", { reviewedCommit: f.head });
      expect(await f.service.execute(session, "submit_review", f.assessment, "retry-verdict"))
        .toMatchObject({ status: "processed", score: 3 });
      const completed = writes.filter(write => write.status === "completed");
      expect(completed).toEqual([expect.objectContaining({ method: "PATCH", title: "3/5" })]);
      expect(completed[0]!.url).toMatch(/\/check-runs\/419$/);
      await expect.poll(async () => (await action())?.status, { timeout: 15_000 }).toBe("processed");
      expect(writes.filter(write => write.title === "Review execution did not complete")).toEqual([]);
      expect(errors).toEqual([]);
    } finally {
      await coordinator.stop();
    }
  }, 90_000);
});
