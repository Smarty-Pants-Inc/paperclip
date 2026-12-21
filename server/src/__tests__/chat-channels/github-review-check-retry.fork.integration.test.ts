import { and, eq } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { chatActions, heartbeatRuns } from "@paperclipai/db";
// Opt-in private physical candidate; normal CI uses the staged pinned package.
vi.mock("@chat-adapter/telegram", async (importOriginal) => {
  const candidate = process.env.PAPERCLIP_TELEGRAM_STOP_ADAPTER_MODULE;
  return candidate ? import(/* @vite-ignore */ candidate) : importOriginal();
});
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

  it("keeps the check in progress while the retry is queued and completes it with the retry's verdict", async () => {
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
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await checks.registerCheckWork(coordinator, () => true).ready;
      // The first run is reviewing: the check shows it.
      await expect.poll(async () => (await action())?.result?.state, { timeout: 15_000 }).toBe("running");
      expect(writes.at(-1)).toMatchObject({ status: "in_progress", title: "Agent is reviewing this commit" });

      // The server restarts and loses the run; recovery schedules its one retry.
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "process_lost",
        error: "Process lost -- server may have restarted; retrying once", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, f.run.id));
      const scheduled = await heartbeatService(db).scheduleBoundedRetry(f.run.id);
      expect(scheduled).toMatchObject({ outcome: "scheduled" });
      const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.run.id));
      expect(retry).toMatchObject({ status: "scheduled_retry" });

      // The check reads the lost run again: the review is not over while its retry waits.
      await expect.poll(async () => (await action())?.result?.state, { timeout: 15_000 }).not.toBe("running");
      expect(await action()).toMatchObject({ status: "received", result: expect.objectContaining({ state: "queued" }) });
      expect(writes.filter(write => write.status === "completed")).toEqual([]);
      expect(writes.at(-1)).toMatchObject({ status: "in_progress", title: "Queued for agent" });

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
  });
});
