import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
import { chatActions, chatGitHubReviews, heartbeatRuns } from "@paperclipai/db";
import { registerGitHubReviewProjectionWork } from "../../services/chat-channels/github/review-projection-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A review row has no assessment when its run ends without submit_review. It must leave queued/running then,
// whatever made it and whatever became of its check action.
describeEmbeddedPostgres("chat channels: github review rows settle when their run ends", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const rev = createGitHubReviewHarness(h, createGitHubHarness(h));

  async function fixture() {
    const f = await rev.publicationRetryFixture();
    const rows = () => db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
    const finishCheckAction = () => db.update(chatActions).set({ status: "processed", result: { code: "head_owned_by_other_pr" } })
      .where(and(eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check")));
    const endRun = (status: "succeeded" | "failed") =>
      db.update(heartbeatRuns).set({ status }).where(eq(heartbeatRuns.id, f.run.id));
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    return { ...f, rows, finishCheckAction, endRun, errors, coordinator };
  }

  it("settles a mention-path row whose run succeeded without submit_review, with both workers running", async () => {
    const f = await fixture();
    const [row] = await f.rows();
    expect(row).toEqual(expect.objectContaining({ state: "running", assessment: null, deliveryId: `run:${f.run.id}:${f.head}` }));
    await f.endRun("succeeded");
    try {
      await githubReviewCheckService(db, f.providerFetch).registerCheckWork(f.coordinator, () => true).ready;
      await registerGitHubReviewProjectionWork(db, f.coordinator, () => true).ready;
      await expect.poll(async () => (await f.rows())[0].state, { timeout: 10_000 }).toBe("incomplete");
      expect(f.errors).toEqual([]);
    } finally { await f.coordinator.stop(); }
  });

  it("settles a row whose run failed after its check action finished", async () => {
    const f = await fixture();
    await f.finishCheckAction();
    await f.endRun("failed");
    try {
      await githubReviewCheckService(db, f.providerFetch).registerCheckWork(f.coordinator, () => true).ready;
      await registerGitHubReviewProjectionWork(db, f.coordinator, () => true).ready;
      await expect.poll(async () => (await f.rows())[0].state, { timeout: 10_000 }).toBe("error");
      expect(f.errors).toEqual([]);
    } finally { await f.coordinator.stop(); }
  });

  it("leaves a row whose run is live alone, then settles it when the run ends", async () => {
    const f = await fixture();
    await f.finishCheckAction();
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"], shouldAdvanceTime: true });
    try {
      await registerGitHubReviewProjectionWork(db, f.coordinator, () => true).ready;
      await expect.poll(() => f.coordinator.nextWakeAt(), { timeout: 5000 }).not.toBeNull();
      expect((await f.rows())[0].state).toBe("running");
      await f.endRun("failed");
      await vi.advanceTimersByTimeAsync(31_000);
      await expect.poll(async () => (await f.rows())[0].state, { timeout: 10_000 }).toBe("error");
      expect(f.errors).toEqual([]);
    } finally { vi.useRealTimers(); await f.coordinator.stop(); }
  });

  it("never rewrites a completed or superseded row, or a row with an assessment", async () => {
    const f = await fixture();
    const [open] = await f.rows();
    const copy = (state: "completed" | "superseded" | "running", head: string, assessment: typeof f.assessment | null) =>
      db.insert(chatGitHubReviews).values({ ...open, id: randomUUID(), headSha: head.repeat(40),
        deliveryId: `run:${randomUUID()}:${head.repeat(40)}`, state, assessment }).returning();
    const [completed] = await copy("completed", "c", f.assessment);
    const [superseded] = await copy("superseded", "d", null);
    const [assessedRunning] = await copy("running", "e", f.assessment);
    await f.endRun("failed");
    try {
      await registerGitHubReviewProjectionWork(db, f.coordinator, () => true).ready;
      await expect.poll(async () => (await f.rows()).find(row => row.id === open.id)!.state, { timeout: 10_000 }).toBe("error");
      const byId = new Map((await f.rows()).map(row => [row.id, row]));
      expect(byId.get(completed.id)!.state).toBe("completed");
      expect(byId.get(superseded.id)!.state).toBe("superseded");
      expect(byId.get(assessedRunning.id)!.state).toBe("running");
      expect(f.errors).toEqual([]);
    } finally { await f.coordinator.stop(); }
  });
});
