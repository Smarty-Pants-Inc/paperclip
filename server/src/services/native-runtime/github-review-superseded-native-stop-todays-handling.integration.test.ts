import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agentWakeupRequests } from "@paperclipai/db";
import { defineGithubReviewSupersededNativeStopSuite } from "./github-review-superseded-native-stop.helper.js";

defineGithubReviewSupersededNativeStopSuite(ctx => {
  const { runningReviewWithNewerHead, waitFor } = ctx;

  it.each([
    ["a person's Stop", "cancelled"],
    ["the superseded code from a person", "github_review_superseded"],
  ] as const)("keeps today's handling of %s", async (_name, errorCode) => {
    const { db, heartbeat } = ctx;
    const f = await runningReviewWithNewerHead();
    await heartbeat.cancelRun(f.run.id, "Stopped from the board", { errorCode, expectedStatus: "running",
      resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" } });
    await waitFor(async () => (await f.runs()).find(run => run.id === f.run.id)?.status, status => status === "cancelled",
      "the person's Stop did not settle");
    // A person's native Stop is an acknowledged Stop: no reconciliation
    // incident and no status change, as before, and the second push's wake
    // stays saved.
    expect(await f.incidents()).toEqual([]);
    expect((await f.task()).status).toBe("in_progress");
    expect((await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, f.wake.id)))[0]).toEqual({ status: "deferred_issue_execution", runId: null });
  }, 180_000);
});
