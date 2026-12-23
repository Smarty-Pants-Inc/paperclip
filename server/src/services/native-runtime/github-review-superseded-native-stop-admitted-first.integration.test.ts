import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agentWakeupRequests } from "@paperclipai/db";
import { resumeDeferredChatWake } from "../durable-chat-wakeup.js";
import { githubChatReviewService } from "../chat-github-reviews.js";
import { FakeChatSdkRuntime } from "../../__tests__/chat-channels/providers.js";
import { defineGithubReviewSupersededNativeStopSuite } from "./github-review-superseded-native-stop.helper.js";

defineGithubReviewSupersededNativeStopSuite(ctx => {
  const { h, stopSuperseded, runningReviewWithNewerHead, expectNewestPushReviewed } = ctx;

  it.each(["the newest push", "the older push"] as const)(
    "starts the newest push's review when %s's saved request is admitted first", async first => {
    const { db, heartbeat } = ctx;
    const f = await runningReviewWithNewerHead();
    // The inbound owner is down while the review is stopped, so neither saved
    // request is admitted then. Admitting one first fixes the order.
    await f.service.shutdown();
    await expect(githubChatReviewService(db, f.providerFetch, stopSuperseded).execute(f.session, "read_pull_request",
      { section: "metadata" })).rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    await heartbeat.drainActiveRunExecutions();
    h.createService(new FakeChatSdkRuntime(), f.providerFetch, { wakeup: heartbeat.wakeup });
    const [admitted, other] = first === "the newest push" ? [f.wake.id, f.first.id] : [f.first.id, f.wake.id];
    await resumeDeferredChatWake(db, { companyId: f.companyId, agentId: f.assignedAgentId, issueId: f.issueId,
      requestId: admitted, recoverySweep: true });
    expect((await f.runs()).find(run => run.id !== f.run.id)?.wakeupRequestId).toBe(admitted);
    expect((await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, other)))[0]).toEqual({ status: "deferred_issue_execution", runId: null });
    const { started } = await expectNewestPushReviewed(f, new Set([f.run.id]));
    expect(started[0]!.wakeupRequestId).toBe(admitted);
  }, 240_000);
});
