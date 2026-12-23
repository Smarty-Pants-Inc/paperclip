import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { nativeRunFinalizations } from "@paperclipai/db";
import { githubChatReviewService } from "../chat-github-reviews.js";
import { defineGithubReviewSupersededNativeStopSuite } from "./github-review-superseded-native-stop.helper.js";

defineGithubReviewSupersededNativeStopSuite(ctx => {
  const { stopSuperseded, runningReviewWithNewerHead, expectNewestPushReviewed } = ctx;

  it("starts the newest push's review after the superseded Stop, skipping no saved wake", async () => {
    const { db } = ctx;
    const f = await runningReviewWithNewerHead();
    // The review's next GitHub tool call finds the newer head and stops this run.
    const review = githubChatReviewService(db, f.providerFetch, stopSuperseded);
    await expect(review.execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    expect((await f.runs()).find(run => run.id === f.run.id)).toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
    // The stopped run's finalization is settled, not left owned.
    expect((await db.select({ leaseOwner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, f.run.id)))).toEqual([{ leaseOwner: null }]);
    // Saved input from the same GitHub conversation is admitted once the old
    // run's cleanup finishes, although it arrived before the system's Stop.
    // Either saved push may start first; a run for the older push is stopped
    // as superseded in turn, and the newest push's run reads the newest head.
    await expectNewestPushReviewed(f, new Set([f.run.id]));
  }, 200_000);
});
