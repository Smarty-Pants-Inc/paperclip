import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { githubChatReviewService } from "../chat-github-reviews.js";
import { boardActor, FakeChatSdkRuntime } from "../../__tests__/chat-channels/providers.js";
import { defineGithubReviewSupersededNativeStopSuite } from "./github-review-superseded-native-stop.helper.js";

defineGithubReviewSupersededNativeStopSuite(ctx => {
  const { h, stopSuperseded, runningReviewWithNewerHead, expectNewestPushReviewed } = ctx;

  it("starts the newest push's review after a person moves a blocked review task back to todo", async () => {
    const { db, heartbeat } = ctx;
    const f = await runningReviewWithNewerHead();
    // The task is left blocked with the pushes' saved wakes not admitted, as
    // the release left review tasks before saved replacements were admitted:
    // the inbound owner is down while the first review is stopped.
    await f.service.shutdown();
    const review = githubChatReviewService(db, f.providerFetch, stopSuperseded);
    await expect(review.execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    await heartbeat.drainActiveRunExecutions();
    expect((await f.task()).status).toBe("blocked");
    h.createService(new FakeChatSdkRuntime(), f.providerFetch, { wakeup: heartbeat.wakeup });
    // A person moves the task back to todo. The run that starts carries the
    // review's identity without a chat:github wake, finds the newer head and
    // is stopped as superseded; so is any older push's review. The newest
    // push's saved request then gets its own run, which reads the newest head.
    const board = express(); board.use(express.json());
    board.use((req, _res, next) => { req.actor = boardActor(f.companyId); next(); });
    board.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service })); board.use(errorHandler);
    expect((await request(board).patch(`/api/issues/${f.issueId}`).send({ status: "todo" })).status).toBe(200);
    const { started } = await expectNewestPushReviewed(f, new Set([f.run.id]));
    const sources = started.map(run => run.contextSnapshot?.source);
    expect(sources[0]).toBe("issue.status_change");
  }, 240_000);
});
