import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agentWakeupRequests, issues } from "@paperclipai/db";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { admitExplicitNativeContinuation } from "../explicit-native-continuation.js";
import { issueService } from "../issues.js";
import { githubChatReviewService } from "../chat-github-reviews.js";
import { type TestDb, boardActor, FakeChatSdkRuntime } from "../../__tests__/chat-channels/providers.js";
import { defineGithubReviewSupersededNativeStopSuite } from "./github-review-superseded-native-stop.helper.js";

defineGithubReviewSupersededNativeStopSuite(ctx => {
  const { h, stopSuperseded, runningReviewWithNewerHead } = ctx;

  const boardCommentModes: Array<"independent" | "merged into the first push's saved wake"> = ["merged into the first push's saved wake"];
  it.each(boardCommentModes)(
    "keeps a person's board comment out of the GitHub exception after a status-change run is superseded: %s", async mode => {
    const { db, heartbeat } = ctx;
    const f = await runningReviewWithNewerHead();
    await f.service.shutdown();
    const review = githubChatReviewService(db, f.providerFetch, stopSuperseded);
    await expect(review.execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    await heartbeat.drainActiveRunExecutions();
    const owner = h.createService(new FakeChatSdkRuntime(), f.providerFetch, { wakeup: heartbeat.wakeup });
    const board = express(); board.use(express.json());
    board.use((req, _res, next) => { req.actor = boardActor(f.companyId); next(); });
    board.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: owner.service })); board.use(errorHandler);
    expect((await request(board).patch(`/api/issues/${f.issueId}`).send({ status: "todo" })).status).toBe(200);
    await expect.poll(async () => (await f.runs()).some(run => run.status === "running" &&
      run.contextSnapshot?.source === "issue.status_change"), { timeout: 30_000 }).toBe(true);
    // Keep the pushes' saved wakes waiting, so only the comment is considered.
    await owner.service.shutdown();
    await expect.poll(f.startedTurns, { timeout: 40_000 }).toBe(f.before + 2);
    const body = "Please review this as a separate board note.";
    let note: string;
    if (mode === "independent") {
      note = (await issueService(db).addComment(f.issueId, body, { userId: "owner-user" }, { authorType: "user" })).id;
      await heartbeat.wakeup(f.assignedAgentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: "owner-user", allowRunCoalescing: false,
        payload: { issueId: f.issueId, commentId: note, mutation: "comment" },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: note, wakeCommentId: note,
          source: "issue.comment", wakeReason: "issue_commented" } });
    } else {
      const posted = await request(board).post(`/api/issues/${f.issueId}/comments`).send({ body });
      expect(posted.status).toBe(201);
      note = posted.body.id;
    }
    // A merged comment also leaves a coalesced pointer row naming the comment,
    // so select the saved receipt itself: the comment's own deferred wake, or
    // the first push's saved wake that the comment joined.
    const saved = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.assignedAgentId)))
      .find(wake => wake.payload?.commentId === note && (mode === "independent"
        ? wake.status === "deferred_issue_execution" : wake.id === f.first.id));
    await expect.poll(saved, { timeout: 15_000 }).toMatchObject({ status: "deferred_issue_execution",
      payload: { _paperclipWakeContext: { source: "issue.comment" } } });
    const receipt = (await saved())!;
    // A merged comment joins a receipt that still names the GitHub conversation.
    if (mode === "independent") expect(receipt.payload?._paperclipWakeContext).not.toHaveProperty("chatConversationId");
    else expect(receipt.id).toBe(f.first.id);
    // The status-change run finds the newer head and is stopped as superseded.
    const statusRun = (await f.runs()).find(run => run.status === "running" && run.contextSnapshot?.source === "issue.status_change")!;
    await expect(review.execute({ ...f.session, runId: statusRun.id }, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    await heartbeat.drainActiveRunExecutions();
    // Without a saved GitHub receipt, the comment keeps a person's rule.
    const refusals: string[] = [];
    const admit = (queued: boolean) => db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
      return admitExplicitNativeContinuation({ db: tx as unknown as TestDb, companyId: f.companyId, issueId: f.issueId,
        agentId: f.assignedAgentId, actorType: "user", actorId: "owner-user", reason: "issue_commented", commentId: note,
        successorRunId: randomUUID(), ...(queued ? { queuedCommentRequestId: receipt.id } : {}), dryRun: true,
        onBlocked: reason => refusals.push(reason) });
    });
    expect(await admit(false)).toBeNull();
    expect(await admit(true)).toBeNull();
    expect(refusals).toContain("message_predates_stop");
    expect((await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, receipt.id)))[0]).toEqual({ status: "deferred_issue_execution", runId: null });
  }, 240_000);
});
