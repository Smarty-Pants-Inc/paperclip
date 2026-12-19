import { and, eq, inArray } from "drizzle-orm";
import { expect, it } from "vitest";
import { chatActions, heartbeatRuns } from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubResponseCommentService } from "../../services/chat-github-response-comments.js";
import { describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { chatHistoryActionBlocks } from "../helpers/chat-history-proof.js";

describeEmbeddedPostgres("GitHub review response head", () => {
  const h = createChatChannelHarness();
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));
  const progress = { body: "Reading the changes", idempotencyKey: "progress" };
  const answer = { body: "Finished reading", idempotencyKey: "answer" };

  async function automatic(expireOnWrite = false) {
    const f = await reviews.reviewProjectionFixture(false);
    // The wake can post a queued acknowledgement before the tool runs. Start
    // with its lookup rejected, and wait for the durable outcome so it cannot
    // race the lookup, credential refresh, or terminal write under test.
    f.setSupplementalProviderFetch(async input =>
      new URL(String(input)).pathname.endsWith("/comments")
        ? Response.json({ message: "Not Found" }, { status: 404 })
        : undefined);
    const review = await f.admit();
    await expect.poll(async () => (await h.db.select().from(chatActions).where(and(
      eq(chatActions.deliveryId, review.deliveryId), eq(chatActions.kind, "github_response_comment"),
    )))[0]?.result?.code, { timeout: 15_000 }).toBe("acknowledgement_unconfirmed");
    const issueId = review.issueId!;
    const [run] = await h.db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.assignedAgentId, status: "running", runtimeMode: "native",
      contextSnapshot: await h.chatWakeContext({
        endpointId: f.endpoint.id, issueId, provider: "github", providerMessageId: `pr-event:${f.event.deliveryId}`,
      }),
    }).returning();
    const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId, runId: run.id };
    let head = review.headSha;
    let moveOnLookup = false;
    let reads = 0;
    let attempts = 0;
    const advance = () => { head = "d".repeat(40); };
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = new URL(String(input));
      if (expireOnWrite && url.pathname.endsWith("/access_tokens")) {
        return Response.json({ token: "fixture", expires_at: new Date(Date.now() + 3_600_000).toISOString() });
      }
      if (expireOnWrite && init?.method === "POST" && url.pathname.endsWith("/comments") && ++attempts === 1) {
        advance();
        return Response.json({ message: "Expired" }, { status: 401 });
      }
      if (url.pathname.endsWith(`/pulls/${review.pullNumber}`)) {
        reads++;
        return Response.json({ state: "open", head: { sha: head } });
      }
      if (moveOnLookup && (init?.method ?? "GET") === "GET" && url.pathname.includes("/comments")) advance();
      return undefined;
    });
    const service = githubChatReviewService(h.db, f.providerFetch);
    return {
      ...f, run, review, advance, reads: () => reads, attempts: () => attempts,
      moveDuringLookup: () => { moveOnLookup = true; },
      execute: (operation: string, input: typeof progress) => service.execute(session, operation, input),
    };
  }

  it.each(["comment", "update_comment"])("refuses %s if the head changes during response lookup", async operation => {
    const f = await automatic();
    if (operation === "update_comment") {
      expect(await f.execute("update_comment", progress)).toMatchObject({ status: "processed" });
      expect(f.responseWrites.map(write => write.method)).toEqual(["POST"]);
    }
    const reads = f.reads();
    f.moveDuringLookup();
    const result = await f.execute(operation, answer);
    expect(f.responseWrites).toHaveLength(operation === "comment" ? 0 : 1);
    expect(result).toMatchObject({ status: "cancelled", receipt: { code: "stale_head", retryable: false } });
    expect(result).not.toHaveProperty("receipt.replyWriteStarted");
    expect(f.reads() - reads).toBe(2);
  });

  it("refuses an already stale automatic response before staging a publication", async () => {
    const f = await automatic();
    f.advance();
    await expect(f.execute("comment", answer)).rejects.toMatchObject({
      details: { reasonCode: "github_review_superseded" },
    });
    expect(await h.db.select().from(chatActions).where(and(
      eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_publication"),
    ))).toHaveLength(0);
    expect(f.responseWrites).toHaveLength(0);
    expect(f.reads()).toBe(1);
  });

  it("rechecks the head before resending a response rejected with a cached credential", async () => {
    const f = await automatic(true);
    const result = await f.execute("comment", answer);
    expect(f.attempts()).toBe(1);
    expect(f.responseWrites).toHaveLength(0);
    expect(result).toMatchObject({ status: "cancelled", receipt: { code: "stale_head", retryable: false } });
    expect(result).not.toHaveProperty("receipt.replyWriteStarted");
    expect(f.reads()).toBe(3);
  });

  it("settles a stale terminal notice without retrying maintenance", async () => {
    const f = await automatic();
    await h.db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, f.run.id));
    f.moveDuringLookup();
    const responses = githubResponseCommentService(h.db, f.providerFetch);
    const read = async () => (await h.db.select().from(chatActions).where(and(
      eq(chatActions.deliveryId, f.review.deliveryId), eq(chatActions.kind, "github_response_comment"),
    )))[0];
    // The inbound wake for this request acknowledges it too. While another pass
    // holds the publication lane, this one leaves the request for the next.
    await expect.poll(async () => {
      await responses.tryAcknowledge(f.review.deliveryId);
      return (await read())?.result?.final;
    }, { timeout: 15_000 }).toBe(true);
    expect(f.responseWrites).toHaveLength(0);
    const response = await read();
    expect(response).toMatchObject({ status: "cancelled", result: { code: "stale_head", final: true, retryable: false } });
    expect(await chatHistoryActionBlocks(h.db, response.id)).toBe(false);
    expect(f.reads()).toBe(1);
  });

  it("settles the shared progress comment for idle sleep when a push cancels the terminal notice", async () => {
    const f = await automatic();
    expect(await f.execute("update_comment", progress)).toMatchObject({ status: "processed" });
    expect(f.responseWrites.map(write => write.method)).toEqual(["POST"]);
    const read = async () => h.db.select().from(chatActions).where(and(
      eq(chatActions.endpointId, f.endpoint.id),
      inArray(chatActions.kind, ["github_response_comment", "github_pr_response_comment"]),
    ));
    const shared = (await read()).find(action => action.kind === "github_pr_response_comment")!;
    expect(shared.result).toMatchObject({ id: String(f.responseWrites[0].id), deliveryId: f.review.deliveryId, final: false });

    f.advance();
    const finishedAt = new Date();
    await h.db.update(heartbeatRuns).set({ status: "failed", finishedAt, updatedAt: finishedAt })
      .where(eq(heartbeatRuns.id, f.run.id));
    const responses = githubResponseCommentService(h.db, f.providerFetch);
    await expect.poll(async () => {
      await responses.tryAcknowledge(f.review.deliveryId);
      return (await read()).find(action => action.kind === "github_response_comment")?.result?.final;
    }, { timeout: 15_000 }).toBe(true);
    await responses.processPending();
    await responses.processTerminalResponses();

    expect(f.responseWrites).toHaveLength(1);
    const actions = await read();
    expect(actions).toHaveLength(2);
    expect(actions.find(action => action.kind === "github_response_comment")).toMatchObject({
      deliveryId: f.review.deliveryId, status: "cancelled", result: { code: "stale_head", final: true, retryable: false },
    });
    for (const action of actions) {
      expect(await chatHistoryActionBlocks(h.db, action.id), action.kind).toBe(false);
    }
    expect(actions.find(action => action.id === shared.id)).toMatchObject({
      status: "processed", result: { ...shared.result, final: true },
    });
  });

  it("keeps a manual answer without retiring a stale coalesced review's legacy placeholder", async () => {
    const f = await automatic();
    await f.execute("update_comment", progress);
    const [main] = [...f.responseComments.values()];
    // The old per-request receipt points at a different comment than the shared target.
    const old = { ...main, id: main.id + 10 };
    f.responseComments.set(old.id, old);
    await h.db.update(chatActions).set({ result: { id: String(old.id), final: false } }).where(and(
      eq(chatActions.deliveryId, f.review.deliveryId), eq(chatActions.kind, "github_response_comment"),
    ));
    const [conversation] = await h.readChatConversationsByEndpointId(f.endpoint.id);
    const thread = makeThread({ channelId: f.event.repository, id: conversation.externalThreadId }).thread;
    await h.deliverMessage({
      callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread, trigger: "mention",
      message: makeMessage({ id: "8202", text: "Please respond", userId: f.event.author.id, userName: f.event.author.login, mentioned: true }),
    });
    const manual = await h.chatWakeContext({
      endpointId: f.endpoint.id, issueId: conversation.issueId, provider: "github", providerMessageId: "8202",
    });
    await h.db.update(heartbeatRuns).set({ contextSnapshot: {
      ...manual, wakeCommentIds: [f.run.contextSnapshot?.wakeCommentId, manual.wakeCommentId],
    } }).where(eq(heartbeatRuns.id, f.run.id));
    // The inbound mention can acknowledge itself on the shared comment.
    expect(f.responseWrites.every(write => write.id === main.id)).toBe(true);
    const beforePush = f.responseWrites.length;
    f.advance();
    const reads = f.reads();
    expect(await f.execute("comment", answer)).toMatchObject({ status: "processed" });
    expect(f.responseWrites.slice(beforePush).map(write => write.id)).toEqual([main.id]);
    expect(main.body).toContain(answer.body);
    expect(old.body).toContain(progress.body);
    const [sibling] = await h.db.select().from(chatActions).where(and(
      eq(chatActions.deliveryId, f.review.deliveryId), eq(chatActions.kind, "github_response_comment"),
    ));
    expect(sibling).toMatchObject({ status: "cancelled", result: { code: "stale_head", final: true, retryable: false } });
    expect(await chatHistoryActionBlocks(h.db, sibling.id)).toBe(false);
    expect(f.reads() - reads).toBe(1);
  });

  it("still posts progress and edits it with the final answer for a manual pull request", async () => {
    const f = await reviews.publicationRetryFixture();
    // A manual request needs no pull read to publish a response.
    expect(f.responseWrites.map(write => write.method)).toEqual(["POST"]);
    f.setSupplementalProviderFetch(null);
    await f.service.execute(f.session, "update_comment", progress);
    await f.service.execute(f.session, "comment", answer);
    const [queued, update, final] = f.responseWrites;
    expect(f.responseWrites.map(write => write.method)).toEqual(["POST", "PATCH", "PATCH"]);
    expect(update).toMatchObject({ id: queued.id, body: expect.stringContaining(progress.body) });
    expect(final).toMatchObject({ id: queued.id, body: expect.stringContaining(answer.body) });
  });
});
