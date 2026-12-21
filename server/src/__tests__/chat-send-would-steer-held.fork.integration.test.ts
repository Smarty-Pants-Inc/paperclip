// Ours (fork-only): the chat queue says whether a text-only Send with Steer chosen now would be steered
// into the live reply (sendWouldSteer), and the steering selection must agree with it. While an earlier
// steer is still unanswered in this reply, the next Send is not held for it: it goes into the same reply, so the
// prediction is true and the selection steers it.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";

import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("whether a chat Send would steer when an earlier steer is unanswered", () => {
  const ctx = useEmbeddedPostgres("paperclip-chat-send-would-steer-held-");
  const previous = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  beforeAll(() => { process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; });
  afterAll(() => {
    if (previous === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previous;
  });

  /** A chat with a running native reply. By default no message woke it (so a later message is steerable). */
  async function seed(input: { runtimeConfig?: Record<string, unknown>; context?: Record<string, unknown> } = {}) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Send would steer");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Coordinator", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: input.runtimeConfig ?? {} }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", createdAt: new Date(), startedAt: new Date(),
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId, taskId: issueId, ...input.context } });
    await ctx.db.insert(heartbeatRunEvents).values({ companyId, runId, agentId: agent!.id, seq: 1,
      eventType: "turn.started", payload: { prpEvent: { turnId: "reply-turn" } } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    return { companyId, userId, actor, agentId: agent!.id, issueId, runId, app: routeApp(ctx.db, actor, issueRoutes) };
  }
  type Chat = Awaited<ReturnType<typeof seed>>;

  /** What the page reads, then what the Send does: the flag, and whether the queue's selection steers the message. */
  async function readThenSend(f: Chat) {
    const read = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    const clientRequestId = randomUUID();
    const sent = await request(f.app).post(`/api/issues/${f.issueId}/comments`)
      .send({ body: "and one more thing", clientRequestId, chatDelivery: { mode: "steer", runId: f.runId } });
    const [saved] = await ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.clientRequestId, clientRequestId)));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const head = await findAutomaticSteeringHead(ctx.db, issue!, run!, false);
    return { readStatus: read.status, sendWouldSteer: read.body?.sendWouldSteer, sendStatus: sent.status,
      steered: Boolean(saved) && head?.commentId === saved!.id };
  }

  /** Save an earlier person message into the live chat, returned with the run it was steered into. */
  async function saveEarlierMessage(f: Chat) {
    const earlierId = randomUUID();
    await ctx.db.insert(issueComments).values({ id: earlierId, companyId: f.companyId, issueId: f.issueId,
      authorType: "user", authorUserId: f.userId, body: "the earlier message", createdAt: new Date() });
    return earlierId;
  }

  it("an earlier acknowledged steer with no reply receipt: true, and the Send is steered", async () => {
    const f = await seed();
    const earlierId = await saveEarlierMessage(f);
    await ctx.db.update(heartbeatRuns).set({ resultJson: {
      queuedSteeringAcknowledgements: { [earlierId]: { status: "acknowledged" } },
    } }).where(eq(heartbeatRuns.id, f.runId));
    const observed = await readThenSend(f);
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
  }, 60_000);

  it.each([
    ["an automatic send still pending", "pendingAuto"],
    ["a routed steer still pending", "pendingRouted"],
  ])("an earlier steer still being sent (%s): true, and the Send is steered", async (_label, shape) => {
    const f = await seed();
    const earlierId = await saveEarlierMessage(f);
    const earlierQueueId = randomUUID();
    const resultJson = shape === "pendingAuto"
      ? { automaticSteeringSends: [{ attemptId: randomUUID(), queueId: earlierQueueId, commentId: earlierId,
          ownerBootId: randomUUID(), ownerGeneration: 0, turnId: "reply-turn", state: "pending",
          recordedAt: new Date().toISOString() }] }
      : { nativeSteeringCommands: [{ attemptId: randomUUID(), input: { queueId: earlierQueueId, commentId: earlierId,
          targetRunId: f.runId, revision: "1" }, messageDigest: "0".repeat(64), turnId: "reply-turn", state: "pending",
          authority: { userId: f.userId } }] };
    await ctx.db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, f.runId));
    const observed = await readThenSend(f);
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
  }, 60_000);

  it("an earlier steer answered by a reply receipt: true, and the Send is steered", async () => {
    const f = await seed();
    const earlierId = await saveEarlierMessage(f);
    await ctx.db.update(heartbeatRuns).set({ resultJson: {
      continuousReplies: { "reply-receipt": { commentId: randomUUID(), questionCommentIds: [earlierId] } },
    } }).where(eq(heartbeatRuns.id, f.runId));
    const observed = await readThenSend(f);
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
  }, 60_000);
});
