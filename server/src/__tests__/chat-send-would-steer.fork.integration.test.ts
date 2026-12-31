// Ours (fork-only): the chat queue read says whether a text-only Send with Steer chosen now would be sent into the live
// reply (sendWouldSteer), so the page offers Steer only then. It is decided by the same checks the Send takes: the
// conversation delivery hold (a reached daily limit, a pause), the carried multi-message opening, the first reply the
// run owes, a queued /new, and the live session's steering capability. Each case below reads the flag, then makes the
// Send and asks the queue's own selection (findAutomaticSteeringHead, what the steering worker uses) whether the
// message is steered: the two must agree. A Send with files is never steered (steering carries text only).
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";

import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("whether a chat Send would steer (sendWouldSteer) agrees with the Send", () => {
  const ctx = useEmbeddedPostgres("paperclip-chat-send-would-steer-");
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

  it("a live reply that can take a steer: true, and the Send is steered", async () => {
    const observed = await readThenSend(await seed());
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
  }, 60_000);

  it("the daily limit defers an explicit Steer, then the wake retains it despite the Queue default", async () => {
    const f = await seed({ runtimeConfig: { heartbeat: { maxDailyRuns: 1, chatDelivery: "queue" } } });
    expect(await readThenSend(f)).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
    const [saved] = await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(saved?.metadata?.chatExplicitSteer).toEqual({ runId: f.runId });
    await ctx.db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() - 86_400_000) }).where(eq(heartbeatRuns.id, f.runId));
    const [chat] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const heartbeat = heartbeatService(ctx.db);
    try {
      await deliverConversationComments(ctx.db, chat!, heartbeat.wakeup);
      const [wake] = await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey,
        `conversation-comment:${saved!.id}`));
      expect(wake?.payload?.chatExplicitSteer).toEqual({ runId: f.runId });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 60_000);

  it("an explicit Steer wins over the agent's Queue default at selection", async () => {
    const f = await seed({ runtimeConfig: { heartbeat: { chatDelivery: "queue" } } });
    expect(await readThenSend(f)).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
  }, 60_000);

  it("a single opening still awaiting its first answer permits a steer", async () => {
    const f = await seed();
    const openingId = randomUUID();
    await ctx.db.insert(issueComments).values({ id: openingId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "the opening", createdAt: new Date(Date.now() - 90_000) });
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
      wakeCommentId: openingId, wakeCommentIds: [openingId] } }).where(eq(heartbeatRuns.id, f.runId));
    const observed = await readThenSend(f);
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
  }, 60_000);

  it("a carried opening of several messages: true, and the Send is steered", async () => {
    const f = await seed();
    const [a, b] = [randomUUID(), randomUUID()];
    await ctx.db.insert(issueComments).values([a, b].map((id, index) => ({ id, companyId: f.companyId, issueId: f.issueId,
      authorType: "user" as const, authorUserId: f.userId, body: `opening ${index}`, createdAt: new Date(Date.now() - 90_000 + index) })));
    // A run the two-message opening batch woke, which has already replied once: a later Send still joins it.
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
      wakeCommentId: b, wakeCommentIds: [a, b], carriedQuestionCommentIds: [a, b] }, driverKind: "pi_rpc" }).where(eq(heartbeatRuns.id, f.runId));
    await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, createdByRunId: f.runId, body: "On the first one: done.", createdAt: new Date(Date.now() - 30_000) });
    const observed = await readThenSend(f);
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
  }, 60_000);

  it("a /new waiting in the queue: false, and the Send is not steered", async () => {
    const f = await seed();
    const resetId = randomUUID();
    await ctx.db.insert(issueComments).values({ id: resetId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "/new", clientRequestId: randomUUID() });
    await ctx.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: f.userId, idempotencyKey: `conversation-comment:${resetId}`,
      payload: { issueId: f.issueId, commentId: resetId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        source: "issue.comment", wakeReason: "issue_commented", commentId: resetId, wakeCommentId: resetId, wakeCommentIds: [resetId] } } });
    const observed = await readThenSend(f);
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
  }, 60_000);

  it("the live session cannot steer (an OpenCode turn, say): false", async () => {
    const f = await seed();
    await ctx.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 2,
      eventType: "session.capabilities.updated", payload: { prpEvent: { payload: { turnControls: { steering: false } } } } });
    const read = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    expect({ status: read.status, sendWouldSteer: read.body?.sendWouldSteer }).toEqual({ status: 200, sendWouldSteer: false });
  }, 60_000);

  it("no live reply: false", async () => {
    const f = await seed();
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await ctx.db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    const read = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    expect({ status: read.status, sendWouldSteer: read.body?.sendWouldSteer }).toEqual({ status: 200, sendWouldSteer: false });
  }, 60_000);
});
