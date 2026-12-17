// Ours (fork-only): the chat queue read says whether a text-only Send with Steer chosen now would be sent into the live
// reply (sendWouldSteer), so the page offers Steer only then. It is decided by the same checks the Send takes: the
// conversation delivery hold (a reached daily limit, a pause), the carried multi-message opening, the first reply the
// run owes, a queued /new, and the live session's steering capability. Each case below reads the flag, then makes the
// Send and asks the queue's own selection (findAutomaticSteeringHead, what the steering worker uses) whether the
// message is steered: the two must agree. A Send with files is never steered (steering carries text only).
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { reconsiderQueuedCommentSteering, steerCommittedQueuedComment } from "../modules/wake-queue/adapters/automatic-comment-steering.js";

// The live reply's provider session is not run here: its steering state and steer call are the stand-in the explicit
// Steer suite uses. Everything else (the route, the queue, the holds) is the product's, on real Postgres.
const steer = vi.hoisted(() => vi.fn());
const steeringState = vi.hoisted(() => vi.fn());
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>(),
  steerNativeSession: steer, getNativeSessionSteeringState: steeringState,
}));
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("whether a chat Send would steer (sendWouldSteer) agrees with the Send", () => {
  const ctx = useEmbeddedPostgres("paperclip-chat-send-would-steer-");
  beforeEach(() => {
    steeringState.mockResolvedValue({ disposition: "available", activeTurnId: "reply-turn" });
    steer.mockRejectedValue(new Error("no live provider session in this test"));
  });
  afterEach(() => { steer.mockReset(); steeringState.mockReset(); });

  /** A minute ago, but never before today (UTC): the daily run limit counts today's runs. */
  const startedAt = () => {
    const today = new Date(); today.setUTCHours(0, 0, 0, 0);
    return new Date(Math.max(Date.now() - 60_000, today.getTime() + 1));
  };

  /** A chat with a running native reply. By default no message woke it (so a later message is steerable). */
  async function seed(input: { runtimeConfig?: Record<string, unknown>; context?: Record<string, unknown> } = {}) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Send would steer");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Coordinator", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: input.runtimeConfig ?? {} }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", createdAt: startedAt(), startedAt: startedAt(),
      contextSnapshot: { issueId, taskId: issueId, ...input.context } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    // The reply's runner announced its turn (a steer names the turn it goes into).
    await ctx.db.insert(heartbeatRunEvents).values({ companyId, runId, agentId: agent!.id, seq: 1, eventType: "turn.started",
      payload: { prpEvent: { turnId: "reply-turn" } } });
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
    // The Send's own steering attempt (the route starts it after the commit), run to its end, and once more.
    await reconsiderQueuedCommentSteering(ctx.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId });
    await steerCommittedQueuedComment(ctx.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId }).catch(() => undefined);
    const steered = Boolean(saved) && steer.mock.calls.some(([input]) => String((input as { message?: unknown }).message ?? "")
      .includes("and one more thing"));
    return { readStatus: read.status, sendWouldSteer: read.body?.sendWouldSteer, sendStatus: sent.status, steered };
  }

  it("a live reply that can take a steer: true, and the Send is steered", async () => {
    const observed = await readThenSend(await seed());
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
  }, 60_000);

  it("the agent's daily limit holds the message: false, and the Send is not steered", async () => {
    // The running reply is today's one run.
    const observed = await readThenSend(await seed({ runtimeConfig: { heartbeat: { maxDailyRuns: 1 } } }));
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
  }, 60_000);

  // Whether a reply that still owes its first answer takes a steer depends on the line: with the first-reply hold it
  // does not; where the hold is gone it does, and the steer carries a note that the opening is unanswered. The hold's
  // removal adds that note (queued-comment-steering.ts steeredOpeningNote), so its presence says which line this is.
  it("the reply still owes its first answer to the message that woke it: the read and the Send follow the first-reply hold", async () => {
    const steering = await import("../services/queued-comment-steering.js") as Record<string, unknown>;
    const holdGone = typeof steering.steeredOpeningNote === "function";
    const f = await seed();
    const openingId = randomUUID();
    await ctx.db.insert(issueComments).values({ id: openingId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "the opening", createdAt: new Date(Date.now() - 90_000) });
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
      wakeCommentId: openingId, wakeCommentIds: [openingId] } }).where(eq(heartbeatRuns.id, f.runId));
    const observed = await readThenSend(f);
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: holdGone, sendStatus: 201, steered: holdGone });
  }, 60_000);

  it("a carried opening of several messages: false, and the Send is not steered", async () => {
    const f = await seed();
    const [a, b] = [randomUUID(), randomUUID()];
    await ctx.db.insert(issueComments).values([a, b].map((id, index) => ({ id, companyId: f.companyId, issueId: f.issueId,
      authorType: "user" as const, authorUserId: f.userId, body: `opening ${index}`, createdAt: new Date(Date.now() - 90_000 + index) })));
    // A run the two-message opening batch woke, which has already replied once: the batch still finishes on its own.
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
      wakeCommentId: a, wakeCommentIds: [a, b], carriedQuestionCommentIds: [a, b] } }).where(eq(heartbeatRuns.id, f.runId));
    await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, createdByRunId: f.runId, body: "On the first one: done.", createdAt: new Date(Date.now() - 30_000) });
    const observed = await readThenSend(f);
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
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
    steeringState.mockResolvedValue({ disposition: "unsupported", activeTurnId: null });
    const read = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    expect({ status: read.status, sendWouldSteer: read.body?.sendWouldSteer }).toEqual({ status: 200, sendWouldSteer: false });
  }, 60_000);

  it("a person's Stop of the reply is in progress: false, and the Send is not steered", async () => {
    const f = await seed();
    await ctx.db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date().toISOString(), userId: f.userId } } })
      .where(eq(heartbeatRuns.id, f.runId));
    expect(await readThenSend(f)).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
  }, 60_000);

  it("the steer countdown is on (a person's message waits for its countdown): false, and the Send is not steered now", async () => {
    const f = await seed();
    await instanceSettingsService(ctx.db).updateExperimental({ enableQueuedMessageSteerCountdown: true });
    try {
      expect(await readThenSend(f)).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
    } finally { await instanceSettingsService(ctx.db).updateExperimental({ enableQueuedMessageSteerCountdown: false }); }
  }, 60_000);

  it("the live session cannot take a steer at the moment (temporarily unavailable): false, and the Send is not steered now", async () => {
    const f = await seed();
    steeringState.mockResolvedValue({ disposition: "temporarily_unavailable", activeTurnId: null });
    expect(await readThenSend(f)).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
  }, 60_000);

  it("an older person's message saved before the reply started still waits (held for the next run): false, and the Send is not steered", async () => {
    const f = await seed();
    // A message saved before the run was created, not in its opening, still queued on its comment wake.
    const [older] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "an older question", createdAt: new Date(Date.now() - 120_000) }).returning();
    await ctx.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: f.userId, idempotencyKey: `conversation-comment:${older!.id}`,
      payload: { issueId: f.issueId, commentId: older!.id, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: older!.id, wakeCommentIds: [older!.id] } } });
    const observed = await readThenSend(f);
    // Nothing overtakes it: the new message queues behind it (behind_held).
    expect(observed).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
  }, 60_000);

  it("a card answer queued in the chat goes as the next turn, and later input waits behind it: false, and the Send is not steered", async () => {
    const f = await seed();
    await ctx.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      triggerDetail: "system", reason: "issue_interaction_answered", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: f.userId,
      payload: { issueId: f.issueId, mutation: "interaction", interactionId: randomUUID(), interactionStatus: "answered" } });
    expect(await readThenSend(f)).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
  }, 60_000);

  it("no live reply: false", async () => {
    const f = await seed();
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await ctx.db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    const read = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    expect({ status: read.status, sendWouldSteer: read.body?.sendWouldSteer }).toEqual({ status: 200, sendWouldSteer: false });
  }, 60_000);
});
