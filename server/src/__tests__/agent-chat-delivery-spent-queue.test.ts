import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { steerCommittedQueuedComment } from "../modules/wake-queue/adapters/automatic-comment-steering.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { prepareConversationTurn } from "../services/agent-conversations.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";

// The live reply's provider session is not run here. Its two calls are the stand-in the upstream GitHub steering suite
// uses: the session's steering state, and its steer call, which acknowledges the message (onAcknowledged) and names the
// turn it joined. Everything between (the queue, the lock, the turn binding, the acknowledgement record) is the product's.
const steer = vi.hoisted(() => vi.fn());
const steeringState = vi.hoisted(() => vi.fn());
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>(),
  steerNativeSession: steer, getNativeSessionSteeringState: steeringState,
}));
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// A person pressed Queue at Send while a reply ran. The reply ended; the run owed that message failed to start, and the
// release hook parked the message (requeueNativePreDispatchInput); the next reply's opening did not take it. A Queue
// choice whose reply has ended is spent: the parked message is steered into the next running reply and acknowledged
// there, instead of waiting forever behind its old choice. Real Postgres through the real chat Send route (which saves
// the Queue choice), the real release hook and the real steering worker; PARTIAL: no live provider session.
describeEmbeddedPostgres("a person's spent Queue choice never strands the message", () => {
  const ctx = useEmbeddedPostgres("paperclip-agent-chat-spent-queue-");
  afterEach(() => { steer.mockReset(); steeringState.mockReset(); });

  /** A Pi chat with a reply R1 running that no message woke. */
  async function seed(runtimeConfig: Record<string, unknown> = {}) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Spent queue");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Coordinator", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig }).returning();
    const issueId = randomUUID(), firstReply = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" });
    await ctx.db.insert(heartbeatRuns).values({ id: firstReply, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", responsibleUserId: userId, createdAt: new Date(Date.now() - 120_000),
      startedAt: new Date(Date.now() - 120_000), contextSnapshot: { issueId, taskId: issueId } });
    await ctx.db.update(issues).set({ executionRunId: firstReply }).where(eq(issues.id, issueId));
    return { companyId, userId, agentId: agent!.id, issueId, firstReply, app: routeApp(ctx.db, actor, issueRoutes) };
  }
  type Chat = Awaited<ReturnType<typeof seed>>;
  /** The messages a run's opening carries: its queued input and the message that woke it. */
  const openingCommentIds = (context: Record<string, unknown>) =>
    [...queuedCommentIdsFromRunContext(context), ...(typeof context.wakeCommentId === "string" ? [context.wakeCommentId] : [])];

  async function send(f: Chat, body: string, chatDelivery?: Record<string, unknown>) {
    const clientRequestId = randomUUID();
    const res = await request(f.app).post(`/api/issues/${f.issueId}/comments`).send({ body, clientRequestId, chatDelivery });
    const [saved] = await ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.clientRequestId, clientRequestId)));
    return { status: res.status, id: saved?.id ?? null, intent: saved?.chatDeliveryIntent ?? null };
  }

  /**
   * R1 ends. The run owed the queued message takes its wake and fails before any provider work; the release hook parks
   * the message. Then the next reply R2 runs, its opening prepared without the parked message.
   */
  async function failedStartThenNextReply(f: Chat, messageId: string, options: { nextReply?: boolean } = {}) {
    const now = Date.now();
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(now - 60_000) })
      .where(eq(heartbeatRuns.id, f.firstReply));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const [wake] = await ctx.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`, eq(agentWakeupRequests.status, "deferred_issue_execution")));
    const failedStart = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: failedStart, companyId: f.companyId, agentId: f.agentId, status: "failed",
      runtimeMode: "native", invocationSource: "on_demand", responsibleUserId: f.userId, wakeupRequestId: wake?.id ?? null,
      createdAt: new Date(now - 50_000), finishedAt: new Date(now - 45_000), errorCode: "adapter_failed",
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: messageId, wakeCommentIds: [messageId],
        conversationSessionGeneration: issue!.conversationSessionGeneration },
      resultJson: { executionRecovery: { providerWorkStarted: false } } });
    if (wake) await ctx.db.update(agentWakeupRequests).set({ status: "claimed", runId: failedStart }).where(eq(agentWakeupRequests.id, wake.id));
    await ctx.db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    await requeueNativePreDispatchInput(ctx.db, { id: failedStart, companyId: f.companyId });
    const parked = await ctx.db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${failedStart}`)));
    if (options.nextReply === false) return { nextReply: "", parkedWithIt: parked.some(row => JSON.stringify(row.payload).includes(messageId)),
      parkedAsInputOnly: parked.some(row => (row.payload as Record<string, unknown>).preDispatchInputOnly === true) };
    const nextReply = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: nextReply, companyId: f.companyId, agentId: f.agentId, status: "running",
      runtimeMode: "native", invocationSource: "on_demand", responsibleUserId: f.userId, createdAt: new Date(now - 30_000),
      startedAt: new Date(now - 30_000), contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
        conversationSessionGeneration: issue!.conversationSessionGeneration } });
    await ctx.db.update(issues).set({ executionRunId: nextReply }).where(eq(issues.id, f.issueId));
    await ctx.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: nextReply, agentId: f.agentId, seq: 1,
      eventType: "turn.started", payload: { prpEvent: { turnId: "next-turn" } } });
    return { nextReply, parkedWithIt: parked.some(row => JSON.stringify(row.payload).includes(messageId)),
      parkedAsInputOnly: parked.some(row => (row.payload as Record<string, unknown>).preDispatchInputOnly === true) };
  }

  /** What the queue does with the message in the next reply: automatic selection, then the steering worker's delivery. */
  async function observe(f: Chat, messageId: string, nextReply: string) {
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, nextReply));
    const head = await findAutomaticSteeringHead(ctx.db, issue!, run!, false);
    steeringState.mockResolvedValue({ disposition: "available", activeTurnId: "next-turn" });
    steer.mockImplementation(async (input: { onAcknowledged?: () => Promise<void> }) => {
      await input.onAcknowledged?.();
      return { turnId: "next-turn" };
    });
    await steerCommittedQueuedComment(ctx.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId }).catch(() => undefined);
    // Any background run of the worker may be the one that steers; its acknowledgement is awaited (bounded) where the
    // selection picked the message or a steer was sent.
    const acknowledgement = async () => {
      const [after] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, nextReply));
      const receipts = ((after!.resultJson ?? {}) as Record<string, unknown>).queuedSteeringAcknowledgements as
        Record<string, { status?: string; turnId?: string }> | undefined;
      return receipts?.[messageId]?.status ?? null;
    };
    if (head?.commentId === messageId || steer.mock.calls.some(([input]) => (input as { correlationId?: string }).correlationId === messageId)) {
      await vi.waitFor(async () => { if (!await acknowledgement()) throw new Error("not acknowledged yet"); },
        { timeout: 10_000, interval: 50 }).catch(() => undefined);
    }
    return { picked: head?.commentId === messageId, acknowledged: await acknowledgement(),
      steeredInto: steer.mock.calls.filter(([input]) => (input as { correlationId?: string }).correlationId === messageId)
        .map(([input]) => (input as { runId?: string }).runId) };
  }

  it("a message queued at Send, parked after its run failed to start, is steered into the next reply and acknowledged", async () => {
    const f = await seed();
    const sent = await send(f, "after this, check the totals", { mode: "queue", runId: f.firstReply });
    const parking = await failedStartThenNextReply(f, sent.id!);
    const observed = { status: sent.status, intent: sent.intent ? { mode: sent.intent.mode, runId: sent.intent.runId } : null,
      ...parking, nextReply: undefined, ...await observe(f, sent.id!, parking.nextReply) };
    process.stdout.write(`SPENT_QUEUE ${JSON.stringify(observed)}\n`);
    expect(observed).toMatchObject({ status: 201, intent: { mode: "queue", runId: f.firstReply }, parkedWithIt: true,
      parkedAsInputOnly: true, picked: true, acknowledged: "acknowledged" });
    expect(observed.steeredInto).toEqual([parking.nextReply]);
  }, 60_000);

  it("the same under the agent's 'queue' default: the parked message keeps its steer", async () => {
    const f = await seed({ heartbeat: { chatDelivery: "queue" } });
    const sent = await send(f, "after this, check the totals", { mode: "queue", runId: f.firstReply });
    const parking = await failedStartThenNextReply(f, sent.id!);
    const observed = { ...parking, nextReply: undefined, ...await observe(f, sent.id!, parking.nextReply) };
    process.stdout.write(`SPENT_QUEUE_DEFAULT ${JSON.stringify(observed)}\n`);
    expect(observed).toMatchObject({ parkedWithIt: true, picked: true, acknowledged: "acknowledged" });
  }, 60_000);

  // A person's /new after the failed start: the parked message belongs to the session /new ended. The new session's
  // reply never takes it (its opening already does not), and it never holds the person's next message.
  it("after /new, input parked in the old session is neither steered nor acknowledged; the next message is", async () => {
    const f = await seed();
    const queued = await send(f, "after this, check the totals", { mode: "queue", runId: f.firstReply });
    const parking = await failedStartThenNextReply(f, queued.id!, { nextReply: false });
    // The person's /new: its run's turn preparation (prepareConversationTurn) starts the new session.
    const reset = await send(f, "/new");
    const [resetWake] = await ctx.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'commentId' = ${reset.id}`));
    const now = Date.now(), resetRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: resetRun, companyId: f.companyId, agentId: f.agentId, status: "running",
      runtimeMode: "native", invocationSource: "on_demand", responsibleUserId: f.userId, wakeupRequestId: resetWake?.id ?? null,
      createdAt: new Date(now - 20_000), startedAt: new Date(now - 20_000),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: reset.id, wakeCommentIds: [reset.id] } });
    if (resetWake) await ctx.db.update(agentWakeupRequests).set({ status: "claimed", runId: resetRun }).where(eq(agentWakeupRequests.id, resetWake.id));
    await ctx.db.update(issues).set({ executionRunId: resetRun }).where(eq(issues.id, f.issueId));
    const [resetRow] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, resetRun));
    const turn = await prepareConversationTurn(ctx.db, resetRow!);
    await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId,
      createdByRunId: resetRun, body: "Started a new conversation.", createdAt: new Date(now - 10_000) });
    await ctx.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: resetRun, agentId: f.agentId, seq: 1,
      eventType: "turn.started", payload: { prpEvent: { turnId: "next-turn" } } });
    const fresh = await send(f, "now, the release notes");
    const delivered = await observe(f, fresh.id!, resetRun);
    const [after] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, resetRun));
    const receipts = ((after!.resultJson ?? {}) as Record<string, unknown>).queuedSteeringAcknowledgements as Record<string, unknown> | undefined;
    const observed = { parkedWithIt: parking.parkedWithIt, reset: turn.reset,
      opening: openingCommentIds(turn.context).includes(queued.id!),
      oldSteered: steer.mock.calls.some(([input]) => (input as { correlationId?: string }).correlationId === queued.id),
      oldAcknowledged: Boolean(receipts?.[queued.id!]), fresh: delivered };
    process.stdout.write(`RESET_PARKED ${JSON.stringify(observed)}\n`);
    expect(observed).toMatchObject({ parkedWithIt: true, reset: true, opening: false, oldSteered: false, oldAcknowledged: false,
      fresh: { picked: true, acknowledged: "acknowledged" } });
    expect(observed.fresh.steeredInto).toEqual([resetRun]);
  }, 60_000);

  // What must still work: a Queue choice for the reply that is still running holds the message out of it, at selection and
  // at the worker, whatever else is waiting.
  it("a fresh Queue choice still holds its message out of the reply it was sent during", async () => {
    const f = await seed();
    const sent = await send(f, "after this, check the totals", { mode: "queue", runId: f.firstReply });
    const observed = await observe(f, sent.id!, f.firstReply);
    process.stdout.write(`FRESH_QUEUE ${JSON.stringify({ status: sent.status, ...observed })}\n`);
    expect(observed).toEqual({ picked: false, acknowledged: null, steeredInto: [] });
  }, 60_000);
});
