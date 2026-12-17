import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { steerCommittedQueuedComment } from "../modules/wake-queue/adapters/automatic-comment-steering.js";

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

// A person's explicit Steer of one chat message at Send beats the agent's 'queue' default: the request is accepted, the
// message is saved once with no delivery intent, and the queue's own selection under lock (the one the automatic
// steering worker and its locked recheck use) takes that message for the running reply. Real Postgres through the real
// chat Send route and the real conversation delivery; PARTIAL: no live provider session (delivery itself is not run).
describeEmbeddedPostgres("a person's explicit Steer against the agent's default", () => {
  const ctx = useEmbeddedPostgres("paperclip-agent-chat-explicit-steer-");
  afterEach(() => { steer.mockReset(); steeringState.mockReset(); });

  /** A chat whose Runner agent has `runtimeConfig`, with a reply running that no message woke (so later messages are steerable). */
  async function seed(runtimeConfig: Record<string, unknown>) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Explicit steer");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Coordinator", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", createdAt: new Date(Date.now() - 60_000), startedAt: new Date(Date.now() - 60_000),
      contextSnapshot: { issueId, taskId: issueId } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    return { companyId, actor, agentId: agent!.id, issueId, runId, app: routeApp(ctx.db, actor, issueRoutes) };
  }

  /** Send one chat message, then read what was saved and what the queue's selection would steer into the reply. */
  async function send(f: Awaited<ReturnType<typeof seed>>, extra: Record<string, unknown> = {}) {
    const clientRequestId = randomUUID();
    const res = await request(f.app).post(`/api/issues/${f.issueId}/comments`)
      .send({ body: "and one more thing", clientRequestId, ...extra });
    const saved = await ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.clientRequestId, clientRequestId)));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const head = await findAutomaticSteeringHead(ctx.db, issue!, run!, false);
    return { status: res.status, rows: saved.length, intent: saved[0]?.chatDeliveryIntent ?? null,
      steered: Boolean(saved[0]) && head?.commentId === saved[0]!.id, id: saved[0]?.id ?? null };
  }

  it("an explicit Steer at Send is steered into the running reply although the agent's default is queue", async () => {
    const f = await seed({ heartbeat: { chatDelivery: "queue" } });
    const observed = await send(f, { chatDelivery: { mode: "steer", runId: f.runId } });
    process.stdout.write(`EXPLICIT_STEER_QUEUE ${JSON.stringify(observed)}\n`);
    expect(observed).toMatchObject({ status: 201, rows: 1, intent: null, steered: true });
  }, 60_000);

  // The live run's acknowledgement: the automatic steering worker (steerCommittedQueuedComment, as the Send's delivery wakes
  // it) steers the explicitly steered message into the running reply's turn, and the run records its acknowledgement.
  it("the running reply acknowledges an explicit Steer although the agent's default is queue", async () => {
    const f = await seed({ heartbeat: { chatDelivery: "queue" } });
    await ctx.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1,
      eventType: "turn.started", payload: { prpEvent: { turnId: "reply-turn" } } });
    steeringState.mockResolvedValue({ disposition: "available", activeTurnId: "reply-turn" });
    steer.mockImplementation(async (input: { onAcknowledged?: () => Promise<void> }) => {
      await input.onAcknowledged?.();
      return { turnId: "reply-turn" };
    });
    const sent = await send(f, { chatDelivery: { mode: "steer", runId: f.runId } });
    await steerCommittedQueuedComment(ctx.db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId }).catch(() => undefined);
    // The Send's own delivery also starts the worker in the background; whichever run of it steers records the
    // acknowledgement, so it is awaited (bounded), not read at once.
    const acknowledgement = async () => {
      const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const receipts = ((run!.resultJson ?? {}) as Record<string, unknown>).queuedSteeringAcknowledgements as Record<string, { status?: string; turnId?: string }> | undefined;
      return sent.id ? receipts?.[sent.id] ?? null : null;
    };
    await vi.waitFor(async () => { if (!await acknowledgement()) throw new Error("not acknowledged yet"); },
      { timeout: 10_000, interval: 50 }).catch(() => undefined);
    const observed = { status: sent.status, rows: sent.rows, intent: sent.intent,
      acknowledged: await acknowledgement(),
      steeredInto: steer.mock.calls.filter(([input]) => (input as { correlationId?: string }).correlationId === sent.id)
        .map(([input]) => (input as { runId?: string; expectedTurnId?: string })).map(input => ({ runId: input.runId, expectedTurnId: input.expectedTurnId })) };
    process.stdout.write(`EXPLICIT_STEER_ACK ${JSON.stringify(observed)}\n`);
    expect(observed).toMatchObject({ status: 201, rows: 1, intent: null, acknowledged: { status: "acknowledged", turnId: "reply-turn" } });
    expect(observed.steeredInto).toEqual([{ runId: f.runId, expectedTurnId: "reply-turn" }]);
  }, 60_000);

  // What must still work: under 'interrupt' an explicit Steer also goes into the reply; a plain Send under 'queue' is held.
  it("an explicit Steer under the interrupt default is steered; a plain Send under queue is held with its Queue intent", async () => {
    const interrupting = await seed({ heartbeat: { chatDelivery: "interrupt" } });
    const steered = await send(interrupting, { chatDelivery: { mode: "steer", runId: interrupting.runId } });
    const queuing = await seed({ heartbeat: { chatDelivery: "queue" } });
    const plain = await send(queuing);
    process.stdout.write(`EXPLICIT_STEER_PINS ${JSON.stringify({ steered, plain })}\n`);
    expect(steered).toMatchObject({ status: 201, rows: 1, intent: null, steered: true });
    expect(plain).toMatchObject({ status: 201, rows: 1, intent: { mode: "queue", runId: queuing.runId }, steered: false });
  }, 60_000);
});
