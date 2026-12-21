// Ours (fork-only): a chat Send while an earlier person message already waits to be steered first (the queue's head, as
// findAutomaticSteeringHead picks it). The head is steered, and once it is steered and unanswered the server holds the next
// message for its own turn (holdsUnansweredSteer). The queue read must say so from the start: sendWouldSteer is false, and
// each later message carries automaticHold "next_run", so the page never shows it as "Sending into this reply" first.
// Real embedded Postgres and the real route, as chat-send-would-steer.fork.integration.test.ts. A Queue pick acts as before.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";

import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a chat Send behind a message that waits to be steered first", () => {
  const ctx = useEmbeddedPostgres("paperclip-chat-send-would-steer-queued-head-");
  const previous = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  beforeAll(() => { process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; });
  afterAll(() => {
    if (previous === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previous;
  });

  /** A chat with a running native reply. By default no message woke it (so a later message is steerable). */
  async function seed(input: { runtimeConfig?: Record<string, unknown>; context?: Record<string, unknown> } = {}) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Send behind a queued head");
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
  async function readThenSend(f: Chat, body: string, mode: "steer" | "queue" = "steer") {
    const read = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    const clientRequestId = randomUUID();
    const sent = await request(f.app).post(`/api/issues/${f.issueId}/comments`)
      .send({ body, clientRequestId, chatDelivery: { mode, runId: f.runId } });
    const [saved] = await ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.clientRequestId, clientRequestId)));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const head = await findAutomaticSteeringHead(ctx.db, issue!, run!, false);
    return { readStatus: read.status, sendWouldSteer: read.body?.sendWouldSteer, sendStatus: sent.status,
      steered: Boolean(saved) && head?.commentId === saved!.id };
  }

  /** The queue read's entries as the page sees them: the message and its hold. */
  async function readHolds(f: Chat) {
    const read = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    const entries = (read.body?.entries ?? []) as Array<{ comment: { body: string }; automaticHold?: string }>;
    return { status: read.status, sendWouldSteer: read.body?.sendWouldSteer,
      holds: Object.fromEntries(entries.map(entry => [entry.comment.body, entry.automaticHold ?? null])) };
  }

  it("the first message steers; a second sent while it waits is not steered in and is held for its own turn", async () => {
    const f = await seed();
    expect(await readThenSend(f, "first message")).toEqual({ readStatus: 200, sendWouldSteer: true, sendStatus: 201, steered: true });
    expect(await readHolds(f)).toEqual({ status: 200, sendWouldSteer: false, holds: { "first message": null } });
    // The page reads false, so it sends the second message as an ordinary Send: the queue's head stays the first one.
    expect(await readThenSend(f, "second message")).toEqual({ readStatus: 200, sendWouldSteer: false, sendStatus: 201, steered: false });
    expect(await readHolds(f)).toEqual({ status: 200, sendWouldSteer: false,
      holds: { "first message": null, "second message": "next_run" } });
  }, 60_000);

  it("a Queue pick behind the head is not marked: it acts as before", async () => {
    const f = await seed();
    await readThenSend(f, "first message");
    await readThenSend(f, "kept for later", "queue");
    expect(await readHolds(f)).toEqual({ status: 200, sendWouldSteer: false,
      holds: { "first message": null, "kept for later": null } });
  }, 60_000);

  it("with nothing waiting to be steered, the first Send is still steered and not held", async () => {
    const f = await seed();
    expect(await readHolds(f)).toEqual({ status: 200, sendWouldSteer: true, holds: {} });
    await readThenSend(f, "only message");
    expect((await readHolds(f)).holds).toEqual({ "only message": null });
  }, 60_000);
});
