import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// A person's explicit Steer of one chat message at Send beats the agent's 'queue' default: the request is accepted, the
// message is saved once with no delivery intent, and the queue's own selection under lock (the one the automatic
// steering worker and its locked recheck use) takes that message for the running reply. Real Postgres through the real
// chat Send route and the real conversation delivery; PARTIAL: no live provider session (delivery itself is not run).
describeEmbeddedPostgres("a person's explicit Steer against the agent's default", () => {
  const ctx = useEmbeddedPostgres("paperclip-agent-chat-explicit-steer-");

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
      steered: Boolean(saved[0]) && head?.commentId === saved[0]!.id };
  }

  it("an explicit Steer at Send is steered into the running reply although the agent's default is queue", async () => {
    const f = await seed({ heartbeat: { chatDelivery: "queue" } });
    const observed = await send(f, { chatDelivery: { mode: "steer", runId: f.runId } });
    process.stdout.write(`EXPLICIT_STEER_QUEUE ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ status: 201, rows: 1, intent: null, steered: true });
  }, 60_000);

  // What must still work: under 'interrupt' an explicit Steer also goes into the reply; a plain Send under 'queue' is held.
  it("an explicit Steer under the interrupt default is steered; a plain Send under queue is held with its Queue intent", async () => {
    const interrupting = await seed({ heartbeat: { chatDelivery: "interrupt" } });
    const steered = await send(interrupting, { chatDelivery: { mode: "steer", runId: interrupting.runId } });
    const queuing = await seed({ heartbeat: { chatDelivery: "queue" } });
    const plain = await send(queuing);
    process.stdout.write(`EXPLICIT_STEER_PINS ${JSON.stringify({ steered, plain })}\n`);
    expect(steered).toEqual({ status: 201, rows: 1, intent: null, steered: true });
    expect(plain).toMatchObject({ status: 201, rows: 1, intent: { mode: "queue", runId: queuing.runId }, steered: false });
  }, 60_000);
});
