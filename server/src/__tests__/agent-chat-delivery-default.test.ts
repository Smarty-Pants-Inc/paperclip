import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { chatDeliveryForSend, readAgentChatDelivery } from "../services/agent-chat-delivery.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// An agent's own default for a person's chat message sent while its reply is in progress: runtimeConfig.heartbeat.chatDelivery
// = 'steer' | 'queue' | 'interrupt'. No value keeps today's behavior (the message is steered into the live turn). The
// choice a person makes for one message wins over the default.
describeEmbeddedPostgres("an agent's default chat delivery", () => {
  const ctx = useEmbeddedPostgres("paperclip-agent-chat-delivery-");

  /** A chat whose agent has `runtimeConfig`, with a reply running (or none). */
  async function seed(runtimeConfig: Record<string, unknown>, options: { running?: boolean } = {}) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Delivery");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Coordinator", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig }).returning();
    const issueId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" });
    const runId = randomUUID();
    if (options.running ?? true) {
      await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
        invocationSource: "on_demand", startedAt: new Date(), contextSnapshot: { issueId, taskId: issueId } });
      await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    }
    return { companyId, actor, agentId: agent!.id, issueId, runId, app: routeApp(ctx.db, actor, issueRoutes) };
  }
  async function send(f: Awaited<ReturnType<typeof seed>>, extra: Record<string, unknown> = {}) {
    const clientRequestId = randomUUID();
    const res = await request(f.app).post(`/api/issues/${f.issueId}/comments`)
      .send({ body: "and one more thing", clientRequestId, ...extra });
    const [saved] = await ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.clientRequestId, clientRequestId)));
    return { status: res.status, saved: saved ?? null, intent: saved?.chatDeliveryIntent ?? null };
  }

  it("holds a message sent while a reply runs when the agent's default is queue", async () => {
    const f = await seed({ heartbeat: { chatDelivery: "queue" } });
    const sent = await send(f);
    expect(sent.saved).not.toBeNull();
    expect(sent.intent).toMatchObject({ mode: "queue", runId: f.runId, state: "pending" });
  }, 60_000);

  it("saves an interrupt of the running reply for a person's explicit Interrupt, whatever the agent's default", async () => {
    // A saved default of interrupt is read as steer until an Interrupt keeps the chat's session (agent-chat-delivery-interrupt-default-steers.test.ts).
    const f = await seed({ heartbeat: { chatDelivery: "interrupt" } });
    const sent = await send(f, { chatDelivery: { mode: "interrupt", runId: f.runId } });
    expect(sent.saved).not.toBeNull();
    expect(sent.intent).toMatchObject({ mode: "interrupt", runId: f.runId, state: "pending" });
    // The saved intent is what the existing Interrupt flow reads (planQueuedCommentInterrupt, dispatchQueuedCommentInterrupt:
    // cancel the run it names, then promote the saved message as a new run). That flow's own end (the cancel of a real
    // native run) is covered by the queued-comment dispatch route tests; the bare run here has no provider to stop.
  }, 60_000);

  it("keeps today's behavior with no default, with steer, or with a value that is not one of the three", async () => {
    for (const runtimeConfig of [{}, { heartbeat: {} }, { heartbeat: { chatDelivery: "steer" } }, { heartbeat: { chatDelivery: "later" } }]) {
      const f = await seed(runtimeConfig);
      expect((await send(f)).intent).toBeNull();
    }
  }, 60_000);

  it("lets the person's choice for one message win over the agent's default, in both directions", async () => {
    const queued = await seed({ heartbeat: { chatDelivery: "queue" } });
    expect((await send(queued, { chatDelivery: { mode: "steer", runId: queued.runId } })).intent).toBeNull();
    const interrupting = await seed({ heartbeat: { chatDelivery: "interrupt" } });
    expect((await send(interrupting, { chatDelivery: { mode: "queue", runId: interrupting.runId } })).intent)
      .toMatchObject({ mode: "queue", runId: interrupting.runId });
    const steering = await seed({ heartbeat: { chatDelivery: "queue" } });
    expect((await send(steering, { chatDelivery: { mode: "interrupt", runId: steering.runId } })).intent)
      .toMatchObject({ mode: "interrupt", runId: steering.runId });
  }, 60_000);

  it("sends a message normally when no reply is running, whatever the default", async () => {
    for (const mode of ["queue", "interrupt"]) {
      const f = await seed({ heartbeat: { chatDelivery: mode } }, { running: false });
      const sent = await send(f);
      expect(sent.saved).not.toBeNull();
      expect(sent.intent).toBeNull();
    }
  }, 60_000);

  it("reads and applies the value as a pure rule", () => {
    expect(readAgentChatDelivery({ heartbeat: { chatDelivery: "interrupt" } })).toBe("interrupt");
    expect(readAgentChatDelivery({ heartbeat: { chatDelivery: "INTERRUPT" } })).toBeNull();
    expect(readAgentChatDelivery({ heartbeat: [] })).toBeNull();
    expect(readAgentChatDelivery(null)).toBeNull();
    expect(chatDeliveryForSend({ agentDefault: "queue", liveRunId: "run" })).toEqual({ mode: "queue", runId: "run" });
    expect(chatDeliveryForSend({ agentDefault: "queue", liveRunId: null })).toBeUndefined();
    expect(chatDeliveryForSend({ agentDefault: "steer", liveRunId: "run" })).toBeUndefined();
    // Until an Interrupt keeps the chat's session: a saved default of interrupt is steer for a plain Send; an explicit Interrupt still interrupts.
    expect(chatDeliveryForSend({ agentDefault: "interrupt", liveRunId: "run" })).toBeUndefined();
    expect(chatDeliveryForSend({ agentDefault: "interrupt", liveRunId: "run", requested: { mode: "interrupt", runId: "run" } })).toEqual({ mode: "interrupt", runId: "run" });
    expect(chatDeliveryForSend({ agentDefault: "interrupt", liveRunId: "run", requested: { mode: "steer", runId: "run" } })).toBeUndefined();
  });
});
