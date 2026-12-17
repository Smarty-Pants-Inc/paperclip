import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { agents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";

// The live reply's provider session is not run here (PARTIAL, as in agent-chat-delivery-explicit-steer.test.ts): its two calls are
// stand-ins. The Send route, the saved intent, the run row and the queue's own selection are real, on real Postgres.
const steer = vi.hoisted(() => vi.fn());
const steeringState = vi.hoisted(() => vi.fn());
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>(),
  steerNativeSession: steer, getNativeSessionSteeringState: steeringState,
}));
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// Until an Interrupt keeps the chat's session, a SAVED agent default of 'interrupt' must not end the running reply for a plain
// Send: the plain Send is steered into the live turn, as with 'steer'. A person's explicit Interrupt for one message still ends it.
describeEmbeddedPostgres("a saved default of interrupt, before Interrupt keeps the session", () => {
  const ctx = useEmbeddedPostgres("paperclip-agent-chat-interrupt-default-");
  afterEach(() => { steer.mockReset(); steeringState.mockReset(); });

  async function seed(chatDelivery: string) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Delivery");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Coordinator", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { chatDelivery } } }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", createdAt: new Date(Date.now() - 60_000), startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId, taskId: issueId } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    return { issueId, runId, app: routeApp(ctx.db, actor, issueRoutes) };
  }
  async function send(f: Awaited<ReturnType<typeof seed>>, extra: Record<string, unknown> = {}) {
    const clientRequestId = randomUUID();
    const res = await request(f.app).post(`/api/issues/${f.issueId}/comments`).send({ body: "and one more thing", clientRequestId, ...extra });
    const [saved] = await ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.clientRequestId, clientRequestId)));
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const head = await findAutomaticSteeringHead(ctx.db, issue!, run!, false);
    return { status: res.status, saved: saved ?? null, intent: saved?.chatDeliveryIntent ?? null, runStatus: run?.status,
      steered: Boolean(saved) && head?.commentId === saved!.id };
  }

  it("steers a plain Send into the live reply: no Interrupt intent is saved and the run is not cancelled", async () => {
    const sent = await send(await seed("interrupt"));
    process.stderr.write("SENT " + JSON.stringify(sent) + "\n"); expect(sent.status).toBe(201);
    expect(sent.saved).not.toBeNull();
    expect(sent.intent).toBeNull();
    expect(sent.runStatus).toBe("running");
  }, 60_000);

  it("still saves an Interrupt for a person's explicit Interrupt of one message", async () => {
    const f = await seed("interrupt");
    const sent = await send(f, { chatDelivery: { mode: "interrupt", runId: f.runId } });
    expect(sent.saved).not.toBeNull();
    expect(sent.intent).toMatchObject({ mode: "interrupt", runId: f.runId, state: "pending" });
    expect(sent.steered).toBe(false);
    const g = await seed("queue");
    expect((await send(g, { chatDelivery: { mode: "interrupt", runId: g.runId } })).intent).toMatchObject({ mode: "interrupt", runId: g.runId });
  }, 60_000);

  it("keeps a saved default of queue holding a plain Send", async () => {
    const f = await seed("queue");
    expect((await send(f)).intent).toMatchObject({ mode: "queue", runId: f.runId, state: "pending" });
  }, 60_000);
});
