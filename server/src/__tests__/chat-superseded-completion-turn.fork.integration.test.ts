// A completion-report turn that the heartbeat sets aside before dispatch (chat_completion_superseded) began no work.
// The person's chat must keep showing its own latest turn, not "paused after a problem" with Retry.
// Real database, the real heartbeat that cancels the turn, and the real GET /api/issues/:id that the chat page reads.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, chatCompletionDeliveries, chatTaskHandoffs, companies, companyMemberships, createDb,
  heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a superseded completion turn in a person's chat", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-superseded-completion-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
  }, 90_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  function app(companyId: string) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = { type: "board", userId: "board-user", companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "admin", status: "active" }], isInstanceAdmin: false, source: "session" };
      next();
    });
    server.use("/api", issueRoutes(db, {} as any));
    server.use(errorHandler);
    return server;
  }

  /** A person's chat whose previous turn ended as `previous`, and a completion-report turn queued for a finished handoff. */
  async function chatWithQueuedCompletion(previous: "succeeded" | "failed") {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `C${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "board-user",
      status: "active", membershipRole: "admin" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "idle", adapterType: "process" });
    const [chat] = await db.insert(issues).values({ companyId, title: "Chat with the assistant", status: "in_progress",
      conversationAgentId: agentId, conversationUserId: "board-user", conversationState: "waiting", assigneeAgentId: agentId,
      responsibleUserId: "board-user" }).returning();
    const endedAt = new Date(Date.now() - 5 * 60_000);
    const [earlier] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: previous,
      ...(previous === "failed" ? { errorCode: "adapter_failed", error: "Adapter failed" } : {}),
      invocationSource: "on_demand", triggerDetail: "manual", issueId: chat.id,
      startedAt: new Date(endedAt.getTime() - 60_000), finishedAt: endedAt,
      contextSnapshot: { issueId: chat.id, taskId: chat.id, wakeReason: "issue_commented", conversationSessionGeneration: 0 } }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Handed-off work", status: "done", statusVersion: 2 }).returning();
    await db.insert(chatTaskHandoffs).values({ companyId, taskId: task.id, conversationId: chat.id, agentId, sessionGeneration: 0 });
    const deliveryId = randomUUID();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
      triggerDetail: "system", reason: "chat_task_completed", status: "queued", requestedByActorType: "system",
      requestedByActorId: "chat_completion_delivery", idempotencyKey: `chat-completion:${deliveryId}:0` }).returning();
    const [queued] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued",
      invocationSource: "automation", triggerDetail: "system", wakeupRequestId: wake.id,
      contextSnapshot: { issueId: chat.id, taskId: chat.id, wakeReason: "chat_task_completed",
        chatCompletionDeliveryIds: [deliveryId], conversationSessionGeneration: 0 } }).returning();
    await db.update(agentWakeupRequests).set({ runId: queued.id }).where(eq(agentWakeupRequests.id, wake.id));
    await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId, taskId: task.id,
      statusVersion: task.statusVersion, status: "queued", targetRunId: queued.id, nextAttemptAt: new Date(0) });
    return { companyId, agentId, chat, task, earlier, queued };
  }

  async function setAside(f: Awaited<ReturnType<typeof chatWithQueuedCompletion>>, by: "reopen" | "reset") {
    if (by === "reset") await db.update(issues).set({ conversationSessionGeneration: 1 }).where(eq(issues.id, f.chat.id));
    else await issueService(db).update(f.task.id, { status: "todo" });
    const heartbeat = heartbeatService(db);
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await heartbeat.drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.queued.id));
    expect(run).toMatchObject({ status: "cancelled", errorCode: "chat_completion_superseded" });
    const read = await request(app(f.companyId)).get(`/api/issues/${f.chat.id}`);
    expect(read.status).toBe(200);
    return read.body.interruption;
  }

  it.each(["reopen", "reset"] as const)("shows the answered turn, not a pause, after a %s sets the report aside", async (by) => {
    const f = await chatWithQueuedCompletion("succeeded");
    const interruption = await setAside(f, by);
    expect(interruption).toMatchObject({ state: "resolved", canRetry: false, observedRunId: f.earlier.id });
  });

  it("keeps showing an earlier failed turn, with its Retry", async () => {
    const f = await chatWithQueuedCompletion("failed");
    const interruption = await setAside(f, "reopen");
    expect(interruption).toMatchObject({ state: "failed", canRetry: true, observedRunId: f.earlier.id });
  });
});
