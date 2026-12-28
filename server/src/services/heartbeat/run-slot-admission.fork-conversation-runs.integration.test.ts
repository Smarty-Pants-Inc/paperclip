import type { Db } from "@paperclipai/db";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "./queue.js";

// A person's chat with an agent runs one run at a time. With PAPERCLIP_SERVER_MAX_RUNNING_RUNS reached, only a
// first-attempt run made by the person's own comment passed the server limit. Every other run of the same
// conversation (the report of a task the chat started, a card answer, a retry or a continuation) waited for a free
// slot, and the person's next message waited behind it. Every run of a person's own conversation now passes the
// server limit; a run of any other issue still waits.
// Real PostgreSQL, the real wake path, queue and claim; only run execution is a stub, so a claimed run stays running.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping conversation run admission database test: ${support.reason}`);
describe.skipIf(!support.supported)("a full server and the runs of a person's own conversation", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-fork-conversation-run-admission");
    db = createDb(database.connectionString, { maxConnections: 6 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
  });
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  async function fullServer() {
    const [company] = await db.insert(companies).values({ name: "Chat company", issuePrefix: "CC" }).returning();
    const userId = "conversation-run-owner";
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "conversation-run-owner@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: userId,
      status: "active", membershipRole: "operator" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, company!.id));
    const agent = async (name: string) => (await db.insert(agents).values({ companyId: company!.id, name, role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).returning())[0]!;
    const assistant = await agent("Assistant"), other = await agent("Other");
    const [conversation] = await db.insert(issues).values({ companyId: company!.id, title: "Chat", status: "in_progress",
      assigneeAgentId: assistant.id, conversationAgentId: assistant.id, conversationUserId: userId,
      conversationState: "active" }).returning();
    const [task] = await db.insert(issues).values({ companyId: company!.id, title: "Ordinary task", status: "todo",
      assigneeAgentId: assistant.id }).returning();
    // The one server slot is held by another agent's run.
    await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: other.id, status: "running",
      invocationSource: "automation", triggerDetail: "system", startedAt: new Date() });

    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.canStartNewExternalBotWork.mockResolvedValue(true);
    const queue = createHeartbeatQueue(db, deps);
    const settle = async () => {
      while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };
    const runFor = async (issueId: string) => {
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, assistant.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
      expect(run).toBeDefined();
      return run!;
    };
    return { company: company!, userId, assistant, other, conversation: conversation!, task: task!, deps, queue, settle, runFor };
  }

  it("admits the report of a task the chat started, as chat completion delivery queues it", async () => {
    const f = await fullServer();
    const deliveryId = "11111111-1111-4111-8111-111111111111";
    await f.queue.enqueueWakeup(f.assistant.id, {
      source: "automation", triggerDetail: "system", reason: "chat_task_completed",
      idempotencyKey: `chat-completion:${deliveryId}:1`, allowRunCoalescing: false,
      requestedByActorType: "system", requestedByActorId: "chat_completion_delivery",
      payload: { issueId: f.conversation.id, chatCompletionDeliveryIds: [deliveryId] },
      contextSnapshot: { issueId: f.conversation.id, taskId: f.conversation.id, wakeReason: "chat_task_completed",
        chatCompletionDeliveryIds: [deliveryId], conversationSessionGeneration: 0 },
    });
    await f.settle();
    const run = await f.runFor(f.conversation.id);
    expect(run.status).toBe("running");
    expect(f.deps.executeRun).toHaveBeenCalledWith(run.id);
  }, 120_000);

  it("admits a continuation of the conversation's turn, and the startup pass finds it", async () => {
    const f = await fullServer();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.assistant.id, status: "queued",
      invocationSource: "automation", triggerDetail: "system", continuationAttempt: 1,
      contextSnapshot: { issueId: f.conversation.id, taskId: f.conversation.id, wakeReason: "issue_commented" } }).returning();
    await f.queue.resumeQueuedRunsAfterDrain();
    await f.settle();
    expect((await f.runFor(f.conversation.id)).status).toBe("running");
    expect(f.deps.executeRun).toHaveBeenCalledWith(run!.id);
  }, 120_000);

  it("still holds a run of an ordinary task, and a run of another agent that names the conversation", async () => {
    const f = await fullServer();
    await f.queue.enqueueWakeup(f.assistant.id, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.task.id }, requestedByActorType: "system", requestedByActorId: null,
      contextSnapshot: { issueId: f.task.id, taskId: f.task.id, wakeReason: "issue_assigned" } });
    await f.settle();
    expect((await f.runFor(f.task.id)).status).toBe("queued");
    // Another agent's run that names the conversation is not that conversation's run.
    const [foreign] = await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.other.id, status: "queued",
      invocationSource: "automation", triggerDetail: "system",
      contextSnapshot: { issueId: f.conversation.id, taskId: f.conversation.id } }).returning();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.agentId, f.other.id), eq(heartbeatRuns.status, "running")));
    await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.other.id, status: "running",
      invocationSource: "automation", triggerDetail: "system", startedAt: new Date(), issueId: f.task.id });
    await f.queue.resumeQueuedRunsAfterDrain();
    await f.settle();
    expect((await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, foreign!.id)))[0]!.status)
      .toBe("queued");
    expect((await f.runFor(f.task.id)).status).toBe("queued");
    expect(f.deps.executeRun).not.toHaveBeenCalled();
  }, 120_000);
});
