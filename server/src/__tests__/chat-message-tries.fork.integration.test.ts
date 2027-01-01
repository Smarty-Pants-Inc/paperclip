import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, chatActions, chatEndpoints, companies, createDb, heartbeatRuns, issueComments, issues,
  toolApplications, toolConnections } from "@paperclipai/db";
import { enableDatabaseWorkNotifications } from "@paperclipai/db/work-signals";
import { notifyDeferredExecutionWork } from "../services/deferred-execution-notifications.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

// A message from a connected chat waits behind its task's run. The run ends, but a person has moved the task to
// Backlog, so the message can't start work yet. Its saved schedule tries again after 1 min, 10 min, 1 h, 6 h and
// 24 h. Every controller looks at the message, and every notice about it looks before the saved time.
// Only a try at or after the saved time may use up a step of the schedule. The one exception is the first step of a new
// message: an early refusal uses it up while the next try still falls in the message's first hour.
// test-budget:allow-standalone-db: two real controllers on one private database.
beforeAll(prepareMaintenanceRuntime, 180_000);

type Controller = Awaited<ReturnType<typeof startMaintenanceServer>>;

/** Tries that reached the chat owner's own read of the task, counted at this controller's own wire. */
const tries = (server: Controller) => server.proxy.queries.filter(({ sql: text }) =>
  text.startsWith('select "status", "assignee_agent_id", "cancelled_at" from "issues"')).length;

it("counts one try for each step of a waiting chat message's schedule, whoever looks and however often", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("chat-message-tries-", { localOnly: true });
  const db = createDb(pg.connectionString, { maxConnections: 2 });
  const controllers: Controller[] = [];
  try {
    for (let i = 0; i < 2; i++) {
      const server = await startMaintenanceServer(pg.connectionString, { serverRole: "controller" });
      controllers.push(server);
      await expect.poll(() => server.output.includes("startup recovery passes complete"), { timeout: 60_000 }).toBe(true);
    }
    enableDatabaseWorkNotifications(db);

    const companyId = randomUUID(), agentId = randomUUID(), connectionId = randomUUID(), endpointId = randomUUID(), id = randomUUID();
    const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000);
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
    const [app] = await db.insert(toolApplications).values({ companyId, name: "Chat", type: "mcp_http" }).returning();
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId: app!.id, uid: connectionId, name: "Chat", transport: "rest_api" });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "slack", publicId: endpointId, assignedAgentId: agentId, status: "active" });
    const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "backlog", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", invocationSource: "on_demand", runtimeMode: "legacy",
      runtimeModeResolvedAt: ago(9), createdAt: ago(9), startedAt: ago(9), finishedAt: ago(1), contextSnapshot: { issueId: task!.id, taskId: task!.id } });
    const [message] = await db.insert(issueComments).values({ companyId, issueId: task!.id, authorType: "user", authorUserId: "person", body: "Any news?" }).returning();
    await db.insert(chatActions).values({ id, companyId, endpointId, kind: "inbound_wakeup", providerActionId: id, status: "processed",
      payload: { agentId, issueId: task!.id, commentId: message!.id, requestedByActorType: "user", requestedByActorId: "person" } });

    const request = and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, id));
    const saved = async () => {
      const [row] = await db.select().from(agentWakeupRequests).where(request);
      const retry = row!.payload?.chatResume as { attempts: number; reason: string; nextAttemptAt: string } | undefined;
      return { status: row!.status, error: row!.error, attempts: retry?.attempts, nextAttemptAt: retry?.nextAttemptAt };
    };
    /** A notice that names the message skips the saved wait. Returns once each controller has tried it again, or it no longer waits. */
    const namedNotice = async (immediate?: true) => {
      const before = controllers.map(tries);
      await db.transaction(tx => notifyDeferredExecutionWork(tx, { companyId, requestId: id, immediate }));
      await expect.poll(async () => (await saved()).status !== "deferred_issue_execution"
        || controllers.every((server, i) => tries(server) > before[i]!), { timeout: 60_000 }).toBe(true);
    };

    // The message is saved, and the first controller to try it saves the first step.
    await db.transaction(async tx => {
      await notifyDeferredExecutionWork(tx, { companyId });
      await tx.insert(agentWakeupRequests).values({ id, companyId, agentId, idempotencyKey: `chat-inbound:${id}`, source: "assignment",
        triggerDetail: "system", reason: "External chat message received", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: "person", payload: { issueId: task!.id, mutation: "chat_message_received",
          wakeCommentId: message!.id, _paperclipWakeContext: { issueId: task!.id, taskId: task!.id, wakeCommentIds: [message!.id], source: "chat:slack" } } });
    });
    await expect.poll(async () => (await saved()).attempts, { timeout: 60_000 }).toBeGreaterThan(0);
    // Two notices name the message, as the end of a run or a lifted hold does. Of these four early tries, one counts.
    await namedNotice();
    await expect.poll(async () => (await saved()).attempts, { timeout: 60_000 }).toBeGreaterThan(1);
    const { nextAttemptAt } = await saved();
    await namedNotice(true);
    expect(await saved(), "early tries use up no further step, and the message still waits").toEqual({ status: "deferred_issue_execution",
      error: "task_backlog", attempts: 2, nextAttemptAt });

    // The saved time comes: that try counts once, and the next wait is the next step, 1 h.
    await db.transaction(async tx => {
      await notifyDeferredExecutionWork(tx, { companyId });
      await tx.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{chatResume,nextAttemptAt}',
        to_jsonb(${new Date(Date.now() - 1).toISOString()}::text))` }).where(request);
    });
    await expect.poll(async () => Date.parse((await saved()).nextAttemptAt!) > Date.now(), { timeout: 60_000 }).toBe(true);
    const third = await saved();
    expect(third).toMatchObject({ status: "deferred_issue_execution", error: "task_backlog", attempts: 3 });
    const wait = Date.parse(third.nextAttemptAt!) - Date.now();
    expect(wait).toBeGreaterThan(30 * 60_000);
    expect(wait).toBeLessThanOrEqual(60 * 60_000);
    expect(controllers.flatMap(server => server.proxy.errors)).toEqual([]);
  } finally {
    try { await Promise.all(controllers.map(server => server.stop())); }
    finally { await db.$client.end(); await pg.cleanup(); }
  }
}, 300_000);
