import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, expect } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues,
} from "@paperclipai/db";
import { agentRoutes } from "../../routes/agents.js";
import { aiConnectionRoutes } from "../../routes/ai-connections.js";
import { attentionRoutes } from "../../routes/attention.js";
import { issueRoutes } from "../../routes/issues.js";
import { toolAccessRoutes } from "../../routes/tool-access.js";
import { aiConnectionService } from "../../services/ai-connections.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createPluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { errorHandler } from "../../middleware/index.js";
import { startEmbeddedPostgresTestDatabase } from "./embedded-postgres.js";

export const owner = "local-board";
/** An ordinary member of every company here, signed in as such. */
export const other = "second-viewer";
export type Account = { connectionId: string; grantId: string };

export function connectionServer() {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const workers = createPluginWorkerManager();
  const app = express();
  let listener: ReturnType<typeof app.listen>;
  let api: string;
  const calls: string[] = [];
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("connection-wait-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db, { pluginWorkerManager: workers });
    for (const [id, name] of [[owner, "Operator"], [other, "Second"]] as const) await db.insert(authUsers)
      .values({ id, name, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    app.use(express.json());
    app.use((req, _res, next) => {
      if (req.method === "PATCH" && req.get("X-Test-Delivery") === "answer") calls.push(req.path);
      const companyId = req.get("X-Member-Of");
      req.actor = companyId ? { type: "board", userId: other, source: "session", isInstanceAdmin: false, companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "member", status: "active" }] }
        : { type: "board", userId: owner, source: "local_implicit" };
      next();
    });
    app.use("/api", aiConnectionRoutes(db));
    app.use("/api", agentRoutes(db, { pluginWorkerManager: workers }));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1], { pluginWorkerManager: workers }));
    app.use("/api", attentionRoutes(db));
    app.use("/api", toolAccessRoutes(db));
    app.use(errorHandler);
    listener = app.listen(0, "127.0.0.1");
    await once(listener, "listening");
    const address = listener.address();
    if (!address || typeof address === "string") throw new Error("No test listener");
    api = `http://127.0.0.1:${address.port}/api`;
  }, 90_000);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await workers.stopAll();
    listener?.close();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  return async function connection(prefix: string, personal = false) {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: prefix, issuePrefix: prefix, defaultDecisionOwnerUserId: owner });
    for (const [principalId, membershipRole] of [[owner, "owner"], [other, "member"]] as const) await db.insert(companyMemberships)
      .values({ companyId, principalType: "user", principalId, status: "active", membershipRole });
    /** A new account, or somebody who signs in again on this one. */
    const account = async (name: string, userId: string | null = null, connectionId?: string): Promise<Account> => {
      const key = randomUUID();
      return aiConnectionService(db).save(companyId, userId ?? owner, { provider: "anthropic", method: "api_key",
        ownership: userId ? "personal" : "shared", name, apiKey: key, agentIds: [], allAgents: true, connectionId }, key);
    };
    const { connectionId, grantId } = await account("Plan", personal ? other : null);
    const settings = (input: Record<string, unknown>, id = connectionId) => request(app)
      .patch(`/api/companies/${companyId}/ai-connections/${id}/settings`).send(input);
    const bound = (account: Account) => ({ mode: personal ? "delegated" : "shared", provider: "anthropic", method: "api_key", ...account });
    const runtimeConfig = (aiConnection: Record<string, unknown>) => ({ heartbeat: { enabled: false, wakeOnDemand: true }, aiConnection });
    const task = async (scope: "board" | "chat", existingAgent?: string, binding: Record<string, unknown> = bound({ connectionId, grantId })) => {
      const agentId = existingAgent ?? randomUUID(), issueId = randomUUID();
      if (!existingAgent) await db.insert(agents).values({ id: agentId, companyId, name: "Worker " + agentId,
        status: "idle", adapterType: "claude_local", adapterConfig: { engine: "cli",
          extraArgs: ["--test-api", api], command: fileURLToPath(new URL("../fixtures/answer-turn.mjs", import.meta.url)) },
        runtimeConfig: runtimeConfig(binding) });
      await db.insert(issues).values({ id: issueId, companyId, title: "Continue work", scope, status: "in_progress",
        assigneeAgentId: agentId, createdByUserId: owner, responsibleUserId: owner });
      const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      const dispatch = async (context: Record<string, unknown> = {}) => {
        await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
          payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, ...context } });
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      };
      const settled = async () => {
        const read = async () => (await runs()).find(row => ["scheduled_retry", "succeeded", "failed"].includes(row.status));
        await expect.poll(read, { timeout: 20_000 }).toBeDefined();
        return (await read())!;
      };
      /** Turns that reached the agent's program. */
      const turns = () => calls.filter(path => path === `/api/issues/${issueId}`).length;
      const move = (to: Account) => request(app).patch(`/api/agents/${agentId}`).send({ runtimeConfig: runtimeConfig(bound(to)) }).expect(200);
      const reply = (body: string) => request(app).post(`/api/issues/${issueId}/comments`).send({ body }).expect(201);
      const retry = () => request(app).post(`/api/issues/${issueId}/scheduled-retry/retry-now`).send({}).expect(200);
      /** What the task's page says and offers while nothing runs, and its button. */
      const shown = async () => (await request(app).get(`/api/issues/${issueId}`).expect(200)).body.interruption;
      const press = async () => request(app).post(`/api/issues/${issueId}/retry`)
        .send({ idempotencyKey: randomUUID(), observedRunId: (await shown()).observedRunId }).expect(202);
      return { companyId, issueId, agentId, runs, dispatch, settled, turns, move, reply, retry, shown, press };
    };
    /** Starts what is due by then, and lets every turn end. */
    const work = async (until = new Date()) => {
      const agentIds = (await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId))).map(agent => agent.id);
      for (let pass = 0; pass < 3; ++pass) {
        await heartbeat.promoteDueScheduledRetries(until);
        for (const agentId of agentIds) await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
      }
    };
    /** Waits until this many statements stand in line for a lock. */
    const inLine = (count: number) => expect.poll(async () => Number((await db.execute(sql`select count(*) as n from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`))[0]!.n), { timeout: 20_000 }).toBeGreaterThanOrEqual(count);
    return { db, app, workers, heartbeat, companyId, connectionId, grantId, account, settings, task, work, inLine, calls,
      connectionString: temporary.connectionString };
  };
}
