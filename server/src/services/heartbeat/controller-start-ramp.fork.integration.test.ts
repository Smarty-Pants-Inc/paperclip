import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

// Fork-only: a fresh controller boot must fill its owned-run slots by its start ramp, not claim its whole
// owned cap in its first seconds. Real embedded PostgreSQL, one fresh controller process per case, the real
// delivery worker, queue, dispatch and claim path; only provider execution is held open. The test advances
// the child's fake clock in 30 s steps and never sleeps: it reads winning rows from the database.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping controller start-ramp database test: ${support.reason}`);

const workerPath = fileURLToPath(new URL("../../__tests__/helpers/controller-start-ramp-worker.ts", import.meta.url));
const tsxLoader = fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url));

describe.skipIf(!support.supported)("controller start ramp", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  const children: ChildProcess[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-controller-start-ramp");
    db = createDb(database.connectionString, { maxConnections: 8 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await Promise.all(children.map(async child => {
      if (!child.connected) return;
      const done = once(child, "disconnect");
      child.send({ stop: true });
      await done;
    }));
    await db?.$client.end();
    await database?.cleanup();
  });
  afterEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
  });

  async function controller(env: Record<string, string>) {
    const childEnv: NodeJS.ProcessEnv = { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true",
      PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true", ...env };
    delete childEnv.PAPERCLIP_SERVER_MAX_RUNNING_RUNS;
    delete childEnv.PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS;
    delete childEnv.PAPERCLIP_SERVER_START_RAMP;
    Object.assign(childEnv, env);
    let stderr = "";
    const child = fork(workerPath, [], { execArgv: ["--import", tsxLoader], env: childEnv,
      stdio: ["ignore", "ignore", "pipe", "ipc"] });
    children.push(child);
    child.stderr?.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    function request<T = Record<string, unknown>>(message: object | string): Promise<T> {
      return new Promise<T>((resolve, reject) => {
        const exit = (code: number | null, signal: NodeJS.Signals | null) => reject(new Error(`controller exited before its response (code ${code}, signal ${signal})${stderr ? `: ${stderr.slice(-1000)}` : ""}`));
        child.once("exit", exit);
        child.once("message", (reply: T & { error?: string }) => {
          child.off("exit", exit);
          if (reply.error) reject(new Error(reply.error)); else resolve(reply);
        });
        child.send(message);
      });
    }
    const identity = await request<{ bootId: string }>(database!.connectionString);
    return { child, bootId: identity.bootId,
      advance: (advanceMs: number) => request<{ at: number }>({ advanceMs }),
      resume: () => request({ resume: true }) };
  }

  async function seed(counts: { ordinary: number; own: number }) {
    const companyId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Member", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Ramp team", issuePrefix: companyId.slice(0, 8),
      defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "operator" });
    const agent = async (name: string) => (await db.insert(agents).values({ companyId, name, role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning())[0]!;
    const ordinaryAgents = [await agent("Ordinary one"), await agent("Ordinary two")];
    const ownAgent = counts.own > 0 ? await agent("Member's own") : undefined;
    if (ownAgent) await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: ownAgent.id,
      primaryAgentInitialized: true });
    const queue = async (agentId: string, count: number) => {
      for (let index = 0; index < count; index++) {
        const [issue] = await db.insert(issues).values({ companyId, title: `Task ${index}`, status: "todo",
          assigneeAgentId: agentId }).returning();
        await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: issue!.id, status: "queued",
          invocationSource: "automation", triggerDetail: "system",
          contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeReason: "issue_assigned" } });
      }
    };
    if (counts.ordinary > 0) {
      await queue(ordinaryAgents[0]!.id, Math.ceil(counts.ordinary / 2));
      if (counts.ordinary > 1) await queue(ordinaryAgents[1]!.id, Math.floor(counts.ordinary / 2));
    }
    if (ownAgent) await queue(ownAgent.id, counts.own);
    const running = async () => {
      const rows = await db.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.companyId, companyId));
      const active = rows.filter(row => row.status === "running");
      return { running: active.length, ownRunning: ownAgent ? active.filter(row => row.agentId === ownAgent.id).length : 0,
        ordinaryRunning: active.filter(row => row.agentId !== ownAgent?.id).length,
        queued: rows.filter(row => row.status === "queued").length };
    };
    return { companyId, userId, ownAgent, ordinaryAgents, running };
  }

  it("ramps a fresh controller's queued-run claims from boot and wakes refused claims each step", async () => {
    const f = await seed({ ordinary: 40, own: 4 });
    const controllerProcess = await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "25",
      PAPERCLIP_SERVER_START_RAMP: "3/3/30" });
    // The reserved member-own runs sort first and count toward the ramp: the first step can start only 3 in total.
    expect(await f.running()).toEqual({ running: 3, ownRunning: 3, ordinaryRunning: 0, queued: 41 });
    let previous = 3;
    for (let step = 1; step <= 7; step++) {
      await controllerProcess.advance(30_000);
      const limit = 3 + 3 * step;
      await expect.poll(() => f.running().then(value => value.running), { timeout: 20_000 }).toBe(limit);
      const now = await f.running();
      expect(now.running).toBeGreaterThan(previous);
      expect(now.ownRunning).toBe(4);
      expect(now.ordinaryRunning).toBe(limit - 4);
      previous = now.running;
    }
    // The ramp reaches the cap. The cap still holds for other agents; member-own runs stay outside that count.
    await controllerProcess.advance(30_000);
    await expect.poll(() => f.running().then(value => value.ordinaryRunning), { timeout: 20_000 }).toBe(25);
    expect(await f.running()).toEqual({ running: 29, ownRunning: 4, ordinaryRunning: 25, queued: 15 });
    await controllerProcess.advance(30_000);
    expect(await f.running()).toEqual({ running: 29, ownRunning: 4, ordinaryRunning: 25, queued: 15 });
  }, 120_000);

  it("keeps today's behaviour with the ramp env unset: the owned cap claims at once", async () => {
    const f = await seed({ ordinary: 40, own: 4 });
    await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "25" });
    expect(await f.running()).toEqual({ running: 29, ownRunning: 4, ordinaryRunning: 25, queued: 15 });
  }, 120_000);

  it("lets a reserved run pass when the ramp is full", async () => {
    const f = await seed({ ordinary: 3, own: 0 });
    const controllerProcess = await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "25",
      PAPERCLIP_SERVER_START_RAMP: "3/3/30" });
    expect(await f.running()).toEqual({ running: 3, ownRunning: 0, ordinaryRunning: 3, queued: 0 });
    const [assistant] = await db.insert(agents).values({ companyId: f.companyId, name: "Chat assistant", role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    const [chat] = await db.insert(issues).values({ companyId: f.companyId, title: "Chat", status: "in_progress",
      assigneeAgentId: assistant!.id, conversationAgentId: assistant!.id, conversationUserId: f.userId,
      conversationState: "active" }).returning();
    const [reservedRun] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: assistant!.id,
      issueId: chat!.id, status: "queued", invocationSource: "on_demand", triggerDetail: "manual",
      contextSnapshot: { issueId: chat!.id, taskId: chat!.id, wakeReason: "issue_commented" } }).returning();
    await controllerProcess.resume();
    await expect.poll(async () => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, reservedRun!.id)))[0]?.status, { timeout: 20_000 }).toBe("running");
    expect(await f.running()).toEqual({ running: 4, ownRunning: 0, ordinaryRunning: 4, queued: 0 });
    const [row] = await db.select({ bootId: heartbeatRuns.controllerBootId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, reservedRun!.id), eq(heartbeatRuns.companyId, f.companyId)));
    expect(row?.bootId).toBe(controllerProcess.bootId);
  }, 120_000);
});
