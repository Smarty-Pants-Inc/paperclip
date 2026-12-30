// test-budget:allow-standalone-db: the dispatch failure cases change a column and install a trigger in their own database.
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, userCompanyPreferences } from "@paperclipai/db";
import { asc, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import pino from "pino";
import request from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { logger } from "../../middleware/logger.js";
import { agentRoutes } from "../../routes/agents.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { heartbeatService } from "../heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../run-start-handover.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

describe("the line of waiting runs at dispatch", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>, stop: (() => Promise<void>) | undefined;
  const userId = "owner";
  let next = 0;
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("waiting-run-failures-");
    db = createDb(pg.connectionString, { maxConnections: 6 });
    await db.insert(authUsers).values([userId, "other"].map(id => ({ id, name: id, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() })));
    if (!crossProcessWorkEnabled()) return;
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; } });
    const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true });
    registerRunStartHandover(starts);
    stop = async () => { registerRunStartHandover(null); await starts.stop(); await coordinator.stop(); };
    await starts.ready;
    await starts.begin();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  beforeEach(() => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", undefined);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", undefined);
    heartbeat = heartbeatService(db);
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    await heartbeat.resumeQueuedRunsAfterDrain();
    await heartbeat.drainActiveRunExecutions();
  }, 60_000);
  afterAll(async () => { await stop?.(); await db?.$client.end(); await pg?.cleanup(); }, 60_000);

  async function worker() {
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: `WF${String.fromCharCode(65 + next++)}`, defaultResponsibleUserId: userId }).returning();
    const companyId = company!.id;
    await db.insert(companyMemberships).values([userId, "other"].map(principalId => ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "owner" })));
    const [agent] = await db.insert(agents).values({ companyId, name: "Worker", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('done')"], cwd: process.cwd() } }).returning();
    const wake = async (issueId?: string, author = userId) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId: author, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      app.use("/api", agentRoutes(db));
      app.use(errorHandler);
      closeProcessRunAdmission();
      try {
        const reply = await request(app).post(`/api/agents/${agent!.id}/wakeup`).send({ source: "on_demand", payload: { issueId } }).expect(202);
        expect(reply.body.status).toBe("queued");
        return reply.body.id as string;
      } finally { resetProcessRunAdmissionForTests(); }
    };
    return { wake, companyId, agentId: agent!.id };
  }

  const status = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!.status;
  async function refuseClaim(id: string, pass: () => Promise<void>) {
    await db.execute(sql`create function refuse_claim() returns trigger language plpgsql as $$ begin raise exception 'private statement value'; end $$`);
    await db.execute(sql.raw(`create trigger refuse_claim before update on heartbeat_runs for each row
      when (new.id = '${id}' and new.status = 'running') execute function refuse_claim()`));
    try { await pass(); } finally {
      await db.execute(sql`drop trigger refuse_claim on heartbeat_runs`);
      await db.execute(sql`drop function refuse_claim()`);
    }
  }

  it.each([undefined, "true"])("without a limit the first failed claim still stops the pass (switch %s)", async setting => {
    vi.stubEnv("PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE", setting);
    const { wake } = await worker(), first = await wake(), second = await wake();
    await refuseClaim(first, async () => {
      await expect(heartbeat.resumeQueuedRunsAfterDrain()).rejects.toMatchObject({ cause: { code: "P0001" } });
      expect([await status(first), await status(second)]).toEqual(["queued", "queued"]);
    });
  }, 60_000);

  it.each([
    ["switch off", userId, undefined],
    ["first place", userId, "true"], ["first place", "other", "true"],
    ["ordinary place", userId, "true"], ["ordinary place", "other", "true"],
  ] as const)("%s: the newer critical task goes first (second request by %s)", async (place, author, setting) => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    vi.stubEnv("PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE", setting);
    const { wake, companyId, agentId } = await worker();
    for (const id of [userId, "other"]) {
      const [own] = await db.insert(agents).values({ companyId, name: id, status: "idle", adapterType: "process" }).returning();
      await db.insert(userCompanyPreferences).values({ companyId, userId: id, primaryAgentId: own!.id, primaryAgentInitialized: true });
    }
    const ask = async (createdByUserId: string, priority: string) => {
      const [task] = await db.insert(issues).values({ companyId, title: priority, status: "todo", priority, createdByUserId,
        assigneeAgentId: agentId, responsibleUserId: createdByUserId }).returning();
      return wake(task!.id, createdByUserId);
    };
    if (place === "ordinary place") {
      // The next place after a priority start goes to the line, even when only this worker waits.
      const prior = await ask(userId, "medium");
      await heartbeat.resumeQueuedRunsAfterDrain();
      const [taken] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, prior));
      expect(taken!.startedAt).not.toBeNull();
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.companyId, companyId));
      await heartbeat.drainActiveRunExecutions();
    }
    const first = await ask(userId, "medium"), second = await ask(author, "critical");
    await heartbeat.resumeQueuedRunsAfterDrain();
    const started = await db.select().from(heartbeatRuns).where(inArray(heartbeatRuns.id, [first, second])).orderBy(asc(heartbeatRuns.startedAt));
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.companyId, companyId));
    expect(started[0]!.startedAt).not.toBeNull();
    expect(started[0]!.id).toBe(second);
  }, 60_000);

  // Read the serialized lines, not the arguments to the logger.
  async function checkLog(code: string) {
    const output = logger as unknown as Record<symbol, unknown>, stream = pino.symbols.streamSym as unknown as symbol;
    const destination = output[stream], lines: string[] = [];
    output[stream] = { write: (line: string) => { lines.push(line); } };
    try { await heartbeat.resumeQueuedRunsAfterDrain(); } finally { output[stream] = destination; }
    const errors = lines.map(line => JSON.parse(line)).filter(entry => entry.level === 50);
    expect(errors.length).toBeGreaterThan(0);
    for (const entry of errors) {
      expect(entry).not.toHaveProperty("err");
      expect(entry).toMatchObject({ errorClass: "DrizzleQueryError", errorCode: code });
    }
    expect(lines.join("")).not.toMatch(/private statement value|Failed query:|params:/);
  }

  it("limits the diagnostic when the agent cannot be read", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    vi.stubEnv("PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE", "true");
    const { wake } = await worker(), waiting = await wake();
    await db.execute(sql`alter table agents rename column icon to unavailable_icon`);
    try { await checkLog("42703"); } finally { await db.execute(sql`alter table agents rename column unavailable_icon to icon`); }
    expect(await status(waiting)).toBe("queued");
  }, 60_000);

  it("limits the diagnostic when a claim fails and lets the other company start", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    vi.stubEnv("PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE", "true");
    const { wake } = await worker(), other = await worker(), first = await wake(), second = await other.wake();
    await refuseClaim(first, async () => {
      await checkLog("P0001");
      await heartbeat.drainActiveRunExecutions();
      expect([await status(first), await status(second)]).toEqual(["queued", "succeeded"]);
    });
    await heartbeat.resumeQueuedRunsAfterDrain();
    await heartbeat.drainActiveRunExecutions();
    expect(await status(first)).toBe("succeeded");
  }, 60_000);
});
