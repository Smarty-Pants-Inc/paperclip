import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import express from "express";
import request from "supertest";
import { eq, asc, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issues, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { holdAgentStarts } from "./helpers/hold-agent-starts.fork.js";
import { executionProjectionsForRuns } from "../services/execution-projection.js";
import { clearAgentQueueLineCache } from "../services/heartbeat/queued-run-line.js";

// The page asks twice: who waits, then which of them wait for a place. `book` happens between the two.
const page = vi.hoisted(() => ({ book: null as null | (() => Promise<void>) }));
vi.mock("../services/heartbeat/queued-run-line.js", async original => {
  const real = await original<typeof import("../services/heartbeat/queued-run-line.js")>();
  return { ...real, agentQueueLinesForRuns: async (...args: Parameters<typeof real.agentQueueLinesForRuns>) => {
    const lines = await real.agentQueueLinesForRuns(...args);
    await page.book?.();
    return lines;
  } };
});

describe("messages saved while the agent was unavailable", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  beforeAll(async () => { pg = await startEmbeddedPostgresTestDatabase("reader-own-"); db = createDb(pg.connectionString); }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => { await heartbeatService(db).drainActiveRunExecutions(); vi.unstubAllEnvs(); });
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  /** One HTTP gate per case: each command calls it and stays at work until let go. */
  async function gate() {
    const waiting: Array<() => void> = []; const state = { commands: 0, open: false };
    const server = createServer((_, res) => { state.commands++; if (state.open) res.end(); else waiting.push(() => res.end()); }).listen(0, "127.0.0.1");
    await once(server, "listening");
    const port = (server.address() as { port: number }).port;
    return { state, args: ["-e", `fetch("http://127.0.0.1:${port}/")`],
      release: () => { state.open = true; waiting.splice(0).forEach(go => go()); }, letOne: () => waiting.shift()?.(), close: () => server.close() };
  }

  async function setup(count = 1, args: string[] = ["-e", "0"], heartbeat = {}) {
    const users = Array.from({ length: count }, () => randomUUID()), owner = users[0]!;
    await db.insert(authUsers).values(users.map(id => ({ id, name: id, email: id + "@example.test", createdAt: new Date(), updatedAt: new Date() })));
    const companyId = randomUUID(), agentId = randomUUID(), otherAgent = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Own", issuePrefix: "R" + owner.slice(0, 6), defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values(users.map(principalId => ({ companyId, principalId, principalType: "user" as const, membershipRole: "operator" as const, status: "active" as const })));
    await db.insert(agents).values([agentId, otherAgent].map((id, n) => ({ companyId, id, name: "Worker " + n, status: "idle", role: "engineer",
      adapterType: "process", adapterConfig: { command: process.execPath, args }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, ...heartbeat } } })));
    // The other agent speaks from a live run of its own, as every agent at HQ does.
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    const itsTask = (await db.insert(issues).values({ companyId, title: "Other", status: "in_progress", assigneeAgentId: otherAgent, responsibleUserId: owner }).returning())[0]!;
    const [itsRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: otherAgent, responsibleUserId: owner, invocationSource: "automation", status: "running", issueId: itsTask.id, startedAt: new Date(), contextSnapshot: { issueId: itsTask.id } }).returning();
    await db.update(issues).set({ executionRunId: itsRun!.id, checkoutRunId: itsRun!.id }).where(eq(issues.id, itsTask.id));
    const agentToken = createLocalAgentJwt(otherAgent, companyId, "process", itsRun!.id, owner)!;
    const app = express();
    app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const keys = await Promise.all(users.map(userId => boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: "W" })));
    const say = async (id: string, n = 0, headers: Record<string, string> = {}) => {
      const r = await request(app).post(`/api/issues/${id}/comments`).set({ Authorization: "Bearer " + keys[n]!.token, ...headers }).send({ body: `person ${n} ${randomUUID()}` });
      expect(r.status, JSON.stringify(r.body)).toBe(201); return r.body as { id: string };
    };
    const agentSays = async (id: string) => {
      const r = await request(app).post(`/api/issues/${id}/comments`).set({ Authorization: "Bearer " + agentToken, "X-Paperclip-Run-Id": itsRun!.id }).send({ body: "agent " + randomUUID() });
      expect(r.status, JSON.stringify(r.body)).toBe(201); return r.body as { id: string };
    };
    const work = { companyId, agentId, responsibleUserId: owner, invocationSource: "automation" as const };
    const issue = async (status = "todo") => (await db.insert(issues).values({ companyId, title: "Task", status, assigneeAgentId: agentId, responsibleUserId: owner }).returning())[0]!;
    const runs = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, id)).orderBy(asc(heartbeatRuns.createdAt));
    const wakes = (id: string) => db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`).orderBy(asc(agentWakeupRequests.createdAt));
    /** All places taken by other work: the server's one place and the agent's one. */
    const fill = async () => {
      const busy = await issue("in_progress");
      const [row] = await db.insert(heartbeatRuns).values({ ...work, status: "running", issueId: busy.id, startedAt: new Date(), contextSnapshot: { issueId: busy.id } }).returning();
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
      return row!;
    };
    return { companyId, agentId, otherAgent, users, issue, say, agentSays, runs, wakes, fill, work, app, keys };
  }
  const show = async (t: Awaited<ReturnType<typeof setup>>, id: string, label: string) => {
    console.info(label, JSON.stringify((await t.runs(id)).map(r => ({ s: r.status, e: r.errorCode, started: !!r.startedAt }))),
      JSON.stringify((await t.wakes(id)).map(w => [w.status, w.requestedByActorType, w.runId ? "run" : null, w.coalescedCount])));
  };

  // The agent is at work on the task; meanwhile somebody writes. HQ fills up. Its turn ends: does the message start?
  const during: Array<[string, number, (t: Awaited<ReturnType<typeof setup>>, id: string) => Promise<void>]> = [
    ["one person", 1, async (t, id) => { await t.say(id); }],
    ["one person twice", 1, async (t, id) => { await t.say(id); await t.say(id); }],
    ["an agent, then a person", 1, async (t, id) => { await t.agentSays(id); await t.say(id); }],
    ["a person, then an agent", 1, async (t, id) => { await t.say(id); await t.agentSays(id); }],
    ["two persons", 2, async (t, id) => { await t.say(id, 0); await t.say(id, 1); }],
    ["forty persons", 40, async (t, id) => { await Promise.all(Array.from({ length: 40 }, (_, n) => t.say(id, n))); }],
  ];
  it.each(during)("at work, then %s: the message starts though HQ is full", async (_name, count, write) => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    const g = await gate();
    try {
      const t = await setup(count, g.args);
      const { id } = await t.issue();
      await t.say(id);
      await expect.poll(() => g.state.commands, { timeout: 15_000 }).toBe(1);
      await write(t, id);
      await t.fill();
      await show(t, id, "before the turn ends");
      const ended = Date.now();
      g.letOne();
      await expect.poll(async () => (await t.runs(id))[0]!.status, { timeout: 15_000 }).toBe("succeeded");
      let ok = true;
      await expect.poll(() => g.state.commands, { timeout: 10_000 }).toBe(2).catch(() => { ok = false; });
      await show(t, id, "after"); console.info("started", ok, Date.now() - ended, "ms");
      g.release();
      console.info("commands in all", g.state.commands);
      expect(ok).toBe(true);
      expect(g.state.commands).toBe(2);
    } finally {
      g.release(); await heartbeatService(db).drainActiveRunExecutions(); g.close();
    }
  }, 90_000);

  // Nobody but a person passes. Each request names the person's old message or stands in his name.
  // The other ways a person's words reach a task, each with HQ and the agent full.
  const ways: Array<[string, (t: Awaited<ReturnType<typeof setup>>) => Promise<string>]> = [
    ["a note on a cancelled task, then Restore", async t => { const { id } = await t.issue("cancelled"); await t.say(id); await patch(t, id, { status: "todo" }); return id; }],
    ["a note without an agent, then Choose an agent", async t => { const { id } = await t.issue(); await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, id));
      await t.say(id); await patch(t, id, { assigneeAgentId: t.agentId }); return id; }],
  ];
  const patch = async (t: Awaited<ReturnType<typeof setup>>, id: string, body: object) => { const r = await request(t.app).patch(`/api/issues/${id}`).set("Authorization", "Bearer " + t.keys[0]!.token).send(body); expect(r.status, JSON.stringify(r.body)).toBe(200); };
  it.each(ways)("WAY %s", async (name, act) => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    const t = await setup(); await t.fill();
    const id = await act(t); let ok = true;
    await expect.poll(async () => (await t.runs(id)).some(r => r.startedAt), { timeout: 10_000 }).toBe(true).catch(() => { ok = false; });
    console.info("WAY", name, "=> started", ok, JSON.stringify((await t.runs(id)).map(r => [r.status, r.contextSnapshot?.wakeReason])),
      JSON.stringify((await t.wakes(id)).map(w => [w.status, w.requestedByActorType, w.reason, !!w.payload?.commentId, w.runId ? "run" : null])));
    expect(ok).toBe(true);
  }, 40_000);

  // An ordinary start waits beside hers in the same look, and goes on saying what it waits for.
  it.each([
    { full: "HQ", booked: true, says: "Waiting for server capacity" },
    { full: "the agent", booked: true, says: "Waiting for Worker 0" },
    { full: "the agent", booked: false, says: "Waiting for Worker 0" },
  ])("the page doesn't say that a person's message waits while $full is full (booked between its two questions: $booked)", async ({ full, booked, says }) => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    const g = await gate(), t = await setup(1, g.args, full === "HQ" ? { maxConcurrentRuns: 5 } : {});
    await t.fill();
    if (full !== "HQ") vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "50");
    const { id } = await t.issue(), { id: ordinary } = await t.issue();
    const letStart = await holdAgentStarts(db, t.agentId);
    try {
      await heartbeatService(db).wakeup(t.agentId, { source: "assignment", reason: "issue_assigned", requestedByActorType: "system",
        payload: { issueId: ordinary }, contextSnapshot: { issueId: ordinary } });
      await t.say(id);
      await expect.poll(async () => [...await t.runs(id), ...await t.runs(ordinary)].map(run => run.status), { timeout: 10_000 }).toEqual(["queued", "queued"]);
      const [hers] = await t.runs(id), [other] = await t.runs(ordinary);
      if (booked) page.book = async () => {
        page.book = null; await letStart();
        await expect.poll(async () => (await t.runs(id))[0]!.status, { timeout: 10_000 }).toBe("running");
      };
      clearAgentQueueLineCache();
      const shown = await executionProjectionsForRuns(db, t.companyId, [hers!.id, other!.id]);
      expect((await t.runs(id))[0]!.status).toBe(booked ? "running" : "queued");
      expect(shown.get(other!.id)!.label).toBe(says);
      expect(shown.get(hers!.id)).toMatchObject({ phase: "queued", label: "Queued", cause: null });
    } finally { page.book = null; await letStart(); g.release(); await heartbeatService(db).drainActiveRunExecutions(); g.close(); }
  }, 40_000);
});
