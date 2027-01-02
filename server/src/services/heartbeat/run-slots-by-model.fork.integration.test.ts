import { randomUUID } from "node:crypto";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, instanceSettings, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import express from "express";
import request from "supertest";
import { errorHandler } from "../../middleware/index.js";
import { instanceSettingsRoutes } from "../../routes/instance-settings.js";
import { executionProjectionsForRuns } from "../execution-projection.js";
import { instanceSettingsService } from "../instance-settings.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../recovery/ownership-invariant-report.js";
import { aliasedRun, queuedRunStalledSql } from "../recovery/stalled-queued-run-sql.js";
import { createHeartbeatQueue } from "./queue.js";
import { runSlotMemory } from "./run-slot-priority.js";
import { createStalledQueuedRunCancel } from "./stalled-queued-run.js";

const claude = "paperclip/claude-opus-5-5", gpt = "paperclip/gpt-6.3-astra", user = "model-slots-user";

// Real line, transactions and locks. Don't launch the providers: a claim keeps its place until we finish it.
describe("free run slots by model maker", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  let companyId: string, minutes: number;
  const limits = (values: { claude?: number; gpt?: number; claudeHelpers?: number; gptHelpers?: number }) => instanceSettingsService(db).updateGeneral({
    runSlotsByModel: { claude: null, gpt: null, claudeHelpers: null, gptHelpers: null, ...values },
  });
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-slots-by-model", { trackPlanning: true });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await database?.cleanup(); });
  beforeEach(async () => {
    db = createDb(database.connectionString, { maxConnections: 6 });
    await db.execute(sql`truncate table companies restart identity cascade`);
    await db.insert(authUsers).values({ id: user, name: user, email: `${user}@paperclip.test`, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    companyId = (await db.insert(companies).values({ name: "Slots", issuePrefix: "MS", defaultResponsibleUserId: user }).returning())[0]!.id;
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
    minutes = 180;
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "10");
    await limits({ claude: 1, gpt: 1 });
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
    await db.$client.end();
  });

  async function turn(model: string, options: { priority?: string; override?: string; person?: boolean; reserved?: "chat" | "own";
    running?: boolean; launch?: string; reported?: string; agentId?: string; agent?: Partial<typeof agents.$inferInsert> } = {}) {
    const agentId = options.agentId ?? (await db.insert(agents).values({ companyId, name: randomUUID(), role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: { command: "true", model }, ...options.agent }).returning())[0]!.id;
    if (options.reserved === "own") await db.insert(userCompanyPreferences).values({ companyId, userId: user, primaryAgentId: agentId, primaryAgentInitialized: true });
    const issueId = randomUUID(), id = randomUUID();
    await db.insert(issues).values({ companyId, id: issueId, title: "Work", status: "todo", priority: options.priority ?? "medium", assigneeAgentId: agentId,
      ...(options.reserved === "chat" ? { conversationAgentId: agentId, conversationUserId: user, conversationState: "active" } : {}),
      assigneeAdapterOverrides: options.override ? { adapterConfig: { model: options.override } } : null });
    const wakeupRequestId = options.person ? randomUUID() : null;
    if (wakeupRequestId) await db.insert(agentWakeupRequests).values({ companyId, agentId, id: wakeupRequestId, source: "on_demand", status: "queued",
      requestedByActorType: "user", requestedByActorId: user, payload: { issueId } });
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, invocationSource: "automation", triggerDetail: "system", wakeupRequestId,
      status: options.running ? "running" : "queued", startedAt: options.running ? new Date() : null, createdAt: new Date(Date.now() - minutes-- * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: options.person ? "issue_commented" : "issue_assigned" },
      runnerProfileJson: { nativeExecutionInput: { provider: { model: options.launch } }, providerResponseModel: { name: options.reported } } });
    return { id, agentId };
  }
  const finish = (id: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
  const running = () => db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"));
  function server(pool = db) {
    const deps = createHeartbeatQueueTestDependencies(pool), started: string[] = [];
    deps.getAgent.mockImplementation(async id => (await pool.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.executeRun.mockImplementation(async id => { started.push(id); });
    const queue = createHeartbeatQueue(pool, deps);
    const drain = async () => {
      await queue.resumeQueuedRunsAfterDrain();
      while (deps.activeRunExecutionPromises.size) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };
    return { deps, started, drain, queue };
  }

  it.each(["no settings row", "no field", "empty map"])("keeps priority order and the original drain's SQL count plus one dependency read with %s", async value => {
    await db.delete(instanceSettings);
    if (value === "no field") await instanceSettingsService(db).updateGeneral({ censorUsernameInLogs: false });
    if (value === "empty map") await limits({});
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "2");
    await turn(claude, { running: true });
    await turn(gpt, { priority: "low" });
    const first = await turn(claude, { priority: "critical" }), s = server();
    // Count in Postgres, including the reads inside the admission transaction.
    await db.execute(sql`create extension if not exists pg_stat_statements`);
    await db.execute(sql`select pg_stat_statements_reset()`);
    await s.drain();
    expect(s.started).toEqual([first.id]);
    const [row] = await db.execute<{ calls: number; walks: number }>(sql`select sum(calls)::int as calls,
      coalesce(sum(calls) filter (where query ilike 'with recursive reached%'), 0)::int as walks from pg_stat_statements
      where query ~* '^(select|with|insert|update|delete)' and query not like '%pg_stat_statements%'`);
    // One claim: the 35 of this line, which writes the run once and reads it less often, plus the agent row probe (timeout and share),
    // the interaction recheck's lock timeout and the check for a predecessor on another server.
    expect(row!.walks).toBe(1);
    expect(row!.calls - row!.walks).toBe(35 + 2 + 1 + 1);
  });

  it("ignores model limits without the priority line", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "off");
    await turn(claude, { running: true });
    const next = await turn(claude), s = server();
    await s.drain();
    expect(s.started).toEqual([next.id]);
  });

  it("passes a full maker without even offering it a place, then takes its first waiter immediately", async () => {
    const busy = await turn(claude, { running: true }), first = await turn(claude, { priority: "critical" });
    const next = await turn(gpt, { priority: "low" }), s = server();
    await s.drain();
    expect(s.started).toEqual([next.id]);
    expect(s.deps.getAgent.mock.calls.flat()).not.toContain(first.agentId);
    expect(runSlotMemory(db).resting.size).toBe(0);
    await turn(claude, { priority: "high" });
    await finish(busy.id);
    await s.drain();
    expect(s.started).toEqual([next.id, first.id]);
  });

  it("passes the oldest task for another model on the very same agent", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "1");
    await turn(claude, { running: true });
    const held = await turn(claude, { priority: "critical" });
    const next = await turn(claude, { agentId: held.agentId, override: gpt, priority: "low" }), s = server();
    await s.drain();
    expect(s.started).toEqual([next.id]);
    expect(runSlotMemory(db).resting.size).toBe(0);
  });

  it("fills both numbers in one look without trying the rest, and still starts other models", async () => {
    const a = await turn(claude), b = await turn(gpt);
    await turn("anthropic/claude-sonnet-5-5");
    await turn("openai/o3-mini");
    const other = await turn("google/gemini-3"), s = server();
    await s.drain();
    expect(s.started).toEqual([a.id, b.id, other.id]);
    expect(s.deps.getAgent).toHaveBeenCalledTimes(3);
    await s.drain();
    expect(s.deps.getAgent).toHaveBeenCalledTimes(3);
    expect(runSlotMemory(db).resting.size).toBe(0);
  });

  it("takes a person's request, a chat and a member's own agent outside a full maker, on both sides of the count", async () => {
    const busy = await turn(claude, { running: true }), ordinary = await turn(claude, { priority: "critical" });
    const mine = await turn(claude, { person: true }), chat = await turn(claude, { reserved: "chat" }), own = await turn(claude, { reserved: "own" });
    const s = server();
    await s.drain();
    expect(s.started.sort()).toEqual([mine.id, chat.id, own.id].sort());
    await finish(busy.id);
    await s.drain();
    expect(s.started.at(-1)).toBe(ordinary.id);
  });

  it("takes the oldest eligible wait on its turn, not a longer wait for the full maker", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "2");
    await limits({ claude: 1 });
    const first = await turn(claude, { priority: "critical" });
    await turn(claude, { priority: "low" });
    const longest = await turn(gpt, { priority: "low" }), s = server();
    await turn(gpt, { priority: "high" });
    await s.drain();
    expect(s.started).toEqual([first.id, longest.id]);
    expect(s.deps.getAgent).toHaveBeenCalledTimes(2);
  });

  it("keeps a capped run's age for the next tenth place, taking the oldest eligible wait this time", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "2");
    await limits({ claude: 1 });
    const busy = await turn(claude, { running: true }), oldest = await turn(claude, { priority: "low" });
    const eligible = await turn(gpt, { priority: "low" }), s = server();
    const created = async () => (await db.select({ at: heartbeatRuns.createdAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, oldest.id)))[0]!.at;
    const age = await created();
    for (let n = 1; n <= 20; n++) {
      const critical = await turn(gpt, { priority: "critical" });
      if (n === 20) await finish(busy.id);
      // On the last look there is still just one free server place.
      if (n === 20) vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
      await s.drain();
      expect(s.started.at(-1)).toBe(n === 10 ? eligible.id : n === 20 ? oldest.id : critical.id);
      expect(runSlotMemory(db).resting.has(oldest.id)).toBe(false);
      expect(await created()).toEqual(age);
      await finish(s.started.at(-1)!);
      if (n === 10) await finish(critical.id);
    }
  });

  it("rereads a lower number without cutting a turn, then reopens when below it", async () => {
    await limits({ claude: 2 });
    const a = await turn(claude), b = await turn(claude), s = server();
    await s.drain();
    const c = await turn(claude);
    await limits({ claude: 1 });
    await s.drain();
    expect(await running()).toBe(2);
    await finish(a.id);
    await s.drain();
    expect(s.started).toEqual([a.id, b.id]);
    await finish(b.id);
    await s.drain();
    expect(s.started).toEqual([a.id, b.id, c.id]);
  });

  it("honors zero, keeps the server ceiling and rereads an off switch", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    await limits({ claude: 0, gpt: 4 });
    const held = await turn(claude, { priority: "critical" }), first = await turn(gpt), s = server();
    await turn(gpt);
    await s.drain();
    expect(s.started).toEqual([first.id]);
    await limits({});
    await finish(first.id);
    await s.drain();
    expect(s.started).toEqual([first.id, held.id]);
  });

  it("uses the assignee's task selection for both a wait and a claim still preparing to launch", async () => {
    const first = await turn(gpt, { override: "claude-sonnet-5-5" });
    await turn(claude);
    const other = await turn(claude, { override: "openai/gpt-5.4" }), s = server();
    await s.drain();
    expect(s.started).toEqual([first.id, other.id]);
    await turn(gpt);
    await s.drain();
    expect(s.started).toEqual([first.id, other.id]);
  });

  it.each([{ launch: "global.anthropic.claude-sonnet-4-6" }, { launch: gpt, reported: "claude-fable-5-2" }])(
    "counts a running turn by its own record before today's settings: %o", async record => {
      await turn(gpt, { running: true, ...record });
      await turn(claude);
      const other = await turn(gpt), s = server();
      await s.drain();
      expect(s.started).toEqual([other.id]);
    });

  it("recognizes adapter defaults without treating an unrelated model as the default", async () => {
    await turn("", { running: true, agent: { adapterType: "claude_local" } });
    await turn("", { running: true, agent: { adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } } });
    await turn(claude);
    await turn(gpt);
    const other = await turn("third-party/not-gpt"), s = server();
    await s.drain();
    expect(s.started).toEqual([other.id]);
  });

  it("applies admin patches on another controller without a restart and leaves unnumbered makers alone", async () => {
    const app = express(), path = "/api/instance/settings/general";
    let admin = false;
    app.use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", userId: user, source: "session", isInstanceAdmin: admin, companyIds: [companyId] };
      next();
    });
    app.use("/api", instanceSettingsRoutes(db), errorHandler);
    const patch = (runSlotsByModel: object) => request(app).patch(path).send({ runSlotsByModel });
    await patch({ gpt: null }).expect(403);
    admin = true;
    await patch({ gpt: -1 }).expect(400);
    await patch({ claude: 0.5 }).expect(400);
    await patch({ other: 1 }).expect(400);
    await patch({ claudeHelpers: -1 }).expect(400);
    await patch({ claudeHelpers: 1.5 }).expect(400);
    await patch({ gptHelpers: -1 }).expect(400);
    const pool = createDb(database.connectionString), s = server(pool);
    try {
      await turn(claude, { running: true });
      const held = await turn(claude), a = await turn(gpt), b = await turn(gpt);
      await s.drain();
      expect(s.started).toEqual([a.id]);
      await patch({ claude: 1, claudeHelpers: 0, gpt: null }).expect(200);
      await request(app).patch(path).send({ censorUsernameInLogs: true }).expect(200);
      expect((await request(app).get(path).expect(200)).body.runSlotsByModel).toEqual({ claude: 1, claudeHelpers: 0 });
      await s.drain();
      expect(s.started).toEqual([a.id, b.id]);
      await patch({ claude: null, claudeHelpers: null }).expect(200);
      await s.drain();
      expect(s.started).toEqual([a.id, b.id, held.id]);
    } finally { await pool.$client.end(); }
  });

  it.each([
    ["a limit of a newer version", { claude: 1, claudeHelpers: 1, gpt: 1, later: 1 }, { claude: 1, claudeHelpers: 1, gpt: 1 }],
    ["a limit that is a word", { claude: 1, claudeHelpers: 1, gpt: "many" }, undefined],
    ["a word as the limit for coders", { claude: 1, gpt: 1, gptHelpers: "many" }, undefined],
    ["a limit below zero", { claude: -1 }, undefined],
    ["a limit with a fraction", { claude: 0.5 }, undefined],
    ["a list as a limit", { claude: [1] }, undefined],
    ["a word instead of the limits", "many", undefined],
  ])("keeps every other setting beside %s, and the line goes on", async (_why, stored, kept) => {
    const others = { censorUsernameInLogs: true, feedbackDataSharingPreference: "allowed" };
    await db.update(instanceSettings).set({ general: { ...others, runSlotsByModel: stored } });
    const settings = instanceSettingsService(db), read = async () => (await settings.getReadOnly())!.general;
    expect(await read()).toMatchObject(others);
    expect((await read()).runSlotsByModel).toEqual(kept);
    const first = await turn(claude), next = await turn(claude), s = server();
    await s.drain();
    expect(s.started).toEqual(kept ? [first.id] : [first.id, next.id]);
    await settings.updateGeneral({ reasoningDisplayDefault: "folded" });
    expect(await read()).toMatchObject({ ...others, reasoningDisplayDefault: "folded" });
    expect((await read()).runSlotsByModel).toEqual(kept);
  });

  const group = { metadata: { codingGroup: "build" } };
  it.each([
    [claude, gpt, { claude: 3, claudeHelpers: 1 }],
    [gpt, claude, { gpt: 3, gptHelpers: 1 }],
  ])("counts only turns of coders on %s, even if they have reports, except for personal work", async (maker, other, values) => {
    await limits(values);
    const design = await turn(maker, { agent: { role: "designer" } }), mine = await turn(maker, { person: true });
    const first = await turn(maker), held = await turn(maker, { agent: { role: "qa", ...group } });
    const review = await turn(maker, { agent: { role: "qa", metadata: { codingGroup: " " } } }), next = await turn(other);
    await db.update(agents).set({ reportsTo: first.agentId }).where(eq(agents.id, held.agentId));
    const s = server();
    await s.drain();
    // The first one leads the held one, and a leading agent with nothing at work goes ahead.
    expect(s.started).toEqual([mine.id, first.id, design.id, review.id, next.id]);
    await finish(design.id);
    await s.drain();
    expect(s.deps.getAgent.mock.calls.flat()).not.toContain(held.agentId);
    await finish(first.id);
    await s.drain();
    expect(s.started.at(-1)).toBe(held.id);
  });

  it.each([
    [claude, gpt, { claude: 2, claudeHelpers: 1 }],
    [gpt, claude, { gpt: 2, gptHelpers: 1 }],
  ])("starts other roles through a full helper limit on %s, but not through the maker limit", async (maker, free, values) => {
    await limits(values);
    const busy = await turn(maker, { running: true }), blocked = await turn(maker, { priority: "critical" });
    const first = await turn(maker, { agent: { role: "designer" } }), second = await turn(maker, { agent: { role: "qa" } });
    const other = await turn(free), s = server();
    await s.drain();
    expect(s.started).toEqual([first.id, other.id]);
    expect(s.deps.getAgent.mock.calls.flat()).not.toContain(second.agentId);
    await finish(busy.id);
    await s.drain();
    expect(s.started.at(-1)).toBe(blocked.id);
    await finish(first.id);
    await s.drain();
    expect(s.started.at(-1)).toBe(second.id);
  });

  it.each([
    [claude, gpt, "Claude", { claudeHelpers: 0 }, { claude: 1, claudeHelpers: 2 }, { claude: 2 }],
    [gpt, claude, "GPT", { gptHelpers: 0 }, { gpt: 1, gptHelpers: 2 }, { gpt: 2 }],
  ])("checks a helpers-only zero on %s at claim, on the card and in the watch, then clears it", async (maker, free, name, zero, full, more) => {
    await limits(zero);
    const held = await turn(maker), other = await turn(maker, { agent: { role: "designer" } }), next = await turn(free), s = server();
    await db.update(agents).set({ reportsTo: held.agentId }).where(eq(agents.id, other.agentId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, held.id));
    expect(await s.queue.claimQueuedRun(run!)).toBeNull();
    const card = (await executionProjectionsForRuns(db, companyId, [held.id])).get(held.id);
    expect(card?.cause).toBe("model_at_capacity");
    expect(card?.nextAction).toContain(`waits for a free place on ${name}`);
    const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), kinds: [], record: false,
      now: new Date(Date.now() + 90_000) });
    expect(report.violations.filter(v => v.kind === "queued_run").map(v => v.runId).sort()).toEqual([other.id, next.id].sort());
    await s.drain();
    expect(s.started).toEqual([other.id, next.id]);
    await limits(full);
    await s.drain();
    expect(s.started).not.toContain(held.id); // room for helpers, no room on this maker
    await limits(more);
    await s.drain();
    expect(s.started.at(-1)).toBe(held.id);
  });

  it.each([
    [gpt, { gpt: 14, gptHelpers: 8 }],
    [claude, { claude: 14, claudeHelpers: 8 }],
  ])("keeps the other places on %s free for turns behind a longer line of coders", async (maker, values) => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "60");
    await limits(values);
    const coders = new Set<string>(), readers: string[] = [], s = server();
    for (let n = 0; n < 12; n++) coders.add((await turn(maker)).id);
    for (let n = 0; n < 12; n++) coders.add((await turn(maker, { agent: { role: "qa", ...group } })).id);
    for (let n = 0; n < 6; n++) readers.push((await turn(maker, { agent: { role: "qa" } })).id);
    await s.drain();
    expect(s.started.filter(id => coders.has(id))).toHaveLength(8);
    expect(s.started.filter(id => !coders.has(id)).sort()).toEqual(readers.sort());
  });

  it("stops no coder when the number for coders falls below those at work, and starts none until it is below", async () => {
    await limits({ gpt: 5, gptHelpers: 2 });
    const a = await turn(gpt), b = await turn(gpt), s = server();
    await s.drain();
    const next = await turn(gpt);
    await limits({ gpt: 5, gptHelpers: 1 });
    await s.drain();
    expect(await running()).toBe(2);
    await finish(a.id);
    await s.drain();
    expect(s.started).toEqual([a.id, b.id]);
    await finish(b.id);
    await s.drain();
    expect(s.started).toEqual([a.id, b.id, next.id]);
  });

  it("starts GPT but no ordinary Claude turn when leads alone exceed the Claude number", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "120");
    await limits({ claude: 100, gpt: 35 });
    const leads = Array.from({ length: 101 }, () => randomUUID());
    await db.insert(agents).values(leads.map(id => ({ id, companyId, name: id, adapterType: "process", adapterConfig: { model: claude } })));
    await db.insert(agents).values(leads.map(reportsTo => ({ companyId, reportsTo, name: randomUUID(), status: "active" })));
    await db.insert(heartbeatRuns).values(leads.map(agentId => ({ companyId, agentId, invocationSource: "automation", status: "running", startedAt: new Date() })));
    const held = await turn(claude, { priority: "critical" }), next = await turn(gpt, { priority: "low" }), s = server();
    await s.drain();
    expect(s.started).toEqual([next.id]);
    expect(s.deps.getAgent.mock.calls.flat()).not.toContain(held.agentId);
    expect(await running()).toBe(102);
  });

  it.each([claude, gpt])("holds even a lead on a full %s, then gives it priority over a lesser helper", async maker => {
    const busy = await turn(maker, { running: true }), helper = await turn(maker, { priority: "low" });
    const lead = await turn(maker, { priority: "critical" }), other = await turn(maker === claude ? gpt : claude), s = server();
    await db.update(agents).set({ reportsTo: lead.agentId }).where(eq(agents.id, helper.agentId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, lead.id));
    expect(await s.queue.claimQueuedRun(run!)).toBeNull();
    await s.drain();
    expect(s.started).toEqual([other.id]);
    expect(runSlotMemory(db).resting.size).toBe(0);
    await finish(busy.id);
    await s.drain();
    expect(s.started).toEqual([other.id, lead.id]);
    await finish(lead.id);
    await s.drain();
    expect(s.started.at(-1)).toBe(helper.id);
  });

  it.each([
    ["the last place", gpt, {}, { claude: 1, gpt: 1 }],
    ["the last place for coders on Claude", claude, { role: "qa" }, { claude: 3, claudeHelpers: 1 }],
    ["the last place for coders on GPT", gpt, { role: "qa" }, { gpt: 3, gptHelpers: 1 }],
  ])("serializes two different claims for %s; the loser stays first and another turn still begins", async (_what, model, agent, values) => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    await limits(values);
    const coder = "role" in agent ? model : claude;
    const oldest = await turn(coder, { priority: "low" }), critical = await turn(coder, { priority: "critical" }), other = await turn(model, { agent });
    const pool = createDb(database.connectionString, { maxConnections: 6 }), a = server(), b = server(pool);
    runSlotMemory(pool).given.add(randomUUID()); // one line will pick the oldest and the other the critical one
    let drains: Promise<void[]> | undefined;
    try {
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
        drains = Promise.all([a.drain(), b.drain()]);
        await vi.waitFor(async () => {
          const [row] = await tx.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks
            where locktype = 'advisory' and not granted`);
          expect(row!.waiting).toBe(2);
        }, { timeout: 1_800, interval: 10 });
      });
      await drains;
      const started = a.started.concat(b.started);
      expect(started).toHaveLength(2);
      expect(started).toContain(other.id);
      expect(runSlotMemory(db).resting.size + runSlotMemory(pool).resting.size).toBe(0);
      const [won, lost] = started.includes(critical.id) ? [critical, oldest] : [oldest, critical];
      await finish(won.id);
      await a.drain();
      expect(a.started.at(-1)).toBe(lost.id);
    } finally { await drains; await pool.$client.end(); }
  });

  it.each([[claude, { claude: 3, claudeHelpers: 1 }], [gpt, { gpt: 3, gptHelpers: 1 }]])(
    "still starts another turn on %s in the very look that lost the last place for coders", async (maker, values) => {
      await limits(values);
      const lost = await turn(maker, { priority: "critical" }), other = await turn(maker, { agent: { role: "qa" } });
      const winner = await turn(maker, { priority: "low" }), s = server();
      let drain: Promise<void> | undefined;
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
        drain = s.drain();
        await vi.waitFor(async () => {
          const [row] = await tx.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks
            where locktype = 'advisory' and not granted`);
          expect(row!.waiting).toBe(1);
        }, { timeout: 1_800, interval: 10 });
        await tx.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, winner.id));
      });
      await drain;
      expect(s.started).toEqual([other.id]);
      await finish(winner.id);
      await s.drain();
      expect(s.started).toEqual([other.id, lost.id]);
    });

  it("gives dispatch one interval after clearing both limits, except for reserved and user-requested runs", async () => {
    await limits({ claude: 0, gpt: 0 });
    const a = await turn(claude), b = await turn(gpt);
    const reserved = await turn(claude, { reserved: "chat" }), requested = await turn(gpt, { person: true });
    const immediate = [reserved.id, requested.id].sort();
    const reader = createDb(database.connectionString);
    const watch = async (now: Date) => {
      const report = await runOwnershipReconciliationPass(reader, { state: createOwnershipReportState(), kinds: [], record: false, now });
      expect(report.retryNeeded).toBe(false);
      return { lost: report.violations.filter(v => v.reason === "queued_run_not_dispatched").map(v => v.runId).sort(), due: report.nextDueAt };
    };
    try {
      expect((await watch(new Date())).lost).toEqual(immediate);
      const cleared = await limits({});
      expect(cleared.general.runSlotsByModel).toEqual({});
      const due = new Date(cleared.updatedAt.getTime() + 65_000);
      expect(await watch(cleared.updatedAt)).toEqual({ lost: immediate, due });
      await instanceSettingsService(db).updateGeneral({ censorUsernameInLogs: true });
      await limits({});
      expect(await watch(new Date(due.getTime() - 1))).toEqual({ lost: immediate, due });
      expect(await watch(due)).toEqual({ lost: [...immediate, a.id, b.id].sort(), due: null });
    } finally { await reader.$client.end(); }
  });

  it.each([[0, 1], [2, 1], [0, null]] as const)("settles a single limit change from %s to %s", async (before, after) => {
    await limits({ claude: before, gpt: 0 });
    const lost = await turn(claude);
    await turn(gpt);
    const changed = await instanceSettingsService(db).updateGeneral({ runSlotsByModel: { claude: after } });
    const watch = async (ms: number) => (await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(),
      kinds: [], record: false, now: new Date(changed.updatedAt.getTime() + ms) })).violations.filter(v => v.kind === "queued_run").map(v => v.runId);
    expect(await watch(60_000)).toEqual([]);
    expect(await watch(65_000)).toEqual([lost.id]);
  });

  it("keeps a full or just freed maker out of the lost-dispatch report, not a free maker", async () => {
    const busy = await turn(claude, { running: true }), held = await turn(claude), free = await turn(gpt);
    const alarms = async (now: Date) => {
      const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), kinds: [], record: false, now });
      expect(report.retryNeeded).toBe(false);
      return report.violations.filter(v => v.kind === "queued_run").map(v => v.runId).sort();
    };
    const settled = new Date(Date.now() + 90_000);
    expect(await alarms(settled)).toEqual([free.id]);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: settled }).where(eq(heartbeatRuns.id, busy.id));
    expect(await alarms(settled)).toEqual([free.id]);
    expect(await alarms(new Date(settled.getTime() + 90_000))).toEqual([held.id, free.id].sort());
  });

  it("checks the model even on a direct claim with only a process limit", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "4");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", undefined);
    await turn(claude, { running: true });
    const held = await turn(claude), s = server();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, held.id));
    expect(await s.queue.claimQueuedRun(run!)).toBeNull();
    await limits({});
    expect(await s.queue.claimQueuedRun(run!)).toMatchObject({ id: held.id, status: "running" });
  });

  it("protects the wait from the stalled-run sweep and cancellation even with only an owned-run limit", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "4");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", undefined);
    await turn(claude, { running: true });
    const held = await turn(claude);
    await db.insert(heartbeatRuns).values(Array.from({ length: 6 }, () => ({ companyId, agentId: held.agentId, status: "succeeded",
      invocationSource: "automation", startedAt: new Date(), finishedAt: new Date() })));
    const stalled = async () => (await db.select({ is: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()), version: sql<string>`xmin::text` })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, held.id)))[0]!;
    await limits({});
    expect((await stalled()).is).toBe(true);
    await limits({ claude: 1 });
    const row = await stalled();
    expect(row.is).toBe(false);
    const cancel = createStalledQueuedRunCancel(createHeartbeatQueueTestDependencies(db));
    expect(await cancel({ companyId, runId: held.id, version: row.version, attachedWakes: 0 })).toBe(false);
  });

  it("explains only the model wait on the card", async () => {
    await turn(claude, { running: true });
    const held = await turn(claude), mine = await turn(claude, { person: true }), free = await turn(gpt), lead = await turn(claude);
    await db.update(agents).set({ reportsTo: lead.agentId }).where(eq(agents.id, held.agentId));
    const cards = await executionProjectionsForRuns(db, companyId, [held.id, mine.id, free.id, lead.id]);
    for (const { id } of [held, lead]) expect(cards.get(id)?.nextAction).toContain("waits for a free place on Claude");
    for (const { id } of [mine, free]) expect(cards.get(id)?.cause).not.toBe("model_at_capacity");
  });
});
