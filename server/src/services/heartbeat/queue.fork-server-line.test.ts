import type { Db } from "@paperclipai/db";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "./queue.js";

// A per-task gate the server line's SQL cannot see: the task's previous native session is still
// cleaning up, so its queued run is declined at the claim and stays queued.
const cleanupHeldIssues = vi.hoisted(() => new Set<string>());
vi.mock("../native-runtime/native-cleanup-admission-hold.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../native-runtime/native-cleanup-admission-hold.js")>();
  return { ...actual, nativeCleanupHoldsAdmission: async (...args: Parameters<typeof actual.nativeCleanupHoldsAdmission>) =>
    cleanupHeldIssues.has(args[1].issueId) ? "pending" as const : actual.nativeCleanupHoldsAdmission(...args) };
});

// The fork's server-wide run limit (PAPERCLIP_SERVER_MAX_RUNNING_RUNS) gives every company
// one shared pool of run slots. When one company's burst held them all, each slot one of its
// runs freed went straight back to it: the finishing agent's own dispatch pass claims before
// the broad pass that a freed slot asks for. Another company's older queued work waited for
// the whole burst. Real PostgreSQL, the real queue, wake admission and claim; only run
// execution is a stub, so a claimed run stays running.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping server line database test: ${support.reason}`);
describe.skipIf(!support.supported)("the server line under a shared server run limit", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-fork-server-line");
    db = createDb(database.connectionString, { maxConnections: 6 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    cleanupHeldIssues.clear();
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "4");
  });
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  // A time `spans` 60-second spans ago.
  const earlierBy = (spans: number) => new Date(Date.now() - spans * 60_000);
  // Ids that put the bursting company first in any table or index order, so order alone cannot favour the other.
  const id = (fill: string, last: number) => `${fill.repeat(8)}-${fill.repeat(4)}-4${fill.repeat(3)}-8${fill.repeat(3)}-${fill.repeat(11)}${last}`;

  async function twoCompanies(options: { burstRunning: number }) {
    const [burst] = await db.insert(companies).values({ id: id("0", 1), name: "Burst", issuePrefix: "BU" }).returning();
    const [other] = await db.insert(companies).values({ id: id("f", 1), name: "Other", issuePrefix: "OT" }).returning();
    const userId = "server-line-owner";
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "server-line@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    for (const company of [burst!, other!]) {
      await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: userId,
        status: "active", membershipRole: "operator" });
      await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, company.id));
    }
    const agent = async (agentId: string, companyId: string, name: string) => (await db.insert(agents).values({ id: agentId, companyId, name,
      role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } } }).returning())[0]!;
    const burstA = await agent(id("0", 2), burst!.id, "Burst A"), burstB = await agent(id("0", 3), burst!.id, "Burst B");
    const otherA = await agent(id("f", 2), other!.id, "Reviewer"), otherB = await agent(id("f", 3), other!.id, "Lead");

    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (agentId: string) => (await db.select().from(agents).where(eq(agents.id, agentId)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    const queue = createHeartbeatQueue(db, deps);
    const settle = async () => {
      while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };

    // Queue runs through the real wake path with dispatch held, then age them.
    deps.canStartNewExternalBotWork.mockResolvedValue(false);
    const queueRun = async (target: typeof burstA, title: string, queuedAgo: number) => {
      const [issue] = await db.insert(issues).values({ companyId: target.companyId, title, status: "todo",
        assigneeAgentId: target.id }).returning();
      await queue.enqueueWakeup(target.id, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId: issue!.id }, requestedByActorType: "system", requestedByActorId: null,
        contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeReason: "issue_assigned" } });
      await settle();
      const [run] = await db.update(heartbeatRuns).set({ createdAt: earlierBy(queuedAgo) })
        .where(and(eq(heartbeatRuns.agentId, target.id), eq(heartbeatRuns.status, "queued"),
          sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue!.id}`)).returning();
      expect(run).toBeDefined();
      return run!;
    };
    // The burst's backlog is the OLDEST work on the server; the other company's runs came later.
    for (let index = 0; index < 4; index++) await queueRun(burstA, `Burst A ${index}`, 40 - index);
    for (let index = 0; index < 4; index++) await queueRun(burstB, `Burst B ${index}`, 30 - index);
    const otherRuns = [await queueRun(otherA, "Review the release", 20), await queueRun(otherB, "Plan the week", 15)];

    for (let index = 0; index < options.burstRunning; index++) {
      const holder = index % 2 ? burstB : burstA;
      await db.insert(heartbeatRuns).values({ companyId: holder.companyId, agentId: holder.id, status: "running",
        invocationSource: "automation", triggerDetail: "system", startedAt: earlierBy(5), createdAt: earlierBy(50) });
    }
    deps.canStartNewExternalBotWork.mockResolvedValue(true);
    return { burst: burst!, other: other!, otherRuns, deps, queue, settle };
  }

  type Fixture = Awaited<ReturnType<typeof twoCompanies>>;
  const running = async (companyId: string) => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")))).length;
  const serverRunning = async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.status, "running"))).length;
  const statusOf = async (runId: string) => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, runId)))[0]!.status;

  async function endBurstRuns(f: Fixture, count: number) {
    const done = await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.burst.id), eq(heartbeatRuns.status, "running")))
      .orderBy(asc(heartbeatRuns.startedAt), asc(heartbeatRuns.id)).limit(count);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(inArray(heartbeatRuns.id, done.map(run => run.id)));
    return done;
  }

  // What a run's end does under a limit: the finishing agent's own pass at once, then the
  // broad pass that the freed slot's server-wide wake runs about a second later.
  async function finishBurstRuns(f: Fixture, count: number) {
    const done = await endBurstRuns(f, count);
    for (const run of done) await f.queue.startNextQueuedRunForAgent(run.agentId);
    await f.settle();
    const afterOwnPasses = await running(f.burst.id);
    await f.queue.resumeQueuedRunsAfterDrain();
    await f.settle();
    return { afterOwnPasses };
  }

  it("gives the slot a burst frees to the other company's oldest queued run, and the burst keeps its share", async () => {
    const f = await twoCompanies({ burstRunning: 4 });
    expect(await serverRunning()).toBe(4);

    // The finishing agent does not take its own freed slot back while the other company waits.
    const first = await finishBurstRuns(f, 1);
    expect(first.afterOwnPasses).toBe(3);
    expect(await statusOf(f.otherRuns[0]!.id)).toBe("running");
    expect(await statusOf(f.otherRuns[1]!.id)).toBe("queued");
    expect(await serverRunning()).toBe(4);

    const otherStarts: number[] = [await running(f.other.id)];
    for (let round = 2; round <= 5; round++) {
      await finishBurstRuns(f, 1);
      // Every freed slot is used at once: no second ceiling holds one idle.
      expect(await serverRunning()).toBe(4);
      otherStarts.push(await running(f.other.id));
    }
    // 0 against 4, then 1 against 3: the other company goes first. At 2 and 2 the burst's
    // older runs go next, so the burst is not starved either.
    expect(otherStarts).toEqual([1, 2, 2, 2, 2]);
    expect(await statusOf(f.otherRuns[1]!.id)).toBe("running");
    expect(await running(f.burst.id)).toBe(2);
    expect(new Set(f.deps.executeRun.mock.calls.map(([runId]) => runId)).size).toBe(f.deps.executeRun.mock.calls.length);
  }, 120_000);

  it("gives two slots freed at once to the company running fewer runs", async () => {
    const f = await twoCompanies({ burstRunning: 4 });
    const freed = await finishBurstRuns(f, 2);
    expect(freed.afterOwnPasses).toBe(2);
    expect(await running(f.other.id)).toBe(2);
    expect(await running(f.burst.id)).toBe(2);
  }, 120_000);

  it("gives way only for the slots the runs ahead are owed: of two freed slots the finishing company keeps one", async () => {
    const f = await twoCompanies({ burstRunning: 3 });
    // The other company runs 1 and its two queued runs are now the oldest on the server.
    const [holder] = await db.select().from(agents).where(eq(agents.companyId, f.other.id)).limit(1);
    await db.insert(heartbeatRuns).values({ companyId: f.other.id, agentId: holder!.id, status: "running",
      invocationSource: "automation", triggerDetail: "system", startedAt: earlierBy(5), createdAt: earlierBy(50) });
    for (const [index, run] of f.otherRuns.entries()) {
      await db.update(heartbeatRuns).set({ createdAt: earlierBy(60 - index) }).where(eq(heartbeatRuns.id, run.id));
    }
    // Two burst runs end: 1 and 1 running, two slots free. The other company is owed one of
    // them (its second run would stand at 2 running), so the finishing agent keeps the other.
    const freed = await finishBurstRuns(f, 2);
    expect(freed.afterOwnPasses).toBe(2);
    expect(await running(f.burst.id)).toBe(2);
    expect(await running(f.other.id)).toBe(2);
  }, 120_000);

  it("does not give way to a run whose agent is already at its own limit", async () => {
    const f = await twoCompanies({ burstRunning: 3 });
    // The other company's only waiting run belongs to an agent that runs all it allows.
    const [first] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.otherRuns[0]!.id));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, first!.agentId));
    await db.insert(heartbeatRuns).values({ companyId: f.other.id, agentId: first!.agentId, status: "running",
      invocationSource: "automation", triggerDetail: "system", startedAt: earlierBy(5), createdAt: earlierBy(50) });
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.otherRuns[1]!.id));
    const freed = await finishBurstRuns(f, 1);
    // The finishing agent's own pass keeps the slot at once; nothing ahead could take it.
    expect(freed.afterOwnPasses).toBe(3);
    expect(await serverRunning()).toBe(4);
  }, 120_000);

  it("a visit takes a second slot only when the line gives it: the line is read before each claim", async () => {
    const f = await twoCompanies({ burstRunning: 1 });
    // Equal running counts (1 and 1) with two slots free. The burst's backlog is older, so it is
    // first in line, but only for one slot: after it the other company runs fewer.
    const [holder] = await db.select().from(agents).where(eq(agents.companyId, f.other.id)).limit(1);
    await db.insert(heartbeatRuns).values({ companyId: f.other.id, agentId: holder!.id, status: "running",
      invocationSource: "automation", triggerDetail: "system", startedAt: earlierBy(5), createdAt: earlierBy(50) });
    await f.queue.resumeQueuedRunsAfterDrain();
    await f.settle();
    expect(await running(f.burst.id)).toBe(2);
    expect(await running(f.other.id)).toBe(2);
  }, 120_000);

  it("the broad pass offers a freed slot to the least-served company first, not in table order", async () => {
    const f = await twoCompanies({ burstRunning: 4 });
    await endBurstRuns(f, 1);
    await f.queue.resumeQueuedRunsAfterDrain();
    await f.settle();
    expect(await serverRunning()).toBe(4);
    expect(await statusOf(f.otherRuns[0]!.id)).toBe("running");
  }, 120_000);

  it("does not leave a freed slot idle when the company ahead cannot start", async () => {
    const f = await twoCompanies({ burstRunning: 4 });
    // The other company's agents are held by a gate the server line cannot see.
    f.deps.canStartNewExternalBotWork.mockImplementation(async agent => agent.companyId !== f.other.id);
    await finishBurstRuns(f, 2);
    expect(await serverRunning()).toBe(4);
    expect(await running(f.other.id)).toBe(0);
  }, 120_000);

  it("lets one company alone use every slot: the line adds no ceiling", async () => {
    const f = await twoCompanies({ burstRunning: 0 });
    // Only the burst has work it can start.
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
      .where(inArray(heartbeatRuns.id, f.otherRuns.map(run => run.id)));
    await f.queue.resumeQueuedRunsAfterDrain();
    await f.settle();
    expect(await running(f.burst.id)).toBe(4);
  }, 120_000);

  // Companies and agents for the counterexamples below, each company's ids filled with its own digit.
  async function lineWorld() {
    const userId = "server-line-owner";
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "server-line@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (agentId: string) => (await db.select().from(agents).where(eq(agents.id, agentId)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    const queue = createHeartbeatQueue(db, deps);
    const settle = async () => {
      while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };
    deps.canStartNewExternalBotWork.mockResolvedValue(false);
    const company = async (fill: string, name: string) => {
      const [row] = await db.insert(companies).values({ id: id(fill, 1), name, issuePrefix: name.slice(0, 3).toUpperCase() }).returning();
      await db.insert(companyMemberships).values({ companyId: row!.id, principalType: "user", principalId: userId,
        status: "active", membershipRole: "operator" });
      await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, row!.id));
      return row!;
    };
    const agent = async (companyId: string, fill: string, last: number, name: string) => (await db.insert(agents).values({
      id: id(fill, last), companyId, name, role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } } }).returning())[0]!;
    // A queued run through the real wake path, dispatch held, then aged.
    const queueRun = async (target: typeof agents.$inferSelect, title: string, queuedAgo: number) => {
      const [issue] = await db.insert(issues).values({ companyId: target.companyId, title, status: "todo",
        assigneeAgentId: target.id }).returning();
      await queue.enqueueWakeup(target.id, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId: issue!.id }, requestedByActorType: "system", requestedByActorId: null,
        contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeReason: "issue_assigned" } });
      await settle();
      const [run] = await db.update(heartbeatRuns).set({ createdAt: earlierBy(queuedAgo) })
        .where(and(eq(heartbeatRuns.agentId, target.id), eq(heartbeatRuns.status, "queued"),
          sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue!.id}`)).returning();
      expect(run).toBeDefined();
      return { ...run!, issueId: issue!.id };
    };
    const holdRunning = async (target: typeof agents.$inferSelect, count: number) => {
      for (let index = 0; index < count; index++) {
        await db.insert(heartbeatRuns).values({ companyId: target.companyId, agentId: target.id, status: "running",
          invocationSource: "automation", triggerDetail: "system", startedAt: earlierBy(5), createdAt: earlierBy(90) });
      }
    };
    // Lift the hold; agents of `gated` companies stay held by a gate the line's SQL cannot see.
    const open = (...gated: string[]) =>
      deps.canStartNewExternalBotWork.mockImplementation(async target => !gated.includes(target.companyId));
    return { deps, queue, settle, company, agent, queueRun, holdRunning, open };
  }

  it("a run that cannot start does not lend its place in the line to newer work of its own agent", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "3");
    const w = await lineWorld();
    const a = await w.company("1", "Alpha"), b = await w.company("2", "Beta");
    const alpha = await w.agent(a.id, "1", 2, "Alpha"), beta = await w.agent(b.id, "2", 2, "Beta");
    // One run each and one free slot. Alpha's oldest run is held; Beta's run came next; Alpha's newer run last.
    const a1 = await w.queueRun(alpha, "Alpha held", 30);
    const b1 = await w.queueRun(beta, "Beta ready", 20);
    const a2 = await w.queueRun(alpha, "Alpha newer", 10);
    cleanupHeldIssues.add(a1.issueId);
    await w.holdRunning(alpha, 1);
    await w.holdRunning(beta, 1);
    w.open();
    await w.queue.resumeQueuedRunsAfterDrain();
    await w.settle();
    expect(await statusOf(a1.id)).toBe("queued");
    expect(await statusOf(b1.id)).toBe("running");
    expect(await statusOf(a2.id)).toBe("queued");
    expect(await serverRunning()).toBe(3);
  }, 120_000);

  it("does not leave a slot idle when a visit spends its claim attempts on runs that cannot start", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "2");
    const w = await lineWorld();
    const c = await w.company("3", "Gamma"), x = await w.company("4", "Xray");
    const gamma = await w.agent(c.id, "3", 2, "Gamma"), xray = await w.agent(x.id, "4", 2, "Xray");
    // Gamma runs nothing, so it is first in line, but a gate the SQL cannot see holds it.
    await w.queueRun(gamma, "Gamma gated", 60);
    // Xray's agent has 24 older runs held by cleanup (one pass's claim attempts), then one that can start.
    for (let index = 0; index < 24; index++) {
      cleanupHeldIssues.add((await w.queueRun(xray, `Xray held ${index}`, 50 - index)).issueId);
    }
    const ready = await w.queueRun(xray, "Xray ready", 5);
    await w.holdRunning(xray, 1);
    w.open(c.id);
    await w.queue.resumeQueuedRunsAfterDrain();
    await w.settle();
    expect(await statusOf(ready.id)).toBe("running");
    expect(await serverRunning()).toBe(2);
  }, 180_000);

  it("the finishing agent does not take its freed slot ahead of an older run of another agent in its own company", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "2");
    const w = await lineWorld();
    const only = await w.company("5", "Solo");
    const busy = await w.agent(only.id, "5", 2, "Busy"), waiting = await w.agent(only.id, "5", 3, "Waiting");
    const older = await w.queueRun(waiting, "Waiting since earlier", 30);
    const backlog = [await w.queueRun(busy, "Busy 1", 10), await w.queueRun(busy, "Busy 2", 9)];
    await w.holdRunning(busy, 2);
    w.open();
    // One of the busy agent's runs ends; its own pass runs at once.
    const [done] = await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.agentId, busy.id), eq(heartbeatRuns.status, "running"))).limit(1);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, done!.id));
    await w.queue.startNextQueuedRunForAgent(busy.id);
    await w.settle();
    expect(await statusOf(backlog[0]!.id)).toBe("queued");
    await w.queue.resumeQueuedRunsAfterDrain();
    await w.settle();
    expect(await statusOf(older.id)).toBe("running");
    expect(await statusOf(backlog[0]!.id)).toBe("queued");
    expect(await serverRunning()).toBe(2);
  }, 120_000);

  it("after a company that cannot start, the next slot goes on along the line, not to a company already running more", async () => {
    const w = await lineWorld();
    const a = await w.company("6", "Alpha"), b = await w.company("7", "Beta"), c = await w.company("8", "Gamma");
    const alpha = await w.agent(a.id, "6", 2, "Alpha"), beta = await w.agent(b.id, "7", 2, "Beta");
    const gamma = await w.agent(c.id, "8", 2, "Gamma");
    // Limit 4. Alpha 0 running with two ready runs on one agent, the oldest first; Beta 0 running with one
    // run held by a gate the SQL cannot see; Gamma 2 running with one ready run.
    const alphaRuns = [await w.queueRun(alpha, "Alpha first", 30), await w.queueRun(alpha, "Alpha second", 25)];
    await w.queueRun(beta, "Beta gated", 28);
    const gammaRun = await w.queueRun(gamma, "Gamma ready", 40);
    await w.holdRunning(gamma, 2);
    w.open(b.id);
    await w.queue.resumeQueuedRunsAfterDrain();
    await w.settle();
    expect([await running(a.id), await running(b.id), await running(c.id)]).toEqual([2, 0, 2]);
    expect(await statusOf(alphaRuns[1]!.id)).toBe("running");
    expect(await statusOf(gammaRun.id)).toBe("queued");
  }, 120_000);
});
