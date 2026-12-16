import type { Db } from "@paperclipai/db";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "./queue.js";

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

  it("a turn in the line admits one claim: the line is read again before the next slot", async () => {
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
});
