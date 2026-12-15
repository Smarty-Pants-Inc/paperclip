import type { Db } from "@paperclipai/db";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { listUndispatchedQueuedRuns } from "../queued-run-dispatch-liveness.js";
import { notifyQueuedRunDispatch } from "../run-dispatch-notifications.js";
import { createHeartbeatQueue } from "./queue.js";
// Only symbols the base tree has too, so each case also runs (and fails where it should) without the company limit.
import { assertServerRunSlotFree } from "./run-slot-admission.js";

// One server run limit is shared by every company. Without a company limit a
// TEST load can hold every slot, and each slot it frees goes straight back to it
// (the finishing agent's own pass claims first), so a real company's runs wait the
// whole load. The company limit keeps one company from holding the whole pool.
// Real PostgreSQL, the real queue and claim; only run execution is a stub, so a
// claimed run stays running.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping company run limit database test: ${support.reason}`);
describe.skipIf(!support.supported)("a server run limit shared by two companies, with a company limit", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-fork-company-run-limit");
    db = createDb(database.connectionString, { maxConnections: 6 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "4");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", "3");
  });
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  const earlierBy = (m: number) => new Date(Date.now() - m * 60_000);

  async function twoCompanies(options: { testHoldsEverySlot: boolean }) {
    // Ids that put TEST first in any table or index order, so order alone cannot favour the real company.
    const id = (fill: string, last: number) => `${fill.repeat(8)}-${fill.repeat(4)}-4${fill.repeat(3)}-8${fill.repeat(3)}-${fill.repeat(11)}${last}`;
    const [test] = await db.insert(companies).values({ id: id("0", 1), name: "TEST load", issuePrefix: "TL" }).returning();
    const [real] = await db.insert(companies).values({ id: id("f", 1), name: "Real company", issuePrefix: "RC" }).returning();
    const userId = "company-run-limit-owner";
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "company-run-limit@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    for (const company of [test!, real!]) {
      await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: userId,
        status: "active", membershipRole: "operator" });
      await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, company.id));
    }
    const agent = async (agentId: string, companyId: string, name: string) => (await db.insert(agents).values({ id: agentId, companyId, name, role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } } }).returning())[0]!;
    const testA = await agent(id("0", 2), test!.id, "TEST ramp A"), testB = await agent(id("0", 3), test!.id, "TEST ramp B");
    const realA = await agent(id("f", 2), real!.id, "Reviewer");

    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.canStartNewExternalBotWork.mockResolvedValue(true);
    const queue = createHeartbeatQueue(db, deps);
    const settle = async () => {
      while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };
    // Queue a run through the real wake path; it dispatches unless dispatch is held.
    const queueRun = async (target: typeof testA, title: string, queuedAgo?: number) => {
      const [issue] = await db.insert(issues).values({ companyId: target.companyId, title, status: "todo",
        assigneeAgentId: target.id }).returning();
      await queue.enqueueWakeup(target.id, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId: issue!.id }, requestedByActorType: "system", requestedByActorId: null,
        contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeReason: "issue_assigned" } });
      await settle();
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, target.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue!.id}`));
      expect(run).toBeDefined();
      if (queuedAgo !== undefined && run!.status === "queued")
        await db.update(heartbeatRuns).set({ createdAt: earlierBy(queuedAgo) }).where(eq(heartbeatRuns.id, run!.id));
      return run!;
    };

    if (options.testHoldsEverySlot) {
      // TEST's backlog is the oldest work on the server; it already holds all 4 slots
      // (as it does without a company limit), and the real company's run waits.
      deps.canStartNewExternalBotWork.mockResolvedValue(false);
      for (let index = 0; index < 4; index++) await queueRun(testA, `TEST A ${index}`, 40 - index);
      for (let index = 0; index < 4; index++) await queueRun(testB, `TEST B ${index}`, 30 - index);
      await queueRun(realA, "Review the release", 20);
      for (const holder of [testA, testA, testB, testB]) {
        await db.insert(heartbeatRuns).values({ companyId: holder.companyId, agentId: holder.id, status: "running",
          invocationSource: "automation", triggerDetail: "system", startedAt: earlierBy(5), createdAt: earlierBy(50) });
      }
      deps.canStartNewExternalBotWork.mockResolvedValue(true);
    }
    return { test: test!, real: real!, testA, testB, realA, deps, queue, settle, queueRun };
  }

  type Fixture = Awaited<ReturnType<typeof twoCompanies>>;
  const running = async (companyId: string) => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")))).length;
  const serverRunning = async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.status, "running"))).length;

  // The settled hints of queued-run dispatch wakes; "*" is the server-wide pass.
  function watchDispatchWakes() {
    const wakes: string[][] = [];
    const stop = subscribeDatabaseWork(db, DELIVERY_QUEUES.queuedRunDispatch, (event, hints) => {
      if (event === "settled") wakes.push([...(hints ?? ["*"])]);
    });
    return { wakes, stop, broad: () => wakes.filter(hints => hints.includes("*")).length };
  }

  // One TEST run ends. Its end wakes queued-run dispatch in the same transaction, as
  // writeRunStatus does (a "*" wake under a server limit), and asks for its own agent's
  // next run, as executeRun's cleanup does.
  async function finishOneTestRun(f: Fixture) {
    const [done] = await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.test.id), eq(heartbeatRuns.status, "running")))
      .orderBy(asc(heartbeatRuns.startedAt), asc(heartbeatRuns.id)).limit(1);
    await db.transaction(async tx => {
      await notifyQueuedRunDispatch(tx, { companyId: done!.companyId, runId: done!.id });
      await tx.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, done!.id));
    });
    await f.queue.startNextQueuedRunForAgent(done!.agentId);
    await f.settle();
  }

  it("a slot TEST frees goes to the real company: the run's end wakes the server-wide pass, and TEST's own pass takes nothing", async () => {
    const f = await twoCompanies({ testHoldsEverySlot: true });
    expect(await serverRunning()).toBe(4);
    const watch = watchDispatchWakes();
    try {
      const realRunning: number[] = [], testRunning: number[] = [];
      for (let round = 1; round <= 5; round++) {
        const broadBefore = watch.broad();
        await finishOneTestRun(f);
        // In round 1 TEST still runs 3: at its limit, its own pass tries none of its ordinary runs,
        // and the run's end has asked for the "*" pass.
        if (round === 1) {
          expect(await running(f.test.id)).toBe(3);
          expect(watch.broad()).toBeGreaterThan(broadBefore);
        }
        // The "*" wake's pass, as the queued-run dispatch work runs it.
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(await serverRunning()).toBe(4);
        realRunning.push(await running(f.real.id));
        testRunning.push(await running(f.test.id));
      }
      // The real company got the freed slot at once and keeps it; TEST keeps the other 3.
      expect(realRunning).toEqual([1, 1, 1, 1, 1]);
      expect(testRunning).toEqual([3, 3, 3, 3, 3]);
      // The real run ends; nobody else waits. TEST, at its limit, does not take the free slot, and the
      // server-wide pass does not visit it, so a refusal cannot wake that pass again and again.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.companyId, f.real.id), eq(heartbeatRuns.status, "running")));
      const broadBefore = watch.broad();
      await f.queue.resumeQueuedRunsAfterDrain();
      await f.settle();
      expect(await running(f.test.id)).toBe(3);
      expect(await serverRunning()).toBe(3);
      expect(watch.broad()).toBe(broadBefore);
      // Each claim's execution started exactly once.
      expect(new Set(f.deps.executeRun.mock.calls.map(([runId]) => runId)).size).toBe(f.deps.executeRun.mock.calls.length);
    } finally {
      watch.stop();
    }
  }, 120_000);

  it("a fresh real-company run starts at once while TEST has a big backlog, and TEST never runs more than 3", async () => {
    const f = await twoCompanies({ testHoldsEverySlot: false });
    for (let index = 0; index < 5; index++) {
      await f.queueRun(index % 2 ? f.testB : f.testA, `TEST ${index}`);
      expect(await running(f.test.id)).toBeLessThanOrEqual(3);
    }
    expect(await running(f.test.id)).toBe(3);
    const realRun = await f.queueRun(f.realA, "Review the release");
    expect((await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, realRun.id)))[0]!.status)
      .toBe("running");
    expect(await running(f.real.id)).toBe(1);
    expect(await running(f.test.id)).toBe(3);
    expect(await serverRunning()).toBe(4);
    // TEST's runs held by its limit wait like an agent at its own limit: the watchdog does not count them as lost.
    const undispatched = await listUndispatchedQueuedRuns(db);
    expect(undispatched.filter(run => run.companyId === f.test.id)).toEqual([]);
  }, 120_000);

  it("without a company limit nothing changes: TEST can take every slot", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", undefined);
    const f = await twoCompanies({ testHoldsEverySlot: false });
    for (let index = 0; index < 5; index++) await f.queueRun(index % 2 ? f.testB : f.testA, `TEST ${index}`);
    expect(await running(f.test.id)).toBe(4);
    await f.queueRun(f.realA, "Review the release");
    expect(await running(f.real.id)).toBe(0);
    expect(await serverRunning()).toBe(4);
  }, 120_000);

  it("the review claim's server admission check refuses only the company at its limit", async () => {
    const f = await twoCompanies({ testHoldsEverySlot: false });
    for (let index = 0; index < 3; index++) await f.queueRun(f.testA, `TEST ${index}`);
    expect(await running(f.test.id)).toBe(3);
    const [testQueued] = await db.insert(heartbeatRuns).values({ companyId: f.test.id, agentId: f.testB.id, status: "queued",
      invocationSource: "automation", triggerDetail: "system" }).returning();
    const [realQueued] = await db.insert(heartbeatRuns).values({ companyId: f.real.id, agentId: f.realA.id, status: "queued",
      invocationSource: "automation", triggerDetail: "system" }).returning();
    // native-review-dispatch passes its locked run to this check as `beforeIssueWrite`.
    await expect(db.transaction(tx => assertServerRunSlotFree(tx as unknown as Db, testQueued!)))
      .rejects.toThrow("The company already runs as many runs at once as the server allows one company.");
    await expect(db.transaction(tx => assertServerRunSlotFree(tx as unknown as Db, realQueued!))).resolves.toBeUndefined();
    // With the server full, the refusal is the server's, as before.
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(inArray(heartbeatRuns.id, [realQueued!.id]));
    await expect(db.transaction(tx => assertServerRunSlotFree(tx as unknown as Db, testQueued!)))
      .rejects.toThrow("The server has no free run slots.");
  }, 120_000);
});
