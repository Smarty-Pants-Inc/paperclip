import type { Db } from "@paperclipai/db";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { and, eq, sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { listUndispatchedQueuedRuns } from "../queued-run-dispatch-liveness.js";
import { notifyQueuedRunDispatch, type QueuedRunAgentScope } from "../run-dispatch-notifications.js";
import { registerRunDispatchWork } from "./dispatch-work.js";
import { createHeartbeatQueue } from "./queue.js";

// The task's previous native session is still cleaning up for these issues, so their queued runs stay queued.
const cleanupHeld = vi.hoisted(() => new Set<string>());
vi.mock("../native-runtime/native-cleanup-admission-hold.js", () => ({
  nativeCleanupHoldsAdmission: async (_db: unknown, input: { issueId: string }) => cleanupHeld.has(input.issueId) ? "pending" : null,
}));

// Wake safety of the company limit under the server run limit, driven through the real queued-run dispatch
// consumer (the delivery work coordinator and registerRunDispatchWork) on real PostgreSQL. Only run execution
// is a stub, so a claimed run stays running.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping company run limit wake test: ${support.reason}`);
describe.skipIf(!support.supported)("company run limit wakes, through the real dispatch consumer", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  const stops: Array<() => Promise<unknown> | unknown> = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-fork-company-run-wake");
    db = createDb(database.connectionString, { maxConnections: 8 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    cleanupHeld.clear();
  });
  afterEach(async () => {
    for (const stop of stops.splice(0).reverse()) await stop();
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  const userId = "company-run-wake-owner";
  async function company(name: string, prefix: string) {
    const [row] = await db.insert(companies).values({ name, issuePrefix: prefix }).returning();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "company-run-wake@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId: row!.id, principalType: "user", principalId: userId,
      status: "active", membershipRole: "operator" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, row!.id));
    return row!;
  }
  const agent = async (companyId: string, name: string) => (await db.insert(agents).values({ companyId, name, role: "engineer",
    status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
    runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } } }).returning())[0]!;
  type Agent = Awaited<ReturnType<typeof agent>>;

  function fixture() {
    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.canStartNewExternalBotWork.mockResolvedValue(true);
    const queue = createHeartbeatQueue(db, deps);
    const settle = async () => {
      while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };
    const queueRun = async (target: Agent, title: string) => {
      const [issue] = await db.insert(issues).values({ companyId: target.companyId, title, status: "todo",
        assigneeAgentId: target.id }).returning();
      await queue.enqueueWakeup(target.id, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId: issue!.id }, requestedByActorType: "system", requestedByActorId: null,
        contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeReason: "issue_assigned" } });
      await settle();
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, target.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue!.id}`));
      return run!;
    };
    // The queued-run dispatch consumer as the server registers it; it counts its passes.
    const passes: string[] = [];
    let passesDone = 0;
    const errors: unknown[] = [];
    const startConsumer = async () => {
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
      const worker = registerRunDispatchWork(coordinator, {
        promoteDueScheduledRetries: async () => undefined,
        nextScheduledRetryAt: async () => null,
        resumeQueuedRunsAfterDrain: async (scope?: QueuedRunAgentScope) => {
          passes.push(scope ? JSON.stringify(scope) : "*");
          try {
            await queue.resumeQueuedRunsAfterDrain(scope);
            await settle();
          } finally {
            passesDone += 1;
          }
        },
        listUndispatchedQueuedRuns: scope => listUndispatchedQueuedRuns(db, scope),
        schedulingSuppressed: async () => false,
      }, () => true);
      stops.push(() => coordinator.stop());
      await worker.ready;
    };
    // Waits until a pass that started after `before` passes had completed has finished, and no pass is running.
    const passCompleted = (before: number) => vi.waitFor(() => {
      expect(passesDone).toBeGreaterThan(before);
      expect(passesDone).toBe(passes.length);
    }, { timeout: 10_000, interval: 50 });
    return { deps, queue, settle, queueRun, passes, errors, startConsumer, passCompleted, passesDone: () => passesDone };
  }

  const running = async (companyId: string) => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")))).length;
  const status = async (runId: string) => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, runId)))[0]!.status;
  const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
  function watchBroadWakes() {
    let broad = 0;
    const stop = subscribeDatabaseWork(db, DELIVERY_QUEUES.queuedRunDispatch, (event, hints) => {
      if (event === "settled" && (hints ?? new Set(["*"])).has("*")) broad += 1;
    });
    stops.push(stop);
    return () => broad;
  }

  it("a release back to the queue that commits after the server-wide pass still wakes it, and the waiting run starts once", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "3");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", "1");
    const a = await company("Company A", "CA"), b = await company("Company B", "CB");
    const a1 = await agent(a.id, "A one"), b1 = await agent(b.id, "B one"), b2 = await agent(b.id, "B two");
    const f = fixture();
    // A and B each hold their one slot; A's next run and B's run on another agent wait for their company.
    expect(await status((await f.queueRun(a1, "A running")).id)).toBe("running");
    const aWaiting = await f.queueRun(a1, "A waiting");
    const bClaim = await f.queueRun(b1, "B running");
    expect(await status(bClaim.id)).toBe("running");
    const bWaiting = await f.queueRun(b2, "B waiting");
    expect(await status(aWaiting.id)).toBe("queued");
    expect(await status(bWaiting.id)).toBe("queued");
    await f.startConsumer();
    await sleep(1_500);
    expect(await running(b.id)).toBe(1);

    // Suppression began just before B's claimed run executed, so it goes back to the queue with no claim to
    // name. Hold that release transaction (it waits on the run row) across a whole server-wide pass.
    // The released run's own task is then held by cleanup, so the slot can only go to B's waiting run.
    cleanupHeld.add((bClaim.contextSnapshot as { issueId: string }).issueId);
    let releaseHolder: () => void = () => undefined;
    const holderLocked = new Promise<void>(locked => {
      void db.transaction(async tx => {
        await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, bClaim.id)).for("update");
        await new Promise<void>(release => { releaseHolder = release; locked(); });
      });
    });
    let release: Promise<unknown> | undefined;
    let executionsBefore = 0;
    try {
      await holderLocked;
      release = f.queue.releaseRunClaimedJustBeforeSuppression(bClaim.id);
      // Suppression ends: the resume sweep runs while B still holds its slot, so it skips B.
      const passesBefore = f.passesDone();
      await db.transaction(tx => notifyQueuedRunDispatch(tx));
      await f.passCompleted(passesBefore);
      expect(await running(b.id)).toBe(1);
      expect(await status(bWaiting.id)).toBe("queued");
      executionsBefore = f.deps.executeRun.mock.calls.length;
    } finally {
      // The release commits, even if an assertion above failed.
      releaseHolder();
    }

    // Its own wake must bring the server-wide pass back for B's waiting work.
    await release;
    expect(await status(bClaim.id)).toBe("queued");
    await vi.waitFor(async () => expect(await status(bWaiting.id)).toBe("running"), { timeout: 10_000, interval: 100 });
    await f.passCompleted(0);
    await f.settle();
    // B got exactly its one slot back, for the run that was waiting; A stayed at its limit.
    expect(await running(b.id)).toBe(1);
    expect(await status(bClaim.id)).toBe("queued");
    expect(await running(a.id)).toBe(1);
    expect(await status(aWaiting.id)).toBe("queued");
    expect(f.deps.executeRun.mock.calls.slice(executionsBefore).map(([runId]) => runId)).toEqual([bWaiting.id]);
    expect(f.errors).toEqual([]);
  }, 120_000);

  it("a run that resumes its own session may take its company past the limit, and no new run of that company is admitted meanwhile", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "3");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", "1");
    const a = await company("Company A", "CA"), b = await company("Company B", "CB");
    const a1 = await agent(a.id, "A one"), a2 = await agent(a.id, "A two"), a3 = await agent(a.id, "A three");
    const b1 = await agent(b.id, "B one");
    const f = fixture();
    await f.startConsumer();
    // A run ends with its end's wake, as writeRunStatus and the native finalizer send it.
    const end = async (runId: string, to: "failed" | "succeeded") => {
      const before = f.passesDone();
      await db.transaction(async tx => {
        await notifyQueuedRunDispatch(tx, { companyId: a.id, runId });
        await tx.update(heartbeatRuns).set({ status: to, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      });
      await f.passCompleted(before);
    };

    // A's first run is admitted, then fails with a same-run resume pending, which frees its slot.
    const resumed = await f.queueRun(a1, "A resumes");
    expect(await status(resumed.id)).toBe("running");
    await end(resumed.id, "failed");
    // A new run of A is admitted into that slot: A is at its limit.
    const second = await f.queueRun(a2, "A second");
    expect(await status(second.id)).toBe("running");
    // Recovery returns the failed run to running, with the write native recovery makes and no admission check.
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, error: null, errorCode: null })
      .where(and(eq(heartbeatRuns.id, resumed.id), eq(heartbeatRuns.status, "failed")));
    expect(await running(a.id)).toBe(2);

    // At its limit plus one, A gets no new admission, from its own claim or from a server-wide pass.
    const waiting = await f.queueRun(a3, "A waiting");
    expect(await status(waiting.id)).toBe("queued");
    const before = f.passesDone();
    await db.transaction(tx => notifyQueuedRunDispatch(tx));
    await f.passCompleted(before);
    expect(await status(waiting.id)).toBe("queued");
    expect(await running(a.id)).toBe(2);
    // Another company is still admitted into the server's last slot.
    expect(await status((await f.queueRun(b1, "B runs")).id)).toBe("running");

    // The resumed run ends: A is back at its limit, and still gets no new admission.
    await end(resumed.id, "succeeded");
    expect(await running(a.id)).toBe(1);
    expect(await status(waiting.id)).toBe("queued");
    // Below its limit again, A's waiting run is admitted, and only that one.
    const executionsBefore = f.deps.executeRun.mock.calls.length;
    await end(second.id, "succeeded");
    await vi.waitFor(async () => expect(await status(waiting.id)).toBe("running"), { timeout: 10_000, interval: 100 });
    await f.settle();
    expect(await running(a.id)).toBe(1);
    expect(f.deps.executeRun.mock.calls.slice(executionsBefore).map(([runId]) => runId)).toEqual([waiting.id]);
    expect(f.errors).toEqual([]);
  }, 120_000);

  it("a company at its limit with a held owner Chat turn and an ordinary run does not keep waking the server-wide pass", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "4");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", "3");
    const test = await company("TEST load", "TL");
    const holder = await agent(test.id, "TEST ramp"), chatAgent = await agent(test.id, "TEST chat");
    for (let index = 0; index < 3; index++) {
      await db.insert(heartbeatRuns).values({ companyId: test.id, agentId: holder.id, status: "running",
        invocationSource: "automation", triggerDetail: "system", startedAt: new Date() });
    }
    const f = fixture();
    // The chat agent has an ordinary run, held by its company's limit, ...
    const ordinary = await f.queueRun(chatAgent, "Ordinary work");
    expect(await status(ordinary.id)).toBe("queued");
    // ... and a verified owner Chat turn that waits for its previous native session's cleanup.
    const [chat] = await db.insert(issues).values({ companyId: test.id, title: "Owner chat", status: "in_progress",
      assigneeAgentId: chatAgent.id, conversationAgentId: chatAgent.id, conversationUserId: userId,
      conversationState: "active", conversationSessionGeneration: 0 }).returning();
    const [message] = await db.insert(issueComments).values({ companyId: test.id, issueId: chat!.id, authorUserId: userId,
      authorType: "user", clientRequestId: randomUUID(), body: "Please look at this." }).returning();
    const context = { issueId: chat!.id, wakeReason: "issue_commented", source: "issue.comment", wakeCommentIds: [message!.id] };
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: test.id, agentId: chatAgent.id, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "queued", requestedByActorType: "user", requestedByActorId: userId,
      idempotencyKey: `conversation-comment:${message!.id}`,
      payload: { issueId: chat!.id, commentId: message!.id, _paperclipWakeContext: context } }).returning();
    const [chatRun] = await db.insert(heartbeatRuns).values({ companyId: test.id, agentId: chatAgent.id, status: "queued",
      wakeupRequestId: wake!.id, invocationSource: "on_demand", triggerDetail: "manual", contextSnapshot: context }).returning();
    await db.update(agentWakeupRequests).set({ runId: chatRun!.id }).where(eq(agentWakeupRequests.id, wake!.id));
    cleanupHeld.add(chat!.id);

    const broad = watchBroadWakes();
    await f.startConsumer();
    await sleep(2_000);
    const passesSettled = f.passes.length, broadSettled = broad();
    // Ten coalescing windows: a self-sustaining wake would run a pass in each.
    await sleep(10_000);
    expect(f.passes.length - passesSettled).toBeLessThanOrEqual(1);
    expect(broad() - broadSettled).toBe(0);
    expect(f.passes.length).toBeLessThanOrEqual(3);
    expect(await status(chatRun!.id)).toBe("queued");
    expect(await status(ordinary.id)).toBe("queued");
    expect(await running(test.id)).toBe(3);
    expect(f.deps.executeRun).not.toHaveBeenCalled();
    expect(f.errors).toEqual([]);

    // When the cleanup ends, the owner Chat turn still passes the company limit on the next server-wide pass.
    cleanupHeld.clear();
    await db.transaction(tx => notifyQueuedRunDispatch(tx));
    await vi.waitFor(async () => expect(await status(chatRun!.id)).toBe("running"), { timeout: 15_000, interval: 100 });
    expect(await status(ordinary.id)).toBe("queued");
    expect(await running(test.id)).toBe(4);
    expect(f.deps.executeRun.mock.calls.map(([runId]) => runId)).toEqual([chatRun!.id]);
  }, 120_000);
});
