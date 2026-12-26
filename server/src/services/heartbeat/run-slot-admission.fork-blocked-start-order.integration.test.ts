// Fork: a server with a run limit gives a free place to the agent whose oldest queued run has waited longest. A run whose task has open
// blockers comes last inside its agent's own line, so it gives its agent no place among the agents either, whatever made it. Real
// PostgreSQL, queue, claim and task dependencies; only the run's execution is a stub, so a claimed run keeps its place.
import type { Db } from "@paperclipai/db";
import { agents, authUsers, companies, companyMemberships, controllerInstances, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueRelations, issues } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { logger } from "../../middleware/logger.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { issueService } from "../issues.js";
import { registerRunStartHandover } from "../run-start-handover.js";
import { processRunDispatch } from "./process-run-dispatch.js";
import { createHeartbeatQueue } from "./queue.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping blocked start order database test: ${support.reason}`);

describe.skipIf(!support.supported).each([["one process", false], ["servers that share the work", true]])("the order of the agents under a run limit, %s", (_name, shared) => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined, db: Db, statements = 0;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-fork-blocked-start-order");
    db = createDb(database.connectionString, { maxConnections: 8 });
    db.$client.options.debug = () => { statements++; };
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    registerRunStartHandover(null);
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => { await db.execute(sql`truncate table companies restart identity cascade`); });
  afterEach(() => { registerRunStartHandover(null); vi.unstubAllEnvs(); vi.restoreAllMocks(); });

  /** A server with `places` free places. Each agent runs one run at a time. */
  async function server(places: number | null = 1) {
    if (places !== null) vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", String(places));
    if (shared) {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      // The process reads its own limit once.
      vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "5");
      registerRunStartHandover({ admitsDispatch: () => true, subscribe: () => () => {}, subscribeReadiness: () => () => {},
        readReadiness: () => ({ ready: true }), isYielding: () => false, refreshIfStale: () => null,
        isLeavingRunStarts: () => false, isActive: () => false } as never);
      const lease = new Date(Date.now() + 3_600_000);
      await db.insert(controllerInstances).values({ bootId: currentControllerBootId(), processSpace: "test", pid: process.pid, leaseExpiresAt: lease,
        dispatchingAt: new Date(), dispatchLeaseExpiresAt: lease }).onConflictDoUpdate({ target: controllerInstances.bootId,
        set: { leaseExpiresAt: lease, dispatchLeaseExpiresAt: lease, dispatchingAt: new Date(), stoppedAt: null, fencedAt: null, fencedByEpoch: null } });
    }
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: "TM", defaultResponsibleUserId: "anna" }).returning();
    const companyId = company!.id;
    await db.insert(authUsers).values({ id: "anna", name: "Anna", email: "anna@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "anna", status: "active", membershipRole: "operator" });
    const agent = async (name: string) => (await db.insert(agents).values({ companyId, name, role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).returning())[0]!;
    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.issuesSvc.listDependencyReadiness.mockImplementation(issueService(db).listDependencyReadiness);
    const queue = createHeartbeatQueue(db, { ...deps, localDispatch: shared ? processRunDispatch(db) : undefined });
    const task = async (assignee: { id: string }, values: Partial<typeof issues.$inferInsert> = {}) => (await db.insert(issues).values({ companyId,
      title: "Task", status: "todo", assigneeAgentId: assignee.id, ...values }).returning())[0]!;
    const blockedBy = async (blocked: { id: string }, status = "in_progress") => {
      const [blocker] = await db.insert(issues).values({ companyId, title: "First", status }).returning();
      await db.insert(issueRelations).values({ companyId, issueId: blocker!.id, relatedIssueId: blocked.id, type: "blocks" });
      return blocker!;
    };
    /** A run for `minutes` in the queue. `blocker`: the state of the task that has to be done first. */
    const waits = async (assignee: { id: string }, minutes: number, blocker?: string, context: Record<string, unknown> = {}, values: Partial<typeof issues.$inferInsert> = {}) => {
      const own = await task(assignee, values);
      const first = blocker ? await blockedBy(own, blocker) : null;
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: assignee.id, status: "queued", invocationSource: "automation",
        triggerDetail: "system", createdAt: new Date(Date.now() - minutes * 60_000),
        contextSnapshot: { issueId: own.id, taskId: own.id, wakeReason: "issue_assigned", ...context } }).returning();
      return { id: run!.id, task: own, first };
    };
    /** One pass over the queue. The runs it started, in order. */
    const pass = async () => {
      await queue.resumeQueuedRunsAfterDrain();
      while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]);
      return deps.executeRun.mock.calls.map(([id]) => id);
    };
    return { companyId, agent, task, waits, pass, deps };
  }

  it.each([["the system", {}], ["a person's message", { wakeReason: "issue_commented", wakeCommentId: randomUUID() }]] as const)(
    "does not hold a place for a run that %s made on a task that waits for another", async (_who, context) => {
    const s = await server(), a = await s.agent("A"), b = await s.agent("B");
    await s.waits(a, 50, "in_progress", context);
    await s.waits(a, 10);
    const oldest = await s.waits(b, 30);
    expect(await s.pass()).toEqual([oldest.id]);
  }, 60_000);

  it("asks the agents in the order of their oldest runs, and says so, when it cannot read what waits", async () => {
    const s = await server(), a = await s.agent("A"), b = await s.agent("B"), warned = vi.spyOn(logger, "warn");
    await s.waits(a, 50, "in_progress");
    const younger = await s.waits(a, 10);
    await s.waits(b, 30);
    const cause = Object.assign(new Error("canceling statement due to statement timeout"), { code: "57014" });
    s.deps.issuesSvc.listDependencyReadiness.mockRejectedValueOnce(new Error(`Failed query: select blockers for ${younger.task.id}`, { cause }));
    expect(await s.pass()).toEqual([younger.id]);
    expect(warned).toHaveBeenCalledWith({ errorCode: "57014" }, expect.stringContaining("which queued runs wait for other tasks"));
  }, 60_000);

  it("counts the run's whole time again once the other task is done", async () => {
    const s = await server(), a = await s.agent("A"), b = await s.agent("B");
    const run = await s.waits(a, 50, "in_progress");
    await s.waits(b, 30);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, run.first!.id));
    expect(await s.pass()).toEqual([run.id]);
  }, 60_000);

  it("asks an agent whose runs all wait by the age of its oldest run", async () => {
    const s = await server(2), a = await s.agent("A"), b = await s.agent("B");
    const run = await s.waits(a, 50, "in_progress"), other = await s.waits(b, 30);
    // The other task is done between the order and the claim.
    const read = s.deps.issuesSvc.listDependencyReadiness.getMockImplementation()!;
    s.deps.issuesSvc.listDependencyReadiness.mockImplementationOnce(async (...asked) => {
      const readiness = await read(...asked);
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, run.first!.id));
      return readiness;
    });
    expect(await s.pass()).toEqual([run.id, other.id]);
  }, 60_000);

  it("leaves the places kept for a person's chat as they are", async () => {
    const s = await server(), a = await s.agent("A"), b = await s.agent("B");
    await s.waits(a, 50, "in_progress");
    await s.waits(b, 30);
    const chat = await s.waits(a, 1, undefined, { wakeReason: "issue_commented", wakeCommentId: randomUUID(), conversationSessionGeneration: 0 },
      { status: "in_progress", conversationAgentId: a.id, conversationUserId: "anna", conversationState: "active" });
    expect((await s.pass())[0]).toBe(chat.id);
  }, 60_000);

  it.skipIf(shared)("reads nothing more without a run limit", async () => {
    const s = await server(null), a = await s.agent("A"), b = await s.agent("B");
    const [mine, other] = [await s.waits(a, 50), await s.waits(b, 30)];
    expect((await s.pass()).sort()).toEqual([mine.id, other.id].sort());
    // Each claim asks for its own task.
    expect(s.deps.issuesSvc.listDependencyReadiness.mock.calls.every(([, ids]) => ids.length === 1)).toBe(true);
  }, 60_000);

  it("lets a person's message on such a task begin by its age when its agent has nothing else", async () => {
    const s = await server(2), a = await s.agent("A"), b = await s.agent("B");
    const message = await s.waits(a, 50, "in_progress", { wakeReason: "issue_commented", wakeCommentId: randomUUID() }), other = await s.waits(b, 30);
    expect(await s.pass()).toEqual([message.id, other.id]);
  }, 60_000);

  it("doesn't let new runs of the others pass that message for ever on a server that stays full", async () => {
    const s = await server(), a = await s.agent("A"), b = await s.agent("B");
    await s.waits(a, 60, "in_progress");
    const message = await s.waits(a, 50, "in_progress", { wakeReason: "issue_commented", wakeCommentId: randomUUID() });
    const older = await s.waits(b, 90), newer: string[] = [];
    let begun: string[] = [];
    // Whenever the one place is free again, B already has a new run.
    for (let round = 0; round < 3; round++) {
      newer.push((await s.waits(b, 10 - round)).id);
      begun = await s.pass();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.status, "running"));
    }
    expect(begun).toEqual([older.id, message.id, newer[0]]);
  }, 60_000);

  it("asks the database as often for many waiting runs as for a few", async () => {
    const counted = async (each: number) => {
      const s = await server(), [a, b, c] = [await s.agent("A"), await s.agent("B"), await s.agent("C")];
      for (let n = 0; n < each; n++) for (const agent of [a, b, c]) await s.waits(agent, 60 + n, "in_progress");
      // Nothing may begin, and no agent is asked: what is counted is the order alone.
      s.deps.getAgent.mockResolvedValue(null as never);
      const before = statements;
      expect(await s.pass()).toEqual([]);
      const used = statements - before;
      await db.execute(sql`truncate table companies restart identity cascade`);
      return used;
    };
    const few = await counted(2);
    expect(few).toBeGreaterThan(0);
    expect(await counted(20)).toBe(few);
  }, 120_000);
});
