import { agents, agentWakeupRequests, companies, companyMemberships, controllerInstances, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issueRelations, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import { eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { issueService } from "../issues.js";
import { registerRunStartHandover } from "../run-start-handover.js";
import { processRunDispatch } from "./process-run-dispatch.js";
import { createHeartbeatQueue } from "./queue.js";

// Under a run limit (PAPERCLIP_SERVER_MAX_RUNNING_RUNS) the agents get the free places in the order of their oldest waiting run.
// A run whose task waits for another task goes last within its agent, so it must not hold the agent's place in front of others.
// Only with PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE=true. Without it the order is as it was before, which the last cases show.
// Real PostgreSQL, the real queue and claim; only run execution is a stub, so a claimed run stays running.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("the places of agents in the line of waiting runs", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-agent-places");
    db = createDb(database.connectionString, { maxConnections: 8 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { registerRunStartHandover(null); await db?.$client.end(); await database?.cleanup(); });
  beforeEach(async () => { await db.execute(sql`truncate table companies restart identity cascade`); });
  afterEach(() => { registerRunStartHandover(null); vi.unstubAllEnvs(); vi.restoreAllMocks(); });

  const minutesAgo = (minutes: number) => new Date(Date.now() - minutes * 60_000);

  /** A server with `limit` places, all taken but `free`. `shared`: several servers share the line, and this one has a dispatch of its own. */
  async function server({ limit = 2, free = 1, shared = false, inLine = "true" }: { limit?: number | null; free?: number; shared?: boolean; inLine?: string | null } = {}) {
    if (limit !== null) vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", String(limit));
    vi.stubEnv("PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE", inLine ?? undefined);
    const bootId = currentControllerBootId();
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared ? "true" : "");
    if (shared) {
      // Read once for each database, so every case has the same number, more than any of them starts.
      vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1000");
      registerRunStartHandover({ admitsDispatch: () => true, subscribe: () => () => {}, subscribeReadiness: () => () => {},
        readReadiness: () => ({ ready: true }), isYielding: () => false, refreshIfStale: () => null,
        isLeavingRunStarts: () => false, isActive: () => false } as never);
      const lease = new Date(Date.now() + 3_600_000);
      await db.insert(controllerInstances).values({ bootId, processSpace: "test", pid: process.pid, leaseExpiresAt: lease,
        dispatchingAt: new Date(), dispatchLeaseExpiresAt: lease }).onConflictDoNothing();
    }
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: "PL", defaultResponsibleUserId: "person" }).returning();
    const agent = async (name: string, heartbeat: Record<string, unknown> = {}) => (await db.insert(agents).values({ companyId: company!.id,
      name, role: "engineer", status: "idle", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat } }).returning())[0]!;
    const task = async (agentId: string, values: Partial<typeof issues.$inferInsert> = {}) =>
      (await db.insert(issues).values({ companyId: company!.id, title: "Task", status: "todo", assigneeAgentId: agentId, ...values }).returning())[0]!;
    const run = async (agentId: string, values: Partial<typeof heartbeatRuns.$inferInsert> = {}, issue?: typeof issues.$inferSelect) => {
      const on = issue ?? await task(agentId);
      return (await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId, status: "queued", invocationSource: "automation",
        triggerDetail: "system", issueId: on.id, contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: "issue_assigned" }, ...values }).returning())[0]!;
    };
    const busy = await agent("Busy");
    // The person is an active member and has an agent of their own. It has no work here.
    const persons = async (userId: string, { status = "active", own = true } = {}) => {
      await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: userId, status, membershipRole: "owner" });
      await db.insert(userCompanyPreferences).values({ companyId: company!.id, userId, primaryAgentId: own ? (await agent(`Own agent of ${userId}`)).id : null });
    };
    await persons("person");
    const running: Array<{ id: string }> = [];
    for (let n = 0; n < (limit ?? 0) - free; n++) running.push(await run(busy.id, { status: "running", startedAt: new Date(), runtimeMode: "legacy", controllerBootId: bootId }));
    /** A run whose task waits for an open one. `comment`: a person's message woke it, so it can start all the same. */
    const waiting = async (agentId: string, createdAt: Date, { comment = false } = {}) => {
      const blocker = await task(busy.id, { status: "in_progress" }), on = await task(agentId);
      await db.insert(issueRelations).values({ companyId: company!.id, issueId: blocker.id, relatedIssueId: on.id, type: "blocks" });
      if (!comment) return { run: await run(agentId, { createdAt }, on), blocker };
      const [said] = await db.insert(issueComments).values({ companyId: company!.id, issueId: on.id, authorUserId: "person", authorType: "user", body: "Go on, please." }).returning();
      return { run: await run(agentId, { createdAt, contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: "issue_commented", commentId: said!.id, wakeCommentId: said!.id } }, on), blocker };
    };
    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    // The real answer to "does this task wait for another one?", as the server has it.
    const taskService = issueService(db);
    deps.issuesSvc.listDependencyReadiness.mockImplementation((companyId, issueIds) => taskService.listDependencyReadiness(companyId, issueIds));
    const queue = createHeartbeatQueue(db, { ...deps, localDispatch: shared ? processRunDispatch(db) : undefined });
    const settle = async () => { while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]); };
    const drain = async () => { await queue.resumeQueuedRunsAfterDrain(); await settle(); };
    const end = (id: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
    const statuses = async (...runs: Array<{ id: string }>) => {
      const rows = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns).where(inArray(heartbeatRuns.id, runs.map(row => row.id)));
      return runs.map(row => rows.find(saved => saved.id === row.id)!.status);
    };
    /** How often a pass asked whether this agent can start something. Each question reads the agent's whole queue. */
    const asked = (id: string) => deps.getAgent.mock.calls.filter(([agentId]) => agentId === id).length;
    return { asked, persons, company: company!, agent, task, run, waiting, running, end, drain, settle, queue, statuses };
  }

  describe.each([["one server", false], ["several servers share the line", true]])("%s", (_name, shared) => {
    it.each([["of nobody", false], ["that a comment woke", true]])("a run %s whose task waits does not bring its agent's newer runs ahead of another agent's older one", async (_what, comment) => {
      const f = await server({ shared }), ahead = await f.agent("Ahead"), idle = await f.agent("Idle");
      const old = await f.waiting(ahead.id, minutesAgo(50), { comment });
      const newer = [await f.run(ahead.id, { createdAt: minutesAgo(10) }), await f.run(ahead.id, { createdAt: minutesAgo(9) })];
      const waits = await f.run(idle.id, { createdAt: minutesAgo(30) });
      await f.drain();
      expect(await f.statuses(old.run, ...newer, waits)).toEqual(["queued", "queued", "queued", "running"]);
      // The next place: now the other agent has nothing else, and the order is by age as before.
      await f.end(waits.id);
      await f.drain();
      expect((await f.statuses(...newer)).filter(status => status === "running")).toHaveLength(1);
    }, 60_000);

    it("counts for the place again when the other task is done", async () => {
      const f = await server({ shared }), ahead = await f.agent("Ahead"), idle = await f.agent("Idle");
      const old = await f.waiting(ahead.id, minutesAgo(50));
      const newer = await f.run(ahead.id, { createdAt: minutesAgo(10) }), waits = await f.run(idle.id, { createdAt: minutesAgo(30) });
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, old.blocker.id));
      await f.drain();
      expect(await f.statuses(old.run, newer, waits)).toEqual(["running", "queued", "queued"]);
    }, 60_000);

    it("an agent with nothing but such a run keeps its place by that run's age, and the run starts if a comment woke it", async () => {
      const f = await server({ shared }), only = await f.agent("Only"), other = await f.agent("Other");
      const old = await f.waiting(only.id, minutesAgo(50), { comment: true });
      const younger = await f.run(other.id, { createdAt: minutesAgo(30) }), youngest = await f.run(other.id, { createdAt: minutesAgo(20) });
      await f.drain();
      expect(await f.statuses(old.run, younger, youngest)).toEqual(["running", "queued", "queued"]);
    }, 60_000);

    it("an agent whose only run can't start takes no place from anybody", async () => {
      const f = await server({ shared }), only = await f.agent("Only"), other = await f.agent("Other");
      const old = await f.waiting(only.id, minutesAgo(50)), younger = await f.run(other.id, { createdAt: minutesAgo(30) });
      await f.drain();
      const [first, second] = await f.statuses(old.run, younger);
      expect(first).not.toBe("running");
      expect(second).toBe("running");
    }, 60_000);

    it("a person's own chat goes first, as before, and brings none of its agent's other runs along", async () => {
      const f = await server({ shared, free: 2, limit: 3 }), own = await f.agent("Own"), idle = await f.agent("Idle");
      const chat = await f.task(own.id, { status: "in_progress", conversationAgentId: own.id, conversationUserId: "person", conversationState: "active" });
      const old = await f.waiting(own.id, minutesAgo(50), { comment: true }), newer = await f.run(own.id, { createdAt: minutesAgo(10) });
      const waits = await f.run(idle.id, { createdAt: minutesAgo(30) });
      const message = await f.run(own.id, { createdAt: minutesAgo(1), contextSnapshot: { issueId: chat.id, taskId: chat.id, wakeReason: "issue_commented" } }, chat);
      await f.drain();
      expect(await f.statuses(message, waits, newer, old.run)).toEqual(["running", "running", "queued", "queued"]);
    }, 60_000);

    // An ended run asks for its own agent's next run, and so does a new run for its agent. With several servers a hint that names the agent does the same.
    const roads: Array<[string, (f: Awaited<ReturnType<typeof server>>, agentId: string) => Promise<unknown>]> = [
      ["an ended or a new run", (f, agentId) => f.queue.startNextQueuedRunForAgent(agentId)],
      ["a hint that names the agent", (f, agentId) => f.queue.resumeQueuedRunsAfterDrain({ companyId: f.company.id, agentId })]];

    it.each(roads)("%s asks for its agent past the line: the free place stays for the run that waits longer", async (_road, ask) => {
      const f = await server({ shared }), asks = await f.agent("Asks"), idle = await f.agent("Idle");
      const old = await f.waiting(asks.id, minutesAgo(50), { comment: true });
      const newer = await f.run(asks.id, { createdAt: minutesAgo(10) }), waits = await f.run(idle.id, { createdAt: minutesAgo(30) });
      await ask(f, asks.id); await f.settle();
      expect(await f.statuses(old.run, newer, waits)).toEqual(["queued", "queued", "queued"].map((status, at) => shared || at < 2 || _road.startsWith("an") ? status : "running"));
      await f.drain();
      expect(await f.statuses(old.run, newer, waits)).toEqual(["queued", "queued", "running"]);
    }, 60_000);

    it.each(roads)("%s starts the agent's run at once when nobody waits longer", async (_road, ask) => {
      const f = await server({ shared }), asks = await f.agent("Asks"), idle = await f.agent("Idle");
      const first = await f.run(asks.id, { createdAt: minutesAgo(30) }), later = await f.run(idle.id, { createdAt: minutesAgo(10) });
      await ask(f, asks.id); await f.settle();
      expect(await f.statuses(first, later)).toEqual(["running", "queued"]);
    }, 60_000);

    it.each(roads)("%s starts a person's own chat at once, whoever waits longer", async (_road, ask) => {
      const f = await server({ shared }), own = await f.agent("Own"), idle = await f.agent("Idle"), waits = await f.run(idle.id, { createdAt: minutesAgo(30) });
      const chat = await f.task(own.id, { status: "in_progress", conversationAgentId: own.id, conversationUserId: "person", conversationState: "active" });
      const message = await f.run(own.id, { createdAt: minutesAgo(1), contextSnapshot: { issueId: chat.id, taskId: chat.id, wakeReason: "issue_commented" } }, chat);
      const other = await f.run(own.id, { createdAt: minutesAgo(2) });
      await ask(f, own.id); await f.settle();
      expect((await f.statuses(message, other))).toEqual(["running", "queued"]);
      expect(await f.statuses(waits)).toEqual([shared || _road.startsWith("an") ? "queued" : expect.any(String)]);
    }, 60_000);
  });

  it.each([["missing", false, undefined], ["missing", true, undefined], ["empty", false, ""], ["1", false, "1"], ["TRUE", true, "TRUE"], ["false", true, "false"]] as const)("with the setting %s an agent whose oldest run waits for a task gives the place to the others, as without it (several servers: %s)", async (_name, shared, inLine) => {
    const f = await server({ shared, inLine: inLine ?? null }), ahead = await f.agent("Ahead"), idle = await f.agent("Idle");
    const old = await f.waiting(ahead.id, minutesAgo(50), { comment: true });
    const newer = await f.run(ahead.id, { createdAt: minutesAgo(10) }), waits = await f.run(idle.id, { createdAt: minutesAgo(30) });
    await f.drain();
    expect(await f.statuses(old.run, newer, waits)).toEqual(["queued", "queued", "running"]);
  }, 60_000);

  it.each([["missing", false, undefined], ["missing", true, undefined], ["empty", false, ""], ["1", false, "1"], ["TRUE", true, "TRUE"], ["false", true, "false"]] as const)("with the setting %s a new run starts past the line, as before (several servers: %s)", async (_name, shared, inLine) => {
    const f = await server({ shared, inLine: inLine ?? null }), asks = await f.agent("Asks"), idle = await f.agent("Idle");
    const waits = await f.run(idle.id, { createdAt: minutesAgo(30) }), newest = await f.run(asks.id, { createdAt: minutesAgo(1) });
    await f.queue.startNextQueuedRunForAgent(asks.id); await f.settle();
    expect(await f.statuses(newest, waits)).toEqual(["running", "queued"]);
  }, 60_000);

  it.each([["one server", false], ["several servers share the line", true]])("the runs of critical tasks go before the line, the oldest first and each alone, and leave it every second place: %s", async (_name, shared) => {
    const f = await server({ shared, limit: 4, free: 3 }), idle = await f.agent("Idle"), one = await f.agent("One"), two = await f.agent("Two");
    const critical = async (agentId: string, minutes: number) => f.run(agentId, { createdAt: minutesAgo(minutes) }, await f.task(agentId, { priority: "critical" }));
    const waits = await f.run(idle.id, { createdAt: minutesAgo(50) }), beside = await f.run(one.id, { createdAt: minutesAgo(45) });
    const third = await critical(one.id, 5), first = await critical(two.id, 20), second = await critical(one.id, 10);
    const blocked = await f.waiting(two.id, minutesAgo(60)); await db.update(issues).set({ priority: "critical" }).where(eq(issues.id, blocked.run.issueId!));
    await f.drain();
    expect(await f.statuses(first, second, third, waits, beside, blocked.run)).toEqual(["running", "running", "queued", "running", "queued", "queued"]);
  }, 60_000);

  // There is no end to what may go before the line: here one more such run at every free place.
  it.each([["critical runs of any agent", false, false], ["critical runs of any agent, several servers", true, false], ["critical runs of the agent in front itself", false, false],
    ["a person who writes all the time", false, true]] as const)("the line moves on beside %s", async (what, shared, person) => {
    const f = await server({ shared }), crew = await Promise.all(Array.from({ length: 40 }, (_, n) => f.agent(`Agent ${n}`)));
    // Five runs each, in turns: the first forty places of the line are the forty agents.
    const line: Array<Awaited<ReturnType<typeof f.run>>> = [];
    for (let n = 0; n < 200; n++) line.push(await f.run(crew[n % 40]!.id, { createdAt: minutesAgo(1_000 - n) }));
    let last: string | undefined;
    const started: string[] = [], ofLine = new Set(line.map(run => run.id));
    for (let place = 0; place < 80; place++) {
      const agent = crew[what.includes("in front") ? Math.floor(place / 2) : (place * 7) % 40]!, on = await f.task(agent.id, person ? {} : { priority: "critical" });
      const [wake] = person ? await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId: agent.id, source: "on_demand", status: "queued", requestedByActorType: "user", requestedByActorId: "person" }).returning() : [];
      await f.run(agent.id, { contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: person ? "issue_commented" : "issue_assigned" }, wakeupRequestId: wake?.id }, on);
      // The agent whose run has just ended asks for its next one, past the line; then the line is asked.
      if (last) await f.queue.startNextQueuedRunForAgent(last);
      await f.drain();
      const now = await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(sql`${heartbeatRuns.status} = 'running' and ${heartbeatRuns.id} <> ${f.running[0]!.id}`);
      expect(now, `one run at place ${place}`).toHaveLength(1);
      started.push(now[0]!.id); last = now[0]!.agentId;
      await f.end(now[0]!.id);
    }
    expect(started.filter(id => ofLine.has(id))).toEqual(line.slice(0, 40).map(run => run.id));
  }, 180_000);

  it("what a person asked for in a task goes before critical runs, and the line keeps its place between them", async () => {
    const f = await server({ limit: 6, free: 4 }), one = await f.agent("One"), two = await f.agent("Two"), idle = await f.agent("Idle");
    const critical = async (minutes: number) => f.run(one.id, { createdAt: minutesAgo(minutes) }, await f.task(one.id, { priority: "critical" }));
    const asked = async (minutes: number) => {
      const on = await f.task(two.id), [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId: two.id, source: "on_demand", status: "queued", requestedByActorType: "user", requestedByActorId: "person" }).returning();
      return f.run(two.id, { createdAt: minutesAgo(minutes), wakeupRequestId: wake!.id, contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: "issue_commented" } }, on);
    };
    const urgent = [await critical(40), await critical(30)], person = [await asked(2), await asked(1)];
    const waits = [await f.run(idle.id, { createdAt: minutesAgo(50) }), await f.run(idle.id, { createdAt: minutesAgo(45) }), await f.run(idle.id, { createdAt: minutesAgo(44) })];
    await f.drain();
    // The second place of the line is the critical agent's own: it has nothing at work, and the other one has.
    expect(await f.statuses(...person, ...urgent, ...waits)).toEqual(["running", "running", "running", "queued", "running", "queued", "queued"]);
  }, 60_000);

  // Such a run goes before the line only when it can start. Until then it is the last one in the line, and not forgotten.
  it.each([["critical", { priority: "critical" }, {}], ["broken-off", { priority: "medium" }, { continuationAttempt: 1 }]] as const)("a %s run whose task waits for another one starts once when that one is done, also if its agent is woken as well", async (_what, task, run) => {
    const f = await server(), one = await f.agent("One"), idle = await f.agent("Idle"), { run: blocked, blocker } = await f.waiting(one.id, minutesAgo(60));
    await db.update(issues).set(task).where(eq(issues.id, blocked.issueId!)); if ("continuationAttempt" in run) await db.update(heartbeatRuns).set(run).where(eq(heartbeatRuns.id, blocked.id));
    const waits = await f.run(idle.id, { createdAt: minutesAgo(50) });
    await f.drain();
    expect(await f.statuses(blocked, waits), "the place is the line's").toEqual(["queued", "running"]);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker.id));
    await f.end(waits.id);
    // The server wakes the task's agent when the awaited task is done, as it does for every task.
    const wake = f.queue.enqueueWakeup(one.id, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved", requestedByActorType: "system",
      payload: { issueId: blocked.issueId, mutation: "blocker_done" }, contextSnapshot: { issueId: blocked.issueId, taskId: blocked.issueId, wakeReason: "issue_blockers_resolved" } });
    await Promise.all([wake, f.drain(), f.drain()]); await f.settle(); await f.drain();
    expect(await f.statuses(blocked)).toEqual(["running"]);
    expect(await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, blocked.issueId!))).toEqual([{ status: "running" }]);
  }, 60_000);

  it.each([["critical", { priority: "critical" }, {}], ["broken-off", { priority: "medium" }, { continuationAttempt: 1 }]] as const)("a %s run whose task waits for a cancelled one doesn't stand in the line for good", async (_what, task, run) => {
    const f = await server(), one = await f.agent("One"), idle = await f.agent("Idle"), { run: blocked, blocker } = await f.waiting(one.id, minutesAgo(60));
    await db.update(issues).set(task).where(eq(issues.id, blocked.issueId!)); if ("continuationAttempt" in run) await db.update(heartbeatRuns).set(run).where(eq(heartbeatRuns.id, blocked.id));
    await db.update(issues).set({ status: "cancelled", cancelledAt: new Date() }).where(eq(issues.id, blocker.id));
    const waits = await f.run(idle.id, { createdAt: minutesAgo(50) });
    await f.drain();
    expect(await f.statuses(blocked, waits), "it takes no place from anybody").toEqual(["queued", "running"]);
    await f.end(waits.id);
    await f.drain();
    expect(await f.statuses(blocked)).toEqual(["cancelled"]);
  }, 60_000);

  it.each([["has no free place", { maxConcurrentRuns: 1 }, {}], ["is paused", {}, { status: "paused", pauseReason: "manual", pausedAt: new Date() }]] as const)("asks an agent that %s once, however many critical runs of it wait", async (_why, heartbeat, state) => {
    const f = await server({ limit: 3, free: 1 }), full = await f.agent("Full", heartbeat), idle = await f.agent("Idle");
    await f.run(full.id, { status: "running", startedAt: new Date(), runtimeMode: "legacy", controllerBootId: currentControllerBootId() });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.running[0]!.id));
    if ("status" in state) await db.update(agents).set(state).where(eq(agents.id, full.id));
    const critical = [];
    for (let n = 0; n < 12; n++) critical.push(await f.run(full.id, { createdAt: minutesAgo(50 - n) }, await f.task(full.id, { priority: "critical" })));
    const waits = await f.run(idle.id, { createdAt: minutesAgo(5) });
    await f.drain();
    expect(f.asked(full.id)).toBeLessThanOrEqual(2);
    expect(await f.statuses(waits)).toEqual(["running"]);
    if (!("status" in state)) expect((await f.statuses(...critical)).filter(status => status !== "queued")).toEqual([]);
  }, 60_000);

  it("takes every place when nobody waits in the line", async () => {
    const f = await server({ limit: 5, free: 4 }), one = await f.agent("One"), two = await f.agent("Two");
    const critical = async (agentId: string, minutes: number) => f.run(agentId, { createdAt: minutesAgo(minutes) }, await f.task(agentId, { priority: "critical" }));
    const runs = [await critical(one.id, 4), await critical(two.id, 3), await critical(one.id, 2), await critical(two.id, 1)];
    await f.drain();
    expect(await f.statuses(...runs)).toEqual(["running", "running", "running", "running"]);
  }, 60_000);

  it("fills the server when several places get free at once and only a few runs go before the line", async () => {
    const f = await server({ limit: 7, free: 6 }), ahead = await f.agent("Ahead"), idle = await f.agent("Idle");
    const critical = await f.run(idle.id, {}, await f.task(idle.id, { priority: "critical" })), waits = await f.run(idle.id, { createdAt: minutesAgo(5) });
    const runs = []; for (let n = 0; n < 4; n++) runs.push(await f.run(ahead.id, { createdAt: minutesAgo(50 - n) }));
    await f.drain();
    expect(await f.statuses(critical, waits, ...runs)).toEqual(Array(6).fill("running"));
  }, 60_000);

  it.each([["a comment in the task", "issue_commented", "user", true, null], ["a Retry", "task_retry", "user", true, null],
    ["a Retry that an agent pressed for a person", "task_retry", "user", false, { taskRetryPressedBy: { kind: "agent" } }],
    ["a message from outside", "External chat message received", "user", false, null],
    ["an agent's comment", "issue_commented", "agent", false, null]] as const)("%s: does its run go before the line?", async (_what, wakeReason, requestedByActorType, before, payload) => {
    const f = await server(), idle = await f.agent("Idle"), one = await f.agent("One"), waits = await f.run(idle.id, { createdAt: minutesAgo(50) });
    const beside = await f.run(one.id, { createdAt: minutesAgo(45) }), on = await f.task(one.id);
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId: one.id, source: "on_demand", status: "queued", requestedByActorType, requestedByActorId: "person", payload }).returning();
    const asked = await f.run(one.id, { createdAt: minutesAgo(1), wakeupRequestId: wake!.id, contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason } }, on);
    await f.drain();
    expect(await f.statuses(asked, waits, beside)).toEqual(before ? ["running", "queued", "queued"] : ["queued", "running", "queued"]);
  }, 60_000);

  it.each([["a comment", true], ["a Retry", false]])("%s in a task that waits for another one: its run goes before the line only if it can start", async (_what, comment) => {
    const f = await server(), idle = await f.agent("Idle"), one = await f.agent("One"), waits = await f.run(idle.id, { createdAt: minutesAgo(50) });
    const { run: asked } = await f.waiting(one.id, minutesAgo(1), { comment });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId: one.id, source: "on_demand", status: "queued", requestedByActorType: "user", requestedByActorId: "person" }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id, ...(comment ? {} : { contextSnapshot: { ...asked.contextSnapshot, wakeReason: "task_retry" } }) }).where(eq(heartbeatRuns.id, asked.id));
    await f.drain();
    expect(await f.statuses(asked, waits)).toEqual(comment ? ["running", "queued"] : ["queued", "running"]);
  }, 60_000);

  it("a Retry that an agent pressed for a person, and that joined a waiting run, brings it no place before the line", async () => {
    const f = await server(), idle = await f.agent("Idle"), one = await f.agent("One"), waits = await f.run(idle.id, { createdAt: minutesAgo(50) }), on = await f.task(one.id);
    const asked = await f.run(one.id, { createdAt: minutesAgo(20), contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: "issue_commented" } }, on);
    await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId: one.id, source: "on_demand", reason: "task_retry", status: "coalesced", requestedByActorType: "user", requestedByActorId: "person", runId: asked.id,
      payload: { issueId: on.id, taskRetry: { pressedBy: { kind: "agent" } } } });
    await f.drain();
    expect(await f.statuses(asked, waits)).toEqual(["queued", "running"]);
  }, 60_000);

  it("a person's comment that joined a waiting run counts for it as well", async () => {
    const f = await server(), idle = await f.agent("Idle"), one = await f.agent("One"), waits = await f.run(idle.id, { createdAt: minutesAgo(50) }), on = await f.task(one.id);
    const asked = await f.run(one.id, { createdAt: minutesAgo(20), contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: "issue_commented" } }, on);
    await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId: one.id, source: "automation", status: "coalesced", requestedByActorType: "user", requestedByActorId: "person", runId: asked.id });
    await f.drain();
    expect(await f.statuses(asked, waits)).toEqual(["running", "queued"]);
  }, 60_000);

  it.each([["a retry", async (id: string) => ({ retryOfRunId: id })], ["a continuation", async () => ({ continuationAttempt: 1 })]])("%s goes before the line as well: it carries a broken-off run on", async (_what, values) => {
    const f = await server(), idle = await f.agent("Idle"), one = await f.agent("One"), waits = await f.run(idle.id, { createdAt: minutesAgo(50) });
    const broken = await f.run(one.id, { status: "failed", createdAt: minutesAgo(9), startedAt: minutesAgo(8), finishedAt: minutesAgo(2) }), beside = await f.run(one.id, { createdAt: minutesAgo(45) });
    const on = await f.run(one.id, { createdAt: minutesAgo(1), ...await values(broken.id) });
    await f.drain();
    expect(await f.statuses(on, waits, beside)).toEqual(["running", "queued", "queued"]);
  }, 60_000);

  it.each([["one server", false], ["several servers share the line", true]])("a run whose claim fails holds nobody up and keeps its turn: %s", async (_name, shared) => {
    const f = await server({ shared, limit: 5, free: 4 }), one = await f.agent("One"), two = await f.agent("Two"), three = await f.agent("Three");
    const bad = await f.run(one.id, { createdAt: minutesAgo(90) }), beside = await f.run(one.id, { createdAt: minutesAgo(80) }), others = [await f.run(two.id, { createdAt: minutesAgo(70) }), await f.run(three.id, { createdAt: minutesAgo(60) })];
    const urgent = await f.run(two.id, { createdAt: minutesAgo(95) }, await f.task(two.id, { priority: "critical" }));
    // The database refuses to write these two down as started.
    await db.execute(sql.raw(`create function refused_start() returns trigger language plpgsql as $$ begin
      if new.status = 'running' and new.id in ('${bad.id}', '${urgent.id}') then raise exception 'a made-up fault'; end if; return new; end $$`));
    await db.execute(sql`create trigger refused_start before update on heartbeat_runs for each row execute function refused_start()`);
    try { await f.drain(); } finally { await db.execute(sql`drop trigger refused_start on heartbeat_runs`); await db.execute(sql`drop function refused_start`); }
    expect(await f.statuses(bad, urgent, beside, ...others)).toEqual(["queued", "queued", "running", "running", "running"]);
    await f.drain();
    expect((await f.statuses(bad, urgent)).toSorted()).toEqual(["queued", "running"]);
    await f.end(beside.id); await f.drain();
    expect(await f.statuses(bad, urgent)).toEqual(["running", "running"]);
  }, 60_000);

  // The provider had no computer: the server tries again as a new run (retries.ts). That one carries the age of its chain's first run, and who asked for that.
  const nextTry = async (f: Awaited<ReturnType<typeof server>>, agentId: string, { age = 7, since, comment = false, handed = true }: { age?: number; since?: number; comment?: boolean; handed?: boolean } = {}) => {
    const [wake] = comment ? await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId, source: "on_demand", status: "failed", requestedByActorType: "user", requestedByActorId: "person" }).returning() : [];
    const on = await f.task(agentId), fell = await f.run(agentId, { status: "failed", errorCode: "environment_provider_unavailable", createdAt: minutesAgo(since ?? age), finishedAt: minutesAgo(age), wakeupRequestId: wake?.id }, on);
    return f.run(agentId, { createdAt: minutesAgo(age), retryOfRunId: fell.id, contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: "transient_failure_retry",
      ...(since === undefined ? {} : { placeInLine: { since: minutesAgo(since).toISOString(), after: handed ? fell.id : wake?.id ?? on.id, first: fell.id, wake: wake?.id ?? null, reason: comment ? "issue_commented" : "issue_assigned" } }) } }, on);
  };

  it("before the line go a person's runs, then the critical ones, then the next tries, each the oldest first", async () => {
    const f = await server(), crew = await Promise.all(Array.from({ length: 8 }, (_, n) => f.agent(`Agent ${n}`)));
    const tries = [await nextTry(f, crew[0]!.id, { age: 90 }), await nextTry(f, crew[1]!.id, { age: 80 }), await nextTry(f, crew[2]!.id, { age: 7, since: 280 }), await nextTry(f, crew[3]!.id, { age: 6, since: 300, handed: false })];
    const critical = [await f.run(crew[4]!.id, { createdAt: minutesAgo(5) }, await f.task(crew[4]!.id, { priority: "critical" })), await f.run(crew[5]!.id, { createdAt: minutesAgo(4) }, await f.task(crew[5]!.id, { priority: "critical" }))];
    const persons = [await nextTry(f, crew[6]!.id, { age: 3, since: 30, comment: true }), await nextTry(f, crew[7]!.id, { age: 2, since: 2, comment: true })];
    const order: string[] = [], names = new Map([...tries.map((run, n) => [run.id, `try ${n}`] as const), ...critical.map((run, n) => [run.id, `critical ${n}`] as const), ...persons.map((run, n) => [run.id, `person ${n}`] as const)]);
    for (let place = 0; place < 8; place++) { await f.drain(); const [now] = await atWork(); order.push(names.get(now!.id)!); await f.end(now!.id); }
    // Every other place is the ordinary one. Here every agent has nothing else to start, so that one goes by age alone.
    expect(order).toEqual(["person 0", "try 2", "person 1", "try 0", "critical 0", "try 1", "critical 1", "try 3"]);
  }, 120_000);

  it("an agent with nothing but a critical run and nothing at work has its place in the line as well", async () => {
    const f = await server({ limit: 5, free: 4 }), busy = await f.agent("Older line"), one = await f.agent("One"), two = await f.agent("Two");
    const line = [await f.run(busy.id, { createdAt: minutesAgo(90) }), await f.run(busy.id, { createdAt: minutesAgo(80) }), await f.run(busy.id, { createdAt: minutesAgo(70) })];
    const critical = [await f.run(one.id, { createdAt: minutesAgo(9) }, await f.task(one.id, { priority: "critical" })), await f.run(one.id, { createdAt: minutesAgo(8) }, await f.task(one.id, { priority: "critical" })),
      await f.run(two.id, { createdAt: minutesAgo(7) }, await f.task(two.id, { priority: "critical" }))];
    await f.drain();
    expect(await f.statuses(...critical, ...line)).toEqual(["running", "running", "running", "running", "queued", "queued"]);
  }, 60_000);

  it.each([["one server", false], ["several servers share the line", true]])("every critical run that can start begins within a hundred places, behind 55 older next tries: %s", async (_name, shared) => {
    const f = await server({ shared, limit: 3, free: 1 }), crew = await longQueues(f), critical: string[] = [], at: number[] = [];
    for (let n = 0; n < 55; n++) await nextTry(f, crew[(n * 7) % 50]!.id, { age: 400 - n });
    for (let n = 0; n < 20; n++) critical.push((await f.run(crew[(n * 3) % 50]!.id, { createdAt: minutesAgo(30 - n) }, await f.task(crew[(n * 3) % 50]!.id, { priority: "critical" }))).id);
    for (let place = 1; place <= 100 && at.length < 20; place++) { await f.drain(); const [now] = await atWork(); if (critical.includes(now!.id)) at.push(place); await f.end(now!.id); }
    process.stdout.write(`CRITICAL ${shared} began at the places ${JSON.stringify(at)}
`);
    expect(at).toHaveLength(20);
  }, 240_000);

  it("with places free for everybody a new run starts at once, also while an older one waits for its task", async () => {
    const f = await server({ limit: 10, free: 5 }), asks = await f.agent("Asks"), others = await f.agent("Others");
    const first = await f.run(others.id, { createdAt: minutesAgo(5) }); await f.drain();
    const newest = await f.run(asks.id); await f.queue.startNextQueuedRunForAgent(asks.id); await f.settle();
    expect(await f.statuses(first, newest)).toEqual(["running", "running"]);
  }, 60_000);

  it.each([["on", "true", ["queued", "queued"]], ["off", null, ["running", "queued"]]] as const)("a new run leaves the place to one that waits longer also when only each process has a limit, setting %s", async (_name, inLine, after) => {
    const f = await server({ limit: null, shared: true, inLine }), asks = await f.agent("Asks"), idle = await f.agent("Idle");
    const waits = await f.run(idle.id, { createdAt: minutesAgo(30) }), newest = await f.run(asks.id, { createdAt: minutesAgo(1) });
    await f.queue.startNextQueuedRunForAgent(asks.id); await f.settle();
    expect(await f.statuses(newest, waits)).toEqual(after);
    await f.drain();
    expect(await f.statuses(newest, waits)).toEqual(["running", "running"]);
  }, 60_000);

  // One agent with a long queue, one with a shorter one, and 48 others with a few runs each: 620 wait, and the two have the oldest.
  const longQueues = async (f: Awaited<ReturnType<typeof server>>) => {
    const crew = await Promise.all(Array.from({ length: 50 }, (_, n) => f.agent(`Agent ${String(n).padStart(2, "0")}`))), rows: Array<typeof heartbeatRuns.$inferInsert> = [];
    const has = crew.map((_, n) => n === 0 ? 100 : n === 1 ? 40 : 10);
    let minutes = 3_000;
    const add = async (n: number) => { const on = await f.task(crew[n]!.id); rows.push({ companyId: f.company.id, agentId: crew[n]!.id, status: "queued", invocationSource: "automation", triggerDetail: "system",
      issueId: on.id, createdAt: minutesAgo(minutes--), contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: "issue_assigned" } }); };
    for (const n of [0, 1]) for (let i = 0; i < has[n]!; i++) await add(n);
    for (let i = 0; i < 10; i++) for (let n = 2; n < 50; n++) await add(n);
    await db.insert(heartbeatRuns).values(rows);
    expect(rows).toHaveLength(620);
    return crew;
  };
  const atWork = async () => (await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId }).from(heartbeatRuns).innerJoin(agents, eq(agents.id, heartbeatRuns.agentId))
    .where(sql`${heartbeatRuns.status} = 'running' and ${agents.name} <> 'Busy'`));

  it.each([["one server", false], ["several servers share the line", true]])("an agent with a long queue takes no second place while an agent with nothing running waits: %s", async (_name, shared) => {
    const f = await server({ shared, limit: 60, free: 10 }), crew = await longQueues(f), busy = f.running.slice();
    // Ten places are free at once. Then they get free one after the other, and the agent of the ended run asks first.
    await f.drain();
    const count = (rows: Array<{ agentId: string }>) => { const own = new Map<string, number>(); for (const row of rows) own.set(row.agentId, (own.get(row.agentId) ?? 0) + 1); return own; };
    let now = await atWork();
    const seen = [`at once: ${JSON.stringify([...count(now).values()])}`], turns = new Set(now.map(row => row.agentId));
    expect(now, "all free places are taken").toHaveLength(10);
    expect.soft(Math.max(...count(now).values()), seen.join()).toBe(1);
    for (let place = 0; place < 100; place++) {
      const ended = place % 3 === 0 && busy.length ? busy.shift()! : now[place % now.length]!;
      await f.end(ended.id);
      if ("agentId" in ended) await f.queue.startNextQueuedRunForAgent(ended.agentId as string);
      await f.drain();
      const before = new Set(now.map(row => row.id)); now = await atWork();
      const own = count(now); for (const row of now) turns.add(row.agentId);
      const idle = crew.filter(agent => !own.has(agent.id)).length;
      for (const row of now) if (!before.has(row.id) && idle > 0 && own.get(row.agentId)! > 1) seen.push(`place ${place}: ${crew.findIndex(agent => agent.id === row.agentId)} has ${own.get(row.agentId)}, ${idle} have nothing`);
    }
    process.stdout.write(`LONG QUEUE ${shared} agents that had a turn: ${turns.size} of 50, second places while others had nothing: ${seen.length - 1}\n${seen.slice(0, 6).join("\n")}\n`);
    expect.soft(seen.slice(1)).toEqual([]);
    expect(turns.size, "each agent has had a turn").toBe(50);
  }, 240_000);

  it("an agent whose new run comes alone and that has nothing running starts it at once, and one that has work leaves the place to the line", async () => {
    const f = await server({ limit: 5, free: 2 }), one = await f.agent("One"), two = await f.agent("Two");
    await f.run(one.id, { status: "running", startedAt: new Date(), runtimeMode: "legacy", controllerBootId: currentControllerBootId() });
    const second = await f.run(one.id, { createdAt: minutesAgo(5) }), waits = await f.run(two.id, { createdAt: minutesAgo(1) });
    await f.queue.startNextQueuedRunForAgent(one.id); await f.settle();
    expect(await f.statuses(second, waits)).toEqual(["queued", "queued"]);
    await f.drain();
    expect(await f.statuses(second, waits)).toEqual(["queued", "running"]);
  }, 60_000);

  it.each([["one server", false], ["several servers share the line", true]])("one agent with a hundred runs and forty with nothing running, ten places free: it gets one of them at most, and all of them once nobody else waits: %s", async (_name, shared) => {
    const f = await server({ shared, limit: 12, free: 10 }), long = await f.agent("Long"), others = await Promise.all(Array.from({ length: 40 }, (_, n) => f.agent(`Idle ${n}`)));
    for (let n = 0; n < 100; n++) await f.run(long.id, { createdAt: minutesAgo(900 - n) });
    const theirs = []; for (const [n, other] of others.entries()) theirs.push(await f.run(other.id, { createdAt: minutesAgo(100 - n) }));
    await Promise.all([f.queue.startNextQueuedRunForAgent(long.id), f.drain()]); await f.settle(); await f.drain();
    let now = await atWork();
    expect(now).toHaveLength(10);
    expect(now.filter(row => row.agentId === long.id).length).toBeLessThanOrEqual(1);
    for (let round = 0; round < 6 && (await f.statuses(...theirs)).includes("queued"); round++) {
      for (const row of now) await f.end(row.id);
      await f.drain(); now = await atWork();
      expect(now).toHaveLength(10);
      if ((await f.statuses(...theirs)).includes("queued")) expect(now.filter(row => row.agentId === long.id).length).toBeLessThanOrEqual(1);
    }
    expect((await f.statuses(...theirs)).filter(status => status === "queued")).toEqual([]);
    for (const row of now) await f.end(row.id);
    await f.drain(); now = await atWork();
    expect(now.map(row => row.agentId)).toEqual(Array(10).fill(long.id));
  }, 240_000);

  // A person is an active member who has an agent of their own.
  it.each([["such a person", { status: "active", own: true }, true], ["an account without an agent of its own", { status: "active", own: false }, false], ["somebody who is no member any more", { status: "archived", own: true }, false]] as const)(
    "a comment, a Retry and a new task of %s: do they go before the line?", async (_who, member, before) => {
    for (const how of ["comment", "retry", "task"] as const) {
      await db.execute(sql`truncate table companies restart identity cascade`);
      const f = await server(), idle = await f.agent("Idle"), one = await f.agent("One"); await f.persons("somebody", member);
      const waits = await f.run(idle.id, { createdAt: minutesAgo(50) }), on = await f.task(one.id, how === "task" ? { createdByUserId: "somebody" } : {});
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId: one.id, source: "on_demand", status: "queued", requestedByActorType: "user", requestedByActorId: "somebody" }).returning();
      const asked = await f.run(one.id, { createdAt: minutesAgo(1), wakeupRequestId: wake!.id, contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: { comment: "issue_commented", retry: "task_retry", task: "issue_assigned" }[how] } }, on);
      await f.drain();
      expect(await f.statuses(asked, waits), how).toEqual(before ? ["running", "queued"] : ["queued", "running"]);
    }
  }, 120_000);

  it.each([["one that has only failed so far", {}, "failed", true], ["one that has had a good run", {}, "succeeded", false], ["one that a person's agent made", { agent: true }, null, false], ["one that a routine made", { originKind: "routine_execution" }, null, false]] as const)(
    "a new task: %s", async (_what, made, earlier, before) => {
    const f = await server(), idle = await f.agent("Idle"), one = await f.agent("One"), waits = await f.run(idle.id, { createdAt: minutesAgo(50) });
    const on = await f.task(one.id, "agent" in made ? { createdByAgentId: idle.id } : { createdByUserId: "person", ...made });
    if (earlier) await f.run(one.id, { status: earlier, createdAt: minutesAgo(9), startedAt: minutesAgo(8), finishedAt: minutesAgo(2) }, on);
    const next = await f.run(one.id, { createdAt: minutesAgo(1) }, on);
    await f.drain();
    expect(await f.statuses(next, waits)).toEqual(before ? ["running", "queued"] : ["queued", "running"]);
  }, 60_000);

  // What the server makes by itself: critical tasks and broken-off runs that are repeated. There is no end to them either.
  it.each([["one server", false], ["several servers share the line", true]])("a person's request passes the server's own urgent work: %s", async (_name, shared) => {
    const f = await server({ shared, limit: 3, free: 1 }), crew = await longQueues(f), places: number[] = [];
    const own = async (n: number) => { const agent = crew[n % 50]!, on = await f.task(agent.id, { priority: "critical" }); await f.run(agent.id, { createdAt: minutesAgo(500 - n), continuationAttempt: n % 2 }, on); };
    for (let n = 0; n < 60; n++) await own(n);
    let asked: { id: string } | undefined, since = 0;
    for (let place = 0; place < 40; place++) {
      await own(60 + place);
      if (!asked) {
        const agent = crew[(place * 11) % 50]!, on = await f.task(agent.id), [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.company.id, agentId: agent.id, source: "on_demand", status: "queued", requestedByActorType: "user", requestedByActorId: "person" }).returning();
        asked = await f.run(agent.id, { wakeupRequestId: wake!.id, contextSnapshot: { issueId: on.id, taskId: on.id, wakeReason: "issue_commented" } }, on); since = place;
      }
      await f.drain();
      const [run] = await atWork();
      if (run!.id === asked.id) { places.push(place - since + 1); asked = undefined; }
      await f.end(run!.id);
    }
    process.stdout.write(`PERSON ${shared} began at the place: ${JSON.stringify(places)}\n`);
    expect(places.length).toBeGreaterThan(15);
    expect(Math.max(...places), "at the next place, or the one after it").toBeLessThanOrEqual(2);
  }, 240_000);

  it("asks nothing more on a server without a limit", async () => {
    const f = await server({ limit: null }), one = await f.agent("One"), two = await f.agent("Two");
    const seen: string[] = [], session = (db as unknown as { _: { session: { prepareQuery: (query: { sql: string }, ...rest: unknown[]) => unknown } } })._.session, prepare = session.prepareQuery;
    vi.spyOn(session, "prepareQuery").mockImplementation(function (this: unknown, query, ...rest) { seen.push(query.sql); return prepare.call(this, query, ...rest); });
    const runs = [await f.run(one.id, { createdAt: minutesAgo(5) }), await f.run(two.id, { createdAt: minutesAgo(4) })];
    await f.drain();
    expect(await f.statuses(...runs)).toEqual(["running", "running"]);
    expect(seen.length).toBeGreaterThan(5);
  }, 60_000);
});
