import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issues, projects, userCompanyPreferences, type Db } from "@paperclipai/db";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { aliasedRun, queuedRunStalledSql } from "../recovery/stalled-queued-run-sql.js";
import { createHeartbeatQueue } from "./queue.js";

// Every place on the server is taken and tasks wait. A place that becomes free went to whoever had waited longest, or to
// the agent that had just finished and had another task of its own; how important the task is did not count.
// Real PostgreSQL, the real queue and claim; only run execution is a stub, so a claimed run keeps its place until `ends`.
describe("a free place goes to the most important waiting task", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  let company: string, minutes: number;
  const user = "slot-priority-owner", children: ChildProcess[] = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-slots-by-priority");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await database?.cleanup(); });
  beforeEach(async () => {
    db = createDb(database.connectionString, { maxConnections: 6 });
    await db.execute(sql`truncate table companies restart identity cascade`);
    await db.insert(authUsers).values({ id: user, name: "Owner", email: `${user}@paperclip.test`, createdAt: new Date(),
      updatedAt: new Date() }).onConflictDoNothing();
    company = (await db.insert(companies).values({ name: "Slots", issuePrefix: "SL", defaultResponsibleUserId: user }).returning())[0]!.id;
    await db.insert(companyMemberships).values({ companyId: company, principalType: "user", principalId: user,
      status: "active", membershipRole: "operator" });
    minutes = 600;
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    await Promise.all(children.splice(0).map(async child => { const gone = once(child, "exit"); child.kill(); await gone; }));
    await db.$client.end();
  });

  type Priority = "critical" | "high" | "medium" | "low";
  const agent = async (patch: Partial<typeof agents.$inferInsert> = {}) => (await db.insert(agents).values({ companyId: company,
    name: randomUUID(), role: "engineer", status: "idle", adapterType: "process", adapterConfig: { command: "true" },
    runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, ...patch }).returning())[0]!.id;
  /** A run that waits for a place; each later one has waited a minute less. */
  async function waits(priority: Priority, o: { agentId?: string; asked?: string; run?: object; issue?: object } = {}) {
    const agentId = o.agentId ?? await agent(), issueId = randomUUID(), runId = randomUUID(), wakeId = randomUUID();
    await db.insert(issues).values({ companyId: company, id: issueId, title: priority, status: "todo", priority,
      assigneeAgentId: agentId, ...o.issue });
    if (o.asked) await db.insert(agentWakeupRequests).values({ companyId: company, id: wakeId, agentId, source: "on_demand",
      status: "queued", requestedByActorType: "user", requestedByActorId: user, payload: { issueId } });
    await db.insert(heartbeatRuns).values({ companyId: company, agentId, id: runId, issueId, status: "queued",
      invocationSource: "automation", triggerDetail: "system", wakeupRequestId: o.asked ? wakeId : null,
      createdAt: new Date(Date.now() - 60_000 * minutes--),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: o.asked ?? "issue_assigned" }, ...o.run });
    return { agentId, issueId, runId };
  }
  async function works(count: number) {
    return Promise.all(Array.from({ length: count }, async () => {
      const agentId = await agent();
      return (await db.insert(heartbeatRuns).values({ companyId: company, agentId, status: "running",
        invocationSource: "automation", triggerDetail: "system", startedAt: new Date() }).returning())[0]!;
    }));
  }
  function server(places: number) {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", String(places));
    const deps = createHeartbeatQueueTestDependencies(db), started: string[] = [];
    deps.getAgent.mockImplementation(async id => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.executeRun.mockImplementation(async id => { started.push(id); });
    const queue = createHeartbeatQueue(db, deps);
    const settle = async () => { while (deps.activeRunExecutionPromises.size) await Promise.allSettled([...deps.activeRunExecutionPromises]); };
    const drain = async () => { await queue.resumeQueuedRunsAfterDrain(); await settle(); };
    const ends = (runId: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    /** What the end of a run does first: its agent looks for its own next one. */
    const endsTurn = async (run: { id?: string; runId?: string; agentId: string }) => {
      await ends(run.id ?? run.runId!);
      await queue.startNextQueuedRunForAgent(run.agentId);
      await settle();
    };
    return { deps, queue, started, settle, drain, ends, endsTurn };
  }

  it("gives it to the critical one that came later, not to the medium one that came first", async () => {
    const busy = await works(2), medium = await waits("medium"), critical = await waits("critical"), s = server(2);
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId]);
    await s.ends(busy[1]!.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId, medium.runId]);
  }, 120_000);

  it("asks who goes first before an agent goes on with its own next task", async () => {
    const [turn] = await works(1), s = server(1);
    const older = await waits("medium"), next = await waits("medium", { agentId: turn!.agentId }), critical = await waits("critical");
    await s.endsTurn(turn!);
    expect(s.started).toEqual([critical.runId]);
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, turn!.id));
    await s.ends(critical.runId);
    await s.endsTurn(turn!);
    expect(s.started).toEqual([critical.runId, older.runId]);
    await s.endsTurn(older);
    expect(s.started).toEqual([critical.runId, older.runId, next.runId]);
  }, 120_000);

  it("fills the place at once when the most important ones cannot start, and does not ask them every time", async () => {
    const [full, ...busy] = await works(3), s = server(3);
    await waits("critical", { agentId: full!.agentId });
    await waits("critical", { agentId: await agent({ status: "paused" }) });
    const overBudget = await waits("critical"), refused = await waits("critical");
    s.deps.budgets.getInvocationBlock.mockImplementation(async (_company, agentId) => {
      if (agentId === refused.agentId) throw new Error("claim failed");
      return agentId === overBudget.agentId ? { scopeType: "agent", scopeId: agentId, scopeName: "", reason: "settling" } as never : null;
    });
    const medium = await waits("medium"), low = await waits("low");
    const asked = () => s.deps.budgets.getInvocationBlock.mock.calls.filter(([, id]) => id === overBudget.agentId || id === refused.agentId).length;
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId]);
    const first = asked();
    expect(first).toBe(2);
    await s.ends(busy[1]!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId, low.runId]);
    expect(asked()).toBe(first);
  }, 120_000);

  it("lets a refused run back into the line as soon as the run before it on its task has settled", async () => {
    const busy = await works(2), critical = await waits("critical"), medium = await waits("medium"), s = server(2);
    s.deps.budgets.getInvocationBlock.mockResolvedValueOnce({ scopeType: "agent", scopeId: critical.agentId, scopeName: "", reason: "settling" } as never);
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId]);
    await waits("high");
    s.queue.releaseClaimBackoffsForTask({ issueId: critical.issueId, contextSnapshot: null });
    await s.ends(busy[1]!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId, critical.runId]);
  }, 120_000);

  it("keeps an agent's second critical task first in line while the agent is busy with the first", async () => {
    const busy = await works(2), first = await waits("critical"), second = await waits("critical", { agentId: first.agentId });
    const medium = await waits("medium"), s = server(2);
    for (const run of busy) await s.ends(run.id);
    await s.drain();
    expect(s.started).toEqual([first.runId, medium.runId]);
    await waits("high");
    await s.ends(first.runId);
    await s.drain();
    expect(s.started).toEqual([first.runId, medium.runId, second.runId]);
  }, 120_000);

  it("never lets a person's own things wait behind a task", async () => {
    const busy = await works(4), s = server(4);
    for (let n = 0; n < 24; n++) await waits(n % 2 ? "critical" : "medium");
    const own = await agent(), assistant = await agent();
    await db.insert(userCompanyPreferences).values({ companyId: company, userId: user, primaryAgentId: own, primaryAgentInitialized: true });
    const reserved = [await waits("low", { agentId: own }), await waits("low", { agentId: assistant,
      issue: { conversationAgentId: assistant, conversationUserId: user, conversationState: "active" } })];
    await s.drain();
    expect([...s.started].sort()).toEqual(reserved.map(run => run.runId).sort());
    // The chat's run stands beyond the limit while it lasts.
    await s.ends(reserved[1]!.runId);
    // His message, the answer to a card on somebody else's task, his Retry: each takes the next free place.
    const asked = [await waits("low", { asked: "issue_commented" }), await waits("low", { asked: "interaction_resolved",
      issue: { createdByAgentId: own } }), await waits("low", { asked: "task_retry" })];
    for (const [n, run] of asked.entries()) {
      await s.ends(busy[n]!.id);
      await s.drain();
      expect(s.started.slice(2)).toEqual(asked.slice(0, n + 1).map(({ runId }) => runId));
      expect(run.runId).toBe(s.started.at(-1));
    }
    // At the end of its own turn an agent goes on with what a person asked of it meanwhile.
    const mine = await waits("low", { agentId: busy[3]!.agentId, asked: "issue_commented" });
    await s.endsTurn(busy[3]!);
    expect(s.started.at(-1)).toBe(mine.runId);
  }, 120_000);

  it("gives every tenth place to the longest wait that can start, while critical ones keep coming", async () => {
    const [first] = await works(1), s = server(1);
    await waits("low", { agentId: await agent({ status: "paused" }) });
    const low = await waits("low"), nextLow = await waits("low");
    let last = first!.id;
    for (let n = 0; n < 20; n++) {
      await waits("critical");
      await s.ends(last);
      await s.drain();
      last = s.started.at(-1)!;
      expect(s.started).toHaveLength(n + 1);
    }
    expect([s.started.indexOf(low.runId), s.started.indexOf(nextLow.runId)]).toEqual([9, 19]);
  }, 180_000);

  it("orders one priority by the areas, then by the wait, and never an area before a priority", async () => {
    const [first, second] = (await db.insert(projects).values(["First", "Second"].map(name =>
      ({ companyId: company, name }))).returning()).map(project => project.id);
    const helper = await agent(), spare = await agent(), [turn] = await works(1), s = server(1);
    const none = await waits("medium"), inSecond = await waits("medium", { agentId: helper, issue: { projectId: second } });
    const byAgent = await waits("medium", { agentId: spare }), inFirst = await waits("medium", { issue: { projectId: first } });
    const critical = await waits("critical");
    // The project counts before the agent, so the helper's task in the second project stays in the second area.
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", JSON.stringify([{ projects: [first!.toUpperCase()], agents: [helper] },
      { projects: [second], agents: [spare] }]));
    let last = turn!.id;
    for (let n = 0; n < 5; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
    expect(s.started).toEqual([critical, inFirst, inSecond, byAgent, none].map(run => run.runId));
  }, 120_000);

  it("keeps an area its places before everything but a person's own, and goes on without a list it cannot read", async () => {
    const safety = await agent({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } } }), busy = await works(4), s = server(4);
    const low = [await waits("low", { agentId: safety }), await waits("low", { agentId: safety }), await waits("low", { agentId: safety })];
    const critical = [await waits("critical"), await waits("critical")], asked = await waits("low", { asked: "task_retry" });
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", JSON.stringify([{ agents: [safety], keep: 2 }]));
    for (const run of busy) { await s.ends(run.id); await s.drain(); }
    expect(s.started).toEqual([asked, low[0]!, low[1]!, critical[0]!].map(run => run.runId));
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", "[{");
    await s.ends(low[0]!.runId);
    await s.drain();
    expect(s.started.at(-1)).toBe(critical[1]!.runId);
  }, 120_000);

  it("starts by priority after a restart, and puts a turn that goes on before the new ones of its priority", async () => {
    const [busy] = await works(1), s = server(2);
    const medium = await waits("medium"), critical = await waits("critical"), cut = await waits("critical", { run: { retryOfRunId: busy!.id } });
    expect(await s.queue.resumeFreshQueuedRunsAtStartup()).toEqual({ agents: 2 });
    await s.settle();
    expect(s.started).toEqual([critical.runId]);
    await s.ends(critical.runId);
    await s.drain();
    expect(s.started).toEqual([critical.runId, cut.runId]);
    // In one priority a turn that goes on comes before a new one that has waited longer.
    const goesOn = await waits("medium", { run: { continuationAttempt: 1 } });
    await s.ends(cut.runId);
    await s.drain();
    expect(s.started.at(-1)).toBe(goesOn.runId);
    await s.ends(goesOn.runId);
    await s.drain();
    expect(s.started.at(-1)).toBe(medium.runId);
  }, 120_000);

  it.each(["", "off", "true", "0"])("goes to the longest wait and to the agent's own next task with the setting at '%s'", async value => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", value);
    const [turn, busy] = await works(2), s = server(2);
    const medium = await waits("medium"), next = await waits("medium", { agentId: turn!.agentId });
    await waits("critical");
    await s.endsTurn(turn!);
    expect(s.started).toEqual([next.runId]);
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([next.runId, medium.runId]);
  }, 120_000);

  async function controller(own: string, places?: string) {
    const child = fork(fileURLToPath(new URL("../../__tests__/fixtures/running-slot-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true",
        PAPERCLIP_SERVER_MAX_RUNNING_RUNS: places, PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: own } });
    children.push(child);
    const send = async (message: string | object) => {
      child.send(message);
      const [reply] = await once(child, "message");
      if (reply.error) throw new Error(reply.error);
      return reply;
    };
    return { boot: String((await send(database.connectionString)).bootId), send };
  }

  it("holds both limits and starts nothing twice with two servers", async () => {
    const [small, large] = await Promise.all([controller("1", "4"), controller("4", "4")]);
    const waiting: Awaited<ReturnType<typeof waits>>[] = [];
    for (const priority of ["low", "low", "medium", "medium", "high", "high", "critical", "critical"] as const) waiting.push(await waits(priority));
    const running = () => db.select({ id: heartbeatRuns.id, boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, company), eq(heartbeatRuns.status, "running")));
    // Each server is told of the oldest one only, as by its notification; it asks who goes before it.
    const oldest = [{ companyId: company, agentId: waiting[0]!.agentId }];
    await small.send(oldest);
    expect((await running()).map(run => [run.id, run.boot])).toEqual([[waiting[6]!.runId, small.boot]]);
    await large.send(oldest);
    expect((await running()).map(run => run.id).sort()).toEqual([4, 5, 6, 7].map(n => waiting[n]!.runId).sort());
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(inArray(heartbeatRuns.status, ["running"]));
    await Promise.all([small.send(oldest), large.send(oldest)]);
    const now = await running();
    expect(now.map(run => run.id).sort()).toEqual([0, 1, 2, 3].map(n => waiting[n]!.runId).sort());
    expect(now.filter(run => run.boot === small.boot).length).toBeLessThanOrEqual(1);
  }, 180_000);

  it("leaves a run in the line that its agent's more important ones go before, when only the server's own limit is set", async () => {
    const server = await controller("1"), agentId = await agent(), low = await waits("low", { agentId });
    for (let n = 0; n < 6; n++) {
      await waits("critical", { agentId });
      await server.send([{ companyId: company, agentId }]);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.status, "running"));
    }
    // The sweep cancels a run its agent keeps passing over and queues a new one, which would wait from the start again.
    const [row] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, low.runId));
    expect(row!.stalled).toBe(false);
  }, 120_000);
});
