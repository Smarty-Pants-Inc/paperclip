import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { agents, agentWakeupRequests, authUsers, chatActions, chatDeliveries, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issueRelations, issues, issueThreadInteractions, userCompanyPreferences, type Db } from "@paperclipai/db";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { logger } from "../../middleware/logger.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { agentDispatchLockKey, registerAgentDispatchDb } from "../agent-start-lock.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../agent-lifecycle.js";
import { AgentRowHeld, agentRowIsFree, assertServerRunSlotFree } from "./run-slot-admission.js";
import { executionProjectionsForRuns } from "../execution-projection.js";
import { aliasedRun, queuedRunStalledSql } from "../recovery/stalled-queued-run-sql.js";
import { heartbeatService } from "../heartbeat.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../delivery-work-notifications.js";
import { issueService } from "../issues.js";
import { agentQueuedRunLine } from "./queued-run-line.js";
import { createHeartbeatQueue } from "./queue.js";
import { lineUpForSlots, readRunsWaitingForSlot, runSlotMemory } from "./run-slot-priority.js";

// Every place on the server is taken and tasks wait. A place that becomes free went to whoever had waited longest, or to
// the agent that had just finished and had another task of its own; how important the task is did not count.
// Real PostgreSQL, the real queue and claim; only run execution is a stub, so a claimed run keeps its place until `ends`.
describe("a free place goes to the most important waiting task", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  let company: string, minutes: number;
  const user = "slot-priority-owner", account = "slot-priority-service", colleague = "slot-priority-colleague", children: ChildProcess[] = [];
  /** Held, it lets every start of this agent hang where no check sees it before (the trigger below). */
  const gate = (agentId: string) => sql`select pg_advisory_xact_lock(hashtextextended(${`test-gate:${agentId}`}, 0))`;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-slots-by-priority");
    const own = createDb(database.connectionString, { maxConnections: 1 });
    await own.execute(sql`create function test_gate() returns trigger language plpgsql as $$ begin
      perform pg_advisory_xact_lock(hashtextextended('test-gate:' || new.agent_id, 0)); return new; end $$`);
    await own.execute(sql`create trigger test_gate before update of runner_profile_json on heartbeat_runs for each row
      when (new.status = 'queued') execute function test_gate()`);
    await own.$client.end();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await database?.cleanup(); });
  beforeEach(async () => {
    db = createDb(database.connectionString, { maxConnections: 6 });
    await db.execute(sql`truncate table companies restart identity cascade`);
    await db.insert(authUsers).values([user, account, colleague].map(id => ({ id, name: id, email: `${id}@paperclip.test`, createdAt: new Date(),
      updatedAt: new Date() }))).onConflictDoNothing();
    company = (await db.insert(companies).values({ name: "Slots", issuePrefix: "SL", defaultResponsibleUserId: user }).returning())[0]!.id;
    await db.insert(companyMemberships).values([user, account, colleague].map(principalId => ({ companyId: company, principalType: "user" as const, principalId,
      status: "active" as const, membershipRole: "operator" as const })));
    minutes = 600;
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    registerAgentDispatchDb(null);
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
  function server(places: number, own = db) {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", String(places));
    const started: string[] = [], at = { closed: false };
    const deps = { ...createHeartbeatQueueTestDependencies(own), isRunAdmissionClosed: () => at.closed };
    deps.getAgent.mockImplementation(async id => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.executeRun.mockImplementation(async id => { started.push(id); });
    const queue = createHeartbeatQueue(own, deps);
    const settle = async () => { while (deps.activeRunExecutionPromises.size) await Promise.allSettled([...deps.activeRunExecutionPromises]); };
    const drain = async () => { await queue.resumeQueuedRunsAfterDrain(); await settle(); };
    const ends = (runId: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    /** What the end of a run does first: its agent looks for its own next one. */
    const endsTurn = async (run: { id?: string; runId?: string; agentId: string }) => {
      await ends(run.id ?? run.runId!);
      await queue.startNextQueuedRunForAgent(run.agentId);
      await settle();
    };
    return { at, deps, queue, started, settle, drain, ends, endsTurn };
  }

  it.each(["ordinary", "reserved"])("lets a waiting Pause go next, starts the other agent and retries the rest after Resume (%s)", async kind => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "off");
    const s = server(20), writer = createDb(database.connectionString, { maxConnections: 1 });
    const agentId = await agent({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 12 } } });
    if (kind === "reserved") await db.insert(userCompanyPreferences).values({ companyId: company, userId: user,
      primaryAgentId: agentId, primaryAgentInitialized: true });
    const ids: string[] = [];
    for (let i = 0; i < 12; i++) ids.push((await waits("medium", { agentId })).runId);
    const other = await waits("medium");
    // Count entry, even if a claim later rolls back. Hold the first real claim inside its write;
    // every subsequent claim also spends a moment inside the same transaction.
    await db.execute(sql`create sequence claim_entries`);
    await db.execute(sql`create function hold_claim() returns trigger language plpgsql as $$ begin
      perform nextval('claim_entries');
      perform pg_advisory_xact_lock(hashtextextended('hold-claim:' || new.agent_id, 0));
      perform pg_sleep(0.01);
      return new; end $$`);
    await db.execute(sql`create trigger hold_claim before update of status on heartbeat_runs for each row
      when (old.status = 'queued' and new.status = 'running') execute function hold_claim()`);
    const entries = async () => (await db.execute<{ n: number }>(sql`select last_value::int as n from claim_entries`))[0]!.n;
    const [session] = await writer.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
    const lateClaim = () => db.transaction(async tx => {
      await tx.execute(sql`set local lock_timeout = '500ms'`);
      await assertServerRunSlotFree(tx, { id: ids[1]!, agentId });
    });
    let pause: Promise<unknown> | undefined, drain: Promise<void> | undefined;
    let freeWhileWaiting = true;
    try {
      await db.transaction(async old => {
        // Like a copy on an older server: keep the row shared even after the first claim commits.
        await old.select({ id: agents.id }).from(agents).where(eq(agents.id, agentId)).for("share");
        await db.transaction(async hand => {
          const [blocker] = await hand.execute<{ pid: number }>(sql`select pg_backend_pid() as pid,
            pg_advisory_xact_lock(hashtextextended(${`hold-claim:${agentId}`}, 0))`);
          drain = s.drain();
          await expect.poll(async () => (await db.execute(sql`select pid from pg_stat_activity
            where ${blocker!.pid} = any(pg_blocking_pids(pid))`)).length, { timeout: 5_000 }).toBe(1);
          pause = createAgentLifecycle(writer).pauseAgent(agentId);
          await expect.poll(async () => (await db.execute(sql`select 1 where cardinality(pg_blocking_pids(${session!.pid})) > 0`)).length,
            { timeout: 5_000 }).toBe(1);
          expect(await entries()).toBe(1);
          freeWhileWaiting = await agentRowIsFree(db, agentId);
        });
        await expect.poll(() => s.started.includes(other.runId), { timeout: 5_000 }).toBe(true);
        await drain;
        expect(await entries()).toBe(2);
        expect(s.started).toEqual([ids[0], other.runId]);
        expect(freeWhileWaiting).toBe(false);
        expect(await db.$count(heartbeatRuns, eq(heartbeatRuns.status, "queued"))).toBe(11);
        expect(await agentRowIsFree(db, agentId)).toBe(false);
        // A claim that already passed its probe must also yield at the final admission check.
        await expect(lateClaim()).rejects.toBeInstanceOf(AgentRowHeld);
      });
      await pause;
      const state = async () => (await db.select().from(agents).where(eq(agents.id, agentId)))[0]!;
      expect((await state()).lifecycleHolds).toContain("manual");
      await expect(lateClaim()).rejects.toBeInstanceOf(AgentRowHeld);
      // No host cancellation or onReady dispatch in this harness: only the queue's own one-second retry can start them.
      const worker = configureAgentLifecycle(db, { requiredPluginIds: async () => [], runHost: async () => "complete", runPlugin: async () => "complete" });
      try {
        await worker.process(agentId);
        expect((await state()).lifecycleState).toBe("paused");
        await createAgentLifecycle(db).resumeAgent(agentId);
        await worker.process(agentId);
        expect((await state()).lifecycleState).toBe("ready");
        await expect.poll(() => s.started.length, { timeout: 5_000 }).toBe(13);
        await s.settle();
        expect([...s.started].sort()).toEqual([...ids, other.runId].sort());
        expect(await entries()).toBe(13);
        expect(await db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"))).toBe(13);
      } finally { await worker.stop(); }
    } finally {
      s.at.closed = true;
      await Promise.allSettled([drain, pause]);
      await writer.$client.end();
      await db.execute(sql`drop function hold_claim() cascade`);
      await db.execute(sql`drop sequence claim_entries`);
    }
  }, 120_000);

  function dependencyServer() {
    const s = server(1), tasks = issueService(db);
    s.deps.issuesSvc.listDependencyReadiness.mockImplementation((id, ids) => tasks.listDependencyReadiness(id, ids));
    return s;
  }

  async function chain(root: string, last = "blocked", middle = "in_progress") {
    const [one, two] = await db.insert(issues).values([
      { companyId: company, title: "Middle", priority: "medium", status: middle },
      { companyId: company, title: "End", priority: "critical", status: last },
    ]).returning();
    await db.insert(issueRelations).values([
      { companyId: company, type: "blocks", issueId: root, relatedIssueId: one!.id },
      { companyId: company, type: "blocks", issueId: one!.id, relatedIssueId: two!.id },
    ]);
    return { middle: one!.id, end: two!.id };
  }

  it.each(["blocked", "todo", "in_review", "in_progress", "done", "cancelled", "backlog"])(
    "orders a low blocker by the critical task two links away only while open (%s)", async status => {
      const s = dependencyServer(), high = await waits("high"), low = await waits("low");
      await chain(low.issueId, status);
      await s.drain();
      const open = !["done", "cancelled", "backlog"].includes(status);
      expect(s.started).toEqual([open ? low.runId : high.runId]);
      expect(await db.select({ priority: issues.priority }).from(issues).where(eq(issues.id, low.issueId)))
        .toEqual([{ priority: "low" }]);
    });

  it("stops at a finished middle task and never borrows priority across companies", async () => {
    const s = dependencyServer(), high = await waits("high"), low = await waits("low");
    await chain(low.issueId, "todo", "done");
    const [other] = await db.insert(companies).values({ name: "Other", issuePrefix: "OT" }).returning();
    const [foreign] = await db.insert(issues).values({ companyId: other!.id, title: "Other", priority: "critical", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId: company, type: "blocks", issueId: low.issueId, relatedIssueId: foreign!.id });
    await s.drain();
    expect(s.started).toEqual([high.runId]);
  });

  it("passes priority through a cycle on the age slot but keeps a person's turn", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    const s = dependencyServer();
    await waits("low");
    const high = await waits("high");
    const low = await waits("low"), asked = await waits("low", { asked: "issue_commented" });
    const { middle, end } = await chain(low.issueId);
    await db.insert(issueRelations).values({ companyId: company, type: "blocks", issueId: end, relatedIssueId: middle });
    await s.drain();
    await s.endsTurn(asked);
    await s.endsTurn(low);
    expect(s.started).toEqual([asked.runId, low.runId, high.runId]);
  });

  it("shows and dispatches the same inherited order within one agent without the server line", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "off");
    const s = dependencyServer(), high = await waits("high"), low = await waits("low", { agentId: high.agentId });
    await chain(low.issueId);
    const [owner] = await db.select().from(agents).where(eq(agents.id, low.agentId));
    const line = await agentQueuedRunLine(db, s.deps.issuesSvc, owner!);
    await s.queue.startNextQueuedRunForAgent(low.agentId);
    await s.settle();
    expect({ line, started: s.started }).toEqual({ line: [low.runId, high.runId], started: [low.runId] });
  });

  it.each(["done", "backlog"])("withdraws a borrowed place when the waiter becomes %s during the first claim", async status => {
    if (status === "backlog") vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    const s = server(2), low = await waits("low"), high = await waits("high");
    const { end } = await chain(low.issueId);
    const person = await waits("low", { asked: "issue_commented" });
    const release = await held(tx => tx.execute(gate(person.agentId)));
    const drain = s.drain();
    try {
      await vi.waitFor(async () => {
        const [lock] = await db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and not granted`);
        expect(lock).toBeDefined();
      });
      await db.update(issues).set({ status }).where(eq(issues.id, end));
      const live = await readRunsWaitingForSlot(db, { cutoff: null });
      expect(live.find(run => run.id === low.runId)?.priority).toBe("medium");
    } finally {
      await release();
      await drain;
    }
    expect(s.started).toEqual([person.runId, high.runId]);
  });

  async function waitingBatch(count: number, priority: Priority) {
    const owner = await agent();
    await db.execute(sql`insert into issues(company_id, title, issue_number, status, priority, assignee_agent_id)
      select ${company}, 'Queue', n, case when n between 12001 and 12500 then 'blocked' else 'todo' end,
        case when n <= ${count} then ${priority}::text when n = 12500 then 'critical' else 'medium' end, ${owner}
      from generate_series(1,39100 + ${count}::int) n`);
    await db.execute(sql`insert into heartbeat_runs(company_id, agent_id, issue_id, status, invocation_source, created_at, context_snapshot)
      select company_id, assignee_agent_id, id, 'queued', 'automation', now() - (901 - issue_number) * interval '1 millisecond', jsonb_build_object('issueId', id)
      from issues where issue_number <= ${count}`);
    await db.execute(sql`analyze issues`);
    await db.execute(sql`analyze heartbeat_runs`);
    return owner;
  }

  async function sharedChain(roots: number, depth: number) {
    // The first roots share the final depth tasks ending at 12500. All other links are disjoint.
    await db.execute(sql`delete from issue_relations where company_id = ${company}`);
    await db.execute(sql`insert into issue_relations(company_id, issue_id, related_issue_id, type)
      select a.company_id, a.id, b.id, 'blocks' from issues a join issues b on b.issue_number =
        case when a.issue_number <= ${roots} then 12501 - ${depth}::int
          when a.issue_number > 12000 then a.issue_number + 1 else a.issue_number + 16000 end
      where a.issue_number <= 12001 - ${depth}::int or a.issue_number between 12501 - ${depth}::int and 12499`);
    await db.execute(sql`analyze issue_relations`);
  }

  it.each([10, 100, 500])("offers the second place without rechecking 898 runs of a full agent (depth %i)", async depth => {
    vi.stubEnv("PAPERCLIP_CODING_PROVIDER_CHOICE", "false");
    const s = server(2), other = await waits("low");
    const owner = await waitingBatch(899, "medium");
    await sharedChain(899, depth);
    const [first] = await db.execute<{ id: string }>(sql`select id from heartbeat_runs where agent_id = ${owner} order by created_at limit 1`);
    let walks = 0;
    (db as unknown as { session: { logger: object } }).session.logger = {
      logQuery: (query: string) => { if (query.includes("with recursive reached")) walks++; },
    };
    const times: number[] = [];
    const start = performance.now();
    s.deps.executeRun.mockImplementation(async id => {
      times.push(Math.round(performance.now() - start));
      s.started.push(id);
    });
    await s.drain();
    process.stdout.write(`depth ${depth}: starts at ${times.join(", ")} ms; dependency walks: ${walks}\n`);
    expect(s.started).toEqual([first!.id, other.runId]);
    // One batch and the live check of its winner, never a walk per skipped run.
    expect(walks).toBeLessThanOrEqual(2);
  }, 120_000);

  it("reads 900 waiting starts sharing a chain among 40000 tasks and 12000 links", async () => {
    server(1);
    await waitingBatch(900, "low");
    for (const [roots, depth] of [[900, 10], [900, 100], [900, 500], [90, 100]] as const) {
      await sharedChain(roots, depth);
      const start = performance.now();
      const rows = await readRunsWaitingForSlot(db, { cutoff: null });
      process.stdout.write(`900 queued, ${roots} shared roots, depth ${depth}: ${Math.round(performance.now() - start)} ms\n`);
      expect(rows).toHaveLength(900);
      expect(rows.filter(run => run.priority === "critical")).toHaveLength(roots);
      expect(rows.filter(run => run.priority === "medium")).toHaveLength(900 - roots);
    }
  }, 120_000);

  it("gives it to the critical one that came later, not to the medium one that came first", async () => {
    const busy = await works(2), medium = await waits("medium"), critical = await waits("critical"), s = server(2);
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId]);
    await s.ends(busy[1]!.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId, medium.runId]);
  }, 120_000);

  it("gives an agent with nothing at work its first place before a busy one's older tasks of the same priority", async () => {
    // One busy agent with many old tasks, one that has waited with two of its own, and one with something less important.
    const busy = await agent({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 9 } } }), idle = await agent({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 9 } } });
    const work = (await db.insert(heartbeatRuns).values({ companyId: company, agentId: busy, status: "running", invocationSource: "automation",
      triggerDetail: "system", startedAt: new Date() }).returning())[0]!;
    const old = [await waits("high", { agentId: busy }), await waits("high", { agentId: busy })];
    const own = [await waits("high", { agentId: idle }), await waits("high", { agentId: idle })];
    const lesser = await waits("medium"), critical = await waits("critical", { agentId: busy });
    const s = server(1), order: string[] = [];
    let last = work.id;
    for (let i = 0; i < 6; i++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; order.push(last); }
    // The more important one still goes first. Then the idle agent's first task, not its second: that waits its turn by age.
    expect(order[0]).toBe(critical.runId);
    expect(new Set(order)).toEqual(new Set([critical, ...old, ...own, lesser].map(run => run.runId)));
    expect(order.at(-1)).toBe(lesser.runId);
  }, 120_000);

  it("lifts one run of an idle agent, none of a busy one, and nothing past a person's word", () => {
    const run = (id: string, agentId: string, o: object = {}) => ({ id, agentId, priority: "high", person: false, agentIdle: false, agentRoom: 1, ...o });
    const line = (runs: object[]) => lineUpForSlots(runs as never, new Set()).map(entry => entry.id);
    expect(line([run("b1", "busy"), run("b2", "busy"), run("i1", "idle", { agentIdle: true }), run("i2", "idle", { agentIdle: true }), run("j1", "also", { agentIdle: true })]))
      .toEqual(["i1", "j1", "b1", "b2", "i2"]);
    expect(line([run("b", "busy"), run("m", "idle", { agentIdle: true, priority: "medium" }), run("c", "busy", { priority: "critical" }), run("p", "busy", { person: true })]))
      .toEqual(["p", "c", "b", "m"]);
    // Its critical task will put the agent to work, so its high one is not lifted, too.
    expect(line([run("b", "busy"), run("h", "idle", { agentIdle: true }), run("c", "idle", { agentIdle: true, priority: "critical" })])).toEqual(["c", "b", "h"]);
    expect(line([run("p1", "busy", { person: true }), run("p2", "idle", { person: true, agentIdle: true })])).toEqual(["p1", "p2"]);
    expect(line([run("b", "busy"), run("n", "paused", { agentIdle: true, agentRoom: 0 })])).toEqual(["b", "n"]);
  });

  it("puts one run of a leading agent with nothing at work right behind those that many wait for", () => {
    const run = (id: string, agentId: string, o: object = {}) => ({ id, agentId, priority: "high", person: false, agentIdle: true, agentRoom: 1, leads: false, ...o });
    const line = (runs: object[]) => lineUpForSlots(runs as never, new Set()).map(entry => entry.id);
    const lead = { leads: true, priority: "medium" };
    // Only its best one, behind what a person asked for, the critical ones and those that many wait for.
    expect(line([run("h", "other"), run("m2", "lead", lead), run("m1", "lead", { ...lead, cutOff: true }), run("many", "third", { holdsMany: true, priority: "low" }),
      run("c", "fourth", { priority: "critical" }), run("p", "fifth", { person: true, priority: "low" })])).toEqual(["p", "c", "many", "m1", "h", "m2"]);
    // Nobody who already works, may not work, or only has something low to do.
    for (const o of [{ agentIdle: false }, { agentRoom: 0 }, { priority: "low" }]) {
      expect(line([run("h", "other"), run("m", "lead", { ...lead, ...o })])).toEqual(["h", "m"]);
    }
    // A critical or a person's run of its own puts it to work anyway.
    expect(line([run("h", "other"), run("m", "lead", lead), run("c", "lead", { leads: true, priority: "critical" })])).toEqual(["c", "h", "m"]);
    expect(line([run("h", "other"), run("m", "lead", lead), run("p", "lead", { leads: true, person: true })])).toEqual(["p", "h", "m"]);
  });

  it.each(["10", "1"])("knows a leading agent by its role or by who reports to it, and starts it before older high tasks (share %s)", async share => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", share);
    const high = await waits("high"), byRole = await waits("medium", { agentId: await agent({ role: "pm" }) });
    const lead = await agent(), left = await agent();
    const byReport = await waits("medium", { agentId: lead }), alone = await waits("medium", { agentId: left });
    await agent({ reportsTo: lead });
    await agent({ reportsTo: left, status: "terminated" });
    const s = server(4);
    await s.drain();
    expect(s.started).toEqual([byRole, byReport, high, alone].map(run => run.runId));
  }, 120_000);

  it("gives a turn that a lost machine or this server cut off its place back before every new start of its priority", async () => {
    const many = { runtimeConfig: { heartbeat: { maxConcurrentRuns: 9 } } }, busy = await agent(many);
    await db.insert(heartbeatRuns).values({ companyId: company, agentId: busy, status: "running", invocationSource: "automation",
      triggerDetail: "system", startedAt: new Date() });
    /** A task whose agent already had these turns on it, oldest first; the next one waits. */
    const after = async (turns: object[], o: Parameters<typeof waits>[1] = {}, priority: Priority = "high") => {
      const run = await waits(priority, { agentId: busy, ...o });
      let minute = 60 + turns.length;
      for (const turn of turns) await db.insert(heartbeatRuns).values({ companyId: company, agentId: busy, issueId: run.issueId, status: "failed",
        invocationSource: "automation", triggerDetail: "system", createdAt: new Date(Date.now() - 86_400_000 + 60_000 * -minute--), startedAt: new Date(),
        finishedAt: new Date(), contextSnapshot: { issueId: run.issueId }, ...turn });
      return run.runId;
    };
    const crash = { errorCode: "native_provider_process_crashed" };
    const old = await after([]), idle = (await waits("high")).runId, critical = await after([], {}, "critical");
    const failed = await after([crash, { errorCode: "adapter_failed" }]), stopped = await after([{ status: "cancelled", errorCode: "cancelled" }]);
    const quota = await after([{ errorCode: "provider_limit_wait" }]), done = await after([crash, { status: "succeeded" }]);
    const other = await after([{ ...crash, agentId: await agent() }]), unstarted = await after([{ ...crash, startedAt: null }]);
    const always = await after([crash, crash, crash]), lesser = await after([crash], {}, "medium");
    const crashed = await after([{ status: "succeeded" }, crash]), restarted = await after([crash, { status: "interrupted", errorCode: "process_lost" }]);
    const lost = await after([{ errorCode: "adapter_failed", resultJson: { nativeRunnerLost: { openCalls: 1 } } }]);
    const machine = await after([crash, crash, { status: "succeeded" }, { errorCode: "environment_provider_unavailable" }]);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "50");
    const waiting = await readRunsWaitingForSlot(db, { cutoff: null }), cut = [crashed, restarted, lost, machine];
    expect(waiting.filter(run => run.cutOff).map(run => run.id)).toEqual([lesser, ...cut]);
    expect(lineUpForSlots(waiting, new Set()).map(run => run.id))
      .toEqual([critical, ...cut, idle, old, failed, stopped, quota, done, other, unstarted, always, lesser]);
  }, 120_000);

  it("puts a cut-off run before an idle agent's first, never past a person's word or a higher priority", () => {
    const run = (id: string, agentId: string, o: object = {}) => ({ id, agentId, priority: "high", person: false, agentIdle: false, agentRoom: 1, cutOff: null, ...o });
    const line = (runs: object[]) => lineUpForSlots(runs as never, new Set()).map(entry => entry.id);
    expect(line([run("b", "busy"), run("i", "idle", { agentIdle: true }), run("x", "busy", { cutOff: true }), run("c", "busy", { priority: "critical" }), run("p", "busy", { person: true })]))
      .toEqual(["p", "c", "x", "i", "b"]);
    // Its cut-off run puts the idle agent to work, so its older one is not lifted, too.
    expect(line([run("b", "busy"), run("i1", "idle", { agentIdle: true }), run("i2", "idle", { agentIdle: true, cutOff: true })])).toEqual(["i2", "b", "i1"]);
    expect(line([run("b", "busy"), run("f", "full", { agentRoom: 0, cutOff: true })])).toEqual(["b", "f"]);
    expect(line([run("p1", "busy", { person: true }), run("p2", "busy", { person: true, cutOff: true })])).toEqual(["p1", "p2"]);
    // What was cut off comes back first, then what a reader of finished work has to read, then an idle agent's run.
    expect(line([run("b", "busy"), run("i", "idle", { agentIdle: true }), run("r", "reader", { readsFinishedWork: true }),
      run("c", "cut", { cutOff: true })])).toEqual(["c", "r", "i", "b"]);
  });

  async function blockedWaiters(root: string, priorities: Priority[]) {
    const tasks = await db.insert(issues).values(priorities.map(priority => ({
      companyId: company, title: "Waiting", status: "blocked", priority,
    }))).returning();
    await db.insert(issueRelations).values(tasks.map(task => ({
      companyId: company, issueId: root, relatedIssueId: task.id, type: "blocks" as const,
    })));
    return tasks;
  }

  it.each(["low", "medium"] as const)("withdraws the three-waiter lift when one %s waiter closes during a claim", async priority => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    const s = server(2), high = await waits("high"), low = await waits("low");
    const [closing] = await blockedWaiters(low.issueId, [priority, priority, priority]);
    const person = await waits("low", { asked: "issue_commented" });
    const order = async () => lineUpForSlots(await readRunsWaitingForSlot(db, { cutoff: null }), new Set()).map(run => run.id);
    expect(await order()).toEqual([person.runId, low.runId, high.runId]);
    const release = await held(tx => tx.execute(gate(person.agentId)));
    const drain = s.drain();
    try {
      await vi.waitFor(async () => {
        const [lock] = await db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and not granted`);
        expect(lock).toBeDefined();
      }, { timeout: 10_000 });
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, closing!.id));
      expect(await order()).toEqual([person.runId, high.runId, low.runId]);
    } finally {
      await release();
      await drain;
    }
    expect(s.started).toEqual([person.runId, high.runId]);
  });

  it("starts a blocker of one critical task before a blocker of three medium tasks, then high and medium", async () => {
    const s = dependencyServer(), medium = await waits("medium"), high = await waits("high");
    const many = await waits("medium"), one = await waits("medium");
    await blockedWaiters(many.issueId, ["medium", "medium", "medium"]);
    await blockedWaiters(one.issueId, ["critical"]);
    await s.drain();
    await s.endsTurn(one);
    await s.endsTurn(many);
    await s.endsTurn(high);
    expect(s.started).toEqual([one, many, high, medium].map(run => run.runId));
  });

  it("puts a task that three blocked ones wait for right behind the critical ones, whatever its own priority", async () => {
    const blocks = async (run: { issueId: string }, states: string[]) => {
      for (const status of states) {
        const [task] = await db.insert(issues).values({ companyId: company, title: "waits", status, priority: "low" }).returning();
        await db.insert(issueRelations).values({ companyId: company, issueId: run.issueId, relatedIssueId: task!.id, type: "blocks" });
      }
    };
    const high = await waits("high"), two = await waits("medium"), closed = await waits("medium"), chain = await waits("low");
    const holder = await waits("low"), critical = await waits("critical"), asked = await waits("low", { asked: "issue_commented" });
    await blocks(holder, ["blocked", "blocked", "blocked"]);
    // It blocks one task, that one the next, and the last one the first again: three wait for it.
    const links = await db.insert(issues).values([1, 2, 3].map(n => ({ companyId: company, title: `link ${n}`, status: "blocked", priority: "low" }))).returning();
    await db.insert(issueRelations).values([[chain.issueId, links[0]!.id], [links[0]!.id, links[1]!.id], [links[1]!.id, links[2]!.id], [links[2]!.id, links[0]!.id]]
      .map(([issueId, relatedIssueId]) => ({ companyId: company, issueId: issueId!, relatedIssueId: relatedIssueId!, type: "blocks" as const })));
    await blocks(two, ["blocked", "blocked"]);
    await blocks(closed, ["blocked", "blocked", "done", "cancelled", "in_progress"]);
    // One that is critical itself stays where it is, by its age.
    const both = await waits("critical");
    await blocks(both, ["blocked", "blocked", "blocked", "blocked"]);
    const s = server(9);
    expect((await readRunsWaitingForSlot(db, { cutoff: null })).filter(run => run.holdsMany).map(run => run.id)).toEqual([chain, holder, both].map(run => run.runId));
    await s.drain();
    expect(s.started).toEqual([asked, critical, both, chain, holder, high, two, closed].map(run => run.runId));
  }, 120_000);

  const reading = async (priority: Priority) =>
    waits(priority, { agentId: await agent({ role: "designer", metadata: { readsFinishedWork: true } }) });

  it("uses a finished-work reader of any role as a tie-breaker, behind people and higher priorities", async () => {
    const s = server(5);
    const older = await waits("medium"), read = await reading("medium"), nextRead = await reading("medium");
    const urgent = await waits("high"), asked = await waits("low", { asked: "issue_commented" });
    await s.drain();
    expect(s.started).toEqual([asked, urgent, read, nextRead, older].map(run => run.runId));
  });

  it("keeps the longest wait's place even with several finished-work readers", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    const s = server(2), oldest = await waits("high"), first = await reading("high");
    await reading("high");
    await s.drain();
    expect(s.started).toEqual([first.runId, oldest.runId]);
  });

  it("keeps age order without a boolean finished-work reader mark", async () => {
    const s = server(3), older = await waits("medium");
    const off = await waits("medium", { agentId: await agent({ metadata: { readsFinishedWork: false } }) });
    const text = await waits("medium", { agentId: await agent({ metadata: { readsFinishedWork: "true" } }) });
    await s.drain();
    expect(s.started).toEqual([older.runId, off.runId, text.runId]);
  });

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
    const asked = () => s.deps.getAgent.mock.calls.filter(([id]) => id === overBudget.agentId || id === refused.agentId).length;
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

  it.each([
    ["a fresh high ahead of low", "low", "high", 1],
    ["an hour-old high ahead of medium", "medium", "high", 61],
    ["a fresh high ahead of medium", "medium", "high", 1],
    ["medium ahead of low without a high", "low", "medium", 1],
  ] as const)("gives the age slot to %s", async (_name, earlier, priority, age) => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "1");
    const worker = await controller("1"), old = await waits(earlier);
    minutes = age;
    const best = await waits(priority);
    await waits(priority);
    await worker.send([{ companyId: company, agentId: old.agentId }]);
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.status, "running"))).toEqual([{ id: best.runId }]);
  }, 120_000);

  it("honors people and both dependency lifts on successive age slots", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "1");
    const worker = await controller("1"), old = await waits("low"), high = await waits("high");
    const many = await waits("low"), one = await waits("medium"), person = await waits("low", { asked: "issue_commented" });
    await blockedWaiters(many.issueId, ["medium", "medium", "medium"]);
    await blockedWaiters(one.issueId, ["critical"]);
    const starts = [];
    for (let i = 0; i < 5; i++) {
      await worker.send([{ companyId: company, agentId: old.agentId }]);
      const [started] = await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(eq(heartbeatRuns.status, "running")).returning({ id: heartbeatRuns.id });
      starts.push(started?.id);
    }
    expect(starts).toEqual([person, one, many, high, old].map(run => run.runId));
  }, 120_000);

  it("checks only the oldest of the best rank for a stall on the age slot", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const low = await waits("low"), agentId = low.agentId;
    const blocker = await waits("medium", { agentId });
    await blockedWaiters(blocker.issueId, ["high"]);
    await waits("high", { agentId });
    for (let n = 0; n < 6; n++) {
      await waits("low", { agentId, run: { status: "succeeded", createdAt: new Date(), startedAt: new Date(), finishedAt: new Date() } });
    }
    const stalled = () => db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()));
    expect(await stalled()).toEqual([{ id: blocker.runId }]);
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "off");
    expect(await stalled()).toEqual([{ id: low.runId }]);
  });

  it("takes the oldest of 899 inherited critical starts on the age slot without probing every row", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "1");
    const s = server(2), old = await waits("low"), owner = await waitingBatch(899, "medium");
    await sharedChain(899, 500);
    const [first] = await db.execute<{ id: string }>(sql`select id from heartbeat_runs where agent_id = ${owner} order by created_at limit 1`);
    let walks = 0;
    (db as unknown as { session: { logger: object } }).session.logger = {
      logQuery: (query: string) => { if (query.includes("with recursive reached")) walks++; },
    };
    const start = performance.now();
    await s.drain();
    process.stdout.write(`900 queued, age slot: ${Math.round(performance.now() - start)} ms; dependency walks: ${walks}\n`);
    expect(s.started).toEqual([first!.id, old.runId]);
    expect(walks).toBe(2);
  }, 120_000);

  it.each(["finished-work readers", "what persons ask for"])(
    "gives every tenth place to the oldest at the best rank while %s keep coming", async others => {
      const [first] = await works(1), s = server(1);
      await waits("critical", { agentId: await agent({ status: "paused" }) });
      await waits("low");
      const high = await waits("high"), nextHigh = await waits("high");
      let last = first!.id;
      for (let n = 0; n < 20; n++) {
        if (others.startsWith("what")) await waits("low", { asked: "issue_commented" });
        else await reading("high");
        await s.ends(last);
        await s.drain();
        last = s.started.at(-1)!;
        expect(s.started).toHaveLength(n + 1);
      }
      expect([s.started.indexOf(high.runId), s.started.indexOf(nextHigh.runId)]).toEqual(others.startsWith("what") ? [-1, -1] : [9, 19]);
    }, 180_000);

  type Run = { agentId: string; issueId: string; runId: string };
  /** A request that hangs on a run: `own`, the run was made for it; else it joined the run while that waited. */
  async function request(run: Run, by: string, o: { own?: boolean; type?: "agent" | "system"; payload?: object } = {}) {
    const [row] = await db.insert(agentWakeupRequests).values({ companyId: company, agentId: run.agentId, source: "automation", status: o.own ? "queued" : "coalesced",
      runId: run.runId, requestedByActorType: o.type ?? "user", requestedByActorId: by, payload: { issueId: run.issueId, ...o.payload } }).returning();
    if (o.own) await db.update(heartbeatRuns).set({ wakeupRequestId: row!.id }).where(eq(heartbeatRuns.id, run.runId));
  }
  /** The run that this one goes on with has ended; `by` asked for it. */
  async function before(run: Run, by?: string) {
    const [ended] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: run.agentId, issueId: run.issueId, status: "succeeded", invocationSource: "automation",
      triggerDetail: "system", startedAt: new Date(), finishedAt: new Date(), createdAt: new Date(Date.now() - 60_000 * 700), contextSnapshot: { issueId: run.issueId } }).returning();
    if (by) await request({ ...run, runId: ended!.id }, by, { own: true });
    return ended!.id;
  }
  const retryOf = (runId: string, retryOfRunId: string) => db.update(heartbeatRuns).set({ retryOfRunId }).where(eq(heartbeatRuns.id, runId));
  const lists = (serviceAccountUserIds: string[]) => db.update(companies).set({ serviceAccountUserIds }).where(eq(companies.id, company));

  const asks: Record<string, (run: Run, by: string) => Promise<unknown>> = {
    "asks for it": (run, by) => request(run, by, { own: true }),
    "says something while it waits": (run, by) => request(run, by),
    // A turn that was cut, that failed or that says it is not finished: the server writes the run before on the next one.
    "asked for the turn that goes on": async (run, by) => retryOf(run.runId, await before(run, by)),
    "asked for the turn that was paused": async (run, by) => request(run, "system", { own: true, type: "system", payload: { interruptedRunId: await before(run, by) } }),
    "asked for the turn that ended without a result": async (run, by) => request(run, "heartbeat", { own: true, type: "system", payload: { sourceRunId: await before(run, by) } }),
  };
  it.each(Object.keys(asks))("starts a medium task before the critical ones when a person %s, and not for an account on the company's list", async how => {
    const [busy] = await works(1), s = server(1), critical = [await waits("critical"), await waits("critical")];
    const its = await waits("medium"), hers = await waits("medium");
    await asks[how]!(its, account);
    await asks[how]!(hers, user);
    await lists([account, "somebody-who-left"]);
    let last = busy!.id;
    for (let n = 0; n < 4; n++) {
      // An empty list means what it always has: every user is a person.
      if (n === 2) await lists([]);
      await s.ends(last);
      await s.drain();
      last = s.started.at(-1)!;
    }
    expect(s.started).toEqual([hers, critical[0]!, its, critical[1]!].map(run => run.runId));
  }, 120_000);

  it("keeps a turn hers when it is cut twice, and makes no later turn on her task hers", async () => {
    const [busy] = await works(1), s = server(1), critical = await waits("critical"), hers = await waits("medium"), later = await waits("medium");
    const first = await before(hers, user), second = await before(hers);
    await retryOf(second, first);
    await retryOf(hers.runId, second);
    await before(later, user);
    let last = busy!.id;
    for (let n = 0; n < 3; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
    expect(s.started).toEqual([hers, critical, later].map(run => run.runId));
  }, 120_000);

  it.each([
    ["an agent by the note of a message from outside", "agent", "issue_assigned", () => ({ mutation: "chat_message_received" })],
    ["an agent by the reason of a message from outside", "agent", "External chat message received", () => ({})],
    ["an agent by the reason of a Retry", "agent", "task_retry", () => ({})],
    ["an agent that names a person's turn", "agent", "issue_assigned", (hers: string) => ({ interruptedRunId: hers, sourceRunId: hers, retryOfRunId: hers, parentRunId: hers })],
    ["the automatic review of a pushed change", "system", "External chat message received", () => ({ mutation: "chat_message_received" })],
  ] as const)("gives no person's rank to %s, nor to the turn that goes on with it", async (_who, type, reason, note) => {
    const [busy] = await works(1), s = server(1), critical = [await waits("critical"), await waits("critical")];
    const wakes = async () => {
      const agentId = await agent();
      const [task] = await db.insert(issues).values({ companyId: company, title: "Woken", status: "todo", priority: "low", assigneeAgentId: agentId }).returning();
      const hers = await before({ agentId, issueId: task!.id, runId: "" }, user);
      await s.queue.enqueueWakeup(agentId, { source: "automation", triggerDetail: "system", reason, requestedByActorType: type, requestedByActorId: agentId,
        payload: { issueId: task!.id, ...note(hers) }, contextSnapshot: { issueId: task!.id } });
      await s.settle();
      return (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "queued"))))[0]!.id;
    };
    const own = await wakes(), cut = await wakes(), goesOn = await waits("low");
    await s.ends(cut);
    await retryOf(goesOn.runId, cut);
    let last = busy!.id;
    for (let n = 0; n < 4; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
    expect(s.started).toEqual([critical[0]!.runId, critical[1]!.runId, goesOn.runId, own]);
  }, 120_000);

  it.each(["hers", "an account's on the company's list", "one she took back", "one from before the request"])(
    "looks for a person's comment in a run that an agent's saved comment has started: %s", async whose => {
      const [busy] = await works(1), s = server(1), critical = await waits("critical"), run = await waits("medium"), asked = new Date(Date.now() - 60_000);
      const [own] = await db.insert(agentWakeupRequests).values({ companyId: company, agentId: run.agentId, source: "automation", status: "queued", runId: run.runId,
        requestedByActorType: "agent", requestedByActorId: critical.agentId, requestedAt: asked, payload: { issueId: run.issueId } }).returning();
      const [said] = await db.insert(issueComments).values({ companyId: company, issueId: run.issueId, authorType: "user", body: "And April, please.",
        authorUserId: whose.startsWith("an account") ? account : user, deletedAt: whose.startsWith("one she") ? new Date() : null,
        createdAt: new Date(asked.getTime() + (whose.startsWith("one from") ? -1_000 : 1_000)) }).returning();
      await lists([account]);
      await db.update(heartbeatRuns).set({ wakeupRequestId: own!.id, contextSnapshot: { issueId: run.issueId, taskId: run.issueId, wakeReason: "issue_commented",
        wakeCommentIds: [randomUUID(), said!.id] } }).where(eq(heartbeatRuns.id, run.runId));
      await s.ends(busy!.id);
      await s.drain();
      expect(s.started).toEqual([whose === "hers" ? run.runId : critical.runId]);
    }, 120_000);

  it.each(["an agent said it", "she took it back"])("gives no rank for a word that joined the run when %s", async why => {
    const [busy] = await works(1), s = server(1), low = await waits("low"), critical = await waits("critical");
    if (why.startsWith("an agent")) await request(low, critical.agentId, { type: "agent" });
    else {
      const [word] = await db.insert(issueComments).values({ companyId: company, issueId: low.issueId, authorType: "user", authorUserId: user, body: "Please", deletedAt: new Date() }).returning();
      await request(low, user, { payload: { commentId: word!.id } });
    }
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId]);
  }, 120_000);

  it.each([["the automatic review of her pushed change", { githubAutomatic: { context: {} } }, false], ["an issue she opened", { githubIssue: { context: {} } }, false],
    ["a review she asked for herself", { githubAutomatic: { context: {} }, githubManual: {} }, true], ["a message of hers", {}, true]] as const)(
    "knows by the record of what came from outside whether a person asked: %s", async (_what, normalizedEvent, hers) => {
      const run = await waits("low", { asked: "External chat message received" }), endpointId = randomUUID(), id = randomUUID();
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, run.agentId));
      await db.transaction(async tx => {
        // Only the record is read; the connection behind it is left out.
        await tx.execute(sql`set local session_replication_role = replica`);
        await tx.insert(chatDeliveries).values({ id, companyId: company, endpointId, providerEventId: id, deduplicationKey: id, eventKind: "message", normalizedEvent, state: "processed" });
        await tx.insert(chatActions).values({ id: wake!.id, companyId: company, endpointId, deliveryId: id, kind: "inbound_wakeup", providerActionId: id, status: "processed" });
      });
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
      expect(await readRunsWaitingForSlot(db, { cutoff: null })).toMatchObject([{ id: run.runId, person: hers }]);
    }, 120_000);

  /** A request that is saved behind the run that waits on the task. */
  async function savedBehind(run: Run, by = user, o: { payload?: object; row?: Partial<typeof agentWakeupRequests.$inferInsert> } = {}) {
    await db.update(issues).set({ executionRunId: run.runId }).where(eq(issues.id, run.issueId));
    await db.insert(agentWakeupRequests).values({ companyId: company, agentId: run.agentId, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: by,
      payload: { issueId: run.issueId, mutation: "interaction", interactionStatus: "answered", ...o.payload }, ...o.row });
  }
  const comment = (wakeReason: string) => ({ mutation: "comment", _paperclipWakeContext: { wakeReason } });

  it.each([["answers a question", "ask_user_questions", "answered", user], ["accepts a confirmation", "request_confirmation", "accepted", user],
    ["rejects a confirmation", "request_confirmation", "rejected", user], ["answers a question on a colleague's task", "ask_user_questions", "answered", colleague]] as const)(
    "starts a medium task that waits next when a person %s on it, while critical and high ones keep coming", async (_what, kind, status, by) => {
      const [busy] = await works(1), s = server(1), first = await waits("critical");
      const hers = await waits("medium", { issue: { createdByUserId: user, responsibleUserId: user } });
      const [card] = await db.insert(issueThreadInteractions).values({ companyId: company, issueId: hers.issueId, createdByAgentId: hers.agentId, kind, status,
        resolvedByUserId: by, resolvedAt: new Date(), payload: { version: 1, prompt: "Go on?", questions: [] } as never }).returning();
      const answer = { issueId: hers.issueId, interactionId: card!.id, interactionKind: kind, interactionStatus: status };
      await s.queue.enqueueWakeup(hers.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
        requestedByActorId: by, idempotencyKey: `interaction:${card!.id}:${status}`, payload: { ...answer, mutation: "interaction" },
        contextSnapshot: { ...answer, taskId: hers.issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" } });
      await s.settle();
      // The server's own door saves it behind the run that waits; it joins no run.
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, hers.agentId)))
        .toMatchObject([{ status: "deferred_issue_execution", runId: null, requestedByActorType: "user", requestedByActorId: by }]);
      let last = busy!.id;
      for (const next of ["high", "critical"] as const) { await waits(next); await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
      expect(s.started).toEqual([hers.runId, first.runId]);
    }, 120_000);

  it.each(["she took one of two answers back", "the turn she answered in was cut", "she names another agent in a comment"])(
    "starts the waiting task next also when %s", async why => {
      const [busy] = await works(1), s = server(1), critical = await waits("critical"), hers = await waits("medium");
      if (why.startsWith("she took")) await savedBehind(hers, user, { row: { status: "cancelled" } });
      await savedBehind(hers, user, why.startsWith("she names") ? { payload: comment("issue_comment_mentioned"), row: { agentId: await agent() } } : {});
      if (why.startsWith("the turn")) await db.update(issues).set({ executionRunId: await before(hers) }).where(eq(issues.id, hers.issueId));
      let last = busy!.id;
      for (let n = 0; n < 2; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
      expect(s.started).toEqual([hers.runId, critical.runId]);
    }, 120_000);

  it("gives her rank to the one of two waiting runs that holds the task, and to the other when that has ended", async () => {
    const [busy] = await works(1), s = server(1), critical = await waits("critical"), holds = await waits("medium");
    const [other] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: holds.agentId, issueId: holds.issueId, status: "queued", invocationSource: "automation",
      triggerDetail: "system", createdAt: new Date(), contextSnapshot: { issueId: holds.issueId, taskId: holds.issueId, wakeReason: "issue_assigned" } }).returning();
    await savedBehind(holds);
    const hers: string[][] = [];
    let last = busy!.id;
    for (let n = 0; n < 3; n++) {
      await s.ends(last);
      // Only now: while every place is taken, the line reads as empty.
      hers.push((await readRunsWaitingForSlot(db, { cutoff: null })).filter(run => run.person).map(run => run.id));
      await s.drain();
      last = s.started.at(-1)!;
    }
    expect(s.started).toEqual([holds.runId, other!.id, critical.runId]);
    expect(hers).toEqual([[holds.runId], [other!.id], []]);
  }, 120_000);

  it.each(["a service account answered", "an agent asked", "the system asked", "she deleted her comment", "she took her answer back", "the task is closed",
    "the agent it is for is paused", "it waits for a hold", "her comment is for an agent that no longer has the task", "another run is at work on the task"])(
    "leaves a waiting task its own priority when %s", async why => {
      const [busy, atWork] = await works(2), s = server(2), low = await waits("low"), critical = await waits("critical");
      const says = (start: string) => why.startsWith(start);
      await lists([account]);
      const [word] = await db.insert(issueComments).values({ companyId: company, issueId: low.issueId, authorType: "user", authorUserId: user, body: "Please",
        deletedAt: says("she deleted") ? new Date() : null }).returning();
      await savedBehind(low, says("a service") ? account : user, {
        payload: says("she deleted") ? { ...comment("issue_commented"), commentId: word!.id } : says("her comment") ? comment("issue_commented")
          : says("it waits") ? { executionWait: { reason: "budget.blocked" } } : {},
        row: { ...(says("an agent") ? { requestedByActorType: "agent" } : says("the system") ? { requestedByActorType: "system" } : {}),
          ...(says("she took") ? { status: "cancelled" } : {}), ...(says("the agent") ? { agentId: await agent({ status: "paused" }) } : {}),
          ...(says("her comment") ? { agentId: await agent() } : {}) } });
      if (says("the task")) await db.update(issues).set({ status: "done" }).where(eq(issues.id, low.issueId));
      if (says("another run")) await db.update(issues).set({ executionRunId: atWork!.id }).where(eq(issues.id, low.issueId));
      await s.ends(busy!.id);
      await s.drain();
      expect(s.started).toEqual([critical.runId]);
    }, 120_000);

  it("starts the task a person's answer waits behind among the first on two servers", async () => {
    const servers = await Promise.all([controller("1", "2"), controller("1", "2")]), critical = [await waits("critical"), await waits("critical"), await waits("critical")];
    const hers = await waits("medium");
    await savedBehind(hers);
    await Promise.all(servers.map(one => one.send([{ companyId: company, agentId: critical[0]!.agentId }])));
    const now = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"));
    expect(now).toHaveLength(2);
    expect(now.map(run => run.id)).toContain(hers.runId);
  }, 120_000);

  it("asks nothing about saved answers without the setting, and goes to the longest wait", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "");
    const pool = createDb(database.connectionString, { maxConnections: 4 }), asked: string[] = [];
    (pool as unknown as { session: { logger: object } }).session.logger = { logQuery: (query: string) => { if (query.includes("with recursive turn")) asked.push(query); } };
    const [busy] = await works(1), s = server(1, pool), oldest = await waits("low"), hers = await waits("medium");
    await savedBehind(hers);
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([oldest.runId]);
    expect(asked).toEqual([]);
    await pool.$client.end();
  }, 120_000);

  it("asks for a person's turn again at every free place while the run before it still settles", async () => {
    const busy = await works(2), s = server(2), hers = await waits("medium", { asked: "issue_commented" }), critical = [await waits("critical"), await waits("critical")];
    s.deps.budgets.getInvocationBlock.mockResolvedValueOnce({ scopeType: "agent", scopeId: hers.agentId, scopeName: "", reason: "settling" } as never);
    for (const run of busy) { await s.ends(run.id); await s.drain(); }
    expect(s.started).toEqual([critical[0]!.runId, hers.runId]);
  }, 120_000);

  it("starts her message to an agent at work when its turn ends, before what others asked of other agents", async () => {
    const [turn] = await works(1), s = server(1), older = await waits("critical", { asked: "issue_commented" });
    const hers = await waits("low", { agentId: turn!.agentId, asked: "issue_commented" });
    await s.endsTurn(turn!);
    expect(s.started).toEqual([hers.runId]);
    await s.endsTurn(hers);
    expect(s.started).toEqual([hers.runId, older.runId]);
  }, 120_000);

  it("gives the next one its place when a more important start hangs", async () => {
    const [busy] = await works(2), critical = await waits("critical"), medium = await waits("medium"), s = server(2);
    let answer!: (block: null) => void;
    const hangs = new Promise<null>(resolve => { answer = resolve; });
    s.deps.budgets.getInvocationBlock.mockImplementation((_company, agentId) => agentId === critical.agentId ? hangs : Promise.resolve(null));
    await s.ends(busy!.id);
    const drained = s.drain();
    try {
      await vi.waitFor(() => expect(s.started).toEqual([medium.runId]), { timeout: 10_000, interval: 100 });
    } finally { answer(null); await drained; }
    // It answers at last, finds no place, and is still the first in line.
    await waits("high");
    await s.ends(medium.runId);
    await s.drain();
    expect(s.started).toEqual([medium.runId, critical.runId]);
  }, 120_000);

  it("asks for the most important one again when somebody's short step is in its way at the last moment", async () => {
    const [busy] = await works(1), critical = await waits("critical", { asked: "issue_commented" }), s = server(1);
    await waits("medium");
    const other = createDb(database.connectionString, { maxConnections: 1 });
    let step: Promise<unknown> | undefined;
    s.deps.options.beforeChatControlRecoveryCheck = () => step ? Promise.resolve() : new Promise<void>(locked => {
      step = other.transaction(async tx => {
        await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, critical.agentId)).for("update");
        locked();
        await tx.execute(sql`select pg_sleep(0.4)`);
      });
    });
    try {
      await s.ends(busy!.id);
      await s.drain();
      expect(s.started).toEqual([critical.runId]);
    } finally { await step; await other.$client.end(); }
  }, 120_000);

  it("counts a start that answers late, so that the longest wait keeps its turn when every start is slow", async () => {
    const [busy] = await works(1), critical = await waits("critical"), s = server(1);
    let answer!: (block: null) => void;
    s.deps.budgets.getInvocationBlock.mockReturnValueOnce(new Promise<null>(resolve => { answer = resolve; }));
    await s.ends(busy!.id);
    const drained = s.queue.resumeQueuedRunsAfterDrain();
    try {
      await drained;
      expect(s.started).toEqual([]);
    } finally { answer(null); await s.settle(); }
    await vi.waitFor(() => expect([...runSlotMemory(db).given]).toEqual([critical.runId]), { timeout: 10_000, interval: 50 });
    expect(s.started).toEqual([critical.runId]);
  }, 120_000);

  it.each([["are held by others", 12, 10], ["are held at their agents", 12, 10], ["hang all the same", 12, 10], ["are held by others", 45, 40],
    ["hang all the same", 45, 40]] as const)(
    "leaves the server its connections when starts %s, however often it looks (%i starts, %i connections)", async (why, starts, connections) => {
    const pool = createDb(database.connectionString, { maxConnections: connections }), other = createDb(database.connectionString, { maxConnections: 1 });
    const stuck: Awaited<ReturnType<typeof waits>>[] = [], s = server(60, pool);
    for (let n = 0; n < starts; n++) stuck.push(await waits("critical"));
    const medium = await waits("medium");
    let locked!: () => void, letGo!: () => void;
    const holds = new Promise<void>(resolve => { locked = resolve; }), released = new Promise<void>(resolve => { letGo = resolve; });
    const lock = other.transaction(async tx => {
      if (why === "are held by others") await tx.select({ id: issues.id }).from(issues).where(inArray(issues.id, stuck.map(run => run.issueId))).for("update");
      else for (const { agentId } of stuck) await tx.execute(why.startsWith("hang") ? gate(agentId)
        : sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:external-admission:${company}:${agentId}`}, 0))`);
      locked();
      await released;
    });
    await holds;
    const later = (ms: number) => new Promise<boolean>(resolve => { setTimeout(resolve, ms, false); }), quick: boolean[] = [];
    try {
      let over = false;
      const look = () => s.queue.resumeQueuedRunsAfterDrain();
      // The count is the server's, not one look's: two at once, then one after the other.
      const drained = Promise.all([look(), look()]).then(look).then(look).then(look).finally(() => { over = true; });
      do {
        // What any page does meanwhile.
        quick.push(await Promise.race([pool.execute(sql`select 1`).then(() => true), later(1_000)]));
        await later(100);
      } while (!over);
      await drained;
      expect(quick.filter(read => !read)).toEqual([]);
      expect(s.started).toEqual(why.startsWith("are held") ? [medium.runId] : []);
    } finally { letGo(); await lock; await other.$client.end(); }
    await vi.waitFor(async () => { await s.drain(); expect([...s.started].sort()).toEqual([...stuck, medium].map(run => run.runId).sort()); }, { timeout: 60_000, interval: 500 });
    await s.settle();
    await pool.$client.end();
  }, 180_000);

  /** Holds locks in a transaction of somebody else until `letGo`. */
  async function held(lock: (tx: Pick<Db, "execute">) => Promise<unknown>) {
    const other = createDb(database.connectionString, { maxConnections: 1 });
    let locked!: () => void, release!: () => void;
    const holds = new Promise<void>(resolve => { locked = resolve; }), released = new Promise<void>(resolve => { release = resolve; });
    const step = other.transaction(async tx => { await lock(tx); locked(); await released; });
    await holds;
    return async () => { release(); await step; await other.$client.end(); };
  }

  it("starts a person's own chat at once while the line waits for a start that hangs", async () => {
    const critical = await waits("critical"), s = server(5), letGo = await held(tx => tx.execute(gate(critical.agentId)));
    try {
      const looked = s.queue.resumeQueuedRunsAfterDrain(), assistant = await agent();
      const chat = await waits("low", { agentId: assistant, issue: { conversationAgentId: assistant, conversationUserId: user, conversationState: "active" } });
      await s.queue.startNextQueuedRunForAgent(assistant);
      await vi.waitFor(() => expect(s.started).toEqual([chat.runId]), { timeout: 1_500, interval: 20 });
      await looked;
    } finally { await letGo(); await s.settle(); }
  }, 120_000);

  it.each([["four other starts hang", 6], ["the line waits for tasks that others hold", 12]] as const)(
    "starts what a person asks for at once while %s, and only hers", async (why, count) => {
      const pool = createDb(database.connectionString, { maxConnections: 20 }), s = server(30, pool), stuck: Run[] = [];
      for (let n = 0; n < count; n++) stuck.push(await waits("critical"));
      const letGo = await held(async tx => {
        if (why.startsWith("the line")) await tx.execute(sql`select 1 from issues where id in (${sql.join(stuck.map(run => sql`${run.issueId}`), sql`, `)}) for update`);
        else for (const { agentId } of stuck) await tx.execute(gate(agentId));
      });
      const later = (ms: number) => new Promise(resolve => { setTimeout(resolve, ms); });
      try {
        await lists([account]);
        for (const { agentId } of stuck) void s.queue.startNextQueuedRunForAgent(agentId);
        if (why.startsWith("four")) await vi.waitFor(() => expect(runSlotMemory(pool).open.size).toBe(4), { timeout: 10_000, interval: 50 });
        else await later(300);
        // An account's own request and an agent's wait for the line.
        const others = [await waits("low"), await waits("low")], hers = await waits("low", { asked: "issue_commented" });
        await request(others[0]!, account, { own: true });
        await request(others[1]!, others[0]!.agentId, { own: true, type: "agent" });
        for (const { agentId } of [...others, hers]) void s.queue.startNextQueuedRunForAgent(agentId);
        await vi.waitFor(() => expect(s.started).toContain(hers.runId), { timeout: 1_500, interval: 20 });
        await later(500);
        expect(s.started).toEqual([hers.runId]);
        expect([...runSlotMemory(pool).given]).toEqual([hers.runId]);
      } finally { await letGo(); await s.settle(); await pool.$client.end(); }
    }, 120_000);

  it("comes back by itself to what a person asked for when somebody held her task for longer than the line waits", async () => {
    const hers = await waits("low", { asked: "issue_commented" }), s = server(3);
    const letGo = await held(tx => tx.execute(sql`select 1 from issues where id = ${hers.issueId} for update`));
    await s.queue.startNextQueuedRunForAgent(hers.agentId);
    await s.settle();
    expect(s.started).toEqual([]);
    await letGo();
    // Nothing else happens on this server.
    await vi.waitFor(() => expect(s.started).toEqual([hers.runId]), { timeout: 15_000, interval: 50 });
  }, 120_000);

  it("shares one look among all who ask while another is at work, and gives the next place by the line as it is then", async () => {
    const pool = createDb(database.connectionString, { maxConnections: 4 }), s = server(6, pool), reads: string[] = [];
    (pool as unknown as { session: { logger: object } }).session.logger = { logQuery: (query: string) => { if (query.includes("with recursive turn") && query.includes('"issues"."priority"')) reads.push(query); } };
    for (let n = 0; n < 12; n++) await waits("critical");
    let hers = "";
    s.deps.executeRun.mockImplementation(async id => {
      if (s.started.push(id) > 1) return;
      const run = await waits("low", { asked: "issue_commented" });
      hers = run.runId;
      for (let n = 0; n < 10; n++) void s.queue.startNextQueuedRunForAgent(run.agentId);
    });
    await s.drain();
    expect(s.started).toHaveLength(6);
    expect(s.started.slice(0, 4)).toContain(hers);
    expect(reads.length).toBeLessThanOrEqual(4);
    await pool.$client.end();
  }, 120_000);

  it("waits for the most important one while another server looks at its agent", async () => {
    const [busy] = await works(1), critical = await waits("critical"), s = server(1), other = createDb(database.connectionString, { maxConnections: 1 });
    await waits("low");
    registerAgentDispatchDb(db);
    try {
      let locked!: () => void;
      const holds = new Promise<void>(resolve => { locked = resolve; });
      const pass = other.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${agentDispatchLockKey(critical.agentId)}, 0))`);
        locked();
        await tx.execute(sql`select pg_sleep(0.4)`);
      });
      await holds;
      await s.ends(busy!.id);
      await s.drain();
      await pass;
      expect(s.started).toEqual([critical.runId]);
    } finally { await other.$client.end(); }
  }, 120_000);

  it("never moves low ahead of a ready high after twenty refused claims", async () => {
    const s = server(1);
    for (let n = 0; n < 20; n++) await waits("high");
    minutes = 10;
    await waits("low");
    const ready = await waits("high");
    // Reject the first twenty claims at the write, not at the budget preflight.
    await db.execute(sql`alter table heartbeat_runs add constraint refuse_old_claim
      check (status <> 'running' or created_at > now() - interval '8 hours')`);
    try {
      await s.drain();
      expect(s.started).toEqual([ready.runId]);
    } finally {
      await db.execute(sql`alter table heartbeat_runs drop constraint refuse_old_claim`);
    }
  }, 120_000);

  it("passes over many that cannot start without trying each one", async () => {
    const [busy] = await works(1), s = server(1), stopped = new Set<string>();
    for (let n = 0; n < 60; n++) stopped.add((await waits("critical")).agentId);
    const medium = await waits("medium");
    s.deps.budgets.getInvocationBlock.mockImplementation(async (_company, agentId) => stopped.has(agentId!)
      ? { scopeType: "agent", scopeId: agentId, scopeName: "", reason: "settling" } as never : null);
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId]);
    expect(s.deps.getAgent.mock.calls.filter(([id]) => stopped.has(id)).length).toBeLessThan(5);
  }, 120_000);

  it.each([1, 3])("keeps the order when four servers look at the line at once and many places are free (%i critical ones an agent)", async each => {
    const critical: string[] = [];
    for (let n = 0; n < 45; n++) {
      const agentId = await agent();
      for (let own = 0; own < each; own++) critical.push((await waits("critical", { agentId })).runId);
    }
    for (let n = 0; n < 20; n++) await waits("medium");
    const pools = Array.from({ length: 4 }, () => createDb(database.connectionString, { maxConnections: 4 })), servers = pools.map(pool => server(40, pool));
    try {
      await Promise.all(servers.map(s => s.drain()));
      const started = servers.flatMap(s => s.started);
      expect(started).toHaveLength(40);
      expect(started.filter(id => !critical.includes(id))).toEqual([]);
    } finally { for (const pool of pools) await pool.$client.end(); }
  }, 120_000);

  it("never lets a task go before what a person asked for because many others' requests cannot start", async () => {
    const [busy] = await works(1), s = server(1), stopped = new Set<string>();
    for (let n = 0; n < 21; n++) stopped.add((await waits("low", { asked: "issue_commented" })).agentId);
    const hers = await waits("low", { asked: "issue_commented" });
    await waits("critical");
    s.deps.budgets.getInvocationBlock.mockImplementation(async (_company, agentId) => {
      if (stopped.has(agentId!)) throw new Error("claim failed");
      return null;
    });
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([hers.runId]);
  }, 120_000);

  it("gives one place to the longest wait, not two, when two looks at the line meet at its turn", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    const busy = await works(3), oldest = [await waits("high"), await waits("high")], s = server(3);
    for (let n = 0; n < 4; n++) await reading("high");
    await s.ends(busy[0]!.id);
    await s.drain();
    await Promise.all([s.ends(busy[1]!.id), s.ends(busy[2]!.id)]);
    await Promise.all([s.drain(), s.drain()]);
    expect(s.started).toHaveLength(3);
    expect(s.started.filter(id => oldest.some(run => run.runId === id))).toEqual([oldest[0]!.runId]);
  }, 120_000);

  it("stops nobody when there are fewer places than runs at work, and gives the next place to the first in line", async () => {
    const busy = await works(7), low = await waits("low"), critical = await waits("critical"), s = server(5);
    for (const [n, run] of busy.entries()) {
      await s.endsTurn(run);
      expect(s.started).toEqual([critical.runId, low.runId].slice(0, Math.max(0, n - 1)));
    }
    expect(await db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"))).toBe(2);
  }, 120_000);

  it("gives no further place once the server shuts down", async () => {
    const busy = await works(2), critical = await waits("critical"), s = server(2);
    await waits("high");
    s.deps.executeRun.mockImplementation(async id => { s.started.push(id); s.at.closed = true; });
    for (const run of busy) await s.ends(run.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId]);
  }, 120_000);

  it.each(["10", ""])("promises no place in line that another agent's task can take (setting '%s')", async value => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", value);
    const [turn] = await works(1), waiting = await waits("medium", { agentId: turn!.agentId }), critical = await waits("critical");
    await db.update(agents).set({ name: "Robin" }).where(eq(agents.id, turn!.agentId));
    const page = (await executionProjectionsForRuns(db, company, [waiting.runId])).get(waiting.runId)!;
    expect(page.label).toBe("Waiting for Robin");
    // The server with the page has the setting; the limit of places may stand on the servers that start runs alone.
    const s = server(1);
    await s.endsTurn(turn!);
    if (value) {
      expect(s.started).toEqual([critical.runId]);
      expect(page.agentQueue).toBeUndefined();
      expect(page.nextAction).toBe("Robin is running 1 of 1 tasks at once. This task waits for its turn.");
    } else {
      expect(s.started).toEqual([waiting.runId]);
      expect(page.agentQueue).toMatchObject({ position: 1, queuedCount: 1 });
      expect(page.nextAction).toBe("Robin is running 1 of 1 tasks at once. This task is 1 of 1 in line and starts automatically when a slot frees.");
    }
  }, 120_000);

  it("still replaces a stuck run when the setting is on and nothing limits the places", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", undefined);
    const agentId = await agent(), low = await waits("low", { agentId });
    await db.insert(heartbeatRuns).values(Array.from({ length: 6 }, () => ({ companyId: company, agentId, status: "succeeded" as const,
      invocationSource: "automation" as const, startedAt: new Date(), finishedAt: new Date() })));
    const stalled = async () => (await db.select({ is: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, low.runId)))[0]!.is;
    expect(await stalled()).toBe(true);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "4");
    expect(await stalled()).toBe(false);
  }, 120_000);

  it("starts by priority after a restart, first the agents that nothing has to be taken up for", async () => {
    const [busy] = await works(1), s = server(2);
    const medium = await waits("medium"), critical = await waits("critical"), cut = await waits("critical", { run: { retryOfRunId: busy!.id } });
    expect(await s.queue.resumeFreshQueuedRunsAtStartup()).toEqual({ agents: 2 });
    await s.settle();
    expect(s.started).toEqual([critical.runId]);
    for (const next of [cut, medium]) {
      await s.ends(s.started.at(-1)!);
      await s.drain();
      expect(s.started.at(-1)).toBe(next.runId);
    }
  }, 120_000);

  it.each(["", "off", "true", "0"])("goes to the longest wait and to the agent's own next task with the setting at '%s'", async value => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", value);
    const warned = vi.spyOn(logger, "warn");
    const [turn, busy] = await works(2), s = server(2);
    const medium = await waits("medium"), next = await waits("medium", { agentId: turn!.agentId });
    await waits("critical");
    await s.endsTurn(turn!);
    expect(s.started).toEqual([next.runId]);
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([next.runId, medium.runId]);
    // A wrong value says so in the log, once.
    expect(warned.mock.calls.filter(call => String(call[0]).includes("PAPERCLIP_RUN_SLOTS_BY_PRIORITY"))).toHaveLength(["", "off"].includes(value) ? 0 : 1);
    warned.mockRestore();
  }, 120_000);

  async function controller(own: string, places?: string, ramp?: string) {
    const child = fork(fileURLToPath(new URL("../../__tests__/fixtures/running-slot-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true",
        PAPERCLIP_SERVER_MAX_RUNNING_RUNS: places, PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: own,
        PAPERCLIP_SERVER_START_RAMP: ramp } });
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

  it("holds both limits on two servers, starts nothing twice, and has the run her word joined among the first", async () => {
    const servers = await Promise.all([controller("1", "3"), controller("3", "3")]), critical: Awaited<ReturnType<typeof waits>>[] = [];
    for (let n = 0; n < 5; n++) critical.push(await waits("critical"));
    const holds = await waits("low");
    await request(holds, user);
    await Promise.all(servers.map(one => one.send([{ companyId: company, agentId: critical[0]!.agentId }])));
    const now = await db.select({ id: heartbeatRuns.id, boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"));
    expect(now).toHaveLength(3);
    expect(now.map(run => run.id)).toContain(holds.runId);
    expect(now.filter(run => run.boot === servers[0]!.boot).length).toBeLessThanOrEqual(1);
  }, 120_000);

  it.each([["its task", "2"], ["its agent's admission", "2"]])("lets a start that would hang hold nobody up, on two servers, when another transaction holds %s",
    async (held, own) => {
      const servers = await Promise.all([controller(own), controller(own)]), other = createDb(database.connectionString, { maxConnections: 1 });
      const hangs = await waits("critical"), others: Awaited<ReturnType<typeof waits>>[] = [];
      for (let n = 0; n < 4; n++) others.push(await waits("medium"));
      const running = () => db.select({ id: heartbeatRuns.id, boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"));
      const all = () => Promise.all(servers.map(one => one.send([{ companyId: company, agentId: hangs.agentId }])));
      const run = async (expected: typeof others) => {
        const asked = all();
        asked.catch(() => undefined);
        await vi.waitFor(async () => expect((await running()).map(run => run.id).sort()).toEqual(expected.map(run => run.runId).sort()), { timeout: 20_000, interval: 200 });
        await asked;
      };
      let locked!: () => void, letGo!: () => void;
      const holds = new Promise<void>(resolve => { locked = resolve; }), released = new Promise<void>(resolve => { letGo = resolve; });
      const lock = other.transaction(async tx => {
        await tx.execute(held === "its task" ? sql`select 1 from issues where id = ${hangs.issueId} for update`
          : sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:external-admission:${company}:${hangs.agentId}`}, 0))`);
        locked();
        await released;
      });
      await holds;
      try {
        // It costs no server a place: the four others fill the two places of each.
        await run(others);
        // It still stands first in the line at the next pass.
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.status, "running"));
        await run([await waits("medium"), await waits("medium"), await waits("medium")]);
      } finally { letGo(); await lock; await other.$client.end(); }
      await vi.waitFor(async () => { await all(); expect((await running()).map(run => run.id)).toContain(hangs.runId); }, { timeout: 20_000, interval: 500 });
      const now = await running();
      expect(now).toHaveLength(4);
      for (const { boot } of servers) expect(now.filter(run => run.boot === boot).length).toBeLessThanOrEqual(Number(own));
    }, 120_000);

  it("opens no more than four starts at a time in a server where every start hangs, and starts them all afterwards", async () => {
    const stuck: Awaited<ReturnType<typeof waits>>[] = [], other = createDb(database.connectionString, { maxConnections: 1 });
    for (let n = 0; n < 12; n++) stuck.push(await waits("critical"));
    const busyServer = await controller("20"), look = () => busyServer.send(stuck.map(({ agentId }) => ({ companyId: company, agentId })));
    let locked!: () => void, letGo!: () => void, most = 0;
    const holds = new Promise<void>(resolve => { locked = resolve; }), released = new Promise<void>(resolve => { letGo = resolve; });
    const lock = other.transaction(async tx => {
      for (const { agentId } of stuck) await tx.execute(gate(agentId));
      locked();
      await released;
    });
    await holds;
    try {
      const looked = look();
      // Long enough for more than four, if each that hangs let the next one go on.
      for (const until = Date.now() + 16_000; Date.now() < until; await new Promise(resolve => { setTimeout(resolve, 200); })) {
        const [open] = await db.execute<{ count: number }>(sql`select count(*)::int as count from pg_locks where locktype = 'advisory' and not granted`);
        most = Math.max(most, open!.count);
      }
      await looked;
      expect(most).toBeGreaterThan(0);
      expect(most).toBeLessThanOrEqual(4);
    } finally { letGo(); await lock; await other.$client.end(); }
    await vi.waitFor(async () => { await look(); expect(await db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"))).toBe(12); }, { timeout: 30_000, interval: 500 });
  }, 120_000);

  it.each(["completed blockers", "two controllers"] as const)(
    "redispatches the original high without losing its wait after %s", async scenario => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", undefined);
      vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
      const workers = [await controller("1")];
      if (scenario === "two controllers") workers.push(await controller("1"));
      const agentId = await agent(), hint = [{ companyId: company, agentId }];
      const low = await waits("low", { agentId });
      const high = await waits("high", { agentId, issue: { status: "in_progress", responsibleUserId: user } });
      const front = async () => lineUpForSlots(await readRunsWaitingForSlot(db, { cutoff: null }), new Set())[0];
      const active = () => db.select({ id: heartbeatRuns.id, boot: heartbeatRuns.controllerBootId })
        .from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"));
      const stalled = async () => (await db.select({ flag: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, high.runId)))[0]!.flag;
      const original = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, created: heartbeatRuns.createdAt })
        .from(heartbeatRuns).where(eq(heartbeatRuns.issueId, high.issueId));
      const queued = await original();
      const before = new Date(Date.now() - 86_400_000);
      for (let i = 0; i < 5 * workers.length; i++) {
        const worker = workers[i % workers.length]!;
        const blocker = scenario === "completed blockers";
        const next = await waits(blocker ? "low" : "high", { agentId });
        if (blocker) await blockedWaiters(next.issueId, ["critical"]);
        else await db.insert(heartbeatRuns).values({ companyId: company, agentId, issueId: next.issueId,
          status: "failed", invocationSource: "automation", errorCode: "native_provider_process_crashed",
          createdAt: before, startedAt: before, finishedAt: before });
        expect(await front()).toMatchObject({ id: next.runId, rank: blocker ? 1 : 2 });
        await worker.send(hint);
        expect(await active()).toEqual([{ id: next.runId, boot: worker.boot }]);
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.runId));
        if (blocker) {
          if (i === 4) expect(await stalled()).toBe(false);
          await db.update(issues).set({ status: "done" }).where(eq(issues.id, next.issueId));
        }
      }

      // The history looks suspicious but cannot prove which rank or whose age slot was available.
      expect(await stalled()).toBe(true);
      expect(await front()).toMatchObject({ id: high.runId, rank: 2 });
      const service = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
      let wakes = 0;
      const stop = subscribeDeliveryWork(db, DELIVERY_QUEUES.queuedRunDispatch, () => { wakes++; });
      try {
        const check = await service.checkAssignedWorkInvariant({ companyId: company, issueId: high.issueId });
        expect.soft(check?.outcome).toBe("redispatched_queued_run");
        expect.soft(wakes).toBeGreaterThan(0);
      } finally { stop(); }
      expect(await original()).toEqual(queued);
      // Even if both controllers act on the hint, only the original row can win.
      await Promise.all(workers.map(worker => worker.send(hint)));
      expect((await active()).map(row => row.id)).toEqual([high.runId]);
      expect(await original()).toEqual([{ ...queued[0], status: "running" }]);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, high.runId));
      await workers[0]!.send(hint);
      expect((await active()).map(row => row.id)).toEqual([low.runId]);
    }, 180_000);

  it("keeps the original high through five crash returns and the sweep, then starts it sixth", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const worker = await controller("1"), agentId = await agent();
    await waits("low", { agentId });
    const high = await waits("high", { agentId, issue: { status: "in_progress", responsibleUserId: user } });
    const before = new Date(Date.now() - 86_400_000);
    const start = async () => {
      await worker.send([{ companyId: company, agentId }]);
      return db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"));
    };
    for (let i = 0; i < 5; i++) {
      const resumed = await waits("high", { agentId });
      await db.insert(heartbeatRuns).values({ companyId: company, agentId, issueId: resumed.issueId,
        status: "failed", invocationSource: "automation", errorCode: "native_provider_process_crashed",
        createdAt: before, startedAt: before, finishedAt: before });
      expect(await start()).toEqual([{ id: resumed.runId }]);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, resumed.runId));
    }
    const [row] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, high.runId));
    expect.soft(row!.stalled).toBe(false);
    const service = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    const check = await service.checkAssignedWorkInvariant({ companyId: company, issueId: high.issueId });
    expect(check?.verdict).toMatchObject({ clause: "live_run" });
    expect(await start()).toEqual([{ id: high.runId }]);
  }, 120_000);

  it.each([10, 40])("does not count a missed age slot before the configured share of %i", async share => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", String(share));
    const high = await waits("high");
    const stalled = async () => (await db.select({ value: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, high.runId)))[0]!.value;
    const pass = () => waits("high", { agentId: high.agentId,
      run: { status: "succeeded", createdAt: new Date(), startedAt: new Date(), finishedAt: new Date() } });
    for (let n = 1; n < share; n++) await pass();
    expect(await stalled()).toBe(false);
    await pass();
    expect(await stalled()).toBe(true);
  });

  it("still flags a run that its agent's lesser ones went before, when only the server's own limit is set", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const medium = await waits("medium");
    for (let n = 0; n < 6; n++) await waits("low", { agentId: medium.agentId, run: { status: "succeeded", createdAt: new Date(), startedAt: new Date(), finishedAt: new Date() } });
    const [row] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, medium.runId));
    expect(row!.stalled).toBe(true);
  }, 120_000);

  it("counts critical starts that went before a person's low request as passes", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const person = await waits("low", { asked: "issue_commented" });
    for (let n = 0; n < 6; n++) {
      await waits("critical", { agentId: person.agentId,
        run: { status: "succeeded", createdAt: new Date(), startedAt: new Date(), finishedAt: new Date() } });
    }
    const [row] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, person.runId));
    expect(row!.stalled).toBe(true);
  });

  it("counts later starts against the waiting run only when its inherited rank catches up", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const waiting = await waits("medium");
    await blockedWaiters(waiting.issueId, ["medium", "medium", "medium"]);
    // Once the ranks tie, a full share must have passed.
    for (let n = 0; n < 10; n++) {
      const started = await waits("medium", { agentId: waiting.agentId,
        run: { status: "succeeded", createdAt: new Date(), startedAt: new Date(), finishedAt: new Date() } });
      await chain(started.issueId);
    }
    const stalled = async () => (await db.select({ is: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, waiting.runId)))[0]!.is;
    expect(await stalled()).toBe(false);
    await blockedWaiters(waiting.issueId, ["critical"]);
    expect(await stalled()).toBe(true);
  });

  it.each([[3, false], [2, true]])("asks whether lesser tasks of its agent that %i blocked ones wait for passed a run over (%s)", async (count, flagged) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const high = await waits("high");
    for (let n = 0; n < 6; n++) {
      const lesser = await waits("low", { agentId: high.agentId, run: { status: "succeeded", createdAt: new Date(), startedAt: new Date(), finishedAt: new Date() } });
      for (let i = 0; i < count; i++) {
        const [task] = await db.insert(issues).values({ companyId: company, title: "waits", status: "blocked", priority: "low" }).returning();
        await db.insert(issueRelations).values({ companyId: company, issueId: lesser.issueId, relatedIssueId: task!.id, type: "blocks" });
      }
    }
    const [row] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, high.runId));
    expect(row!.stalled).toBe(flagged);
  }, 120_000);

  it.each([false, true])("keeps a person's place and uses the best rank on the tenth slot with returning checks (promoted: %s)", async promoted => {
    const s = server(11);
    const oldest = await waits("low"), high = await waits("high");
    if (promoted) await blockedWaiters(oldest.issueId, ["low", "low", "low"]);
    const returns = [];
    for (let n = 0; n < 9; n++) {
      const next = await waits("low");
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: next.issueId, monitorCheckEnded: true } })
        .where(eq(heartbeatRuns.id, next.runId));
      returns.push(next);
    }
    const asked = await waits("medium", { asked: "issue_commented" });
    await s.drain();
    // Only a blocker tied with the returns at 1.5 can use age to pass one.
    const order = promoted ? [asked, ...returns.slice(0, 8), oldest, returns[8]!] : [asked, ...returns, high];
    expect(s.started).toEqual(order.map(r => r.runId));
  }, 120_000);

  it.each(["high", "critical"] as const)("does not replace an older %s task when finished checks took their rightful places", async priority => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const older = await waits(priority);
    // A full share of ties would be suspicious without real check returns.
    for (let n = 0; n < 10; n++) {
      await waits(priority === "critical" ? "critical" : "medium", { agentId: older.agentId, run: { status: "succeeded", createdAt: new Date(),
        startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { monitorCheckEnded: true } } });
    }
    const stalled = async () => (await db.select({ flag: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, older.runId)))[0]!.flag;
    expect(await stalled()).toBe(false);
    await db.update(heartbeatRuns).set({ contextSnapshot: { monitorCheckEnded: "true" } }).where(eq(heartbeatRuns.status, "succeeded"));
    expect(await stalled()).toBe(true);
  });

  it("leaves a run in the line that its agent's more important ones go before, when only the server's own limit is set", async () => {
    const server = await controller("1"), agentId = await agent(), low = await waits("low", { agentId });
    for (let n = 0; n < 6; n++) {
      await waits("critical", { agentId });
      await server.send([{ companyId: company, agentId }]);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.status, "running"));
    }
    // Higher ranks do not even need a fresh dispatch hint. Check under the controller's own limit.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const [row] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, low.runId));
    expect(row!.stalled).toBe(false);
  }, 120_000);
});
