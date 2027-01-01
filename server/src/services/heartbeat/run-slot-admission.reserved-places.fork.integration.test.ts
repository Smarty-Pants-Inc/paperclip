import { agents, companies, controllerInstances, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { executionProjectionsForRuns } from "../execution-projection.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../recovery/ownership-invariant-report.js";
import { aliasedRun, queuedRunStalledSql } from "../recovery/stalled-queued-run-sql.js";
import { registerRunStartHandover } from "../run-start-handover.js";
import { processRunDispatch } from "./process-run-dispatch.js";
import { createHeartbeatQueue } from "./queue.js";

// The board can reserve places for an agent (runtimeConfig.heartbeat.reservedRuns). While fewer of its runs are running,
// its next run starts although the server is full (PAPERCLIP_SERVER_MAX_RUNNING_RUNS). Real PostgreSQL, the real queue and
// claim, and this process's dispatch under cross-process work; only run execution is a stub, so a claimed run stays running.
// Two server processes at once are in reserved-places-two-servers.fork.integration.test.ts.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("places the board reserved for an agent", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-reserved-places");
    db = createDb(database.connectionString, { maxConnections: 8 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { registerRunStartHandover(null); await db?.$client.end(); await database?.cleanup(); });
  beforeEach(async () => { await db.execute(sql`truncate table companies restart identity cascade`); });
  afterEach(() => { registerRunStartHandover(null); vi.unstubAllEnvs(); vi.restoreAllMocks(); });

  // `owned` is this process's own limit. It is read once per database, so every case that has one uses the same number.
  async function server(options: { limit?: string; owned?: "2"; fill?: number; heartbeat?: Record<string, unknown> } = {}) {
    if (options.limit !== "") vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", options.limit ?? "2");
    const bootId = currentControllerBootId();
    if (options.owned) {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", options.owned);
      registerRunStartHandover({ admitsDispatch: () => true, subscribe: () => () => {}, subscribeReadiness: () => () => {},
        readReadiness: () => ({ ready: true }), isYielding: () => false, refreshIfStale: () => null,
        isLeavingRunStarts: () => false, isActive: () => false } as never);
      const lease = new Date(Date.now() + 3_600_000);
      await db.insert(controllerInstances).values({ bootId, processSpace: "test", pid: process.pid, leaseExpiresAt: lease,
        dispatchingAt: new Date(), dispatchLeaseExpiresAt: lease }).onConflictDoNothing();
    }
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: "RP", defaultResponsibleUserId: "person" }).returning();
    const agent = async (name: string, heartbeat: Record<string, unknown> = {}) => (await db.insert(agents).values({ companyId: company!.id,
      name, role: "engineer", status: "idle", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat } }).returning())[0]!;
    const run = async (agentId: string, values: Partial<typeof heartbeatRuns.$inferInsert> = {}) => {
      const [task] = await db.insert(issues).values({ companyId: company!.id, title: "Task", status: "todo", assigneeAgentId: agentId }).returning();
      return (await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId, status: "queued", invocationSource: "automation",
        triggerDetail: "system", issueId: task!.id, contextSnapshot: { issueId: task!.id, taskId: task!.id, wakeReason: "issue_assigned" },
        ...values }).returning())[0]!;
    };
    const running = (agentId: string) => run(agentId, { status: "running", startedAt: new Date(), runtimeMode: "legacy", controllerBootId: bootId });
    const mail = await agent("Mail", options.heartbeat ?? { reservedRuns: 1 });
    const other = await agent("Other");
    for (let n = 0; n < (options.fill ?? 2); n++) await running((await agent(`Busy ${n}`)).id);
    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    const queue = createHeartbeatQueue(db, { ...deps, localDispatch: options.owned ? processRunDispatch(db) : undefined });
    const drain = async () => {
      await queue.resumeQueuedRunsAfterDrain();
      while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };
    const statuses = async (...runs: Array<{ id: string }>) => {
      const rows = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
        .where(inArray(heartbeatRuns.id, runs.map(row => row.id)));
      return runs.map(row => rows.find(saved => saved.id === row.id)!.status);
    };
    return { company: company!, mail, other, agent, run, running, queue, drain, statuses };
  }
  const minutesAgo = (minutes: number) => new Date(Date.now() - minutes * 60_000);

  it("starts one run on a full server, and leaves a second one and other agents' older runs waiting", async () => {
    const f = await server();
    const older = await f.run(f.other.id, { createdAt: minutesAgo(5) });
    const first = await f.run(f.mail.id, { createdAt: minutesAgo(2) }), second = await f.run(f.mail.id, { createdAt: minutesAgo(1) });
    await f.drain();
    expect(await f.statuses(first, second, older)).toEqual(["running", "queued", "queued"]);
    await f.drain();
    expect(await f.statuses(first, second, older)).toEqual(["running", "queued", "queued"]);
    // The place is free again when the run ends.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.id));
    await f.drain();
    expect(await f.statuses(second, older)).toEqual(["running", "queued"]);
  }, 60_000);

  it("fills several places in one pass, and no more", async () => {
    const f = await server({ heartbeat: { reservedRuns: 3 } });
    const runs = [await f.run(f.mail.id), await f.run(f.mail.id), await f.run(f.mail.id), await f.run(f.mail.id)];
    await f.drain();
    expect((await f.statuses(...runs)).filter(status => status === "running")).toHaveLength(3);
  }, 60_000);

  it.each(["", "true"])("starts no more than the limit plus the numbers when a place moves on while the runs go on, cross-process work: '%s'", async crossProcess => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await server({ limit: "1", fill: 1 });
    const third = await f.agent("Third"), give = (agentId: string, reservedRuns: number) =>
      db.update(agents).set({ runtimeConfig: { heartbeat: { reservedRuns } } }).where(eq(agents.id, agentId));
    const first = await f.run(f.mail.id);
    await f.drain();
    expect(await f.statuses(first)).toEqual(["running"]);
    await give(f.mail.id, 0); await give(f.other.id, 1);
    const second = await f.run(f.other.id);
    await f.drain();
    expect(await f.statuses(first, second)).toEqual(["running", "queued"]);
    expect((await executionProjectionsForRuns(db, f.company.id, [second.id])).get(second.id)?.cause).toBe("server_at_capacity");
    await give(f.other.id, 0); await give(third.id, 1);
    const last = await f.run(third.id);
    await f.drain();
    expect(await f.statuses(first, second, last)).toEqual(["running", "queued", "queued"]);
    // The place is free where it is now, once a run has ended.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.id));
    await f.drain();
    expect(await f.statuses(second, last)).toEqual(["queued", "running"]);
  }, 60_000);

  it("counts a reserved run toward the shared limit", async () => {
    // One of two places is free: the reserved run takes it, and the other agent's run finds the server full.
    const f = await server({ fill: 1 });
    const mail = await f.run(f.mail.id), other = await f.run(f.other.id, { createdAt: minutesAgo(5) });
    await f.drain();
    expect(await f.statuses(mail, other)).toEqual(["running", "queued"]);
  }, 60_000);

  it("still starts the agent's other runs, oldest first among all agents, when the server has room", async () => {
    const f = await server({ limit: "5" });
    const runs = [await f.run(f.mail.id, { createdAt: minutesAgo(9) }), await f.run(f.mail.id, { createdAt: minutesAgo(8) }), await f.run(f.mail.id, { createdAt: minutesAgo(1) })];
    const other = await f.run(f.other.id, { createdAt: minutesAgo(5) });
    await f.drain();
    // Three places are free: one for the reserved run, then the agents in the order of their oldest waiting run.
    expect((await f.statuses(...runs, other)).filter(status => status === "running")).toHaveLength(3);
    expect((await f.statuses(...runs)).filter(status => status === "running").length).toBeGreaterThan(1);
  }, 60_000);

  it("never passes the agent's own limit", async () => {
    const f = await server({ heartbeat: { reservedRuns: 5, maxConcurrentRuns: 1 } });
    const runs = [await f.run(f.mail.id), await f.run(f.mail.id)];
    await f.drain();
    expect((await f.statuses(...runs)).filter(status => status === "running")).toHaveLength(1);
  }, 60_000);

  it("gives a paused agent no start", async () => {
    const f = await server();
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.mail.id));
    const run = await f.run(f.mail.id);
    await f.drain();
    expect(await f.statuses(run)).not.toEqual(["running"]);
  }, 60_000);

  it("does not pass this process's own limit", async () => {
    const f = await server({ limit: "10", owned: "2" });
    const run = await f.run(f.mail.id);
    await f.drain();
    expect(await f.statuses(run)).toEqual(["queued"]);
    // The server is full as well: still the process's own limit holds.
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "2");
    await f.drain();
    expect(await f.statuses(run)).toEqual(["queued"]);
  }, 60_000);

  it("changes nothing, and reads nothing, on a server without a shared limit", async () => {
    const f = await server({ limit: "", owned: "2" });
    const seen: string[] = [];
    const session = (db as unknown as { _: { session: { prepareQuery: (query: { sql: string }, ...rest: unknown[]) => unknown } } })._.session;
    const prepare = session.prepareQuery;
    vi.spyOn(session, "prepareQuery").mockImplementation(function (this: unknown, query, ...rest) { seen.push(query.sql); return prepare.call(this, query, ...rest); });
    const run = await f.run(f.mail.id);
    await f.drain();
    expect(await f.statuses(run)).toEqual(["queued"]);
    expect(seen.length).toBeGreaterThan(5);
    expect(seen.filter(text => text.includes("reservedRuns"))).toEqual([]);
  }, 60_000);

  it("keeps the order on a server without a shared limit: an ordinary run does not come ahead with its agent's chat", async () => {
    // This process has two places, both free. The agent's chat takes one; the other one is for the oldest run.
    const f = await server({ limit: "", owned: "2", fill: 0, heartbeat: { reservedRuns: 2 } });
    const [chat] = await db.insert(issues).values({ companyId: f.company.id, title: "Chat", status: "in_progress", assigneeAgentId: f.mail.id,
      conversationAgentId: f.mail.id, conversationUserId: "person", conversationState: "active" }).returning();
    const message = await f.run(f.mail.id, { issueId: chat!.id, contextSnapshot: { issueId: chat!.id, taskId: chat!.id, wakeReason: "issue_commented" } });
    const mail = await f.run(f.mail.id, { createdAt: minutesAgo(1) }), older = await f.run(f.other.id, { createdAt: minutesAgo(5) });
    await f.drain();
    expect(await f.statuses(message, older, mail)).toEqual(["running", "running", "queued"]);
  }, 60_000);

  it("counts under the lock that every claim on the server takes", async () => {
    const f = await server();
    const run = await f.run(f.mail.id);
    let drained: Promise<void> | undefined;
    await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
      drained = f.drain();
      // The claim waits for the lock. The place is taken before the lock is free, and the claim must see that.
      await vi.waitFor(async () => {
        const [row] = await db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype = 'advisory' and not granted`);
        expect(row!.waiting).toBe(1);
      }, { timeout: 20_000, interval: 20 });
      const [saved] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      expect(saved!.status).toBe("queued");
      await tx.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.mail.id, status: "running", startedAt: new Date() });
    });
    await drained;
    expect(await f.statuses(run)).toEqual(["queued"]);
  }, 60_000);

  it("does not say that a run with a free place waits for one", async () => {
    const f = await server();
    const mail = await f.run(f.mail.id), other = await f.run(f.other.id);
    const read = async () => {
      const projections = await executionProjectionsForRuns(db, f.company.id, [mail.id, other.id]);
      return [mail, other].map(run => projections.get(run.id)?.cause);
    };
    const free = await read();
    expect(free[1]).toBe("server_at_capacity");
    expect(free[0]).not.toBe("server_at_capacity");
    await f.running(f.mail.id);
    expect((await read())[0]).toBe("server_at_capacity");
  }, 60_000);

  it("finds a run its agent keeps passing over only while a place is free for it", async () => {
    const f = await server();
    const oldest = await f.run(f.mail.id, { createdAt: minutesAgo(120) });
    for (let n = 1; n <= 6; n++) await f.run(f.mail.id, { status: "succeeded", createdAt: minutesAgo(30), startedAt: minutesAgo(n), finishedAt: minutesAgo(n) });
    const passedOver = async () => (await db.execute<{ id: string }>(sql`select run.id from heartbeat_runs run
      where run.company_id = ${f.company.id} and ${queuedRunStalledSql(aliasedRun("run"), new Date())}`)).map(row => row.id);
    expect(await passedOver()).toEqual([oldest.id]);
    await f.running(f.mail.id);
    expect(await passedOver()).toEqual([]);
  }, 60_000);

  it("reports a run whose place has been free for a while, not one whose place was just given back", async () => {
    const f = await server();
    const waiting = await f.run(f.mail.id, { createdAt: minutesAgo(60) });
    const other = await f.run(f.other.id, { createdAt: minutesAgo(60) });
    const reported = async () => (await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), kinds: [], record: false }))
      .violations.filter(violation => violation.kind === "queued_run").map(violation => violation.runId);
    expect(await reported()).toEqual([waiting.id]);
    await f.run(f.mail.id, { status: "succeeded", startedAt: minutesAgo(3), finishedAt: new Date() });
    expect(await reported()).toEqual([]);
    expect(await f.statuses(other)).toEqual(["queued"]);
  }, 60_000);
});
