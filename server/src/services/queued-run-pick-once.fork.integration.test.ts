// The question which waiting runs nobody has started, on real PostgreSQL: what it costs after an unlucky count of the table,
// which runs it names and in which order, and two real server processes that dispatch the same line at the same moment.
import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  type Db } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { listUndispatchedQueuedRuns, undispatchedQueuedRunPageQuery } from "./queued-run-dispatch-liveness.js";

const support = await getEmbeddedPostgresTestSupport();
const workerPath = fileURLToPath(new URL("../__tests__/helpers/queued-run-line-server.fork.test-worker.ts", import.meta.url));
const tsxLoader = fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url));

describe.skipIf(!support.supported)("waiting runs that nobody has started", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const children: ChildProcess[] = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("queued-run-pick-");
    db = createDb(database.connectionString, { maxConnections: 4 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await Promise.all(children.splice(0).map(async child => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const exited = once(child, "exit");
      child.kill("SIGKILL");
      await exited;
    }));
    await db.execute(sql`truncate table companies restart identity cascade`);
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function company(name = "Team") {
    const companyId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Member", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name, issuePrefix: companyId.slice(0, 8), defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "operator" });
    const agent = async (count = 1) => (await db.insert(agents).values(Array.from({ length: count }, (_, index) => ({ companyId, name: `Agent ${index}`, role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 20 } } })))
      .returning({ id: agents.id })).map(row => row.id);
    const run = (agentId: string, status: string, task: string | null, extra: Partial<typeof heartbeatRuns.$inferInsert> = {}) => ({ id: randomUUID(), companyId, agentId, status,
      responsibleUserId: userId, invocationSource: "on_demand", triggerDetail: "manual", createdAt: new Date(Date.now() - 120_000),
      contextSnapshot: task ? { issueId: task } : { wakeReason: "manual" }, ...extra });
    return { companyId, userId, agent, run };
  }
  const named = async (options?: Parameters<typeof listUndispatchedQueuedRuns>[1]) => (await listUndispatchedQueuedRuns(db, options)).map(run => run.runId);

  it("plans each dispatch page afresh but prepares the reads on either side", async () => {
    const { companyId, agent, run } = await company();
    const [agentId] = await agent() as [string];
    const at = new Date("2026-01-01T00:00:00Z");
    const waiting = [run(agentId, "queued", randomUUID(), { createdAt: at }), run(agentId, "queued", randomUUID(), { createdAt: at })];
    await db.insert(heartbeatRuns).values(waiting);
    const ids = waiting.map(row => row.id).sort();
    const client = createDb(database.connectionString, { prepare: true, maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    try {
      const before = client.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
      const after = client.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
      await before;
      const pages = new Set<string>();
      for (const [company, owner] of [[undefined, undefined], [companyId, undefined], [undefined, agentId], [companyId, agentId]] as const) {
        for (const cursor of [null, { at: at.toISOString(), runId: ids[0]! }]) {
          const page = undispatchedQueuedRunPageQuery(client, company, cursor ? at : null, cursor, 2, owner);
          const query = page.toSQL();
          expect(query.params).toEqual(expect.arrayContaining(["queued", "running", "scheduled_retry"]));
          pages.add(query.sql);
          const rows = await page;
          expect(rows.map(row => row.runId)).toEqual(cursor ? ids.slice(1) : ids);
        }
      }
      await after;
      const held = (await client.execute<{ statement: string }>(sql`select statement from pg_prepared_statements`)).map(row => row.statement);
      expect(held).toEqual(expect.arrayContaining([before.toSQL().sql, after.toSQL().sql]));
      expect(held.filter(text => pages.has(text))).toEqual([]);
    } finally {
      await client.$client.end();
    }
  });

  it("reads what is at work once, however many runs wait and whatever the database counted", async () => {
    const WAITING = 500, WORKING = 20;
    const { companyId, agent, run } = await company();
    const waiters = await agent(25), workers = await agent(WORKING);
    // Nobody is at work when the database counts the table. Then the runs start, each with a long context, and it doesn't count again.
    await db.execute(sql`alter table heartbeat_runs set (autovacuum_enabled = false)`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, invocation_source, context_snapshot, created_at)
      select ${companyId}::uuid, ${waiters[0]}::uuid, 'succeeded', 'automation', jsonb_build_object('issueId', gen_random_uuid()), now() - interval '2 days' from generate_series(1, 5000)`);
    const waiting = Array.from({ length: WAITING }, (_, index) => run(waiters[index % waiters.length]!, "queued", randomUUID(), { createdAt: new Date(Date.now() - 600_000 + index * 1_000) }));
    await db.insert(heartbeatRuns).values(waiting);
    await db.execute(sql`vacuum analyze heartbeat_runs`);
    const text = () => sql`(select string_agg(gen_random_uuid()::text, '') from generate_series(1, 1400))`; // About 50 kB that don't shrink.
    for (const agentId of workers) await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, invocation_source, context_snapshot)
      values (${companyId}::uuid, ${agentId}::uuid, 'running', 'automation', jsonb_build_object('issueId', gen_random_uuid(), 'text', ${text()}))`);

    for (const [scope, scopedCompany, scopedAgent] of [["everybody", undefined, undefined], ["one company", companyId, undefined], ["one agent", companyId, waiters[0]]] as const) {
      const query = undispatchedQueuedRunPageQuery(db, scopedCompany, null, null, 50, scopedAgent);
      const [explained] = await db.execute<{ "QUERY PLAN": [{ Plan: Record<string, number>; "Execution Time": number }] }>(sql`explain (analyze, buffers, format json) ${query}`);
      const [{ Plan: plan, "Execution Time": ms }] = explained!["QUERY PLAN"], blocks = plan["Shared Hit Blocks"]! + plan["Shared Read Blocks"]!;
      console.log(`${scope}: ${blocks} blocks, ${ms} ms`);
      // Less than one block for each pair of a waiting run and one at work, so it can't have looked at the pairs' contexts.
      expect(blocks).toBeLessThan((scopedAgent ? WAITING / waiters.length : WAITING) * WORKING);
      const expected = waiting.filter(row => !scopedAgent || row.agentId === scopedAgent).slice(0, 50).map(row => row.id);
      expect((await query).map(row => row.runId)).toEqual(expected);
    }
  }, 120_000);

  it("names a waiting run unless its own company already works on its task", async () => {
    const one = await company("One"), other = await company("Other");
    const [a, b] = await one.agent(2) as [string, string], [c] = await other.agent() as [string];
    const [running, retrying, done, free, both] = Array.from({ length: 5 }, () => randomUUID()) as [string, string, string, string, string];
    const [bound] = await db.insert(issues).values({ companyId: one.companyId, title: "Bound", status: "todo", assigneeAgentId: a }).returning({ id: issues.id });
    await db.insert(heartbeatRuns).values([one.run(b, "running", running), one.run(b, "scheduled_retry", retrying), one.run(b, "succeeded", done), one.run(b, "running", null),
      one.run(b, "running", bound!.id), one.run(b, "running", both)]);
    const held = [one.run(a, "queued", running), one.run(a, "queued", retrying), one.run(a, "queued", both),
      // The task stands in its own column here, and only there.
      one.run(a, "queued", null, { issueId: bound!.id })];
    const named1 = [one.run(a, "queued", done), one.run(a, "queued", free), one.run(a, "queued", null)], named2 = [other.run(c, "queued", both), other.run(c, "queued", running)];
    await db.insert(heartbeatRuns).values([...held, ...named1, ...named2]);
    const ids = (runs: { id: string }[]) => runs.map(run => run.id).sort();
    expect((await named()).sort()).toEqual(ids([...named1, ...named2]));
    expect((await named({ companyId: one.companyId })).sort()).toEqual(ids(named1));
    expect((await named({ companyId: one.companyId, agentId: a })).sort()).toEqual(ids(named1));
    expect((await named({ companyId: other.companyId })).sort()).toEqual(ids(named2));
  });

  it.each([7, 500])("keeps the order, also for runs of the same moment, in pages of %i", async pageSize => {
    const { agent, run } = await company();
    const [a, b] = await agent(2) as [string, string], moments = [3, 1, 2].map(minutes => new Date(Date.now() - minutes * 60_000));
    const busy = Array.from({ length: 5 }, () => randomUUID());
    await db.insert(heartbeatRuns).values(busy.map(task => run(b, "running", task)));
    const waiting = Array.from({ length: 60 }, (_, index) => run(a, "queued", randomUUID(), { createdAt: moments[index % 3]! }));
    await db.insert(heartbeatRuns).values([...waiting, ...busy.map((task, index) => run(a, "queued", task, { createdAt: moments[index % 3]! }))]);
    const order = [...waiting].sort((x, y) => x.createdAt.getTime() - y.createdAt.getTime() || (x.id < y.id ? -1 : 1)).map(row => row.id);
    expect(await named({ pageSize })).toEqual(order);
  });

  async function startServer(file: string, env: NodeJS.ProcessEnv, started: (runId: string) => void) {
    const child = fork(file, [], { execArgv: ["--import", tsxLoader], env, stdio: ["ignore", "ignore", "ignore", "ipc"] });
    children.push(child);
    await new Promise<void>((resolve, reject) => {
      child.on("message", (told: { ready?: true; started?: string }) => { if (told.ready) resolve(); else started(told.started!); });
      child.once("exit", (code, signal) => reject(new Error(`WorkerExit: ${code ?? signal}`)));
      child.send(database.connectionString);
    });
    return child;
  }

  it("reports only the worker exit class and code when startup fails", async () => {
    // Node writes the missing file's name and a stack to stderr. Neither belongs in the test error.
    await expect(startServer(`${workerPath}.missing`, process.env, () => {})).rejects.toThrow(/^WorkerExit: 1$/);
  }, 30_000);

  it("starts every run once when two servers take up the same line at the same moment", async () => {
    const { companyId, userId, agent, run } = await company();
    // Servers with a limit of their own work side by side. Neither can take the whole line, so both have to.
    const OWN = 25, LINE = 40;
    const lineAgents = await agent(20), at = new Date(Date.now() - 120_000); // All of the same moment.
    const started: { server: number; runId: string }[] = [];
    const servers = await Promise.all([0, 1].map(async server => {
      const env: NodeJS.ProcessEnv = { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true",
        PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(OWN) };
      for (const name of ["PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "PAPERCLIP_SERVER_START_RAMP"]) delete env[name];
      return startServer(workerPath, env, runId => started.push({ server, runId }));
    }));
    // Both servers stand ready when the line appears, and both take it up at once.
    const tasks = await db.insert(issues).values(Array.from({ length: LINE }, (_, index) => ({ companyId, title: `Task ${index}`, status: "todo", assigneeAgentId: lineAgents[index % 20]!, responsibleUserId: userId })))
      .returning({ id: issues.id, agentId: issues.assigneeAgentId });
    const waiting = tasks.map(task => run(task.agentId!, "queued", null, { issueId: task.id, createdAt: at, contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: "issue_assigned" } }));
    const line = waiting.map(row => row.id).sort();
    await db.insert(heartbeatRuns).values(waiting);
    for (const server of servers) server.send("go");
    await expect.poll(() => started.length, { timeout: 30_000, interval: 50 }).toBeGreaterThanOrEqual(waiting.length);
    const each = [0, 1].map(server => started.filter(entry => entry.server === server).length);
    console.log(`started by each server: ${each.join(" and ")}`);
    expect(Math.min(...each)).toBeGreaterThanOrEqual(LINE - OWN);
    // Two answers from the database, one after the other, are later than any start that was still on its way.
    expect(await Promise.all([named(), named()])).toEqual([[], []]);
    expect(started.map(entry => entry.runId).sort()).toEqual(line);
    const rows = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(rows.map(row => row.status)).toEqual(line.map(() => "running"));
  }, 120_000);
});
