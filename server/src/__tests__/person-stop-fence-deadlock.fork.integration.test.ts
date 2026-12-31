// test-budget:allow-standalone-db: fork-only cases for a person's Stop whose second write PostgreSQL ends as a deadlock's victim.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/error-handler.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The real route and PostgreSQL; nothing is mocked. A Stop of a run that waits for its start writes twice: first it takes the run's right to
// write, then, in a transaction of its own, it fences the run's preparation. The first write is tried again after a deadlock. Here the second one
// is the victim. The test holds that write with an advisory lock that a trigger takes, so that its transaction has two locks.
const FENCE_GATE = 7_301_003;

suite("a person's Stop whose second write is a deadlock's victim", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>, stopDb!: ReturnType<typeof createDb>, writerDb!: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stop-fence-deadlock-");
    db = createDb(temporary.connectionString);
    // PostgreSQL ends the transaction whose check comes first: the Stop's.
    stopDb = createDb(`${temporary.connectionString}?deadlock_timeout=5s`);
    writerDb = createDb(`${temporary.connectionString}?deadlock_timeout=60s`);
    await db.execute(sql`create sequence fence_writes`);
  }, 60_000);
  afterEach(async () => { await db.execute(sql`drop trigger if exists at_fence on heartbeat_runs`); });
  afterAll(async () => {
    for (const client of [stopDb, writerDb, db]) await client?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  /** Runs this before each statement that writes the fence. */
  async function atFence(body: string) {
    await db.execute(sql`alter sequence fence_writes restart`);
    await db.execute(sql.raw(`create or replace function at_fence() returns trigger language plpgsql as $$ begin
      if position('jsonb_build_object(''startupCancellation''' in current_query()) > 0 then perform nextval('fence_writes'); ${body} end if;
      return null; end $$`));
    await db.execute(sql`create trigger at_fence before update on heartbeat_runs for each statement execute function at_fence()`);
  }
  const fenceWrites = async () => (await db.execute<{ count: number }>(sql`select (case when is_called then last_value else 0 end)::int as count from fence_writes`))[0]!.count;

  async function waitingRun(status: "queued" | "scheduled_retry") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `P${companyId.slice(0, 6).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "idle", lifecycleState: "ready",
      adapterType: "process", adapterConfig: {}, runtimeConfig: { heartbeat: { enabled: false } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status, invocationSource: "on_demand", contextSnapshot: { issueId },
      ...(status === "scheduled_retry" ? { scheduledRetryAt: new Date(Date.now() + 3_600_000), scheduledRetryReason: "transient_failure" } : {}) });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const saved = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))))[0]!;
    const server = express(); server.use(express.json());
    server.use((req, _res, next) => { req.actor = { type: "board", userId: "board", source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
    server.use("/api", agentRoutes(stopDb)); server.use(errorHandler);
    return { runId, saved, pressStop: () => request(server).post(`/api/heartbeat-runs/${runId}/cancel`).then(response => response) };
  }

  async function waiting(on: "advisory" | "transactionid") {
    const [row] = await db.execute<{ count: number }>(sql`select count(*)::int as count from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock' and wait_event = ${on}`);
    return row!.count;
  }

  it.each(["queued", "scheduled_retry"] as const)("is answered, and the run ends (%s)", async status => {
    const t = await waitingRun(status);
    await atFence(`perform pg_advisory_xact_lock_shared(${FENCE_GATE});`);
    let stop!: ReturnType<typeof t.pressStop>;
    await writerDb.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_lock(${FENCE_GATE})`);
      stop = t.pressStop();
      await expect.poll(() => waiting("advisory"), { message: "the Stop comes to its second write", timeout: 30_000 }).toBe(1);
      // Another writer holds the run now, and wants what the Stop holds.
      await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId)).for("update");
      await tx.execute(sql`select pg_advisory_unlock(${FENCE_GATE})`);
      await expect.poll(() => waiting("transactionid"), { message: "the Stop waits for the run", timeout: 4_000 }).toBe(1);
      // It gets it only when PostgreSQL has ended the Stop's transaction: that one can't end by itself while this one holds the run.
      await tx.execute(sql`select pg_advisory_xact_lock(${FENCE_GATE})`);
    });
    const response = await stop;
    expect({ status: response.status, run: response.body.status }, JSON.stringify(response.body)).toEqual({ status: 200, run: "cancelled" });
    expect(await t.saved()).toMatchObject({ status: "cancelled", startedAt: null, resultJson: { cancelledByActorType: "user", cancelledByUserId: "board",
      cancellation: { source: "operator", initiator: { type: "user", id: "board" } }, startupCancellation: { requestedAt: expect.any(String) } } });
  }, 90_000);

  it.each([["40P01", 3], ["XX000", 1]] as const)("writes the whole of it or nothing: PostgreSQL's %s is tried %s times, and the next Stop ends the run", async (code, times) => {
    const t = await waitingRun("queued");
    await atFence(`raise exception using errcode = '${code}', message = 'Refused by the test';`);
    expect((await t.pressStop()).status).toBe(500);
    expect(await fenceWrites()).toBe(times);
    const left = await t.saved();
    expect(left).toMatchObject({ status: "queued", finishedAt: null });
    expect(Object.keys(left.resultJson ?? {})).not.toContain("startupCancellation");
    await db.execute(sql`drop trigger at_fence on heartbeat_runs`);
    expect(await t.pressStop()).toMatchObject({ status: 200, body: { status: "cancelled" } });
  }, 60_000);
});
