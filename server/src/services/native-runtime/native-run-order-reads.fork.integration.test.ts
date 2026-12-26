// Fork: which runs came after one of them is asked while the server holds the task's row. That one run is read once for it, not once for each other
// run. Real PostgreSQL.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";
import { cameAfter } from "./native-run-order.fork.js";

const RUNS = 500, MINUTE = 60_000;

describeEmbeddedPostgres("which runs came after one of them", () => {
  const ctx = useEmbeddedPostgres("paperclip-run-order-reads-");

  it("finds the run that waited and started later, and reads the one it is asked about once, among 500 others", async () => {
    const { companyId } = await seedCompanyWithBoardAccess(ctx.db, "Many runs"), agentId = randomUUID(), issueId = randomUUID(), now = Date.now();
    await ctx.db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Task", assigneeAgentId: agentId });
    await ctx.db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, issue_id, created_at, started_at, finished_at)
      select ${companyId}, ${agentId}, 'failed', ${issueId}, now() - interval '20 days' + g * interval '1 minute', now() - interval '20 days' + g * interval '1 minute',
        now() - interval '20 days' + (g + 1) * interval '1 minute' from generate_series(1, ${RUNS}) g`);
    const at = (minutes: number) => new Date(now + minutes * MINUTE), asked = randomUUID(), waited = randomUUID();
    await ctx.db.insert(heartbeatRuns).values([
      { id: waited, companyId, agentId, issueId, status: "failed", createdAt: at(-10), startedAt: at(-3), finishedAt: at(-2) },
      { id: asked, companyId, agentId, issueId, status: "failed", createdAt: at(-8), startedAt: at(-8), finishedAt: at(-5) },
    ]);
    await ctx.db.execute(sql`vacuum analyze heartbeat_runs`);
    // One connection: its own counters say how many rows of runs the question has read.
    const db = createDb(ctx.connectionString, { maxConnections: 1 });
    const read = async () => { await db.execute(sql`select pg_stat_force_next_flush()`); await db.execute(sql`select pg_stat_clear_snapshot()`);
      return (await db.execute<{ rows: number }>(sql`select (coalesce(idx_tup_fetch, 0) + coalesce(seq_tup_read, 0))::float8 as rows from pg_stat_user_tables where relname = 'heartbeat_runs'`))[0]!.rows; };
    try {
      const before = await read();
      const after = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), cameAfter(companyId, asked)));
      expect(after).toEqual([{ id: waited }]);
      const rows = await read() - before;
      expect(rows).toBeGreaterThanOrEqual(RUNS);
      expect(rows).toBeLessThan(1.5 * RUNS);
    } finally { await db.$client.end(); }
  }, 120_000);
});
