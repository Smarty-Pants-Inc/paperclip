// test-budget:allow-standalone-db: 100,000 finished runs for one query plan; no other suite may carry them.
import { companies, agents, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { serverRunAtCapacitySql } from "./run-slot-admission.js";

// The claim of a run holds the lock every claim on the server waits for. What a reserved place adds under it must stay two
// reads of the running runs through an index, the agent's and the server's, whatever the agent's history is.
describe("the cost of a reserved place under the admission lock", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("reserved-place-cost-");
    db = createDb(pg.connectionString, { maxConnections: 1 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  type Plan = { "Node Type": string; "Relation Name"?: string; "Index Name"?: string; "Actual Loops": number; "Actual Rows": number;
    "Rows Removed by Filter"?: number; "Shared Hit Blocks": number; "Shared Read Blocks": number; Plans?: Plan[] };
  const nodes = (plan: Plan): Plan[] => [plan, ...(plan.Plans ?? []).flatMap(nodes)];

  it("adds two indexed reads for such an agent and no count for others, with 100,000 finished and 130 live runs", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: "CST" });
    await db.execute(sql`insert into agents (company_id, name, runtime_config) select ${companyId}, 'Agent ' || n,
      case when n = 1 then '{"heartbeat":{"reservedRuns":4}}'::jsonb else '{}'::jsonb end from generate_series(1, 50) n`);
    // Half of the history belongs to the agent with places: it answers mail all day.
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, started_at, finished_at, created_at, context_snapshot)
      select ${companyId}, a.id, 'succeeded', now() - n * interval '1 minute', now() - n * interval '1 minute', now() - n * interval '1 minute',
        jsonb_build_object('note', repeat('w', 400)) from generate_series(1, 100000) n
      join agents a on a.name = 'Agent ' || case when n % 2 = 0 then 1 else 2 + n % 49 end`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, started_at)
      select ${companyId}, a.id, 'running', now() from generate_series(1, 130) n join agents a on a.name = 'Agent ' || case when n <= 3 then 1 else 2 + n % 49 end`);
    await db.execute(sql`vacuum analyze heartbeat_runs`);
    await db.execute(sql`analyze agents`);
    const rows = await db.select({ id: agents.id, name: agents.name }).from(agents);
    const queued = async (name: string) => (await db.insert(heartbeatRuns).values({ companyId, agentId: rows.find(row => row.name === name)!.id, status: "queued" }).returning())[0]!.id;
    const measure = async (label: string, runId?: string) => {
      const [row] = await db.execute<{ "QUERY PLAN": Array<{ Plan: Plan; "Execution Time": number; "Planning Time": number }> }>(
        sql`explain (analyze, buffers, format json) ${serverRunAtCapacitySql(130, runId)}`);
      const result = row!["QUERY PLAN"][0]!, all = nodes(result.Plan).filter(node => node["Actual Loops"] > 0);
      const runs = all.filter(node => node["Relation Name"] === "heartbeat_runs" || node["Index Name"]?.startsWith("heartbeat_runs"));
      console.info("reserved place", label, JSON.stringify({ ms: result["Execution Time"], pages: result.Plan["Shared Hit Blocks"] + result.Plan["Shared Read Blocks"],
        runs: runs.map(node => [node["Node Type"], node["Index Name"], node["Actual Rows"], node["Rows Removed by Filter"] ?? 0]) }));
      expect(runs.filter(node => node["Node Type"] === "Seq Scan")).toEqual([]);
      return runs;
    };
    for (const mode of ["force_custom_plan", "force_generic_plan"]) {
      await db.execute(sql`select set_config('plan_cache_mode', ${mode}, false)`);
      const before = await measure(`${mode}, as before`);
      const withPlace = await measure(`${mode}, agent with places`, await queued("Agent 1"));
      const without = await measure(`${mode}, agent without`, await queued("Agent 2"));
      // The run's own (queued) row, for both; the counts of the running runs, only for the agent with places.
      const counts = (all: Plan[]) => all.filter(node => !["heartbeat_runs_pkey", "heartbeat_runs_queued_created_idx"].includes(node["Index Name"]!)).length;
      expect(counts(without)).toBe(counts(before));
      expect(counts(withPlace)).toBe(counts(before) + 2);
      // It reads the running runs, never the agent's finished ones.
      for (const node of withPlace) expect(node["Actual Rows"] + (node["Rows Removed by Filter"] ?? 0)).toBeLessThanOrEqual(135);
    }
  }, 180_000);
});
