import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, issues } from "@paperclipai/db";
import { listAttentionRetentionCandidates } from "../services/attention-retention.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// test-budget:allow-standalone-db: measure the retention read with its own table statistics and large out-of-line contexts.
describe("attention retention reads", () => {
  let cluster: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), target = randomUUID();
  const sent: { query: string; params: unknown[] }[] = [];

  beforeAll(async () => {
    cluster = await startEmbeddedPostgresTestDatabase("retention-reads-");
    db = createDb(cluster.connectionString, { maxConnections: 1 });
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: "TST" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
    await db.insert(issues).values({ id: target, companyId, title: "Target" });
    // Each retry receipt refers to a different task. Only one uses the older taskId spelling.
    await db.execute(sql`with runs as (
      insert into heartbeat_runs (company_id, agent_id, status, context_snapshot)
      select ${companyId}, ${agentId}, 'failed', case when n = 1 then jsonb_build_object('taskId', ${target}::text)
        else jsonb_build_object('issueId', gen_random_uuid()) end || jsonb_build_object('data',
          (select string_agg(md5(g::text), '') from generate_series(1, 4096) g))
      from generate_series(1, 40) n returning id, company_id, agent_id)
      insert into heartbeat_run_events (company_id, agent_id, run_id, event_type, message, seq)
      select company_id, agent_id, id, 'lifecycle', 'Bounded retry exhausted', 1 from runs`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, context_snapshot)
      select ${companyId}, ${agentId}, 'succeeded', jsonb_build_object('issueId', gen_random_uuid())
      from generate_series(1, 4000)`);
    await db.execute(sql`analyze heartbeat_runs, heartbeat_run_events, companies`);
    db.$client.options.debug = (_connection, query, params) => { sent.push({ query, params: [...params] }); };
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await cluster?.cleanup(); });

  async function blocks(fragment: string) {
    const { query, params } = sent.find(call => call.query.includes(fragment))!;
    const [row] = await db.$client.unsafe(`explain (analyze, buffers, format json) ${query}`, params as never[]);
    const { Plan } = (row!["QUERY PLAN"] as [{ Plan: Record<string, number> }])[0];
    return Plan["Shared Hit Blocks"]! + Plan["Shared Read Blocks"]!;
  }

  it("looks up a pair of task keys without opening every failed run's context", async () => {
    sent.length = 0;
    const rows = await listAttentionRetentionCandidates(db, { companyId, issueIds: [target, randomUUID()] });
    expect(rows.map(row => [row.sourceKind, row.issueId])).toEqual([["failed_run", target]]);
    expect(await blocks("source_candidates")).toBeLessThan(500);
  });

  it("does not unpack failed runs pushed off the page by earlier sources", async () => {
    const blocked = await db.insert(issues).values(Array.from({ length: 101 }, (_, n) => ({
      companyId, title: String(n), status: "blocked",
    }))).returning({ id: issues.id });
    const sorted = blocked.map(row => row.id).sort();
    sent.length = 0;
    const rows = await listAttentionRetentionCandidates(db, { companyId }, {
      sourceKind: "blocker_attention", sourceId: sorted[0]!,
    });
    expect(rows.map(row => row.sourceId)).toEqual(sorted.slice(1));
    expect(await blocks("source_candidates")).toBeLessThan(500);
    const next = await listAttentionRetentionCandidates(db, { companyId }, {
      sourceKind: "blocker_attention", sourceId: sorted.at(-1)!,
    });
    expect(next).toHaveLength(40);
    expect(next.map(row => row.issueId)).toContain(target);
  });
});
