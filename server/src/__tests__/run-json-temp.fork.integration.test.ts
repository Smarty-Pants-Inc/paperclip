// test-budget:allow-standalone-db: measure executor temp writes in an isolated session with a fixed work_mem.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, companies, createDb, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";

const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
let cluster: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
const sent: Array<{ query: string; params: unknown[] }> = [];

beforeAll(async () => {
  cluster = await startEmbeddedPostgresTestDatabase("run-json-temp-");
  db = createDb(cluster.connectionString, { maxConnections: 1 });
  await db.execute(sql`set work_mem = '4MB'`);
  await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: "TST" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
  await db.execute(sql`insert into heartbeat_runs (id, company_id, agent_id, status, created_at, context_snapshot)
    values (${runId}, ${companyId}, ${agentId}, 'failed', now() - interval '1 minute',
      jsonb_build_object('issueId', ${issueId}::text, 'taskId', null, 'unused', repeat('x', 6000000))),
      (gen_random_uuid(), ${companyId}, ${agentId}, 'succeeded', now(), null)`);
  db.$client.options.debug = (_, query, params) => { sent.push({ query, params: [...params] }); };
}, 60_000);
afterAll(async () => { await db?.$client.end(); await cluster?.cleanup(); });

async function tempBlocks(fragment: string) {
  const { query, params } = sent.find(call => call.query.includes(fragment))!;
  const [row] = await db.$client.unsafe(`explain (analyze, buffers, format json) ${query}`, params as never[]);
  return (row!["QUERY PLAN"] as [{ Plan: { "Temp Written Blocks": number } }])[0].Plan["Temp Written Blocks"];
}

it("does not spool unrelated context fields on company and agent run pages", async () => {
  const state = createHeartbeatRunState(db);
  for (const agent of [undefined, agentId]) {
    sent.length = 0;
    const rows = await state.listRuns(companyId, agent, 2, { summary: true, offset: agent ? 0 : 1 });
    expect(rows.at(-1)).toMatchObject({ id: runId, contextSnapshot: { issueId } });
    expect(await tempBlocks("paged_runs_cte")).toBe(0);
  }
});
