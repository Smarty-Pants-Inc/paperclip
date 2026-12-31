// test-budget:allow-standalone-db: measure executor temp writes in an isolated session with a fixed work_mem.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, companies, createDb, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { blockerRunsStatements } from "../services/execution-blocker-queries.js";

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

it("reads blocker keys without spooling unrelated fields or turning missing keys into nulls", async () => {
  await db.execute(sql`update heartbeat_runs set runner_profile_json = jsonb_build_object(
    'adapterDispatch', jsonb_build_object('ignored', 1), 'nativeWorkspaceSync', null,
    'nativeExecutionInput', jsonb_build_object('schema', 'input', 'workspace', null, 'ignored', repeat('y', 6000000)))
    where id = ${runId}`);
  sent.length = 0;
  const [run] = await blockerRunsStatements(db, "single").execute({ companyId, runId });
  expect(run?.contextSnapshot).toEqual({ issueId, taskId: null });
  expect(run?.runnerProfileJson).toEqual({ adapterDispatch: { adapterType: null }, nativeWorkspaceSync: null,
    nativeExecutionInput: { schema: "input", workspace: null } });
  expect(await tempBlocks('from "heartbeat_runs"')).toBe(0);
});

it("does not spool unrelated context fields on company and agent run pages", async () => {
  const state = createHeartbeatRunState(db);
  for (const agent of [undefined, agentId]) {
    sent.length = 0;
    const rows = await state.listRuns(companyId, agent, 2, { summary: true, offset: agent ? 0 : 1 });
    expect(rows.at(-1)).toMatchObject({ id: runId, contextSnapshot: { issueId } });
    expect(await tempBlocks("paged_runs_cte")).toBe(0);
  }
});

it("keeps the result preview without spooling unrelated result fields", async () => {
  await db.execute(sql`update heartbeat_runs set result_json = jsonb_build_object(
    'summary', 'Ready', 'ignored', repeat('z', 6000000)) where company_id = ${companyId} and id <> ${runId}`);
  const state = createHeartbeatRunState(db);
  for (const summary of [true, false]) {
    sent.length = 0;
    const [row] = await state.listRuns(companyId, agentId, 1, { summary });
    expect(row?.resultJson).toMatchObject({ summary: "Ready" });
    expect(await tempBlocks("paged_runs_cte")).toBe(0);
  }
});
