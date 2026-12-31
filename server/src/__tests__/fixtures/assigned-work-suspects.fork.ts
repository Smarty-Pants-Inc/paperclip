// Run the production sweep in its own process, on one prepared connection.
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { heartbeatService } from "../../services/heartbeat.js";
import { assignedWorkSweep } from "../../services/recovery/assigned-work-sweep.js";

const db = createDb(process.env.SWEEP_TEST_DATABASE!, {
  maxConnections: 1, prepare: true, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0,
});
const heartbeat = heartbeatService(db);
const sweep = assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup });

async function counters() {
  await db.execute(sql`select pg_stat_force_next_flush()`);
  const [row] = await db.execute<{ heap: number; indexes: number }>(sql`
    select (heap_blks_read + heap_blks_hit)::int as heap, (idx_blks_read + idx_blks_hit)::int as indexes
    from pg_statio_user_tables where relname = 'heartbeat_runs'`);
  return row!;
}

async function measure<T>(run: () => Promise<T>) {
  for (let i = 0; i < 6; i++) await run();
  const before = await counters();
  const start = performance.now();
  const value = await run();
  const ms = Number((performance.now() - start).toFixed(3));
  const after = await counters();
  const heap = after.heap - before.heap;
  return { value, cost: { heap, blocks: heap + after.indexes - before.indexes, ms } };
}

try {
  // Keep the reads on the backend that flushes the counters.
  await db.execute(sql`set max_parallel_workers_per_gather = 0`);
  const rows = await db.execute<{ id: string; company: string; n: number }>(sql`
    select id, company_id as company, issue_number as n from issues where issue_number <= 301 order by issue_number`);
  const companyId = rows[0]!.company;
  const numbers = new Map(rows.map(row => [row.id, row.n]));
  const ids = (values: Iterable<string>) => Array.from(values, id => numbers.get(id)!).sort((a, b) => a - b);
  async function suspects(scope: Parameters<typeof sweep.listSuspects>[0]) {
    const { value, cost } = await measure(() => sweep.listSuspects(scope, null, 100));
    return { ...cost, ids: ids(value.map(row => row.id)) };
  }
  // A stale board reference cannot match a recent failure.
  const pointScope = { companyId, issueId: rows[5]!.id };
  const point = await suspects(pointScope);
  const list = await suspects({ companyId, issueIds: [...rows.slice(0, 25), rows[35]!, rows[100]!, rows[300]!].map(r => r.id) });
  const page = await suspects({});
  // Include a live run, as when a suspect starts work before the recheck.
  const batchIds = [...rows.slice(10, 34), rows[35]!].map(row => row.id);
  const readBatch = () => sweep.prefetchBatch(companyId, batchIds);
  const batch = await measure(readBatch);
  function summary({ value, cost }: typeof batch) {
    return { ...cost, ids: ids(value.keys()),
      scheduled: ids([...value].filter(([, row]) => row.facts.savedWorkRecovery?.state === "scheduled").map(([id]) => id)),
      live: ids([...value].filter(([, row]) => row.facts.activeRuns.length).map(([id]) => id)) };
  }
  const checks = [];
  for (const issueId of batchIds) {
    checks.push(await sweep.checkIssue({ companyId, issueId, preloaded: batch.value.get(issueId)! }));
  }
  const [auto] = await db.execute<{ generic: number; custom: number }>(sql`
    select generic_plans::int as generic, custom_plans::int as custom from pg_prepared_statements
    where statement like 'select /* paperclip:prepare-long */ %'`);
  // Auto can keep choosing custom plans even after the sixth call.
  await db.execute(sql`set plan_cache_mode = force_generic_plan`);
  const genericPoint = await suspects(pointScope);
  const longHistory = await suspects({ companyId, issueId: batchIds[0]! });
  const genericBatch = await measure(readBatch);
  const [plan] = await db.execute<{ plans: number }>(sql`
    select coalesce(sum(generic_plans), 0)::int as plans from pg_prepared_statements
    where statement like 'select /* paperclip:prepare-long */ %'`);
  const first = checks[0]?.verdict;
  console.log(JSON.stringify({ point, list, page, batch: summary(batch), genericPoint, longHistory,
    genericBatch: summary(genericBatch), auto, genericPointPlans: plan!.plans, outcomes: checks.map(check => check?.outcome),
    intent: first?.kind === "ok" && first.clause === "pending_intent" ? first.intent : null }));
} finally {
  await heartbeat.drainActiveRunExecutions();
  await db.$client.end({ timeout: 1 });
}
