// Fork-only: how often PostgreSQL's automatic ANALYZE reads heartbeat_runs, on a real database.
//
// Every event allocation updates the run's row, and each changed tuple counts toward the table's next automatic
// ANALYZE. One ANALYZE samples 30,000 rows and evaluates every partial-index predicate and index expression on each
// of them, detoasting the large jsonb values: it is the second statement of the database at peak load. The migration
// sets a per-table autovacuum_analyze_scale_factor so ANALYZE stays on and runs 10 times less often.
//
// This file drives a real PostgreSQL cluster only through SQL and its own autovacuum:
//   1. after a tenth of the table has changed (what the default allows), autovacuum vacuums the table but does not
//      analyze it; once the migration's option is removed (the table as it was), the same changes bring an ANALYZE;
//   2. the plans of the statements that read the table are the same under statistics that are a whole table of
//      updates and a fifth of new rows old as under freshly analyzed ones.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "@paperclipai/db";
import { recoveryPostgresSupport as support, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const ROWS = 20_000;
const COMPANY = (expression: string) => `('00000000-0000-4000-8000-' || lpad((${expression})::text, 12, '0'))::uuid`;
const AGENT = (expression: string) => `('10000000-0000-4000-8000-' || lpad((${expression})::text, 12, '0'))::uuid`;
// A cluster this file started may have its autovacuum settings changed; a shared server may not.
const privateCluster = !process.env.PAPERCLIP_TEST_DATABASE_URL && !process.env.PAPERCLIP_TEST_POSTGRES_ADMIN_URL;

(support.supported ? describe : describe.skip)("automatic ANALYZE of heartbeat_runs", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  const run = async <T extends Record<string, unknown>>(text: string) => [...(await db.$client.unsafe(text))] as unknown as T[];
  // The rows below name companies and agents that are not rows: foreign keys are not checked for this session.
  const asReplica = async (text: string) => {
    const session = await db.$client.reserve();
    try {
      await session.unsafe("set session_replication_role = replica");
      await session.unsafe(text);
    } finally {
      await session.unsafe("reset session_replication_role");
      session.release();
    }
  };
  const count = async (column: "autoanalyze_count" | "autovacuum_count") => Number((await run<{ n: string }>(
    `select ${column} as n from pg_stat_user_tables where relname = 'heartbeat_runs'`))[0]!.n);
  const idleAutovacuum = async () => (await run<{ n: string }>(
    `select count(*) as n from pg_stat_activity where backend_type = 'autovacuum worker'`))[0]!.n === "0";

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("heartbeat-runs-analyze-");
    db = createDb(temporary.connectionString);
    const seed = await db.$client.reserve();
    try {
      // Rows of the size a production run has: result, context, profile and usage values of several KB, a span index.
      await seed.unsafe(`set session_replication_role = replica;
        create temp table pool as select g as id,
          (select string_agg(md5(g::text || k::text), '') from generate_series(1, 18) k) as small,
          (select string_agg(md5(g::text || k::text || 'm'), '') from generate_series(1, 100) k) as mid,
          (select string_agg(md5(g::text || k::text || 'b'), '') from generate_series(1, 200) k) as big
          from generate_series(1, 400) g;
        insert into heartbeat_runs (id, company_id, agent_id, scope_kind, invocation_source, status, started_at, finished_at,
          error, exit_code, usage_json, result_json, runtime_mode, runner_profile_json, native_issue_id, native_session_id,
          driver_kind, next_event_seq, native_source_cursors, log_excerpt_ref, log_span_index, stdout_excerpt, stderr_excerpt,
          error_code, controller_process, legacy_process_settlement, process_host_hash, liveness_state, context_snapshot,
          created_at, updated_at, cost_accounting_pending)
        select gen_random_uuid(), ${COMPANY("g % 20")}, ${AGENT("g % 400")},
          'company', (array['on_demand','timer','assignment','automation'])[1 + g % 4],
          case when g > ${ROWS - 30} then 'running' when g > ${ROWS - 60} then 'queued'
            else (array['succeeded','succeeded','succeeded','succeeded','succeeded','succeeded','succeeded','failed','cancelled','timed_out'])[1 + g % 10] end,
          now() - ((${ROWS} - g) * interval '30 seconds'), now() - ((${ROWS} - g) * interval '30 seconds') + interval '2 minutes',
          case when g % 10 = 7 then p.small end, case when g % 10 = 7 then 1 else 0 end,
          jsonb_build_object('inputTokens', g, 'outputTokens', g % 977, 'detail', p.mid),
          jsonb_build_object('summary', p.mid || p.small, 'responsePublication', jsonb_build_object('state', 'published'), 'trace', p.big),
          case when g % 10 < 7 then 'native' else 'legacy' end,
          jsonb_build_object('driver', 'x', 'nativeWorkspaceSync', jsonb_build_object('state', (array['prepared','released'])[1 + g % 2],
            'workspaceId', 'ws-' || (g % 300)), 'env', p.mid),
          case when g % 10 < 7 then gen_random_uuid() end, case when g % 10 < 7 then gen_random_uuid() end,
          'driver_' || (g % 4), 1 + g % 400, jsonb_build_object('src', g % 400),
          jsonb_build_object('attemptId', md5(g::text), 'offset', g),
          jsonb_build_object('attemptId', md5(g::text), 'ranges', (select jsonb_agg(jsonb_build_object('offset', k * 4096,
            'length', 4096, 'count', 17, 'firstSeq', k * 17)) from generate_series(1, 40) k)),
          case when g % 4 = 0 then p.mid end, case when g % 6 = 0 then p.small end,
          case when g % 10 = 7 then 'adapter_failed' end,
          case when g % 10 >= 7 then jsonb_build_object('bootId', md5(g::text), 'pid', g) end,
          case when g % 10 >= 7 then jsonb_build_object('state', 'settled', 'detail', p.small) end,
          md5((g % 40)::text), (array['healthy','blocked','idle'])[1 + g % 3],
          jsonb_build_object('issueId', md5(g::text), 'taskId', md5(g::text || 't'), 'taskKey', 'T-' || g,
            'wakeCommentId', case when g % 4 = 0 then md5(g::text || 'w') end,
            'paperclipIssue', jsonb_build_object('id', md5(g::text || 'i'), 'description', p.big || p.mid),
            'paperclipSecretRedactions', case when g % 50 = 0 then jsonb_build_array('a') else '[]'::jsonb end, 'prompt', p.big),
          now() - ((${ROWS} - g) * interval '30 seconds'), now() - ((${ROWS} - g) * interval '30 seconds') + interval '3 minutes',
          g % 211 = 0
        from generate_series(1, ${ROWS}) g join pool p on p.id = 1 + (g * 7919) % 400;
        insert into issues (id, company_id, title, checkout_run_id, execution_run_id, execution_workspace_id)
        select gen_random_uuid(), ${COMPANY("h.rn % 20")}, 'task ' || h.rn,
          case when h.rn % 3 = 0 then h.id end, case when h.rn % 3 = 1 then h.id end, case when h.rn % 5 = 0 then gen_random_uuid() end
        from (select id, row_number() over (order by id) rn from heartbeat_runs) h where h.rn % 8 = 0`);
    } finally {
      await seed.unsafe("reset session_replication_role");
      seed.release();
    }
    await run("vacuum (analyze) heartbeat_runs");
    await run("analyze issues");
  }, 180_000);

  afterAll(async () => {
    await temporary?.cleanup();
  });

  it("the migration keeps automatic ANALYZE on and sets heartbeat_runs' scale factor to one table of changes", async () => {
    const [row] = await run<{ options: string[] | null }>(`select reloptions as options from pg_class where oid = 'heartbeat_runs'::regclass`);
    const options = row?.options ?? [];
    const scaleFactor = options.find(option => option.startsWith("autovacuum_analyze_scale_factor="));
    expect(Number(scaleFactor?.split("=")[1])).toBe(1);
    expect(options.filter(option => option.startsWith("autovacuum_enabled="))).toEqual([]);
  });

  it.skipIf(!privateCluster)("autovacuum analyzes after a table's worth of changes, not after a tenth of one", async () => {
    await run(`alter system set autovacuum_naptime = '1s'`);
    await run(`alter system set autovacuum_vacuum_cost_delay = 0`);
    await run(`select pg_reload_conf()`);
    await expect.poll(idleAutovacuum, { timeout: 60_000, interval: 250 }).toBe(true);
    const analyzedBefore = await count("autoanalyze_count");
    const vacuumedBefore = await count("autovacuum_count");
    // A tenth of the table is 2,000 changed tuples, the default's trigger. Change 6,000: a third of the table, with
    // 4,050 dead tuples to make autovacuum visit the table in the same pass.
    await run(`update heartbeat_runs set next_event_seq = next_event_seq + 1, updated_at = now(),
      native_source_cursors = jsonb_set(coalesce(native_source_cursors, '{}'::jsonb), array['src'], to_jsonb(next_event_seq))
      where id in (select id from heartbeat_runs order by id limit 6000)`);
    await run(`select pg_stat_force_next_flush()`);

    // With the migration: autovacuum reaches the table (it vacuums it), and when its worker has finished the pass
    // (a table due for both is vacuumed and analyzed by one worker) the statistics are the ones it had.
    await expect.poll(() => count("autovacuum_count"), { timeout: 90_000, interval: 250 }).toBeGreaterThan(vacuumedBefore);
    await expect.poll(idleAutovacuum, { timeout: 90_000, interval: 250 }).toBe(true);
    expect(await count("autoanalyze_count")).toBe(analyzedBefore);

    // Without it, as the table was: the same changed tuples bring an ANALYZE.
    await run(`alter table heartbeat_runs reset (autovacuum_analyze_scale_factor)`);
    await expect.poll(() => count("autoanalyze_count"), { timeout: 90_000, interval: 250 }).toBeGreaterThan(analyzedBefore);
    await run(`alter table heartbeat_runs set (autovacuum_analyze_scale_factor = 1.0)`);
  }, 240_000);

  it("the plans of the statements that read heartbeat_runs do not change with older statistics", async () => {
    const C = "00000000-0000-4000-8000-000000000003";
    const A = "10000000-0000-4000-8000-000000000023";
    const [runRow] = await run<{ run_id: string }>(`select id::text as run_id from heartbeat_runs where company_id = '${C}' order by id limit 1 offset 17`);
    const runId = runRow!.run_id;
    const pairs = JSON.stringify(Array.from({ length: 50 }, (_, index) => ({ id: randomUUID(), companyId: C,
      sourceIssueId: index % 2 === 0 ? runId : randomUUID() })));
    const statements: Record<string, string> = {
      "event allocator update": `update heartbeat_runs set next_event_seq = next_event_seq + 3::integer, updated_at = now(),
          native_source_cursors = jsonb_set(coalesce(native_source_cursors, '{}'::jsonb), array['src'::text], to_jsonb(7::bigint))
        where id = '${runId}'::uuid and company_id = '${C}'::uuid and agent_id = '${A}'::uuid
          and coalesce((native_source_cursors ->> 'src'::text)::bigint, 0) = 6::bigint
          and next_event_seq = (select next_event_seq from heartbeat_runs where id = '${runId}'::uuid)
        returning next_event_seq - 3::integer as first_seq`,
      "run list, company": `select id, status, created_at from heartbeat_runs where company_id = '${C}' order by created_at desc, id desc limit 50`,
      "run list, agent": `select id, status, created_at from heartbeat_runs where company_id = '${C}' and agent_id = '${A}' order by created_at desc, id desc limit 50`,
      "run list, live": `select id, status from heartbeat_runs where company_id = '${C}' and status in ('queued', 'running')
        order by case when status = 'running' then 0 else 1 end, created_at desc nulls first, id desc limit 100`,
      "run list, task": `select id from heartbeat_runs where company_id = '${C}' and (context_snapshot ->> 'issueId') = '${runId}' order by created_at desc limit 20`,
      "ownership, legacy lease": `select id, company_id, issue_id, status, controller_boot_id, controller_lease_expires_at from heartbeat_runs
        where runtime_mode = 'legacy' and status = 'running' and controller_boot_id is not null and controller_lease_expires_at > now()
        order by id limit 501 offset 0`,
      "ownership, accounting debt": `select id, company_id from heartbeat_runs where cost_accounting_pending = true
        and status in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted') order by id limit 501 offset 0`,
      "ownership, queued": `select id, company_id from heartbeat_runs where status = 'queued' order by id limit 501 offset 0`,
      "ownership, workspace sync": `select id, company_id from heartbeat_runs
        where runner_profile_json->'nativeWorkspaceSync'->>'state' = 'prepared' order by id limit 501 offset 0`,
      "terminal-workspace active-run check": `SELECT workspace.id::text AS id
        FROM jsonb_to_recordset('${pairs}'::jsonb) AS workspace(id uuid, "companyId" uuid, "sourceIssueId" uuid)
        WHERE EXISTS (
          SELECT 1 FROM issues linked
          JOIN heartbeat_runs live_run ON live_run.company_id = linked.company_id
            AND live_run.id IN (linked.checkout_run_id, linked.execution_run_id)
            AND live_run.status IN ('queued', 'running')
          WHERE linked.company_id = workspace."companyId"
            AND (linked.execution_workspace_id = workspace.id OR linked.id = workspace."sourceIssueId"))`,
    };
    type PlanNode = { "Node Type": string; "Relation Name"?: string; "Index Name"?: string; "Join Type"?: string; Plans?: PlanNode[] };
    const shape = (node: PlanNode): string => `${node["Node Type"]}${node["Join Type"] ? `/${node["Join Type"]}` : ""}${
      node["Relation Name"] ? ` ${node["Relation Name"]}` : ""}${node["Index Name"] ? ` ${node["Index Name"]}` : ""}${
      node.Plans?.length ? ` [${node.Plans.map(shape).join(", ")}]` : ""}`;
    const plans = async () => {
      const out: Record<string, string> = {};
      for (const [name, text] of Object.entries(statements)) {
        const [row] = await run<{ "QUERY PLAN": { Plan: PlanNode }[] }>(`explain (format json, costs off) ${text}`);
        out[name] = shape(row!["QUERY PLAN"][0]!.Plan);
      }
      return out;
    };

    // The planner prices an index-only scan by the share of pages marked all-visible. VACUUM marks none while any other
    // transaction holds an older snapshot, and that changes plans by itself. This case is about the age of the
    // statistics, so both readings get the same share, and autovacuum leaves the two tables alone.
    const plansAllVisible = async () => {
      await run(`select pg_restore_relation_stats('schemaname', 'public', 'relname', relname::text, 'relallvisible', relpages)
        from pg_class where oid in ('heartbeat_runs'::regclass, 'issues'::regclass)`);
      return plans();
    };
    await run(`alter table heartbeat_runs set (autovacuum_enabled = false)`);
    await run(`alter table issues set (autovacuum_enabled = false)`);

    // This file's earlier case made autovacuum visit every second; the changes below must not be analyzed meanwhile.
    if (privateCluster) {
      await run(`alter system reset autovacuum_naptime`);
      await run(`alter system reset autovacuum_vacuum_cost_delay`);
      await run(`select pg_reload_conf()`);
    }
    await run(`analyze heartbeat_runs`);
    // The table's statistics age: every run row is updated once more and a fifth as many new runs arrive, mostly
    // finished, some running. No ANALYZE runs after these changes.
    await run(`update heartbeat_runs set next_event_seq = next_event_seq + 5, updated_at = now(),
      native_source_cursors = jsonb_build_object('src', next_event_seq)`);
    await asReplica(`insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, created_at, updated_at, context_snapshot)
      select ${COMPANY("g % 20")}, ${AGENT("g % 400")},
        case when g % 200 = 0 then 'running' else (array['succeeded','succeeded','succeeded','succeeded','succeeded','succeeded','succeeded','succeeded','succeeded','failed'])[1 + g % 10] end,
        'native', now() + g * interval '1 second', now(), jsonb_build_object('issueId', md5(g::text || 'n'))
      from generate_series(1, ${ROWS / 5}) g`);
    // As in production, autovacuum keeps vacuuming (it updates the table's row and page counts) while analyzing less often.
    await run(`vacuum heartbeat_runs`);
    const older = await plansAllVisible();
    await run(`analyze heartbeat_runs`);
    const fresh = await plansAllVisible();
    expect(older).toEqual(fresh);
  }, 180_000);
});
