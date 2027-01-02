import { randomUUID } from "node:crypto";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "@paperclipai/db";
import { costService } from "../services/costs.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describeDb = support.supported ? describe : describe.skip;

/** The question as it was before: every run of the company, checked one by one. */
function everyRunSql(companyId: string, issueId: string, excludeRoot: boolean) {
  return sql`
    WITH RECURSIVE issue_tree(id) AS (
      SELECT id::text FROM issues
      WHERE company_id = ${companyId} AND hidden_at IS NULL AND harness_kind IS NULL
        AND ${excludeRoot ? sql`parent_id = ${issueId}` : sql`id = ${issueId}`}
      UNION ALL
      SELECT child.id::text FROM issues child JOIN issue_tree ON child.parent_id::text = issue_tree.id
      WHERE child.company_id = ${companyId} AND child.hidden_at IS NULL AND child.harness_kind IS NULL
    )
    SELECT count(DISTINCT run.id)::int AS "runCount",
      coalesce(sum(extract(epoch from (coalesce(run.finished_at, now()) - run.started_at)) * 1000), 0)::double precision AS "runtimeMs"
    FROM heartbeat_runs run
    WHERE run.company_id = ${companyId} AND run.started_at IS NOT NULL AND (
      run.context_snapshot ->> 'issueId' IN (SELECT id FROM issue_tree)
      OR EXISTS (SELECT 1 FROM activity_log log JOIN issue_tree ON log.entity_id = issue_tree.id
        WHERE log.company_id = ${companyId} AND log.entity_type = 'issue' AND log.run_id = run.id))`;
}

type Sum = { runCount: number; runtimeMs: number };

describeDb("a task's cost summary reads only the runs of its tree", () => {
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  const companies = [randomUUID(), randomUUID()];
  const agents = [randomUUID(), randomUUID()];
  let tasks: string[] = [];

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("issue-cost-summary-tree-runs-");
    db = createDb(tempDb.connectionString);
    for (const [i, company] of companies.entries()) {
      await db.execute(sql`insert into companies (id, name, issue_prefix) values (${company}, ${`Made-up ${i}`}, ${`MU${i}`})`);
      await db.execute(sql`insert into agents (id, company_id, name) values (${agents[i]}, ${company}, 'Made-up agent')`);
    }
    // 600 tasks in the first company, ten children under each; some hidden,
    // some of the test harness, with visible children below them.
    await db.execute(sql`
      insert into issues (id, company_id, parent_id, title, status, hidden_at, harness_kind)
      select ('00000000-0000-4000-8000-' || lpad(n::text, 12, '0'))::uuid, ${companies[0]},
        case when n >= 10 then ('00000000-0000-4000-8000-' || lpad((n / 10)::text, 12, '0'))::uuid end,
        'Task ' || n, 'todo', case when n % 37 = 0 then now() end, case when n % 41 = 0 then 'skill_test' end
      from generate_series(1, 600) n`);
    // 6,000 runs: a third names a task in its context, the rest names none,
    // some haven't started, some are still going.
    await db.execute(sql`
      insert into heartbeat_runs (id, company_id, agent_id, status, started_at, finished_at, context_snapshot)
      select ('00000000-0000-4000-9000-' || lpad(n::text, 12, '0'))::uuid, ${companies[0]}, ${agents[0]}, 'succeeded',
        case when n % 11 > 0 then timestamptz '2026-04-10' + n * interval '1 minute' end,
        case when n % 11 > 0 and n % 13 > 0 then timestamptz '2026-04-10' + n * interval '1 minute' + (n % 97) * interval '1.5 seconds' end,
        case when n % 3 = 0 then jsonb_build_object('issueId', '00000000-0000-4000-8000-' || lpad((1 + n % 600)::text, 12, '0')) else '{}'::jsonb end
      from generate_series(1, 6000) n`);
    // Activity ties runs to tasks: to the same task again, to another one of
    // the same tree, twice over, and for runs that name no task themselves.
    await db.execute(sql`
      insert into activity_log (company_id, run_id, actor_type, actor_id, action, entity_type, entity_id)
      select ${companies[0]}, case when n % 17 > 0 then ('00000000-0000-4000-9000-' || lpad((1 + n % 3000)::text, 12, '0'))::uuid end,
        'agent', 'made-up', 'issue.updated', case when n % 19 = 0 then 'project' else 'issue' end,
        '00000000-0000-4000-8000-' || lpad((1 + (n * 7) % 600)::text, 12, '0')
      from generate_series(1, 9000) n`);
    // The other company's run and its entry name a task of the first one.
    const foreignRun = randomUUID();
    await db.execute(sql`
      insert into heartbeat_runs (id, company_id, agent_id, status, started_at, finished_at, context_snapshot)
      values (${foreignRun}, ${companies[1]}, ${agents[1]}, 'succeeded', now() - interval '1 hour', now(),
        '{"issueId":"00000000-0000-4000-8000-000000000001"}')`);
    await db.execute(sql`
      insert into activity_log (company_id, run_id, actor_type, actor_id, action, entity_type, entity_id)
      values (${companies[0]}, ${foreignRun}, 'agent', 'made-up', 'issue.updated', 'issue', '00000000-0000-4000-8000-000000000001')`);
    await db.execute(sql`analyze issues, heartbeat_runs, activity_log`);
    tasks = [1, 2, 3, 7, 9, 12, 37, 41, 55, 60, 370, 599].map((n) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`);
  }, 120_000);

  afterAll(async () => {
    await tempDb?.cleanup();
  });

  it("gives the same count and the same time as going through every run", async () => {
    const counts: number[] = [];
    for (const task of tasks) {
      for (const excludeRoot of [false, true]) {
        // Both in one transaction: now() is the same for runs still going.
        const [before, after] = await db.transaction(async (tx) => {
          const old = (await tx.execute(everyRunSql(companies[0]!, task, excludeRoot))) as unknown as Sum[];
          const summary = await costService(tx as unknown as typeof db).issueTreeSummary(companies[0]!, task, { excludeRoot });
          return [old[0]!, summary];
        });
        expect(after.runCount, `${task} ${excludeRoot}`).toBe(before.runCount);
        expect(Math.abs(after.runtimeMs - before.runtimeMs), `${task} ${excludeRoot}`).toBeLessThan(1);
        counts.push(after.runCount);
      }
    }
    // The comparison is worth something only if the sums differ and aren't all empty.
    expect(Math.max(...counts)).toBeGreaterThan(100);
    expect(new Set(counts).size).toBeGreaterThan(5);
  });

  it("counts a run that belongs to the task only through the activity log", async () => {
    const task = randomUUID();
    const run = randomUUID();
    await db.execute(sql`insert into issues (id, company_id, title, status) values (${task}, ${companies[0]}, 'Only through activity', 'todo')`);
    await db.execute(sql`
      insert into heartbeat_runs (id, company_id, agent_id, status, started_at, finished_at, context_snapshot)
      values (${run}, ${companies[0]}, ${agents[0]}, 'succeeded', '2026-04-10T00:00:00Z', '2026-04-10T00:02:00Z', '{}')`);
    for (let i = 0; i < 2; i += 1) {
      await db.execute(sql`
        insert into activity_log (company_id, run_id, actor_type, actor_id, action, entity_type, entity_id)
        values (${companies[0]}, ${run}, 'agent', 'made-up', 'issue.updated', 'issue', ${task})`);
    }
    expect(await costService(db).issueTreeSummary(companies[0]!, task)).toMatchObject({ runCount: 1, runtimeMs: 120_000 });
  });

  it("never goes through all runs, tasks or activity, whichever plan is used", async () => {
    let asked: SQL | undefined;
    const spy = new Proxy(db, {
      get(target, key, receiver) {
        if (key === "execute") return (query: SQL) => { asked = query; return target.execute(query); };
        const value = Reflect.get(target, key, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    await costService(spy).issueTreeSummary(companies[0]!, tasks[8]!);
    const query = new PgDialect().sqlToQuery(asked!);
    for (const mode of ["force_custom_plan", "force_generic_plan"]) {
      const plan = await db.transaction(async (tx) => {
        await tx.execute(sql.raw(`set local plan_cache_mode = ${mode}`));
        await tx.execute(sql.raw(`prepare summary_${mode} as ${query.sql}`));
        const values = query.params.map((value) => `'${String(value).replace(/'/g, "''")}'`).join(", ");
        const rows = await tx.execute(sql.raw(`explain execute summary_${mode}(${values})`));
        return (rows as unknown as Array<Record<string, string>>).map((row) => row["QUERY PLAN"]).join("\n");
      });
      expect(plan, mode).not.toMatch(/Seq Scan/);
      expect(plan, mode).toContain("heartbeat_runs_company_ctx_issue_created_idx");
      expect(plan, mode).toContain("activity_log_company_entity_created_idx");
    }
  });
});
