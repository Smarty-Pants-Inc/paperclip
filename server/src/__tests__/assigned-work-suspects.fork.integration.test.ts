import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { createDb, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";

async function seed(db: Db) {
  await db.execute(sql`insert into companies (id, name, issue_prefix)
    values (md5('one')::uuid, 'One', 'ONE'), (md5('two')::uuid, 'Two', 'TWO')`);
  await db.execute(sql`insert into agents (id, company_id, name, adapter_type, status)
    select md5('agent' || n)::uuid, md5(case when n <= 90 then 'one' else 'two' end)::uuid,
      'Builder ' || n, 'paperclip_runner', 'idle' from generate_series(1, 100) n`);
  await db.execute(sql`insert into issues (id, company_id, assignee_agent_id, title, issue_number, status,
      created_at, updated_at, blocked_transition_at)
    select md5('issue' || n)::uuid, a.company_id, a.id, 'Build ' || n, n,
      case when n <= 10 then 'blocked' when n <= 100 then 'in_progress' when n <= 300 then 'todo'
        when n % 10 = 0 then 'cancelled' else 'done' end,
      now() - interval '30 days', now() - interval '1 hour', case when n <= 10 then now() - interval '1 hour' end
    from generate_series(1, 20000) n join agents a on a.id =
      md5('agent' || case when n <= 18000 then n % 90 + 1 else n % 10 + 91 end)::uuid`);
  // Five runs per task on average. Give one task a long history and
  // place the recent failures at the end, as after sustained activity.
  await db.execute(sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, status, created_at, finished_at, context_snapshot)
    select md5('run' || n)::uuid, i.company_id, i.assignee_agent_id, i.id,
      case when n <= 10 then 'failed' else 'succeeded' end,
      now() - interval '2 hours' - n * interval '15 seconds', now() - interval '1 hour' - (case when n = 18001 then 0 else n end) * interval '15 seconds',
      jsonb_build_object('issueId', i.id, 'taskId', i.id, 'summary', repeat('x', 700))
    from generate_series(1, 100000) n join issues i on i.issue_number =
      case when n > 98000 then 11 else (n - 1) % 20000 + 1 end
    order by n <= 10, n`);
  await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, issue_id, status, context_snapshot)
    select company_id, assignee_agent_id, id, 'running', case when issue_number = 13 then jsonb_build_object('taskId', id)
        else jsonb_build_object('issueId', id, 'taskId', md5('issue13')::uuid) end
    from issues where issue_number = 13 or issue_number between 36 and 100`);
  await db.execute(sql`insert into agent_wakeup_requests (company_id, agent_id, source, status, payload, created_at, finished_at, run_id)
    select company_id, agent_id, 'automation', 'completed', jsonb_build_object('issueId', issue_id),
      created_at, finished_at, id from heartbeat_runs where finished_at is not null`);
  await db.execute(sql`insert into agent_wakeup_requests (company_id, agent_id, source, status, payload)
    select company_id, assignee_agent_id, 'assignment', 'queued', jsonb_build_object('issueId', id)
    from issues where issue_number between 101 and 300`);
  // Holds 2..6 refer to malformed, noncanonical, foreign, absent and stale runs.
  await db.execute(sql`insert into issue_recovery_actions (company_id, source_issue_id, kind, status, owner_type,
      cause, fingerprint, next_action, evidence)
    select company_id, id, 'stranded_assigned_issue', case when issue_number <= 10 then 'escalated' else 'resolved' end,
      'board', 'configuration_incomplete', id::text, 'Review the failure',
      jsonb_build_object('latestRunId', case issue_number when 2 then 'invalid'
        when 3 then upper(md5('run3')::uuid::text) when 4 then md5('run18001')::uuid::text
        when 5 then null when 6 then md5('run20006')::uuid::text
        else md5('run' || issue_number)::uuid::text end)
    from issues where issue_number <= 10 or issue_number between 301 and 5300`);
  await db.execute(sql`insert into issue_recovery_actions (company_id, source_issue_id, kind, status, owner_type,
      cause, fingerprint, next_action, evidence)
    select company_id, id, 'workspace_recovery', 'active', 'system', 'native_workspace_sync_out_retry_exhausted',
      id::text, 'Recover', jsonb_build_object('runId', case issue_number when 12 then 'bad' else run_id end,
        'systemRecovery', jsonb_build_object('schema', 'paperclip.system-recovery.v1', 'policyVersion', 1,
          'state', 'scheduled', 'nextAttemptAt', extract(epoch from now() + interval '1 hour') * 1000, 'sourceRunId', run_id),
        'workspaceRecovery', jsonb_build_object('schema', 'paperclip.workspace-recovery.v1', 'runId', run_id))
    from (select *, md5('run' || issue_number)::uuid::text as run_id from issues where issue_number in (11, 12)) s`);
  await db.execute(sql`insert into agent_task_sessions (company_id, agent_id, adapter_type, task_key, goal_status, goal_desired_state)
    select company_id, assignee_agent_id, 'paperclip_runner', id::text, 'paused', 'paused'
    from issues where issue_number between 11 and 35`);
  await db.execute(sql`analyze issues, agents, heartbeat_runs, agent_wakeup_requests, issue_recovery_actions, agent_task_sessions`);

}

it("checks assigned work without walking finished runs for each suspect or recovery", async () => {
  const database = await startEmbeddedPostgresTestDatabase("assigned-work-suspects-");
  const db = createDb(database.connectionString);
  try {
    await seed(db);
    const fixture = fileURLToPath(new URL("./fixtures/assigned-work-suspects.fork.ts", import.meta.url));
    const { stdout } = await promisify(execFile)(process.execPath, ["--import", import.meta.resolve("tsx"), fixture], {
      env: { ...process.env, SWEEP_TEST_DATABASE: database.connectionString },
      timeout: 120_000,
    });
    const result = JSON.parse(stdout.trim().split("\n").at(-1)!);
    console.info("Assigned work:", JSON.stringify(result));
    const open = Array.from({ length: 25 }, (_, i) => i + 11);
    const batch = [...open.slice(0, 24), 36];
    const eligible = [1, 7, 8, 9, 10, ...open];
    expect(result.page.ids).toEqual(eligible);
    expect(result.list.ids).toEqual(eligible.filter(n => n <= 25));
    expect(result.point.ids).toEqual([]);
    expect(result.longHistory.ids).toEqual([11]);
    expect(result.genericPoint.ids).toEqual([]);
    expect(result.genericPointPlans).toBeGreaterThan(0);
    for (const facts of [result.batch, result.genericBatch]) {
      expect(facts.ids).toEqual(batch);
      expect(facts.scheduled).toEqual([11]);
      expect(facts.live).toEqual([36]);
    }
    expect(result.outcomes).toEqual(batch.map(() => "ok"));
    expect(result.intent).toBe("saved_work_recovery");
    // Allow index probes and planning overhead, not one pass over the
    // 14k-block history. Times are diagnostic only.
    for (const key of ["point", "genericPoint", "list", "page", "batch", "genericBatch"]) {
      expect.soft(result[key].blocks, key).toBeLessThan(5000);
    }
    expect(result.longHistory.heap).toBeLessThan(100);
  } finally {
    await db.$client.end({ timeout: 1 });
    await database.cleanup();
  }
}, 240_000);
