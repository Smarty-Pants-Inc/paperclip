// test-budget:allow-standalone-db: isolate buffer counts for the wake diagnostics searches.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { agents, companies, createDb, issues } from "@paperclipai/db";
import { expect, it } from "vitest";
import { issueService } from "../services/issues.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

type Plan = Record<string, unknown> & { Plans?: Plan[] };

it("finds a task's requests and history without reading the company's", async () => {
  const cluster = await startEmbeddedPostgresTestDatabase("wake-diagnostics-");
  const db = createDb(cluster.connectionString);
  try {
    const companyId = randomUUID(), otherCompanyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID();
    const issueId = randomUUID(), child = randomUUID();
    await db.insert(companies).values([{ id: companyId, name: "Test", issuePrefix: "TST" }, { id: otherCompanyId, name: "Other", issuePrefix: "OTH" }]);
    await db.insert(agents).values([{ id: agentId, companyId, name: "Agent" }, { id: otherAgentId, companyId: otherCompanyId, name: "Other" }]);
    await db.insert(issues).values([{ id: issueId, companyId, title: "Target" }, { id: child, companyId, title: "Child", parentId: issueId }]);
    // Eight requests name the task; the other company's, an old one and one with an oversized field don't count.
    await db.execute(sql`insert into agent_wakeup_requests (company_id, agent_id, source, reason, requested_at, payload)
      select ${companyId}::uuid, ${agentId}::uuid, 'assignment', n::text, now() - n * interval '1 minute',
        jsonb_build_object('data', (select string_agg(md5((n * g)::text), '') from generate_series(1, 256) g)) || case n
          when 1 then jsonb_build_object('issueId', ${issueId}::text)
          when 2 then jsonb_build_object('issueId', 'other', 'taskId', ${issueId}::text)
          when 3 then jsonb_build_object('_paperclipWakeContext', jsonb_build_object('issueId', ${issueId}::text))
          when 4 then jsonb_build_object('_paperclipWakeContext', jsonb_build_object('taskId', ${issueId}::text))
          when 5 then jsonb_build_object('taskId', ${issueId}::text)
          when 6 then jsonb_build_object('issueId', ${issueId}::text, 'taskId', ${issueId}::text)
          when 7 then jsonb_build_object('issueId', ${issueId}::text, 'taskId', 'other')
          when 8 then jsonb_build_object('issueId', 'a', 'taskId', 'b', '_paperclipWakeContext', jsonb_build_object('issueId', 'c', 'taskId', ${issueId}::text))
          when 9 then jsonb_build_object('taskId', ${issueId}::text || repeat('x', 9000))
          else jsonb_build_object('issueId', md5(n::text), '_paperclipWakeContext', jsonb_build_object('issueId', md5(n::text))) end
      from generate_series(1, 4000) n`);
    await db.execute(sql`insert into agent_wakeup_requests (company_id, agent_id, source, reason, requested_at, payload) values
      (${companyId}, ${agentId}, 'assignment', 'old', now() - interval '60 days', jsonb_build_object('issueId', ${issueId}::text)),
      (${otherCompanyId}, ${otherAgentId}, 'assignment', 'foreign', now(), jsonb_build_object('taskId', ${issueId}::text))`);
    await db.execute(sql`insert into activity_log (company_id, actor_id, action, entity_type, entity_id, details, created_at)
      select ${companyId}::uuid, 'system', case when n <= 4 then 'issue.tree_hold_wakeup_deferred' else 'issue.updated' end,
        case n when 1 then 'issue' else 'run' end, case when n = 1 then ${issueId}::text else md5(n::text) end,
        case n when 2 then jsonb_build_object('issueId', ${issueId}::text, 'n', n) when 3 then jsonb_build_object('rootIssueId', ${issueId}::text, 'n', n)
          else jsonb_build_object('n', n, 'data', repeat(md5(n::text), 8)) end, now() - n * interval '1 minute'
      from generate_series(1, 20000) n`);
    await db.$client.unsafe("vacuum analyze agent_wakeup_requests");
    await db.$client.unsafe("vacuum analyze activity_log");

    const sent: Array<{ query: string; params: unknown[] }> = [];
    db.$client.options.debug = (_, query, params) => {
      if (/^select .* from "(agent_wakeup_requests|activity_log)"/s.test(query)) sent.push({ query, params: [...params] });
    };
    const page = await issueService(db).getWakeDiagnostics(issueId);
    expect(page.wakeRequests.map(row => row.reason)).toEqual(["1", "2", "3", "4", "5", "6", "7", "8"]);
    expect(page.activityRecords.map(row => row.details?.n ?? "entity")).toEqual([1, 2, 3]);
    expect(page.truncatedWakeRequests).toBe(false);
    const capped = await issueService(db).getWakeDiagnostics(issueId, { maxWakeRequests: 3 });
    expect(capped.wakeRequests.map(row => row.reason)).toEqual(["1", "2", "3"]);
    expect(capped.truncatedWakeRequests).toBe(true);
    const subtree = await issueService(db).getSubtreeDiagnostics(issueId);
    expect(subtree.activityRecordsByIssueId.get(issueId)?.length).toBe(3);

    // The servers prepare their statements, so both kinds of plan have to use the indexes.
    expect(sent.length).toBeGreaterThanOrEqual(2);
    for (const { query, params } of sent.slice(0, 2)) for (const mode of ["force_custom_plan", "force_generic_plan"]) {
      await db.$client.begin(async tx => {
        await tx.unsafe(`set local plan_cache_mode = ${mode}`);
        await tx.unsafe(`prepare diagnostics as ${query}`);
        const values = params.map(value => `'${String(value instanceof Date ? value.toISOString() : value).replaceAll("'", "''")}'`);
        const [row] = await tx.unsafe(`explain (analyze, buffers, format json) execute diagnostics(${values.join(", ")})`);
        await tx.unsafe("deallocate diagnostics");
        const plan = (row!["QUERY PLAN"] as [{ Plan: Plan }])[0].Plan;
        const pages = Number(plan["Shared Hit Blocks"]) + Number(plan["Shared Read Blocks"]);
        expect(pages, `${mode}: ${query.slice(0, 60)}`).toBeLessThan(250);
      });
    }
  } finally {
    await db.$client.end();
    await cluster.cleanup();
  }
}, 120_000);
