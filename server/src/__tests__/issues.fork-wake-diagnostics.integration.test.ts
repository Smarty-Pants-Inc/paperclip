// test-budget:allow-standalone-db: isolate buffer counts for the four wake payload paths.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { agents, companies, createDb, issues } from "@paperclipai/db";
import { expect, it } from "vitest";
import { issueService } from "../services/issues.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

it("checks all four wake targets without unpacking a large payload four times", async () => {
  const cluster = await startEmbeddedPostgresTestDatabase("wake-diagnostics-");
  const db = createDb(cluster.connectionString);
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: "TST" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Target" });
    await db.execute(sql`insert into agent_wakeup_requests (company_id, agent_id, source, reason, requested_at, payload)
      select ${companyId}, ${agentId}, 'assignment', n::text, now() - n * interval '1 minute',
        jsonb_build_object('data', (select string_agg(md5(g::text), '') from generate_series(1, 4096) g)) ||
        case n
          when 1 then jsonb_build_object('issueId', ${issueId}::text)
          when 2 then jsonb_build_object('issueId', 'other', 'taskId', ${issueId}::text)
          when 3 then jsonb_build_object('_paperclipWakeContext', jsonb_build_object('issueId', ${issueId}::text))
          when 4 then jsonb_build_object('_paperclipWakeContext', jsonb_build_object('taskId', ${issueId}::text))
          else '{}'::jsonb end
      from generate_series(1, 40) n`);
    const sent: Array<{ query: string; params: unknown[] }> = [];
    db.$client.options.debug = (_, query, params) => {
      if (query.startsWith("select ") && query.includes('from "agent_wakeup_requests"')) sent.push({ query, params: [...params] });
    };
    const page = await issueService(db).getWakeDiagnostics(issueId);
    expect(page.wakeRequests.map(row => row.reason)).toEqual(["1", "2", "3", "4"]);
    expect(page.truncatedWakeRequests).toBe(false);
    const { query, params } = sent[0]!;
    const [row] = await db.$client.unsafe(`explain (analyze, buffers, format json) ${query}`, params as never[]);
    const { Plan } = (row!["QUERY PLAN"] as [{ Plan: Record<string, number> }])[0];
    expect(Plan["Shared Hit Blocks"]! + Plan["Shared Read Blocks"]!).toBeLessThan(1_500);
  } finally {
    await db.$client.end();
    await cluster.cleanup();
  }
}, 60_000);
