// test-budget:allow-standalone-db: counts the rows that one statement looks at.
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";
import { loadChatRunLifecycleMilestoneScopes } from "../services/chat-run-publications.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// One agent can hold most open chats and a large part of all runs. The company-wide search for news to publish
// must then look at each run and each chat a few times, not at every run once for each chat.
describe.skipIf(!support.supported)("the company-wide search for news in open chats", () => {
  type Plan = { "Node Type": string; "Relation Name"?: string; "CTE Name"?: string; "Actual Loops": number; "Actual Rows": number;
    "Rows Removed by Filter"?: number; "Rows Removed by Index Recheck"?: number; Plans?: Plan[] };
  const chats = 300, reviewerRuns = 900, otherRuns = 3_000, publications = 30_000;
  const id = (kind: string, number: string) => `('${kind}0000000-0000-4000-8000-' || lpad((${number})::text, 12, '0'))::uuid`;
  const companyId = "10000000-0000-4000-8000-000000000001";
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const sent: Array<{ query: string; params: unknown[] }> = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("chat-milestone-read-size-");
    db = createDb(database.connectionString, { maxConnections: 1 });
    const run = (text: string) => db.execute(sql.raw(text));
    // Company 1 has agents 1 to 21 and most runs, 13 other companies have 1,000 agents with one run each. Agent 1 reviews.
    const company = (agent: string) => `case when ${agent} <= 21 then 1 else 2 + ${agent} % 13 end`;
    await run(`insert into companies (id, name, issue_prefix) select ${id("1", "n")}, 'Company ' || n, 'C' || n from generate_series(1, 14) n`);
    await run(`insert into agents (id, company_id, name) select ${id("2", "n")}, ${id("1", company("n"))}, 'Agent ' || n from generate_series(1, 1021) n`);
    await run(`insert into tool_applications (id, company_id, name, type) values (${id("3", "1")}, '${companyId}', 'Chat', 'chat')`);
    await run(`insert into tool_connections (id, company_id, application_id, uid, name, transport, connection_purpose)
      values (${id("4", "1")}, '${companyId}', ${id("3", "1")}, 'chat', 'Chat', 'chat_sdk', 'channel')`);
    await run(`insert into chat_endpoints (id, company_id, connection_id, provider, public_id, assigned_agent_id)
      values (${id("5", "1")}, '${companyId}', ${id("4", "1")}, 'slack', 'chat', ${id("2", "1")})`);
    await run(`insert into issues (id, company_id, title) select ${id("a", "n")}, '${companyId}', 'Task ' || n from generate_series(1, 1000) n`);
    await run(`insert into chat_conversations (company_id, endpoint_id, issue_id, external_conversation_id, external_label, state)
      select '${companyId}', ${id("5", "1")}, ${id("a", "n")}, 'chat ' || n, 'Chat', 'waiting' from generate_series(1, ${chats}) n`);
    // The reviewer's runs belong to the open chats, except each tenth, which names no task. The search looks back
    // 24 hours: one in five of the reviewer's runs changed in that time.
    await run(`insert into heartbeat_runs (company_id, agent_id, status, updated_at, context_snapshot)
      select ${id("1", company("agent"))}, ${id("2", "agent")}, 'failed',
        now() - case when agent = 1 and n % 5 > 0 then interval '3 days' else interval '1 hour' end,
        jsonb_build_object('source', 'chat:slack') || case when agent > 21 or n % 10 = 0 then '{}'::jsonb
          else jsonb_build_object('issueId', ${id("a", `case when agent = 1 then 1 + n % ${chats} else 1 + n % 1000 end`)}) end
      from (select n, case when n <= ${reviewerRuns} then 1 when n % 3 > 0 then 2 + n % 20 else 22 + n / 3 % 1000 end as agent
        from generate_series(1, ${reviewerRuns + otherRuns}) n) run`);
    // News of earlier runs, long published.
    await run(`insert into chat_publications (company_id, endpoint_id, conversation_id, issue_id, idempotency_key, payload, state)
      select '${companyId}', ${id("5", "1")}, c.id, c.issue_id, 'run:' || gen_random_uuid() || ':failed:' || c.endpoint_id, '{}', 'published'
      from chat_conversations c, generate_series(1, ${publications / chats}) n`);
    await run("vacuum analyze");
    db.$client.options.debug = (_connection, query, params) => { sent.push({ query, params: [...params] }); };
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  const nodes = (node: Plan): Plan[] => [node, ...(node.Plans ?? []).flatMap(nodes)];
  const looked = (plan: Plan, match: (node: Plan) => boolean) => nodes(plan).filter(match).reduce((sum, node) => sum + node["Actual Loops"]
    * (node["Actual Rows"] + (node["Rows Removed by Filter"] ?? 0) + (node["Rows Removed by Index Recheck"] ?? 0)), 0);
  async function plan(scope: { companyId: string; issueId?: string } = { companyId }) {
    sent.length = 0;
    await loadChatRunLifecycleMilestoneScopes(db, scope);
    const search = sent.find(({ query }) => query.includes("chat_milestone_runs"))!;
    const [row] = await db.$client.unsafe(`explain (analyze, format json) ${search.query}`, search.params as never[]);
    return (row!["QUERY PLAN"] as [{ Plan: Plan }])[0].Plan;
  }

  it("does not walk all runs of an agent for each of its open chats", async () => {
    expect(looked(await plan(), node => node["Relation Name"] === "heartbeat_runs")).toBeLessThan(3 * (reviewerRuns + otherRuns));
  });

  it("does not compare each chat with each run whose news is not published", async () => {
    expect(looked(await plan(), node => node["CTE Name"] === "active_conversations")).toBeLessThan(3 * chats);
  });

  it("does not read all published news of the company to check one task", async () => {
    // Task 6 has an open chat and three runs of the reviewer in the last 24 hours.
    const [{ issueId }] = await db.execute(sql.raw(`select ${id("a", "6")} as "issueId"`)) as unknown as [{ issueId: string }];
    expect(looked(await plan({ companyId, issueId }), node => node["Relation Name"] === "chat_publications")).toBeLessThan(publications / 10);
  });
});
