import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { nativeProgressPageStatement } from "../services/chat-native-progress.js";
import { readGitHubResponseRuns } from "../services/chat-channels/github/response-run-state.js";
import { fixedLimit, rowsOfLists } from "../services/prepared-pins.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork: PostgreSQL plans a prepared statement anew at every call as long as the plan it could keep looks dearer to it. A limit or a list that
// is a parameter makes it look dearer than it is. PostgreSQL itself counts here which plans it used (pg_prepared_statements).
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("plans PostgreSQL keeps", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("kept-plans-");
    db = createDb(temporary.connectionString, { prepare: true, maxConnections: 1 });
    await db.insert(companies).values({ id: companyId, name: "Plans", issuePrefix: "PLN" });
    await db.insert(agents).values({ id: agentId, companyId, name: "A", status: "running", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    // Many finished runs of many tasks, forty that run, and a long record of events for each of those.
    await db.execute(sql`insert into ${heartbeatRuns} (company_id, agent_id, status, runtime_mode, native_issue_id, context_snapshot, created_at)
      select ${companyId}::uuid, ${agentId}::uuid, 'succeeded', 'native', case when n % 50 = 0 then ${issueId}::uuid end,
        jsonb_build_object('issueId', case when n % 50 = 0 then ${issueId}::text else gen_random_uuid()::text end), now() - n * interval '1 minute' from generate_series(1, 20000) as n`);
    await db.execute(sql`insert into ${heartbeatRuns} (company_id, agent_id, status, runtime_mode, native_issue_id)
      select ${companyId}::uuid, ${agentId}::uuid, 'running', 'native', ${issueId}::uuid from generate_series(1, 40)`);
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type) select r.company_id, r.id, r.agent_id, n, 'workspace.ready'
      from heartbeat_runs r cross join generate_series(1, 2000) as n where r.status = 'running'`);
    await db.execute(sql`analyze`);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** Runs it ten times on one connection: PostgreSQL makes a plan for the values five times and then chooses. */
  async function keeps(run: () => Promise<unknown>, part: string) {
    for (let n = 0; n < 10; n++) await run();
    const rows = await db.execute<{ kept: number; own: number }>(sql`select generic_plans::int as kept, custom_plans::int as own from pg_prepared_statements
      where statement like ${`%${part}%`} and statement not like '%pg_prepared_statements%' order by generic_plans + custom_plans desc limit 1`);
    return rows[0];
  }

  it("the page of native progress", async () => {
    const { statement, values } = nativeProgressPageStatement(db, { since: new Date(0), scope: { companyId, issueId }, cursor: null, pageSize: 200 });
    expect(await keeps(() => statement.execute(values), "safe_native_progress_latest_event")).toEqual({ kept: 5, own: 5 });
  }, 60_000);

  it("the latest run of one GitHub request", async () => {
    const request = { companyId, endpointId: randomUUID(), agentId, issueId, deliveryId: randomUUID(), sourceMessageId: null };
    expect(await keeps(() => readGitHubResponseRuns(db, [request as never]), "github_response_request")).toEqual({ kept: 5, own: 5 });
  }, 60_000);

  it("a list of one entry gives the same rows as the list written with more, and a limit that is no whole number is refused", async () => {
    const read = (ids: string[], names: (string | null)[]) => db.execute(sql`select r.id, r.name, r.ordinal::int as ordinal from ${rowsOfLists("r", [
      { name: "id", type: "uuid", values: ids }, { name: "name", type: "text", values: names }])} order by r.ordinal limit ${fixedLimit(5)}`);
    const [a, b] = [randomUUID(), randomUUID()];
    expect([...await read([a], [null])]).toEqual([{ id: a, name: null, ordinal: 1 }]);
    expect([...await read([a, b], ["it's", null])]).toEqual([{ id: a, name: "it's", ordinal: 1 }, { id: b, name: null, ordinal: 2 }]);
    expect([...await read([], [])]).toEqual([]);
    for (const limit of [-1, 1.5, Number.NaN, Infinity]) expect(() => fixedLimit(limit)).toThrow("invalid fixed limit");
  });
});
