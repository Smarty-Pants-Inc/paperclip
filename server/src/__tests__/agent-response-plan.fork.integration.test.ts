import "../services/heartbeat.js";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { agents, companies, createDb, type Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { readNativeResponsePresentationCandidates } from "../services/native-runtime/native-response-presentation-query.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// On older databases the planner cannot use the partial index to avoid opening the large contexts.
// Only 308 of this agent's 10,000 finished turns have a finalization to check; 48 need an answer.
async function seed(db: Db, companyId: string, agentId: string) {
  await db.execute(sql`drop index if exists heartbeat_runs_native_succeeded_unpresented_idx`);
  await db.insert(companies).values({ id: companyId, name: "History", issuePrefix: "HST" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Builder", adapterType: "process" });
  await db.execute(sql`insert into issues (id, company_id, title, status, assignee_agent_id)
    select md5('issue' || n)::uuid, ${companyId}, 'Task ' || n, 'in_progress', ${agentId} from generate_series(0,99) n`);
  await db.transaction(async tx => {
    await tx.execute(sql`set local session_replication_role = replica`);
    await tx.execute(sql`insert into heartbeat_runs (id, company_id, agent_id, status, runtime_mode, native_issue_id,
        completion_contract_id, native_phase, finished_at, context_snapshot, result_json)
      select md5('run' || n)::uuid, ${companyId}, ${agentId}, 'succeeded', 'native', md5('issue' || n % 100)::uuid,
        md5('contract' || n)::uuid, 'committed', now(), jsonb_build_object('skipIssueComment', n > 48, 'history',
          (select string_agg(md5(i::text), '') from generate_series(1, 100) i)), '{}'::jsonb
      from generate_series(1,10000) n`);
    await tx.execute(sql`insert into native_run_results (id, company_id, issue_id, run_id, turn_id, completion_contract_id,
        server_fingerprint, schema_status, result_json, canonical_sha256)
      select md5('result' || n)::uuid, ${companyId}, md5('issue' || n % 100)::uuid, md5('run' || n)::uuid, 't', md5('contract' || n)::uuid,
        'f' || n, 'accepted', '{"terminal":{"runTerminalState":"succeeded","reportedWorkDisposition":"done","turnTerminalState":"completed"},
          "result":{"schema":"paperclip.run_result.v1","reportedWorkDisposition":"done"}}', 'd' from generate_series(1,308) n`);
    await tx.execute(sql`insert into native_run_finalizations (run_id, company_id, issue_id, phase, result_id, assessment_id, decision_id)
      select md5('run' || n)::uuid, ${companyId}, md5('issue' || n % 100)::uuid, 'committed', md5('result' || n)::uuid,
        md5('assessment' || n)::uuid, md5('decision' || n)::uuid from generate_series(1,308) n`);
    await tx.execute(sql`insert into status_decisions (id, company_id, issue_id, run_id, assessment_id, decision_version, policy_version,
        from_status, to_status, reason_code, decision_json, decision_digest, application_state)
      select md5('decision' || n)::uuid, ${companyId}, md5('issue' || n % 100)::uuid, md5('run' || n)::uuid, md5('assessment' || n)::uuid,
        n, '1', 'in_progress', 'done', 'done', '{}', 'd' || n, 'applied' from generate_series(1,308) n`);
  });
  await db.execute(sql`analyze heartbeat_runs, native_run_results, native_run_finalizations, status_decisions, issues`);
}

it("reads no more shared blocks than the original agent query without the succeeded-unpresented index", async () => {
  const temporary = await startEmbeddedPostgresTestDatabase("agent-response-plan-");
  const db = createDb(temporary.connectionString, { prepare: true, maxConnections: 1 });
  const client = db.$client;
  const companyId = randomUUID(), agentId = randomUUID();
  try {
    await seed(db, companyId, agentId);
    // Actual driver text and bind order captured on 52477a9f, not a rewrite of the query under test.
    const original = (await readFile(new URL("./fixtures/native-response-presentation-agent.fork.sql", import.meta.url), "utf8")).trimEnd();
    const args = [1, companyId, agentId, 100, companyId, agentId, 100, 100];
    const direct = { prepare: false };
    const expected = await client.unsafe(original, args, direct).values();
    expect(expected).toHaveLength(48);
    const sent = vi.spyOn(client, "unsafe");
    try {
      for (let n = 0; n < 10; n++) {
        const rows = await readNativeResponsePresentationCandidates(db, { companyId, agentId });
        expect(rows.map(row => Object.values(row))).toEqual([...expected]);
      }
      const [text, values = []] = sent.mock.calls.at(-1)!;
      const [cached] = await client.unsafe(
        "select quote_ident(name) as name, generic_plans, custom_plans from pg_prepared_statements where statement = $1", [text], direct);
      // Measure the plan the application actually used, not a custom EXPLAIN of a cached statement.
      const blocks = async (query: string, params: NonNullable<Parameters<typeof client.unsafe>[1]>) => {
        const [row] = await client.unsafe(`explain (analyze, buffers, timing off, format json) ${query}`, params, direct);
        const plan = row!["QUERY PLAN"][0].Plan;
        return plan["Shared Hit Blocks"] + plan["Shared Read Blocks"];
      };
      const reference = await blocks(original, args);
      const literals = values.map(v => `'${String(v).replaceAll("'", "''")}'`).join(", ");
      const actual = cached ? await blocks(`execute ${cached.name}(${literals})`, []) : await blocks(text, values);
      console.log("BLOCKS agent", { actual, reference, generic: Number(cached?.generic_plans ?? 0), custom: Number(cached?.custom_plans ?? 0) });
      expect(actual).toBeLessThanOrEqual(reference);
      expect(cached).toBeUndefined();
      // The one change since: a task's turn that ended waiting is looked for as well, for a day.
      const before = `("disposition" in ('done', 'needs_review') or `;
      expect(original.split(before)).toHaveLength(2);
      expect(text).toBe(original.replace(before, `${before}"disposition" = 'yielded' and "heartbeat_runs"."finished_at" > now() - interval '24 hours' or `));
      expect(values).toEqual(args);
    } finally { sent.mockRestore(); }
  } finally { await client.end({ timeout: 1 }); await temporary.cleanup(); }
}, 120_000);
