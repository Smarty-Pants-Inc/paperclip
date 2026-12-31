import "../services/heartbeat.js";
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, companies, createDb, issues, preparedStatementStats } from "@paperclipai/db";
import { nativeRunProjectionWork } from "../services/native-runtime/native-run-projection-work.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// test-budget:allow-standalone-db: count slots on a fresh client, including discovery's second page.
it("pins only the first projection read for a task, a run or both", async () => {
  const database = await startEmbeddedPostgresTestDatabase("projection-pins-");
  const db = createDb(database.connectionString, { prepare: true, maxConnections: 1 });
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Projection", issuePrefix: "PRJ" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Recover", assigneeAgentId: agentId });
    // 101 results ready for projection. The contracts themselves are outside discovery.
    await db.transaction(async tx => {
      await tx.execute(sql`set local session_replication_role = replica`);
      await tx.execute(sql`insert into heartbeat_runs (company_id, agent_id, scope_kind, issue_id, native_issue_id, completion_contract_id, status, runtime_mode)
        select ${companyId}, ${agentId}, 'issue', ${issueId}, ${issueId}, gen_random_uuid(), 'running', 'native' from generate_series(1, 101)`);
      await tx.execute(sql`insert into native_run_results (company_id, issue_id, run_id, completion_contract_id,
          server_fingerprint, schema_status, result_json, canonical_sha256)
        select company_id, native_issue_id, id, completion_contract_id, id::text, 'accepted',
          '{"terminal":{"runTerminalState":"succeeded"}}', 'x' from heartbeat_runs where company_id = ${companyId}`);
      await tx.execute(sql`insert into native_run_finalizations (company_id, issue_id, run_id, result_id, phase)
        select company_id, issue_id, run_id, id, 'committed' from native_run_results where company_id = ${companyId}`);
    });

    const work = nativeRunProjectionWork(db);
    const marked: unknown[][] = [];
    db.$client.options.debug = (_, text, params) => {
      if (text.includes("paperclip:prepare-pin:")) marked.push(params.slice());
    };
    const all = await work.load();
    expect(all).toHaveLength(101);
    expect(await work.load({ companyId })).toEqual(all);
    expect(marked).toEqual([]);

    const runId = all[0]!.id;
    expect(await work.load({ companyId, issueId })).toEqual(all);
    expect(await work.load({ companyId, runId })).toEqual([all[0]]);
    expect(await work.load({ companyId, issueId, runId })).toEqual([all[0]]);
    expect(await work.load({ companyId: randomUUID(), issueId, runId })).toEqual([]);
    // One mark per load, not per page or per branch. Different values must share the same slot.
    expect(marked.map(params => params[0])).toEqual(["projection", "projection", "projection", "projection"]);
    expect(marked.flat()).not.toContain(all[99]!.id); // second-page cursor
    expect(preparedStatementStats(db)?.pinned).toBe(3);
    const plans = await db.execute(sql`select statement from pg_prepared_statements
      where statement like 'select /* paperclip:prepare-pin:native.run-projection */ %'`);
    expect(plans).toHaveLength(3);
  } finally {
    await db.$client.end({ timeout: 1 });
    await database.cleanup();
  }
}, 120_000);
