import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { sql } from "drizzle-orm";
import { agents, companies, createDb } from "@paperclipai/db";
import { OWNABLE_KINDS } from "../services/recovery/ownership-registry.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The ownership reconciler lists every ownable kind's in-progress records on each pass. On a server with a long
// run history, a kind whose listing cannot use an index reads the whole run table every pass, though only a few
// rows are in progress. This seeds a run history of realistic width and size, holds a handful of in-progress rows,
// and reads each kind's first page the way a pass does, on a prepared connection after its plan has gone generic.
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const HISTORY = Number(process.env.OWNERSHIP_PAGE_READS_HISTORY ?? 60_000);
const PAGE = 200;
const REPEATS = 7;
// A page of in-progress records reads a few hundred blocks at most; a kind past this walks the run history.
const BLOCK_CEILING = Number(process.env.OWNERSHIP_PAGE_READS_BLOCK_CEILING ?? 2_000);

describeEmbeddedPostgres("ownership reconciler page reads on a long run history", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let reader: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();

  const blocks = async () => {
    await reader.execute(sql`select pg_stat_force_next_flush()`);
    await reader.execute(sql`select pg_stat_clear_snapshot()`);
    const [row] = await reader.execute<{ total: string }>(sql`
      select (coalesce(sum(heap_blks_hit + heap_blks_read), 0) + coalesce(sum(idx_blks_hit + idx_blks_read), 0)
        + coalesce(sum(coalesce(toast_blks_hit, 0) + coalesce(toast_blks_read, 0)), 0))::text as total
      from pg_statio_user_tables`);
    return Number(row!.total);
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-ownership-page-reads-", { localOnly: true });
    db = createDb(temporary.connectionString);
    reader = createDb(temporary.connectionString, { maxConnections: 1, prepare: true });
    await db.insert(companies).values({ id: companyId, name: "Ownership page reads", issuePrefix: "OPR" });
    await db.insert(agents).values({ id: agentId, companyId, name: "History agent" });
    // A finished run history: wide snapshots and results, as a long-lived server's runs carry.
    await db.execute(sql`
      insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, started_at, finished_at, created_at, updated_at,
        result_json, runner_profile_json, context_snapshot, usage_json)
      select ${companyId}::uuid, ${agentId}::uuid,
        (array['succeeded','succeeded','succeeded','failed','cancelled','timed_out'])[1 + (n % 6)],
        case when n % 10 = 0 then 'legacy' else 'native' end,
        now() - make_interval(secs => n * 7), now() - make_interval(secs => n * 7 - 5),
        now() - make_interval(secs => n * 7), now() - make_interval(secs => n * 7 - 5),
        jsonb_build_object('summary', repeat('r', 1500), 'presentationDecision', jsonb_build_object('commentId', gen_random_uuid()::text)),
        jsonb_build_object('nativeWorkspaceSync', jsonb_build_object('state', 'committed', 'workspaceId', gen_random_uuid()::text),
          'profile', repeat('p', 1200)),
        jsonb_build_object('issueId', gen_random_uuid()::text, 'note', repeat('c', 900)),
        jsonb_build_object('inputTokens', n, 'outputTokens', n)
      from generate_series(1, ${HISTORY}) as n`);
    // The few runs that are in progress now.
    await db.execute(sql`
      insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, started_at, created_at, updated_at, runner_profile_json)
      select ${companyId}::uuid, ${agentId}::uuid, (array['running','running','queued','scheduled_retry'])[1 + (n % 4)], 'native',
        now(), now(), now(), jsonb_build_object('profile', repeat('p', 1200))
      from generate_series(1, 40) as n`);
    await db.execute(sql`vacuum analyze`);
  }, 600_000);

  afterAll(async () => {
    await reader?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it("reads each kind's first page without walking the run history", async () => {
    const report: Array<{ kind: string; blocks: number; ms: number; records: number }> = [];
    for (const kind of OWNABLE_KINDS) {
      if (kind.storage !== "database" || !kind.listInProgress) continue;
      // A pass repeats on a 30 s cadence: the plan a long-lived connection keeps is the one that counts.
      for (let repeat = 0; repeat < REPEATS - 1; repeat += 1) await kind.listInProgress(reader as never, PAGE, 0);
      const before = await blocks();
      const started = process.hrtime.bigint();
      const listed = await kind.listInProgress(reader as never, PAGE, 0);
      const ms = Number(process.hrtime.bigint() - started) / 1e6;
      const after = await blocks();
      report.push({ kind: kind.id, blocks: after - before, ms: Math.round(ms * 10) / 10, records: listed.records.length });
    }
    report.sort((left, right) => right.blocks - left.blocks);
    console.log(`OWNERSHIP_PAGE_READS history=${HISTORY} ${JSON.stringify(report)}`);
    const walking = report.filter(entry => entry.blocks > BLOCK_CEILING);
    expect(walking, `kinds that walk the run history: ${JSON.stringify(walking)}`).toEqual([]);
  }, 600_000);
});
