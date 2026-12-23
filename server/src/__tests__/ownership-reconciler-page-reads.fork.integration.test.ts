import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { sql } from "drizzle-orm";
import { agents, companies, createDb, issues } from "@paperclipai/db";
import { OWNABLE_KINDS, type OwnableKind } from "../services/recovery/ownership-registry.js";
import { LEGACY_RECOVERY_CAUSE } from "../services/legacy-execution-recovery.js";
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
// Run rows one candidate of the held-preparation listing may read: its index entry and its run row.
const RUN_ROWS_PER_CANDIDATE = 2;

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

  /** Run-table rows read so far: index entries and sequential rows, as the statistics collector counts them. */
  const runRowsRead = async () => {
    await reader.execute(sql`select pg_stat_force_next_flush()`);
    await reader.execute(sql`select pg_stat_clear_snapshot()`);
    const [row] = await reader.execute<{ total: string }>(sql`
      select ((select coalesce(sum(seq_tup_read), 0) from pg_stat_user_tables where relname = 'heartbeat_runs')
        + (select coalesce(sum(idx_tup_read), 0) from pg_stat_user_indexes where relname = 'heartbeat_runs'))::text as total`);
    return Number(row!.total);
  };

  /** One kind's first page as a pass reads it: after its prepared plan has gone generic, with what it read and its time. */
  const measure = async (kind: OwnableKind) => {
    // A pass repeats on a 30 s cadence: the plan a long-lived connection keeps is the one that counts.
    for (let repeat = 0; repeat < REPEATS - 1; repeat += 1) await kind.listInProgress!(reader as never, PAGE, 0);
    const before = await blocks();
    const rowsBefore = await runRowsRead();
    const started = process.hrtime.bigint();
    const listed = await kind.listInProgress!(reader as never, PAGE, 0);
    const ms = Number(process.hrtime.bigint() - started) / 1e6;
    const rowsAfter = await runRowsRead();
    const after = await blocks();
    return { kind: kind.id, blocks: after - before, runRows: rowsAfter - rowsBefore, ms: Math.round(ms * 10) / 10,
      records: listed.records.length };
  };

  /** Finished runs with the wide snapshots and results a long-lived server's runs carry. */
  const seedHistory = async (count: number, offset: number) => {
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
      from generate_series(${offset + 1}::int, ${offset + count}::int) as n`);
    await db.execute(sql`vacuum analyze`);
  };

  /**
   * Legacy runs interrupted in preparation, each with its legacy-execution hold. A held one keeps the hold that
   * blocks replay, which the listing lists. A settled one is in the state restart recovery leaves it in
   * (legacy-execution-recovery.ts, the preparation settlement): the run stays interrupted, legacy and preparing with
   * no resolved runtime mode, and its hold is resolved as a false positive with replay allowed.
   */
  const seedPreparations = async (issueId: string, count: number, state: "held" | "settled") => {
    const settled = state === "settled";
    await db.execute(sql`
      with runs as (
        insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, execution_stage, started_at, finished_at,
          created_at, updated_at, result_json, context_snapshot)
        select ${companyId}::uuid, ${agentId}::uuid, 'interrupted', 'legacy', 'preparing', now(), now(), now(), now(),
          case when ${settled}::boolean then jsonb_build_object('executionRecovery', jsonb_build_object('kind', 'bootstrap',
            'providerWorkStarted', false, 'preparationSettledAt', now()::text)) else '{}'::jsonb end,
          jsonb_build_object('issueId', ${issueId}::text)
        from generate_series(1, ${count}::int)
        returning id
      )
      insert into issue_recovery_actions (company_id, source_issue_id, kind, status, outcome, cause, fingerprint, evidence,
        next_action, resolved_at)
      select ${companyId}::uuid, ${issueId}::uuid, 'active_run_watchdog', 'resolved',
        case when ${settled}::boolean then 'false_positive' else 'blocked' end,
        ${LEGACY_RECOVERY_CAUSE}, 'legacy-execution:' || runs.id::text,
        jsonb_build_object('runId', runs.id::text, 'automaticRecovery', jsonb_build_object('policy', 'preserve_without_replay_v1',
          'replay', case when ${settled}::boolean then 'allowed' else 'blocked' end))
          || case when ${settled}::boolean then jsonb_build_object('bootstrapPreparationSettledAt', now()::text,
            'bootstrapPreparationContinuation', 'pending') else '{}'::jsonb end,
        'Held for replay.', now()
      from runs`);
    await db.execute(sql`vacuum analyze`);
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-ownership-page-reads-", { localOnly: true });
    db = createDb(temporary.connectionString);
    reader = createDb(temporary.connectionString, { maxConnections: 1, prepare: true });
    await db.insert(companies).values({ id: companyId, name: "Ownership page reads", issuePrefix: "OPR" });
    await db.insert(agents).values({ id: agentId, companyId, name: "History agent" });
    await seedHistory(HISTORY, 0);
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
    const report: Array<Awaited<ReturnType<typeof measure>>> = [];
    for (const kind of OWNABLE_KINDS) {
      if (kind.storage !== "database" || !kind.listInProgress) continue;
      report.push(await measure(kind));
    }
    report.sort((left, right) => right.blocks - left.blocks);
    console.log(`OWNERSHIP_PAGE_READS history=${HISTORY} ${JSON.stringify(report)}`);
    const walking = report.filter(entry => entry.blocks > BLOCK_CEILING);
    expect(walking, `kinds that walk the run history: ${JSON.stringify(walking)}`).toEqual([]);
  }, 600_000);

  it("lists held preparations by reading their candidates only, flat as unrelated history grows", async () => {
    const kind = OWNABLE_KINDS.find(entry => entry.id === "legacy_interrupted_preparation_hold")!;
    const [issue] = await db.insert(issues).values({ companyId, title: "Interrupted preparations" }).returning({ id: issues.id });
    await seedPreparations(issue!.id, 1, "held");
    await seedPreparations(issue!.id, 200, "settled");
    // This listing is measured on its generic plan, the one a long-lived pass keeps, from its first call: six warm-ups
    // may not have replaced a custom plan. Only here, so the other kinds above keep the plan their pass would use. Set
    // again right before each measurement and checked on the measured connection: the reader may reconnect while a long
    // history is seeded, and a new session starts on the default plan mode.
    const steps: Array<Awaited<ReturnType<typeof measure>> & { history: number; candidates: number }> = [];
    const measureGeneric = async () => {
      await reader.execute(sql`set plan_cache_mode = force_generic_plan`);
      try {
        const step = await measure(kind);
        const [mode] = await reader.execute<{ mode: string }>(sql`select current_setting('plan_cache_mode') as mode`);
        expect(mode!.mode, "the measured connection must still force a generic plan").toBe("force_generic_plan");
        return step;
      } finally {
        await reader.execute(sql`reset plan_cache_mode`);
      }
    };
    steps.push({ ...await measureGeneric(), history: HISTORY, candidates: 201 });
    // As much unrelated history again.
    await seedHistory(HISTORY, HISTORY);
    steps.push({ ...await measureGeneric(), history: 2 * HISTORY, candidates: 201 });
    // Three times as many settled candidates.
    await seedPreparations(issue!.id, 600, "settled");
    steps.push({ ...await measureGeneric(), history: 2 * HISTORY, candidates: 801 });
    const [first, moreHistory, moreCandidates] = steps as [typeof steps[number], typeof steps[number], typeof steps[number]];
    console.log(`HELD_PREPARATION_READS ${JSON.stringify(steps)}`);
    // Only the held preparation is listed; settled ones are candidates, not records.
    for (const step of steps) expect(step.records, JSON.stringify(step)).toBe(1);
    // Unrelated history adds no run rows and no blocks.
    expect(moreHistory.runRows, JSON.stringify(steps)).toBeLessThanOrEqual(first.runRows + 10);
    expect(moreHistory.blocks, JSON.stringify(steps)).toBeLessThanOrEqual(Math.ceil(first.blocks * 1.25) + 50);
    // Candidates do add run rows, in proportion to their number and no more.
    expect(moreCandidates.runRows, JSON.stringify(steps)).toBeGreaterThanOrEqual(moreHistory.runRows + 500);
    for (const step of steps) {
      expect(step.runRows, JSON.stringify(steps)).toBeLessThanOrEqual(RUN_ROWS_PER_CANDIDATE * step.candidates + 50);
    }
  }, 600_000);
});
