// Fork: what the server asks about a task's runs while it holds the task's row stays quick in a company with many runs, and the answers
// are those of before. Real PostgreSQL.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { consecutiveFreshContinuationCount, FRESH_CONTINUATION_SCHEMA } from "./continuation-ledger.js";

const support = await getEmbeddedPostgresTestSupport();
const MINUTE = 60_000, LIMIT = 8;

describe.skipIf(!support.supported)("questions about a task's runs under the task's lock", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  let companyId: string, agentId: string, issueId: string, start: number;
  const at = (minute: number) => new Date(start + minute * MINUTE);
  async function openDatabase() {
    temporary = await startEmbeddedPostgresTestDatabase("task-runs-");
    // One connection for the question and its counters. Automatic analysis
    // would open contexts and change the statistics during measurement.
    db = createDb(temporary.connectionString, { maxConnections: 1 });
    await db.execute(sql`alter table heartbeat_runs set (autovacuum_enabled = false)`);
  }
  async function closeDatabase() {
    await db?.$client.end();
    await temporary?.cleanup();
  }
  beforeAll(openDatabase, 120_000);
  afterAll(closeDatabase);

  // Membership cases can share a database. Each cost case needs a pristine
  // table: even another company's rows and old statistics change the plan.
  async function setUp(kind: "membership" | "cost") {
    if (kind === "cost" && companyId) {
      await closeDatabase();
      await openDatabase();
    }
    companyId = randomUUID(); agentId = randomUUID(); issueId = randomUUID(); start = Date.now();
    await db.insert(companies).values({ id: companyId, name: "Company", issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "blocked", assigneeAgentId: agentId, blockedTransitionAt: at(-1) });
  }

  const continuedFor = async (task: string, ...minutes: number[]) => { for (const minute of minutes) await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: task, kind: "active_run_watchdog",
    status: "resolved", outcome: "restored", ownerType: "system", cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`, nextAction: "continued",
    evidence: { freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: randomUUID(), trigger: "held_recovery", recordedAt: at(minute).toISOString() } } }); };
  const continued = (...minutes: number[]) => continuedFor(issueId, ...minutes);
  const run = (from: number, to: number, more: Partial<typeof heartbeatRuns.$inferInsert> = {}) => db.insert(heartbeatRuns).values({ companyId, agentId, status: "failed", contextSnapshot: { issueId },
    createdAt: at(from), startedAt: at(from), finishedAt: at(to), ...more });
  const says = (minute: number, more: Partial<typeof issueComments.$inferInsert> = {}) => db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "anna", body: "Go on.",
    createdAt: at(minute), updatedAt: at(minute), ...more });
  const asks = (minute: number, more: Partial<typeof agentWakeupRequests.$inferInsert> = {}) => db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", status: "completed",
    requestedByActorType: "user", requestedByActorId: "anna", requestedAt: at(minute), payload: { issueId }, ...more });
  /** A run that somebody's old request started then, as the server records it. */
  const started = async (minute: number, context: Record<string, unknown>, request: Partial<typeof agentWakeupRequests.$inferInsert> = {}, more: Partial<typeof heartbeatRuns.$inferInsert> = {}) => {
    const runId = randomUUID(), [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", status: "completed", reason: "task_retry", requestedByActorType: "user",
      requestedByActorId: "anna", requestedAt: at(-95), payload: { issueId }, runId, ...request }).returning();
    await run(minute, minute + 1, { id: runId, wakeupRequestId: wake!.id, contextSnapshot: { issueId, ...context }, ...more });
    return runId;
  };
  const retry = { wakeReason: "task_retry" }, message = { explicitUserContinuation: { previousRunId: randomUUID() } };
  const count = (client: Db = db) => consecutiveFreshContinuationCount(client, companyId, issueId, LIMIT);

  const cases: Array<[string, number, () => Promise<unknown>]> = [
    ["nothing came since", 3, async () => {}],
    ["a run ended well since, named only in its context", 1, async () => {
      await run(-37, -35, { status: "succeeded" });
      // Inserts copy the context binding to issue_id. Older rows need not have that copy.
      await db.update(heartbeatRuns).set({ issueId: null }).where(eq(heartbeatRuns.companyId, companyId));
    }],
    ["a run ended well since, named in its issue column", 1, () => run(-37, -35, { status: "succeeded", issueId, contextSnapshot: {} })],
    ["a run ended well since, named in its native column", 1, () => run(-37, -35, { status: "succeeded", nativeIssueId: issueId, contextSnapshot: {} })],
    ["a run that had begun before them all ended well since", 1, () => run(-90, -35, { status: "succeeded" })],
    ["a run failed since", 3, () => run(-37, -35)],
    ["another task's run ended well since", 3, () => run(-37, -35, { status: "succeeded", contextSnapshot: { issueId: randomUUID() } })],
    ["a run ended well before them", 3, () => run(-90, -80, { status: "succeeded" })],
    ["a person wrote since", 2, () => says(-45)],
    ["a person changed an old message since", 1, () => says(-90, { updatedAt: at(-35) })],
    ["a person's message was deleted", 3, () => says(-45, { deletedAt: at(-44) })],
    ["an agent wrote since", 3, () => says(-45, { authorType: "agent", authorUserId: null, authorAgentId: agentId })],
    ["a person asked for a run since", 1, () => asks(-35)],
    ["a person's request was called off", 3, () => asks(-35, { status: "cancelled" })],
    ["the system asked for a run since", 3, () => asks(-35, { requestedByActorType: "system" })],
    ["a person asked for a run of another task", 3, () => asks(-35, { payload: { issueId: randomUUID() } })],
    ["a person's Retry since, which failed", 1, () => started(-35, retry)],
    ["a person's Retry since, whose run the request names", 1, () => started(-35, retry, {}, { wakeupRequestId: null })],
    ["a system request named task_retry since", 3, () => started(-35, retry, { requestedByActorType: "system" })],
    ["an agent's request named task_retry, which only the request links to its run", 3, () => started(-35, retry, { requestedByActorType: "agent", requestedByActorId: agentId }, { wakeupRequestId: null })],
    ["a Retry since, in saved history without any request", 1, () => run(-35, -34, { contextSnapshot: { issueId, ...retry } })],
    ["a run that a person's message continued since, in saved history without any request", 1, () => run(-35, -34, { contextSnapshot: { issueId, ...message } })],
    ["a run that a person's message continued since", 1, () => started(-35, message, { reason: "issue_commented" })],
    ["the automatic repeat of such a run since", 1, async () => {
      const runId = await started(-35, message, { reason: "transient_failure", requestedByActorType: null, requestedByActorId: null });
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "explicit_user_continuation_retry", fingerprint: runId, status: "resolved",
        outcome: "retry_authorized", nextAction: "authorized", evidence: { explicitUserContinuation: { runId, previousRunId: randomUUID() } } });
    }],
    ["a person's message started an ordinary run", 3, () => started(-35, { wakeReason: "issue_commented" }, { reason: "issue_commented" })],
    ["a person's Retry before them", 3, () => started(-90, retry)],
    ["a person's Retry in the same moment as one of them", 1, () => started(-40, retry)],
    ["the latest of several counts", 0, async () => { await says(-45); await asks(-35); await started(-25, retry); }],
    ["more than the limit", LIMIT, () => continued(-60, -61, -62, -63, -64, -65, -66)],
    ["more than the limit, and a message in between", 4, async () => { await continued(-20, -61, -62, -63, -64, -65, -66); await says(-55); }],
  ];
  it.each(cases)("counts the continuations in a row: %s", async (_what, expected, prepare) => {
    await setUp("membership");
    await continued(-50, -40, -30);
    await prepare();
    expect(await count()).toBe(expected);
  });

  it("counts none on a task that never continued", async () => {
    await setUp("membership");
    expect(await count()).toBe(0);
  });

  async function anotherTask() {
    const id = randomUUID();
    await db.insert(issues).values({ id, companyId, title: "Other task" });
    return id;
  }

  it("counts a success and a later Retry for each of the three different tasks named by a run", async () => {
    await setUp("membership");
    const names = { issueId: await anotherTask(), nativeIssueId: await anotherTask() };
    const tasks = [issueId, names.issueId, names.nativeIssueId];
    for (const task of tasks) await continuedFor(task, -50, -40, -30);
    // The insert trigger copies native_issue_id to issue_id. Bind already issue-scoped rows
    // so the three fields can disagree, as they can in saved history.
    const unbound = { scopeKind: "issue", contextSnapshot: {} } as const;
    const success = randomUUID();
    await run(-37, -35, { ...unbound, id: success, status: "succeeded" });
    await db.update(heartbeatRuns).set({ ...names, contextSnapshot: { issueId } })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, success)));
    for (const task of tasks) expect(await consecutiveFreshContinuationCount(db, companyId, task, LIMIT)).toBe(1);
    const later = await started(-25, retry, {}, unbound);
    await db.update(heartbeatRuns).set({ ...names, contextSnapshot: { issueId, ...retry } })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, later)));
    for (const task of tasks) expect(await consecutiveFreshContinuationCount(db, companyId, task, LIMIT)).toBe(0);
  });

  /** A company with 30,000 younger runs, each with a large saved context, and a task with 100 old ones of its own. */
  async function among30000() {
    await db.execute(sql`with pad as materialized (select string_agg(md5(x::text), '') as text from generate_series(1, 320) x)
      insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, context_snapshot, created_at, started_at, finished_at)
      select ${companyId}, ${agentId}, case when g % 9 = 0 then 'failed' else 'succeeded' end, 'legacy', jsonb_build_object('issueId', gen_random_uuid(), 'wakeReason', 'issue_assigned', 'pad', g::text || pad.text),
        now() - interval '30 days' + g * interval '1 minute', now() - interval '30 days' + g * interval '1 minute', now() - interval '30 days' + (g + 1) * interval '1 minute'
      from pad, generate_series(1, 30000) g`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, issue_id, context_snapshot, created_at, started_at, finished_at)
      select ${companyId}, ${agentId}, 'failed', 'legacy', ${issueId}, jsonb_build_object('issueId', ${issueId}::text, 'wakeReason', 'issue_assigned'),
        now() - interval '90 days' + g * interval '1 minute', now() - interval '90 days' + g * interval '1 minute', now() - interval '90 days' + (g + 1) * interval '1 minute' from generate_series(1, 100) g`);
    await db.execute(sql`vacuum analyze heartbeat_runs`);
  }
  /** What the question takes: its time, how many rows of runs it has read, and how much of the contexts that are stored beside them. */
  async function cost<T>(question: () => Promise<T>) {
    const read = async () => { await db.execute(sql`select pg_stat_force_next_flush()`); await db.execute(sql`select pg_stat_clear_snapshot()`);
      return (await db.execute<{ rows: number; opened: number }>(sql`select (coalesce(idx_tup_fetch, 0) + coalesce(seq_tup_read, 0))::float8 as rows,
        (coalesce(toast_blks_read, 0) + coalesce(toast_blks_hit, 0))::float8 as opened from pg_stat_user_tables join pg_statio_user_tables using (relid) where pg_stat_user_tables.relname = 'heartbeat_runs'`))[0]!; };
    const before = await read(), from = performance.now(), answer = await question(), ms = performance.now() - from, after = await read();
    const rows = after.rows - before.rows, opened = after.opened - before.opened;
    process.stdout.write(`COST ${JSON.stringify({ ms: Math.round(ms), rows, opened })}\n`);
    return { answer, ms, rows, opened };
  }

  it.each([["never continued", 0], ["continued once, before them all", 1]] as const)("reads only the task's own runs among 30,000 younger ones of the company: %s", async (_what, expected) => {
    await setUp("cost");
    await among30000();
    if (expected) await continued(-100 * 24 * 60);
    const { answer, ms, rows, opened } = await cost(() => count());
    expect(answer).toBe(expected);
    expect(opened).toBeLessThan(100);
    expect(rows).toBeLessThan(1_000);
    expect(ms).toBeLessThan(1_000);
  }, 180_000);

  /** The task has had 500 runs since, each with the request that started it and a saved context that is stored beside its row. */
  async function largeContexts(otherTask?: string) {
    await db.execute(sql`with pad as materialized (select string_agg(md5(x::text), '') as text from generate_series(1, 1250) x),
      wake as (insert into agent_wakeup_requests (company_id, agent_id, source, status, reason, requested_by_actor_type, payload, requested_at)
        select ${companyId}, ${agentId}, 'assignment', 'completed', 'issue_assigned', 'system', jsonb_build_object('issueId', task::text), now() - interval '20 days' + g * interval '1 minute'
        from generate_series(1, 500) g, unnest(${sql.param(otherTask ? [issueId, otherTask] : [issueId])}::uuid[]) task returning id, payload->>'issueId' as task, requested_at as at)
      insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, issue_id, wakeup_request_id, context_snapshot, created_at, started_at, finished_at)
      select ${companyId}, ${agentId}, 'failed', 'legacy', task::uuid, id, jsonb_build_object('issueId', task, 'wakeReason', 'issue_assigned', 'pad', id::text || pad.text), at, at, at + interval '1 minute' from pad, wake`);
    if (otherTask) await db.update(heartbeatRuns).set({ issueId: null }).where(eq(heartbeatRuns.companyId, companyId));
    await db.execute(sql`vacuum analyze heartbeat_runs`);
  }

  it.each(["alone", "beside another large task"] as const)("doesn't open the saved contexts of a task's 500 runs to count: %s", async distribution => {
    await setUp("cost");
    await largeContexts(distribution === "alone" ? undefined : await anotherTask());
    await continued(...Array.from({ length: LIMIT }, (_, index) => -30 * 24 * 60 - index));
    const { answer, ms, opened } = await cost(() => count());
    expect(answer).toBe(LIMIT);
    expect(opened).toBeLessThan(100);
    expect(ms).toBeLessThan(1_000);
  }, 180_000);

  /** Runs of other tasks, one a minute up to now. The contexts of the newest four are large, over 100 blocks each. PostgreSQL analyzed
   *  the table when it held only the oldest `analyzed` runs. */
  async function newestLarge(runs: number, analyzed: number) {
    const add = (oldest: number, newest: number) => db.execute(sql`with pad as materialized (select string_agg(md5(x::text), '') as text from generate_series(1, 40000) x)
      insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, context_snapshot, created_at)
      select ${companyId}, ${agentId}, 'failed', 'legacy', jsonb_build_object('issueId', gen_random_uuid(), 'pad', case when g <= 4 then g::text || pad.text end), ${at(0).toISOString()}::timestamptz - g * interval '1 minute'
      from pad, generate_series(${oldest}::int, ${newest}::int, -1) g`);
    if (analyzed) { await add(runs, runs - analyzed + 1); await db.execute(sql`vacuum analyze heartbeat_runs`); }
    await add(runs - analyzed, 1);
  }

  it.each([
    ["100 runs", 100, 100],
    ["200 runs, never analyzed", 200, 0],
    ["1,000 runs, analyzed when they were 500", 1_000, 500],
    ["30,000 runs", 30_000, 30_000],
  ] as const)("doesn't open the newest contexts of other tasks to count recent tries: %s", async (_table, runs, analyzed) => {
    await setUp("cost");
    await newestLarge(runs, analyzed);
    let tries = 0;
    for (const minutes of [[-1.5], [-2.5], [-3.5, -4.5]]) {
      await continued(...minutes);
      const { answer, opened } = await cost(() => count());
      expect(answer).toBe(tries += minutes.length);
      expect(opened).toBeLessThan(100);
    }
  }, 180_000);

  it.each(["30,000 younger runs of the company", "500 runs of its own with large saved contexts"] as const)("a start that fell is let go within one look, with %s, and the task isn't held for a second", async among => {
    await setUp("cost");
    if (among.startsWith("30,000")) await among30000(); else await largeContexts();
    const runId = randomUUID(), ended = new Date(Date.now() - (among.startsWith("30,000") ? 60 * 24 * 60 : 1) * MINUTE);
    await run(0, 0, { id: runId, invocationSource: "assignment", issueId, runtimeMode: "legacy", errorCode: "process_lost", error: "process_lost", createdAt: new Date(ended.getTime() - 61_000),
      startedAt: new Date(ended.getTime() - 60_000), finishedAt: ended, contextSnapshot: { issueId, wakeReason: "issue_assigned" }, runnerProfileJson: { adapterDispatch: { adapterType: "process" } } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${runId}`, nextAction: "Waiting for execution recovery.", maxAttempts: 3, createdAt: ended,
      evidence: { runId, originalFailureCode: "process_lost" } });
    await db.update(issues).set({ blockedTransitionAt: ended }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const { answer, ms, rows, opened } = await cost(() => ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }));
    expect(answer).toMatchObject({ kind: "continued" });
    expect(rows).toBeLessThan(2_000);
    expect(opened).toBeLessThan(1_000);
    expect(ms).toBeLessThan(1_000);
  }, 180_000);
});
