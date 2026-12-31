// Fork: what the server asks about a task's runs while it holds the task's row stays quick in a company with many runs, and the answers
// are those of before. Real PostgreSQL.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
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
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("task-runs-");
    // One connection: its own counters say how many rows a question has read.
    db = createDb(temporary.connectionString, { maxConnections: 1 });
  }, 120_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });
  beforeEach(async () => {
    companyId = randomUUID(); agentId = randomUUID(); issueId = randomUUID(); start = Date.now();
    await db.insert(companies).values({ id: companyId, name: "Company", issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "blocked", assigneeAgentId: agentId, blockedTransitionAt: at(-1) });
  });

  const continued = async (...minutes: number[]) => { for (const minute of minutes) await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
    status: "resolved", outcome: "restored", ownerType: "system", cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`, nextAction: "continued",
    evidence: { freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: randomUUID(), trigger: "held_recovery", recordedAt: at(minute).toISOString() } } }); };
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
    ["a run ended well since, named in its context", 1, () => run(-37, -35, { status: "succeeded" })],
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
    await continued(-50, -40, -30);
    await prepare();
    expect(await count()).toBe(expected);
  });

  it("counts none on a task that never continued", async () => { expect(await count()).toBe(0); });

  /** A company with 30,000 younger runs, each with a large saved context, and a task with 100 old ones of its own. */
  let busy: { companyId: string; agentId: string } | undefined;
  async function among30000() {
    if (!busy) {
      busy = { companyId, agentId };
      await db.execute(sql`with pad as materialized (select string_agg(md5(x::text), '') as text from generate_series(1, 320) x)
        insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, context_snapshot, created_at, started_at, finished_at)
        select ${companyId}, ${agentId}, case when g % 9 = 0 then 'failed' else 'succeeded' end, 'legacy', jsonb_build_object('issueId', gen_random_uuid(), 'wakeReason', 'issue_assigned', 'pad', g::text || pad.text),
          now() - interval '30 days' + g * interval '1 minute', now() - interval '30 days' + g * interval '1 minute', now() - interval '30 days' + (g + 1) * interval '1 minute'
        from pad, generate_series(1, 30000) g`);
    } else {
      ({ companyId, agentId } = busy);
      await db.update(issues).set({ companyId, assigneeAgentId: agentId }).where(eq(issues.id, issueId));
    }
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
    await among30000();
    if (expected) await continued(-100 * 24 * 60);
    const { answer, ms, rows } = await cost(() => count());
    expect(answer).toBe(expected);
    expect(rows).toBeLessThan(1_000);
    expect(ms).toBeLessThan(1_000);
  }, 180_000);

  /** The task has had 500 runs since, each with the request that started it and a saved context that is stored beside its row. */
  async function largeContexts() {
    await db.execute(sql`with pad as materialized (select string_agg(md5(x::text), '') as text from generate_series(1, 1250) x),
      wake as (insert into agent_wakeup_requests (company_id, agent_id, source, status, reason, requested_by_actor_type, payload, requested_at)
        select ${companyId}, ${agentId}, 'assignment', 'completed', 'issue_assigned', 'system', jsonb_build_object('issueId', ${issueId}::text), now() - interval '20 days' + g * interval '1 minute'
        from generate_series(1, 500) g returning id, requested_at as at)
      insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, issue_id, wakeup_request_id, context_snapshot, created_at, started_at, finished_at)
      select ${companyId}, ${agentId}, 'failed', 'legacy', ${issueId}, id, jsonb_build_object('issueId', ${issueId}::text, 'wakeReason', 'issue_assigned', 'pad', id::text || pad.text), at, at, at + interval '1 minute' from pad, wake`);
    await db.execute(sql`vacuum analyze heartbeat_runs`);
  }

  it("doesn't open the saved contexts of a task's 500 runs to count", async () => {
    await largeContexts();
    await continued(...Array.from({ length: LIMIT }, (_, index) => -30 * 24 * 60 - index));
    const { answer, ms, opened } = await cost(() => count());
    expect(answer).toBe(LIMIT);
    expect(opened).toBeLessThan(100);
    expect(ms).toBeLessThan(1_000);
  }, 180_000);

  it.each(["30,000 younger runs of the company", "500 runs of its own with large saved contexts"] as const)("a start that fell is let go within one look, with %s, and the task isn't held for a second", async among => {
    if (among.startsWith("30,000")) await among30000(); else await largeContexts();
    const runId = randomUUID(), ended = new Date(Date.now() - (among.startsWith("30,000") ? 60 * 24 * 60 : 1) * MINUTE);
    await run(0, 0, { id: runId, invocationSource: "assignment", issueId, runtimeMode: "legacy", errorCode: "process_lost", error: "process_lost", createdAt: new Date(ended.getTime() - 61_000),
      startedAt: new Date(ended.getTime() - 60_000), finishedAt: ended, contextSnapshot: { issueId, wakeReason: "issue_assigned" }, runnerProfileJson: { adapterDispatch: { adapterType: "process" } } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${runId}`, nextAction: "Waiting for execution recovery.", maxAttempts: 3, createdAt: ended,
      evidence: { runId, originalFailureCode: "process_lost" } });
    await db.update(issues).set({ blockedTransitionAt: ended }).where(eq(issues.id, issueId));
    const { answer, ms, rows, opened } = await cost(() => ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }));
    expect(answer).toMatchObject({ kind: "continued" });
    expect(rows).toBeLessThan(2_000);
    expect(opened).toBeLessThan(1_000);
    expect(ms).toBeLessThan(1_000);
  }, 180_000);
});
