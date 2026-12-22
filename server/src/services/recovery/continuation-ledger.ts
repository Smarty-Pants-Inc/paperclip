import { and, desc, eq, gt, gte, inArray, isNotNull, isNull, ne, or, sql, type SQL } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, type Db } from "@paperclipai/db";
import { STRANDED_SUCCEEDED_IN_PROGRESS_SOURCE } from "./stranded-succeeded-in-progress.js";

export const ASSIGNED_WORK_CONTINUED_ACTION = "issue.continued_automatically";
export const SCHEDULER_TRANSIENT_RETRY_REASON = "transient_failure";
export const AUTOMATIC_RETRY_REASONS = [SCHEDULER_TRANSIENT_RETRY_REASON, "server_restart", "interrupted_preparation"];
export const SHARED_CONTINUATION_WINDOW_MS = 60 * 60_000;
export const FRESH_CONTINUATION_SCHEMA = "paperclip.fresh-continuation.v1" as const;

/** Hard cap on consecutive non-progressing fresh continuations across hours/cadences. */
export const FRESH_CONTINUATION_MAX_CONSECUTIVE = 8;

/** Fork: the last tries are spread, so that eight failures of an unknown kind take about four hours: after the fifth
 * start in a row the next one waits this long, after the sixth and the seventh longer. */
const CONSECUTIVE_SPACING_MS: Readonly<Record<number, number>> = { 5: 30 * 60_000, 6: 60 * 60_000, 7: 120 * 60_000 };

/** Fork: an outage or a spent limit of the AI provider or of the sandbox provider, by the server's own code or closed
 * label. It passes by itself, so it isn't a failure of the task: it waits and tries again, and counts for nothing. */
const OUTAGE_ERROR_CODES = ["codex_transient_upstream", "claude_transient_upstream", "environment_provider_unavailable"];
const SANDBOX_PROVIDER_OUTAGE = "(cause|transport)=(provider_rate_limited|provider_unavailable)([^a-z_]|$)";

function outageRun() {
  return sql`(coalesce(${heartbeatRuns.errorCode}, '') in (${sql.join(OUTAGE_ERROR_CODES.map(code => sql`${code}`), sql`, `)})
    or coalesce(${heartbeatRuns.resultJson}->>'errorFamily', '') in ('transient_upstream', 'provider_quota')
    or coalesce(${heartbeatRuns.error}, '') ~ ${SANDBOX_PROVIDER_OUTAGE})`;
}

/** Fork: the release of a failed run starts the next one itself, under these sources and without a retry
 * reason of its own (`wake-queue` `deriveImmediateRecoveryContextLabels`). A retry of it keeps the source. */
const IMMEDIATE_RECOVERY_SOURCES = ["issue.continuation_recovery", "issue.assignment_recovery"];

export function immediateRecoveryRun() {
  return and(isNull(heartbeatRuns.scheduledRetryReason),
    inArray(sql<string>`${heartbeatRuns.contextSnapshot}->>'source'`, IMMEDIATE_RECOVERY_SOURCES))!;
}

/** Fork: a Retry the server asks for itself after a restart is saved in the person's name, but no person acted
 * (`restart-interrupted-turn.ts`). Delivering any Retry saves a second wake in that name; the Retry's own wake is
 * the act. Pass SQL column expressions; a null counts as false. */
export function serverRetryWakeSql(wake: { payload: SQL; idempotencyKey: SQL }): SQL {
  return sql`(coalesce(${wake.payload}#>>'{taskRetry,initiatedBy}' = 'restart_recovery', false)
    or starts_with(coalesce(${wake.idempotencyKey}, ''), 'task-retry:restart-interrupted-turn:')
    or starts_with(coalesce(${wake.idempotencyKey}, ''), 'task-retry-dispatch:'))`;
}

export function startedOrPendingAutomaticRetry() {
  return sql`not (${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.startedAt} is null
    and coalesce(${heartbeatRuns.errorCode}, '') = 'execution_reconciliation_required')`;
}

/** A run that delivers a recorded fresh continuation is counted once, by that record, while the record is in the window. */
export function notFreshContinuationRun(issueId: string, since: Date) {
  return sql`not exists (select 1 from ${issueRecoveryActions} where ${issueRecoveryActions.companyId} = ${heartbeatRuns.companyId}
    and ${issueRecoveryActions.sourceIssueId} = ${issueId} and ${issueRecoveryActions.evidence}->>'continuationRunId' = ${heartbeatRuns.id}::text
    and ${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}' > ${since.toISOString()})`;
}

export async function freshContinuationTimes(db: Db, companyId: string, issueId: string, since: Date) {
  const rows = await db.select({ recordedAt: sql<string>`${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}'`,
    trigger: sql<string | null>`${issueRecoveryActions.evidence}#>>'{freshContinuation,trigger}'` }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}' > ${since.toISOString()}`)).limit(64);
  return rows.map(row => ({ at: new Date(row.recordedAt), trigger: row.trigger }))
    .filter(record => Number.isFinite(record.at.getTime()) && record.at.getTime() > since.getTime());
}

export async function sharedContinuationAttempts(db: Db, companyId: string, issueId: string, at: Date): Promise<Date[]> {
  const since = new Date(at.getTime() - SHARED_CONTINUATION_WINDOW_MS);
  const [plainContinuations, retries, fresh] = await Promise.all([
    db.select({ createdAt: activityLog.createdAt }).from(activityLog).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
      eq(activityLog.action, ASSIGNED_WORK_CONTINUED_ACTION), gte(activityLog.createdAt, since),
      sql`${activityLog.details}->>'outcome' = 'queued'`,
      sql`coalesce(${activityLog.details}->>'continuedFromSavedWork', '') <> 'true'`)).limit(64),
    db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      or(
        inArray(heartbeatRuns.scheduledRetryReason, AUTOMATIC_RETRY_REASONS),
        immediateRecoveryRun(),
        sql`${heartbeatRuns.contextSnapshot}->>'source' = ${STRANDED_SUCCEEDED_IN_PROGRESS_SOURCE}`,
      ),
      gte(heartbeatRuns.createdAt, since),
      notFreshContinuationRun(issueId, since),
      startedOrPendingAutomaticRetry())).limit(64),
    freshContinuationTimes(db, companyId, issueId, since),
  ]);
  return [...plainContinuations.map(row => row.createdAt), ...retries.map(row => row.createdAt), ...fresh.map(record => record.at)]
    .sort((a, b) => a.getTime() - b.getTime());
}

function toValidDate(value: unknown): Date | null {
  if (value instanceof Date) return Number.isFinite(value.getTime()) ? value : null;
  if (typeof value === "string" || typeof value === "number") {
    const parsed = new Date(value);
    return Number.isFinite(parsed.getTime()) ? parsed : null;
  }
  return null;
}

/**
 * Counts consecutive fresh continuations recorded for an issue since the most
 * recent real progress or explicit human intervention (a succeeded run, a user
 * comment, or a user-initiated retry/wakeup). Bounded by `limit` so the query
 * remains O(1) on long-lived issues.
 *
 * Fork: the failed runs the server started on its other two lanes count with
 * them (the immediate recovery at a run's release, and the bounded retry): each
 * fresh continuation otherwise brings four more runs nobody counts. A provider's
 * outage doesn't count (`outageRun`). A Retry the server asked for itself after a
 * restart is no person's act and starts no new count.
 */
export async function consecutiveFreshContinuationCount(db: Db, companyId: string, issueId: string, limit: number): Promise<number> {
  return (await consecutiveContinuations(db, companyId, issueId, limit)).count;
}

/** Fork: when the server may start this task again by itself, after its failures in a row. */
export async function nextConsecutiveContinuation(db: Db, companyId: string, issueId: string): Promise<{ spent: boolean; notBefore: Date | null }> {
  const { count, latestAt } = await consecutiveContinuations(db, companyId, issueId, FRESH_CONTINUATION_MAX_CONSECUTIVE);
  const spacing = CONSECUTIVE_SPACING_MS[count];
  return { spent: count >= FRESH_CONTINUATION_MAX_CONSECUTIVE,
    notBefore: spacing && latestAt ? new Date(latestAt.getTime() + spacing) : null };
}

async function consecutiveContinuations(db: Db, companyId: string, issueId: string, limit: number): Promise<{ count: number; latestAt: Date | null }> {
  if (limit <= 0) return { count: 0, latestAt: null };
  const runForIssue = or(
    eq(heartbeatRuns.nativeIssueId, issueId),
    eq(heartbeatRuns.issueId, issueId),
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
  );
  const serverRetryWake = serverRetryWakeSql({ payload: sql`${agentWakeupRequests.payload}`,
    idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` });
  const [[succeededRun], [humanComment], [humanWake], [humanRetryRun]] = await Promise.all([
    db.select({ at: sql<Date | string | null>`max(${heartbeatRuns.finishedAt})` }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      runForIssue,
      eq(heartbeatRuns.status, "succeeded"),
      isNotNull(heartbeatRuns.finishedAt),
    )),
    db.select({ at: sql<Date | string | null>`max(greatest(${issueComments.createdAt}, ${issueComments.updatedAt}))` }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, issueId),
      eq(issueComments.authorType, "user"),
      isNull(issueComments.deletedAt),
    )),
    db.select({ at: sql<Date | string | null>`max(${agentWakeupRequests.requestedAt})` }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.requestedByActorType, "user"),
      ne(agentWakeupRequests.status, "cancelled"),
      sql`not ${serverRetryWake}`,
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    )),
    db.select({ at: sql<Date | string | null>`max(${heartbeatRuns.createdAt})` }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      runForIssue,
      or(
        sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'task_retry'`,
        sql`coalesce(${heartbeatRuns.contextSnapshot} ? 'explicitUserContinuation', false)`,
      ),
      // Fork: an automatic retry copies its source's context, the person's Retry marks with it.
      sql`coalesce(${heartbeatRuns.scheduledRetryReason}, '') not in (${sql.join(AUTOMATIC_RETRY_REASONS.map(reason => sql`${reason}`), sql`, `)})`,
      sql`not exists (select 1 from ${agentWakeupRequests} where ${agentWakeupRequests.companyId} = ${heartbeatRuns.companyId}
        and ${agentWakeupRequests.id}::text = ${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' and ${serverRetryWake})`,
    )),
  ]);
  let lastResetMs: number | null = null;
  for (const raw of [succeededRun?.at, humanComment?.at, humanWake?.at, humanRetryRun?.at]) {
    const parsed = toValidDate(raw);
    if (parsed && (lastResetMs === null || parsed.getTime() > lastResetMs)) {
      lastResetMs = parsed.getTime();
    }
  }
  const recordedAtSql = sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}'`;
  const rows = await db.select({ at: recordedAtSql }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId),
    eq(issueRecoveryActions.sourceIssueId, issueId),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`,
    sql`${recordedAtSql} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'`,
    lastResetMs !== null ? sql`(${recordedAtSql})::timestamptz > ${new Date(lastResetMs).toISOString()}::timestamptz` : undefined,
    // Fork: the run a fresh continuation started may have met an outage.
    sql`not exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${issueRecoveryActions.companyId}
      and ${heartbeatRuns.id}::text = ${issueRecoveryActions.evidence}->>'continuationRunId' and ${outageRun()})`,
  )).orderBy(sql`(${recordedAtSql})::timestamptz desc`).limit(limit);
  const failedRuns = await db.select({ at: heartbeatRuns.startedAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    runForIssue,
    inArray(heartbeatRuns.status, ["failed", "timed_out", "interrupted"]),
    isNotNull(heartbeatRuns.startedAt),
    or(eq(heartbeatRuns.scheduledRetryReason, SCHEDULER_TRANSIENT_RETRY_REASON), immediateRecoveryRun()),
    sql`not ${outageRun()}`,
    notFreshContinuationRun(issueId, new Date(0)),
    lastResetMs !== null ? gt(heartbeatRuns.createdAt, new Date(lastResetMs)) : undefined,
  )).orderBy(desc(heartbeatRuns.startedAt)).limit(limit);
  const starts = [...rows, ...failedRuns].flatMap(row => toValidDate(row.at)?.getTime() ?? []);
  return { count: Math.min(limit, rows.length + failedRuns.length), latestAt: starts.length ? new Date(Math.max(...starts)) : null };
}
