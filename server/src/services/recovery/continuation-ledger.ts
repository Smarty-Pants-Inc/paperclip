import { and, desc, eq, gte, inArray, isNotNull, isNull, ne, or, sql, type SQL } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, type Db } from "@paperclipai/db";
import { textAsUuid } from "../../database-id-filter.js";
import { setupFailureBeforeProviderWorkSql } from "../continuation-cause.js";
import { REFUSED_INPUT_ERRORS } from "../provider-input-codes.fork.js";
import { runOfTaskSql } from "./task-runs.fork.js";
import { STRANDED_SUCCEEDED_IN_PROGRESS_SOURCE } from "./stranded-succeeded-in-progress.js";

export const ASSIGNED_WORK_CONTINUED_ACTION = "issue.continued_automatically";
export const SCHEDULER_TRANSIENT_RETRY_REASON = "transient_failure";
export const AUTOMATIC_RETRY_REASONS = [SCHEDULER_TRANSIENT_RETRY_REASON, "server_restart", "interrupted_preparation"];
export const SHARED_CONTINUATION_WINDOW_MS = 60 * 60_000;
/** Fork: how long continuations that could not even be set up are tried again before a person is asked. */
export const UNSTARTED_CONTINUATION_PATIENCE_MS = 24 * 60 * 60_000;
export const FRESH_CONTINUATION_SCHEMA = "paperclip.fresh-continuation.v1" as const;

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

/** Fork: how long a recorded continuation may take to get its run before it counts as lost, for example because its server stopped. */
const CONTINUATION_START_MS = 2 * 60_000;

/**
 * Fork: the assigned-work sweep's own record that it goes on with this task after `since`. The sweep lifts the block first and creates the run
 * after that, so for a moment the task has neither a block nor a run. "starting" is that moment; "queued" says that the run was created.
 */
export async function automaticContinuationSince(db: Db, companyId: string, issueId: string, since: Date, now = new Date()):
  Promise<"starting" | "queued" | null> {
  const [record] = await db.select({ createdAt: activityLog.createdAt, outcome: sql<string | null>`${activityLog.details}->>'outcome'` })
    .from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
      eq(activityLog.action, ASSIGNED_WORK_CONTINUED_ACTION), gte(activityLog.createdAt, since)))
    .orderBy(desc(activityLog.createdAt)).limit(1);
  if (record?.outcome === "queued") return "queued";
  return record?.outcome === "pending" && now.getTime() - record.createdAt.getTime() < CONTINUATION_START_MS ? "starting" : null;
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
 * Fork: a continuation whose run failed in setup, before any provider work,
 * says nothing about the task: a shortage of machines fails every try. It
 * counts only once it is a day old, so a setup that stays broken still reaches
 * a person. Input that the server refuses to send counts at once: no later try can send it.
 */
export async function consecutiveFreshContinuationCount(
  db: Db,
  companyId: string,
  issueId: string,
  limit: number,
  now = new Date(),
): Promise<number> {
  if (limit <= 0) return 0;
  // Fork: the caller holds the task's row. The newest records come first: without one there is nothing to count, and only what came
  // after the oldest of them can end the series. So a task that never continued costs one look at its own records.
  const recordedAt = sql<string>`${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}'`;
  const records = (await db.select({ recordedAt }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId),
    eq(issueRecoveryActions.sourceIssueId, issueId),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`,
    sql`${recordedAt} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'`,
    sql`not ((${recordedAt})::timestamptz > ${new Date(now.getTime() - UNSTARTED_CONTINUATION_PATIENCE_MS).toISOString()}::timestamptz
      and exists (select 1 from ${heartbeatRuns} unstarted where unstarted.company_id = ${companyId}
        and unstarted.id = ${textAsUuid(sql`${issueRecoveryActions.evidence}->>'continuationRunId'`)}
        and unstarted.status = 'failed' and ${setupFailureBeforeProviderWorkSql("unstarted")}
        and coalesce(unstarted.error, '') not in (${sql.join(REFUSED_INPUT_ERRORS.map(code => sql`${code}`), sql`, `)})))`,
  )).orderBy(sql`${recordedAt} desc`).limit(limit)).map(row => Date.parse(row.recordedAt)).filter(Number.isFinite);
  if (!records.length) return 0;
  let lastResetMs = -Infinity;
  const left = () => records.filter(at => at > lastResetMs);
  const reset = (raw: unknown) => { lastResetMs = Math.max(lastResetMs, toValidDate(raw)?.getTime() ?? -Infinity); };
  const since = new Date(Math.min(...records));
  const [[succeededRun], [humanComment], [humanWake]] = await Promise.all([
    db.select({ at: sql<Date | string | null>`max(${heartbeatRuns.finishedAt})` }).from(heartbeatRuns).where(and(
      runOfTaskSql(companyId, issueId),
      eq(heartbeatRuns.status, "succeeded"),
      isNotNull(heartbeatRuns.finishedAt),
    )),
    db.select({ at: sql<Date | string | null>`max(greatest(${issueComments.createdAt}, ${issueComments.updatedAt}))` }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, issueId),
      eq(issueComments.authorType, "user"),
      isNull(issueComments.deletedAt),
    )),
    // "offset 0": the task's requests first, for the same reason (runOfTaskSql).
    db.execute<{ at: Date | string | null }>(sql`select max(wake.requested_at) as at from (select ${agentWakeupRequests.requestedAt}
      from ${agentWakeupRequests} where ${and(
        eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.requestedByActorType, "user"),
        ne(agentWakeupRequests.status, "cancelled"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      )} offset 0) wake`),
  ]);
  for (const at of [succeededRun?.at, humanComment?.at, humanWake?.at]) reset(at);
  if (!left().length) return 0;
  // A person's Retry, and a run that went on for a person's message, say so only in the run's saved context, which can be megabytes.
  // The small rows name them first: each such run has a request of a person or of a Retry, and an automatic repeat of one has its
  // receipt among the task's records. Only those contexts are opened ("case" keeps that order), and only of runs since the last reset.
  const ofAPerson = (request: SQL) => sql`exists (select 1 from ${agentWakeupRequests} where ${agentWakeupRequests.companyId} = ${companyId} and ${request}
    and (${agentWakeupRequests.requestedByActorType} = 'user' or ${agentWakeupRequests.reason} = 'task_retry'))`;
  const [humanRetryRun] = await db.select({ at: sql<Date | string | null>`max(${heartbeatRuns.createdAt})` }).from(heartbeatRuns).where(and(
    runOfTaskSql(companyId, issueId, new Date(Math.max(since.getTime(), lastResetMs))),
    sql`case when ${ofAPerson(sql`${agentWakeupRequests.id} = ${heartbeatRuns.wakeupRequestId}`)} or ${ofAPerson(sql`${agentWakeupRequests.runId} = ${heartbeatRuns.id}`)}
        or ${heartbeatRuns.id}::text = any(array(select ${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,runId}' from ${issueRecoveryActions}
          where ${issueRecoveryActions.companyId} = ${companyId} and ${issueRecoveryActions.sourceIssueId} = ${issueId}))
      then ${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'task_retry' or coalesce(${heartbeatRuns.contextSnapshot} ? 'explicitUserContinuation', false)
      else false end`,
  ));
  reset(humanRetryRun?.at);
  return left().length;
}
