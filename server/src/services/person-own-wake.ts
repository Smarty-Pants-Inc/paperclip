import { sql, type SQL } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { canonicalExecutionUuid } from "./execution-identity.js";

type Wake = { id: string; companyId: string; requestedByActorType: string | null; payload: unknown; idempotencyKey: string | null };
type WakeSql = { id: SQL; companyId: SQL; requestedByActorType: SQL; payload: SQL; idempotencyKey: SQL };
const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
// Closed producer audit: these save a run's old input, not a new person's act.
const rewrittenReceiptPrefixes = ["interaction-retained:", "person-stop-postpress:"] as const;

/** BUGS-41 v5 §7.1: (i) user, (ii) no system rewrite, (iii) not input-only.
 * Both public forms use this definition and the same closed rewrite list. */
function personOwnWake<T>(user: T, rewrites: T[], inputOnly: T,
  and: (...values: T[]) => T, not: (value: T) => T): T {
  return and(user, ...rewrites.map(not), not(inputOnly));
}

const taskRunAlias = "person_own_wake_run";
const taskRuns = alias(heartbeatRuns, taskRunAlias);
/** Keep both task links on their indexed columns. A later run needs no live hold. */
function taskHandbackSql(wake: { id: SQL; companyId: SQL; issueId: SQL }): SQL {
  const issueId = canonicalExecutionUuid(wake.issueId);
  return sql`${taskRuns.companyId} = ${wake.companyId}
    and (${taskRuns.issueId} = ${issueId} or ${taskRuns.nativeIssueId} = ${issueId})
    and ${taskRuns.resultJson}->>'continuousUnansweredWakeId' = ${wake.id}::text`;
}

/** One indexed lookup over this task's runs, not one lookup per hold/source run. */
export async function isPersonOwnWake(wake: Wake, db: Pick<Db, "select">): Promise<boolean> {
  const payload = object(wake.payload);
  const handbacks = await db.select({ id: taskRuns.id }).from(taskRuns).where(taskHandbackSql({
    id: sql`${wake.id}`, companyId: sql`${wake.companyId}::uuid`,
    issueId: sql`${typeof payload.issueId === "string" ? payload.issueId : null}`,
  })).limit(1);
  return personOwnWake(wake.requestedByActorType === "user", [
    handbacks.length > 0,
    ...rewrittenReceiptPrefixes.map(prefix => wake.idempotencyKey?.startsWith(prefix) === true),
    typeof object(payload.taskRetry).initiatedBy === "string",
  ], payload.preDispatchInputOnly === true, (...values) => values.every(Boolean), value => !value);
}

/** Pass SQL column expressions, not alias strings; nulls have the same meaning as in TS. */
export function isPersonOwnWakeSql(wake: WakeSql): SQL {
  return personOwnWake(sql`coalesce(${wake.requestedByActorType} = 'user', false)`, [
    sql`exists (select 1 from ${heartbeatRuns} ${sql.identifier(taskRunAlias)} where ${taskHandbackSql({
      id: wake.id, companyId: wake.companyId, issueId: sql`${wake.payload}->>'issueId'`,
    })})`,
    ...rewrittenReceiptPrefixes.map(prefix => sql`left(coalesce(${wake.idempotencyKey}, ''), length(${prefix})) = ${prefix}`),
    sql`coalesce(jsonb_typeof(${wake.payload}#>'{taskRetry,initiatedBy}') = 'string', false)`,
  ], sql`coalesce(${wake.payload}->'preDispatchInputOnly' = 'true'::jsonb, false)`,
  (...values) => sql`(${sql.join(values, sql` and `)})`, value => sql`not (${value})`);
}
