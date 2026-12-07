import { sql, type SQL } from "drizzle-orm";

type Wake = { id: string; companyId: string; requestedByActorType: string | null; payload: unknown; idempotencyKey: string | null };
type WakeSql = { id: SQL; companyId: SQL; requestedByActorType: SQL; payload: SQL; idempotencyKey: SQL };
const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
// Closed producer audit: these save a run's old input, not a new person's act.
// continuous-unanswered: is the failed run's unanswered-input handback (native-continuous-unanswered.ts).
const rewrittenReceiptPrefixes = ["interaction-retained:", "person-stop-postpress:", "continuous-unanswered:"] as const;

/** BUGS-41 v5 §7.1: (i) user, (ii) no system rewrite, (iii) not input-only.
 * Both public forms use this definition and the same closed rewrite list. */
function personOwnWake<T>(user: T, rewrites: T[], inputOnly: T,
  and: (...values: T[]) => T, not: (value: T) => T): T {
  return and(user, ...rewrites.map(not), not(inputOnly));
}

export function isPersonOwnWake(wake: Wake): boolean {
  const payload = object(wake.payload);
  return personOwnWake(wake.requestedByActorType === "user", [
    ...rewrittenReceiptPrefixes.map(prefix => wake.idempotencyKey?.startsWith(prefix) === true),
    typeof object(payload.taskRetry).initiatedBy === "string",
  ], payload.preDispatchInputOnly === true, (...values) => values.every(Boolean), value => !value);
}

/** Pass SQL column expressions, not alias strings; nulls have the same meaning as in TS. */
export function isPersonOwnWakeSql(wake: WakeSql): SQL {
  return personOwnWake(sql`coalesce(${wake.requestedByActorType} = 'user', false)`, [
    ...rewrittenReceiptPrefixes.map(prefix => sql`left(coalesce(${wake.idempotencyKey}, ''), length(${prefix})) = ${prefix}`),
    sql`coalesce(jsonb_typeof(${wake.payload}#>'{taskRetry,initiatedBy}') = 'string', false)`,
  ], sql`coalesce(${wake.payload}->'preDispatchInputOnly' = 'true'::jsonb, false)`,
  (...values) => sql`(${sql.join(values, sql` and `)})`, value => sql`not (${value})`);
}
