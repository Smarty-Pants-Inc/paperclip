import { sql, type SQL } from "drizzle-orm";

type WakeSql = { id: SQL; companyId: SQL; requestedByActorType: SQL; payload: SQL; idempotencyKey: SQL };
// Closed producer audit: these save a run's old input, not a new person's act.
// continuous-unanswered: is the failed run's pre-dispatch input handback (native-predispatch-input.ts).
const rewrittenReceiptPrefixes = ["interaction-retained:", "person-stop-postpress:", "continuous-unanswered:"] as const;

/** BUGS-41 v5 §7.1: (i) user, (ii) no system rewrite, (iii) not input-only.
 * The SQL form below uses this definition and the closed rewrite list. */
function personOwnWake<T>(user: T, rewrites: T[], inputOnly: T,
  and: (...values: T[]) => T, not: (value: T) => T): T {
  return and(user, ...rewrites.map(not), not(inputOnly));
}

/** Pass SQL column expressions, not alias strings; a null counts as false. */
export function isPersonOwnWakeSql(wake: WakeSql): SQL {
  return personOwnWake(sql`coalesce(${wake.requestedByActorType} = 'user', false)`, [
    ...rewrittenReceiptPrefixes.map(prefix => sql`left(coalesce(${wake.idempotencyKey}, ''), length(${prefix})) = ${prefix}`),
    sql`coalesce(jsonb_typeof(${wake.payload}#>'{taskRetry,initiatedBy}') = 'string', false)`,
  ], sql`coalesce(${wake.payload}->'preDispatchInputOnly' = 'true'::jsonb, false)`,
  (...values) => sql`(${sql.join(values, sql` and `)})`, value => sql`not (${value})`);
}
