import { sql, type SQL } from "drizzle-orm";

type WakeSql = { id: SQL; companyId: SQL; requestedByActorType: SQL; payload: SQL; idempotencyKey: SQL };
// Closed producer audit: these save a run's old input, not a new person's act.
// continuous-unanswered: is the failed run's pre-dispatch input handback (native-predispatch-input.ts).
// pause-returned: is the input Pi handed back at a manual Pause (person-stop-before-turn.ts).
const rewrittenReceiptPrefixes = ["interaction-retained:", "person-stop-postpress:", "continuous-unanswered:", "pause-returned:"] as const;

/** BUGS-41 v5 §7.1: (i) user, (ii) no system rewrite, (iii) not input-only.
 * Pass SQL column expressions, not alias strings; a null counts as false. */
export function isPersonOwnWakeSql(wake: WakeSql): SQL {
  return sql`(${sql.join([sql`coalesce(${wake.requestedByActorType} = 'user', false)`,
    ...rewrittenReceiptPrefixes.map(prefix => sql`not (left(coalesce(${wake.idempotencyKey}, ''), length(${prefix})) = ${prefix})`),
    sql`not (coalesce(jsonb_typeof(${wake.payload}#>'{taskRetry,initiatedBy}') = 'string', false))`,
    sql`not (coalesce(${wake.payload}->'preDispatchInputOnly' = 'true'::jsonb, false))`], sql` and `)})`;
}
