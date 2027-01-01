import { agentWakeupRequests } from "@paperclipai/db";
import { sql } from "drizzle-orm";

/** Another agent's comment that arrived while its reader rests after quiet runs (issue-rewake-throttle.ts). The saved wake
 * carries the end of that rest under this key. The key alone proves nothing, because a caller of an older server could store
 * any payload: only the server's own hold writes this reason. A promoted wake gets another reason, so it is held no more. */
export const REWAKE_HOLD_KEY = "rewakeHold";
export const REWAKE_HOLD_REASON = "issue_comment_held_for_rewake";
export const rewakeHoldUntilSql = sql<string | null>`case when ${agentWakeupRequests.reason} = ${REWAKE_HOLD_REASON}::text
  and ${agentWakeupRequests.requestedByActorType} = 'agent' then ${agentWakeupRequests.payload}#>>${`{${REWAKE_HOLD_KEY},until}`} end`;
export const isRewakeHeldSql = sql`(${rewakeHoldUntilSql}) is not null`;

/** When the rest ends, in milliseconds, or null for a wake that the server did not hold for it. */
export function rewakeHeldUntil(wake: { reason: string | null; requestedByActorType: string | null; payload: Record<string, unknown> | null }): number | null {
  if (wake.reason !== REWAKE_HOLD_REASON || wake.requestedByActorType !== "agent") return null;
  const until = (wake.payload?.[REWAKE_HOLD_KEY] as { until?: unknown } | undefined)?.until;
  const at = typeof until === "string" ? Date.parse(until) : NaN;
  return Number.isFinite(at) ? at : null;
}
