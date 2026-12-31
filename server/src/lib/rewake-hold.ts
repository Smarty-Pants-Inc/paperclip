import { agentWakeupRequests } from "@paperclipai/db";
import { sql } from "drizzle-orm";

/** Another agent's comment that arrived while its reader rests after quiet runs (issue-rewake-throttle.ts). The
 * saved wake carries the end of that rest here. Only the server writes this key. */
export const REWAKE_HOLD_KEY = "rewakeHold";
export const rewakeHoldUntilSql = sql<string | null>`${agentWakeupRequests.payload}#>>${`{${REWAKE_HOLD_KEY},until}`}`;
export const isRewakeHeldSql = sql`${rewakeHoldUntilSql} is not null`;

/** When the rest ends, in milliseconds, or null for a wake that was not held for it. */
export function rewakeHeldUntil(payload: Record<string, unknown> | null | undefined): number | null {
  const until = (payload?.[REWAKE_HOLD_KEY] as { until?: unknown } | undefined)?.until;
  const at = typeof until === "string" ? Date.parse(until) : NaN;
  return Number.isFinite(at) ? at : null;
}
