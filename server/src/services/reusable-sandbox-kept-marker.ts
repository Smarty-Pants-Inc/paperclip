import { sql } from "drizzle-orm";
import { environmentLeases } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";

export const REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY = "reusableSandboxKeptAfterReplacement";

/** Fork: a Retry ordered the stop of this outdated sandbox and leaves it with its disk. Unlike the stop order, this stays on the
 * lease after the confirmation. The next Retry marks it as kept, and no other run removes it before that. */
export const STOPPED_BY_RETRY_KEY = "stoppedByRetry";

export function reusableSandboxKeptAfterReplacement(lease: Pick<EnvironmentLease, "metadata">): boolean {
  const marker = lease.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY];
  return typeof marker === "object" && marker !== null && !Array.isArray(marker);
}

// Fork: cleanup is not task use. Read the marker on the row being written,
// not a possibly older copy selected before the replacement committed.
export function cleanupLastUsedAt(now: Date) {
  return sql`case when ${reusableSandboxNotKeptAfterReplacementSql()} then ${now.toISOString()}::timestamptz
    else ${environmentLeases.lastUsedAt} end`;
}

/** Fork: replaced, and to be removed once nothing needs it. A marker without this disposition keeps the sandbox. */
export function reusableSandboxRetired(lease: Pick<EnvironmentLease, "metadata">): boolean {
  return reusableSandboxKeptAfterReplacement(lease)
    && (lease.metadata![REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as { disposition?: unknown }).disposition === "retire";
}

export function reusableSandboxRetiredSql() {
  return sql`coalesce(${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'disposition' = 'retire', false)`;
}

export function reusableSandboxNotKeptAfterReplacementSql() {
  return sql`not coalesce(${environmentLeases.metadata} ? ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, false)`;
}

/** Fork: kept for good, by an acquisition that knew that its provider can stop it with its disk. The warm expiry stops it once,
 * unless a Retry has already ordered that stop. */
export function keptSandboxToStopSql() {
  const marker = sql`${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}`;
  return sql`coalesce(${marker}->>'stopAfterWindow' = 'true' and ${marker}->>'disposition' is null
    and not ${environmentLeases.metadata} ? ${STOPPED_BY_RETRY_KEY}, false)`;
}
