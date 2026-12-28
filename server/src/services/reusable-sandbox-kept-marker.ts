import { sql, type SQL } from "drizzle-orm";
import { environmentLeases } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";

export const REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY = "reusableSandboxKeptAfterReplacement";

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

export function reusableSandboxRetiredSql(metadata: SQL = sql`${environmentLeases.metadata}`) {
  return sql`coalesce(${metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'disposition' = 'retire', false)`;
}

export function reusableSandboxNotKeptAfterReplacementSql() {
  return sql`not coalesce(${environmentLeases.metadata} ? ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, false)`;
}
