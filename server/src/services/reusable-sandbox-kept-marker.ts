import { sql } from "drizzle-orm";
import { environmentLeases } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { SANDBOX_OPEN_IN_DOUBT_KEY } from "./sandbox-open-in-doubt.fork.js";

export const REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY = "reusableSandboxKeptAfterReplacement";

export function reusableSandboxKeptAfterReplacement(lease: Pick<EnvironmentLease, "metadata">): boolean {
  const marker = lease.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY];
  return typeof marker === "object" && marker !== null && !Array.isArray(marker);
}

/** Fork: the mark and the note of a stop that is owed are the server's own, on the one lease they were written on. */
export function withoutReplacementMarker<T extends Record<string, unknown> | null | undefined>(metadata: T): T {
  if (!metadata) return metadata;
  const { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: _mark, [SANDBOX_OPEN_IN_DOUBT_KEY]: _note, ...rest } = metadata;
  return rest as T;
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

/** Fork: it was given up, and no other sandbox has taken its place. The task's next run tries it once more (tryRetiredSandboxOnceMore). */
export const reusableSandboxAwaitsRun = (lease: Pick<EnvironmentLease, "metadata">): boolean => reusableSandboxRetired(lease)
  && (lease.metadata![REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as { replacementLeaseId?: unknown }).replacementLeaseId == null;

export function reusableSandboxRetiredSql() {
  return sql`coalesce(${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'disposition' = 'retire', false)`;
}

/** Fork: the run that tries a retired sandbox once more. The mark stays until that run has taken the sandbox over. */
export const reusableSandboxTriedBySql = () => sql`${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'triedBy'`;

/** Fork: a sandbox this run may take: one that nothing marked, or the retired one it tries once more. */
export function reusableSandboxFreeForSql(runId: string | null | undefined) {
  return sql`(${reusableSandboxNotKeptAfterReplacementSql()} or (${reusableSandboxRetiredSql()} and ${reusableSandboxTriedBySql()} = ${runId ?? ""}))`;
}

export function reusableSandboxNotKeptAfterReplacementSql() {
  return sql`not coalesce(${environmentLeases.metadata} ? ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, false)`;
}
