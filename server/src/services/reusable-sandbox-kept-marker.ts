import { sql } from "drizzle-orm";
import { environmentLeases } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";

export const REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY = "reusableSandboxKeptAfterReplacement";

/** A stop ordered by Retry protects the disk even before a replacement commits. Unlike a replacement
 * marker, it still permits resuming a matching sandbox once the provider confirms the stop. */
export const STOPPED_BY_RETRY_KEY = "stoppedByRetry";

export function reusableSandboxKeptAfterReplacement(lease: Pick<EnvironmentLease, "metadata">): boolean {
  const marker = lease.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY];
  return typeof marker === "object" && marker !== null && !Array.isArray(marker);
}

/** Fork: the mark is the server's own, on the one lease it was written on. */
export function withoutReplacementMarker<T extends Record<string, unknown> | null | undefined>(metadata: T): T {
  if (!metadata || !Object.hasOwn(metadata, REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY)) return metadata;
  const { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: _mark, ...rest } = metadata;
  return rest as T;
}

export function stoppedByRetry(lease: Pick<EnvironmentLease, "metadata">): boolean {
  return lease.metadata?.[STOPPED_BY_RETRY_KEY] !== undefined;
}

export function reusableSandboxProtected(lease: Pick<EnvironmentLease, "metadata">): boolean {
  return stoppedByRetry(lease) || reusableSandboxKeptAfterReplacement(lease);
}

export function reusableSandboxUnprotectedSql() {
  return sql`not coalesce(${environmentLeases.metadata} ?| array[${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, ${STOPPED_BY_RETRY_KEY}], false)`;
}

// Fork: cleanup is not task use. Read the marker on the row being written,
// not a possibly older copy selected before the replacement committed.
export function cleanupLastUsedAt(now: Date) {
  return sql`case when ${reusableSandboxUnprotectedSql()} then ${now.toISOString()}::timestamptz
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

/** Fork: kept for good, by an acquisition that knew that its provider can stop it with its disk. The warm expiry stops it once,
 * unless a Retry already did so. A subsequent resume attempt puts the lease back in retained before
 * the provider call: even an expired reply can have started the sandbox. */
export function keptSandboxToStopSql() {
  const marker = sql`${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}`;
  return sql`coalesce(${marker}->>'stopAfterWindow' = 'true' and ${marker}->>'disposition' is null
    and (${environmentLeases.status} = 'retained' or not ${environmentLeases.metadata} ? ${STOPPED_BY_RETRY_KEY}), false)`;
}
