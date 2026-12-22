import { sql } from "drizzle-orm";
import { environmentLeases } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";

export const REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY = "reusableSandboxKeptAfterReplacement";

export function reusableSandboxKeptAfterReplacement(lease: Pick<EnvironmentLease, "metadata">): boolean {
  const marker = lease.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY];
  return typeof marker === "object" && marker !== null && !Array.isArray(marker);
}

/**
 * Fork: a sandbox kept because its unretired owner ended without a result. It is stopped, never resumed, and ends as
 * any other released sandbox does. A sandbox kept for another reason has no `unretiredOwnerRunId` and stays held.
 */
export function keptUnretiredOwnerRunId(lease: Pick<EnvironmentLease, "metadata">): string | null {
  const marker = lease.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY];
  const runId = typeof marker === "object" && marker !== null ? (marker as Record<string, unknown>).unretiredOwnerRunId : null;
  return typeof runId === "string" && runId.length > 0 ? runId : null;
}

/** Fork: the row's sandbox may be destroyed: no replacement keeps it, or only the bounded keep above does. */
export function reusableSandboxNotHeldAfterReplacementSql() {
  return sql`(${reusableSandboxNotKeptAfterReplacementSql()}
    or ${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'unretiredOwnerRunId' <> '')`;
}

export function reusableSandboxNotKeptAfterReplacementSql() {
  return sql`not coalesce(${environmentLeases.metadata} ? ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, false)`;
}
