/**
 * The recovery window of a held run: saved-work recovery retries inside it from its first failure, and the
 * fresh-continuation fallback lets saved-work recovery that is still advancing keep it. One constant for both, in
 * a leaf module, so the execution blocker can show the same time without an import cycle.
 */
export const HELD_RECOVERY_BOUND_MS = 30 * 60_000;

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * The latest time (epoch ms) a recovery hold keeps the task waiting, from the current wait only, or null when
 * no stop is known yet.
 * - A hold with saved-work recovery: only that recovery's current generation counts. A person's Retry starts a
 *   new generation with a fresh budget, so an older generation's times (and the hold's creation) never count:
 *   its deadline; else its first failure plus the window; else, while it has not failed yet, no stop yet.
 * - Any other hold: the fresh-continuation fallback's first pending check plus the window; else no stop yet.
 */
export function heldRecoveryStopAt(evidence: Record<string, unknown> | null | undefined): number | null {
  const recovery = object(evidence?.systemRecovery);
  if (Object.keys(recovery).length) {
    if (typeof recovery.deadlineAt === "number") return recovery.deadlineAt;
    if (typeof recovery.firstFailureAt === "number") return recovery.firstFailureAt + HELD_RECOVERY_BOUND_MS;
    return null;
  }
  const check = object(evidence?.freshContinuationCheck);
  if (check.kind === "exact_recovery_pending" && typeof check.firstPendingAt === "number")
    return check.firstPendingAt + HELD_RECOVERY_BOUND_MS;
  return null;
}
