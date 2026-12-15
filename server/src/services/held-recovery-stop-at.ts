/**
 * The longest a held run's recovery waits before the fresh-continuation fallback stops waiting and
 * continues the task: saved-work recovery that is running and advancing keeps this budget; an idle
 * one gets a shorter bound (fresh-continuation-fallback). A leaf module, so the execution blocker can
 * show the same time without an import cycle.
 */
export const HELD_RECOVERY_BOUND_MS = 30 * 60_000;

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * The latest time (epoch ms) a recovery hold keeps the task waiting, in the order the waits are bounded:
 * the fallback's first pending check plus the bound; else saved-work recovery's own deadline; else its
 * first failure plus the bound; else the hold's creation plus the bound.
 */
export function heldRecoveryStopAt(evidence: Record<string, unknown> | null | undefined, createdAt: Date): number {
  const check = object(evidence?.freshContinuationCheck);
  if (check.kind === "exact_recovery_pending" && typeof check.firstPendingAt === "number")
    return check.firstPendingAt + HELD_RECOVERY_BOUND_MS;
  const recovery = object(evidence?.systemRecovery);
  if (typeof recovery.deadlineAt === "number") return recovery.deadlineAt;
  if (typeof recovery.firstFailureAt === "number") return recovery.firstFailureAt + HELD_RECOVERY_BOUND_MS;
  return createdAt.getTime() + HELD_RECOVERY_BOUND_MS;
}
