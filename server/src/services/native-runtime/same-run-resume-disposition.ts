export const SAME_RUN_RESUME_DISPOSITION = "same_run_resume";

/**
 * The same-run resume claim that took a coordinator's current controller boot and generation, read back from the
 * newest history entry: another writer (restart recovery's own ownership wait) can append after the claim. Null when
 * the newest claim is not that one.
 */
export function currentSameRunResumeClaim(coordinator: {
  recoveryHistory: unknown; controllerBootId: string | null; controllerGeneration: number;
}): Record<string, unknown> | null {
  const history = Array.isArray(coordinator.recoveryHistory) ? coordinator.recoveryHistory : [];
  for (let index = history.length - 1; index >= 0; index -= 1) {
    const entry = history[index];
    if (entry === null || typeof entry !== "object" || (entry as Record<string, unknown>).disposition !== SAME_RUN_RESUME_DISPOSITION) continue;
    const claim = entry as Record<string, unknown>;
    const generation = claim.controllerGeneration;
    return claim.controllerBootId === coordinator.controllerBootId
      && (generation === undefined || generation === coordinator.controllerGeneration) ? claim : null;
  }
  return null;
}

/**
 * Fork: only the server's own retry ever claimed this run, and no executor did. A retry takes its claim before it is prepared and
 * counts no attempt; an executor counts one in the claim it commits before it can ask for a Runner, and restart recovery charges
 * attempt 0 as well. So attempt 0 is a recorded fact, and the controller named on the row is the one that prepared the retry.
 */
export function claimedOnlyForRetry(coordinator: {
  attempt: number | null; recoveryHistory: unknown; controllerBootId: string | null; controllerGeneration: number | null;
}): boolean {
  const { recoveryHistory, controllerBootId, controllerGeneration } = coordinator;
  return coordinator.attempt === 0 && controllerGeneration !== null
    && currentSameRunResumeClaim({ recoveryHistory, controllerBootId, controllerGeneration }) !== null;
}

/**
 * What the current same-run claim carried from the wait it consumed: the run's recovery mode, whether a provider
 * session was established, and the warm owner it waited on with the time it started waiting. An exit of that attempt
 * before provider work (a failed preparation handed back, a busy agent directory) writes these back, so the next
 * claim waits on the same owner on the same clock.
 */
export function sameRunClaimOwnerWait(coordinator: Parameters<typeof currentSameRunResumeClaim>[0]): {
  recoveryMode?: string; providerSessionEstablished?: boolean; waitingForOwner?: Record<string, unknown>;
} {
  const claim = currentSameRunResumeClaim(coordinator);
  const evidence = claim?.evidence !== null && typeof claim?.evidence === "object" ? claim.evidence as Record<string, unknown> : {};
  const waitingForOwner = evidence.waitingForOwner !== null && typeof evidence.waitingForOwner === "object"
    && !Array.isArray(evidence.waitingForOwner) ? evidence.waitingForOwner as Record<string, unknown> : undefined;
  return {
    ...(typeof evidence.recoveryMode === "string" ? { recoveryMode: evidence.recoveryMode } : {}),
    ...(typeof evidence.providerSessionEstablished === "boolean" ? { providerSessionEstablished: evidence.providerSessionEstablished } : {}),
    ...(waitingForOwner ? { waitingForOwner } : {}),
  };
}

/** A due time never past the owner wait's bound: `since + boundMs` when the run waits on an owner since a known time. */
export function dueWithinOwnerWaitBound(due: Date, waitingForOwner: Record<string, unknown> | undefined, boundMs: number): Date {
  const since = typeof waitingForOwner?.since === "string" ? Date.parse(waitingForOwner.since) : Number.NaN;
  return Number.isFinite(since) ? new Date(Math.min(due.getTime(), since + boundMs)) : due;
}

/** Set on a deferral written by a same-run claim's attempt: the same-run dispatcher keeps the run (bounded). */
export const FROM_SAME_RUN_CLAIM_KEY = "fromSameRunClaim" as const;
