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
