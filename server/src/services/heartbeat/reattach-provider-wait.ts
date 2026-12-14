import { boundedProviderUnavailableUntil, EnvironmentProviderUnavailableError } from "../environment-provider-unavailable-error.js";
import { ENVIRONMENT_PROVIDER_WAIT } from "../environment-provider-wait.js";
import { NATIVE_INTERRUPTION_NO_PROGRESS_DEADLINE_MS } from "../fresh-continuation-fallback.js";

const MAX_CAUSE_DEPTH = 8;
/** Restart recovery refuses a run interrupted longer than its no-progress deadline: no wait may outlast it. */
export const REATTACH_PROVIDER_WAIT_HORIZON_MS = Math.min(ENVIRONMENT_PROVIDER_WAIT.ceilingMs, NATIVE_INTERRUPTION_NO_PROGRESS_DEADLINE_MS);

/**
 * The time a re-attach preparation may wait for: the sandbox provider refused
 * to start the run's exact lease until a time it named (the environment
 * orchestrator's `EnvironmentProviderUnavailableError`, on the error or one of
 * its causes). Only a future time within the provider-wait lane's ceiling and
 * within restart recovery's no-progress deadline counts: restart recovery
 * refuses a run that waited longer. Anything else, or no named time, is not a
 * wait and fails as before.
 */

export function reattachProviderWaitUntil(error: unknown, nowMs = Date.now()): string | null {
  const seen = new Set<unknown>();
  let current = error;
  for (let depth = 0; depth < MAX_CAUSE_DEPTH && current != null && !seen.has(current); depth++) {
    seen.add(current);
    if (current instanceof EnvironmentProviderUnavailableError) {
      const until = boundedProviderUnavailableUntil(current.unavailableUntil, nowMs);
      return until && Date.parse(until) - nowMs < REATTACH_PROVIDER_WAIT_HORIZON_MS ? until : null;
    }
    try { current = (current as { cause?: unknown }).cause; }
    catch { return null; }
  }
  return null;
}
