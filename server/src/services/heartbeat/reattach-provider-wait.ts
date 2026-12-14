import { boundedProviderUnavailableUntil, EnvironmentProviderUnavailableError } from "../environment-provider-unavailable-error.js";
import { ENVIRONMENT_PROVIDER_WAIT } from "../environment-provider-wait.js";

const MAX_CAUSE_DEPTH = 8;

/**
 * The time a re-attach preparation may wait for: the sandbox provider refused
 * to start the run's exact lease until a time it named (the environment
 * orchestrator's `EnvironmentProviderUnavailableError`, on the error or one of
 * its causes). Only a future time within the provider-wait lane's ceiling
 * counts; anything else, or no named time, is not a wait and fails as before.
 */
export function reattachProviderWaitUntil(error: unknown, nowMs = Date.now()): string | null {
  const seen = new Set<unknown>();
  let current = error;
  for (let depth = 0; depth < MAX_CAUSE_DEPTH && current != null && !seen.has(current); depth++) {
    seen.add(current);
    if (current instanceof EnvironmentProviderUnavailableError) {
      const until = boundedProviderUnavailableUntil(current.unavailableUntil, nowMs);
      return until && Date.parse(until) - nowMs <= ENVIRONMENT_PROVIDER_WAIT.ceilingMs ? until : null;
    }
    try { current = (current as { cause?: unknown }).cause; }
    catch { return null; }
  }
  return null;
}
