import { eq } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";
import { boundedProviderUnavailableUntil, EnvironmentProviderUnavailableError } from "../environment-provider-unavailable-error.js";
import { ENVIRONMENT_PROVIDER_WAIT } from "../environment-provider-wait.js";
import { NATIVE_INTERRUPTION_NO_PROGRESS_DEADLINE_MS } from "../fresh-continuation-fallback.js";
import { previousInterruptionStartedAt } from "../native-runtime/native-restart-recovery.js";

const MAX_CAUSE_DEPTH = 8;
/** Restart recovery refuses a run interrupted longer than its no-progress deadline: no wait may outlast it. */
export const REATTACH_PROVIDER_WAIT_HORIZON_MS = Math.min(ENVIRONMENT_PROVIDER_WAIT.ceilingMs, NATIVE_INTERRUPTION_NO_PROGRESS_DEADLINE_MS);
/** The retry comes this long after the named time at most: a fixed margin plus a spread. */
export const REATTACH_PROVIDER_WAIT_MARGIN_MS = 50;
export const REATTACH_PROVIDER_WAIT_SPREAD_MS = 1_000;

/** When the next try may come at the latest: no earlier than the named time, spread so runs refused together do not return together. */
export function reattachProviderWaitRetryAt(unavailableUntil: string, nowMs = Date.now(), random = Math.random): Date {
  return new Date(Math.max(nowMs, Date.parse(unavailableUntil)) + REATTACH_PROVIDER_WAIT_MARGIN_MS
    + Math.floor(Math.min(Math.max(random(), 0), 0.999) * REATTACH_PROVIDER_WAIT_SPREAD_MS));
}

/**
 * When restart recovery stops claiming this run: its no-progress deadline,
 * counted from the interruption its last claim recorded, not from now.
 */
export async function reattachProviderWaitBudgetEndsAt(db: Db, runId: string, nowMs = Date.now()): Promise<number> {
  const [owner] = await db.select({ history: nativeRunFinalizations.recoveryHistory }).from(nativeRunFinalizations)
    .where(eq(nativeRunFinalizations.runId, runId)).limit(1);
  const startedAt = previousInterruptionStartedAt(Array.isArray(owner?.history) ? owner.history : []);
  return Math.min(nowMs, startedAt ?? nowMs) + NATIVE_INTERRUPTION_NO_PROGRESS_DEADLINE_MS;
}

/**
 * The time a re-attach preparation may wait for: the sandbox provider refused
 * to start the run's exact lease until a time it named (the environment
 * orchestrator's `EnvironmentProviderUnavailableError`, on the error or one of
 * its causes). Only a future time within the provider-wait lane's ceiling
 * counts, and only when the retry, spread included, still comes before
 * `budgetEndsAtMs` (restart recovery refuses a run that waited longer; by
 * default its deadline from now). Anything else, or no named time, is not a
 * wait and fails as before.
 */
export function reattachProviderWaitUntil(error: unknown, nowMs = Date.now(),
  budgetEndsAtMs = nowMs + REATTACH_PROVIDER_WAIT_HORIZON_MS): string | null {
  const seen = new Set<unknown>();
  let current = error;
  for (let depth = 0; depth < MAX_CAUSE_DEPTH && current != null && !seen.has(current); depth++) {
    seen.add(current);
    if (current instanceof EnvironmentProviderUnavailableError) {
      const until = boundedProviderUnavailableUntil(current.unavailableUntil, nowMs);
      const latestRetryMs = until ? Date.parse(until) + REATTACH_PROVIDER_WAIT_MARGIN_MS + REATTACH_PROVIDER_WAIT_SPREAD_MS : Infinity;
      return until && latestRetryMs - nowMs < REATTACH_PROVIDER_WAIT_HORIZON_MS && latestRetryMs < budgetEndsAtMs ? until : null;
    }
    try { current = (current as { cause?: unknown }).cause; }
    catch { return null; }
  }
  return null;
}
