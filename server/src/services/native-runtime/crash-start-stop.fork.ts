// Fork: a person's Stop on a run that fell while it opened a saved conversation (crash-start-owed.fork.ts). The run counts as failed then, so
// only the presses themselves tell of it.
import { sql } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";
import { personStopOutcome } from "../person-stop-result.js";

/** All that personStopPressedAt reads of a run's result, which can be large. */
export const personStopRecords = sql<Record<string, unknown>>`jsonb_strip_nulls(jsonb_build_object('personStop', ${heartbeatRuns.resultJson}->'personStop',
  'personStopHeld', ${heartbeatRuns.resultJson}->'personStopHeld', 'personStopPresses', ${heartbeatRuns.resultJson}->'personStopPresses',
  'personStopAttempts', ${heartbeatRuns.resultJson}->'personStopAttempts'))`;

/** When a person last stopped this run, in ms: null when nobody did or every press missed, NaN when the time is unreadable. */
export async function stoppedAt(run: { id: string; resultJson: Record<string, unknown> | null }): Promise<number | null> {
  // Loaded when it is asked: that file reads much of the server.
  const { personStopPressedAt } = await import("../saved-receipt-authority.js");
  return personStopPressedAt(run);
}

/** Whether a press can still turn out to have missed: nothing is ended for good on it. */
export function stopUndecided(resultJson: Record<string, unknown> | null): boolean {
  const mark = resultJson?.personStop as { interrupt?: { state?: unknown } } | undefined, attempts = resultJson?.personStopAttempts;
  return personStopOutcome(resultJson) === "pending" || mark?.interrupt?.state === "pending"
    || Array.isArray(attempts) && attempts.some(attempt => attempt?.state === "pending");
}
