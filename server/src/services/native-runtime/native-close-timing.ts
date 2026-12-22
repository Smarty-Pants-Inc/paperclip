import { logger } from "../../middleware/logger.js";
import { measureRunPhase, type ExecutionPhase } from "../execution-preparation-timing.js";

export type NativeCloseWaitDetails = Record<string, string | number | boolean>;

/** Time one wait of a warm session's close through the run timing helper and write one structured debug line per wait. */
export async function measureNativeCloseWait<T>(
  phase: ExecutionPhase,
  details: NativeCloseWaitDetails,
  work: () => Promise<T>,
): Promise<T> {
  const startedAt = Date.now();
  let outcome: "ok" | "failed" = "failed";
  const reason = Object.entries(details).map(([key, value]) => `${key}=${value}`).join(" ");
  try {
    const result = await measureRunPhase(phase, work, reason ? { reason } : undefined);
    outcome = "ok";
    return result;
  } finally {
    const ms = Math.max(0, Date.now() - startedAt);
    try { logger.debug({ phase, ms, outcome, ...details }, "Native session close wait"); } catch { /* timing must never change the close */ }
  }
}

/** Time a checkpoint row-lock wait under the close phase only while a close is in progress. */
export async function measureNativeCheckpointRowLockWait<T>(
  closeInProgress: boolean,
  details: NativeCloseWaitDetails,
  work: () => Promise<T>,
): Promise<T> {
  return measureNativeCloseWait(closeInProgress ? "warm_close.checkpoint.row_lock" : "checkpoint.row_lock", details, work);
}
