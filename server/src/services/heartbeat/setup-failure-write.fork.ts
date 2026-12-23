import type { heartbeatRuns } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { postgresErrorCode } from "../transient-lock-contention.js";

type Written = { run: typeof heartbeatRuns.$inferSelect | null; updated: boolean };

/** Each attempt has its own tries of one second each at a held row. With the pauses all of them take about a minute. */
const ATTEMPTS = 12, PAUSE_MS = 250, LONGEST_PAUSE_MS = 2_000;

/**
 * Fork: a start that fell has to end its own run. When somebody holds the rows, the write is tried again: nobody else ends the
 * run before the sweep, five minutes later, and until then the task looks busy. `unwritten`: the run still stands as it was.
 */
export async function writeSetupFailure<T extends Written>(runId: string, write: () => Promise<T>): Promise<T | { run: null; updated: false; unwritten: true }> {
  for (let attempt = 1; ; attempt++) {
    try { return await write(); }
    catch (error) {
      const cause = { runId, attempt, attempts: ATTEMPTS, sqlState: postgresErrorCode(error), errorName: error instanceof Error ? error.name : typeof error };
      if (attempt >= ATTEMPTS) {
        logger.error({ ...cause, err: error }, "a failed start could not end its run; the sweep of lost runs ends it");
        return { run: null, updated: false, unwritten: true };
      }
      logger.warn(cause, "a failed start could not end its run yet; trying again");
      await new Promise(resolve => setTimeout(resolve, Math.min(PAUSE_MS * attempt, LONGEST_PAUSE_MS)));
    }
  }
}
