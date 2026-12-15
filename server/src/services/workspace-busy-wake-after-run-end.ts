import { eq, sql } from "drizzle-orm";
import { afterTransactionCommit, heartbeatRuns, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { wakeWorkspaceBusyWaitersInTx } from "../modules/run-dispatch/adapters/workspace-busy-wait.js";
import { HEARTBEAT_RUN_TERMINAL_STATUSES } from "./heartbeat/run-terminal-statuses.js";

/**
 * Wakes the workspace-busy retries parked behind a run that has ended. It is
 * for paths that end a running run without writeRunStatus, and it runs after
 * their terminal write has committed, in a short transaction of its own.
 *
 * Lock order: writeRunStatus locks the waiters and then the run it ends. A
 * path that locks the run first must not lock waiters in the same
 * transaction, or the two can deadlock. Here the run row is read without a
 * lock and only waiter rows are locked, so no new order is created.
 *
 * It does nothing unless the run is terminal, so a repeated call is harmless:
 * a woken waiter is already due and is not selected again. A failure is
 * logged, not thrown, because the run's end has already committed. If the
 * wake is lost (an error, or the process stops before it runs), each waiter's
 * own bounded re-check still applies, as it did before.
 *
 * Its lock and statement waits are bounded, because callers await it before
 * their own cleanup. A waiter row held elsewhere ends the wake with a logged
 * error instead of holding that cleanup up; the re-check then applies.
 */
export async function wakeWorkspaceWaitersAfterRunEnded(db: Db, runId: string): Promise<number> {
  try {
    return await db.transaction(async (transaction) => {
      const tx = transaction as unknown as Db;
      await tx.execute(sql`set local lock_timeout = '2s'`);
      await tx.execute(sql`set local statement_timeout = '5s'`);
      const [run] = await tx
        .select({
          companyId: heartbeatRuns.companyId,
          status: heartbeatRuns.status,
          contextSnapshot: heartbeatRuns.contextSnapshot,
          scheduledRetryReason: heartbeatRuns.scheduledRetryReason,
        })
        .from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, runId))
        .limit(1);
      if (!run || !HEARTBEAT_RUN_TERMINAL_STATUSES.some((status) => status === run.status)) return 0;
      return wakeWorkspaceBusyWaitersInTx(tx, {
        companyId: run.companyId,
        runId,
        contextSnapshot: run.contextSnapshot,
        scheduledRetryReason: run.scheduledRetryReason,
        now: new Date(),
      });
    });
  } catch (error) {
    logger.warn({ err: error, runId }, "workspace-busy waiters of an ended run were not woken; their re-check still applies");
    return 0;
  }
}

/**
 * The same wake, for a path that ends a run inside a transaction: it runs
 * once the outermost transaction commits, and at once when none is open.
 * `db` must be the root database handle, not a transaction handle. Never
 * awaited, so it cannot hold up the commit it waits for.
 */
export function wakeWorkspaceWaitersAfterCommit(db: Db, runId: string): void {
  afterTransactionCommit(() => {
    void wakeWorkspaceWaitersAfterRunEnded(db, runId);
  });
}
