// Fork: what became of a trial beside a whole save is written to that save's row. Somebody else can hold the row just then, or the database can be away.
// So the write waits for a short time only, lets its connection go, and comes back. Whoever ends a turn must not wait for it.
import { setTimeout as pause } from "node:timers/promises";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";

const LOCK_WAIT_MS = 5_000, LONGEST_PAUSE_MS = 60_000, GIVE_UP_AFTER_MS = 60 * 60_000;

/** Changes the metadata of a save's row where `when` holds, however often that has to be tried within an hour. It never throws, and it keeps no server from ending. */
export async function recordOnSave(db: Db, save: { companyId: string; workspaceId: string; saveId: string }, metadata: SQL, when: SQL): Promise<void> {
  const { companyId, workspaceId, saveId } = save, began = performance.now();
  for (let wait = 1_000; ; wait = Math.min(2 * wait, LONGEST_PAUSE_MS)) {
    try {
      return await db.transaction(async tx => {
        await tx.execute(sql`select set_config('lock_timeout', ${`${LOCK_WAIT_MS}ms`}, true)`);
        await tx.update(snapshots).set({ metadata })
          .where(and(eq(snapshots.companyId, companyId), eq(snapshots.executionWorkspaceId, workspaceId), eq(snapshots.id, saveId), when));
      });
    } catch (error) {
      const again = performance.now() - began < GIVE_UP_AFTER_MS;
      logger[again ? "warn" : "error"]({ err: error, companyId, workspaceId, snapshotId: saveId, again }, "What became of the trial beside a workspace save could not be recorded");
      if (!again) return;
    }
    await pause(wait, undefined, { ref: false });
  }
}
