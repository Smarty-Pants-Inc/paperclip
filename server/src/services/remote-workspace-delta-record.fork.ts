// Fork: what became of a trial beside a whole save is written to that save's row. Somebody else can hold the row just then, or the database can be away.
// So each write waits for a short time only, lets its connection go, and comes back. Whoever ends a turn must not wait for it. A difference also gets an
// entry of its own in the company's activity log, because no save that somebody holds can keep that from being written, and no server's end can lose it then.
import { setTimeout as pause } from "node:timers/promises";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { persistActivity } from "./activity-log.js";

const WRITE_MS = 5_000, LONGEST_PAUSE_MS = 60_000, GIVE_UP_AFTER_MS = 60 * 60_000;
/** The entry of a difference. The one question of the documentation counts it, whatever the save's own row says. */
export const TRIAL_DIFFERENT = "workspace.snapshot_trial_different";
type Save = { companyId: string; workspaceId: string; saveId: string };

/** One transaction whose statements end after a short time, whatever they wait for. */
const briefly = <T>(db: Db, work: (tx: Db) => Promise<T>) => db.transaction(async tx => {
  await tx.execute(sql`select set_config('statement_timeout', ${`${WRITE_MS}ms`}, true)`);
  return work(tx as unknown as Db);
});

/** Changes the metadata of a save's row where `when` holds, in one try. It answers whether there was such a row. */
export const writeOnSave = (db: Db, { companyId, workspaceId, saveId }: Save, metadata: SQL, when: SQL) => briefly(db, async tx =>
  (await tx.update(snapshots).set({ metadata }).where(and(eq(snapshots.companyId, companyId), eq(snapshots.executionWorkspaceId, workspaceId), eq(snapshots.id, saveId), when))
    .returning({ id: snapshots.id })).length > 0);

/** Tries a write for an hour. It never throws, and it keeps no server from ending. */
async function untilWritten({ companyId, workspaceId, saveId }: Save, write: () => Promise<unknown>): Promise<void> {
  const began = performance.now();
  for (let wait = 1_000; ; wait = Math.min(2 * wait, LONGEST_PAUSE_MS)) {
    try { await write(); return; } catch (error) {
      const again = performance.now() - began < GIVE_UP_AFTER_MS;
      logger[again ? "warn" : "error"]({ err: error, companyId, workspaceId, snapshotId: saveId, again }, "What became of the trial beside a workspace save could not be recorded");
      if (!again) return;
    }
    await pause(wait, undefined, { ref: false });
  }
}

/** Puts the outcome of a trial on its save's row and, if it is a difference, into the activity log. Neither of the two waits for the other. */
export async function recordOutcome(db: Db, save: Save, outcome: { result: string; reason?: string }, metadata: SQL, when: SQL, besideId?: string): Promise<void> {
  await Promise.all([untilWritten(save, () => writeOnSave(db, save, metadata, when)),
    outcome.result === "different" && untilWritten(save, () => briefly(db, tx => persistActivity(tx, { companyId: save.companyId, actorType: "system", actorId: "remote-workspaces",
      action: TRIAL_DIFFERENT, entityType: "execution_workspace", entityId: save.workspaceId, details: { snapshotId: save.saveId, reason: outcome.reason ?? null, besideId: besideId ?? null } })))]);
}
