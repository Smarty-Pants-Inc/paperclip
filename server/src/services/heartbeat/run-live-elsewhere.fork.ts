import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { activeRunHeldByLivePeerUntil } from "./recovery-run-ownership.js";

/**
 * Fork: with several servers on one database, a running run that this process does not know can be live on another one. The
 * zombie check of the wake admission (`isZombieRun`) reads only this process's own runs, so a wake that arrived here made a
 * second run beside it, and the first one's next resume then ended as superseded, with its conversation left behind. The
 * saved ownership decides instead, by the same read the active recovery uses. Without a live owner nothing changes: a run
 * whose server is gone is a zombie as before, at the latest when its lease ends.
 */
export async function liveHereOrElsewhere(db: Pick<Db, "select">, run: { id: string; companyId: string; status: string } | null | undefined,
  live: { has(id: string): boolean }): Promise<{ has(id: string): boolean }> {
  if (run?.status !== "running" || live.has(run.id)) return live;
  const [held] = await db.select({ until: activeRunHeldByLivePeerUntil() }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId))).limit(1);
  return held?.until ? { has: id => id === run.id || live.has(id) } : live;
}
