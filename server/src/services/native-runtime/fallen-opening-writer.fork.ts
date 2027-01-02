import { and, desc, eq, sql } from "drizzle-orm";
import { heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";

type Start = { companyId: string; runId: string; nativeSessionId: string; scopeDigest: string };
/** The newest run before this start with a session record of its own: the next start goes on from its journal. */
async function runBeforeOpening(db: Db, start: Start) {
  const [writer] = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, start.companyId),
    eq(heartbeatRuns.nativeSessionId, start.nativeSessionId), sql`${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery' is not null`,
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select own.created_at, own.id from heartbeat_runs own
      where own.company_id = ${start.companyId} and own.id = ${start.runId})`)).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return writer;
}
/** The run that made the session's current save. */
async function currentSaveRunId(db: Db, start: Start): Promise<string | undefined> {
  const [save] = await db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, start.companyId),
    eq(nativeHarnessBackups.scopeDigest, start.scopeDigest), eq(nativeHarnessBackups.status, "current"))).limit(1);
  return save?.runId;
}

/** Whether that run made the session's current save. If it could not save, the copy of a start that never opened the conversation can be
 * the newest one there is, and is taken as before. */
export async function savedByRunBeforeOpening(db: Db, start: Start): Promise<boolean> {
  const writer = await runBeforeOpening(db, start);
  return !!writer && await currentSaveRunId(db, start) === writer.id;
}
