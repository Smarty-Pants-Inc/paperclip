// Fork: a sandbox shows an older version of a conversation than its save (besideTheSave, runner-authority-collision.fork.ts). Mostly that
// passes within minutes. It can also stay so, for example when the sandbox's disk was set back. A session that is kept ready has to
// close all the same: until it does, no later message is answered.
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";

type Binding = { companyId: string; issueId: string; runId: string };
const SINCE = "savedHistoryOutOfSightSince", WAIT_MINUTES = 10;

/** The current save was made after the last turn this run began, so it holds that turn. The older version in the sandbox has nothing that the
 * save lacks: nothing would be lost. Both times are the database's own. */
export async function saveHoldsLastTurn(db: Db, { companyId, issueId, runId }: Binding): Promise<boolean> {
  const [held] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, runId), eq(nativeHarnessBackups.status, "current"),
    sql`not exists (select 1 from heartbeat_run_events begun where begun.company_id = ${companyId} and begun.run_id = ${runId}
      and begun.event_type in ('turn.accepted', 'turn.started') and begun.created_at > ${nativeHarnessBackups.createdAt})`)).limit(1);
  return held !== undefined;
}

/** The last turn is in no save, so the sandbox is asked again, but not for ever. True once it has shown the older version for ten minutes,
 * counted from the first time, whichever server asks. */
export async function outOfSightTooLong(db: Db, { companyId, runId }: Binding): Promise<boolean> {
  const [run] = await db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_build_object(${SINCE}::text, clock_timestamp()) || coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb)` })
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)))
    .returning({ long: sql<boolean>`(${heartbeatRuns.runnerProfileJson}->>${SINCE}::text)::timestamptz < clock_timestamp() - make_interval(mins => ${WAIT_MINUTES}::int)` });
  return run?.long === true;
}
