import { and, desc, eq, isNull, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { personsPiCrash, readKeptPiCrash } from "./native-terminal-hold.js";

type Session = { companyId: string; agentId: string; issueId: string; normalizedSessionId: string; currentRunId: string };
type Run = { id: string; createdAt: Date; runnerProfileJson: { sessionCheckpoint: unknown; nativeControllerRecovery: unknown } };
const record = (value: unknown) => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
/** As many failed starts in a row as the selection of a session's run looks back. */
const MOST = 32;

/** An ended start that no turn began in, by its own records. */
async function noTurnBegan(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [row] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "failed"),
      eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId),
      isNull(heartbeatRuns.sessionIdAfter), sql`${heartbeatRuns.resultJson}->>'firstTurnDispatchCommitted' is distinct from 'true'`,
      sql`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,activeTurnId}' is null`,
      sql`not exists (select 1 from ${nativeRunResults} where ${nativeRunResults.companyId} = ${companyId} and ${nativeRunResults.runId} = ${runId})`,
      sql`not exists (select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.companyId} = ${companyId} and ${heartbeatRunEvents.runId} = ${runId}
        and ${heartbeatRunEvents.eventType} ~ '^(turn|item|tool)\\.')`)).limit(1);
  return Boolean(row);
}

/**
 * Fork: a start signed its Runner in and crashed while it opened the saved conversation. It wrote no session record of its own, so a
 * server without that start's files can't go on from it. It goes on from the run that saved the conversation, as the server that has
 * the files does. Only the system's crash delivery or the same person's intervening message or Retry may ask, and only for the
 * conversation that the hold names. The step goes over starts in which no turn began, one or more in a row, and never over a run that had one.
 */
export async function writerBeforeFallenOpening<R extends Run>(db: Db, session: Session, fallen: R,
  runBefore: (skipped: string[]) => Promise<R | null>): Promise<R | null> {
  const { companyId, agentId, issueId, currentRunId } = session;
  const binding = { companyId, agentId, issueId, runId: currentRunId };
  const kept = await readKeptPiCrash(db, binding) ?? await personsPiCrash(db, binding, fallen.id);
  if (!kept || kept.sourceRunId !== fallen.id || kept.nativeSessionId !== session.normalizedSessionId) return null;
  const skipped: string[] = [];
  for (let run: R | null = fallen; run && skipped.length < MOST; run = await runBefore(skipped)) {
    if (run.runnerProfileJson.nativeControllerRecovery != null) {
      const saved = record(run.runnerProfileJson.sessionCheckpoint);
      return saved.sessionId === kept.sessionId && saved.providerSessionId === kept.providerSessionId ? run : null;
    }
    if (!await noTurnBegan(db, companyId, run.id)) return null;
    skipped.push(run.id);
  }
  return null;
}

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

/** Whether a start that fell before its turn made the current save of its own Runner's state (`savedRunId`), and nobody worked in the
 * conversation since. An earlier version of the server let such a save take the place of the good one. */
export async function savedByFallenOpening(db: Db, start: Start, savedRunId: string): Promise<boolean> {
  if (await currentSaveRunId(db, start) !== savedRunId || !await noTurnBegan(db, start.companyId, savedRunId)) return false;
  const writer = await runBeforeOpening(db, start);
  const [fallen] = await db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, start.companyId),
    eq(heartbeatRuns.id, savedRunId), eq(heartbeatRuns.nativeSessionId, start.nativeSessionId))).limit(1);
  return !!writer && !!fallen && writer.createdAt < fallen.createdAt;
}
