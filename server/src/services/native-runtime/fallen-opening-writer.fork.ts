import { and, desc, eq, isNull, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "../controller-process-identity.js";
import { readKeptPiCrash } from "./native-terminal-hold.js";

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
 * the files does. Only the start that the system's hold of that crash delivered may ask, and only for the conversation that the hold
 * names. The step goes over starts in which no turn began, one or more in a row, and never over a run that had one.
 */
export async function writerBeforeFallenOpening<R extends Run>(db: Db, session: Session, fallen: R,
  runBefore: (skipped: string[]) => Promise<R | null>): Promise<R | null> {
  const { companyId, agentId, issueId, currentRunId } = session;
  const kept = await readKeptPiCrash(db, { companyId, agentId, issueId, runId: currentRunId });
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

/** Whether this start goes on after such a crash, and the crashed start, the last one in the sandbox (`lastRunId`), ran on another server. */
export async function crashedOpeningOnAnotherServer(db: Db, start: { companyId: string; agentId?: string | null; issueId: string | null; heartbeatRunId: string | null },
  lastRunId: string | null): Promise<boolean> {
  const { companyId, agentId, issueId, heartbeatRunId: runId } = start;
  if (!agentId || !issueId || !runId || !lastRunId) return false;
  const kept = await readKeptPiCrash(db, { companyId, agentId, issueId, runId });
  if (kept?.sourceRunId !== lastRunId || !await noTurnBegan(db, companyId, lastRunId)) return false;
  const [fallen] = await db.select({ bootId: nativeRunFinalizations.controllerBootId }).from(nativeRunFinalizations).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId), eq(heartbeatRuns.id, nativeRunFinalizations.runId)))
    .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, lastRunId),
      sql`${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery' is null`)).limit(1);
  return !!fallen?.bootId && fallen.bootId !== currentControllerBootId();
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
async function currentSave(db: Db, start: Start) {
  const [save] = await db.select({ runId: nativeHarnessBackups.runId, createdAt: heartbeatRuns.createdAt })
    .from(nativeHarnessBackups).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, nativeHarnessBackups.companyId), eq(heartbeatRuns.id, nativeHarnessBackups.runId)))
    .where(and(eq(nativeHarnessBackups.companyId, start.companyId), eq(nativeHarnessBackups.scopeDigest, start.scopeDigest), eq(nativeHarnessBackups.status, "current"),
      eq(heartbeatRuns.nativeSessionId, start.nativeSessionId))).limit(1);
  return save;
}

/** Whether that run made the session's current save. If it could not save, the copy of a start that never opened the conversation can be
 * the newest one there is, and is taken as before. */
export async function savedByRunBeforeOpening(db: Db, start: Start): Promise<boolean> {
  const writer = await runBeforeOpening(db, start);
  return !!writer && (await currentSave(db, start))?.runId === writer.id;
}

/** Whether a start that fell before its turn made the current save of its own Runner's state (`savedRunId`), and nobody worked in the
 * conversation since. An earlier version of the server let such a save take the place of the good one. */
export async function savedByFallenOpening(db: Db, start: Start, savedRunId: string): Promise<boolean> {
  const save = await currentSave(db, start);
  if (save?.runId !== savedRunId || !await noTurnBegan(db, start.companyId, save.runId)) return false;
  const writer = await runBeforeOpening(db, start);
  return !!writer && writer.createdAt < save.createdAt;
}
