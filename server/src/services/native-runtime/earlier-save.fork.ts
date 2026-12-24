// Fork: the last save of a conversation is really gone or damaged, and the storage is sound (unread-saved-conversation.fork.ts). An
// earlier save of the same conversation still lies in the store: a new one only marks it as superseded. The task then goes on from the
// last of them that opens, instead of beginning a new conversation. What was said since stands before the agent as history, and the
// agent and the person read from which hour the save is. Nothing is deleted: the damaged save stays, and the next one goes on from here.
//
// The start that finds this out only decides it and ends. The next start, which follows at once, binds it to its own run, on the road
// that already leads back to a last saved turn (last-saved-turn.fork.ts), with every check that opens a save.
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import { join } from "node:path";
import { and, desc, eq, inArray, lt, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import type { StorageService } from "../../storage/types.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { LAST_SAVED_TURN_KEY, readLastSavedTurnPin } from "./last-saved-turn-pin.fork.js";

/** What a start decided: the save to go on from, and the newest turn that the conversation does without. */
export type EarlierSave = { backupId: string; savedRunId: string; savedAt: string; lostBackupId: string; lostRunId: string };
/** How many saves are opened to find one, and how often a start may go on from the same one. */
const MOST_OPENED = 5, MOST_TRIES = 2;
const ENDED = ["succeeded", "failed", "cancelled", "interrupted", "timed_out"];

const record = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
type Session = { companyId: string; agentId: string; issueId: string; sessionId: string; currentRunId: string };

/** The runs of this conversation before the given one, the newest first. */
async function runsBefore(db: Db, { companyId, agentId, issueId, sessionId, currentRunId }: Session) {
  return db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, mode: heartbeatRuns.runtimeMode, driver: heartbeatRuns.driverKind,
    conversation: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}'`,
    // The account that this conversation belongs to. A save that was kept for another one is not this conversation.
    account: sql<string | null>`coalesce(${heartbeatRuns.contextSnapshot}#>>'{aiConnection,sessionIdentity}', ${heartbeatRuns.contextSnapshot}#>>'{aiConnection,identity}')`,
    wentBackTo: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{${sql.raw(LAST_SAVED_TURN_KEY)},backupId}'`,
    phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId, leaseOwner: nativeRunFinalizations.leaseOwner,
    recoveryState: nativeRunFinalizations.recoveryState, detail: nativeRunFinalizations.failureDetail, journal: nativeRunnerCheckpoints.part })
    .from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .leftJoin(nativeRunnerCheckpoints, and(eq(nativeRunnerCheckpoints.companyId, heartbeatRuns.companyId), eq(nativeRunnerCheckpoints.runId, heartbeatRuns.id), eq(nativeRunnerCheckpoints.part, "header")))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId),
      ne(heartbeatRuns.id, currentRunId), sql`${heartbeatRuns.createdAt} <= (select created_at from heartbeat_runs where id = ${currentRunId}::uuid)`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
}
type Runs = Awaited<ReturnType<typeof runsBefore>>;

/** Whether the save is of a finished turn of the very conversation that is lost, and everything after it is over. */
function goesOnFrom(runs: Runs, savedRunId: string): boolean {
  const newest = runs.find(run => run.resultId), at = runs.findIndex(run => run.id === savedRunId), saved = runs[at];
  if (!newest || !saved || saved.mode !== "native" || saved.driver !== "pi_rpc" || saved.phase !== "committed" || !saved.resultId || !saved.journal) return false;
  if (typeof saved.conversation !== "string" || saved.conversation !== newest.conversation || saved.account !== newest.account) return false;
  return runs.slice(0, at).every(run => run.mode === "native" && ENDED.includes(run.status) && run.leaseOwner === null
    && (run.recoveryState === null || run.recoveryState === "blocked" && run.phase === "terminal_failure"));
}

/** The last earlier save of the conversation that opens now. Null: there is none, and a new conversation begins as before. Throws when one could
 * not be read just now: that says nothing against it, so the start waits and asks again. */
export async function findEarlierSave(db: Db, storage: StorageService, start: { companyId: string; runId: string; issueId: string }, isGone: (error: unknown) => boolean): Promise<EarlierSave | null> {
  const { companyId, runId, issueId } = start;
  const [own] = await db.select({ agentId: heartbeatRuns.agentId, sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!own?.sessionId) return null;
  const session = { companyId, agentId: own.agentId, issueId, sessionId: own.sessionId, currentRunId: runId }, runs = await runsBefore(db, session);
  const newest = runs.find(run => run.resultId), ids = runs.map(run => run.id);
  if (!newest) return null;
  const [lost] = await db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId),
    inArray(nativeHarnessBackups.runId, ids), eq(nativeHarnessBackups.status, "current")));
  if (!lost) return null;
  const { historyStoreStaysAhead } = await import("./history-step-back.fork.js");
  if (await historyStoreStaysAhead(db, and(eq(environmentLeases.companyId, companyId), inArray(environmentLeases.heartbeatRunId, [runId, newest.id])))) {
    logger.info({ runId, issueId, lostRunId: newest.id }, "a conversation can't go on from an earlier save: its history store is ahead of it");
    return null;
  }
  const saves = await db.select({ id: nativeHarnessBackups.id, runId: nativeHarnessBackups.runId, createdAt: nativeHarnessBackups.createdAt }).from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.scopeDigest, lost.scopeDigest), eq(nativeHarnessBackups.issueId, issueId),
      inArray(nativeHarnessBackups.runId, ids), eq(nativeHarnessBackups.status, "superseded"), lt(nativeHarnessBackups.createdAt, lost.createdAt),
      // Made after its turn had ended. A save from the middle of a turn is behind the run's own journal.
      sql`not exists (select 1 from ${heartbeatRunEvents} later where later.company_id = ${companyId} and later.run_id = ${nativeHarnessBackups.runId}
        and later.event_type in ('turn.started', 'turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled') and later.created_at > ${nativeHarnessBackups.createdAt})`))
    .orderBy(desc(nativeHarnessBackups.createdAt), desc(nativeHarnessBackups.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const { restoreDurableNativeHarnessBackup } = await import("./native-harness-backup-storage.js");
  let opened = 0;
  for (const save of saves) {
    if (!goesOnFrom(runs, save.runId) || runs.filter(run => run.wentBackTo === save.id && !storeWasAway(run.detail)).length >= MOST_TRIES) continue;
    if (++opened > MOST_OPENED) return null;
    const root = await mkdtemp(join(os.tmpdir(), "pc-earlier-save-"));
    try {
      if (await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest: lost.scopeDigest, backupId: save.id, backupRoot: root, downloadIdleTimeoutMs: 60_000 })) {
        return { backupId: save.id, savedRunId: save.runId, savedAt: save.createdAt.toISOString(), lostBackupId: lost.id, lostRunId: newest.id };
      }
    } catch (error) {
      if (!isGone(error)) throw error;
      logger.warn({ err: error, runId, issueId, backupId: save.id }, "an earlier save of a lost conversation does not open either");
    } finally { await rm(root, { recursive: true, force: true }); }
  }
  return null;
}

const storeWasAway = (detail: unknown) => ["away", "refused"].includes(String(record(detail).savedConversationUnread));

/** Called by a start before it chooses the run it follows. It takes up what the starts right before it decided, if that is still so. */
export async function goOnFromEarlierSave(db: Db, input: Omit<Session, "currentRunId"> & { runId: string }): Promise<boolean> {
  const { companyId, agentId, issueId, sessionId, runId } = input;
  const pin = await readLastSavedTurnPin(db, runId);
  if (pin) return pin.sandbox === "save_lost"; // Another server had begun this very start.
  const runs = await runsBefore(db, { companyId, agentId, issueId, sessionId, currentRunId: runId });
  // Only starts that failed before a turn stand between the decision and this one.
  const newest = runs.findIndex(run => run.resultId), decided = runs.slice(0, Math.max(newest, 0)).find(run => record(run.detail).earlierSave);
  const save = record(record(decided?.detail).earlierSave) as Partial<EarlierSave>;
  if (typeof save.backupId !== "string" || typeof save.savedRunId !== "string" || typeof save.savedAt !== "string" || save.lostRunId !== runs[newest]?.id) return false;
  if (!goesOnFrom(runs, save.savedRunId) || runs.filter(run => run.wentBackTo === save.backupId && !storeWasAway(run.detail)).length >= MOST_TRIES) return false;
  // A save that came in meanwhile, late, from the server of the lost turn, is newer than both.
  const rows = await db.select({ id: nativeHarnessBackups.id, status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.companyId, companyId), inArray(nativeHarnessBackups.id, [save.backupId, String(save.lostBackupId)])));
  if (rows.find(row => row.id === save.lostBackupId)?.status !== "current" || rows.find(row => row.id === save.backupId)?.status !== "superseded") return false;
  const missing = runs.slice(0, runs.findIndex(run => run.id === save.savedRunId));
  const { bindLastSavedTurn } = await import("./last-saved-turn.fork.js");
  return bindLastSavedTurn(db, { companyId, agentId, issueId, runId, lostRunId: save.lostRunId! }, { savedRunId: save.savedRunId, missingRunIds: missing.map(run => run.id),
    answers: missing.filter(run => run.resultId).length, sandbox: "save_lost", savedAt: save.savedAt, backupId: save.backupId }, "store");
}

/** Which save this run opens, when it isn't the current one. After its own turn the run has a save of its own, and that is the current one. */
export async function earlierSaveOfRun(db: Db, run: { companyId: string; runId: string }): Promise<string | undefined> {
  const pin = await readLastSavedTurnPin(db, run.runId);
  if (pin?.sandbox !== "save_lost") return undefined;
  const [own] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, run.companyId),
    eq(nativeHarnessBackups.runId, run.runId), eq(nativeHarnessBackups.status, "current")));
  return own ? undefined : pin.backupId;
}

/**
 * A new sandbox takes a save only with the proof that nothing newer is anywhere else: the sandbox it came from is gone or given up, and
 * nothing was done after the save (native-retired-backup-source.ts). Here that has to be true of the lost save, the newest one. The
 * earlier one is behind it on purpose. Undefined: this run opens the current save. Null: the sandbox of the lost save is not known.
 */
export async function lostSaveBehindRun(db: Db, run: { companyId: string; runId: string }): Promise<{ sourceProviderLeaseId: string; manifestSha256: string } | null | undefined> {
  const backupId = await earlierSaveOfRun(db, run);
  if (!backupId) return undefined;
  const taken = db.select({ scope: nativeHarnessBackups.scopeDigest }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, run.companyId), eq(nativeHarnessBackups.id, backupId)));
  const boxes = await db.selectDistinct({ manifestSha256: nativeHarnessBackups.manifestSha256, sourceProviderLeaseId: environmentLeases.providerLeaseId }).from(nativeHarnessBackups)
    .innerJoin(environmentLeases, and(eq(environmentLeases.companyId, nativeHarnessBackups.companyId), eq(environmentLeases.issueId, nativeHarnessBackups.issueId),
      sql`${environmentLeases.metadata}#>>'{nativeHarnessBackup,manifestSha256}' = ${nativeHarnessBackups.manifestSha256}`))
    .where(and(eq(nativeHarnessBackups.companyId, run.companyId), eq(nativeHarnessBackups.status, "current"), inArray(nativeHarnessBackups.scopeDigest, taken)));
  const [box] = boxes;
  return boxes.length === 1 && box?.sourceProviderLeaseId ? { sourceProviderLeaseId: box.sourceProviderLeaseId, manifestSha256: box.manifestSha256 } : null;
}
