// Fork: the last save of a conversation is really gone or damaged, and the storage is sound (unread-saved-conversation.fork.ts). An
// earlier save of the same conversation still lies in the store: a new one only marks it as superseded. The task then goes on from the
// last of them that opens, instead of beginning a new conversation. What was said since stands before the agent as history, and the
// agent and the person read from which hour the save is. Nothing is deleted: the damaged save stays, and the next one goes on from here.
//
// THE SANDBOX OF THE LOST SAVE COMES FIRST, for it holds the last turn too. A start that got it goes on in it, without the save. The earlier
// save is taken only when what that sandbox holds doesn't open, or when it is gone or given up. While it stands and another start may get it, the
// task waits. After the last of these tries the card says what comes next, and the start after a person's Retry or message goes on without it.
//
// The start that finds this out only decides it and ends. The next start, which follows at once, binds it to its own run, on the road
// that already leads back to a last saved turn (last-saved-turn.fork.ts), with every check that opens a save.
import { mkdtemp } from "node:fs/promises";
import os from "node:os";
import { join } from "node:path";
import { and, desc, eq, inArray, lt, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import type { StorageService } from "../../storage/types.js";
import { SUPERSEDED_REUSABLE_SANDBOX_KEY } from "../environment-lease-handoff.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, reusableSandboxKeptAfterReplacement, reusableSandboxRetired } from "../reusable-sandbox-kept-marker.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { LAST_SAVED_TURN_KEY, readLastSavedTurnPin } from "./last-saved-turn-pin.fork.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";

/** What a start decided: the save to go on from, and the newest turn that the conversation does without. */
export type EarlierSave = { backupId: string; savedRunId: string; savedAt: string; lostBackupId: string; lostRunId: string; /** Of the turns that it doesn't have. */ missingFrom?: string; missingTo?: string };
/** How many saves are opened to find one, and how often a start may go on from the same one. */
const MOST_OPENED = 5, MOST_TRIES = 2;
/** The turns of the conversation lie behind every start that waited since, and those can be more than the runs that a start looks at otherwise. */
const MOST_RUNS = 200;
const ENDED = ["succeeded", "failed", "cancelled", "interrupted", "timed_out"];

const record = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
type Session = { companyId: string; agentId: string; issueId: string; sessionId: string; currentRunId: string };

/** The runs of this conversation before the given one, the newest first. */
async function runsBefore(db: Db, { companyId, agentId, issueId, sessionId, currentRunId }: Session) {
  return db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt, finishedAt: heartbeatRuns.finishedAt, mode: heartbeatRuns.runtimeMode, driver: heartbeatRuns.driverKind,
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
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(MOST_RUNS);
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
        return { backupId: save.id, savedRunId: save.runId, savedAt: save.createdAt.toISOString(), lostBackupId: lost.id, lostRunId: newest.id,
          ...missingHours(runs.slice(0, runs.findIndex(run => run.id === save.runId)).filter(run => run.resultId)) };
      }
    } catch (error) {
      if (!isGone(error)) throw error;
      logger.warn({ ...boundedErrorFields(error), runId, issueId, backupId: save.id }, "an earlier save of a lost conversation does not open either");
    } finally { await clearSaveCheck(root, runId); }
  }
  return null;
}

/** The archive can contain read-only folders. A cleanup failure must not replace the result of the read. */
export async function clearSaveCheck(root: string, runId: string): Promise<void> {
  try { await removeNativeHarnessBackup(root); }
  catch (error) { logger.warn({ ...boundedErrorFields(error), runId }, "Could not remove the temporary copy of a saved conversation"); }
}

/** When the first of the missing turns began and the last of them ended. */
function missingHours(turns: Runs): { missingFrom?: string; missingTo?: string } {
  const from = turns.at(-1)?.startedAt, to = turns[0]?.finishedAt;
  return from && to ? { missingFrom: from.toISOString(), missingTo: to.toISOString() } : {};
}

const storeWasAway = (detail: unknown) => ["away", "refused"].includes(String(record(detail).savedConversationUnread));

/** What the starts since the newest answer decided, the last one first. */
function decidedSave(runs: Runs): Partial<EarlierSave> {
  // Only starts that failed before a turn stand between the decision and this one.
  const newest = runs.findIndex(run => run.resultId), decision = (run: Runs[number] | undefined) => record(run?.detail).earlierSave ?? record(run?.detail).wayOn;
  // Or the last try asked a person, and named this save on the card. This start is his answer.
  return record(decision(runs.slice(0, Math.max(newest, 0)).find(decision))) as Partial<EarlierSave>;
}

/** Whether this start is to go on from an earlier save (goOnFromEarlierSave). */
export async function earlierSaveIsDecided(db: Db, session: Session): Promise<boolean> {
  return typeof decidedSave(await runsBefore(db, session)).backupId === "string";
}

/** Called by a start before it chooses the run it follows. It takes up what the starts right before it decided, if that is still so. */
export async function goOnFromEarlierSave(db: Db, input: Omit<Session, "currentRunId"> & { runId: string }): Promise<boolean> {
  const { companyId, agentId, issueId, sessionId, runId } = input;
  const pin = await readLastSavedTurnPin(db, runId);
  if (pin) { // Another server had begun this very start.
    if (pin.sandbox === "save_lost") await keepSandboxOfMissingTurn(db, { companyId, runId, sessionId });
    return pin.sandbox === "save_lost";
  }
  const runs = await runsBefore(db, { companyId, agentId, issueId, sessionId, currentRunId: runId });
  const newest = runs.findIndex(run => run.resultId), save = decidedSave(runs);
  if (typeof save.backupId !== "string" || typeof save.savedRunId !== "string" || typeof save.savedAt !== "string" || save.lostRunId !== runs[newest]?.id) return false;
  if (!goesOnFrom(runs, save.savedRunId) || runs.filter(run => run.wentBackTo === save.backupId && !storeWasAway(run.detail)).length >= MOST_TRIES) return false;
  // A save that came in meanwhile, late, from the server of the lost turn, is newer than both.
  const rows = await db.select({ id: nativeHarnessBackups.id, status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.companyId, companyId), inArray(nativeHarnessBackups.id, [save.backupId, String(save.lostBackupId)])));
  if (rows.find(row => row.id === save.lostBackupId)?.status !== "current" || rows.find(row => row.id === save.backupId)?.status !== "superseded") return false;
  const missing = runs.slice(0, runs.findIndex(run => run.id === save.savedRunId));
  const { bindLastSavedTurn } = await import("./last-saved-turn.fork.js");
  const bound = await bindLastSavedTurn(db, { companyId, agentId, issueId, runId, lostRunId: save.lostRunId! }, { savedRunId: save.savedRunId, missingRunIds: missing.map(run => run.id),
    answers: missing.filter(run => run.resultId).length, ...missingHours(missing.filter(run => run.resultId)), sandbox: "save_lost", savedAt: save.savedAt, backupId: save.backupId }, "store");
  if (bound) await keepSandboxOfMissingTurn(db, { companyId, runId, sessionId });
  return bound;
}

/**
 * The sandbox of the lost save holds the only copy of the turn that the conversation now does without: one that waits to be removed, one that
 * no start could use, one whose state doesn't open. Once a new save is the current one, nothing else says so. So it gets the mark of a replaced
 * sandbox with an only copy (replaced-sandbox-cleanup.ts): no start gets it, the cleanup stops it and never destroys it, and its lease keeps
 * its record. `replacementLeaseId` is no lease here: the earlier save takes its place, and nobody tries the sandbox once more.
 * The same when no earlier save opens and a new conversation begins (unreadSaveError): the sandbox then holds all that is left of the old one.
 */
export async function keepSandboxOfMissingTurn(db: Db, run: { companyId: string; runId: string; sessionId?: string }, /** What this one holds doesn't open. */ failed?: string) {
  const kept = (await sandboxesOfLastSave(db, run)).filter(({ lease }) => lease.providerLeaseId !== failed).map(({ lease }) => lease.id);
  if (!kept.length) return;
  const mark = JSON.stringify({ runId: run.runId, recordedAt: new Date().toISOString(), disposition: "retire", onlyCopy: true, replacementLeaseId: "earlier-save" });
  await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || jsonb_build_object(${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}::text,
    coalesce(${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, '{}'::jsonb) || ${mark}::jsonb)` })
    .where(and(eq(environmentLeases.companyId, run.companyId), inArray(environmentLeases.id, kept), inArray(environmentLeases.status, ["active", "retained", "released", "pending_cleanup"])));
}

/** Which save this run opens, when it isn't the current one. After its own turn the run has a save of its own, and that is the current one. */
export async function earlierSaveOfRun(db: Db, run: { companyId: string; runId: string }): Promise<string | undefined> {
  const pin = await readLastSavedTurnPin(db, run.runId);
  if (pin?.sandbox !== "save_lost") return undefined;
  const [own] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, run.companyId),
    eq(nativeHarnessBackups.runId, run.runId), eq(nativeHarnessBackups.status, "current")));
  return own ? undefined : pin.backupId;
}

/** The sandboxes that the last save of a conversation came from, by the stamp on their leases. The lease of a sandbox that replaced one carries the
 * stamp of the replaced one on, and the stamp still names that one: such a sandbox never held this conversation. */
async function sandboxesOfLastSave(db: Db, run: { companyId: string; runId: string; /** Before the run itself names its conversation. */ sessionId?: string }) {
  const [own] = run.sessionId ? [{ sessionId: run.sessionId }] : await db.select({ sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)));
  if (!own?.sessionId) return [];
  const stamped = await db.select({ manifestSha256: nativeHarnessBackups.manifestSha256, lease: environmentLeases }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, nativeHarnessBackups.companyId), eq(heartbeatRuns.id, nativeHarnessBackups.runId), eq(heartbeatRuns.nativeSessionId, own.sessionId)))
    .innerJoin(environmentLeases, and(eq(environmentLeases.companyId, nativeHarnessBackups.companyId), eq(environmentLeases.issueId, nativeHarnessBackups.issueId),
      sql`${environmentLeases.metadata}#>>'{nativeHarnessBackup,manifestSha256}' = ${nativeHarnessBackups.manifestSha256}`))
    .where(and(eq(nativeHarnessBackups.companyId, run.companyId), eq(nativeHarnessBackups.status, "current")));
  return stamped.filter(({ lease }) => lease.providerLeaseId && readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId));
}

/** Whether the sandbox that this start got is the one the lost save came from. */
export async function startsInSandboxOfLastSave(db: Db, run: { companyId: string; runId: string }, providerLeaseId: string): Promise<boolean> {
  return (await sandboxesOfLastSave(db, run)).some(({ lease }) => lease.providerLeaseId === providerLeaseId);
}

/** Whether a later start may still get that sandbox. `failed`: this start got it, and what it holds doesn't open. */
export async function sandboxOfLastSaveStands(db: Db, run: { companyId: string; runId: string }, failed?: string): Promise<boolean> {
  return (await sandboxesOfLastSave(db, run)).some(({ lease }) => lease.providerLeaseId !== failed && lease.leasePolicy === "reuse_by_environment"
    // A cleanup that is at work on it has not decided yet.
    && (["active", "retained", "released"].includes(lease.status) || lease.status === "pending_cleanup" && lease.metadata?.pendingCleanupInFlight === true) && !reusableSandboxKeptAfterReplacement(lease)
    && !["reusableLeaseSuccessor", SUPERSEDED_REUSABLE_SANDBOX_KEY].some(mark => Object.hasOwn(lease.metadata ?? {}, mark)));
}

/**
 * A new sandbox takes a save only with the proof that nothing newer is anywhere else: the sandbox it came from is gone or given up, and
 * nothing was done after the save (native-retired-backup-source.ts). Here that has to be true of the lost save, the newest one. The
 * earlier one is behind it on purpose. Undefined: this run opens the current save. Null: the sandbox of the lost save is not known.
 * `kept`: that sandbox bears the mark of one that is kept (keepSandboxOfMissingTurn, or an earlier start did it). No start gets it any more, whatever it holds, so nothing else is to be shown.
 */
export async function lostSaveBehindRun(db: Db, run: { companyId: string; runId: string }): Promise<{ sourceProviderLeaseId: string; manifestSha256: string; kept: boolean } | null | undefined> {
  if (!await earlierSaveOfRun(db, run)) return undefined;
  // The lease that a later one took over from says nothing any more.
  const all = await sandboxesOfLastSave(db, run), last = all.filter(({ lease }) => !Object.hasOwn(lease.metadata ?? {}, "reusableLeaseSuccessor")), boxes = last.length ? last : all, ids = new Set(boxes.map(({ lease }) => lease.providerLeaseId)), [box] = boxes;
  return ids.size === 1 && box?.lease.providerLeaseId ? { sourceProviderLeaseId: box.lease.providerLeaseId, manifestSha256: box.manifestSha256,
    kept: boxes.every(({ lease }) => reusableSandboxKeptAfterReplacement(lease) && (!reusableSandboxRetired(lease)
      || (lease.metadata![REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as { onlyCopy?: unknown }).onlyCopy === true)) } : null;
}
