// Fork: a start that can't READ the saved conversation says nothing against that conversation. It waits for the file storage and tries
// again (the storage wait), and the next start opens the same conversation. Only a save that is gone or damaged at a second look, while
// the storage is shown to be sound, lets the task go on in a new conversation, which says so.
import { mkdtemp } from "node:fs/promises";
import os from "node:os";
import { join } from "node:path";
import { and, desc, DrizzleQueryError, eq, gte, inArray, isNull, lt, ne, or, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { clearSaveCheck, findEarlierSave, keepSandboxOfMissingTurn, sandboxOfLastSaveStands, type EarlierSave } from "./earlier-save.fork.js";
import { HttpError } from "../../errors.js";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { isStorageUnavailableError, recordedStorageFailureDiagnostics, STORAGE_UNAVAILABLE_CODE, STORAGE_UNAVAILABLE_RETRY, STORAGE_UNAVAILABLE_WAIT_RETRY_REASON } from "../../storage/storage-unavailable.js";
import type { StorageService } from "../../storage/types.js";

const WORDS = {
  away: "The agent's saved conversation can't be reached at the moment. Paperclip tries again by itself.",
  refused: "The file storage refuses to give out the agent's saved conversation at the moment. Paperclip tries again by itself.",
  gone: "The agent's saved conversation is missing or damaged in the file storage. Paperclip looks again by itself, 60 seconds later.",
  sandbox: "The last saved copy of the agent's conversation is missing or damaged. Its sandbox still holds the conversation, but this start could not use it. "
    + "Paperclip tries again by itself.",
  doubted: "The file storage says that the agent's saved conversation is missing or damaged. Other conversations are affected too, or none could be "
    + "opened to compare, so the storage itself probably has a fault. No new conversation was started. Paperclip tries again by itself.",
};
export const MOST_TRIES = 36;
/** What the task says once the last try has failed. A Retry or a message is one of these tries, so it needn't have taken the whole day. */
const SAVED_CONVERSATION_UNREAD_ACTION = "The agent's saved conversation could not be read in " + MOST_TRIES + " tries, so Paperclip stopped trying "
  + "instead of starting a new one. Check the file storage, then press Retry or send a message: the agent goes on in the same conversation.";
/** And when no next try was allowed, for example because the person's message was changed meanwhile. Then it says nothing of how often it was tried. */
const SAVED_CONVERSATION_NOT_TRIED_AGAIN_ACTION = "The agent's saved conversation could not be read, and this start is not tried again by itself. No new conversation was started. "
  + "Press Retry or send a message, and Paperclip tries again.";
/** The same when the sandbox of a lost copy stands and no start got it. */
const SAVED_CONVERSATION_IN_SANDBOX_ACTION = "The last saved copy of the agent's conversation is missing or damaged. Its sandbox still holds the conversation, but no start "
  + "could use it in " + MOST_TRIES + " tries, so Paperclip stopped trying. Press Retry or send a message: ";
/** For the task's card, or null when its last start failed for another reason. */
export function unreadSaveAction(detail: Record<string, unknown> | null | undefined): string | null {
  if (!detail?.savedConversationUnread) return null;
  if (detail.notTriedAgain === true) return SAVED_CONVERSATION_NOT_TRIED_AGAIN_ACTION;
  if (detail.inSandbox !== true) return SAVED_CONVERSATION_UNREAD_ACTION;
  const { savedAt, missingFrom, missingTo } = (detail.wayOn ?? {}) as Partial<EarlierSave>;
  return SAVED_CONVERSATION_IN_SANDBOX_ACTION + (savedAt ? `the agent goes on from the saved copy of ${savedAt}, and what came after it${missingFrom && missingTo ? ` (from ${missingFrom} to ${missingTo})` : ""} is missing. `
    : "the agent goes on from an earlier saved copy, or in a new conversation when none opens. ") + "The sandbox is kept.";
}
/** Beside the "New session" line of the page, inside a sentence, and for the agent. */
export const SAVED_CONVERSATION_LOST_REASON = "the saved copy of the earlier conversation is missing or damaged in the file storage";
export const SAVED_CONVERSATION_LOST_HANDOFF = "Why this conversation is new: the saved copy of the one before is missing or damaged. The person has been told so. "
  + "The task and its files are the same; the history below is what is left of that conversation.";

const earlierWords = ({ savedAt }: EarlierSave) => `The last saved copy of the agent's conversation is missing or damaged. Paperclip goes on by itself from the copy of ${savedAt}.`;

/** When a save that is gone is believed: at a look this long after the first, with fewer than `atOnce` conversations gone in `within`. */
export const LOST_SAVE = { secondLookMs: 60_000, atOnce: 3, withinMs: 10 * 60_000 };

/** The failed read of a saved conversation, in the words the task shows. */
export class SavedConversationUnreadError extends Error {
  override name = "SavedConversationUnreadError";
  /** The next start goes on from an earlier save. There is nothing to wait for. */
  atOnce = false;
}
/** Behind the sentence when a restart had cut the start: the code by which this failure was known before. The page leaves it out. */
export const UNREAD_AFTER_RESTART = " (runner_harness_state_mismatch: resumed_unavailable)";
export const isUnreadSave = (error: unknown): error is SavedConversationUnreadError => error instanceof SavedConversationUnreadError;

const LOCAL_FILE_FAILED = /^(?:ENOSPC|EDQUOT|EROFS|EACCES|EPERM|EIO|EMFILE|ENFILE|ENOMEM)$/, DATABASE_FAILED = /^CONNECT(?:ION)?_/;
/** This server's own disk is full or fails, or it has no memory or no file handles left. Or its database failed. */
function ownTrouble(error: unknown): boolean {
  for (let cause = error, depth = 0; cause instanceof Error && depth < 6; cause = cause.cause, depth++) {
    const code = String((cause as { code?: unknown }).code);
    if (cause instanceof DrizzleQueryError || cause.name === "PostgresError" || LOCAL_FILE_FAILED.test(code) || DATABASE_FAILED.test(code)) return true;
  }
  return false;
}

/** `away`: the storage gave no answer, or too slowly, or this server couldn't take it in. `refused`: it answered, and refuses for now. Neither says anything against the save.
 * `gone`: everything else. There is no such file, or not the one that was saved, or nobody can open it, whatever the reason: every start
 * after this one would end the same way. So a reason that nobody has thought of yet ends in a new conversation, and not in a task that never answers. */
export function unreadSave(error: unknown): "away" | "refused" | "gone" {
  if (isStorageUnavailableError(error) || ownTrouble(error) || error instanceof Error && /^native_harness_storage_(?:download_stalled|restore_deadline_exceeded)$/.test(error.message)) return "away";
  return !(error instanceof HttpError) && recordedStorageFailureDiagnostics(error) ? "refused" : "gone";
}

/** Somebody else looked at the save, and couldn't read it. That says nothing yet: the start that needs it reads it itself, waits, and judges (unreadSaveError). */
export const saveIsReadByStart = (error: unknown): boolean => !(error instanceof DrizzleQueryError);
/** No such file or version, or other bytes than were saved. */
export const saveIsGone = (error: unknown) => unreadSave(error) === "gone";

/** For a look back over the runs of a conversation: leaves such starts out. None of them used it (unreadSaveError), and a day of them is longer than
 * such a look. `run` is the table or alias that the look reads. */
export const notUnreadStart = (run: SQL = sql`${heartbeatRuns}`) => sql`not exists (select 1 from ${nativeRunFinalizations} unread_start
  where unread_start.company_id = ${run}.company_id and unread_start.run_id = ${run}.id and unread_start.phase = 'terminal_failure'
    and unread_start.failure_detail->>'savedConversationUnread' in ('away', 'refused', 'gone'))`;

const mark = sql<string | null>`${nativeRunFinalizations.failureDetail}->>'savedConversationUnread'`;
const runOf = and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id));

/** Whether an earlier start of this conversation, with nothing but such starts since, already found its save gone long enough ago. */
async function secondLook(db: Db, run: { companyId: string; runId: string }): Promise<boolean> {
  const [own] = await db.select({ session: heartbeatRuns.nativeSessionId, at: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)));
  if (!own?.session) return false;
  // By the end of the run: a person's message or Retry writes into the row of the start before it, and must not begin the minute anew.
  const before = await db.select({ mark, at: nativeRunFinalizations.updatedAt, ended: heartbeatRuns.finishedAt }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, runOf)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.nativeSessionId, own.session), lt(heartbeatRuns.createdAt, own.at)))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(20);
  // A start after one that was given up for good has nothing to wait for.
  if (before[0]?.mark === "lost") return true;
  const since = before.findIndex(row => row.mark !== "gone"), first = before[(since < 0 ? before.length : since) - 1];
  return !!first?.at && Date.now() - (first.ended ?? first.at).getTime() >= LOST_SAVE.secondLookMs;
}

/** Whether the last of these tries is over and a person has been asked. What stood in the way then may not send the task into another day. */
async function askedPersonAboutSandbox(db: Db, run: { companyId: string; runId: string }): Promise<boolean> {
  const [asked] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, runOf).where(and(eq(heartbeatRuns.companyId, run.companyId),
    sql`(${heartbeatRuns.nativeSessionId}, ${heartbeatRuns.companyId}) = (select native_session_id, company_id from heartbeat_runs where id = ${run.runId}::uuid)`, ne(heartbeatRuns.id, run.runId),
    sql`${nativeRunFinalizations.failureDetail}->>'sandboxGivenUp' = 'true'`,
    // Since the last turn.
    sql`not exists (select 1 from heartbeat_runs later join native_run_finalizations ended on ended.company_id = later.company_id and ended.run_id = later.id
      where later.company_id = ${heartbeatRuns.companyId} and later.native_session_id = ${heartbeatRuns.nativeSessionId} and later.created_at > ${heartbeatRuns.createdAt} and ended.result_id is not null)`)).limit(1);
  return Boolean(asked);
}

/** Whether nothing is scheduled after this start: it is the last of these tries. */
async function lastTry(db: Db, run: { companyId: string; runId: string }): Promise<boolean> {
  const { executionRetryAttemptCount } = await import("../execution-recovery-attempt.js"); // It takes part in the server's import order.
  const [own] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)));
  return !!own && executionRetryAttemptCount(own, STORAGE_UNAVAILABLE_WAIT_RETRY_REASON) >= MOST_TRIES;
}

/** A comparison must be at least as old as the lost save: in a wrong bucket that can be written, every save made since then opens.
 * A company with one conversation has nothing to compare with, and a Retry changes nothing about that. There the last try believes that the save is
 * gone, and the person is answered in a new conversation. */
async function storageIsSound(db: Db, storage: StorageService, run: { companyId: string; runId: string; issueId: string }): Promise<boolean> {
  const [gone] = await db.select({ others: sql<number>`count(distinct ${heartbeatRuns.nativeSessionId})::int` }).from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, runOf).where(and(inArray(mark, ["gone", "lost", "earlier"]), ne(heartbeatRuns.nativeIssueId, run.issueId),
      gte(nativeRunFinalizations.updatedAt, new Date(Date.now() - LOST_SAVE.withinMs))));
  if (gone!.others + 1 >= LOST_SAVE.atOnce) return false;
  const others = await db.select({ scopeDigest: nativeHarnessBackups.scopeDigest }).from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.companyId, run.companyId), eq(nativeHarnessBackups.status, "current"), ne(nativeHarnessBackups.issueId, run.issueId),
      sql`${nativeHarnessBackups.createdAt} <= (select max(lost.created_at) from native_harness_backups lost
        where lost.company_id = ${run.companyId} and lost.issue_id = ${run.issueId} and lost.status = 'current')`))
    .orderBy(sql`(${nativeHarnessBackups.reference}->>'byteSize')::bigint`).limit(3);
  if (!others.length) return lastTry(db, run);
  const { restoreDurableNativeHarnessBackup } = await import("./native-harness-backup-storage.js");
  for (const other of others) {
    const root = await mkdtemp(join(os.tmpdir(), "pc-other-save-"));
    try {
      if (await restoreDurableNativeHarnessBackup({ db, storage, companyId: run.companyId, scopeDigest: other.scopeDigest, backupRoot: root, downloadIdleTimeoutMs: 10_000, restoreMaxMs: 60_000 })) return true;
    } catch { /* It doesn't open either. */ } finally { await clearSaveCheck(root, run.runId); }
  }
  return false;
}

const lostSaves = new WeakSet<object>();
/** Whether this very error is the one that ended its conversation. */
export const isLostSave = (error: unknown): boolean => typeof error === "object" && error !== null && lostSaves.has(error);

/** Who holds the start: its own lease, or the claim of a server that took it over from one that died. `claimed`: this very start has claimed the run already,
 * and then asks what the owner before it left. Its first claim is no turn yet. */
export type UnreadStart = { leaseOwner?: string | null; claimed?: { leaseOwner: string; attempt: number }; restartRecovery?: { kind: string; leaseOwner: string } };

/** The error to throw when the saved conversation of a start can't be read. Its coordinator ends here with the proof that this start never used
 * the conversation (preTurnFailure), so the next one opens that same one. A run that already had a turn is left to its own recovery. */
export async function unreadSaveError(db: Db, storage: StorageService, run: { companyId: string; runId: string; issueId: string }, start: UnreadStart,
  error: unknown, /** This start got the sandbox of the save: what it holds doesn't open, or that isn't known. */ sandbox?: { failed: string } | "unclear"): Promise<unknown> {
  const kind = unreadSave(error), owner = start.restartRecovery?.leaseOwner ?? start.claimed?.leaseOwner ?? start.leaseOwner;
  const own = and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.runId), eq(nativeRunFinalizations.phase, "observed"),
    isNull(nativeRunFinalizations.resultId), start.restartRecovery?.kind === "bootstrap_incomplete" ? undefined : inArray(nativeRunFinalizations.attempt, start.claimed?.attempt === 1 ? [0, 1] : [0]),
    or(isNull(nativeRunFinalizations.leaseOwner), owner ? eq(nativeRunFinalizations.leaseOwner, owner) : undefined));
  let words = WORDS[kind], earlier: EarlierSave | "asked again" | null = null, wayOn: EarlierSave | null | undefined;
  if (kind === "gone" && (sandbox === "unclear" || await secondLook(db, run))) {
    if ((sandbox === "unclear" || await sandboxOfLastSaveStands(db, run, sandbox?.failed)) && !await askedPersonAboutSandbox(db, run)) {
      words = WORDS.sandbox;
      if (await lastTry(db, run)) wayOn = await findEarlierSave(db, storage, run, saveIsGone).catch(() => null);
    } else if (!await storageIsSound(db, storage, run)) {
      words = WORDS.doubted;
      logger.error({ ...boundedErrorFields(error), ...run }, "The file storage says that saved conversations are missing or damaged; check its address, bucket and keys");
    } else if ((earlier = await findEarlierSave(db, storage, run, saveIsGone).catch(failure => {
      words = WORDS[unreadSave(failure) === "refused" ? "refused" : "away"];
      logger.warn({ ...boundedErrorFields(failure), ...run }, "A saved conversation is missing or damaged, and an earlier save of it can't be read at the moment; the task waits");
      return "asked again" as const;
    })) === "asked again") {
      earlier = null; // The mark stays "gone", so the next start looks for it again at once.
    } else if (earlier) {
      words = earlierWords(earlier);
      logger.error({ ...boundedErrorFields(error), ...run, ...earlier }, "A saved conversation is missing or damaged in the file storage; the task goes on from an earlier save of it");
    } else {
      // As before this change, the run that failed for this reason is followed by a new conversation. The damaged save stays where it is.
      // So does its sandbox, when one stands that no start got: it holds the only copy.
      const lost = await db.transaction(async tx => {
        const [marked] = await tx.update(nativeRunFinalizations).set({ failureDetail: { savedConversationUnread: "lost" }, updatedAt: new Date() }).where(own)
          .returning({ runId: nativeRunFinalizations.runId });
        if (marked) await keepSandboxOfMissingTurn(tx as unknown as Db, run, typeof sandbox === "object" ? sandbox.failed : undefined);
        return marked;
      });
      if (lost) logger.error({ ...boundedErrorFields(error), ...run }, "A saved conversation is missing or damaged in the file storage; the task goes on in a new one");
      if (lost && typeof error === "object" && error !== null) lostSaves.add(error);
      return error;
    }
  }
  const [ended] = await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", recoveryState: "blocked", failureCode: STORAGE_UNAVAILABLE_CODE,
    failureDetail: { originalFailureCode: STORAGE_UNAVAILABLE_CODE, savedConversationUnread: earlier ? "earlier" : kind, ...(earlier ? { earlierSave: earlier } : {}), ...(words === WORDS.sandbox ? { inSandbox: true } : {}), ...(wayOn !== undefined ? { sandboxGivenUp: true, wayOn } : {}), beforeFirstTurn: true, providerEventsExist: false },
    leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null, nextAttemptAt: null, updatedAt: new Date() }).where(own)
    .returning({ runId: nativeRunFinalizations.runId });
  return ended ? Object.assign(new SavedConversationUnreadError(words, { cause: error }), { atOnce: earlier !== null }) : error;
}

const PAUSES_AFTER_TEN = [5, 15, 30];
/** The storage wait of such a start: ten tries a minute apart, then after 5, 15, 30 and each 60 minutes, about a day in all. A person's Retry or message is one of them.
 * The start that goes on from an earlier save follows whatever was tried before. */
export async function savedConversationRetry(run: typeof heartbeatRuns.$inferSelect, unread: SavedConversationUnreadError) {
  const { executionRetryAttemptCount } = await import("../execution-recovery-attempt.js"); // It takes part in the server's import order.
  const tried = executionRetryAttemptCount(run, STORAGE_UNAVAILABLE_WAIT_RETRY_REASON);
  return { ...STORAGE_UNAVAILABLE_RETRY, maxAttempts: unread.atOnce ? tried + 1 : MOST_TRIES, delayMs: unread.atOnce ? 1_000 : 60_000 * (tried < 10 ? 1 : PAUSES_AFTER_TEN[tried - 10] ?? 60) };
}

/** For a failed run that is such a start: `waits` while its next try is scheduled, else `stopped`. */
export async function unreadSaveOf(db: Pick<Db, "select">, run: { id: string; companyId: string; errorCode?: string | null }): Promise<"waits" | "stopped" | null> {
  if (run.errorCode !== STORAGE_UNAVAILABLE_CODE) return null;
  const [start] = await db.select({ wait: heartbeatRuns.id }).from(nativeRunFinalizations).leftJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.retryOfRunId, run.id), eq(heartbeatRuns.status, "scheduled_retry"),
    eq(heartbeatRuns.scheduledRetryReason, STORAGE_UNAVAILABLE_WAIT_RETRY_REASON))).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id), inArray(mark, ["away", "refused", "gone", "earlier"]))).limit(1);
  return start ? start.wait ? "waits" : "stopped" : null;
}

/** The start gets no next try, although its tries aren't used up. The card must not say that they are. */
export async function unreadSaveNotTriedAgain(db: Db, run: { id: string; companyId: string }): Promise<void> {
  await db.update(nativeRunFinalizations).set({ failureDetail: sql`${nativeRunFinalizations.failureDetail} || '{"notTriedAgain":true}'::jsonb`, updatedAt: new Date() })
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id), inArray(mark, ["away", "refused", "gone", "earlier"])));
}

/** What the task's card says after such a start, or null when the run is none. */
export async function unreadSaveActionOf(db: Pick<Db, "select">, run: { id: string; companyId: string; errorCode?: string | null }): Promise<string | null> {
  if (await unreadSaveOf(db, run) === null) return null;
  const [start] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  return unreadSaveAction(start?.detail);
}

/** Whether the task's run before `before` found the saved conversation lost, so that this one begins anew. */
export async function savedConversationWasLost(db: Db, input: { companyId: string; agentId: string; issueId: string; before: Date }): Promise<boolean> {
  const [run] = await db.select({ mark }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, runOf).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId), or(eq(heartbeatRuns.issueId, input.issueId), eq(heartbeatRuns.nativeIssueId, input.issueId)),
    lt(heartbeatRuns.createdAt, input.before))).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  return run?.mark === "lost";
}

/** Whether this run's start couldn't read the saved conversation. Then all it did in the folder was to restore and to compare. */
export async function startCouldNotReadSave(db: Pick<Db, "select">, run: { id: string; companyId: string }): Promise<boolean> {
  const [start] = await db.select({ mark }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  return !!start?.mark;
}
