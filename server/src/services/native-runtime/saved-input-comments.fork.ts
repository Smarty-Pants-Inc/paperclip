import { and, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, nativeRunResults, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { deriveCommentId, extractWakeCommentIds } from "../../modules/run-dispatch/index.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS } from "../issue-tree-control.js";
import { readRunCancellation } from "../run-cancellation.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";
import { COMMENTS_WITHDRAWN, endWaitBeforeItBegan } from "./native-blocker-stall-resume.fork.js";
import { hasPendingNativeRunStop } from "./native-cancellation-request.js";
import { nativeSessionProviderEvidence } from "./native-session-resume.js";
import { OPENING_HISTORY_KEY } from "./opening-history-receipt.js";
import { PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./provider-event-types.fork.js";

/**
 * Fork: a run makes its input once and saves it. It can send it much later: it waits for the server that holds its conversation, or
 * its start fails and is made again. What a person takes back or changes until then must not reach the model in its old form. So
 * whenever a saved input is taken up again it is asked about its comments (`readOutdatedInput`), and an outdated one is made anew from
 * what stands, on the same run. When nothing is left of what the run was started for, the run ends at once. Once its start opens the
 * conversation the input can't be made anew any more: then only a run with nothing left is stopped (`readTakenBackStart`).
 */
export const SAVED_INPUT_COMMENTS_KEY = "nativeInputComments";

type Run = typeof heartbeatRuns.$inferSelect;
type Revisions = Record<string, string>;
const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** What the input says of its own making. All of it goes with the input. */
const SAVED_INPUT_KEYS = ["nativeExecutionInput", "nativeDeliveredContinuationMessages", "nativeBootstrapDeliveredContinuationMessages", OPENING_HISTORY_KEY,
  "nativeDeliveredAssignmentDigest", "nativeOpeningHumanResponses", "nativeToolRefreshOnResume", "nativeToolContractFingerprint", SAVED_INPUT_COMMENTS_KEY] as const;

/** The comments whose words an input carries, whole or cut, each with the revision it was made from: the wake's own, and those of the
 * history. They are read one after the other, so of two revisions the older one counts. */
export function inputComments(wake: Revisions | undefined, sent: { delivered: unknown; bootstrap: unknown; history: unknown } | undefined): Revisions {
  const { delivered, bootstrap } = record(sent?.history), all: Revisions = { ...wake };
  for (const part of [sent?.delivered, sent?.bootstrap, record(delivered).cut, record(bootstrap).cut]) {
    for (const [id, revision] of Object.entries(record(part))) if (typeof revision === "string" && !(all[id]! <= revision)) all[id] = revision;
  }
  return all;
}

/** An input that was saved before this record existed names at least the comments of its history. */
function savedRevisions(run: Pick<Run, "runnerProfileJson">): Revisions {
  const profile = record(run.runnerProfileJson);
  return profile[SAVED_INPUT_COMMENTS_KEY] ? record(profile[SAVED_INPUT_COMMENTS_KEY]) as Revisions : inputComments(undefined, {
    delivered: profile.nativeDeliveredContinuationMessages, bootstrap: profile.nativeBootstrapDeliveredContinuationMessages, history: profile[OPENING_HISTORY_KEY] });
}

/** Whether the run can still get another input: it has one, and the model got nothing of it. */
async function inputNotSent(db: Pick<Db, "select">, run: Run): Promise<boolean> {
  if (!record(run.runnerProfileJson).nativeExecutionInput || run.resultJson?.firstTurnDispatchCommitted || readFirstTurnQueuedInputReceipt(run)) return false;
  const [turn] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId),
    eq(heartbeatRunEvents.runId, run.id), inArray(heartbeatRunEvents.eventType, [...PROVIDER_TURN_ACCEPTED_EVENT_TYPES]))).limit(1);
  return !turn;
}

/** Whether a comment in the saved input was taken back or changed since. The server renews its own notices: they ask for nothing. */
export async function savedInputOutdated(db: Pick<Db, "select">, run: Pick<Run, "companyId" | "runnerProfileJson">): Promise<boolean> {
  const saved = savedRevisions(run), ids = Object.keys(saved);
  if (!ids.length) return false;
  const rows = await db.select({ id: issueComments.id, updatedAt: issueComments.updatedAt, written: sql<boolean>`coalesce(${issueComments.authorType}, '') <> 'system'` })
    .from(issueComments).where(and(eq(issueComments.companyId, run.companyId), inArray(issueComments.id, ids)));
  const now = new Map(rows.map(row => [row.id, row]));
  return ids.some(id => { const row = now.get(id); return !row || row.written && row.updatedAt.toISOString() !== saved[id]; });
}

/** For a run that takes its saved input up again: the run as it is without it, when it has to make a new one. Null: it stands. The
 * conversation it was about to open is chosen again with the new input. One that it has opened itself stays its own. */
export async function readOutdatedInput(db: Db, run: Run): Promise<{ without: (run: Run) => Run } | null> {
  if (!await inputNotSent(db, run) || !await savedInputOutdated(db, run)) return null;
  const opened = (await nativeSessionProviderEvidence(db, [run.id], run.companyId)).has(run.id);
  return { without: current => {
    const profile = { ...record(current.runnerProfileJson) };
    for (const key of [...SAVED_INPUT_KEYS, ...(opened ? [] : ["sessionCheckpoint"])]) delete profile[key];
    return { ...current, runnerProfileJson: profile, completionContractId: null, completionContractSha256: null };
  } };
}

/**
 * Under the claim's task, coordinator and run locks, for a run that waits for its first turn: it lets go of the comments that were taken
 * back. True: nothing is left of what it was started for, and it has ended. What waited behind it goes on then.
 */
export async function letGoOfWithdrawnComments(tx: Db, run: Run, issueId: string, now: Date): Promise<boolean> {
  const context = run.contextSnapshot, latest = deriveCommentId(context);
  const own = [...new Set([...extractWakeCommentIds(context), ...(latest ? [latest] : [])])];
  if (!own.length || run.status !== "running" || !await inputNotSent(tx, run)) return false;
  const stand = new Set((await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, run.companyId),
    eq(issueComments.issueId, issueId), inArray(issueComments.id, own), isNull(issueComments.deletedAt)))).map(row => row.id));
  const left = own.filter(id => stand.has(id));
  if (left.length === own.length) return false;
  if (!left.length) {
    // A session that the run has opened is closed by whoever gives the run up.
    if (!await startedByItsCommentsAlone(tx, run, own) || (await nativeSessionProviderEvidence(tx, [run.id], run.companyId)).has(run.id)) return false;
    await endWaitBeforeItBegan(tx, run, issueId, now, COMMENTS_WITHDRAWN);
    return true;
  }
  run.contextSnapshot = withQueuedCommentIdsInRunContext(context, left);
  await tx.update(heartbeatRuns).set({ contextSnapshot: run.contextSnapshot, updatedAt: now }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  for (const wake of await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.status, "claimed"))).for("update")) {
    const ids = queuedCommentIdsFromWakePayload(wake.payload), kept = ids.filter(id => !own.includes(id) || stand.has(id));
    const ofWake = kept.length ? kept : left;
    if (kept.length !== ids.length || !ids.length) await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(wake.payload, ofWake), updatedAt: now })
      .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, wake.id)));
  }
  return false;
}

/** In the commit that hands over the first turn, under the task's and the run's locks: who took back the last comment that this run was
 * started for, and when. Null: something of it still stands, or something else started the run as well. */
export async function readTakenBackStart(tx: Db, run: Run): Promise<{ pressedAt: string; userId: string } | null> {
  const context = run.contextSnapshot, latest = deriveCommentId(context), issueId = run.nativeIssueId;
  const own = [...new Set([...extractWakeCommentIds(context), ...(latest ? [latest] : [])])];
  if (!issueId || !own.length || run.status !== "running") return null;
  const rows = await tx.select({ at: issueComments.deletedAt, by: issueComments.deletedByUserId }).from(issueComments)
    .where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, own)));
  const last = rows.toSorted((a, b) => Number(a.at) - Number(b.at)).at(-1);
  if (!last?.at || !last.by || !rows.every(row => row.at)) return null;
  return await inputNotSent(tx, run) && await startedByItsCommentsAlone(tx, run, own) ? { pressedAt: last.at.toISOString(), userId: last.by } : null;
}

/** Only comments started the run, and nothing else joined it: no card's answer, no other wake. A Stop ends it its own way. */
async function startedByItsCommentsAlone(tx: Db, run: Run, own: string[]): Promise<boolean> {
  const context = run.contextSnapshot ?? {};
  if (!ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS.has(String(context.wakeReason)) || context.interactionId || context.interactionStatus
    || Array.isArray(context.interactionIds) && context.interactionIds.length || hasPendingNativeRunStop(run) || readRunCancellation(run.resultJson)
    || run.resultJson?.personStop || run.resultJson?.personStopHeld || run.resultJson?.startupCancellation) return false;
  const [other] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.runId, run.id), ne(agentWakeupRequests.status, "cancelled"),
    sql`coalesce(${agentWakeupRequests.payload}->>'commentId', ${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeCommentId}', '') not in (${sql.join(own.map(id => sql`${id}`), sql`, `)})`)).limit(1);
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  return !other && !result;
}
