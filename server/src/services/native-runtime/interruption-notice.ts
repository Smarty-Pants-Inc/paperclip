import { and, desc, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, issueComments, nativeRunFinalizations, type Db, type heartbeatRuns } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./provider-attempt-outcome.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";

/**
 * Ours. A kept-session continuation of a turn that was cut off after it had already received the person's message resumes the
 * conversation that holds that message. Sending the message again makes the model take the request up anew, its tool calls
 * included, with its own earlier reply above. Such a turn receives a fixed notice instead (code, never model text); every other
 * continuation is unchanged. The run keeps the message as its own input, so its reply answers it, and a notice run that ends
 * with no reply leaves the message owed again.
 */
export const INTERRUPTION_NOTICE_KEY = "interruptionNotice" as const;
export const INTERRUPTION_NOTICE_SCHEMA = "paperclip.interruption-notice" as const;
/** The one fixed notice (written by code, never by the model). */
export const INTERRUPTION_NOTICE_TEXT = "Your previous turn was cut when its sandbox stopped. The last tool call may or may not have completed: check its effect before you repeat it. "
  + "The person's last message above still needs its answer. Continue from where you were.";

export type InterruptionNotice = {
  schema: typeof INTERRUPTION_NOTICE_SCHEMA;
  /** The cut run whose conversation this continuation resumes. */
  sourceRunId: string;
  /** The person's messages the cut turn had already received (the kept conversation holds them); the continuation does not send them again. */
  commentIds: string[];
  /** Each such message at the revision the kept conversation holds. The notice stands only while every message the continuation owes is one of these, unchanged. */
  messages: Array<{ id: string; revision: string }>;
};

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : [];

/** A message as it is now: present, not deleted, its revision (its last edit). Null when it cannot be read. */
async function currentRevisions(db: Pick<Db, "select">, companyId: string, ids: readonly string[]): Promise<Map<string, Date> | "gap"> {
  const rows = await db.select({ id: issueComments.id, updatedAt: issueComments.updatedAt, deletedAt: issueComments.deletedAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, [...ids])));
  const byId = new Map(rows.map(row => [row.id, row]));
  const out = new Map<string, Date>();
  for (const id of ids) {
    const row = byId.get(id);
    if (!row || row.deletedAt) return "gap";
    out.set(id, row.updatedAt);
  }
  return out;
}

/**
 * The notice for a kept-session continuation of the cut run `run`, or null. The notice replaces the WHOLE prompt, so it is used only when the kept conversation provably
 * holds everything the continuation owes: EVERY owed message is one the cut turn received (its provider accepted a turn, `turn.accepted` or `turn.started` (provider-attempt-outcome.ts), and the message was that turn's own input: its wake
 * comments, its first-turn queued input, or a message its sent prompt delivered whole), unchanged since (not deleted; the revision the cut turn kept equals the message's now,
 * and with none kept the message was last edited before the cut run took its input in). Any other owed message, a message steered while queued and never part of the turn's
 * input, an edit, a deletion, or evidence that cannot be read, gives no notice: the ordinary prompt delivers every message as it is now. A turn that had FINISHED (its latest turn
 * event is `turn.completed`, or its native result was saved) gets no notice either: it is the unchanged path (a saved result is finished by the result finalizer).
 */
export async function interruptionNoticeFor(db: Pick<Db, "select">, input: {
  run: typeof heartbeatRuns.$inferSelect; owedCommentIds: readonly string[];
}): Promise<InterruptionNotice | null> {
  const { run } = input;
  if (input.owedCommentIds.length === 0) return null;
  const [submitted] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, [...PROVIDER_TURN_ACCEPTED_EVENT_TYPES]))).limit(1);
  if (!submitted) return null;
  const context = record(run.contextSnapshot);
  const receipt = readFirstTurnQueuedInputReceipt(run);
  const delivered = record(record(run.runnerProfileJson).nativeDeliveredContinuationMessages);
  const envelopeMessages = new Map((Array.isArray(record(record(context.paperclipWake).executionContinuation).messages)
    ? record(record(context.paperclipWake).executionContinuation).messages as unknown[] : []).map(record).filter(message => typeof message.id === "string").map(message => [message.id as string, message]));
  const wakeIds = new Set([...strings(context.wakeCommentIds), ...(typeof context.wakeCommentId === "string" ? [context.wakeCommentId] : [])]);
  const receiptIds = new Set(receipt?.commentIds ?? []);
  // The run took its wake comments in when it started; a message it was handed while running, when its first-turn claim sealed it.
  const startedAt = (run.startedAt ?? run.createdAt)?.getTime();
  const claimedAt = receipt ? Date.parse(receipt.claimedAt) : Number.NaN;
  const ids = [...new Set(input.owedCommentIds)];
  const rows = await currentRevisions(db, run.companyId, ids);
  if (rows === "gap") return null;
  const messages: InterruptionNotice["messages"] = [];
  for (const id of ids) {
    const row = rows.get(id)!;
    const kept = envelopeMessages.get(id)?.updatedAt ?? delivered[id];
    if (typeof kept === "string") {
      // The conversation holds this message at a recorded revision: it must be the one it has now.
      const keptAt = Date.parse(kept);
      if (!Number.isFinite(keptAt) || keptAt !== row.getTime()) return null;
    } else if (wakeIds.has(id)) {
      if (!Number.isFinite(startedAt) || row.getTime() > startedAt) return null;
    } else if (receiptIds.has(id)) {
      if (!Number.isFinite(claimedAt) || row.getTime() > claimedAt) return null;
    } else {
      // Owed, but not part of what the cut turn received (a message steered into it and acknowledged while queued, or added since): the notice would drop it.
      return null;
    }
    messages.push({ id, revision: row.toISOString() });
  }
  const [finalization] = await db.select({ resultId: nativeRunFinalizations.resultId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  const [lastTurn] = await db.select({ eventType: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, ["turn.started", "turn.completed"]))).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  if (finalization?.resultId || lastTurn?.eventType === "turn.completed") return null;
  return { schema: INTERRUPTION_NOTICE_SCHEMA, sourceRunId: run.id, commentIds: ids, messages };
}

/** The notice a run's context carries, if well formed. */
export function readInterruptionNotice(value: unknown): InterruptionNotice | null {
  const notice = record(value);
  if (notice.schema !== INTERRUPTION_NOTICE_SCHEMA || typeof notice.sourceRunId !== "string") return null;
  const messages = (Array.isArray(notice.messages) ? notice.messages : []).map(record)
    .filter((message): message is { id: string; revision: string } => typeof message.id === "string" && typeof message.revision === "string");
  const commentIds = strings(notice.commentIds);
  // A notice without a revision for every message it names cannot be proven at dispatch: it is not one.
  if (commentIds.length === 0 || messages.length !== commentIds.length || !commentIds.every(id => messages.some(message => message.id === id))) return null;
  return { schema: INTERRUPTION_NOTICE_SCHEMA, sourceRunId: notice.sourceRunId, commentIds, messages };
}

/**
 * The notice this turn delivers, or null: only a turn that resumes the kept session of the run the notice names, and only while the notice still holds at dispatch: every message the
 * continuation owes NOW is one the notice names, none is deleted, and each is at the revision the notice recorded (a message added to the queued continuation, or edited, after
 * the restore is delivered with the full prompt). A turn that starts a new session (a refused resume, a forced fresh session) gets the full prompt, the person's message included.
 */
export async function interruptionNoticeForTurn(db: Pick<Db, "select">, context: Record<string, unknown>, turn: { companyId: string; resumedSession: boolean; previousRunId: string | null | undefined })
  : Promise<InterruptionNotice | null> {
  const notice = readInterruptionNotice(context[INTERRUPTION_NOTICE_KEY]);
  if (!notice || !turn.resumedSession || notice.sourceRunId !== turn.previousRunId) return null;
  if (context.keptSessionContinuation !== true || context.forceFreshSession === true || context.retryOfRunId !== notice.sourceRunId) return null;
  const owedNow = new Set([...queuedCommentIdsFromRunContext(context), ...strings(context.wakeCommentIds), ...(typeof context.wakeCommentId === "string" ? [context.wakeCommentId] : [])]);
  if (owedNow.size !== notice.commentIds.length || !notice.commentIds.every(id => owedNow.has(id))) return null;
  const rows = await currentRevisions(db, turn.companyId, notice.commentIds);
  if (rows === "gap") return null;
  if (!notice.messages.every(message => rows.get(message.id)?.toISOString() === message.revision)) return null;
  return notice;
}

/** The resumed turn's input: the fixed notice, as the continuation events the model envelope carries. */
export function interruptionNoticeEvents(_notice: InterruptionNotice): string {
  return JSON.stringify({ interruption: { notice: INTERRUPTION_NOTICE_TEXT } });
}
