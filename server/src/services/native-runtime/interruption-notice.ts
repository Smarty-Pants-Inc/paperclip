import { and, desc, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, nativeRunFinalizations, type Db, type heartbeatRuns } from "@paperclipai/db";
import { PROVIDER_TURN_EVENT_TYPES } from "./failed-before-provider-turn.js";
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
};

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : [];

/**
 * The notice for a kept-session continuation of the cut run `run`, or null. Only messages its turn received count: its provider turn
 * started (failed-before-provider-turn.ts PROVIDER_TURN_EVENT_TYPES), and the message was that turn's input (its wake comments, its first-turn queued input, or a
 * message its sent prompt delivered whole). A turn that had FINISHED (its latest turn event is `turn.completed`, or its native result was saved) gets
 * no notice: it is the unchanged path (a saved result is finished by the result finalizer).
 */
export async function interruptionNoticeFor(db: Pick<Db, "select">, input: {
  run: typeof heartbeatRuns.$inferSelect; owedCommentIds: readonly string[];
}): Promise<InterruptionNotice | null> {
  const { run } = input;
  if (input.owedCommentIds.length === 0) return null;
  const [submitted] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, PROVIDER_TURN_EVENT_TYPES))).limit(1);
  if (!submitted) return null;
  const context = record(run.contextSnapshot);
  const received = new Set([
    ...strings(context.wakeCommentIds), ...(typeof context.wakeCommentId === "string" ? [context.wakeCommentId] : []),
    ...(readFirstTurnQueuedInputReceipt(run)?.commentIds ?? []),
    ...Object.keys(record(record(run.runnerProfileJson).nativeDeliveredContinuationMessages)),
  ]);
  const commentIds = input.owedCommentIds.filter(id => received.has(id));
  if (commentIds.length === 0) return null;
  const [finalization] = await db.select({ resultId: nativeRunFinalizations.resultId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  const [lastTurn] = await db.select({ eventType: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, ["turn.started", "turn.completed"]))).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  if (finalization?.resultId || lastTurn?.eventType === "turn.completed") return null;
  return { schema: INTERRUPTION_NOTICE_SCHEMA, sourceRunId: run.id, commentIds };
}

/** The notice a run's context carries, if well formed. */
export function readInterruptionNotice(value: unknown): InterruptionNotice | null {
  const notice = record(value);
  if (notice.schema !== INTERRUPTION_NOTICE_SCHEMA || typeof notice.sourceRunId !== "string") return null;
  const commentIds = strings(notice.commentIds);
  if (commentIds.length === 0) return null;
  return { schema: INTERRUPTION_NOTICE_SCHEMA, sourceRunId: notice.sourceRunId, commentIds };
}

/**
 * The notice this turn delivers, or null: only a turn that resumes the kept session of the run the notice names. A turn that starts a
 * new session (a refused resume, a forced fresh session) gets the full prompt, the person's message included.
 */
export async function interruptionNoticeForTurn(_db: Pick<Db, "select">, context: Record<string, unknown>, turn: { resumedSession: boolean; previousRunId: string | null | undefined })
  : Promise<InterruptionNotice | null> {
  const notice = readInterruptionNotice(context[INTERRUPTION_NOTICE_KEY]);
  if (!notice || !turn.resumedSession || notice.sourceRunId !== turn.previousRunId) return null;
  if (context.keptSessionContinuation !== true || context.forceFreshSession === true || context.retryOfRunId !== notice.sourceRunId) return null;
  return notice;
}

/** The resumed turn's input: the fixed notice, as the continuation events the model envelope carries. */
export function interruptionNoticeEvents(_notice: InterruptionNotice): string {
  return JSON.stringify({ interruption: { notice: INTERRUPTION_NOTICE_TEXT } });
}
