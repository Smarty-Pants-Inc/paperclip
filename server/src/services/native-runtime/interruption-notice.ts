import { and, asc, desc, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, nativeRunFinalizations, toolInvocations, type Db, type heartbeatRuns } from "@paperclipai/db";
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
export const INTERRUPTION_NOTICE_SCHEMA = "paperclip.interruption-notice.v1" as const;
export const INTERRUPTED_TURN_NOTICE = "Your previous turn was cut off. Its tool calls may or may not have run (listed). "
  + "Do not repeat a side effect without checking; finish the request above and answer.";
export const FILED_TURN_NOTICE = "The turn above had finished and its reply above was not delivered: deliver it; do not redo it.";

export type InterruptionNotice = {
  schema: typeof INTERRUPTION_NOTICE_SCHEMA;
  /** The cut run whose conversation this continuation resumes. */
  sourceRunId: string;
  /** `filed`: the cut turn had finished (its reply is in the conversation above) but was not delivered; `cut`: it had not finished. */
  kind: "cut" | "filed";
  /** The person's messages the cut turn had already received; the continuation does not send them again. */
  commentIds: string[];
  /** The cut turn's tool calls as recorded, for the `cut` notice. */
  toolCalls: Array<{ tool: string; status: string }>;
};

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : [];

/** The cut run's tool calls: its tool invocations and its Paperclip API receipts, each with the state recorded for it. */
async function cutTurnToolCalls(db: Pick<Db, "select">, run: typeof heartbeatRuns.$inferSelect) {
  const rows = await db.select({ tool: toolInvocations.toolName, status: toolInvocations.status }).from(toolInvocations)
    .where(and(eq(toolInvocations.companyId, run.companyId), eq(toolInvocations.runId, run.id))).orderBy(asc(toolInvocations.createdAt)).limit(20);
  const receipts = Object.values(record(record(run.resultJson).apiToolReceipts)).map(record).map(receipt => ({
    tool: typeof receipt.toolName === "string" ? receipt.toolName : typeof receipt.operationId === "string" ? receipt.operationId : "a Paperclip API call",
    status: typeof receipt.state === "string" ? receipt.state : "unknown" }));
  return [...rows.map(row => ({ tool: row.tool, status: row.status })), ...receipts].slice(0, 20);
}

/**
 * The notice for a kept-session continuation of the cut run `run`, or null. Only messages its turn received count: its provider turn
 * started (failed-before-provider-turn.ts PROVIDER_TURN_EVENT_TYPES), and the message was that turn's input (its wake comments, its first-turn queued input, or a
 * message its sent prompt delivered whole). `filed` when its turn had finished: the latest turn event of the run is `turn.completed` (the reply
 * is in the conversation the continuation resumes; the run failed before it was delivered), or its native result was saved.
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
  const kind = finalization?.resultId || lastTurn?.eventType === "turn.completed" ? "filed" as const : "cut" as const;
  return { schema: INTERRUPTION_NOTICE_SCHEMA, sourceRunId: run.id, kind, commentIds, toolCalls: kind === "cut" ? await cutTurnToolCalls(db, run) : [] };
}

/** The notice a run's context carries, if well formed. */
export function readInterruptionNotice(value: unknown): InterruptionNotice | null {
  const notice = record(value);
  if (notice.schema !== INTERRUPTION_NOTICE_SCHEMA || typeof notice.sourceRunId !== "string" || (notice.kind !== "cut" && notice.kind !== "filed")) return null;
  const commentIds = strings(notice.commentIds);
  if (commentIds.length === 0) return null;
  const toolCalls = Array.isArray(notice.toolCalls) ? notice.toolCalls.map(record).filter(call => typeof call.tool === "string" && typeof call.status === "string")
    .map(call => ({ tool: call.tool as string, status: call.status as string })) : [];
  return { schema: INTERRUPTION_NOTICE_SCHEMA, sourceRunId: notice.sourceRunId, kind: notice.kind, commentIds, toolCalls };
}

/**
 * The notice this turn delivers, or null: only a turn that resumes the kept session of the run the notice names. A turn that starts a
 * new session (a refused resume, a forced fresh session) gets the full prompt, the person's message included.
 */
export function interruptionNoticeForTurn(context: Record<string, unknown>, turn: { resumedSession: boolean; previousRunId: string | null | undefined })
  : InterruptionNotice | null {
  const notice = readInterruptionNotice(context[INTERRUPTION_NOTICE_KEY]);
  if (!notice || !turn.resumedSession || notice.sourceRunId !== turn.previousRunId) return null;
  if (context.keptSessionContinuation !== true || context.forceFreshSession === true || context.retryOfRunId !== notice.sourceRunId) return null;
  return notice;
}

/** The resumed turn's input: the fixed notice, as the continuation events the model envelope carries. */
export function interruptionNoticeEvents(notice: InterruptionNotice): string {
  return JSON.stringify(notice.kind === "filed"
    ? { interruption: { notice: FILED_TURN_NOTICE } }
    : { interruption: { notice: INTERRUPTED_TURN_NOTICE, toolCalls: notice.toolCalls } });
}
