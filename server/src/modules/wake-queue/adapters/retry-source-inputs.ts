import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { unansweredHandedInputs } from "../../../services/conversation-owed-input.js";

/** How many of the newest person messages of the conversation, up to the run's end, are checked for an owed answer. */
const RECENT_MESSAGES = 50;

type Json = Record<string, unknown>;
const record = (value: unknown): Json | null =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Json : null;
const strings = (value: unknown): string[] =>
  Array.isArray(value) ? value.filter((id): id is string => typeof id === "string") : [];

/**
 * The comment ids a run received as input, from the receipts the run itself recorded: the same set
 * `runReceived` in conversation-owed-input.ts accepts as "this run read that message" (its wake or
 * carried messages, a first-turn claim, an acknowledged steer, input continued from its session).
 */
export function receivedCommentIds(run: { id: string; nativeSessionId: string | null;
  contextSnapshot: unknown; resultJson: unknown }): string[] {
  const context = record(run.contextSnapshot) ?? {}, result = record(run.resultJson) ?? {};
  const found = new Set<string>();
  if (typeof context.wakeCommentId === "string") found.add(context.wakeCommentId);
  for (const id of [...strings(context.wakeCommentIds), ...strings(context.carriedQuestionCommentIds)]) found.add(id);
  const firstTurn = record(context.firstTurnQueuedInput);
  if (firstTurn?.runId === run.id) for (const id of strings(firstTurn.commentIds)) found.add(id);
  for (const [id, receipt] of Object.entries(record(result.queuedSteeringAcknowledgements) ?? {})) {
    if (record(receipt)?.status === "acknowledged") found.add(id);
  }
  const continued = record(result.continuedSessionInput);
  if (continued?.runId === run.id && run.nativeSessionId && continued.sessionId === run.nativeSessionId) {
    for (const id of strings(continued.commentIds)) found.add(id);
  }
  return [...found];
}

/**
 * `inputs` each bound to a reply of its own: a matching of inputs to DISTINCT saved replies, where an input
 * may use a reply only if a receipt names it as that reply's question. One reply that merely follows two
 * messages, or one receipt naming both, answers at most one of them.
 */
export function distinctReplyBindings(inputs: string[], bound: Map<string, Set<string>>): boolean {
  const owner = new Map<string, string>();   // reply -> input using it
  const place = (input: string, seen: Set<string>): boolean => {
    for (const reply of bound.get(input) ?? []) {
      if (seen.has(reply)) continue;
      seen.add(reply);
      const other = owner.get(reply);
      if (other === undefined || place(other, seen)) { owner.set(reply, input); return true; }
    }
    return false;
  };
  return inputs.every(input => place(input, new Set()));
}

/**
 * Durable reply evidence for a Retry's source run: the run's own inputs (the person messages its receipts name,
 * plus every one saved or edited while it was alive, whatever path delivered it) are not empty, no recent person
 * message of the conversation is still owed an answer, and the own inputs are positively bound to replies.
 * - One message: a saved agent reply to it (`unansweredHandedInputs`) is enough.
 * - Several messages: each needs its OWN saved reply, named by a `continuousReplies` receipt of the run
 *   (`questionCommentIds`). A run whose single final follows all of them has no such receipt, and
 *   `unansweredHandedInputs` alone would count that one reply for every message, so the Retry stays.
 * A run that succeeded without a reply, a reply to only some of the messages, a run that received no message
 * of a conversation, a task that is not a conversation, and any coverage that is ambiguous all give `false`:
 * the Retry stays, and the person still gets an answer.
 */
export async function sourceRunInputsAnswered(tx: Db, input: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const [run] = await tx.select({ id: heartbeatRuns.id, nativeSessionId: heartbeatRuns.nativeSessionId,
    contextSnapshot: heartbeatRuns.contextSnapshot, resultJson: heartbeatRuns.resultJson,
    startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const received = run ? receivedCommentIds(run) : [];
  if (!run || !received.length) return false;
  // A message can reach a run by paths the run's own receipts do not all record: an acknowledged steer, a queued
  // message the run read through task history and cited in its result, or a message saved before the run was even
  // created (it reads the whole task history). So the run's OWN inputs are the person messages its receipts name
  // plus every one saved or edited while it was alive; and any other recent person message of the conversation
  // that still has no saved reply of a run that received it also blocks the fold. A message the run read but
  // never received has none, so a final that answers only it cannot be credited to the first message.
  const aliveFrom = run.startedAt ?? run.createdAt;
  const arrived = sql`(greatest(${issueComments.createdAt}, ${issueComments.updatedAt}) > ${aliveFrom.toISOString()}::timestamptz
    ${run.finishedAt ? sql`and ${issueComments.createdAt} <= ${run.finishedAt.toISOString()}::timestamptz` : sql``})`;
  // Only a person's saved message of this conversation can be owed an answer (the filter
  // conversationOwedInputs applies); anything else a run's receipts name is not an input.
  const personMessages = (condition: ReturnType<typeof sql>, newest?: number) => tx.select({ id: issueComments.id }).from(issueComments)
    .innerJoin(issues, and(eq(issues.companyId, issueComments.companyId), eq(issues.id, issueComments.issueId)))
    .where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), condition,
      isNull(issueComments.deletedAt), isNull(issueComments.authorAgentId),
      isNull(issueComments.conversationSessionGeneration), eq(issueComments.origin, "comment"),
      sql`${issues.conversationAgentId} is not null and ${issueComments.authorUserId} = ${issues.conversationUserId}
        and coalesce(${issueComments.authorType}, 'user') = 'user' and btrim(${issueComments.body}) <> '/new'`))
    .orderBy(sql`${issueComments.createdAt} desc`).limit(newest ?? 1000);
  const inputs = (await personMessages(sql`(${inArray(issueComments.id, received)} or ${arrived})`)).map(row => row.id);
  if (!inputs.length) return false;
  const recent = (await personMessages(run.finishedAt ? sql`${issueComments.createdAt} <= ${run.finishedAt.toISOString()}::timestamptz` : sql`true`,
    RECENT_MESSAGES)).map(row => row.id);
  if ((await unansweredHandedInputs(tx, input.companyId, input.issueId, [...new Set([...inputs, ...recent])])).length > 0) return false;
  if (inputs.length === 1) return true;
  const receipts = Object.values(record(record(run.resultJson)?.continuousReplies) ?? {}).map(record)
    .filter((receipt): receipt is Json => receipt !== null && typeof receipt.commentId === "string");
  if (!receipts.length) return false;
  const replies = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
    inArray(issueComments.id, receipts.map(receipt => receipt.commentId as string)), eq(issueComments.authorType, "agent"),
    isNull(issueComments.deletedAt), sql`btrim(${issueComments.body}) <> ''`));
  const saved = new Set(replies.map(row => row.id));
  const bound = new Map<string, Set<string>>(inputs.map(id => [id, new Set<string>()]));
  for (const receipt of receipts) {
    if (!saved.has(receipt.commentId as string)) continue;
    for (const id of strings(receipt.questionCommentIds)) bound.get(id)?.add(receipt.commentId as string);
  }
  return distinctReplyBindings(inputs, bound);
}
