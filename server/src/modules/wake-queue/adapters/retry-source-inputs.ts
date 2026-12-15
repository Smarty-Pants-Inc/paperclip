import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { unansweredHandedInputs } from "../../../services/conversation-owed-input.js";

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
 * Durable reply evidence for a Retry's source run: the run received at least one person's message in this
 * conversation, and every such message already has a published answer (a saved agent reply from a run that
 * received it, by `unansweredHandedInputs`). A run that succeeded without a published answer, a reply to
 * only some of the inputs, a run that received no message of a conversation, and a task that is not a
 * conversation all give `false`: the Retry stays, and the person still gets an answer.
 */
export async function sourceRunInputsAnswered(tx: Db, input: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const [run] = await tx.select({ id: heartbeatRuns.id, nativeSessionId: heartbeatRuns.nativeSessionId,
    contextSnapshot: heartbeatRuns.contextSnapshot, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const received = run ? receivedCommentIds(run) : [];
  if (!received.length) return false;
  // Only a person's saved message of this conversation can be owed an answer (the filter
  // conversationOwedInputs applies); anything else a run's receipts name is not an input.
  const persons = await tx.select({ id: issueComments.id }).from(issueComments)
    .innerJoin(issues, and(eq(issues.companyId, issueComments.companyId), eq(issues.id, issueComments.issueId)))
    .where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
      inArray(issueComments.id, received), isNull(issueComments.deletedAt), isNull(issueComments.authorAgentId),
      isNull(issueComments.conversationSessionGeneration), eq(issueComments.origin, "comment"),
      sql`${issues.conversationAgentId} is not null and ${issueComments.authorUserId} = ${issues.conversationUserId}
        and coalesce(${issueComments.authorType}, 'user') = 'user' and btrim(${issueComments.body}) <> '/new'`));
  if (!persons.length) return false;
  return (await unansweredHandedInputs(tx, input.companyId, input.issueId, persons.map(row => row.id))).length === 0;
}
