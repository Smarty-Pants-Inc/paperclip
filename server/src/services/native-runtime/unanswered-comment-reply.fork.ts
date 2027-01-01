import { and, desc, eq, exists, isNull, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRuns as runs, issueComments as comments, nativeRunResults as results, type Db, type issues } from "@paperclipai/db";
import { redactNativeReplyText } from "../../redaction.js";
import { isConversation } from "../agent-conversations.js";
import { holdsWholeLines, isExternalChatPresentationContext } from "../heartbeat-run-summary.js";
import { directHumanCommentCondition } from "../issue-participation.js";
import { readBoundBoardFinal } from "./native-board-response-wait.js";
import { conversationTurnAnswered } from "./native-governance.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

/**
 * The reply of a turn that waits for an answer and began with a person's comment that no turn had answered yet, whoever
 * started it: the server's own follow-up run or an assignment that the comment joined while it was queued, or the next
 * start after the comment's own run failed. Like the reply to a comment that starts its run itself, it holds the closing
 * message and what stands only in the closing summary.
 *
 * Reply only. The caller holds the issue lock. It gives no right to start or repeat work.
 */
export async function readUnansweredCommentReply(tx: Db, issue: typeof issues.$inferSelect, input: {
  runId: string; agentId: string; resultId: string;
}) {
  const { companyId, id: issueId } = issue;
  const { runId, agentId, resultId } = input;
  if (isConversation(issue) || issue.originKind === "chat_channel" || issue.hiddenAt || issue.assigneeAgentId !== agentId) return null;

  // A turn that ended well after the comment had its say on it, and so did one that took it in while at work. What
  // answered the person's newest comment came after all older ones, so that one decides.
  const earlier = alias(runs, "earlier_run");
  const answered = exists(tx.select({ id: earlier.id }).from(earlier).where(and(
    eq(earlier.companyId, companyId), eq(earlier.issueId, issueId), eq(earlier.status, "succeeded"),
    sql`${earlier.startedAt} < ${runs.startedAt}`,
    sql`(${earlier.startedAt} >= ${comments.createdAt}
      or ${earlier.resultJson}->'queuedSteeringAcknowledgements' ? ${comments.id}::text)`,
  )));
  const [turn] = await tx.select({ sessionId: runs.nativeSessionId, context: runs.contextSnapshot, runResult: runs.resultJson,
    turnId: results.turnId, summary: sql<string | null>`${results.resultJson} #>> '{result,summary}'`,
    owed: sql<boolean>`(${directHumanCommentCondition()} and not ${answered})`,
  }).from(runs)
    .innerJoin(results, and(eq(results.id, resultId), eq(results.runId, runs.id), eq(results.companyId, companyId),
      eq(results.issueId, issueId), eq(results.schemaStatus, "accepted"),
      // A wait that the server itself reported for a card is no answer.
      sql`${results.resultJson} #>> '{result,continuation,kind}' = 'response_wake'`,
      sql`${results.resultJson} #>> '{result,continuation,idempotencyKey}' not like 'interaction-response:%'`))
    .innerJoin(comments, and(eq(comments.companyId, companyId), eq(comments.issueId, issueId), eq(comments.authorType, "user"),
      isNull(comments.createdByRunId), isNull(comments.deletedAt), isNull(comments.sourceTrust),
      sql`${comments.createdAt} <= ${runs.startedAt}`))
    .where(and(eq(runs.id, runId), eq(runs.companyId, companyId), eq(runs.agentId, agentId), eq(runs.nativeIssueId, issueId)))
    .orderBy(desc(comments.createdAt), desc(comments.id)).limit(1);
  if (!turn?.owed || turn.context?.skipIssueComment === true || isExternalChatPresentationContext(turn.context) ||
      nativeRunHasStopRequest(turn.runResult) || turn.runResult?.personStop || turn.runResult?.pauseTurnStop ||
      !(await conversationTurnAnswered({ db: tx, companyId, issueId, runId }))) return null;

  const final = (await readBoundBoardFinal(tx, { companyId, issueId, agentId, runId }, turn.sessionId, turn.turnId))?.text ?? "";
  const notes = await tx.select({ body: comments.body }).from(comments).where(and(eq(comments.companyId, companyId),
    eq(comments.issueId, issueId), eq(comments.createdByRunId, runId), isNull(comments.deletedAt)));
  // Only what the task doesn't show yet: a note of this run can hold either part already.
  const shown = (part: string, texts: string[]) => texts.some(text => holdsWholeLines(text, part));
  const saved = notes.map(note => note.body), summary = turn.summary?.trim() ?? "";
  const parts = [...(final.trim() && !shown(final, saved) ? [final] : []),
    ...(summary && !shown(summary, [final, ...saved]) ? [summary] : [])];
  if (!parts.length) return null;
  const sourceReplyText = parts.join("\n\n");
  return { source: { agentId }, replyText: redactNativeReplyText(sourceReplyText), sourceReplyText };
}
