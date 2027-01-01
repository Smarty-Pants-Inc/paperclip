import { and, desc, eq, exists, isNull, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRuns as runs, issueComments as comments, nativeRunFinalizations as finalizations, nativeRunResults as results,
  type Db, type issues } from "@paperclipai/db";
import { redactNativeReplyText } from "../../redaction.js";
import { isConversation } from "../agent-conversations.js";
import { DECISION_REPLY_KEY, isExternalChatPresentationContext } from "../heartbeat-run-summary.js";
import { directHumanCommentCondition } from "../issue-participation.js";
import { readBoundBoardFinal } from "./native-board-response-wait.js";
import { conversationTurnAnswered } from "./native-governance.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

const flat = (text: string) => text.replace(/\s+/g, " ").trim();
const hasCode = (text: string) => /```|~~~|(?:^|\n)(?: {4}|\t)/.test(text);
/** Code counts only as written: a changed indent is another answer. */
const holdsCode = (text: string, part: string) => text.replace(/\r\n/g, "\n").includes(part.replace(/\r\n/g, "\n").trim());

/** The text holds the part on lines of its own. Spacing and line breaks don't count. */
function holdsOnItsOwn(text: string, part: string): boolean {
  if (hasCode(part)) return holdsCode(text, part);
  const whole = flat(part), lines = text.split(/\r?\n/).map(flat).filter(Boolean), all = lines.join(" ");
  const starts = new Set<number>(), ends = new Set<number>();
  let at = 0;
  for (const line of lines) { starts.add(at); ends.add(at + line.length); at += line.length + 1; }
  for (let from = whole ? all.indexOf(whole) : -1; from >= 0; from = all.indexOf(whole, from + 1))
    if (starts.has(from) && ends.has(from + whole.length)) return true;
  return false;
}

/** Two texts of one finish: the part also counts inside a line, but not a short one. "No. 42" doesn't say "No.". */
function repeats(text: string, part: string): boolean {
  return holdsOnItsOwn(text, part) || (!hasCode(part) && flat(part).split(" ").length >= 4 && ` ${flat(text)} `.includes(` ${flat(part)} `));
}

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

  // A turn that ended well after the comment answered it, and so did one that took it in while at work. One that only
  // went on to wait for a check, another task or a card did not. What answered the person's newest comment came after all
  // older ones, so that one decides.
  const earlier = alias(runs, "earlier_run"), ended = alias(results, "earlier_result");
  const answered = exists(tx.select({ id: earlier.id }).from(earlier)
    .leftJoin(finalizations, eq(finalizations.runId, earlier.id)).leftJoin(ended, eq(ended.id, finalizations.resultId)).where(and(
    sql`(${ended.id} is null or ${ended.resultJson} #>> '{result,reportedWorkDisposition}' in ('done', 'needs_review')
      or (${ended.resultJson} #>> '{result,continuation,kind}' = 'response_wake'
        and ${ended.resultJson} #>> '{result,continuation,idempotencyKey}' not like 'interaction-response:%'))`,
    eq(earlier.companyId, companyId), eq(earlier.issueId, issueId), eq(earlier.status, "succeeded"),
    sql`${earlier.startedAt} < ${runs.startedAt}`,
    sql`(${earlier.startedAt} >= ${comments.createdAt}
      or ${earlier.resultJson}->'queuedSteeringAcknowledgements' ? ${comments.id}::text)`,
  )));
  const [turn] = await tx.select({ sessionId: runs.nativeSessionId, context: runs.contextSnapshot, runResult: runs.resultJson,
    turnId: results.turnId, summary: sql<string | null>`${results.resultJson} #>> '{result,summary}'`,
    askedAt: sql<string>`${comments.createdAt}::text`, owed: sql<boolean>`(${directHumanCommentCondition()} and not ${answered})`,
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
  // Only what the task doesn't show yet. A note of this run can hold either part already. An earlier, failed turn can have
  // posted the summary's answer since the person wrote.
  const notes = await tx.select({ body: comments.body, runId: comments.createdByRunId }).from(comments).where(and(
    eq(comments.companyId, companyId), eq(comments.issueId, issueId), eq(comments.authorAgentId, agentId), isNull(comments.deletedAt),
    sql`(${comments.createdByRunId} = ${runId} or ${comments.createdAt} >= ${turn.askedAt}::timestamptz)`));
  const own = notes.filter(note => note.runId === runId), summary = turn.summary?.trim() ?? "";
  const asks = Boolean(summary) && !repeats(final, summary) && !notes.some(note => holdsOnItsOwn(note.body, summary));
  const says = Boolean(final.trim()) && !(asks && repeats(summary, final)) && !own.some(note => holdsOnItsOwn(note.body, final));
  const parts = [...(says ? [final] : []), ...(asks ? [summary] : [])];
  if (!parts.length) return null;
  const sourceReplyText = parts.join("\n\n");
  return { source: { agentId }, replyText: redactNativeReplyText(sourceReplyText), sourceReplyText, clientRequestId: `${DECISION_REPLY_KEY}${runId}` };
}
