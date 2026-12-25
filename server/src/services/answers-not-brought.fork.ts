import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { heartbeatRuns, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { unansweredHandedInputs } from "./conversation-owed-input.js";
import { readProviderAttemptOutcome } from "./native-runtime/provider-attempt-outcome.js";

/**
 * Ours: the cards whose answer (or yes, or no) a person gave and no turn has brought to the agent yet, because the run that carried it failed
 * before the provider began. A server that dies leaves the chat's session in an unclear state, and the first start on another server is refused.
 * A person's messages come again after such a start. Their answer to a card does only here: every later turn of the task looks, whatever it
 * was started by. Only runs since the last turn that worked count, and no card from before the conversation was started anew.
 */
export async function answersNotBrought(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string }): Promise<{ cardIds: string[]; messageIds: string[] }> {
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, code: heartbeatRuns.errorCode, cardId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'interactionId'`,
    context: sql<Record<string, unknown>>`jsonb_build_object('wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds', 'carried', ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds')` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`,
      sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select own.created_at, own.id from heartbeat_runs own where own.company_id = ${input.companyId}::uuid and own.id = ${input.runId}::uuid)`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(20);
  const failed = new Set<string>(), messages = new Set<string>();
  for (const run of runs) {
    if (run.id === input.runId) continue;
    if (!["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)) break;
    if (await readProviderAttemptOutcome(db, { companyId: input.companyId, runId: run.id, sinceSeq: 0 }) !== "provider_not_started") break;
    // A run that did not start because the person had parked the task counts as well: their answer goes on when the task does.
    if (!run.cardId || (run.status === "cancelled" && run.code !== "issue_not_in_progress")) continue;
    failed.add(run.cardId);
    // What the card held was read in the turn that asked. It stays that turn's input, which the next reply answers.
    for (const id of [...queuedCommentIdsFromRunContext(run.context), ...queuedCommentIdsFromRunContext({ wakeCommentIds: run.context.carried })]) messages.add(id);
  }
  if (!failed.size) return { cardIds: [], messageIds: [] };
  const cards = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).innerJoin(issues, eq(issues.id, issueThreadInteractions.issueId)).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
    inArray(sql`${issueThreadInteractions.id}::text`, [...failed]), isNotNull(issueThreadInteractions.resolvedByUserId),
    inArray(issueThreadInteractions.kind, ["ask_user_questions", "request_confirmation", "request_checkbox_confirmation"]),
    inArray(issueThreadInteractions.status, ["answered", "accepted", "rejected"]), sql`${issueThreadInteractions.payload}->'toolAction' is null`,
    sql`not exists (select 1 from issue_comments boundary where boundary.company_id = ${issues.companyId} and boundary.id = ${issues.conversationBoundaryCommentId}
      and boundary.created_at >= ${issueThreadInteractions.createdAt})`)).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id);
  return { cardIds: cards.map(card => card.id), messageIds: messages.size ? await unansweredHandedInputs(db, input.companyId, input.issueId, [...messages]) : [] };
}
