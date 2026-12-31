import { and, desc, eq, inArray, isNotNull, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { PERSON_STOP_ANSWER_HOLD } from "../lib/person-stop-answer-hold.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { unansweredHandedInputs } from "./conversation-owed-input.js";
import { consumedInteractionResponseExists } from "./interaction-response-consumption.js";
import { readProviderAttemptOutcome } from "./native-runtime/provider-attempt-outcome.js";

/**
 * Ours: the cards whose answer (or yes, or no) a person gave and no turn has brought to the agent yet, because the run that carried it failed
 * before the provider began. A server that dies leaves the chat's session in an unclear state, and the first start on another server is refused.
 * A person's messages come again after such a start. Their answer to a card does only here: every later turn of the task looks, whatever it
 * was started by. Only runs since the last turn that worked count, and no card from before the conversation was started anew.
 * On a task that people share, an answer waits for a turn of the person who gave it: a colleague's turn has the colleague's access. So only
 * turns for the same person count, and a colleague's turn in between takes nothing from it, unless it read the answer itself and replied.
 */
export async function answersNotBrought(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string; personId: string | null }): Promise<{ cardIds: string[]; messageIds: string[] }> {
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, code: heartbeatRuns.errorCode, cardId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'interactionId'`,
    context: sql<Record<string, unknown>>`jsonb_build_object('wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds', 'carried', ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds')` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`,
      sql`${heartbeatRuns.responsibleUserId} is not distinct from ${input.personId}`,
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
    inArray(sql`${issueThreadInteractions.id}::text`, [...failed]),
    input.personId ? eq(issueThreadInteractions.resolvedByUserId, input.personId) : isNotNull(issueThreadInteractions.resolvedByUserId),
    sql`not ${consumedInteractionResponseExists(input.companyId, input.issueId)}`,
    // A rejected question is a skip, not an answer the next turn can bring.
    or(and(eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered")),
      and(inArray(issueThreadInteractions.kind, ["request_confirmation", "request_checkbox_confirmation"]),
        inArray(issueThreadInteractions.status, ["accepted", "rejected"]))),
    sql`${issueThreadInteractions.payload}->'toolAction' is null`,
    // One whose second start waits in line comes with that (fallen-card-answer.fork.ts, answersOnTheWay).
    sql`not exists (select 1 from ${agentWakeupRequests} again where again.company_id = ${input.companyId} and again.idempotency_key = 'question-response:' || ${issueThreadInteractions.id}::text
      and again.status = 'deferred_issue_execution' and again.run_id is null and again.payload ? 'answerRetryOfRunId')`,
    sql`not exists (select 1 from issue_comments boundary where boundary.company_id = ${issues.companyId} and boundary.id = ${issues.conversationBoundaryCommentId}
      and boundary.created_at >= ${issueThreadInteractions.createdAt})`)).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id);
  return { cardIds: cards.map(card => card.id), messageIds: messages.size ? await unansweredHandedInputs(db, input.companyId, input.issueId, [...messages]) : [] };
}

/** Ours: the cards that other people than this run's person answered, and whose answer no turn has brought yet. The task's history leaves them out of
 * this run, or it would act on them with its own person's access. They come with their giver's next turn. */
export async function answersOwedToOthers(db: Db, run: { companyId: string; issueId: string; agentId: string; runId: string }, givers: Iterable<string>): Promise<Set<string>> {
  const owed = new Set<string>(), others = new Set(givers);
  if (!others.size) return owed;
  const [own] = await db.select({ person: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)));
  for (const personId of others) if (own && personId !== own.person) for (const id of (await answersNotBrought(db, { ...run, personId })).cardIds) owed.add(id);
  return owed;
}

/** Ours: in a turn's text, this leaves the answer to the turn after it. Such a turn has read the answer, but doesn't act on it. */
export const ANSWER_COMES_NEXT = "The answer comes to you by itself in the next turn.";

/**
 * Ours: whether the text that this run's model was given told it to leave an answer given at that time to the turn after it (answersOnTheWay). Then its
 * look at the card, and its next words, don't take the answer up. An answer given after that text wasn't meant: what the run has read of it and replied
 * to counts as before.
 */
export function toldToLeaveAnswer(companyId: string, runId: SQL, resolvedAt: SQL) {
  return sql<boolean>`EXISTS (SELECT 1 FROM heartbeat_run_events told_turn WHERE told_turn.company_id = ${companyId} AND told_turn.run_id = ${runId}
    AND told_turn.event_type = 'turn.submitted' AND told_turn.created_at >= ${resolvedAt}
    AND strpos(told_turn.payload #>> '{prpEvent,payload,text}', ${ANSWER_COMES_NEXT}) > 0)`;
}

/**
 * Ours: said to a turn that starts while a person's answer to a card waits behind it for a turn of its own. Without it the agent only knows that it has
 * asked, and can write that nobody has answered. The answer itself stays with its own turn, so it is told once.
 * Not one that a Stop holds: it gets no turn of its own. It comes with its author's next message, and until then the agent isn't told of it.
 */
export async function answersOnTheWay(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string }): Promise<string | null> {
  const cards = await db.select({ title: issueThreadInteractions.title }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
    isNotNull(issueThreadInteractions.resolvedByUserId), inArray(issueThreadInteractions.status, ["answered", "accepted", "rejected"]),
    sql`exists (select 1 from ${agentWakeupRequests} waiting where waiting.company_id = ${input.companyId} and waiting.agent_id = ${input.agentId}
      and waiting.status in ('deferred_issue_execution', 'queued') and waiting.payload->>'interactionId' = ${issueThreadInteractions.id}::text
      and waiting.payload#>>'{executionWait,reason}' is distinct from ${PERSON_STOP_ANSWER_HOLD})`,
  )).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id).limit(5);
  if (!cards.length) return null;
  const names = cards.map(card => JSON.stringify((card.title ?? "").trim().slice(0, 200) || "untitled")).join(", ");
  return `Paperclip note, not from the person: they have already answered ${cards.length > 1 ? "these cards" : "this card"} of yours: ${names}. `
    + `${ANSWER_COMES_NEXT} ` + "Don't write that it is still open, don't ask it again, and leave what depends on it to that turn.";
}
