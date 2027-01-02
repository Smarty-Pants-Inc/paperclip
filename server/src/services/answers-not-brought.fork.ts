import { and, desc, eq, inArray, isNotNull, ne, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueThreadInteractions, type Db } from "@paperclipai/db";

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
 * Not one that a Stop holds: its wake is cancelled (holdStoppedAnswers). It comes with its author's next message, and until then the agent isn't told of it.
 */
export async function answersOnTheWay(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string }): Promise<string | null> {
  const cards = await db.select({ title: issueThreadInteractions.title }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
    isNotNull(issueThreadInteractions.resolvedByUserId), inArray(issueThreadInteractions.status, ["answered", "accepted", "rejected"]),
    sql`exists (select 1 from ${agentWakeupRequests} waiting where waiting.company_id = ${input.companyId} and waiting.agent_id = ${input.agentId}
      and waiting.payload#>>'{executionWait,reason}' is distinct from 'person_stop_answer'
      and waiting.status in ('deferred_issue_execution', 'queued') and waiting.payload->>'interactionId' = ${issueThreadInteractions.id}::text)`,
  )).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id).limit(5);
  if (!cards.length) return null;
  const names = cards.map(card => JSON.stringify((card.title ?? "").trim().slice(0, 200) || "untitled")).join(", ");
  return `Paperclip note, not from the person: they have already answered ${cards.length > 1 ? "these cards" : "this card"} of yours: ${names}. `
    + `${ANSWER_COMES_NEXT} ` + "Don't write that it is still open, don't ask it again, and leave what depends on it to that turn.";
}

/**
 * Ours: said to the turn that brings an answer which the person gave while the turn that asked was still at work. That turn can have seen the answer and
 * acted on it; nothing in the records says so for certain, so the answer comes in a turn of its own all the same (queued-interaction-response.ts).
 * Where an outside chat has to do with the answer, its delivery has cut the turn that asked off at that moment (outside-chat-answers.fork.ts): said as well.
 */
export async function answersMaybeUsed(db: Pick<Db, "select">, input: { companyId: string; issueId: string; runId: string; cardIds: string[] }): Promise<string | null> {
  if (!input.cardIds.length) return null;
  const cards = await db.select({ title: issueThreadInteractions.title, cut: sql<boolean>`${heartbeatRuns.errorCode} is not distinct from 'external_chat_continuation'` }).from(issueThreadInteractions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, issueThreadInteractions.sourceRunId), eq(heartbeatRuns.companyId, issueThreadInteractions.companyId)))
    .where(and(eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), inArray(issueThreadInteractions.id, input.cardIds),
      eq(issueThreadInteractions.kind, "ask_user_questions"), ne(heartbeatRuns.id, input.runId), sql`${heartbeatRuns.finishedAt} > ${issueThreadInteractions.resolvedAt}`))
    .orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id).limit(5);
  if (!cards.length) return null;
  const names = cards.map(card => JSON.stringify((card.title ?? "").trim().slice(0, 200) || "untitled")).join(", ");
  if (cards.some(card => card.cut)) return `Paperclip note, not from the person: they answered ${names} while your turn that asked was still at work, and Paperclip stopped that turn there, because an outside chat `
    + "is connected with this work. Steps after the question may be missing or half done. Look at what that turn did before you go on: do what is missing, then what depends on the answer, and nothing twice.";
  return `Paperclip note, not from the person: they answered ${names} while your turn that asked was still at work, so that turn may have used the answer already. `
    + "Look at what it did and said. What it has done with the answer, don't do again; if it has also told the person, one short line is enough now. Whatever it left open, do now.";
}

/**
 * Ours: the question that this run asked and that a person has answered since, while the answer still waits for a turn of its own. The run may end on it as
 * on an open question: nothing else has to start for the task, and nobody has to ask the agent once more how its turn ended.
 */
export async function ownAnswerOnTheWay(db: Pick<Db, "select">, input: { companyId: string; issueId: string; runId: string }): Promise<{ id: string; title: string | null; summary: string | null } | null> {
  const [card] = await db.select({ id: issueThreadInteractions.id, title: issueThreadInteractions.title, summary: issueThreadInteractions.summary }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.sourceRunId, input.runId),
    eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered"), isNotNull(issueThreadInteractions.resolvedByUserId),
    // Its delivery is still to be made, or its wake waits for this run's end. An answer by the one-line route has only the wake.
    or(sql`exists (select 1 from issue_question_response_deliveries delivery where delivery.company_id = ${input.companyId} and delivery.interaction_id = ${issueThreadInteractions.id}
      and delivery.status in ('pending', 'delivering'))`, sql`exists (select 1 from ${agentWakeupRequests} waiting where waiting.company_id = ${input.companyId}
      and waiting.idempotency_key in ('question-response:' || ${issueThreadInteractions.id}::text, 'interaction:' || ${issueThreadInteractions.id}::text || ':answered')
      and waiting.status in ('deferred_issue_execution', 'queued'))`),
  )).orderBy(desc(issueThreadInteractions.createdAt), desc(issueThreadInteractions.id)).limit(1);
  return card ?? null;
}
