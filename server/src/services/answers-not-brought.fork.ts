import { and, desc, eq, inArray, isNotNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { PERSON_STOP_ANSWER_HOLD } from "../lib/person-stop-answer-hold.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { unansweredHandedInputs } from "./conversation-owed-input.js";
import { consumedInteractionResponseExists } from "./interaction-response-consumption.js";
import { mayBeBroughtBy } from "./outside-chat-answers.fork.js";
import { readProviderAttemptOutcome } from "./native-runtime/provider-attempt-outcome.js";

/**
 * Ours: the cards whose answer (or yes, or no) a person gave and no turn has brought to the agent yet, because the run that carried it failed
 * before the provider began. A server that dies leaves the chat's session in an unclear state, and the first start on another server is refused.
 * A person's messages come again after such a start. Their answer to a card does only here: every later turn of the task looks, whatever it
 * was started by. Only runs since the last turn that worked count, and no card from before the conversation was started anew.
 * `ownTurnCardIds`: the ones that this turn may not bring, because they stay here and its words go to an outside chat (outside-chat-answers.fork.ts).
 */
export async function answersNotBrought(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string }): Promise<{ cardIds: string[]; messageIds: string[]; ownTurnCardIds: string[] }> {
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, code: heartbeatRuns.errorCode, cardId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'interactionId'`,
    context: sql<Record<string, unknown>>`jsonb_build_object('wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds', 'carried', ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds')` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`,
      sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select own.created_at, own.id from heartbeat_runs own where own.company_id = ${input.companyId}::uuid and own.id = ${input.runId}::uuid)`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(20);
  const failed = new Map<string, string[]>();
  for (const run of runs) {
    if (run.id === input.runId) continue;
    if (!["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)) break;
    if (await readProviderAttemptOutcome(db, { companyId: input.companyId, runId: run.id, sinceSeq: 0 }) !== "provider_not_started") break;
    // A run that did not start because the person had parked the task counts as well: their answer goes on when the task does.
    if (!run.cardId || (run.status === "cancelled" && run.code !== "issue_not_in_progress")) continue;
    // What the card held was read in the turn that asked. It stays that turn's input, which the next reply answers.
    failed.set(run.cardId, [...failed.get(run.cardId) ?? [], ...queuedCommentIdsFromRunContext(run.context), ...queuedCommentIdsFromRunContext({ wakeCommentIds: run.context.carried })]);
  }
  if (!failed.size) return { cardIds: [], messageIds: [], ownTurnCardIds: [] };
  const cards = await db.select({ id: issueThreadInteractions.id, here: sql<boolean>`${mayBeBroughtBy(sql`${input.runId}::uuid`)}` }).from(issueThreadInteractions).innerJoin(issues, eq(issues.id, issueThreadInteractions.issueId)).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
    inArray(sql`${issueThreadInteractions.id}::text`, [...failed.keys()]), isNotNull(issueThreadInteractions.resolvedByUserId),
    // A rejected question is a skip, not an answer the next turn can bring.
    or(and(eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered")),
      and(inArray(issueThreadInteractions.kind, ["request_confirmation", "request_checkbox_confirmation"]),
        inArray(issueThreadInteractions.status, ["accepted", "rejected"]))),
    sql`${issueThreadInteractions.payload}->'toolAction' is null`,
    sql`not exists (select 1 from issue_comments boundary where boundary.company_id = ${issues.companyId} and boundary.id = ${issues.conversationBoundaryCommentId}
      and boundary.created_at >= ${issueThreadInteractions.createdAt})`)).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id);
  const ownTurnCardIds = cards.filter(card => !card.here).map(card => card.id);
  const messages = [...new Set([...failed].flatMap(([cardId, ids]) => ownTurnCardIds.includes(cardId) ? [] : ids))];
  return { cardIds: cards.filter(card => card.here).map(card => card.id), messageIds: messages.length ? await unansweredHandedInputs(db, input.companyId, input.issueId, messages) : [], ownTurnCardIds };
}

/**
 * Ours: said to a turn that starts while a person's answer to a card waits behind it for a turn of its own. Without it the agent only knows that it has
 * asked, and can write that nobody has answered. The answer itself stays with its own turn, so it is told once.
 * Not one that a Stop holds: it gets no turn of its own. It comes with its author's next message, and until then the agent isn't told of it.
 */
export async function answersOnTheWay(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string }) {
  const cards = await db.select({ id: issueThreadInteractions.id, title: issueThreadInteractions.title }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
    isNotNull(issueThreadInteractions.resolvedByUserId), inArray(issueThreadInteractions.status, ["answered", "accepted", "rejected"]),
    sql`exists (select 1 from ${agentWakeupRequests} waiting where waiting.company_id = ${input.companyId} and waiting.agent_id = ${input.agentId}
      and waiting.status in ('deferred_issue_execution', 'queued') and waiting.payload->>'interactionId' = ${issueThreadInteractions.id}::text
      and waiting.payload#>>'{executionWait,reason}' is distinct from ${PERSON_STOP_ANSWER_HOLD})`,
    // A previous turn may have read and answered it before its queued wake was retired.
    sql`not ${consumedInteractionResponseExists(input.companyId, input.issueId)}`,
  )).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id);
  if (!cards.length) return null;
  // Bound the notice, not the set of answers this turn must leave for later.
  const names = cards.slice(0, 5).map(card => JSON.stringify((card.title ?? "").trim().slice(0, 200) || "untitled"));
  if (cards.length > names.length) names.push(`and ${cards.length - names.length} more`);
  const note = `Paperclip note, not from the person: they have already answered ${cards.length > 1 ? "these cards" : "this card"} of yours: ${names.join(", ")}. `
    + "The answer comes to you by itself in the next turn. Don't write that it is still open, don't ask it again, and leave what depends on it to that turn.";
  return { note, cardIds: cards.map(card => card.id) };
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
