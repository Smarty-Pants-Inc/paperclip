import { and, eq, sql } from "drizzle-orm";
import { issueThreadInteractions } from "@paperclipai/db";
import { hasGovernedPayload, ordinaryQuestionCondition } from "./issue-question-context.js";

/**
 * Ours: an agent goes on after its question, so it can finish its task while the question is open. The answer to such a question starts a turn, also on a
 * finished task (question-answer-reopens.fork.ts). Upstream keeps the answer there as history only, and for every question asked before this rule that
 * stays so: people tidy up old tasks. The two are told apart by this mark, which only the server writes, when the question is made. Neither a page nor an
 * agent's list of cards shows it, and no request can bring it: the payload's schema drops it.
 */
const MARK = "answerStartsTurn";
/** The other mark: a person who is signed in here answered on the page (outside-chat-answers.fork.ts). It's written together with the answer. */
export const PAGE_MARK = "answeredOnPage";

type Card = { kind: string; payload: unknown; continuationPolicy: string };
type Actor = { agentId?: string | null; userId?: string | null };

/** The payload to store for a new card: an agent's own ordinary question gets the mark, any other card stays as it is. */
export function payloadOfNewCard<C extends Card>(card: C, actor: Actor): C["payload"] {
  return card.kind === "ask_user_questions" && actor.agentId && card.continuationPolicy !== "none" && !hasGovernedPayload(card.payload)
    ? { ...card.payload as object, [MARK]: true } : card.payload;
}

/** The mark of a stored card, to be kept when its payload is written again. */
export const markOf = (payload: unknown): Record<string, true> =>
  payload && typeof payload === "object" && (payload as Record<string, unknown>)[MARK] === true ? { [MARK]: true } : {};

/** A stored payload as its maker sent it and as it's handed out: without the server's own marks. For every comparison of the stored one with either. */
export function withoutMarks(payload: unknown): unknown {
  if (!payload || typeof payload !== "object" || Array.isArray(payload) || !(MARK in payload || PAGE_MARK in payload)) return payload;
  const { [MARK]: _mark, [PAGE_MARK]: _page, ...rest } = payload as Record<string, unknown>;
  return rest;
}

/** On a finished task, an answer to this question would start a turn: it has the mark, and the task is still with the agent that asked. */
export const answerWouldStartTurn = (card: { payload: unknown; createdByAgentId: string | null }, assigneeAgentId: string | null) =>
  card.createdByAgentId !== null && card.createdByAgentId === assigneeAgentId && Object.keys(markOf(card.payload)).length > 0;

/** A person has given that answer. */
export const personsAnswerStartsTurn = (card: { payload: unknown; createdByAgentId: string | null; resolvedByUserId: string | null }, assigneeAgentId: string | null) =>
  Boolean(card.resolvedByUserId) && answerWouldStartTurn(card, assigneeAgentId);

/** Over issue_thread_interactions: a question whose answer starts a turn on a finished task as well. */
export const answerStartsTurnCondition = () => and(ordinaryQuestionCondition(), sql`coalesce(${issueThreadInteractions.payload}->${sql.raw(`'${MARK}'`)} = 'true'::jsonb, false)`)!;

/** The same, when a task is set to done: a person or another agent who closes it takes the question with it, as before. The agent itself doesn't. */
export function staysOpenOnDone(closedBy: Actor) {
  if (closedBy.userId) return sql`false`;
  return and(answerStartsTurnCondition(), closedBy.agentId ? eq(issueThreadInteractions.createdByAgentId, closedBy.agentId) : undefined)!;
}
