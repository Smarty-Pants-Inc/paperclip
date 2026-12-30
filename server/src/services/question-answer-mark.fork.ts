import { and, eq, inArray, sql } from "drizzle-orm";
import { agents, issueThreadInteractions, type Db } from "@paperclipai/db";
import { hasGovernedPayload, listedForPersonCondition, ordinaryQuestionCondition } from "./issue-question-context.js";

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

export const hasMark = (payload: unknown) => Object.keys(markOf(payload)).length > 0;

/** A stored payload as its maker sent it and as it's handed out: without the server's own marks. For every comparison of the stored one with either. */
export function withoutMarks(payload: unknown): unknown {
  if (!payload || typeof payload !== "object" || Array.isArray(payload) || !(MARK in payload || PAGE_MARK in payload)) return payload;
  const { [MARK]: _mark, [PAGE_MARK]: _page, ...rest } = payload as Record<string, unknown>;
  return rest;
}

/** On a finished task, an answer to this question would start a turn: it has the mark, and the task is still with the agent that asked. */
export const answerWouldStartTurn = (card: { payload: unknown; createdByAgentId: string | null }, assigneeAgentId: string | null) =>
  card.createdByAgentId !== null && card.createdByAgentId === assigneeAgentId && Object.keys(markOf(card.payload)).length > 0;

/** The agents that asked these questions and are retired now. Their finished tasks stay with them, but nobody can give them work. It reads nothing without a marked question. */
export async function retiredAskers(db: Pick<Db, "select">, questions: ReadonlyArray<{ payload: unknown; createdByAgentId: string | null }>): Promise<ReadonlySet<string>> {
  const askers = [...new Set(questions.flatMap(question => question.createdByAgentId && hasMark(question.payload) ? [question.createdByAgentId] : []))];
  return new Set(askers.length ? (await db.select({ id: agents.id }).from(agents).where(and(inArray(agents.id, askers), eq(agents.status, "terminated")))).map(agent => agent.id) : []);
}

/** The question that an agent left open on its finished task still waits for a person: its answer would start a turn, and its agent isn't retired. The Inbox asks the same in listedInInboxCondition. */
export const stillWaitsOnFinishedTask = (card: { payload: unknown; createdByAgentId: string | null }, assigneeAgentId: string | null, retired: ReadonlySet<string>) =>
  answerWouldStartTurn(card, assigneeAgentId) && !retired.has(card.createdByAgentId!);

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

/**
 * Over issue_thread_interactions: what a person's Inbox lists. On a finished task, a question with the mark is still a decision its agent needs: it's listed as
 * long as it waits there (stillWaitsOnFinishedTask) and nobody has dismissed it, also after a person's comment. Once the task belongs to somebody else, or its
 * agent is retired, it isn't. Everything else follows listedForPersonCondition.
 */
export function listedInInboxCondition() {
  const finished = (withItsAgent = "") => sql.raw(`exists (select 1 from issues finished where finished.id = issue_thread_interactions.issue_id
    and finished.company_id = issue_thread_interactions.company_id and finished.status = 'done' ${withItsAgent})`);
  return sql<boolean>`(case when ${answerStartsTurnCondition()} and ${finished()}
    then ${issueThreadInteractions.dismissedAt} is null and ${finished(`and finished.assignee_agent_id = issue_thread_interactions.created_by_agent_id
      and not exists (select 1 from agents retired where retired.id = finished.assignee_agent_id and retired.status = 'terminated')`)}
    else ${listedForPersonCondition()} end)`;
}
