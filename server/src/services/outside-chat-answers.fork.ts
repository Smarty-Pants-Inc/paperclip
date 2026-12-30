import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, issueThreadInteractions, type Db } from "@paperclipai/db";
import { PAGE_MARK } from "./question-answer-mark.fork.js";

/** Named in full: in a select list Drizzle leaves the table's name out, and inside these subqueries the column would be another table's. */
const CARD = { id: sql.raw("issue_thread_interactions.id"), companyId: sql.raw("issue_thread_interactions.company_id"), issueId: sql.raw("issue_thread_interactions.issue_id"),
  sourceRunId: sql.raw("issue_thread_interactions.source_run_id"), createdAt: sql.raw("issue_thread_interactions.created_at") };

/**
 * Ours: the one place that says when a person's answer to a card isn't let into a turn at work, because an outside chat (such as Slack, or a voice call) has to do with it. The
 * answer's delivery (question-response-delivery.ts) then cancels the turn that asked and starts one of its own, so that two replies don't mix. A turn that would
 * be cut off that way ends at its question instead (answer-first-cards.fork.ts), and both ask here. Four reasons:
 * 1. the turn that asked came from an outside chat;
 * 2. the card was published into one, whoever started the turn (that is saved together with the card, so it is known as soon as the card is);
 * 3. another live run of the agent on this task came from one;
 * 4. a live run on the task goes back to an answer to a card that was published into one.
 * Over issue_thread_interactions. `live` says which runs, named `live`, count for 3 and 4.
 */
function outsideChatReasons(live: SQL) {
  const card = CARD;
  return sql`(exists (select 1 from chat_publications shown where shown.company_id = ${card.companyId} and shown.issue_id = ${card.issueId}
      and shown.payload->>'interactionId' = ${card.id}::text)
    or exists (select 1 from ${heartbeatRuns} asking where asking.id = ${card.sourceRunId} and asking.company_id = ${card.companyId} and ${cameFromOutside("asking")})
    or exists (select 1 from ${heartbeatRuns} live where live.company_id = ${card.companyId} and ${live} and (${cameFromOutside("live")}
      or exists (select 1 from chat_publications shown where shown.company_id = ${card.companyId} and shown.issue_id = ${card.issueId}
        and shown.state in ('published', 'streaming', 'delivery_unknown')
        and (shown.payload->>'interactionId' = btrim(live.context_snapshot->>'interactionId') or exists (select 1 from issue_question_response_deliveries brought
          where brought.company_id = ${card.companyId} and brought.target_run_id = live.id and brought.status in ('delivering', 'delivered', 'fallback_queued')
            and brought.interaction_id::text = shown.payload->>'interactionId'))))))`;
}

const cameFromOutside = (run: "asking" | "live" | "bringing") => sql.raw(`(btrim(${run}.context_snapshot->>'source') like 'chat:%' or btrim(${run}.context_snapshot->>'source') = 'external_chat.interaction.resolve')`);

type Caller = { type?: string; source?: string; userId?: string | null; sessionId?: string | null; runId?: string | null; supportSession?: boolean };

/** A person who is signed in here and answers on the page. Everything else is no: a key, a sign-in from elsewhere, a support login, a request that names a run, and a server without sign-in. */
export const signedInOnPage = (caller: Caller) =>
  caller.type === "board" && caller.source === "session" && Boolean(caller.userId) && Boolean(caller.sessionId) && !caller.runId && !caller.supportSession;

/** Saved with the answer, in one write. No request can bring it: the payload's schema drops it, as it does the question's own mark (question-answer-mark.fork.ts). */
export const pageAnswerMark = (actor: { answeredOnPage?: boolean; userId?: string | null; agentId?: string | null; runId?: string | null }): Record<string, true> =>
  actor.answeredOnPage === true && actor.userId && !actor.agentId && !actor.runId ? { [PAGE_MARK]: true } : {};

/**
 * Whether the answer stays here: a turn that was started here had asked, and a person who is signed in here answered on the page. Then its turn is an ordinary
 * one of this task. It used to be started as the outside chat's, which needs the proof of a message there (external-chat-question-response.ts); there is none, so
 * it was refused and the answer was lost. Everything that isn't known for certain stays under that proof: an answer from outside, by a key or from an earlier
 * version of the server, and one whose asking turn came from outside, goes on for an answer from there, or can't be read.
 */
export function answeredHere() {
  const card = CARD;
  return sql`(coalesce(issue_thread_interactions.payload->${sql.raw(`'${PAGE_MARK}'`)} = 'true'::jsonb, false)
    and issue_thread_interactions.resolved_by_user_id is not null and issue_thread_interactions.resolved_by_agent_id is null and issue_thread_interactions.resolved_by_run_id is null
    and exists (select 1 from ${heartbeatRuns} asking where asking.id = ${card.sourceRunId} and asking.company_id = ${card.companyId}
      and coalesce(btrim(asking.context_snapshot->>'source'), '') <> '' and not ${cameFromOutside("asking")}
      and asking.context_snapshot->'externalChatContinuation' is distinct from 'true'::jsonb and not (asking.context_snapshot ? 'paperclipExternalChatQuestionResponse')))`;
}

/**
 * An answer that stays here isn't brought by a turn of the outside chat, though that turn can see it: in the task's history, by a look at its cards, or because
 * the same person writes there after a Stop has held the answer. Its reply goes out, and the answer would be crossed off. So the person outside gets the reply to
 * what they wrote, and the answer keeps a turn of its own. Over issue_thread_interactions; `run` is the id of the turn that would count.
 */
export const mayBeBroughtBy = (run: SQL) => sql`not (${answeredHere()} and exists (select 1 from ${heartbeatRuns} bringing where bringing.id = ${run}
  and bringing.company_id = issue_thread_interactions.company_id and (${cameFromOutside("bringing")} or bringing.context_snapshot->'externalChatContinuation' = 'true'::jsonb)))`;

/** For the delivery of an answer, with the live runs that it has read: does an outside chat have to do with it, and does the answer stay here all the same? */
export async function outsideChatOfAnswer(db: Pick<Db, "select">, card: { id: string; companyId: string }, liveRunIds: readonly string[]): Promise<{ meets: boolean; staysHere: boolean }> {
  const live = liveRunIds.length ? inArray(sql`live.id`, [...liveRunIds]) : sql`false`;
  const [row] = await db.select({ meets: sql<boolean>`${outsideChatReasons(live)}`, here: sql<boolean>`${answeredHere()}` }).from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.id, card.id), eq(issueThreadInteractions.companyId, card.companyId)));
  return { meets: row?.meets === true, staysHere: row?.meets === true && row.here === true };
}

/**
 * What the delivery writes into the wake and the run of an answer that stays here. Two places read it, so that nothing of it goes out: the answer isn't put into
 * a turn at work, which can be the outside chat's (chatAnswerGoesAsNextTurn), and the words of its turn, and of those that go on from it, aren't sent to the
 * chat where the question was published (resolveChatOriginPublicationBindings; there the answer itself is asked as well, for another turn here can take it along).
 */
export const STAYS_HERE = "answerStaysHere";
export const answerStaysHere = (saved: Record<string, unknown> | null | undefined) => saved?.[STAYS_HERE] === true;

/**
 * For the turn that asks: what is known when it asks. Only runs that were there before the card count, so a turn that has been told that it goes on isn't ended
 * at a later step because another run comes up from outside meanwhile. If one does, the answer can still cut the turn off, and the next one is told
 * (answersMaybeUsed). A run that can't be read counts as one from outside.
 */
export function askedWithOutsideChatCondition() {
  const card = CARD;
  const task = (run: string) => sql.raw(`coalesce(nullif(btrim(${run}.context_snapshot->>'issueId'), ''), nullif(btrim(${run}.context_snapshot->>'taskId'), ''))`);
  return sql`(not exists (select 1 from ${heartbeatRuns} asking where asking.id = ${card.sourceRunId} and asking.company_id = ${card.companyId} and asking.context_snapshot is not null)
    or coalesce(${outsideChatReasons(sql`live.status in ('queued', 'running', 'scheduled_retry')
      and live.agent_id = (select task.assignee_agent_id from issues task where task.id = ${card.issueId} and task.company_id = ${card.companyId})
      and live.created_at <= ${card.createdAt} and ${task("live")} = ${card.issueId}::text`)}, true))`;
}
