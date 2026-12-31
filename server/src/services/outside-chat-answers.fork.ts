import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { chatActions, heartbeatRuns, issueThreadInteractions, type Db } from "@paperclipai/db";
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

/** The runs in the queries of this file. Their names, and the keys below, are fixed words of this file and never input. */
type Run = "asking" | "live" | "bringing" | "retried";
/** What a run saved about its own start. */
const saved = (run: Run) => `${run}.context_snapshot`;
const cameFromOutside = (run: Run) => sql.raw(`coalesce(btrim(${saved(run)}->>'source') like 'chat:%' or btrim(${saved(run)}->>'source') = 'external_chat.interaction.resolve', false)`);
/** The comments that a run was started with, as the resolver of its publications reads them (readChatWakeCommentIds in issues.ts). */
const commentsOf = (run: Run) => `array(select jsonb_array_elements_text(case when jsonb_typeof(${saved(run)}->'wakeCommentIds') = 'array' then ${saved(run)}->'wakeCommentIds' else '[]'::jsonb end)
  union select ${saved(run)}->>'wakeCommentId' union select ${saved(run)}->>'commentId')`;

/** A saved id as a uuid, so that the look-up can take the table's index; null where it isn't one. */
const asId = (text: string) => `case when ${text} ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' then (${text})::uuid end`;

/**
 * The server's own reasons to start a turn that save no `source`, and that nobody outside can have asked for. A turn from an email saves no source either. So
 * a turn without one counts as started here only by one of these, by an answer over the one-line route (every other answer saves its source), or because a person or
 * an agent pressed something here (`triggeredBy`).
 */
const REASONS_HERE = ["issue_assigned", "issue_handed_off", "issue_reopened", "issue_unblock_requested", "scheduled_monitor", "chat_task_completed", "goal_control"];

/**
 * Whether a run was started here for certain. If it saved no source, two more things have to hold. No message from outside may have come with it: a person can
 * press "answer now" on an email that waits. And if it is the Retry of an earlier run, that one must have been started here.
 */
function startedHere(run: "asking" | "retried"): SQL {
  const of = sql.raw(saved(run)), earlier = sql.raw(`${saved(run)}->>'previousRunId'`);
  const byUs = sql.raw(`coalesce(${saved(run)}->>'triggeredBy' in ('board', 'agent') or ${saved(run)}->>'wakeReason' in (${REASONS_HERE.map(reason => `'${reason}'`).join(", ")}), false) or ${saved(run)} ? 'interactionId'`);
  const messageFromOutside = sql.raw(`(${saved(run)} ? 'emailEndpointId' or exists (select 1 from chat_message_links came where came.company_id = ${run}.company_id
    and came.direction = 'inbound' and came.comment_id = any(array(select ${asId("named.id")} from unnest(${commentsOf(run)}) named(id)))))`);
  const earlierWasHere = run === "retried" ? sql`false` : sql`exists (select 1 from ${heartbeatRuns} retried where retried.company_id = asking.company_id
    and retried.id = ${sql.raw(asId(`${saved(run)}->>'previousRunId'`))} and ${startedHere("retried")})`;
  return sql`(not ${cameFromOutside(run)} and ${of}->'externalChatContinuation' is distinct from 'true'::jsonb and not (${of} ? 'paperclipExternalChatQuestionResponse')
    and (coalesce(btrim(${of}->>'source'), '') <> '' or ((${byUs}) and not ${messageFromOutside} and (${earlier} is null or ${earlierWasHere}))))`;
}

/**
 * What the delivery writes into the wake and the run of an answer that stays here (answeredHere). It's read where something of it could go out:
 * - the answer isn't put into a turn at work, which can be the outside chat's (chatAnswerGoesAsNextTurn);
 * - the words of its turn, and of those that go on from it, aren't sent to an outside chat (resolveChatOriginPublicationBindings; there the answer itself is asked
 *   as well, for another turn here can take it along);
 * - a person's comment that is shown there isn't put into its turn (findAutomaticSteeringHead, deferredWakeJoinsFirstTurn), for the reply to it would stay here.
 */
export const STAYS_HERE = "answerStaysHere";
export const answerStaysHere = (context: Record<string, unknown> | null | undefined) => context?.[STAYS_HERE] === true;

/**
 * The sources of a run that goes on from an earlier one, or from a card. Its words go where that one's went (resolveChatOriginPublicationBindings goes back step by
 * step), and its own record doesn't say where. An answer's own turn isn't among them: that one says it (STAYS_HERE, or externalChatContinuation).
 */
const GOES_ON = ["native_status_decision", "issue.monitor", "tool_action_review", "connection_intent.resolved",
  ...["accept", "reject", "verdicts", "decision", "cancel", "withdraw"].map(how => `issue.interaction.${how}`)];

/**
 * Whether what a run says goes to an outside chat, or can go there:
 * - it came from there;
 * - a person who has linked their account there wrote on the page: then their words, and the reply to them, are shown there as well (slack-board-messages.ts);
 * - an outside chat is connected with the task, and the run goes on from another one. That isn't followed back here: at worst, an answer gets a turn of its own
 *   that it could have done without.
 * The turn of an answer that stays here names the comment of the turn that asked, too, and says nothing there all the same.
 * (The order in the look-up of a shown comment is the index's own. Without it PostgreSQL can choose to read the whole table.)
 */
const speaksOutside = (run: "bringing") => sql`(${cameFromOutside(run)} or ${sql.raw(`${saved(run)}->'externalChatContinuation' = 'true'::jsonb
  or (${saved(run)}->'${STAYS_HERE}' is distinct from 'true'::jsonb and (exists (select 1 from unnest(${commentsOf(run)}) named(id) cross join lateral (select shown.id from chat_actions shown
      where shown.company_id = ${run}.company_id and shown.kind = 'slack_board_message' and shown.payload->>'commentId' = named.id order by shown.created_at limit 1) first_shown)
    or (coalesce(${saved(run)}->>'source' in (${GOES_ON.map(source => `'${source}'`).join(", ")}), false) and exists (select 1 from chat_conversations connected
      where connected.company_id = ${run}.company_id and connected.issue_id = issue_thread_interactions.issue_id))))`)})`;

/** Whether one of these comments was written on the page and is shown in an outside chat as well. */
export async function shownOutside(db: Pick<Db, "select">, companyId: string, commentIds: string[]) {
  if (!commentIds.length) return false;
  return (await db.select({ id: chatActions.id }).from(chatActions).where(and(eq(chatActions.companyId, companyId), eq(chatActions.kind, "slack_board_message"),
    inArray(sql`${chatActions.payload}->>'commentId'`, commentIds))).limit(1)).length > 0;
}

type Caller = { type?: string; source?: string; userId?: string | null; sessionId?: string | null; runId?: string | null; supportSession?: boolean };

/**
 * A person who is signed in and answers on the page: here, or through Paperclip Cloud, which vouches for them with each request. Everything else is no: a key, a
 * support login, a request that names a run, and a server without sign-in.
 */
export const signedInOnPage = (caller: Caller) => caller.type === "board" && Boolean(caller.userId) && !caller.runId && !caller.supportSession
  && (caller.source === "cloud_tenant" || (caller.source === "session" && Boolean(caller.sessionId)));

/** Saved with the answer, in one write. No request can bring it: the payload's schema drops it, as it does the question's own mark (question-answer-mark.fork.ts). */
export const pageAnswerMark = (actor: { answeredOnPage?: boolean; userId?: string | null; agentId?: string | null; runId?: string | null }): Record<string, true> =>
  actor.answeredOnPage === true && actor.userId && !actor.agentId && !actor.runId ? { [PAGE_MARK]: true } : {};

/**
 * Whether the answer stays here: a turn that was started here had asked, and a person who is signed in here answered on the page. Then its turn is an ordinary
 * one of this task. It used to be started as the outside chat's, which needs the proof of a message there (external-chat-question-response.ts); there is none, so
 * it was refused and the answer was lost. Everything that isn't known for certain stays under that proof: an answer from outside, by a key or from an earlier
 * version of the server, and one whose asking turn came from outside, goes on for an answer from there, doesn't say where it came from, or can't be read.
 */
export function answeredHere() {
  const card = CARD;
  return sql`(coalesce(issue_thread_interactions.payload->${sql.raw(`'${PAGE_MARK}'`)} = 'true'::jsonb, false)
    and issue_thread_interactions.resolved_by_user_id is not null and issue_thread_interactions.resolved_by_agent_id is null and issue_thread_interactions.resolved_by_run_id is null
    and exists (select 1 from ${heartbeatRuns} asking where asking.id = ${card.sourceRunId} and asking.company_id = ${card.companyId}
      and ${startedHere("asking")}))`;
}

/**
 * An answer that stays here isn't brought by a turn whose words go to the outside chat, though that turn can see it: in the task's history, by a look at its
 * cards, or because its person writes after a Stop has held the answer. Its reply goes out, and the answer would be crossed off. So that person gets the reply to
 * what they wrote, and the answer has a turn of its own. Over issue_thread_interactions; `run` is the id of the turn that would count.
 */
export const mayBeBroughtBy = (run: SQL) => sql`not (${answeredHere()} and exists (select 1 from ${heartbeatRuns} bringing where bringing.id = ${run}
  and bringing.company_id = issue_thread_interactions.company_id and ${speaksOutside("bringing")}))`;

/** For the delivery of an answer, with the live runs that it has read: does an outside chat have to do with it, and does the answer stay here all the same? */
export async function outsideChatOfAnswer(db: Pick<Db, "select">, card: { id: string; companyId: string }, liveRunIds: readonly string[]): Promise<{ meets: boolean; staysHere: boolean }> {
  const live = liveRunIds.length ? inArray(sql`live.id`, [...liveRunIds]) : sql`false`;
  const [row] = await db.select({ meets: sql<boolean>`${outsideChatReasons(live)}`, here: sql<boolean>`${answeredHere()}` }).from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.id, card.id), eq(issueThreadInteractions.companyId, card.companyId)));
  return { meets: row?.meets === true, staysHere: row?.meets === true && row.here === true };
}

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
