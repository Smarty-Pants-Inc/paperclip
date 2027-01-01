import { sql, type SQL } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";

/** Named in full: in a select list Drizzle leaves the table's name out, and inside these subqueries the column would be another table's. */
const CARD = { id: sql.raw("issue_thread_interactions.id"), companyId: sql.raw("issue_thread_interactions.company_id"), issueId: sql.raw("issue_thread_interactions.issue_id"),
  sourceRunId: sql.raw("issue_thread_interactions.source_run_id"), createdAt: sql.raw("issue_thread_interactions.created_at") };
const cameFromOutside = (run: "asking" | "live") => sql.raw(`coalesce(btrim(${run}.context_snapshot->>'source') like 'chat:%' or btrim(${run}.context_snapshot->>'source') = 'external_chat.interaction.resolve', false)`);

/**
 * Ours: the reasons for which the delivery of an answer (`externalChatBoundary` in question-response-delivery.ts) cancels the turn that asked and starts one of its
 * own, so that two replies don't mix in an outside chat such as Slack, or in a voice call:
 * 1. the turn that asked came from an outside chat;
 * 2. the card was published into one, whoever started the turn (that is saved together with the card, so it is known as soon as the card is);
 * 3. another live run of the agent on this task came from one;
 * 4. a live run on the task goes back to an answer to a card that was published into one.
 * Over issue_thread_interactions. `live` says which runs, named `live`, count for 3 and 4. Keep it in step with the delivery.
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

/**
 * For the turn that asks: what is known when it asks. Such a turn ends at its question, as before, for going on would cut its work off halfway. Only runs that were
 * there before the card count, so a turn that has been told that it goes on isn't ended at a later step because another run comes up from outside meanwhile. If one
 * does, the answer can still cut the turn off, and the next one is told (answersMaybeUsed). A run that can't be read counts as one from outside.
 */
export function askedWithOutsideChatCondition() {
  const card = CARD;
  const task = (run: string) => sql.raw(`coalesce(nullif(btrim(${run}.context_snapshot->>'issueId'), ''), nullif(btrim(${run}.context_snapshot->>'taskId'), ''))`);
  return sql`(not exists (select 1 from ${heartbeatRuns} asking where asking.id = ${card.sourceRunId} and asking.company_id = ${card.companyId} and asking.context_snapshot is not null)
    or coalesce(${outsideChatReasons(sql`live.status in ('queued', 'running', 'scheduled_retry')
      and live.agent_id = (select task.assignee_agent_id from issues task where task.id = ${card.issueId} and task.company_id = ${card.companyId})
      and live.created_at <= ${card.createdAt} and ${task("live")} = ${card.issueId}::text`)}, true))`;
}
