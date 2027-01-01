import { and, desc, eq, exists, inArray, isNull, or, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, issueQuestionResponseDeliveries, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import type { PersistedNativeSession, PrpStructuredRunResult } from "../vendor/paperclip-runner/index.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { deferredInteractionCondition } from "./issue-question-context.js";
import { confirmedNativePersonStopSql } from "./stopped-accepted-confirmation.js";

/**
 * Ours: the server ends an agent's turn when its card goes up, on purpose, and writes that turn's report itself. Without these words the report reads
 * as if the agent had finished what it could: later steps were cut off, and nobody heard of it.
 */
export const CARD_ENDED_TURN = "Paperclip ended this turn because a card waits for an answer. Later steps may not have been done; check them before going on.";
/** The server's own record on that run, with the card's id. No text decides whether a turn was ended at a card. */
const TURN_ENDED_AT_CARD = "interaction.ended_turn";
/** The report's key for the card it waits for (nativeGovernedWaitResult). A wait for new tools or after a tool-call loop has another. */
const CARD_KEY = "interaction-response:";
const cardOf = (result: PrpStructuredRunResult | undefined) => result?.continuation?.idempotencyKey.startsWith(CARD_KEY) ? result.continuation.idempotencyKey.slice(CARD_KEY.length) : null;

/** The server's report for a turn that it ended itself. The summary stays: in an outside chat it can be sent to the person as it is. */
export function endedAtCard(result: PrpStructuredRunResult): PrpStructuredRunResult {
  if (!cardOf(result)) return result;
  return { ...result, completionClaim: { ...result.completionClaim, remainingWork: [...result.completionClaim.remainingWork, { description: CARD_ENDED_TURN, blocksCompletion: true }] } };
}

/** The Runner saves this wait exactly when it ends the turn at it, and saves it again with each later checkpoint of the same turn. */
export async function recordTurnEndedAtCard(db: Db, run: { companyId: string; agentId: string; runId: string }, wait: PersistedNativeSession["governedWait"]): Promise<void> {
  const interactionId = cardOf(wait?.result);
  if (!interactionId || wait?.sourceEvent.runId !== run.runId) return;
  const [known] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId),
    eq(heartbeatRunEvents.runId, run.runId), eq(heartbeatRunEvents.eventType, TURN_ENDED_AT_CARD))).limit(1);
  if (!known) await appendHeartbeatRunEvent(db, { companyId: run.companyId, agentId: run.agentId, runId: run.runId, eventType: TURN_ENDED_AT_CARD, stream: "system", level: "info", payload: { interactionId } });
}

/**
 * What the agent's next turns on the task or in the chat are told, in their opening: while the card is open, and then with the first turn after it that
 * ends well. `settled` are the cards that the turn is told of for the last time if it does; its run keeps them (cardEndedTurnTold).
 * A card whose answer waits for another turn, or is held back by a person's Stop, counts as open. Only the newest cards are looked at: an older one no longer says what to do next.
 */
export async function turnEndedAtCard(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string; runId: string; interactionId: unknown }): Promise<{ notice: string; settled: string[] } | null> {
  const card = issueThreadInteractions;
  // /new keeps the issue. An old turn can raise its card after the command was sent,
  // so check the source run's generation, not the card's date, before taking five.
  const currentChatRun = db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.id, card.sourceRunId),
    sql`${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration' = to_jsonb(${issues.conversationSessionGeneration})`,
  ));
  const newest = await db.select({ id: card.id }).from(card)
    .innerJoin(issues, and(eq(issues.companyId, input.companyId), eq(issues.id, card.issueId)))
    .where(and(eq(card.companyId, input.companyId), eq(card.issueId, input.issueId), eq(card.createdByAgentId, input.agentId),
      or(isNull(issues.conversationAgentId), exists(currentChatRun))))
    .orderBy(desc(card.createdAt), desc(card.id)).limit(5);
  if (!newest.length) return null;
  const comesNow = typeof input.interactionId === "string" ? input.interactionId : "";
  // Named with its table: in a select's own fields a bare "id" inside a subquery would be that of the subquery's table.
  const ofCard = sql.raw('"issue_thread_interactions"."id"');
  // A partial verdict wakes the agent with this card's ID but leaves the card pending.
  // Only a closed or set-aside card can be over, and not while another turn still owes its answer.
  const cards = await db.select({ id: card.id, title: card.title, open: sql<boolean>`
      (${card.status} = 'pending' and not ${deferredInteractionCondition()})
      or (${ofCard}::text <> ${comesNow}
        and not exists (select 1 from ${issueQuestionResponseDeliveries} comes where comes.company_id = ${input.companyId}
          and comes.interaction_id = ${ofCard} and comes.target_run_id = ${input.runId}::uuid)
        and (exists (select 1 from ${issueQuestionResponseDeliveries} owed where owed.company_id = ${input.companyId}
          and owed.interaction_id = ${ofCard} and owed.status not in ('delivered', 'failed'))
        or exists (select 1 from agent_wakeup_requests waiting where waiting.company_id = ${input.companyId} and waiting.agent_id = ${input.agentId}
          and waiting.status in ('deferred_issue_execution', 'queued') and waiting.payload->>'interactionId' = ${ofCard}::text)))` })
    .from(card).where(and(eq(card.companyId, input.companyId), inArray(card.id, newest.map(({ id }) => id)),
      sql`exists (select 1 from heartbeat_run_events ended where ended.company_id = ${card.companyId} and ended.run_id = ${card.sourceRunId}
        and ended.event_type = ${TURN_ENDED_AT_CARD} and ended.payload->>'interactionId' = ${card.id}::text)`,
      // Pi can finish an interrupted turn with a successful short reply. A missed Stop isn't an interruption.
      sql`not exists (select 1 from heartbeat_runs told where told.company_id = ${card.companyId} and told.agent_id = ${input.agentId}
        and told.context_snapshot->>'issueId' = ${input.issueId} and told.created_at > ${card.createdAt} and told.status = 'succeeded'
        and told.context_snapshot->'cardEndedTurnTold' @> jsonb_build_array(${card.id}::text)
        and told.result_json#>>'{pauseTurnStop,requestedAt}' is null
        and not ${confirmedNativePersonStopSql({
          companyId: sql`told.company_id`, runId: sql`told.id`, status: sql`told.status`,
          runtimeMode: sql`told.runtime_mode`, resultJson: sql`told.result_json`,
        })})`)).orderBy(card.createdAt, card.id);
  if (!cards.length) return null;
  const names = (rows: typeof cards) => rows.map(row => JSON.stringify((row.title ?? "").trim().slice(0, 200) || "untitled")).join(", ");
  const open = cards.filter(row => row.open), settled = cards.filter(row => !row.open);
  return { settled: settled.map(({ id }) => id), notice: "Paperclip note, not from the person: Paperclip ended your turn as soon as you had put up a card. Steps that you had planned after it may not have been done. "
    + [settled.length ? `This is over: ${names(settled)}. Check which later steps are missing, and do those that still fit.` : "",
      open.length ? `This is still open: ${names(open)}. Leave what depends on it.` : ""].filter(Boolean).join(" ") };
}
