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
 * The opening can be prepared before a reserved answer is taken back. Say only what the server did.
 * Save candidates for the last reminder (cardEndedTurnTold); check delivery and success on the next read.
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
  const delivery = issueQuestionResponseDeliveries;
  const noAnswerOwed = sql`(${delivery.status} is null or ${delivery.status} in ('delivered', 'failed'))`;
  // A partial verdict can wake the agent with the card's ID while the card is still pending.
  const cards = await db.select({ id: card.id, title: card.title, settled: sql<boolean>`
      (${card.status} <> 'pending' or ${deferredInteractionCondition()})
      and (${card.id}::text = ${comesNow} or ${delivery.targetRunId} = ${input.runId}::uuid
        or (${noAnswerOwed} and not exists (select 1 from agent_wakeup_requests waiting
          where waiting.company_id = ${input.companyId} and waiting.agent_id = ${input.agentId}
            and waiting.status in ('deferred_issue_execution', 'queued') and waiting.payload->>'interactionId' = ${card.id}::text)))` })
    .from(card)
    .leftJoin(delivery, and(eq(delivery.companyId, card.companyId), eq(delivery.interactionId, card.id)))
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, card.companyId), eq(heartbeatRuns.id, delivery.targetRunId)))
    .where(and(eq(card.companyId, input.companyId), inArray(card.id, newest.map(({ id }) => id)),
      sql`exists (select 1 from heartbeat_run_events ended where ended.company_id = ${card.companyId} and ended.run_id = ${card.sourceRunId}
        and ended.event_type = ${TURN_ENDED_AT_CARD} and ended.payload->>'interactionId' = ${card.id}::text)`,
      // An earlier success without the answer cannot retire the reminder, even after a later delivery.
      // Pi can finish an interrupted turn with a successful short reply. A missed Stop isn't an interruption.
      sql`not exists (select 1 from heartbeat_runs told where told.company_id = ${card.companyId} and told.agent_id = ${input.agentId}
        and told.context_snapshot->>'issueId' = ${input.issueId} and told.created_at > ${card.createdAt} and told.status = 'succeeded'
        and told.context_snapshot->'cardEndedTurnTold' @> jsonb_build_array(${card.id}::text)
        and ${noAnswerOwed}
        and (${delivery.targetRunId} is null or told.id = ${delivery.targetRunId} or told.created_at > ${heartbeatRuns.createdAt})
        and told.result_json#>>'{pauseTurnStop,requestedAt}' is null
        and not ${confirmedNativePersonStopSql({
          companyId: sql`told.company_id`, runId: sql`told.id`, status: sql`told.status`,
          runtimeMode: sql`told.runtime_mode`, resultJson: sql`told.result_json`,
        })})`)).orderBy(card.createdAt, card.id);
  if (!cards.length) return null;
  const names = cards.map(row => JSON.stringify((row.title ?? "").trim().slice(0, 200) || "untitled")).join(", ");
  return {
    settled: cards.filter(row => row.settled).map(row => row.id),
    notice: `Paperclip note, not from the person: Paperclip ended your turn as soon as you had put up a card: ${names}. `
      + "Steps that you had planned after it may not have been done. Check which are missing. "
      + "Do those that don't depend on the card; do the others only once you have an answer that allows them.",
  };
}
