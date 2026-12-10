import { agentWakeupRequests, statusDecisionEffects, statusDecisions, type Db } from "@paperclipai/db";
import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { notifyChatInboundWakeNotices } from "../chat-inbound-wake-notice-notifications.js";
import { notifyStrandedAgentStatus } from "../live-run-recovery-notifications.js";

/** Caller holds the issue lock, in the transaction that creates the Retry's turn. That turn now owns
 * the stopped runs' work, so their own automatic failed-turn retry must not run after it. Only the
 * certified retry of an applied status decision for one of these runs is retired, and only while it is
 * unstarted and carries no other input; a wake that has a run, or absorbed other input, is untouched. */
export async function retireNativeStatusRetriesContinuedBy(db: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunIds: string[];
}) {
  const pending = await unstartedNativeStatusRetryWhere(db, input);
  if (!pending) return;
  const [found] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(pending).limit(1);
  if (!found) return;
  await notifyStrandedAgentStatus(db, { companyId: input.companyId, agentId: input.agentId });
  await notifyChatInboundWakeNotices(db, { companyId: input.companyId });
  await db.update(agentWakeupRequests).set({ status: "cancelled", error: "native_status_retry_superseded",
    finishedAt: new Date(), updatedAt: new Date() }).where(pending);
}

export async function unstartedNativeStatusRetryWhere(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; sourceRunIds: string[];
}) {
  if (!input.sourceRunIds.length) return null;
  const intents = await db.select({ id: agentWakeupRequests.id, key: agentWakeupRequests.idempotencyKey })
    .from(statusDecisions)
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.companyId, statusDecisions.companyId),
      eq(statusDecisionEffects.issueId, statusDecisions.issueId), eq(statusDecisionEffects.decisionId, statusDecisions.id)))
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, statusDecisions.companyId),
      sql`${agentWakeupRequests.id}::text = ${statusDecisionEffects.targetId}`))
    .where(and(eq(statusDecisions.companyId, input.companyId), eq(statusDecisions.issueId, input.issueId),
      inArray(statusDecisions.runId, input.sourceRunIds), eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisionEffects.effectKind, "schedule_retry"), eq(statusDecisionEffects.targetType, "agent_wakeup_request"),
      eq(statusDecisionEffects.deliveryState, "delivered"), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system"),
      eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`${agentWakeupRequests.idempotencyKey} = 'native-status:' || ${statusDecisions.id}::text || ':retry'`));
  if (!intents.length) return null;
  return and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`, isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system"),
    or(...intents.map(intent => and(eq(agentWakeupRequests.idempotencyKey, intent.key!), or(
      and(eq(agentWakeupRequests.id, intent.id), eq(agentWakeupRequests.status, "queued"),
        eq(agentWakeupRequests.requestedByActorId, "native-status-committer")),
      and(eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${intent.id}`),
        inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"])))))),
    eq(agentWakeupRequests.coalescedCount, 0),
    sql`not (coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) ?| array['commentId', 'interactionId', 'queuedCommentInterrupt', 'manualUserWake'])`,
    sql`not (coalesce(${agentWakeupRequests.payload}->'_paperclipWakeContext', '{}'::jsonb) ?| array['commentId', 'wakeCommentId', 'interactionId'])`,
    sql`coalesce(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}', '[]'::jsonb) = '[]'::jsonb`,
    // The dispatcher can fold another wake for this agent and issue into a parked receipt by marking it
    // coalesced with no run and no count on the receipt; then the receipt is that work's only delivery.
    sql`not exists (select 1 from agent_wakeup_requests other where other.company_id = ${agentWakeupRequests.companyId}
      and other.agent_id = ${agentWakeupRequests.agentId} and other.payload->>'issueId' = ${input.issueId}
      and other.status = 'coalesced' and other.run_id is null and other.id <> ${agentWakeupRequests.id}
      and other.id not in (${sql.join(intents.map(intent => sql`${intent.id}::uuid`), sql`, `)})
      and other.updated_at >= ${agentWakeupRequests.createdAt})`);
}
