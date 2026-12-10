import { agentWakeupRequests, heartbeatRuns, issueComments, issues, statusDecisionEffects, statusDecisions, type Db } from "@paperclipai/db";
import { and, eq, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { notifyChatInboundWakeNotices } from "../chat-inbound-wake-notice-notifications.js";
import { notifyStrandedAgentStatus } from "../live-run-recovery-notifications.js";

/** A retry that carries no other input: no comment, interaction, queued message or manual wake, nothing coalesced
 * into it, and no other wake for this agent and task folded into it with no run (then it is that work's only delivery). */
function inputFreeRetry(issueId: string, excludedIds: string[]) {
  return and(eq(agentWakeupRequests.coalescedCount, 0),
    sql`not (coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) ?| array['commentId', 'interactionId', 'queuedCommentInterrupt', 'manualUserWake'])`,
    sql`not (coalesce(${agentWakeupRequests.payload}->'_paperclipWakeContext', '{}'::jsonb) ?| array['commentId', 'wakeCommentId', 'interactionId'])`,
    sql`coalesce(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}', '[]'::jsonb) = '[]'::jsonb`,
    // The dispatcher can fold another wake for this agent and issue into a parked receipt by marking it
    // coalesced with no run and no count on the receipt; then the receipt is that work's only delivery.
    sql`not exists (select 1 from agent_wakeup_requests other where other.company_id = ${agentWakeupRequests.companyId}
      and other.agent_id = ${agentWakeupRequests.agentId} and other.payload->>'issueId' = ${issueId}
      and other.status = 'coalesced' and other.run_id is null and other.id <> ${agentWakeupRequests.id}
      and other.id not in (${sql.join(excludedIds.map(id => sql`${id}::uuid`), sql`, `)})
      and other.updated_at >= ${agentWakeupRequests.createdAt})`);
}

/** Caller holds the issue lock, in the transaction that creates the Retry's turn. That turn now owns
 * the stopped runs' work, so their own automatic failed-turn retry must not run after it. Only the
 * certified retry of an applied status decision for one of these runs is retired, and only while it is
 * unstarted and carries no other input; a wake that has a run, or absorbed other input, is untouched. */
export async function retireNativeStatusRetriesContinuedBy(db: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunIds: string[];
}) {
  if (!input.sourceRunIds.length) return;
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
  if (!intents.length) return;
  const pending = and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`, isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system"),
    or(...intents.map(intent => and(eq(agentWakeupRequests.idempotencyKey, intent.key!), or(
      and(eq(agentWakeupRequests.id, intent.id), eq(agentWakeupRequests.status, "queued"),
        eq(agentWakeupRequests.requestedByActorId, "native-status-committer")),
      and(eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${intent.id}`),
        inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"])))))),
    inputFreeRetry(input.issueId, intents.map(intent => intent.id)));
  const [found] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(pending).limit(1);
  if (!found) return;
  await notifyStrandedAgentStatus(db, { companyId: input.companyId, agentId: input.agentId });
  await notifyChatInboundWakeNotices(db, { companyId: input.companyId });
  await db.update(agentWakeupRequests).set({ status: "cancelled", error: "native_status_retry_superseded",
    finishedAt: new Date(), updatedAt: new Date() }).where(pending);
}

/** Caller holds the issue lock while admitting the run the dispatcher makes for a claimed status retry. A claimed
 * retry has no row the retirement above can cancel, so the turn that took over its run would otherwise be followed by
 * it. True only for the certified, input-free retry of an applied status decision whose failed run a later turn took
 * over together with that run's unanswered messages: that turn already owns the work. */
export async function nativeStatusRetryTakenOver(db: Db, input: {
  companyId: string; issueId: string; agentId: string; intentId: string;
}) {
  const [taken] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.companyId, agentWakeupRequests.companyId),
      sql`${statusDecisionEffects.targetId} = ${agentWakeupRequests.id}::text`, eq(statusDecisionEffects.targetType, "agent_wakeup_request"),
      eq(statusDecisionEffects.effectKind, "schedule_retry"), eq(statusDecisionEffects.deliveryState, "delivered")))
    .innerJoin(statusDecisions, and(eq(statusDecisions.companyId, statusDecisionEffects.companyId),
      eq(statusDecisions.issueId, statusDecisionEffects.issueId), eq(statusDecisions.id, statusDecisionEffects.decisionId)))
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), sql`${agentWakeupRequests.id}::text = ${input.intentId}`,
      eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.status, "claimed"), isNull(agentWakeupRequests.runId),
      eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system"),
      eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      eq(statusDecisions.issueId, input.issueId), eq(statusDecisions.applicationState, "applied"),
      sql`${agentWakeupRequests.idempotencyKey} = 'native-status:' || ${statusDecisions.id}::text || ':retry'`,
      inputFreeRetry(input.issueId, [input.intentId]),
      sql`exists (select 1 from heartbeat_runs successor where successor.company_id = ${input.companyId}
        and successor.agent_id = ${input.agentId}
        and coalesce(successor.native_issue_id::text, successor.issue_id::text, successor.context_snapshot->>'issueId') = ${input.issueId}
        and successor.context_snapshot#>>'{explicitUserContinuation,previousRunId}' = ${statusDecisions.runId}::text
        and jsonb_typeof(successor.context_snapshot->'carriedQuestionCommentIds') = 'array'
        and jsonb_array_length(successor.context_snapshot->'carriedQuestionCommentIds') > 0)`)).limit(1);
  return Boolean(taken);
}

/** Caller is claiming the run the dispatcher made for a status retry. True only on positive proof that the run would
 * only answer again: it is the certified, input-free retry of an applied status decision for a failed turn of the
 * owner's chat; that failed run's presented reply is saved and is one the agent wrote, not the Runner's fixed
 * sentence for a turn in which the agent wrote nothing; no message waits on a receipt for a first turn to claim; and
 * every message the failed run was handed has an answer. Anything short of that proof keeps the retry. */
export async function nativeStatusRetryOwesNothing(db: Db, run: { companyId: string; agentId: string; contextSnapshot: unknown },
  issueId: string) {
  const context = run.contextSnapshot && typeof run.contextSnapshot === "object" ? run.contextSnapshot as Record<string, unknown> : {};
  const retry = context.nativeStatusRetry && typeof context.nativeStatusRetry === "object" ? context.nativeStatusRetry as Record<string, unknown> : {};
  const intentId = context.nativeStatusWakeIntentId, sourceRunId = retry.sourceRunId;
  if (context.source !== "native_status_decision" || typeof intentId !== "string" || !isUuidLike(intentId)
    || typeof sourceRunId !== "string" || !isUuidLike(sourceRunId) || context.wakeCommentId || context.commentId
    || context.interactionId || queuedCommentIdsFromRunContext(context).length) return false;
  const [certified] = await db.select({ userId: issues.conversationUserId }).from(agentWakeupRequests)
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.companyId, agentWakeupRequests.companyId),
      sql`${statusDecisionEffects.targetId} = ${agentWakeupRequests.id}::text`, eq(statusDecisionEffects.targetType, "agent_wakeup_request"),
      eq(statusDecisionEffects.effectKind, "schedule_retry"), eq(statusDecisionEffects.deliveryState, "delivered")))
    .innerJoin(statusDecisions, and(eq(statusDecisions.companyId, statusDecisionEffects.companyId),
      eq(statusDecisions.issueId, statusDecisionEffects.issueId), eq(statusDecisions.id, statusDecisionEffects.decisionId)))
    .innerJoin(issues, and(eq(issues.companyId, agentWakeupRequests.companyId), eq(issues.id, statusDecisions.issueId)))
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, intentId),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.source, "automation"),
      eq(agentWakeupRequests.requestedByActorType, "system"), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, eq(statusDecisions.issueId, issueId),
      eq(statusDecisions.applicationState, "applied"), eq(statusDecisions.runId, sourceRunId),
      sql`${agentWakeupRequests.idempotencyKey} = 'native-status:' || ${statusDecisions.id}::text || ':retry'`,
      inputFreeRetry(issueId, [intentId]), eq(issues.assigneeAgentId, run.agentId), eq(issues.conversationAgentId, run.agentId),
      isNotNull(issues.conversationUserId))).limit(1);
  if (!certified?.userId) return false;
  const [saved] = await db.select({ id: issueComments.id }).from(heartbeatRuns).innerJoin(issueComments, and(
    eq(issueComments.companyId, heartbeatRuns.companyId), eq(issueComments.createdByRunId, heartbeatRuns.id),
    sql`${issueComments.id}::text = ${heartbeatRuns.resultJson}#>>'{presentationDecision,commentId}'`))
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, sourceRunId), eq(heartbeatRuns.status, "failed"),
      eq(issueComments.issueId, issueId), eq(issueComments.authorType, "agent"), isNull(issueComments.deletedAt),
      sql`btrim(${issueComments.body}) <> ''`,
      sql`btrim(${issueComments.body}) !~ '^The .+ run (failed|stopped) before it completed[.]$'`)).limit(1);
  if (!saved) return false;
  const [parked] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb`)).limit(1);
  if (parked) return false;
  const { personRetryOwedQuestionIds } = await import("../fresh-continuation-retry-fold.js");
  const owed = await personRetryOwedQuestionIds(db, { companyId: run.companyId, issueId, agentId: run.agentId, sourceRunId,
    userId: certified.userId, unstopped: true });
  return owed !== null && owed.length === 0;
}
