import { agentWakeupRequests, heartbeatRuns, personStopReceipts, statusDecisionEffects, statusDecisions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, inArray, isNull, notInArray, or, sql, type SQL } from "drizzle-orm";
import { notifyChatInboundWakeNotices } from "../chat-inbound-wake-notice-notifications.js";
import { runnableChatWake } from "../conversation-owed-input.js";
import { notifyStrandedAgentStatus } from "../live-run-recovery-notifications.js";
import { personStopOutcome } from "../person-stop-result.js";
import { NATIVE_AGENT_BLOCKER_CONTINUATION_CODE } from "./native-agent-blocker.js";
import { NATIVE_ENVIRONMENT_BLOCKER_CODE } from "./native-environment-blocker.js";
import { NATIVE_PROVIDER_OVERLOADED_CODE } from "./native-provider-failure.js";
import { NATIVE_TOOL_RECEIPT_LIMIT_CODE } from "./native-tool-receipt-limit.js";
import { NATIVE_TOOL_CALL_LIMIT_CODE } from "./native-tool-call-limit.js";
import { NATIVE_RUN_FAILED_RETRY_CAUSE, type NativeStatusDecision } from "./status-arbiter.js";

function inputFreeRetry(issueId: string, excludedIds: string[]) {
  return and(eq(agentWakeupRequests.coalescedCount, 0),
    sql`not (coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) ?| array['commentId', 'interactionId', 'queuedCommentInterrupt', 'manualUserWake'])`,
    sql`not (coalesce(${agentWakeupRequests.payload}->'_paperclipWakeContext', '{}'::jsonb) ?| array['commentId', 'wakeCommentId', 'interactionId'])`,
    sql`coalesce(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}', '[]'::jsonb) = '[]'::jsonb`,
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
    inputFreeRetry(input.issueId, intents.map(intent => intent.id)));
}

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

export async function personStoppedRun(db: Db, run: { companyId: string; id: string }) {
  const [row] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id))).for("share");
  if (!row) return false;
  if (personStopOutcome(row.resultJson) === "confirmed") return true;
  const [receipt] = await db.select({ runId: personStopReceipts.runId }).from(personStopReceipts)
    .where(eq(personStopReceipts.runId, run.id)).limit(1);
  return Boolean(receipt);
}

/** Whether the end of a failed turn gave a message to a request that runs it. Read from the saved release: a release that
 * failed, or that found only parked input, leaves the turn's automatic retry to run. */
async function turnHandedBack(db: Db, companyId: string, runId: string) {
  return (await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, agentWakeupRequests.companyId), eq(heartbeatRuns.id, runId),
    sql`jsonb_path_exists(${heartbeatRuns.resultJson}, '$.steeredWakeReleases.* ? (@.wakeId == $id)', jsonb_build_object('id', ${agentWakeupRequests.id}::text))`))
    .where(and(eq(agentWakeupRequests.companyId, companyId), runnableChatWake,
      notInArray(agentWakeupRequests.status, ["cancelled", "skipped", "failed"]))).limit(1)).length > 0;
}

/** The turn this certified retry request follows: an applied status decision, its delivered failed-turn retry effect and its key,
 * with no other input taken on. */
async function retriedTurn(db: Db, input: {
  companyId: string; issueId: string; agentId: string; intentId: string; idempotencyKey: string; excludedIds: string[];
}, unstarted?: SQL) {
  const [source] = await db.select({ runId: statusDecisions.runId }).from(agentWakeupRequests)
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.companyId, agentWakeupRequests.companyId),
      sql`${statusDecisionEffects.targetId} = ${agentWakeupRequests.id}::text`, eq(statusDecisionEffects.targetType, "agent_wakeup_request"),
      eq(statusDecisionEffects.effectKind, "schedule_retry"), eq(statusDecisionEffects.deliveryState, "delivered"),
      sql`${statusDecisionEffects.payload}->>'cause' = ${NATIVE_RUN_FAILED_RETRY_CAUSE}`))
    .innerJoin(statusDecisions, and(eq(statusDecisions.companyId, statusDecisionEffects.companyId),
      eq(statusDecisions.issueId, statusDecisionEffects.issueId), eq(statusDecisions.id, statusDecisionEffects.decisionId)))
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), sql`${agentWakeupRequests.id}::text = ${input.intentId}`,
      eq(agentWakeupRequests.agentId, input.agentId), unstarted,
      eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system"),
      eq(agentWakeupRequests.requestedByActorId, "native-status-committer"), eq(agentWakeupRequests.idempotencyKey, input.idempotencyKey),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      eq(statusDecisions.issueId, input.issueId), eq(statusDecisions.applicationState, "applied"),
      sql`${agentWakeupRequests.idempotencyKey} = 'native-status:' || ${statusDecisions.id}::text || ':retry'`,
      inputFreeRetry(input.issueId, input.excludedIds))).limit(1);
  return source?.runId ?? null;
}

/** A queued run whose own wake request is such a retry, admitted before its turn's end handed the messages back. The request
 * is checked as in the drain: a later retry of another kind copies this run's whole context, its failed-turn mark too. */
export async function retryOfHandedBackTurn(db: Db, run: {
  companyId: string; agentId: string; wakeupRequestId: string | null; contextSnapshot: Record<string, unknown> | null;
}) {
  // Only a run with the mark can be one, so no other run costs a read.
  if (!run.contextSnapshot?.nativeStatusRetry || !run.wakeupRequestId) return false;
  const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, run.wakeupRequestId),
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system")));
  const issueId = wake?.payload?.issueId, actor = wake?.requestedByActorId, prefix = "native-status-wake-dispatch:";
  if (!wake?.idempotencyKey || typeof issueId !== "string") return false;
  const intentId = actor === "native-status-committer" ? wake.id : actor?.startsWith(prefix) ? actor.slice(prefix.length) : null;
  if (!intentId || !isUuidLike(intentId)) return false;
  const excludedIds = [intentId, wake.id];
  const [own] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, wake.id),
    eq(agentWakeupRequests.companyId, run.companyId), inputFreeRetry(issueId, excludedIds))).limit(1);
  if (!own) return false;
  const sourceRunId = await retriedTurn(db, { companyId: run.companyId, issueId, agentId: run.agentId, intentId,
    idempotencyKey: wake.idempotencyKey, excludedIds });
  return sourceRunId ? turnHandedBack(db, run.companyId, sourceRunId) : false;
}

export async function nativeStatusRetryStopped(db: Db, input: {
  companyId: string; issueId: string; agentId: string; intentId: string; idempotencyKey: string | null; wakeId?: string;
}) {
  if (!input.idempotencyKey || !isUuidLike(input.intentId)) return false;
  const excludedIds = input.wakeId ? [input.intentId, input.wakeId] : [input.intentId];
  const runId = await retriedTurn(db, { ...input, idempotencyKey: input.idempotencyKey, excludedIds }, isNull(agentWakeupRequests.runId));
  // Also retired here, before it has a run: the retry of a turn whose messages were handed back.
  return runId ? await turnHandedBack(db, input.companyId, runId) || personStoppedRun(db, { companyId: input.companyId, id: runId }) : false;
}

export async function retireStoppedNativeStatusRetry(db: Db, wake: typeof agentWakeupRequests.$inferSelect) {
  const prefix = "native-status-wake-dispatch:", issueId = wake.payload?.issueId;
  if (!wake.requestedByActorId?.startsWith(prefix) || typeof issueId !== "string" || wake.requestedByActorType !== "system"
    || wake.source !== "automation" || wake.runId) return false;
  const intentId = wake.requestedByActorId.slice(prefix.length);
  if (!isUuidLike(intentId)) return false;
  const [own] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, wake.id),
    eq(agentWakeupRequests.companyId, wake.companyId), inputFreeRetry(issueId, [intentId, wake.id]))).limit(1);
  if (!own || !await nativeStatusRetryStopped(db, { companyId: wake.companyId, issueId, agentId: wake.agentId, intentId,
    idempotencyKey: wake.idempotencyKey, wakeId: wake.id })) return false;
  await notifyStrandedAgentStatus(db, { companyId: wake.companyId, agentId: wake.agentId });
  await notifyChatInboundWakeNotices(db, { companyId: wake.companyId, issueId });
  await db.update(agentWakeupRequests).set({ status: "cancelled", error: "native_status_retry_superseded", finishedAt: new Date(),
    updatedAt: new Date() }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, wake.companyId),
    eq(agentWakeupRequests.status, "deferred_issue_execution")));
  return true;
}

const STOP_HELD_RETRY_CAUSES = [NATIVE_PROVIDER_OVERLOADED_CODE, NATIVE_TOOL_RECEIPT_LIMIT_CODE, NATIVE_ENVIRONMENT_BLOCKER_CODE,
  NATIVE_AGENT_BLOCKER_CONTINUATION_CODE, NATIVE_TOOL_CALL_LIMIT_CODE];

export async function withoutStoppedRunRetry(db: Db, input: { companyId: string; runId: string; decision: NativeStatusDecision }) {
  const held = (effect: NativeStatusDecision["effects"][number]) => effect.kind === "schedule_retry" && STOP_HELD_RETRY_CAUSES.includes(effect.cause);
  if (!input.decision.effects.some(held) || !await personStoppedRun(db, { companyId: input.companyId, id: input.runId })) return input.decision;
  return { ...input.decision, effects: input.decision.effects.filter(effect => !held(effect)) };
}
