import { agentWakeupRequests, heartbeatRuns, issueComments, personStopReceipts, statusDecisionEffects, statusDecisions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, inArray, isNull, or, sql, type SQL } from "drizzle-orm";
import { notifyChatInboundWakeNotices } from "../chat-inbound-wake-notice-notifications.js";
import { notifyStrandedAgentStatus } from "../live-run-recovery-notifications.js";
import { parseObject } from "../../adapters/utils.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "../deferred-execution-notifications.js";
import { firstTurnClaimedCommentIds } from "./first-turn-queued-input.js";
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
  companyId: string; issueId: string; agentId: string; sourceRunIds: string[]; claimedToo?: true;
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

export function nativeStatusRetryIntents(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; sourceRunIds: string[];
}) {
  return db.select({ id: agentWakeupRequests.id, key: agentWakeupRequests.idempotencyKey,
    status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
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
}

export async function unstartedNativeStatusRetryWhere(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; sourceRunIds: string[];
  /** Fork: also a retry that a server has claimed and not sent yet. Admission asks again under the task's lock (nativeStatusRetryRetired). */
  claimedToo?: true;
}) {
  if (!input.sourceRunIds.length) return null;
  const intents = await nativeStatusRetryIntents(db, input);
  if (!intents.length) return null;
  return and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`, isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system"),
    or(...intents.map(intent => and(eq(agentWakeupRequests.idempotencyKey, intent.key!), or(
      and(eq(agentWakeupRequests.id, intent.id), input.claimedToo ? inArray(agentWakeupRequests.status, ["queued", "claimed"]) : eq(agentWakeupRequests.status, "queued"),
        eq(agentWakeupRequests.requestedByActorId, "native-status-committer")),
      and(eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${intent.id}`),
        inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"])))))),
    inputFreeRetry(input.issueId, intents.map(intent => intent.id)));
}

/** Fork: a later decision on the task retired this retry while a server was about to send it. */
export async function nativeStatusRetryRetired(db: Db, input: { companyId: string; intentId: string }) {
  const [intent] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId),
    eq(agentWakeupRequests.id, input.intentId), eq(agentWakeupRequests.status, "cancelled"), eq(agentWakeupRequests.error, "native_status_retry_superseded"))).limit(1);
  return Boolean(intent);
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

const CHAT_REPLY_DUE_MS = 60_000;
type RetryScope = { companyId: string; issueId: string; agentId: string };
type RetryDisposition = "retire" | "defer" | "wait" | false;

/** Only messages can travel on a message release. An interaction can also join an
 * ordinary opening: its steering acknowledgement names the card, not a comment.
 * Requiring one release for every input excludes those, split channel deliveries,
 * and partial or missing releases without guessing what the person meant. */
function releasedBatch(run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "contextSnapshot" | "resultJson">) {
  const context = run.contextSnapshot;
  if (context?.wakeReason !== "issue_commented" || typeof context.wakeCommentId !== "string"
    || context.interactionId || context.interactionStatus || context.nativeStatusRetry || context.explicitUserContinuation) return null;
  const result = run.resultJson;
  const acknowledged = Object.entries(parseObject(result?.queuedSteeringAcknowledgements))
    .filter(([, ack]) => parseObject(ack).status === "acknowledged").map(([id]) => id);
  if (!acknowledged.length) return null;
  const ids = new Set([context.wakeCommentId, ...queuedCommentIdsFromRunContext(context), ...acknowledged,
    ...firstTurnClaimedCommentIds({ id: run.id, contextSnapshot: context }), ...queuedCommentIdsFromRunContext({ wakeCommentIds: context.carriedQuestionCommentIds }),
    ...queuedCommentIdsFromRunContext({ wakeCommentIds: parseObject(result?.continuedSessionInput).commentIds })]);
  const releases = parseObject(result?.steeredWakeReleases);
  const wakeId = parseObject(releases[context.wakeCommentId]).wakeId;
  if (typeof wakeId !== "string" || !isUuidLike(wakeId)) return null;
  for (const id of ids) if (!isUuidLike(id) || parseObject(releases[id]).wakeId !== wakeId) return null;
  return { wakeId, ids: [...ids] };
}

async function turnHandedBack(db: Db, scope: RetryScope, runId: string, queuedWakeId?: string): Promise<RetryDisposition> {
  const { companyId, agentId, issueId } = scope;
  const [source] = await db.select({ id: heartbeatRuns.id, contextSnapshot: heartbeatRuns.contextSnapshot,
    resultJson: heartbeatRuns.resultJson, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId),
      inArray(heartbeatRuns.status, ["failed", "timed_out", "interrupted"]),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      sql`not exists (select 1 from heartbeat_run_events e where e.company_id = ${companyId} and e.run_id = ${runId}
        and e.event_type = 'interaction.response_read')`));
  const batch = source && releasedBatch(source);
  if (!batch) return false;
  // The wake queue imports this module via the recovery services. Do not initialize it here at module load.
  const earlier = queuedWakeId ? (await import("../../modules/wake-queue/index.js")).wakeDispatchesBefore(queuedWakeId, companyId) : sql`false`;
  const [delivery] = await db.select({
    status: agentWakeupRequests.status, payload: agentWakeupRequests.payload, runId: agentWakeupRequests.runId,
    earlier,
    successor: { id: heartbeatRuns.id, status: heartbeatRuns.status, contextSnapshot: heartbeatRuns.contextSnapshot,
      resultJson: heartbeatRuns.resultJson, finishedAt: heartbeatRuns.finishedAt },
    // Reading a decision can cancel its own queued run. A reply may merely acknowledge it, also that of a turn in between,
    // which belonged to another card.
    readDecision: sql<boolean>`exists (select 1 from heartbeat_runs reader join heartbeat_run_events e
        on e.company_id = reader.company_id and e.run_id = reader.id and e.event_type = 'interaction.response_read'
      where reader.company_id = ${companyId} and reader.agent_id = ${agentId} and reader.context_snapshot->>'issueId' = ${issueId}
      and coalesce(reader.finished_at, 'infinity'::timestamptz) >= ${source.createdAt.toISOString()}::timestamptz
      and coalesce((e.payload->>'resolvedAt')::timestamptz >= ${source.createdAt.toISOString()}::timestamptz, true)
      and not exists (select 1 from heartbeat_runs own where own.company_id = ${companyId} and own.agent_id = ${agentId} and own.status = 'succeeded'
        and own.context_snapshot->>'issueId' = ${issueId} and own.context_snapshot->>'interactionId' = e.payload->>'interactionId'))`,
  }).from(agentWakeupRequests).leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, agentWakeupRequests.runId),
    eq(heartbeatRuns.wakeupRequestId, agentWakeupRequests.id), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`))
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.id, batch.wakeId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      sql`${agentWakeupRequests.payload}->>'preDispatchInputOnly' is distinct from 'true'`,
      sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`));
  if (!delivery) return false;
  const next = delivery.successor;
  if (!next) {
    // A queued retry can itself be keeping the earlier messages out of the drain.
    const waiting = queuedCommentIdsFromWakePayload(delivery.payload);
    return delivery.earlier && !delivery.runId && delivery.status === "deferred_issue_execution"
      && batch.ids.every(id => waiting.includes(id)) ? "defer" : false;
  }
  const opened = new Set(queuedCommentIdsFromRunContext(next.contextSnapshot));
  if (!batch.ids.every(id => opened.has(id))) return false;
  const stop = personStopOutcome(next.resultJson);
  if (stop === "confirmed") return "retire";
  // A press being settled and a reply being noted both follow the end within moments. A server that stopped, or a write that
  // failed, never saves either, so a queued retry waits for them only this long.
  const settling = Boolean(queuedWakeId && next.finishedAt && next.finishedAt.getTime() + CHAT_REPLY_DUE_MS > Date.now());
  if (stop === "pending" && settling) return "wait";
  if (next.status === "succeeded") {
    // A turn can end well and say nothing, or only show a line beside its card. A reply is noted with its comment, a moment after the end.
    const presented = parseObject(parseObject(next.resultJson).presentationDecision);
    if (typeof presented.commentId === "string" && isUuidLike(presented.commentId)) {
      if (delivery.readDecision) return false;
      const [reply] = await db.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.id, presented.commentId), eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
        eq(issueComments.createdByRunId, next.id), eq(issueComments.authorAgentId, agentId), isNull(issueComments.deletedAt)));
      return reply ? "retire" : false;
    }
    return !presented.chosenSource && settling ? "wait" : false;
  }
  // Pending is not success. At admission, allow normal deferral behind this run.
  return queuedWakeId && ["queued", "running"].includes(next.status) ? "wait" : false;
}

/** Preserve the dispatch receipt (including its original place, context and
 * intent identity) in the same transaction that frees the queued run's slot. */
export async function deferQueuedStatusRetry(tx: Db, run: typeof heartbeatRuns.$inferSelect) {
  if (!run.wakeupRequestId) throw new Error("missing_status_retry_wake");
  await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: run.wakeupRequestId });
  const [returned] = await tx.update(agentWakeupRequests)
    .set({ status: "deferred_issue_execution", reason: "issue_execution_deferred", runId: null,
      claimedAt: null, finishedAt: null, updatedAt: new Date() })
    .where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.status, "queued")))
    .returning({ id: agentWakeupRequests.id });
  if (!returned) throw new Error("status_retry_wake_changed");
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
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.intentId),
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
  id: string; companyId: string; agentId: string; startedAt: Date | null;
  wakeupRequestId: string | null; contextSnapshot: Record<string, unknown> | null;
}) {
  // Only a run with the mark can be one, so no other run costs a read.
  if (!run.contextSnapshot?.nativeStatusRetry || run.startedAt || !run.wakeupRequestId || run.contextSnapshot.interactionId
    || run.contextSnapshot.wakeCommentId || queuedCommentIdsFromRunContext(run.contextSnapshot).length) return false;
  const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, run.wakeupRequestId),
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.status, "queued"),
    eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system")));
  const issueId = wake?.payload?.issueId, actor = wake?.requestedByActorId, prefix = "native-status-wake-dispatch:";
  if (!wake?.idempotencyKey || typeof issueId !== "string" || issueId !== run.contextSnapshot.issueId) return false;
  const intentId = actor === "native-status-committer" ? wake.id : actor?.startsWith(prefix) ? actor.slice(prefix.length) : null;
  if (!intentId || !isUuidLike(intentId)) return false;
  const excludedIds = [intentId, wake.id];
  const [own] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, wake.id),
    eq(agentWakeupRequests.companyId, run.companyId), inputFreeRetry(issueId, excludedIds))).limit(1);
  if (!own) return false;
  const sourceRunId = await retriedTurn(db, { companyId: run.companyId, issueId, agentId: run.agentId, intentId,
    idempotencyKey: wake.idempotencyKey, excludedIds });
  return sourceRunId ? turnHandedBack(db, { companyId: run.companyId, agentId: run.agentId, issueId }, sourceRunId, wake.id) : false;
}

export async function nativeStatusRetryStopped(db: Db, input: {
  companyId: string; issueId: string; agentId: string; intentId: string; idempotencyKey: string | null; wakeId?: string;
}) {
  if (!input.idempotencyKey || !isUuidLike(input.intentId)) return false;
  const excludedIds = input.wakeId ? [input.intentId, input.wakeId] : [input.intentId];
  // The dispatcher may already have linked the intent to a never-started run.
  // Only its own dispatch, returned to the drain by that cancellation, may use it again.
  const unstarted = or(isNull(agentWakeupRequests.runId), input.wakeId ? sql`exists (
    select 1 from heartbeat_runs old where old.company_id = ${input.companyId} and old.agent_id = ${input.agentId}
      and old.id = ${agentWakeupRequests.runId} and old.wakeup_request_id = ${input.wakeId}
      and old.status = 'cancelled' and old.started_at is null and old.error_code = 'native_status_retry_superseded')` : undefined);
  const runId = await retriedTurn(db, { ...input, idempotencyKey: input.idempotencyKey, excludedIds }, unstarted);
  return runId ? (await turnHandedBack(db, input, runId)) === "retire"
    || personStoppedRun(db, { companyId: input.companyId, id: runId }) : false;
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
