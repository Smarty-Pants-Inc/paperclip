import { and, desc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, chatConversations, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext } from "./issue-queued-comment-queue.js";
import { FRESH_CONTINUATION_SCHEMA, settleCoalescedFreshContinuationHolds } from "./fresh-continuation-fallback.js";
import { sessionCannotContinue } from "./native-runtime/continued-session.js";

const LIVE_CONTINUATION_STATUSES = ["queued", "running"];

function retrySourceRunId(payload: unknown): string | null {
  const taskRetry = (payload as { taskRetry?: { sourceRunId?: unknown } } | null)?.taskRetry;
  return typeof taskRetry?.sourceRunId === "string" ? taskRetry.sourceRunId : null;
}

/** A person's chat (Agent Chat or a connected chat); unknown counts as a chat. */
export async function isChatTask(tx: Pick<Db, "select">, companyId: string, issueId: string) {
  const [issue] = await tx.select({ conversationAgentId: issues.conversationAgentId, originKind: issues.originKind })
    .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (!issue || issue.conversationAgentId || issue.originKind === "chat_channel") return true;
  const [chat] = await tx.select({ id: chatConversations.id }).from(chatConversations)
    .where(and(eq(chatConversations.companyId, companyId), eq(chatConversations.issueId, issueId))).limit(1);
  return Boolean(chat);
}

/** A person's Retry of a task whose session can never be resumed starts a new session. */
export async function retryStartsFresh(tx: Pick<Db, "select">, input: { companyId: string; sourceRunId: string }) {
  const [source] = await tx.select({ error: heartbeatRuns.error, errorCode: heartbeatRuns.errorCode, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.sourceRunId)));
  return sessionCannotContinue(source);
}

/** A Retry is not a new question. Carry each message the source was handed and left unanswered, in the order handed, so the
 * final-reply publisher writes its exact questionCommentIds receipt. A person's Retry of a source whose wake lost its IDs also gets
 * the newest owed question that predates it. A Retry the server requests takes only `held`: Agent Chat outbox receipts bound to a source whose Runner is proven gone before it connected.
 * So does a saved message that continues that source in the Retry's place (`unstopped`), only when the source failed with no person's Stop on it. Never one still in the outbox, or another task's, person's or generation's. */
export async function personRetryOwedQuestionIds(tx: Db, input: { companyId: string; issueId: string; agentId: string; sourceRunId: string; userId: string; automatic?: boolean; unstopped?: boolean }): Promise<string[]> {
  const [source] = await tx.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt,
    context: sql<Record<string, unknown>>`jsonb_build_object('wakeCommentId', ${heartbeatRuns.contextSnapshot}->'wakeCommentId', 'wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds', 'firstTurnQueuedInput', ${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput', 'conversationSessionGeneration', ${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration')`,
    generation: issues.conversationSessionGeneration, held: sql<string[]>`array(select w.idempotency_key from agent_wakeup_requests w where w.company_id = heartbeat_runs.company_id and w.run_id = heartbeat_runs.id
      and (select e.payload->'remoteRunnerRecovery' @> '{"stage":"process_verification","reason":"process_not_running","runnerLifecycle":"connecting"}' from heartbeat_run_events e where e.run_id = heartbeat_runs.id and e.event_type = 'native.remote_runner_recovery_failed' order by e.seq desc limit 1)
      and not exists (select 1 from heartbeat_run_events e where e.run_id = heartbeat_runs.id and (e.event_type like 'turn.%' or e.event_type like 'tool.%')))`,
  }).from(heartbeatRuns).innerJoin(issues, and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId),
    eq(issues.assigneeAgentId, input.agentId), eq(issues.conversationUserId, input.userId))).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId),
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`),
    input.unstopped ? sql`${heartbeatRuns.status} = 'failed' and not coalesce(${heartbeatRuns.resultJson} ?| array['personStop', 'personStopHeld', 'startupCancellation', 'cancelledByUserId', 'cancellation'], false)` : undefined,
  )).limit(1);
  if (!source || (source.context.conversationSessionGeneration != null && source.context.conversationSessionGeneration !== source.generation)) return [];
  const { readFirstTurnQueuedInputReceipt } = await import("./native-runtime/first-turn-queued-input.js");
  const sealed = readFirstTurnQueuedInputReceipt({ id: source.id, contextSnapshot: source.context });
  const ids = new Set([...queuedCommentIdsFromRunContext(source.context),
    ...(typeof source.context.wakeCommentId === "string" ? [source.context.wakeCommentId] : []), ...(sealed?.commentIds ?? [])]);
  const owedOf = async (only?: string) => (await (await import("./conversation-owed-input.js")).conversationOwedInputs(tx, input.companyId, [input.issueId], only)).get(input.issueId);
  const newest = input.automatic ? undefined : await owedOf(); if (newest && newest.createdAt <= source.createdAt) ids.add(newest.commentId);
  for (const id of ids) if ((input.automatic && !source.held.includes(`conversation-comment:${id}`)) || (await owedOf(id))?.awaitingFirstWake !== false) ids.delete(id);
  return [...ids];
}

export async function foldWaitingRetriesIntoContinuation(tx: Db, input: {
  companyId: string; issueId: string; runId: string; sourceRunId: string | null;
}) {
  if (!input.sourceRunId) return;
  const [continuation] = await tx.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  if (!continuation || !LIVE_CONTINUATION_STATUSES.includes(continuation.status)) return;
  const waiting = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload,
    actorId: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.requestedByActorType, "user"),
    isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`)).for("update");
  const retries = waiting.filter(wake => queuedCommentIdsFromWakePayload(wake.payload).length === 0
    && retrySourceRunId(wake.payload) === input.sourceRunId).map(wake => wake.id);
  if (!retries.length) return;
  // A person's folded Retry starts a new session; carry that to the continuation that answers it.
  const personRetry = waiting.some(wake => retries.includes(wake.id) &&
    !(wake.payload as { taskRetry?: { initiatedBy?: unknown } } | null)?.taskRetry?.initiatedBy);
  if (personRetry && await retryStartsFresh(tx, { companyId: input.companyId, sourceRunId: input.sourceRunId })) await tx.update(heartbeatRuns)
    .set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || '{"explicitFreshSession":true}'::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.status, "queued")));
  const { readTaskRetryIntent } = await import("./task-retry.js");
  const retry = waiting.map(wake => ({ wake, intent: readTaskRetryIntent(wake.payload) })).find(({ wake, intent }) =>
    retries.includes(wake.id) && intent && !intent.initiatedBy && intent.actorId === wake.actorId)?.intent;
  if (retry) {
    const questionIds = await personRetryOwedQuestionIds(tx, { ...input, agentId: continuation.agentId,
      sourceRunId: input.sourceRunId, userId: retry.actorId });
    if (questionIds.length) await tx.update(heartbeatRuns).set({ contextSnapshot:
      sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify(withQueuedCommentIdsInRunContext({},
        [...new Set([...queuedCommentIdsFromRunContext(continuation.context),
          ...(typeof continuation.context?.wakeCommentId === "string" ? [continuation.context.wakeCommentId] : []), ...questionIds])]))}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.status, "queued")));
  }
  const now = new Date();
  await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: input.runId, finishedAt: now, updatedAt: now,
    payload: sql`coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) || ${JSON.stringify({ coalescedIntoFreshContinuationRun: input.runId })}::jsonb` })
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), inArray(agentWakeupRequests.id, retries),
      eq(agentWakeupRequests.status, "deferred_issue_execution")));
}

export async function foldWaitingRetriesIntoRecordedContinuation(tx: Db, input: {
  companyId: string; issueId: string; runId: string; recoveryActionId: string | null; sourceRunId: string | null;
}) {
  if (!input.recoveryActionId || !input.sourceRunId) return;
  const [record] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    sql`${issueRecoveryActions.id}::text = ${input.recoveryActionId}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${input.sourceRunId}`)).limit(1);
  if (record) await foldWaitingRetriesIntoContinuation(tx, input);
}

export type UndeliveredContinuation = { recoveryActionId: string; sourceRunId: string; isolation: string | null };

/** Caller holds the task row lock. The task's recorded continuation that no run took yet: a run admitted now is that continuation. */
export async function undeliveredContinuation(tx: Db, input: { companyId: string; issueId: string }): Promise<UndeliveredContinuation | null> {
  const [record] = await tx.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    eq(issueRecoveryActions.status, "resolved"),
    sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`))
    .orderBy(desc(sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}'`)).limit(1).for("update");
  if (!record) return null;
  const fresh = record.evidence.freshContinuation as { recordedAt?: unknown; isolation?: unknown } | undefined;
  const sourceRunId = (record.evidence.executionReconciliation as { runId?: unknown } | undefined)?.runId;
  if (typeof sourceRunId !== "string" || typeof fresh?.recordedAt !== "string") return null;
  const [intervening] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), sql`${heartbeatRuns.id}::text <> ${sourceRunId}`,
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}::text`),
    sql`${heartbeatRuns.createdAt} >= ${fresh.recordedAt}::timestamptz`)).limit(1);
  if (intervening) return null;
  return { recoveryActionId: record.id, sourceRunId, isolation: typeof fresh.isolation === "string" ? fresh.isolation : null };
}

export function undeliveredContinuationContext(continuation: UndeliveredContinuation, context: Record<string, unknown>) {
  return { recoveryActionId: continuation.recoveryActionId, retryOfRunId: continuation.sourceRunId, forceFreshSession: true,
    ...(typeof context.previousRunId === "string" ? {} : { previousRunId: continuation.sourceRunId }),
    ...(continuation.isolation === "fresh_isolated_workspace" ? { freshContinuationIsolation: continuation.recoveryActionId } : {}) };
}

/** In the admitting transaction: the new run is the recorded continuation, so the delivery pass finds nothing left to start. */
export async function deliverContinuationAsRun(tx: Db, input: { companyId: string; issueId: string; runId: string;
  continuation: UndeliveredContinuation }) {
  const { continuation } = input;
  await tx.update(heartbeatRuns).set({ retryOfRunId: continuation.sourceRunId })
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
    continuationDelivery: "delivered", continuationRunId: input.runId, continuationDeliveredByPersonRun: true })}::jsonb` })
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, continuation.recoveryActionId),
      sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`));
  await settleCoalescedFreshContinuationHolds(tx, { companyId: input.companyId, primaryId: continuation.recoveryActionId,
    delivery: "delivered", continuationRunId: input.runId });
  await foldWaitingRetriesIntoContinuation(tx, { companyId: input.companyId, issueId: input.issueId, runId: input.runId,
    sourceRunId: continuation.sourceRunId });
}
