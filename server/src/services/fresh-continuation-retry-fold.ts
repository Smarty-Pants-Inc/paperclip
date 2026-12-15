import { and, desc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "./issue-queued-comment-queue.js";
import { FRESH_CONTINUATION_SCHEMA, settleCoalescedFreshContinuationHolds } from "./fresh-continuation-fallback.js";
import { inSavedOrder, unansweredHandedInputs } from "./conversation-owed-input.js";

const LIVE_CONTINUATION_STATUSES = ["queued", "running"];

function retrySourceRunId(payload: unknown): string | null {
  const taskRetry = (payload as { taskRetry?: { sourceRunId?: unknown } } | null)?.taskRetry;
  return typeof taskRetry?.sourceRunId === "string" ? taskRetry.sourceRunId : null;
}

/** A Retry is not a new question. Carry the source's still-owed question into
 * the replacement's submitted input, so the existing final-reply publisher
 * writes its exact questionCommentIds receipt. Never borrow a later question
 * or one from another task, assignee, person or conversation generation.
 * Caller holds the issue lock and already authenticated the person's Retry. */
export async function personRetryOwedQuestionIds(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunId: string; userId: string; automatic?: boolean; unstopped?: boolean;
}): Promise<string[] | null> {
  const [source] = await tx.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, sessionId: heartbeatRuns.nativeSessionId,
    status: heartbeatRuns.status,
    result: sql<Record<string, unknown> | null>`jsonb_build_object('queuedSteeringAcknowledgements', ${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements', 'continuedSessionInput', ${heartbeatRuns.resultJson}->'continuedSessionInput')`,
    context: sql<Record<string, unknown>>`jsonb_build_object('wakeCommentId', ${heartbeatRuns.contextSnapshot}->'wakeCommentId', 'wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds', 'firstTurnQueuedInput', ${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput', 'conversationSessionGeneration', ${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration', 'carriedQuestionCommentIds', ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds', 'cutRunOwedOwnRun', ${heartbeatRuns.contextSnapshot}->'cutRunOwedOwnRun')`,
    generation: issues.conversationSessionGeneration, held: sql<string[]>`array(select w.idempotency_key from agent_wakeup_requests w where w.company_id = heartbeat_runs.company_id and w.run_id = heartbeat_runs.id
      and (select e.payload->'remoteRunnerRecovery' @> '{"stage":"process_verification","reason":"process_not_running","runnerLifecycle":"connecting"}' from heartbeat_run_events e where e.run_id = heartbeat_runs.id and e.event_type = 'native.remote_runner_recovery_failed' order by e.seq desc limit 1)
      and not exists (select 1 from heartbeat_run_events e where e.run_id = heartbeat_runs.id and (e.event_type like 'turn.%' or e.event_type like 'tool.%')))`,
  }).from(heartbeatRuns).innerJoin(issues, and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId),
    eq(issues.assigneeAgentId, input.agentId), eq(issues.conversationUserId, input.userId))).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId),
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`),
    // Failed runs keep their original test. A run the system cut (an agent termination or another lifecycle
    // stop) also owes input; a person's Stop or cancel and a turn-only pause settle their own, and so does a
    // run whose input a Pause saved as its handback (a manual Pause before provider work). Every cancel
    // records startupCancellation, so for a cancelled run only its own cancellation record decides.
    input.unstopped ? sql`(${heartbeatRuns.status} = 'failed' and not coalesce(${heartbeatRuns.resultJson} ?| array['personStop', 'personStopHeld', 'startupCancellation', 'cancelledByUserId', 'cancellation'], false)
      or ${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.resultJson}#>>'{cancellation,source}' = 'control_plane'
        and ${heartbeatRuns.resultJson}#>>'{cancellation,initiator,type}' = 'system'
        and not coalesce(${heartbeatRuns.resultJson} ?| array['personStop', 'personStopHeld', 'cancelledByUserId', 'pauseTurnStop', 'treeHoldTurnStop'], false)
        and not exists (select 1 from agent_wakeup_requests handback where handback.company_id = heartbeat_runs.company_id
          and handback.idempotency_key = 'continuous-unanswered:' || heartbeat_runs.id::text))` : undefined,
  )).limit(1);
  if (!source || (source.context.conversationSessionGeneration != null && source.context.conversationSessionGeneration !== source.generation)) return null;
  const { readFirstTurnQueuedInputReceipt } = await import("./native-runtime/first-turn-queued-input.js");
  const sealed = readFirstTurnQueuedInputReceipt({ id: source.id, contextSnapshot: source.context });
  const steering = record(source.result?.queuedSteeringAcknowledgements), inherited = record(source.result?.continuedSessionInput);
  const acknowledged = Object.entries(steering).flatMap(([id, receipt]) => record(receipt).status === "acknowledged" ? [id] : []);
  // On the unstopped path a cancelled run is one the system cut: it owes only the messages steered into its turn.
  // Its own request is the cut work, which stays in the task history; carrying it would make the next turn redo it.
  // A person's Retry of a cancelled run still owes the run's own request.
  const systemCut = Boolean(input.unstopped) && source.status === "cancelled";
  const ids = systemCut ? new Set(acknowledged) : new Set([...queuedCommentIdsFromRunContext(source.context),
    ...(typeof source.context.wakeCommentId === "string" ? [source.context.wakeCommentId] : []), ...(sealed?.commentIds ?? []),
    ...acknowledged,
    ...(inherited.runId === source.id && inherited.sessionId === source.sessionId && Array.isArray(inherited.commentIds)
      ? inherited.commentIds.filter((id): id is string => typeof id === "string") : [])]);
  // A cut turn's owed message has its own run; an automatic Retry of that run still owes it.
  const handed = input.automatic ? [...(source.held.length || source.context.cutRunOwedOwnRun
    ? queuedCommentIdsFromRunContext({ wakeCommentIds: source.context.carriedQuestionCommentIds }) : []),
    ...source.held.flatMap(key => key?.startsWith("conversation-comment:") ? [key.slice(21)] : [])] : [...ids];
  if (!handed.length) return null;
  const owed = await unansweredHandedInputs(tx, input.companyId, input.issueId, handed);
  const parked = owed.length ? new Set((await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    sql`${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb`,
    sql`${agentWakeupRequests.idempotencyKey} = 'continuous-unanswered:' || (${agentWakeupRequests.payload}->>'preDispatchSourceRunId')`,
  ))).flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))) : new Set<string>();
  // A system-cut run's input still waiting on its own saved wake (a pause keeps it) is that wake's to send.
  if (systemCut && owed.length) for (const wake of await tx.select({ payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`))) {
    for (const id of queuedCommentIdsFromWakePayload(wake.payload)) parked.add(id);
  }
  return owed.filter(id => !parked.has(id));
}

function record(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? value as Record<string, unknown> : {};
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
  const { readTaskRetryIntent } = await import("./task-retry.js");
  const retries = waiting.filter(wake => queuedCommentIdsFromWakePayload(wake.payload).length === 0
    && retrySourceRunId(wake.payload) === input.sourceRunId
    // A run the scheduler picked cannot satisfy a request for a specific model.
    && !readTaskRetryIntent(wake.payload)?.modelCorrection).map(wake => wake.id);
  if (!retries.length) return;
  const retry = waiting.map(wake => ({ wake, intent: readTaskRetryIntent(wake.payload) })).find(({ wake, intent }) =>
    retries.includes(wake.id) && intent && !intent.initiatedBy && intent.actorId === wake.actorId)?.intent;
  if (retry) {
    const questionIds = await personRetryOwedQuestionIds(tx, { ...input, agentId: continuation.agentId,
      sourceRunId: input.sourceRunId, userId: retry.actorId }) ?? [];
    const ids = questionIds.length ? await inSavedOrder(tx, input.companyId, input.issueId, [...questionIds,
      ...queuedCommentIdsFromRunContext(continuation.context),
      ...(typeof continuation.context?.wakeCommentId === "string" ? [continuation.context.wakeCommentId] : [])]) : [];
    const [carrier] = questionIds.length ? await tx.update(heartbeatRuns).set({ contextSnapshot:
      sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ ...withQueuedCommentIdsInRunContext({}, ids),
        carriedQuestionCommentIds: [...new Set([...questionIds,
          ...queuedCommentIdsFromRunContext({ wakeCommentIds: continuation.context?.carriedQuestionCommentIds })])] })}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.status, "queued")))
      .returning({ wakeId: heartbeatRuns.wakeupRequestId }) : [];
    const [receipt] = carrier?.wakeId ? await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, carrier.wakeId))) : [];
    if (receipt && queuedCommentIdsFromWakePayload(receipt.payload).length) await tx.update(agentWakeupRequests)
      .set({ payload: withQueuedCommentIdsInWakePayload(receipt.payload, ids) })
      .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, receipt.id)));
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
