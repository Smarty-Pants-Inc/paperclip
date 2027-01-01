import { and, desc, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { freshAfterUnfinishedRun } from "./native-runtime/last-saved-turn-pin.fork.js";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "./issue-queued-comment-queue.js";
import { preTurnRetrySession, samePreTurnWriter } from "./native-runtime/pre-turn-session.js";
import { FRESH_CONTINUATION_SCHEMA, freshContinuationKeepsSession, requiresCrashResume, restartOwnsKeep, settleCoalescedFreshContinuationHolds } from "./fresh-continuation-fallback.js";
import { cancelledCrashStart, cancelledStartDecisionCurrent } from "./native-runtime/cancelled-crash-start.fork.js";
import { crashDecisionCurrent, crashSourceStillSaved, NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-runtime/native-terminal-hold.js";
import { cutByTheSystem, inSavedOrder, unansweredHandedInputs } from "./conversation-owed-input.js";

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
  /** The automatic retry of a turn that fell before its reply (the status decision's). */
  statusRetry?: boolean;
}): Promise<string[] | null> {
  const [source] = await tx.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, sessionId: heartbeatRuns.nativeSessionId,
    status: heartbeatRuns.status,
    result: sql<Record<string, unknown> | null>`jsonb_build_object('queuedSteeringAcknowledgements', ${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements', 'continuedSessionInput', ${heartbeatRuns.resultJson}->'continuedSessionInput')`,
    context: sql<Record<string, unknown>>`jsonb_build_object('wakeCommentId', ${heartbeatRuns.contextSnapshot}->'wakeCommentId', 'wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds', 'firstTurnQueuedInput', ${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput', 'conversationSessionGeneration', ${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration', 'carriedQuestionCommentIds', ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds',
      'interactionId', ${heartbeatRuns.contextSnapshot}->'interactionId', 'sourceCommentId', ${heartbeatRuns.contextSnapshot}->'sourceCommentId',
      'nativeStatusRetry', ${heartbeatRuns.contextSnapshot}->'nativeStatusRetry')`,
    generation: issues.conversationSessionGeneration, held: sql<string[]>`array(select w.idempotency_key from agent_wakeup_requests w where w.company_id = heartbeat_runs.company_id and w.run_id = heartbeat_runs.id
      and (select e.payload->'remoteRunnerRecovery' @> '{"stage":"process_verification","reason":"process_not_running","runnerLifecycle":"connecting"}' from heartbeat_run_events e where e.run_id = heartbeat_runs.id and e.event_type = 'native.remote_runner_recovery_failed' order by e.seq desc limit 1)
      and not exists (select 1 from heartbeat_run_events e where e.run_id = heartbeat_runs.id and (e.event_type like 'turn.%' or e.event_type like 'tool.%')))`,
  }).from(heartbeatRuns).innerJoin(issues, and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId),
    eq(issues.assigneeAgentId, input.agentId), eq(issues.conversationUserId, input.userId))).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId),
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`),
    // Failed runs keep their original test. A run the system cut (an agent termination or another lifecycle
    // stop) also owes input; a person's Stop or cancel and a turn-only pause settle their own. Every cancel
    // records startupCancellation, so for a cancelled run only its own cancellation record decides.
    input.unstopped ? sql`(${heartbeatRuns.status} = 'failed' and not coalesce(${heartbeatRuns.resultJson} ?| array['personStop', 'personStopHeld', 'startupCancellation', 'cancelledByUserId', 'cancellation'], false)
      or ${heartbeatRuns.status} = 'cancelled' and ${cutByTheSystem(sql`${heartbeatRuns.resultJson}`)})` : undefined,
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
  // A card's answer run owes the message its card took up (its source) and what it carried, though it presents neither as new input.
  // So does the status retry that took them over from it, which answers no card itself, and any turn that took over carried messages.
  const answered = [
    ...queuedCommentIdsFromRunContext({ wakeCommentIds: source.context.carriedQuestionCommentIds }),
    ...((typeof source.context.interactionId === "string" || source.context.nativeStatusRetry) && typeof source.context.sourceCommentId === "string"
      ? [source.context.sourceCommentId] : []),
  ];
  const ids = systemCut ? new Set(acknowledged) : new Set([...queuedCommentIdsFromRunContext(source.context),
    ...(typeof source.context.wakeCommentId === "string" ? [source.context.wakeCommentId] : []), ...(sealed?.commentIds ?? []),
    ...acknowledged, ...answered,
    ...(inherited.runId === source.id && inherited.sessionId === source.sessionId && Array.isArray(inherited.commentIds)
      ? inherited.commentIds.filter((id): id is string => typeof id === "string") : [])]);
  const handed = input.automatic ? [...(input.statusRetry ? answered : source.held.length ? queuedCommentIdsFromRunContext({ wakeCommentIds: source.context.carriedQuestionCommentIds }) : []),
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
  // A system-cut run's input still waiting on its own saved wake (a pause keeps it) is that wake's to send. So is what a status retry
  // would take over.
  if ((systemCut || input.statusRetry) && owed.length) for (const wake of await tx.select({ payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`))) {
    for (const id of queuedCommentIdsFromWakePayload(wake.payload)) parked.add(id);
  }
  return owed.filter(id => !parked.has(id));
}

/**
 * The turn right before this one, if it fell while it carried messages. A person who writes before the automatic retry starts takes the
 * retry's place, so this turn has to take those messages over.
 */
export async function fallenTurnBefore(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string }) {
  const [before] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status,
    stopped: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ?| array['personStop', 'personStopHeld', 'cancelledByUserId'], false)`,
    carried: sql<boolean>`coalesce(${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds' <> '[]'::jsonb, false)`,
  }).from(heartbeatRuns).innerJoin(issues, and(eq(issues.companyId, heartbeatRuns.companyId), eq(issues.id, input.issueId),
    eq(issues.conversationAgentId, heartbeatRuns.agentId))).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), ne(heartbeatRuns.id, input.runId),
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`),
    // A retry that was taken over never started.
    isNotNull(heartbeatRuns.startedAt),
  )).orderBy(desc(heartbeatRuns.startedAt), desc(heartbeatRuns.id)).limit(1);
  return before?.status === "failed" && before.carried && !before.stopped ? before.id : null;
}

/**
 * At the start of the automatic retry of a fallen turn that answered a card: the messages that turn carried are still owed, and this retry
 * carries them. A person's own message or Retry can still take an unstarted retry's place, as it carries no input before this.
 */
export async function carryFallenAnswer(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string; sourceRunId: string }) {
  return db.transaction(async tx => {
    // The task first, as releasing it does: a new message or a Stop waits, or is seen.
    const [task] = await tx.select({ userId: issues.conversationUserId }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("no key update");
    if (!task?.userId) return null;
    const owed = await personRetryOwedQuestionIds(tx as unknown as Db, { ...input, userId: task.userId, automatic: true, statusRetry: true });
    if (!owed?.length) return null;
    const [run] = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).for("no key update");
    const carriedQuestionCommentIds = await inSavedOrder(tx as unknown as Db, input.companyId, input.issueId,
      [...queuedCommentIdsFromRunContext({ wakeCommentIds: run?.context?.carriedQuestionCommentIds }), ...owed]);
    await tx.update(heartbeatRuns).set({ contextSnapshot: { ...run?.context, carriedQuestionCommentIds } })
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
    return carriedQuestionCommentIds;
  });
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

/** Assignment and admission take the same issue lock. Retire the old assignee's undelivered
 * crash decision here, including coalesced work, before a new assignment can take the lock. */
export async function invalidateReassignedCrash(tx: Db, companyId: string, issueId: string, agentId: string) {
  const retired = await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
    || '{"continuationDelivery":"invalidated","continuationInvalidatedReason":"reassigned"}'::jsonb` })
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), eq(issueRecoveryActions.status, "resolved"),
      sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`))
    .returning({ id: issueRecoveryActions.id });
  for (const row of retired) await settleCoalescedFreshContinuationHolds(tx, { companyId, primaryId: row.id, delivery: "invalidated" });
}

export type UndeliveredContinuation = { recoveryActionId: string; sourceRunId: string; isolation: string | null;
  /** The continuation resumes the task's session (freshContinuation.session 'kept'). */
  sessionKept: boolean; requireSameSession?: true;
  /** Fork: the run that was to be this continuation and was cancelled while it waited. */
  cancelledRunId?: string };

/** Caller holds the task row lock. The task's recorded continuation that no run took yet: a run admitted now is that continuation.
 * Fork: so is one whose run was cancelled while it waited. `replacement`: the run that the server itself made in place of that run. */
export async function undeliveredContinuation(tx: Db, input: { companyId: string; issueId: string; agentId: string;
  replacement?: { id: string; retryOfRunId: string } }): Promise<UndeliveredContinuation | null> {
  const [pending] = input.replacement ? [] : await tx.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    eq(issueRecoveryActions.returnOwnerAgentId, input.agentId), eq(issueRecoveryActions.status, "resolved"),
    sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`))
    .orderBy(desc(sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}'`)).limit(1).for("update");
  const cancelled = pending ? null : await cancelledCrashStart(tx, input);
  if (input.replacement && (cancelled?.byPerson !== false || cancelled.runId !== input.replacement.retryOfRunId)) return null;
  const record = pending ?? cancelled;
  if (!record) return null;
  // A person can still send a message or press Retry after parking a task. The old
  // system continuation no longer supplies the lineage or policy for that request.
  if (requiresCrashResume(record.evidence)) {
    const [task] = await tx.select({ status: issues.status, statusVersion: issues.statusVersion,
      lastStatusDecisionId: issues.lastStatusDecisionId }).from(issues).where(and(eq(issues.companyId, input.companyId),
      eq(issues.id, input.issueId), eq(issues.assigneeAgentId, input.agentId)));
    if (!task || !(cancelled ? cancelledStartDecisionCurrent(task, cancelled) : crashDecisionCurrent(task, record.evidence))) return null;
  }
  const fresh = record.evidence.freshContinuation as { recordedAt?: unknown; isolation?: unknown; preTurnWriter?: unknown } | undefined;
  const sourceRunId = (record.evidence.executionReconciliation as { runId?: unknown } | undefined)?.runId;
  if (typeof sourceRunId !== "string" || typeof fresh?.recordedAt !== "string") return null;
  if (requiresCrashResume(record.evidence)) {
    if (!await crashSourceStillSaved(tx, { ...input, runId: sourceRunId })) return null;
  } else if (!restartOwnsKeep(record.evidence) && freshContinuationKeepsSession(record.evidence) && !samePreTurnWriter(fresh.preTurnWriter,
    await preTurnRetrySession(tx, { ...input, runId: sourceRunId }, true))) return null;
  const [intervening] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), sql`${heartbeatRuns.id}::text <> ${sourceRunId}`,
    or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}::text`),
    sql`${heartbeatRuns.createdAt} >= ${fresh.recordedAt}::timestamptz`,
    // Fork: a run that was cancelled while it waited has done nothing in between.
    cancelled ? sql`not (${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.startedAt} is null)` : undefined,
    input.replacement ? sql`${heartbeatRuns.id} <> ${input.replacement.id}` : undefined)).limit(1);
  if (intervening) return null;
  return { recoveryActionId: record.id, sourceRunId, isolation: typeof fresh.isolation === "string" ? fresh.isolation : null,
    sessionKept: freshContinuationKeepsSession(record.evidence),
    ...(requiresCrashResume(record.evidence) ? { requireSameSession: true } : {}), ...(cancelled ? { cancelledRunId: cancelled.runId } : {}) };
}

export function undeliveredContinuationContext(continuation: UndeliveredContinuation, context: Record<string, unknown>) {
  // A continuation that keeps the task's session adds no fresh-session request; the wake's own request (a person's
  // reset) stays as it was.
  return { recoveryActionId: continuation.recoveryActionId, retryOfRunId: continuation.sourceRunId,
    ...(continuation.sessionKept ? {} : freshAfterUnfinishedRun(context)), // Fork: nobody asked for it.
    ...(typeof context.previousRunId === "string" ? {} : { previousRunId: continuation.sourceRunId }),
    ...(continuation.isolation === "fresh_isolated_workspace" ? { freshContinuationIsolation: continuation.recoveryActionId } : {}) };
}

/** In the admitting transaction: the new run is the recorded continuation, so the delivery pass finds nothing left to start. */
export async function deliverContinuationAsRun(tx: Db, input: { companyId: string; issueId: string; runId: string;
  continuation: UndeliveredContinuation }) {
  const { continuation } = input;
  const [run] = await tx.update(heartbeatRuns).set({ retryOfRunId: continuation.sourceRunId })
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).returning({ agentId: heartbeatRuns.agentId });
  if (!run) throw new Error("continuation_delivery_run_missing");
  const [delivered] = await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
    continuationDelivery: "delivered", continuationRunId: input.runId, continuationDeliveredByPersonRun: true })}::jsonb` })
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, continuation.recoveryActionId),
      eq(issueRecoveryActions.sourceIssueId, input.issueId), eq(issueRecoveryActions.returnOwnerAgentId, run.agentId),
      continuation.cancelledRunId ? sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${continuation.cancelledRunId}`
        : sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`)).returning({ id: issueRecoveryActions.id });
  if (!delivered) throw new Error("continuation_delivery_owner_changed");
  await settleCoalescedFreshContinuationHolds(tx, { companyId: input.companyId, primaryId: continuation.recoveryActionId,
    delivery: "delivered", continuationRunId: input.runId });
  await foldWaitingRetriesIntoContinuation(tx, { companyId: input.companyId, issueId: input.issueId, runId: input.runId,
    sourceRunId: continuation.sourceRunId });
}

/** Fork: the server cancelled the one further start after a crash while it waited, and made this run in its place, without a wake-up. At its
 * first claim it becomes that start, also when a message or a Retry has joined it. A person's own request for a new conversation stands. */
export async function takeCancelledCrashStart(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
  const { companyId, agentId, retryOfRunId } = run, before = run.contextSnapshot ?? {};
  // A Retry asks for a new conversation only by its form (queue.ts).
  const byRetryOnly = ["retry_failed_run", "task_retry"].includes(String(before.wakeReason)) && !queuedCommentIdsFromRunContext(before).length && !before.wakeCommentId;
  if (!retryOfRunId || before.requireSameSession === true || (before.forceFreshSession === true && !byRetryOnly)) return;
  const continuation = await undeliveredContinuation(tx, { companyId, issueId, agentId, replacement: { id: run.id, retryOfRunId } });
  if (!continuation?.requireSameSession) return;
  const { forceFreshSession: _fresh, ...kept } = before;
  const context: Record<string, unknown> = { ...kept, ...undeliveredContinuationContext(continuation, kept), requireSameSession: true };
  if (before.wakeReason === "issue_continuation_needed") {
    // Nobody asked for it: it goes on only while the task's decision stays what it was (automaticTurnStillOwned).
    const [task] = await tx.select({ version: issues.statusVersion, decision: issues.lastStatusDecisionId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    Object.assign(context, { crashStatusVersion: task!.version, crashStatusDecisionId: task!.decision });
  }
  await tx.update(heartbeatRuns).set({ contextSnapshot: context }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id)));
  await deliverContinuationAsRun(tx, { companyId, issueId, runId: run.id, continuation });
  Object.assign(run, { contextSnapshot: context, retryOfRunId: continuation.sourceRunId });
}
