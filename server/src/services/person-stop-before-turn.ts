import { and, asc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { readRunCancellation } from "./run-cancellation.js";
import { claimedAdapterType } from "./conversation-continuation.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { saveReturnedCardClose } from "./steered-wake-release.js";
import { logger } from "../middleware/logger.js";
import { postgresErrorCode, retryTransientLockContention } from "./transient-lock-contention.js";
import { notifyDeferredWakesForIssue } from "./deferred-execution-notifications.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { settleCancelledLegacyPreparation } from "./legacy-execution-recovery.js";
import { readTaskRetryIntent } from "./task-retry.js";
import { deferredWorkIntentWait } from "./work-intent-outbox.js";

const asRecord = (value: unknown): Record<string, unknown> | null => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
type Run = typeof heartbeatRuns.$inferSelect;
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
export type PersonStop = { pressedAt: string; userId: string | null };

/** Called after the cancellation wins, under the task and run locks. Stop
 * returns the presser's text to their composer, never another author's.
 * Return unread riders to their original receipts without granting a run. */
export async function parkStoppedCommentReceipts(tx: Tx, run: Run, issueId: string) {
  const result = run.resultJson, userId = result?.cancelledByUserId;
  if (result?.cancelledByActorType !== "user" || typeof userId !== "string" || !userId || run.startedAt
    || asRecord(result.executionRecovery)?.providerWorkStarted !== false || result.firstTurnDispatchCommitted
    || readFirstTurnQueuedInputReceipt(run)) return;
  // The primary wake belongs to the run itself and may carry another author's
  // unread message when someone else presses Stop; riders joined it the same way.
  const scope = and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.runId, run.id),
    or(run.wakeupRequestId ? eq(agentWakeupRequests.id, run.wakeupRequestId) : undefined,
      eq(agentWakeupRequests.status, "coalesced")),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    inArray(agentWakeupRequests.requestedByActorType, ["agent", "user"]),
    inArray(agentWakeupRequests.reason, ["issue_commented", "issue_reopened_via_comment", "issue_execution_same_name"]));
  const riders = await tx.select().from(agentWakeupRequests).where(scope).orderBy(asc(agentWakeupRequests.id)).for("update");
  const returned = asRecord(result.personStop)?.returned;
  // Lock and write in UUID order, but allocate by original receipt. The
  // primary also lists the whole batch; it must not take its author's later
  // messages out of their own positions between other authors' instructions.
  const primary = riders.find(wake => wake.id === run.wakeupRequestId);
  const originals = primary ? [...riders.filter(wake => wake !== primary), primary] : riders;
  const remaining = await unreadStoppedComments(tx, { companyId: run.companyId, issueId, agentId: run.agentId },
    originals, userId, new Set(Array.isArray(returned) ? returned : []));
  for (const wake of riders) {
    const unread = remaining.get(wake.id);
    if (!unread) continue;
    await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null,
      updatedAt: new Date(), payload: withQueuedCommentIdsInWakePayload({ ...wake.payload, preDispatchInputOnly: true,
        preDispatchSourceRunId: run.id }, unread) }).where(and(scope, eq(agentWakeupRequests.id, wake.id)));
  }
}

type Rider = Pick<typeof agentWakeupRequests.$inferSelect, "id" | "requestedByActorId" | "requestedByActorType" | "payload">;

/** The same author and delivery checks at Stop and when a new Send takes custody. */
export async function unreadStoppedComments(tx: Pick<Db, "select">, scope: { companyId: string; issueId: string; agentId: string },
  riders: Rider[], stopper?: string, seen = new Set<string>()) {
  const unread = new Map<string, string[]>();
  const ids = [...new Set(riders.flatMap(w => queuedCommentIdsFromWakePayload(w.payload)).filter(isUuidLike))];
  if (!ids.length) return unread;
  const comments = await tx.select({ id: issueComments.id, type: issueComments.authorType, user: issueComments.authorUserId,
    agent: issueComments.authorAgentId }).from(issueComments).where(and(eq(issueComments.companyId, scope.companyId),
    eq(issueComments.issueId, scope.issueId), inArray(issueComments.id, ids), isNull(issueComments.deletedAt)));
  const byId = new Map(comments.map(c => [c.id, c]));
  const delivered = await deliveredQueuedCommentIds(tx, { ...scope, commentIds: ids });
  for (const wake of riders) {
    const owned = queuedCommentIdsFromWakePayload(wake.payload).filter(id => {
      const c = byId.get(id);
      return c && c.user !== stopper && c.type === wake.requestedByActorType && wake.requestedByActorId
        && (c.agent ?? c.user) === wake.requestedByActorId && !seen.has(id) && !delivered.has(id);
    });
    if (owned.length) unread.set(wake.id, owned);
    for (const id of owned) seen.add(id);
  }
  return unread;
}

/** Keep each source's order, including explicit queue reorders. Across sources,
 * use send order, not receipt arrival order: Steer can take a later queued item.
 * The running max makes a message wait behind its own source's earlier slots.
 * Each returned id keeps its send time in `returnedSentAt`: the composer deletes a
 * returned comment once its text is in the box, so a later merge cannot read it. */
export function mergePersonStopReturned(ids: readonly string[], source: "queued" | "provider" = "queued") {
  const added = sql`${JSON.stringify(ids)}::jsonb`;
  const known = sql`coalesce(${heartbeatRuns.resultJson}#>'{personStop,returnedSentAt}', '{}'::jsonb)`;
  return sql`(with provider as (
      select id, min(position) as position, 1 as source
      from jsonb_array_elements_text(coalesce(${heartbeatRuns.resultJson}#>'{personStop,returnedProvider}', '[]'::jsonb)
        || ${source === "provider" ? added : sql`'[]'::jsonb`}) with ordinality as entries(id, position)
      group by id
    ), queued as (
      select id, min(position) as position, 0 as source
      from jsonb_array_elements_text(coalesce(${heartbeatRuns.resultJson}#>'{personStop,returned}', '[]'::jsonb)
        || ${source === "queued" ? added : sql`'[]'::jsonb`}) with ordinality as entries(id, position)
      where not exists (select 1 from provider where provider.id = entries.id)
      group by id
    ), timed as (
      select input.id, input.position, input.source,
        coalesce(${issueComments.createdAt}, (${known}->>input.id)::timestamptz) as sent_at
      from (select * from queued union all select * from provider) input
      -- A stored id that is not a UUID has no comment; it must not fail the whole Stop update.
      left join ${issueComments} on ${issueComments.id} = case when input.id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
          then input.id::uuid end
        and ${issueComments.companyId} = ${heartbeatRuns.companyId}
    ), ordered as (
      select id, position, source, sent_at,
        max(sent_at) over (partition by source order by position) as head_sent_at
      from timed
    ) select jsonb_build_object('returned', coalesce(jsonb_agg(id order by head_sent_at, source, position), '[]'::jsonb))
      || case when count(*) filter (where source = 1) > 0
        then jsonb_build_object('returnedProvider', jsonb_agg(id order by position) filter (where source = 1))
        else '{}'::jsonb end
      || jsonb_build_object('returnedSentAt', ${known}
        || coalesce(jsonb_object_agg(id, sent_at) filter (where sent_at is not null), '{}'::jsonb))
    from ordered)`;
}

const queuedStopWakes = (stopped: { companyId: string; agentId: string; issueId: string }) => and(
  eq(agentWakeupRequests.companyId, stopped.companyId), eq(agentWakeupRequests.agentId, stopped.agentId),
  inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"]), isNull(agentWakeupRequests.runId),
  sql`${agentWakeupRequests.payload}->>'issueId' = ${stopped.issueId}`);

/** A routed Stop's order (THE RULE's, with the product's "task, queue, run" inside it): coordinator,
 * issue, then the task's queued wakes of this agent in id order in one statement, then the run, then
 * the run's own bound wake. It never holds the run while it waits for a queued wake. Returns the ids it
 * locked: the Stop works on these and takes no second set; a wake that starts to match later belongs to
 * a later transaction. */
export async function lockQueuedStopWakes(tx: Tx, stopped: { companyId: string; agentId: string; issueId: string }) {
  return (await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(queuedStopWakes(stopped))
    .orderBy(agentWakeupRequests.id).for("update")).map(row => row.id);
}

/** Comments a recorded send has in flight to the session (a routed steer reserved for sending, or an
 * automatic steer recorded before its send) are not handed back: their outcome is not known yet. */
function sendingCommentIds(result: unknown) {
  const value = asRecord(result);
  const routed = Array.isArray(value?.nativeSteeringCommands) ? value.nativeSteeringCommands : [];
  const automatic = Array.isArray(value?.automaticSteeringSends) ? value.automaticSteeringSends : [];
  return [...routed.filter(command => asRecord(command)?.state === "pending" && asRecord(command)?.reserved === true)
    .map(command => asRecord(asRecord(command)?.input)?.commentId),
  ...automatic.filter(send => asRecord(send)?.state === "pending").map(send => asRecord(send)?.commentId)]
    .filter((id): id is string => typeof id === "string");
}

/** Seam 0247: the person's messages still QUEUED behind a stopped turn (never delivered) go back with the Stop, beside 0237's.
 * Issue -> run -> wake input, inside the caller's transaction. A routed Stop (lockedWakeIds) has already
 * locked issue, its queued wakes and the run in that order; it works on those wakes only. */
export async function returnQueuedStopInput(tx: Tx, stopped: { id: string; companyId: string; agentId: string; issueId: string },
  { userId, pressedAt }: { userId: string; pressedAt: string }, options: { cutoff?: "press"; lockedWakeIds?: string[] } = {}) {
  const { id: runId, issueId } = stopped;
  await tx.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.id, issueId), eq(issues.companyId, stopped.companyId))).for("no key update");
  // A routed Stop keeps the run's key lock weaker than event inserts need (it never changes the run's key).
  const [run] = await tx.select({ result: heartbeatRuns.resultJson, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))
    .for(options.lockedWakeIds ? "no key update" : "update");
  const wakes = options.lockedWakeIds
    ? options.lockedWakeIds.length ? await tx.select().from(agentWakeupRequests).where(and(inArray(agentWakeupRequests.id, options.lockedWakeIds),
      queuedStopWakes(stopped))).orderBy(agentWakeupRequests.id) : []
    : await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, stopped.companyId),
      eq(agentWakeupRequests.agentId, stopped.agentId), inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"]),
      isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).orderBy(agentWakeupRequests.id).for("update", { skipLocked: true });
  // A message this run already received (an acknowledged steer) stays in the thread (product rule). One sent after the press is a new message, not returned.
  const received = Object.keys(asRecord(asRecord(run?.result)?.queuedSteeringAcknowledgements) ?? {}) // stock's first-turn receipt: sealed into its first prompt
    .concat(readFirstTurnQueuedInputReceipt({ id: runId, contextSnapshot: run?.context })?.commentIds ?? [])
    .concat(options.lockedWakeIds ? sendingCommentIds(run?.result) : []);
  // Keep UUID lock order; the stable sort retains it for equal request times.
  const orderedWakes = [...wakes].sort((a, b) => a.requestedAt.getTime() - b.requestedAt.getTime());
  const ids = orderedWakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).filter(id => !received.includes(id));
  const eligible = new Set(ids.length ? (await tx.select({ id: issueComments.id }).from(issueComments)
    .where(and(inArray(issueComments.id, ids), eq(issueComments.authorUserId, userId), isNull(issueComments.deletedAt),
      // A routed press with its own record keeps its own cutoff; otherwise the run's first press's.
      sql`${issueComments.createdAt} <= coalesce(${options.cutoff === "press" ? null : asRecord(run?.result?.personStop)?.requestedAt ?? null}, ${pressedAt})::timestamptz`))).map(row => row.id) : []);
  const mine = ids.map(id => id.toLowerCase()).filter(id => eligible.has(id));
  if (!mine.length) return;
  for (const wake of wakes) { if (!queuedCommentIdsFromWakePayload(wake.payload).some(id => mine.includes(id))) continue;
    const left = queuedCommentIdsFromWakePayload(wake.payload).filter(id => !mine.includes(id)), now = new Date();
    // The wake that gave the person's held messages back carries their card's close, which is not one of the messages: it gets its own wake.
    if (!left.length) await saveReturnedCardClose(tx as unknown as Db, wake, "issue.person_stop");
    await tx.update(agentWakeupRequests).set(left.length ? { payload: withQueuedCommentIdsInWakePayload(wake.payload, left), updatedAt: now }
      : { status: "cancelled", finishedAt: now, updatedAt: now }).where(eq(agentWakeupRequests.id, wake.id)); }
  await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(jsonb_set(${heartbeatRuns.resultJson}, '{personStop}',
    (${heartbeatRuns.resultJson}->'personStop') || ${mergePersonStopReturned(mine)}), ${heartbeatRuns.resultJson})` }).where(eq(heartbeatRuns.id, runId));
}

/** The caller holds the issue then the run. Record a board Stop on the original Task Retry
 * attempt while it still owns the claim. The typed failure receipt can land later; only its
 * renewal gate reads this mark. This is not input hand-back or cancellation of another run. */
export async function recordRetirementRetryStop(tx: Tx, task: Pick<typeof issues.$inferSelect, "id" | "executionRunId" | "assigneeAgentId"> | undefined,
  run: Run, stop: PersonStop): Promise<Run | null> {
  if (!task || task.executionRunId !== run.id || task.assigneeAgentId !== run.agentId ||
      run.status !== "failed" || run.runtimeMode !== "native" || run.scopeKind !== "issue" ||
      run.issueId !== task.id || run.nativeIssueId !== task.id || run.contextSnapshot?.issueId !== task.id) return null;
  const explicit = asRecord(run.contextSnapshot.explicitUserContinuation);
  const requestId = explicit?.taskRetryRequestId;
  if (typeof requestId !== "string" || !isUuidLike(requestId) || explicit?.commentId !== null ||
      explicit.failedRunId || explicit.queuedCommentInterruptId || explicit.queuedCommentRequestId) return null;
  const [wake] = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, requestId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.status, "coalesced"),
    eq(agentWakeupRequests.source, "on_demand"), eq(agentWakeupRequests.triggerDetail, "manual"),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`,
  ));
  const intent = readTaskRetryIntent(wake?.payload);
  if (!wake?.requestedByActorId || !wake.idempotencyKey?.startsWith("task-retry:") || intent?.strategy !== "continue" ||
      intent.sourceRunId !== explicit.previousRunId || intent.actorId !== wake.requestedByActorId || intent.generationId !== wake.id ||
      intent.initiatedBy || intent.boardMessageOrigin || intent.chatActionId || intent.queuedChatRequestId || intent.canonicalIntentId) return null;
  if (run.resultJson?.retirementRetryStop) return run;
  const [stopped] = await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
    || ${JSON.stringify({ retirementRetryStop: { requestedAt: stop.pressedAt, userId: stop.userId } })}::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id))).returning();
  return stopped ?? null;
}

/** Shared with first-turn admission: issue -> run -> wake input, never run -> issue.
 * Issue serialization must permit event persistence's FK KEY SHARE; no issue key changes. */
export async function settleStartupStop(db: Db, existing: Run, stop: PersonStop, lockedWakeIds?: string[], recordRetryStop = false) {
  const { pressedAt } = stop, runId = existing.id;
  return db.transaction(async tx => {
    const issueId = existing.nativeIssueId ?? existing.issueId ?? asRecord(existing.contextSnapshot)?.issueId;
    const [task] = typeof issueId === "string" ? await tx.select({ id: issues.id, executionRunId: issues.executionRunId,
      assigneeAgentId: issues.assigneeAgentId, conversationAgentId: issues.conversationAgentId }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, existing.companyId))).for("no key update") : [];
    const [current] = await tx.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, existing.companyId), eq(heartbeatRuns.id, runId))).for("update");
    if (!current || current.status === "queued") return null;
    // A queued task Stop already settled its inputs with the cancellation.
    // The old context still lists them, even after another Send took them.
    // A second press must not reclaim them or change the original presser.
    if (task && !task.conversationAgentId && current.runtimeMode === "legacy" && current.status === "cancelled" &&
        current.errorCode === "cancelled" && !current.startedAt && current.resultJson?.cancelledByActorType === "user" &&
        readRunCancellation(current.resultJson)?.source === "operator" &&
        asRecord(current.resultJson.executionRecovery)?.providerWorkStarted === false) return current;
    if (recordRetryStop) await recordRetirementRetryStop(tx, task, current, stop);
    const terminal = ["failed", "cancelled", "timed_out", "interrupted", "succeeded"].includes(current.status);
    // A running native Pi process/session is not delivery of its first input.
    // Keep generic and terminal absence-of-work safeguards unchanged.
    const nativePi = !terminal && current.status === "running" && current.runtimeMode === "native" &&
      asRecord(asRecord(asRecord(current.runnerProfileJson)?.nativeExecutionInput)?.provider)?.kind === "pi_rpc";
    if ((!nativePi && (current.processPid || current.processGroupId || current.processStartedAt ||
        asRecord(asRecord(current.usageJson)?.budgetDispatch)?.handedOffAt)) || readFirstTurnQueuedInputReceipt(current) ||
        Object.keys(asRecord(current.resultJson?.queuedSteeringAcknowledgements) ?? {}).length) return null;
    const stillPreparing = current.runtimeMode === "legacy" && !current.runtimeModeResolvedAt &&
      current.executionStage === "preparing" && claimedAdapterType(current) === "paperclip_runner" &&
      asRecord(current.runnerProfileJson)?.nativeExecutionInput == null;
    if (!terminal && current.status !== "running") return null;
    const [started] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, runId), nativePi ? sql`${heartbeatRunEvents.eventType} like 'turn.%'` :
        or(executionStartedEventPredicate(), inArray(heartbeatRunEvents.eventType,
          ["turn.started", "turn.completed", "turn.failed", "turn.cancelled", "turn.interrupted"])))).limit(1);
    const [finalization] = await tx.select({ resultId: nativeRunFinalizations.resultId })
      .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).limit(1);
    // Durable dispatch/turn evidence owns this decision. Never call session
    // capabilities/snapshot (provider I/O) with issue/run ownership locked.
    if (current.resultJson?.firstTurnDispatchCommitted || started || finalization?.resultId) return null;
    const returned = await returnWakeComments(tx as unknown as Db, current, stop, true, lockedWakeIds);
    if (terminal && !returned && !current.resultJson?.personStop) return null;
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      startupCancellation: { requestedAt: pressedAt, beforeNativeSelection: stillPreparing },
      cancelledByActorType: "user", cancelledByUserId: stop.userId,
    })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    const [settled] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return settled;
  });
}

/** A person's Stop of a run still waiting in line: the messages that woke it go back to them. */
export async function stopQueuedRun(db: Db, queued: Run, stop: PersonStop) {
  await returnWakeComments(db, queued, stop);
  // The run can start between the request's read and that write, which then matches no row. Settle the same
  // press as a Stop before the first turn, in the routed Stop's lock order: issue, its queued wakes, then the run.
  // Only a running run with no cancellation recorded qualifies. A run that something else ended (a retry took
  // its input) or already fenced (a budget pause, even while it still runs) keeps that settlement and its input.
  // A deadlock that PostgreSQL resolves by rolling this transaction back replays the whole transaction.
  const issueId = queued.nativeIssueId ?? queued.issueId ?? asRecord(queued.contextSnapshot)?.issueId;
  if (typeof issueId !== "string") return;
  await retryTransientLockContention(() => db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, queued.companyId))).for("no key update");
    const lockedWakeIds = await lockQueuedStopWakes(tx, { companyId: queued.companyId, agentId: queued.agentId, issueId });
    const [current] = await tx.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, queued.companyId), eq(heartbeatRuns.id, queued.id))).for("no key update");
    const result = asRecord(current?.resultJson);
    if (current?.status !== "running" || result?.personStop || result?.startupCancellation || result?.cancellation) return;
    await settleStartupStop(tx as unknown as Db, current, stop, lockedWakeIds);
  }), 3, { shouldRetry: error => postgresErrorCode(error) === "40P01" });
}

/** A provider's clear_queue receipt cannot move the person's click cutoff. */
export async function settleProviderReturnedStopInput(db: Db, run: Run, returnedIds: string[]) {
  const issueId = run.nativeIssueId ?? run.issueId ?? asRecord(run.contextSnapshot)?.issueId;
  if (typeof issueId !== "string") return;
  await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId))).for("no key update");
    // With routed Stops, the task's queued wakes come before the run (THE RULE's order).
    if (crossProcessWorkEnabled()) await lockQueuedStopWakes(tx, { companyId: run.companyId, agentId: run.agentId, issueId });
    const [current] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId))).for("update");
    const stop = asRecord(current?.resultJson?.personStop);
    // tracker #25601: a manual Pause interrupts the turn with Stop's interrupt, so Pi hands the steered
    // messages back too. Pause is not Stop: none goes back to the input box. Each person message waits as
    // one the paused agent refused (as native-predispatch-input.ts saves), and the Resume sends it once.
    const paused = typeof stop?.requestedAt !== "string" && typeof asRecord(current?.resultJson?.pauseTurnStop)?.requestedAt === "string";
    if (!current || (typeof stop?.requestedAt !== "string" && !paused)) return;
    const ids = [...new Set(returnedIds.filter(isUuidLike))];
    const comments = ids.length ? await tx.select({ id: issueComments.id, authorUserId: issueComments.authorUserId,
      beforePress: paused ? sql<boolean>`false` : sql<boolean>`${issueComments.createdAt} <= ${stop?.requestedAt}::timestamptz` }).from(issueComments).where(and(inArray(issueComments.id, ids),
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "user"),
      isNull(issueComments.deletedAt))) : [];
    // A task Pause (a subtree pause hold) ends the turn with Stop's interrupt. Unlike a Stop, nothing goes
    // back to the input box: every person message Pi hands back is held on the run and sent with the
    // Resume's restart of this work (issue-tree-resume.ts), so nobody has to send it again. While the hold
    // is active a saved wake would be cancelled, so the run, not a wake, keeps them.
    if (typeof stop?.requestedAt === "string" && typeof asRecord(current.resultJson?.treeHoldTurnStop)?.holdId === "string") {
      const delivered = await deliveredQueuedCommentIds(tx, { companyId: run.companyId, issueId, agentId: run.agentId,
        commentIds: comments.map(comment => comment.id) });
      const known = new Set(comments.map(comment => comment.id.toLowerCase()));
      const held = ids.map(id => id.toLowerCase()).filter(id => known.has(id) && !delivered.has(id));
      const saved = Array.isArray(current.resultJson?.treeHoldReturned)
        ? (current.resultJson.treeHoldReturned as unknown[]).filter((id): id is string => typeof id === "string") : [];
      const merged = [...new Set([...saved, ...held])];
      // The run row is locked above; Pi's order is kept, and a replay adds nothing.
      if (merged.length > saved.length) await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
        jsonb_build_object('treeHoldReturned', ${JSON.stringify(merged)}::jsonb)` }).where(eq(heartbeatRuns.id, run.id));
      return;
    }
    const eligible = new Set(comments.filter(comment => comment.beforePress && comment.authorUserId === stop?.userId).map(comment => comment.id));
    const mine = ids.map(id => id.toLowerCase()).filter(id => eligible.has(id));
    // Only the stopper's own earlier messages go back to their input box. Another person's earlier
    // message was steered into the stopped turn too: it is admitted again like a later one, never dropped.
    const readmit = comments.filter(comment => !comment.beforePress || !eligible.has(comment.id));
    // The issue lock serializes admission and replay. Lock only this issue's
    // wakes, once, in id order; never sweep an agent's other issues under it.
    const wakes = readmit.length ? await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    )).orderBy(asc(agentWakeupRequests.id)).for("update") : [];
    const delivered = await deliveredQueuedCommentIds(tx, { companyId: run.companyId, issueId, agentId: run.agentId,
      commentIds: readmit.map(comment => comment.id) });
    const readmittedKey = paused ? "pauseReturnedReadmitted" : "personStopReadmitted";
    const readmitted = { ...(asRecord(current.resultJson?.[readmittedKey]) ?? {}) };
    const pauseReturned: typeof comments = [];
    for (const comment of readmit) {
      if (delivered.has(comment.id)) continue;
      const queued = wakes.find(wake => (wake.id === readmitted[comment.id] || queuedCommentIdsFromWakePayload(wake.payload).includes(comment.id))
        && (wake.runId ? wake.runId !== run.id : ["queued", "deferred_issue_execution"].includes(wake.status)));
      if (queued) { readmitted[comment.id] = queued.id; continue; }
      if (paused) { pauseReturned.push(comment); continue; }
      // A marker is custody, not proof of an answer: a cancelled/skipped/failed
      // unbound wake can be replaced. A wake bound to another run is never
      // re-admitted, including while its provider receipt is still in flight.
      const payload = withQueuedCommentIdsInWakePayload({ issueId, _paperclipWakeContext: {
        issueId, wakeReason: "issue_commented", wakeCommentId: comment.id, forceFreshSession: false,
      } }, [comment.id]);
      const [wake] = await tx.insert(agentWakeupRequests).values({ companyId: run.companyId, agentId: run.agentId,
        source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: comment.authorUserId, payload,
        idempotencyKey: `person-stop-postpress:${run.id}:${comment.id}` }).returning({ id: agentWakeupRequests.id });
      readmitted[comment.id] = wake.id;
    }
    if (paused) {
      // One saved message per person, in the order Pi handed them back: the page shows them together as
      // held, and the Resume's one wake adopts every saved message of the task (heartbeat/queue.ts).
      const ordered = ids.map(id => id.toLowerCase()).flatMap(id => pauseReturned.filter(comment => comment.id === id));
      for (const author of new Set(ordered.map(comment => comment.authorUserId))) {
        const theirs = ordered.filter(comment => comment.authorUserId === author).map(comment => comment.id);
        const payload = withQueuedCommentIdsInWakePayload({ issueId, _paperclipWakeContext: {
          issueId, wakeReason: "issue_commented", forceFreshSession: false },
          // savedAtPauseStop keeps the Resume's claim on it when a later admission rewrites the wait's
          // reason, as for the Pause's own hand-back (native-predispatch-input.ts).
          executionWait: deferredWorkIntentWait("agent.not_invokable", "Agent is not invokable in its current state. Your message is saved.",
            { status: "paused", reason: "paused", savedAtPauseStop: true }) }, theirs);
        const [wake] = await tx.insert(agentWakeupRequests).values({ companyId: run.companyId, agentId: run.agentId,
          source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
          requestedByActorType: "user", requestedByActorId: author, payload,
          idempotencyKey: `pause-returned:${run.id}:${theirs[0]}` }).returning({ id: agentWakeupRequests.id });
        for (const id of theirs) readmitted[id] = wake.id;
      }
      await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
        jsonb_build_object('pauseReturnedReadmitted', ${JSON.stringify(readmitted)}::jsonb)` }).where(eq(heartbeatRuns.id, run.id));
    } else await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
      jsonb_build_object('personStopReadmitted', ${JSON.stringify(readmitted)}::jsonb, 'personStop',
        (${heartbeatRuns.resultJson}->'personStop') || ${mergePersonStopReturned(mine, "provider")})` })
      .where(eq(heartbeatRuns.id, run.id));
    if (Object.keys(readmitted).length) await notifyDeferredWakesForIssue(tx, { companyId: run.companyId, issueId });
  });
}

/** No executor ever claimed a scheduled retry, so none will confirm a person's Stop on it.
 * Confirm it here with the product's own evidence check; otherwise the task stays held for it. */
export async function confirmNeverStartedStop(db: Db, run: Run) {
  return (await settleCancelledLegacyPreparation(db, { run, providerDispatchStarted: false })) ?? run;
}

/** A failed start's scheduled retry is that start's own automatic work: a person's Stop on the start takes it too. */
export async function withdrawScheduledRetry(db: Db, stopped: Pick<Run, "id" | "companyId">,
  cancel: (retryRunId: string) => Promise<Run | null | undefined>) {
  const [retry] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, stopped.companyId), eq(heartbeatRuns.retryOfRunId, stopped.id),
    eq(heartbeatRuns.status, "scheduled_retry"))).limit(1);
  const cancelled = retry ? await cancel(retry.id) : null;
  return cancelled?.status === "cancelled" ? confirmNeverStartedStop(db, cancelled) : null;
}

/** lockedWakeIds: a routed Stop already holds the task's queued wakes; it takes no others (its run's own
 * bound wake still comes after the run, as here). */
export async function returnWakeComments(target: Db, run: Run, { pressedAt, userId }: PersonStop, settleWakeInput = false, lockedWakeIds?: string[]) {
  if (!userId) return;
  const runId = run.id, context = asRecord(run.contextSnapshot), issueId = run.nativeIssueId ?? run.issueId ?? context?.issueId;
  const contextIds = (value: unknown) => { const object = asRecord(value);
    return [...new Set([...(Array.isArray(object?.wakeCommentIds) ? object.wakeCommentIds : []), object?.wakeCommentId, object?.commentId]
      .filter((id): id is string => typeof id === "string" && isUuidLike(id)))]; };
  const wakeIds = (payload: unknown) => [...new Set([...queuedCommentIdsFromWakePayload(payload),
    ...contextIds(asRecord(payload)?._paperclipWakeContext), ...contextIds(payload)])];
  const wakes = settleWakeInput ? await target.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    or(eq(agentWakeupRequests.runId, run.id), ...(run.wakeupRequestId ? [eq(agentWakeupRequests.id, run.wakeupRequestId)] : []),
      and(isNull(agentWakeupRequests.runId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${typeof issueId === "string" ? issueId : null}`,
        lockedWakeIds ? lockedWakeIds.length ? inArray(agentWakeupRequests.id, lockedWakeIds) : sql`false` : undefined)),
  )).orderBy(asc(agentWakeupRequests.id)).for("update") : [];
  const received = Object.keys(asRecord(run.resultJson?.queuedSteeringAcknowledgements) ?? {})
    .concat(readFirstTurnQueuedInputReceipt(run)?.commentIds ?? []);
  // Keep UUID lock order; the stable sort retains it for equal request times.
  const orderedWakes = [...wakes].sort((a, b) => a.requestedAt.getTime() - b.requestedAt.getTime());
  const ids = [...new Set([...contextIds(context), ...orderedWakes.flatMap(wake => wakeIds(wake.payload))])].filter(id => !received.includes(id));
  const eligible = new Set(ids.length ? (await target.select({ id: issueComments.id }).from(issueComments).where(and(
    inArray(issueComments.id, ids), eq(issueComments.companyId, run.companyId),
    ...(typeof issueId === "string" ? [eq(issueComments.issueId, issueId)] : []), eq(issueComments.authorUserId, userId),
    isNull(issueComments.deletedAt), sql`${issueComments.createdAt} <= coalesce(
      (select result_json#>>'{personStop,requestedAt}' from ${heartbeatRuns} where id = ${runId}), ${pressedAt})::timestamptz`))).map(row => row.id) : []);
  const mine = ids.map(id => id.toLowerCase()).filter(id => eligible.has(id));
  for (const wake of wakes) {
    const original = wakeIds(wake.payload);
    if (!original.some(id => mine.includes(id))) continue;
    const left = original.filter(id => !mine.includes(id)), now = new Date();
    // A waiting wake that gave the person's held messages back: its card's close gets its own wake, as in returnQueuedStopInput.
    if (!left.length && !wake.runId) await saveReturnedCardClose(target, wake, "issue.person_stop");
    await target.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(wake.payload, left),
      ...(left.length ? {} : { status: "cancelled", finishedAt: now }), updatedAt: now }).where(eq(agentWakeupRequests.id, wake.id));
  }
  if (mine.length || run.status === "running" || (settleWakeInput && run.resultJson?.personStop)) await target.update(heartbeatRuns).set({ resultJson:
    sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('personStop',
      ${JSON.stringify({ requestedAt: pressedAt, userId })}::jsonb || coalesce(${heartbeatRuns.resultJson}->'personStop', '{}'::jsonb) ||
      ${mergePersonStopReturned(mine)})` })
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, run.status))).returning({ id: heartbeatRuns.id }).then(rows => {
      if (!rows.length) logger.info({ runId }, "Run changed while returning stopped input; returning current Stop state");
    });
  return mine.length;
}
